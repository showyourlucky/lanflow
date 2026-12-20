package app

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"time"

	"lanflow/internal/i18n"
	"lanflow/internal/model"
)

const autoDownloadBytes = 4 << 20

// 共享样本、分组下载配额和界面提示都以采样时间为起点。
const autoDownloadCooldown = 5 * time.Minute

// defaultAutoSwitch 只提供规则，空分组列表保证升级后不会自行启用。
func defaultAutoSwitch() model.AutoSwitchSettings {
	return model.AutoSwitchSettings{LowSpeedKiB: 500, LowSeconds: 20, SlowDelayMs: 1500, SlowCount: 3, FailureCount: 2, DownloadCount: 2, CooldownSeconds: 60, DownloadURL: "https://speed.cloudflare.com/__down?bytes=4194304", ConfirmURL: "https://www.apple.com/library/test/success.html"}
}

// normalizeAutoSwitch 限制时间和次数，避免损坏的配置造成无界任务。
func normalizeAutoSwitch(c model.AutoSwitchSettings) model.AutoSwitchSettings {
	d := defaultAutoSwitch()
	if c.LowSpeedKiB < 1 || c.LowSpeedKiB > 1048576 {
		c.LowSpeedKiB = d.LowSpeedKiB
	}
	if c.LowSeconds < 1 || c.LowSeconds > 3600 {
		c.LowSeconds = d.LowSeconds
	}
	if c.SlowDelayMs < 1 || c.SlowDelayMs > 20000 {
		c.SlowDelayMs = d.SlowDelayMs
	}
	if c.SlowCount < 1 || c.SlowCount > 10 {
		c.SlowCount = d.SlowCount
	}
	if c.FailureCount < 1 || c.FailureCount > 10 {
		c.FailureCount = d.FailureCount
	}
	if c.DownloadCount < 1 || c.DownloadCount > 10 {
		c.DownloadCount = d.DownloadCount
	}
	if c.CooldownSeconds < 1 || c.CooldownSeconds > 3600 {
		c.CooldownSeconds = d.CooldownSeconds
	}
	c.DownloadURL = strings.TrimSpace(c.DownloadURL)
	if !validDelayURL(c.DownloadURL) {
		c.DownloadURL = d.DownloadURL
	}
	c.ConfirmURL = strings.TrimSpace(c.ConfirmURL)
	if !validDelayURL(c.ConfirmURL) {
		c.ConfirmURL = d.ConfirmURL
	}
	c.Groups = slices.Compact(slices.Sorted(slices.Values(c.Groups)))
	// 排序已生成独立切片，只移除无名项和内部探测组，保留 GLOBAL 和暂缺的订阅分组。
	c.Groups = slices.DeleteFunc(c.Groups, func(name string) bool { return name == "" || name == probeGroup })
	return c
}

// autoSwitchRun 属于一个分组，由 Service.mu 保护；指针身份用来使旧任务失效。
type autoSwitchRun struct {
	node                                         string
	commitTarget                                 string // autoCommit 提交期间的目标节点，防止快照回调误判外部变更
	unfixPending                                 bool   // 仅标识取消固定后等待本次操作之后首次有效代理刷新回填
	unfixAfterSeq                                uint64 // 取消固定时记录的刷新序号基线，拒绝更早发出的刷新覆盖
	unfixOrig                                    string // 取消固定前的旧成员名；若首次刷新仍为旧值，冷却期内允许后续有效刷新修正
	lowGen                                       uint64 // 低速窗口中断或业务恢复时递增，用于阻止带宽旧任务继续下载与提交
	lowSince, lastSample, cooldown, lastDownload time.Time
	busy, errorPending, logPending               bool
	logSeq                                       uint64 // 每次收到匹配的拨号失败日志时递增，防止旧任务收尾覆盖更晚到达的日志事件
	status                                       string
	probeNode                                    string // 最近观察到的实际探测节点，子组换点或失效时中断低速窗口并递代
	retryReason                                  string
	retryProbeNode                               string // 与 retryReason 绑定的确认时实际探测节点，防止子组换点后沿用旧故障
	lastDownloadProbeNode                        string // 与 lastDownload 绑定的实际探测节点，子组换点后清空旧节点组内配额
	cancel                                       context.CancelFunc
}

// autoCheckDispatch 保存调度锁内捕获的触发来源，防止派发到取锁间隙丢失触发源或吞掉同帧真实日志。
type autoCheckDispatch struct {
	probeNode      string // 派发时解析出的实际节点，不能用后续连接帧更新过的 r.probeNode 代替
	low            bool   // 本轮是否由持续低速窗口触发
	fromLog        bool   // 本轮是否消费了独立到达的拨号失败日志
	retryReason    string // 派发时已有的重试原因
	retryProbeNode string // 与 retryReason 绑定的确认时实际节点
	lowGen         uint64 // 派发时的低速窗口代次
	logSeq         uint64 // 派发时的拨号失败日志序号
}

type autoDownloadResult struct {
	at    time.Time
	speed int64
	err   error
}

// observe 只观察当前节点的真实业务连接；低流量从不直接执行切换。
// 成员变化时的取消旧任务与替换指针由 autoObserveLocked 统一负责，此处不再原地覆写。
func (r *autoSwitchRun) observe(now time.Time, path []string, conns []model.Connection, cfg model.AutoSwitchSettings) bool {
	if !r.lastSample.IsZero() && now.Sub(r.lastSample) > 15*time.Second {
		if !r.lowSince.IsZero() {
			r.lowSince = time.Time{}
			r.lowGen++
		}
	}
	r.lastSample = now
	var speed int64
	active := false
	for _, c := range conns {
		if len(path) == 0 || c.IsInner() || c.CaptureReturn || slices.Contains(c.Chains, probeGroup) {
			continue
		}
		chains := c.Chains
		if c.CaptureLeg {
			chains = c.CaptureReturnChains
		}
		// 子组换点后旧连接仍可能存活。从本组起逐项核对到实际节点，排除旧连接的流量。
		index := slices.Index(chains, path[0])
		if index < 0 || len(chains)-index < len(path) || !slices.Equal(chains[index:index+len(path)], path) {
			continue
		}
		active = active || c.Download > 0
		speed += max(0, c.DownSpeed)
	}
	if !active || speed >= int64(cfg.LowSpeedKiB)*1024 {
		// 业务空闲或带宽恢复后立即中断当前低速窗口，使进行中的带宽切换任务失效。
		r.lowSince = time.Time{}
		r.lowGen++
		if active {
			// 高速帧仅清除旧重试原因及其待重试标记；若存在独立到达的拨号失败日志，须保留 errorPending。
			if r.retryReason != "" {
				r.errorPending = r.logPending
			}
			r.retryReason = ""
			r.retryProbeNode = ""
		}
		return false
	}
	if r.lowSince.IsZero() {
		r.lowSince = now
	}
	return !r.busy && !now.Before(r.cooldown) && now.Sub(r.lowSince) >= time.Duration(cfg.LowSeconds)*time.Second && (r.lastDownload.IsZero() || now.Sub(r.lastDownload) >= autoDownloadCooldown)
}

// 下载冷却只属于采样时的实际节点。读取快照和处理连接帧时使用同一判据。
func (r *autoSwitchRun) downloadCooling(now time.Time, probe string) bool {
	return probe != "" && probe == r.lastDownloadProbeNode && !r.lastDownload.IsZero() && now.Sub(r.lastDownload) < autoDownloadCooldown
}

// autoCandidates 保留核心提供的成员顺序，只选择可以直接固定的具体节点。
func autoCandidates(g model.ProxyGroup, px model.ProxySnapshot) []string {
	var out []string
	seen := make(map[string]bool, len(g.All))
	start := slices.Index(g.All, g.Now)
	for i := 1; i <= len(g.All); i++ {
		name := g.All[(start+i)%len(g.All)]
		p, ok := px.Proxies[name]
		_, group := groupTypes[p.Type]
		if !ok || group || name == g.Now || name == "DIRECT" || name == "REJECT" || seen[name] {
			continue
		}
		seen[name] = true
		out = append(out, name)
	}
	return out
}

// autoRankLocked 返回候选检查顺序的排序值，越小越优先。调用方持有 mu。
// 最近确认的故障优先于旧的低延迟成绩，但仍保留该节点作为最后的备选。
func (s *Service) autoRankLocked(node string, now time.Time, maxDelay int) int {
	if at, ok := s.autoFaults[node]; ok && now.Sub(at) < 10*time.Minute {
		return maxDelay + 2
	}
	// 只取核心或手动测速的最后一条，最新测速失败时不回翻更早的好成绩。
	history := s.state.rawProxy[node].History
	if len(history) > 0 {
		last := history[len(history)-1]
		age := now.Sub(last.Time)
		if age >= 0 && age < 15*time.Minute && !last.Time.Before(s.autoHistorySince) && last.Delay > 0 && last.Delay <= maxDelay {
			return last.Delay
		}
	}
	return maxDelay + 1
}

// rankedAutoCandidates 只在锁内取本组候选和排序值，排序与后续网络验证均在锁外进行。
func (s *Service) rankedAutoCandidates(group string, maxDelay int) []string {
	s.mu.RLock()
	var nodes []string
	for _, g := range s.state.proxies.Groups {
		if g.Name == group {
			nodes = autoCandidates(g, s.state.proxies)
			break
		}
	}
	now := s.d.now()
	rank := make(map[string]int, len(nodes))
	for _, node := range nodes {
		rank[node] = s.autoRankLocked(node, now, maxDelay)
	}
	s.mu.RUnlock()
	// 同延迟、未知或全部降权时，稳定排序保留从当前节点下一位开始的循环顺序。
	slices.SortStableFunc(nodes, func(a, b string) int { return cmp.Compare(rank[a], rank[b]) })
	return nodes
}

// autoObserveLocked 在连接快照更新时运行，不增加定时网络请求；调用方持有 mu。
// 返回值表示本帧是否有手动或下载冷却失效，需要合并发送一次 TopicProxies 通知远端缓存刷新。
func (s *Service) autoObserveLocked(now time.Time, conns []model.Connection) bool {
	if s.state.st.Core != model.CoreRunning || s.state.settings.Mode == model.ModeDirect {
		return false
	}
	cfg := s.state.settings.AutoSwitch
	if len(cfg.Groups) == 0 {
		return false
	}
	if s.autoRuns == nil {
		s.autoRuns = map[string]*autoSwitchRun{}
	}
	emitProxies := false
	byName := groupIndex(s.state.proxies)
	var path []string // observe 同步读取，本帧所有组复用这段空间。
	for _, g := range s.state.proxies.Groups {
		if !slices.Contains(cfg.Groups, g.Name) {
			continue
		}
		r := s.autoRuns[g.Name]
		// 提交窗口内快照可能先看到旧节点或刚切换到的目标节点，跳过本次观察以免误撤销切换状态。
		if r != nil && r.commitTarget != "" && (g.Now == r.node || g.Now == r.commitTarget) {
			continue
		}
		// 取消固定后尚未收到有效代理刷新前：未到冷却期继续跳过普通连接帧回填；
		// 冷却到期时结束待回填并清理冷却状态发一次 TopicProxies，避免刷新持续失败导致观察永久停摆。
		if r != nil && r.unfixPending {
			if now.Before(r.cooldown) {
				continue
			}
			r.unfixPending = false
			r.unfixAfterSeq = 0
			r.unfixOrig = ""
			if r.status == i18n.T("手动操作后冷却中") {
				r.status = i18n.T("监测中")
				emitProxies = true
			}
		}
		// 取消固定后若首次刷新仍返回旧成员，原冷却到期后结束修正期并恢复正常观察。
		if r != nil && r.unfixAfterSeq > 0 && !now.Before(r.cooldown) {
			r.unfixAfterSeq = 0
			r.unfixOrig = ""
		}
		// 手动冷却首次到期时清除状态并标记发送一次 TopicProxies，避免分体窗口远端缓存滞留。
		if r != nil && r.status == i18n.T("手动操作后冷却中") && !now.Before(r.cooldown) {
			r.status = i18n.T("监测中")
			emitProxies = true
		}
		curProbe, probeOK := resolveAutoProbeNode(s.state.proxies, byName, g.Now)
		// 在替换旧记录前处理换点，避免远端一直保留上一节点的冷却提示。
		// 即使新旧外组成员恰好解析到同一实际叶节点，下方仍会替换旧运行记录，因此也须先清理并触发通知。
		if r != nil && r.status == i18n.T("下载检测冷却中") && (r.node != g.Now || !r.downloadCooling(now, curProbe)) {
			r.status = i18n.T("监测中")
			emitProxies = true
		}
		if r == nil || r.node != g.Now {
			if r != nil && r.cancel != nil {
				r.cancel()
			}
			r = &autoSwitchRun{node: g.Now}
			if s.autoRuns[g.Name] != nil {
				r.cooldown = now.Add(time.Duration(cfg.CooldownSeconds) * time.Second)
			}
			s.autoRuns[g.Name] = r
		}
		// 嵌套子组实际节点变化或失去单一可解析节点时：中断低速窗口并递代，
		// 同时清空旧节点组内下载配额与旧故障重试原因（保留旧节点的共享下载缓存）。
		if r.probeNode != "" && (!probeOK || curProbe != r.probeNode) {
			r.lowSince = time.Time{}
			r.lowGen++
		}
		if probeOK {
			r.probeNode = curProbe
		} else {
			r.probeNode = ""
		}
		if r.lastDownloadProbeNode != "" && (!probeOK || curProbe != r.lastDownloadProbeNode) {
			r.lastDownload = time.Time{}
			r.lastDownloadProbeNode = ""
		}
		if r.retryReason != "" && r.retryProbeNode != "" && (!probeOK || curProbe != r.retryProbeNode) {
			r.retryReason = ""
			r.retryProbeNode = ""
			r.lastDownload = time.Time{}
			r.lastDownloadProbeNode = ""
			if !r.logPending {
				r.errorPending = false
			}
		}
		// 只有解析成功才沿用同一帧的索引展开路径，环路和无单一选择的组不累计带宽。
		path = path[:0]
		if probeOK {
			path = append(path, g.Name, g.Now)
			for member := g.Now; member != curProbe; {
				member = byName[member].Now
				path = append(path, member)
			}
		}
		low := r.observe(now, path, conns, cfg)
		fromError := r.errorPending && !r.busy && !now.Before(r.cooldown)
		// 带宽备用重试沿用业务连接门槛；空闲时保留待重试状态但不发送下载请求（新拨号日志不受此限）。
		if r.retryReason == i18n.T("下载速度持续低于阈值") && r.lowSince.IsZero() && !r.logPending {
			fromError = false
		}
		if !low && !fromError {
			continue
		}
		// 在调度锁内完整捕获触发来源随任务传递，避免派发到任务取锁间隙丢失来源或吞掉同帧真实日志。
		dispatch := autoCheckDispatch{
			probeNode:      curProbe,
			low:            low,
			fromLog:        r.logPending && fromError,
			retryReason:    r.retryReason,
			retryProbeNode: r.retryProbeNode,
			lowGen:         r.lowGen,
			logSeq:         r.logSeq,
		}
		r.busy = true
		r.errorPending = false
		r.logPending = false
		r.status = i18n.T("正在确认节点状态")
		name := g.Name
		s.goBackground(func() { s.autoCheckWith(name, r, cfg, dispatch) })
	}
	return emitProxies
}

// autoDialTarget 先在同一快照中确定完整的拨号目标，再处理规则和进程说明。
func autoDialTarget(payload string, snap model.ProxySnapshot) string {
	body, ok := strings.CutPrefix(payload, "[TCP] dial ")
	if !ok {
		body, ok = strings.CutPrefix(payload, "[UDP] dial ")
	}
	if !ok {
		return ""
	}
	left, right, ok := strings.Cut(body, " --> ")
	dest, detail, failed := strings.Cut(right, " error: ")
	if !ok || !failed || dest == "" || detail == "" {
		return ""
	}
	// 名称允许含空格和括号。只查空格前的候选前缀，避免为每行日志遍历整个节点池。
	var target string
	for i, ch := range left {
		if ch == ' ' {
			if _, found := snap.Proxies[left[:i]]; found {
				target = left[:i]
			}
		}
	}
	// 最长名称为叶节点时不能再退回较短的同前缀组名。
	if target == "" || !slices.ContainsFunc(snap.Groups, func(g model.ProxyGroup) bool { return g.Name == target }) {
		return ""
	}
	source := left[len(target)+1:]
	if rule, match := strings.CutPrefix(source, "(match "); match {
		_, source, _ = strings.Cut(rule, ") ")
	}
	if strings.HasSuffix(source, ")") {
		source, _, _ = strings.Cut(source, "(")
	}
	if source == "" || strings.Contains(source, " ") {
		return ""
	}
	return target
}

// autoLogLocked 只通知拨号目标及其当前选择路径上的启用组，不能从叶节点反推父组。
func (s *Service) autoLogLocked(level, payload string) {
	if s.state.st.Core != model.CoreRunning || s.state.settings.Mode == model.ModeDirect {
		return
	}
	if level != "warning" && level != "error" {
		return
	}
	if len(s.state.settings.AutoSwitch.Groups) == 0 {
		return
	}
	snap := s.state.proxies
	target := autoDialTarget(payload, snap)
	if target == "" {
		return
	}
	path, end := routeGroupsFrom(snap.Groups, target)
	if _, found := snap.Proxies[end]; end == "" || !found {
		return
	}
	for _, g := range snap.Groups {
		if !path[g.Name] || !slices.Contains(s.state.settings.AutoSwitch.Groups, g.Name) {
			continue
		}
		if s.autoRuns == nil {
			s.autoRuns = map[string]*autoSwitchRun{}
		}
		r := s.autoRuns[g.Name]
		// 节点已变化、待回填或正处于提交窗口时，不污染旧记录。
		if r != nil && (r.node != g.Now || r.commitTarget != "" || r.unfixPending) {
			continue
		}
		if r == nil {
			r = &autoSwitchRun{node: g.Now}
			s.autoRuns[g.Name] = r
		}
		// 真实拨号失败必须清除残留的旧带宽重试原因，避免空闲屏障吞掉故障或跳过连接确认。
		if r.retryReason == i18n.T("下载速度持续低于阈值") {
			r.retryReason = ""
			r.retryProbeNode = ""
		}
		r.errorPending = true
		r.logPending = true
		r.logSeq++
	}
}

// backfillUnfixAutoRunsLocked 仅接受取消固定之后发起并成功落地的代理刷新来回填成员，
// 防止更早发出的刷新覆盖；若首次刷新仍返回旧成员，允许在原冷却期内由后续有效刷新修正而不重起冷却。
func (s *Service) backfillUnfixAutoRunsLocked(reqSeq uint64) {
	if len(s.autoRuns) == 0 {
		return
	}
	now := s.d.now()
	byName := make(map[string]string, len(s.state.proxies.Groups))
	for _, g := range s.state.proxies.Groups {
		byName[g.Name] = g.Now
	}
	for group, r := range s.autoRuns {
		if r == nil || r.unfixAfterSeq == 0 || reqSeq <= r.unfixAfterSeq {
			continue
		}
		cur := byName[group]
		if r.unfixPending {
			if cur == "" {
				continue
			}
			r.node = cur
			r.unfixPending = false
			if cur != r.unfixOrig {
				r.unfixAfterSeq = 0
				r.unfixOrig = ""
			}
			continue
		}
		// 首次有效刷新仍返回旧成员：冷却期内若后续有效刷新出现新成员则原地修正，冷却到期则结束修正期。
		if !now.Before(r.cooldown) {
			r.unfixAfterSeq = 0
			r.unfixOrig = ""
			continue
		}
		if cur != "" && cur != r.unfixOrig {
			r.node = cur
			r.unfixAfterSeq = 0
			r.unfixOrig = ""
		}
	}
}

// resetAutoLocked 通过替换运行记录撤销旧结果，不改变用户保存的启用列表；返回清理前是否存在运行记录。
func (s *Service) resetAutoLocked() bool {
	hadRuns := s.resetAutoRunsLocked()
	s.autoFaults = nil
	s.autoHistorySince = s.d.now()
	return hadRuns
}

// 设置变化时只撤销旧任务和下载缓存，保留同一网络与核心下仍有效的选点依据；返回清理前是否存在运行记录。
func (s *Service) resetAutoRunsLocked() bool {
	hadRuns := len(s.autoRuns) > 0
	for _, r := range s.autoRuns {
		if r.cancel != nil {
			r.cancel()
		}
	}
	s.autoRuns = nil
	s.autoDownloads = nil
	s.autoDownloading = nil
	s.autoEpoch++
	return hadRuns
}

// manualAutoLocked 手动操作后继续开启，只重置计数并给予用户选择冷却期。
func (s *Service) manualAutoLocked(group, node string) {
	s.setManualAutoLocked(group, node, false)
}

// setManualAutoLocked 统一处理手动选点与取消固定的冷却记录；仅取消固定允许待回填标记。
func (s *Service) setManualAutoLocked(group, node string, unfixPending bool) *autoSwitchRun {
	if s.autoRuns == nil {
		s.autoRuns = map[string]*autoSwitchRun{}
	}
	if r := s.autoRuns[group]; r != nil && r.cancel != nil {
		r.cancel()
	}
	r := &autoSwitchRun{
		node:         node,
		unfixPending: unfixPending,
		cooldown:     s.d.now().Add(time.Duration(s.state.settings.AutoSwitch.CooldownSeconds) * time.Second),
		status:       i18n.T("手动操作后冷却中"),
	}
	s.autoRuns[group] = r
	return r
}

// resolveAutoProbeNodeLocked 把外组当前成员沿选择链解析为探测组可直接选择的实际节点。
// 普通子组名不在 LANFLOW-PROBE 成员中；若停留在无单一成员的分组或拦截策略上则返回 false。
func resolveAutoProbeNodeLocked(snap model.ProxySnapshot, member string) (string, bool) {
	return resolveAutoProbeNode(snap, groupIndex(snap), member)
}

// 同一帧内所有启用组共用同一份分组索引。
func resolveAutoProbeNode(snap model.ProxySnapshot, byName map[string]model.ProxyGroup, member string) (string, bool) {
	if member == "" {
		return "", false
	}
	resolved := resolveNodeMap(byName, member)
	if resolved == "" || resolved == "REJECT" || resolved == "REJECT-DROP" || resolved == "PASS" {
		return "", false
	}
	// 解析结果仍是分组（如负载均衡子组或环路）时，探测组无法直接选择。
	if _, stillGroup := byName[resolved]; stillGroup {
		return "", false
	}
	if p, ok := snap.Proxies[resolved]; ok {
		if _, isGroup := groupTypes[p.Type]; isGroup {
			return "", false
		}
	}
	return resolved, true
}

// autoCurrent 检测耗时期间可以发生手动操作、重载、子组换点或关闭设置，提交前必须重查。
func (s *Service) autoCurrent(group string, r *autoSwitchRun, cfg model.AutoSwitchSettings) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.autoCurrentLocked(group, r, cfg)
}
func (s *Service) autoCurrentLocked(group string, r *autoSwitchRun, cfg model.AutoSwitchSettings) bool {
	if s.autoRuns[group] != r || !reflect.DeepEqual(s.state.settings.AutoSwitch, cfg) || s.state.st.Core != model.CoreRunning || s.state.settings.Mode == model.ModeDirect {
		return false
	}
	for _, g := range s.state.proxies.Groups {
		if g.Name == group {
			return g.Now == r.node
		}
	}
	return false
}

// autoCheckValidLocked 在基础任务校验之外，复核嵌套子组解析链未变，并在带宽原因下复核低速窗口未中断。
func (s *Service) autoCheckValidLocked(group string, r *autoSwitchRun, cfg model.AutoSwitchSettings, probeNode string, checkLow bool, lowGen uint64) bool {
	if !s.autoCurrentLocked(group, r, cfg) {
		return false
	}
	if checkLow && r.lowGen != lowGen {
		return false
	}
	if probeNode != "" {
		resolved, ok := resolveAutoProbeNodeLocked(s.state.proxies, r.node)
		if !ok || resolved != probeNode {
			return false
		}
	}
	return true
}

func (s *Service) autoCheckValid(group string, r *autoSwitchRun, cfg model.AutoSwitchSettings, probeNode string, checkLow bool, lowGen uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.autoCheckValidLocked(group, r, cfg, probeNode, checkLow, lowGen)
}

// autoWait 只用于可疑节点的确认轮次，服务停止时立即取消。
func autoWait(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// autoDownloadNetworkError 标识下载传输失败；候选可跳过，但不代表当前节点已确认低速。
type autoDownloadNetworkError struct {
	error
}

func (e *autoDownloadNetworkError) Unwrap() error { return e.error }

// measureAutoDownload 限量读取正文，压缩、短文件和错误状态均不是有效带宽样本。
func measureAutoDownload(ctx context.Context, client *http.Client, address string) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return 0, fmt.Errorf(i18n.T("下载测试地址无效：%w"), err)
	}
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Cache-Control", "no-cache")
	req.Header.Set("Range", "bytes=0-4194303")
	resp, err := client.Do(req)
	if err != nil {
		return 0, &autoDownloadNetworkError{fmt.Errorf(i18n.T("下载测试请求失败：%w"), err)}
	}
	defer resp.Body.Close()
	if (resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent) || (resp.Header.Get("Content-Encoding") != "" && resp.Header.Get("Content-Encoding") != "identity") {
		return 0, fmt.Errorf(i18n.T("下载测试源响应无效（HTTP %d）"), resp.StatusCode)
	}
	start := time.Now()
	n, err := io.CopyN(io.Discard, resp.Body, autoDownloadBytes)
	elapsed := time.Since(start).Seconds()
	// 到达10秒且仍在收取正文是有效低速样本；其他中途错误不冒充带宽不足。
	if err != nil && !(n > 0 && ctx.Err() == context.DeadlineExceeded) {
		var networkErr net.Error
		if errors.As(err, &networkErr) {
			return 0, &autoDownloadNetworkError{fmt.Errorf(i18n.T("下载测试样本不足或中断：%w"), err)}
		}
		return 0, fmt.Errorf(i18n.T("下载测试样本不足或中断：%w"), err)
	}
	return int64(float64(n) / max(elapsed, 0.000001)), nil
}
