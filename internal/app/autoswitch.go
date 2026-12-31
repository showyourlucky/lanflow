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
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"lanflow/internal/i18n"
	"lanflow/internal/model"
)

const autoDownloadBytes = 4 << 20

// 共享样本、分组下载配额和界面提示都以采样时间为起点。
const autoDownloadCooldown = 5 * time.Minute

const (
	autoStallDuration     = 10 * time.Second        // 同一目标挂起无有效回包的触发时长
	autoZeroCloseWindow   = 30 * time.Second        // 同一目标异常关闭的统计时间窗
	autoZeroCloseCount    = 2                       // 时间窗内异常关闭达到该次数时触发连通确认
	autoMinProgressBps    = 1024                    // 活跃连接视为有效下载回包的最低速率（1 KiB/s），过滤偶发几十字节滴水/控制帧
	autoTinyCloseBytes    = 16 << 10                // 握手少量回包后超时关闭的下载上限（16 KiB，覆盖 TLS 证书链与极小错误响应）
	autoTinyCloseMinAge   = 5 * time.Second         // 少量回包关闭须持续挂起且存活 ≥ 5 秒才计为超时失败，避免误伤正常短 API 与空闲 Keep-Alive
	autoTargetMaxEntries  = 64                      // 单组按目标追踪表的最大条目数，防止高并发下内存无界增长
	autoTargetProbeMax    = 8                       // 目标级 A/B 差分对照最多检查的通用健康候选数
	autoDeadTargetTTL     = 10 * time.Minute        // 已确认在备用节点同样不可达的目标负缓存时长，防止死站重连引发周期探测风暴
	autoSlowTTFBWait      = 3500 * time.Millisecond // 单连接发请求后零回包达到该时长计为一次慢首包（填补网页转圈但未满 10s 假活的盲区）
	autoSlowTTFBWindow    = 30 * time.Second        // 多连接慢首包的滑窗统计时长
	autoSlowTTFBCount     = 3                       // 时间窗内达到该数量的独立慢首包连接时触发轻量延迟择优确认
	autoDownloadEarlyStop = 4 * time.Second         // 下载复测持续满该时长且实时均速不足阈值一半时提前结束单轮采样
)

// autoTargetState 记录单个目标在当前节点上的假活（有发无收）与零回包关闭状态。
type autoTargetState struct {
	stallSince time.Time
	closedAt   []time.Time
	lastSeen   time.Time
}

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
	logTarget                                    string // 最近一次拨号失败日志解析出的外网目标 host:port（供差分对照）
	hardLogPending                               bool   // 最近一次拨号失败是否为明确的连接超时，允许优先做目标差分
	stallPending                                 bool   // 通道占用短重试期间保留的假活待办
	stallTarget                                  string // 与 stallPending 绑定的外网目标 host:port
	slowPending                                  bool   // 通道占用短重试期间保留的多连接慢首包待办
	wakeAt                                       time.Time
	slowFirstSeen                                map[string]time.Time // 当前正处于发请求零回包等待态的连接首次观察时间
	slowCounted                                  map[string]time.Time // 滑窗内已计入过慢首包的连接去重表
	slowHits                                     []time.Time          // 滑窗内命中的慢首包时间戳列表
	targets                                      map[string]*autoTargetState
	targetFailures                               map[string]time.Time // 节点-目标失败降权，避免同一节点反复探测已确认不可达的目标
	deadTargets                                  map[string]time.Time // 当前节点已确认全网/备用节点同样不可达的目标负缓存
	status                                       string
	probeNode                                    string // 最近观察到的实际探测节点，子组换点或失效时中断低速窗口并递代
	retryReason                                  string
	retryProbeNode                               string // 与 retryReason 绑定的确认时实际探测节点，防止子组换点后沿用旧故障
	lastDownloadProbeNode                        string // 与 lastDownload 绑定的实际探测节点，子组换点后清空旧节点组内配额
	// 固定失效回退到健康未降权子组且无可用普通直属候选而被保留时，绑定当前回退态（原固定目标、实际叶、外组成员列表与降权版本）；
	// 同一回退态下有真实业务异常信号时先放行普通检查，避免固定回退反复抢占造成调度饥饿。
	fixedRetainedTarget  string
	fixedRetainedProbe   string
	fixedRetainedMembers []string
	fixedRetainedDepVer  uint64
	cancel               context.CancelFunc
}

// clearFixedRetained 清除当前运行记录上绑定的健康子组保留标记，避免跨状态或跨变更残留。
func (r *autoSwitchRun) clearFixedRetained() {
	if r == nil {
		return
	}
	r.fixedRetainedTarget = ""
	r.fixedRetainedProbe = ""
	r.fixedRetainedMembers = nil
	r.fixedRetainedDepVer = 0
}

// matchesFixedRetained 判断当前固定回退态是否仍与此前已确认保留的健康子组完全一致。
func (r *autoSwitchRun) matchesFixedRetained(fixed, probe string, members []string, depVer uint64) bool {
	return r != nil &&
		fixed != "" &&
		probe != "" &&
		r.fixedRetainedTarget == fixed &&
		r.fixedRetainedProbe == probe &&
		r.fixedRetainedDepVer == depVer &&
		slices.Equal(r.fixedRetainedMembers, members)
}

// autoCheckDispatch 保存调度锁内捕获的触发来源，防止派发到取锁间隙丢失触发源或吞掉同帧真实日志。
type autoCheckDispatch struct {
	probeNode       string   // 派发时解析出的实际节点，不能用后续连接帧更新过的 r.probeNode 代替
	low             bool     // 本轮是否由持续低速窗口触发
	fromLog         bool     // 本轮是否消费了独立到达的拨号失败日志
	fromStall       bool     // 本轮是否由目标级假活/零回包触发
	fromSlowTTFB    bool     // 本轮是否由多连接慢首包（网页加载转圈慢）触发
	target          string   // 触发来源携带的外网目标 host:port，供目标级 A/B 差分对照使用
	fixedFallback   string   // 固定节点失效回退时的原固定节点名（g.Fixed），非空表示固定回退接管
	excludeNode     string   // 普通检查路径须额外排除的直属成员（健康子组保留期间仍失效的原固定目标 g.Fixed，同时作为在途固定锚点）
	retainedMembers []string // 保留态普通检查派发时的外组成员快照，用于提交、负缓存与重试写入前复核成员未变
	retryReason     string   // 派发时已有的重试原因
	retryProbeNode  string   // 与 retryReason 绑定的确认时实际节点
	lowGen          uint64   // 派发时的低速窗口代次
	logSeq          uint64   // 派发时的拨号失败日志序号
	hardFailure     bool     // 派发时捕获的明确连接超时信号
}

type autoDownloadResult struct {
	at    time.Time
	speed int64
	err   error
}

// autoConnMatchesPath 校验连接是否属于当前分组选择链（排除内部 hop、抓包回流、探测组及旧节点连接）。
func autoConnMatchesPath(c model.Connection, path []string) bool {
	if len(path) == 0 || c.IsInner() || c.CaptureReturn || slices.Contains(c.Chains, probeGroup) {
		return false
	}
	chains := c.Chains
	if c.CaptureLeg {
		chains = c.CaptureReturnChains
	}
	// 子组换点后旧连接仍可能存活。从本组起逐项核对到实际节点，排除旧连接的流量。
	index := slices.Index(chains, path[0])
	return index >= 0 && len(chains)-index >= len(path) && slices.Equal(chains[index:index+len(path)], path)
}

// normalizeAutoTarget 将连接或日志中的目标规范化为可探测的外网 host:port；
// 私网、回环、本地域名或非法端口返回空串，避免探测内网地址。
func normalizeAutoTarget(host, dstIP string) string {
	raw := strings.TrimSpace(host)
	h, port, err := net.SplitHostPort(raw)
	if err != nil {
		return ""
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 1 || p > 65535 {
		return ""
	}
	h = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(h)), ".")
	if h == "" {
		h = strings.TrimSpace(dstIP)
	}
	if h == "" {
		return ""
	}
	portStr := strconv.Itoa(p)
	if ip := net.ParseIP(h); ip != nil {
		if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() || ip.IsMulticast() {
			return ""
		}
		return net.JoinHostPort(ip.String(), portStr)
	}
	if h == "localhost" || strings.HasSuffix(h, ".localhost") || strings.HasSuffix(h, ".local") || strings.HasSuffix(h, ".lan") || strings.HasSuffix(h, ".internal") {
		return ""
	}
	if strings.ContainsAny(h, " \t\r\n/\\") {
		return ""
	}
	return net.JoinHostPort(h, portStr)
}

const autoUDPTargetPrefix = "udp:"

// autoConnTargetKey 返回连接用于目标级假活追踪的规范键；UDP 53（DNS）跳过不计入。
// 非 53 端口的 UDP 连接添加 "udp:" 前缀与 TCP 目标分桶隔离，触发时仅走通用确认而不喂给纯 TCP 差分探针。
func autoConnTargetKey(c model.Connection) (key string, skip bool) {
	isUDP := strings.EqualFold(c.Network, "udp")
	if isUDP {
		if _, port, err := net.SplitHostPort(strings.TrimSpace(c.Host)); err == nil && port == "53" {
			return "", true
		}
	}
	norm := normalizeAutoTarget(c.Host, c.DstIP)
	if isUDP {
		if norm == "" {
			return autoUDPTargetPrefix, false
		}
		return autoUDPTargetPrefix + norm, false
	}
	return norm, false
}

// autoProbeTargetFromKey 提取可供 TCP CONNECT 差分探测的外网目标；UDP 桶键返回空串以避免协议错配。
func autoProbeTargetFromKey(key string) string {
	if strings.HasPrefix(key, autoUDPTargetPrefix) {
		return ""
	}
	return key
}

// deadTargetCooling 判断目标是否处于“备用节点同样不可达”的短期负缓存有效期内。
func (r *autoSwitchRun) deadTargetCooling(now time.Time, target string) bool {
	if r == nil || target == "" || len(r.deadTargets) == 0 {
		return false
	}
	at, ok := r.deadTargets[target]
	return ok && !now.Before(at) && now.Sub(at) < autoDeadTargetTTL
}

// recordDeadTarget 记录已在当前节点和健康备用节点上均确认不可达的目标，并裁剪淘汰过期或超限条目。
func (r *autoSwitchRun) recordDeadTarget(now time.Time, target string) {
	if r == nil || target == "" {
		return
	}
	if r.deadTargets == nil {
		r.deadTargets = map[string]time.Time{}
	}
	for k, at := range r.deadTargets {
		if now.Sub(at) >= autoDeadTargetTTL {
			delete(r.deadTargets, k)
		}
	}
	r.deadTargets[target] = now
	for len(r.deadTargets) > autoTargetMaxEntries {
		var oldestKey string
		var oldestAt time.Time
		first := true
		for k, at := range r.deadTargets {
			if first || at.Before(oldestAt) {
				first = false
				oldestKey = k
				oldestAt = at
			}
		}
		delete(r.deadTargets, oldestKey)
	}
}

// targetFailureKey 组合节点与目标，避免一个站点失败影响该节点访问其他站点或其他节点。
func targetFailureKey(node, target string) string {
	return node + "\x00" + target
}

// targetFailureCooling 判断指定节点访问指定目标的失败记录是否仍在降权期内。
func (r *autoSwitchRun) targetFailureCooling(now time.Time, node, target string) bool {
	if r == nil || node == "" || target == "" || len(r.targetFailures) == 0 {
		return false
	}
	at, ok := r.targetFailures[targetFailureKey(node, target)]
	return ok && !now.Before(at) && now.Sub(at) < autoDeadTargetTTL
}

// recordTargetFailure 记录节点-目标失败，并复用目标负缓存时长与容量上限控制记录增长。
func (r *autoSwitchRun) recordTargetFailure(now time.Time, node, target string) {
	if r == nil || node == "" || target == "" {
		return
	}
	if r.targetFailures == nil {
		r.targetFailures = map[string]time.Time{}
	}
	for key, at := range r.targetFailures {
		if at.After(now) || now.Sub(at) >= autoDeadTargetTTL {
			delete(r.targetFailures, key)
		}
	}
	r.targetFailures[targetFailureKey(node, target)] = now
	for len(r.targetFailures) > autoTargetMaxEntries {
		var oldestKey string
		var oldestAt time.Time
		first := true
		for key, at := range r.targetFailures {
			if first || at.Before(oldestAt) {
				first = false
				oldestKey = key
				oldestAt = at
			}
		}
		delete(r.targetFailures, oldestKey)
	}
}

// clearTargetFailure 在该节点成功访问目标后解除对应的节点-目标降权。
func (r *autoSwitchRun) clearTargetFailure(node, target string) {
	if r == nil || node == "" || target == "" || len(r.targetFailures) == 0 {
		return
	}
	delete(r.targetFailures, targetFailureKey(node, target))
}

// clearDeadTarget 在观察到目标恢复下载回包时立即解除死站负缓存。
func (r *autoSwitchRun) clearDeadTarget(target string) {
	if r == nil || target == "" || len(r.deadTargets) == 0 {
		return
	}
	delete(r.deadTargets, target)
}

// observe 只观察当前节点的真实业务连接；低流量从不直接执行切换。
// 成员变化时的取消旧任务与替换指针由 autoObserveLocked 统一负责，此处不再原地覆写。
func (r *autoSwitchRun) observe(now time.Time, path []string, conns []model.Connection, cfg model.AutoSwitchSettings) bool {
	if !r.lastSample.IsZero() && now.Sub(r.lastSample) > 15*time.Second {
		if !r.lowSince.IsZero() {
			r.lowSince = time.Time{}
			r.lowGen++
		}
		// 休眠或长间隙后同步清空挂起计时，防止跨休眠时段误算为持续挂起无回包。
		for _, st := range r.targets {
			st.stallSince = time.Time{}
		}
		r.wakeAt = now
		r.slowFirstSeen = nil
		r.slowHits = nil
	}
	r.lastSample = now
	var speed int64
	active := false
	for _, c := range conns {
		if !autoConnMatchesPath(c, path) {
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

// isAutoFailedClose 判断已关闭连接是否属于异常失败关闭：
// 1. 有上行且完全零回包（Upload > 0 && Download == 0）；
// 2. 已有少量回包（如 TLS 握手 < 16 KiB），但在当前目标已挂起 ≥ 5 秒且连接存活 ≥ 5 秒后超时断开。
// 正常短 API（< 5 秒完成）与正常空闲 Keep-Alive（未点亮挂起）均返回 false。
func isAutoFailedClose(c model.Connection, st *autoTargetState, now time.Time) bool {
	if c.Upload <= 0 {
		return false
	}
	if c.Download == 0 {
		return true
	}
	if c.Download >= autoTinyCloseBytes || c.Start.IsZero() || st == nil || st.stallSince.IsZero() {
		return false
	}
	end := c.ClosedAt
	if end.IsZero() {
		end = now
	}
	return end.Sub(c.Start) >= autoTinyCloseMinAge && now.Sub(st.stallSince) >= autoTinyCloseMinAge
}

// observeTargets 按目标 host:port 追踪当前选择链上的假活连接：
//  1. 建连零回包（Upload > 0 && Download == 0）或已建连后发出新请求无有效回包（UpSpeed > 0 && DownSpeed < 1 KiB/s）点亮挂起，
//     只要该目标仍有活跃连接且持续无有效回包（DownSpeed < 1 KiB/s）满 10 秒即命中；纯空闲 Keep-Alive 长连接不会点亮；
//  2. 30 秒内同一目标连续 ≥ 2 条异常关闭（零回包关闭，或挂起 ≥ 5 秒且下载 < 16 KiB 的超时关闭）也命中；
//
// 同组其他页面的正常流量不会掩盖卡死目标；命中后返回触发目标并清理该目标计数。
func (r *autoSwitchRun) observeTargets(now time.Time, path []string, conns, closed []model.Connection) (string, bool) {
	if len(path) == 0 {
		r.targets = nil
		return "", false
	}
	downProgress := map[string]bool{}
	hasActive := map[string]bool{}
	stalled := map[string]bool{}
	closedZeros := map[string]int{}
	for _, c := range conns {
		if !autoConnMatchesPath(c, path) {
			continue
		}
		key, skip := autoConnTargetKey(c)
		if skip {
			continue
		}
		hasActive[key] = true
		if c.DownSpeed >= autoMinProgressBps {
			downProgress[key] = true
		} else if (c.Upload > 0 && c.Download == 0) || (c.UpSpeed > 0 && c.DownSpeed < autoMinProgressBps) {
			stalled[key] = true
		}
	}
	for _, c := range closed {
		if !autoConnMatchesPath(c, path) {
			continue
		}
		key, skip := autoConnTargetKey(c)
		if skip {
			continue
		}
		var st *autoTargetState
		if r.targets != nil {
			st = r.targets[key]
		}
		if isAutoFailedClose(c, st, now) {
			closedZeros[key]++
		} else if c.Download > 0 {
			downProgress[key] = true
		}
	}
	for key := range downProgress {
		delete(r.targets, key)
		target := autoProbeTargetFromKey(key)
		r.clearDeadTarget(target)
		// 收到该目标的真实下载回包说明当前节点已恢复可访问，同步解除对应的节点-目标失败冷却。
		r.clearTargetFailure(r.probeNode, target)
	}
	ensure := func(key string) *autoTargetState {
		if r.targets == nil {
			r.targets = map[string]*autoTargetState{}
		}
		st := r.targets[key]
		if st == nil {
			st = &autoTargetState{}
			r.targets[key] = st
		}
		st.lastSeen = now
		return st
	}
	for key := range stalled {
		if downProgress[key] || r.deadTargetCooling(now, autoProbeTargetFromKey(key)) {
			continue
		}
		st := ensure(key)
		if st.stallSince.IsZero() {
			st.stallSince = now
		}
	}
	for key, count := range closedZeros {
		if downProgress[key] || r.deadTargetCooling(now, autoProbeTargetFromKey(key)) {
			continue
		}
		st := ensure(key)
		for range count {
			st.closedAt = append(st.closedAt, now)
		}
	}
	var hitKey string
	var hitAt time.Time
	hit := false
	for key, st := range r.targets {
		// 仅当该目标已无活跃连接时清空挂起计时；已点亮挂起且活跃连接仍在干等回包（UpSpeed 归 0、DownSpeed 仍 0）则继续计时。
		if !stalled[key] && (!hasActive[key] || st.stallSince.IsZero()) {
			st.stallSince = time.Time{}
		} else if hasActive[key] && !st.stallSince.IsZero() {
			st.lastSeen = now
		}
		if len(st.closedAt) > 0 {
			keep := st.closedAt[:0]
			for _, ts := range st.closedAt {
				if now.Sub(ts) <= autoZeroCloseWindow {
					keep = append(keep, ts)
				}
			}
			st.closedAt = keep
		}
		if st.stallSince.IsZero() && len(st.closedAt) == 0 {
			delete(r.targets, key)
			continue
		}
		if r.deadTargetCooling(now, autoProbeTargetFromKey(key)) {
			delete(r.targets, key)
			continue
		}
		if now.Sub(st.lastSeen) > 2*autoZeroCloseWindow {
			delete(r.targets, key)
			continue
		}
		stallHit := !st.stallSince.IsZero() && now.Sub(st.stallSince) >= autoStallDuration
		closeHit := len(st.closedAt) >= autoZeroCloseCount
		if !stallHit && !closeHit {
			continue
		}
		// 优先选择带明确外网 TCP host:port 的目标，同级别按更早出现优先。
		candAt := st.lastSeen
		if stallHit {
			candAt = st.stallSince
		} else if len(st.closedAt) > 0 {
			candAt = st.closedAt[0]
		}
		candProbe := autoProbeTargetFromKey(key)
		hitProbe := autoProbeTargetFromKey(hitKey)
		if !hit || (hitProbe == "" && candProbe != "") || ((hitProbe == "") == (candProbe == "") && candAt.Before(hitAt)) {
			hit = true
			hitKey = key
			hitAt = candAt
		}
	}
	r.trimAutoTargets()
	if !hit {
		return "", false
	}
	if st := r.targets[hitKey]; st != nil {
		st.stallSince = time.Time{}
		st.closedAt = nil
		delete(r.targets, hitKey)
	}
	return autoProbeTargetFromKey(hitKey), true
}

// trimAutoTargets 限制单组目标追踪表规模，超出上限时淘汰最近最少活跃条目。
func (r *autoSwitchRun) trimAutoTargets() {
	for len(r.targets) > autoTargetMaxEntries {
		var oldestKey string
		var oldestAt time.Time
		first := true
		for k, st := range r.targets {
			if first || st.lastSeen.Before(oldestAt) {
				first = false
				oldestKey = k
				oldestAt = st.lastSeen
			}
		}
		delete(r.targets, oldestKey)
	}
}

// autoSlowConnKey 生成用于多连接慢首包去重的连接键；优先使用内核连接 ID，兼容未填 ID 的测试夹具。
func autoSlowConnKey(c model.Connection, idx int) string {
	if c.ID != "" {
		return c.ID
	}
	return fmt.Sprintf("%s|%s|%d|%d", strings.TrimSpace(c.Host), strings.TrimSpace(c.SourcePort), c.Start.UnixNano(), idx)
}

// observeSlowTTFB 观察间歇浏览网页/调用 API 时的多连接慢首包（发请求后超 3.5 秒仍零回包）：
// 填补“未断连、非持续大下载、单连接未满 10 秒假活，但打开页面普遍转圈卡顿”的感知盲区；
// 纯空闲 Keep-Alive 长连接（Download > 0）不会计入。30 秒内累计 ≥ 3 条独立连接慢首包时触发。
func (r *autoSwitchRun) observeSlowTTFB(now time.Time, path []string, conns []model.Connection) bool {
	if len(path) == 0 {
		r.slowFirstSeen = nil
		r.slowCounted = nil
		r.slowHits = nil
		return false
	}
	for k, ts := range r.slowCounted {
		if now.Sub(ts) > autoSlowTTFBWindow {
			delete(r.slowCounted, k)
		}
	}
	if len(r.slowHits) > 0 {
		keep := r.slowHits[:0]
		for _, ts := range r.slowHits {
			if now.Sub(ts) <= autoSlowTTFBWindow {
				keep = append(keep, ts)
			}
		}
		r.slowHits = keep
	}
	waitingNow := map[string]bool{}
	for i, c := range conns {
		if !autoConnMatchesPath(c, path) {
			continue
		}
		targetKey, skip := autoConnTargetKey(c)
		if skip || r.deadTargetCooling(now, autoProbeTargetFromKey(targetKey)) {
			continue
		}
		if c.Upload <= 0 || c.Download != 0 {
			continue
		}
		cid := autoSlowConnKey(c, i)
		if _, already := r.slowCounted[cid]; already {
			continue
		}
		waitingNow[cid] = true
		var waited time.Duration
		if !c.Start.IsZero() && (r.wakeAt.IsZero() || !c.Start.Before(r.wakeAt)) && !now.Before(c.Start) && now.Sub(c.Start) <= autoSlowTTFBWindow {
			waited = now.Sub(c.Start)
		} else {
			if r.slowFirstSeen == nil {
				r.slowFirstSeen = map[string]time.Time{}
			}
			first, ok := r.slowFirstSeen[cid]
			if !ok {
				r.slowFirstSeen[cid] = now
				continue
			}
			waited = now.Sub(first)
		}
		if waited >= autoSlowTTFBWait {
			if r.slowCounted == nil {
				r.slowCounted = map[string]time.Time{}
			}
			r.slowCounted[cid] = now
			r.slowHits = append(r.slowHits, now)
			delete(r.slowFirstSeen, cid)
		}
	}
	for cid := range r.slowFirstSeen {
		if !waitingNow[cid] {
			delete(r.slowFirstSeen, cid)
		}
	}
	for len(r.slowFirstSeen) > autoTargetMaxEntries {
		for k := range r.slowFirstSeen {
			delete(r.slowFirstSeen, k)
			break
		}
	}
	for len(r.slowCounted) > autoTargetMaxEntries {
		for k := range r.slowCounted {
			delete(r.slowCounted, k)
			break
		}
	}
	if len(r.slowHits) < autoSlowTTFBCount {
		return false
	}
	r.slowHits = nil
	return true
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

// isManualAutoDeprioritizedLocked 判断节点在指定自动切换组中是否已被手动降权；调用方持有 mu。
func (s *Service) isManualAutoDeprioritizedLocked(group, node string) bool {
	if node == "" {
		return false
	}
	_, ok := s.manualAutoDeprioritized[group][node]
	return ok
}

// isManualAutoDeprioritized 线程安全地检查节点在指定自动切换组中是否已被手动降权。
func (s *Service) isManualAutoDeprioritized(group, node string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.isManualAutoDeprioritizedLocked(group, node)
}

// manualAutoDeprioritizedVersion 返回指定分组当前的手动降权变更版本号。
func (s *Service) manualAutoDeprioritizedVersion(group string) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.manualAutoDeprioritizedVer[group]
}

// autoCandidateRankLocked 将用户手动降权的节点排到自动候选末尾；调用方持有 mu。
func (s *Service) autoCandidateRankLocked(group, node string, now time.Time, maxDelay int) int {
	if s.isManualAutoDeprioritizedLocked(group, node) {
		return maxDelay + 5
	}
	return s.autoRankLocked(node, now, maxDelay)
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
		rank[node] = s.autoCandidateRankLocked(group, node, now, maxDelay)
	}
	s.mu.RUnlock()
	// 同延迟、未知或全部降权时，稳定排序保留从当前节点下一位开始的循环顺序。
	slices.SortStableFunc(nodes, func(a, b string) int { return cmp.Compare(rank[a], rank[b]) })
	return nodes
}

// autoObserveLocked 兼容既有调用方（不含本帧已关闭连接列表）；调用方持有 mu。
func (s *Service) autoObserveLocked(now time.Time, conns []model.Connection) bool {
	return s.autoObserveWithClosedLocked(now, conns, nil)
}

// autoObserveWithClosedLocked 在连接快照更新时运行，不增加定时网络请求；调用方持有 mu。
// 返回值表示本帧是否有手动或下载冷却失效，需要合并发送一次 TopicProxies 通知远端缓存刷新。
func (s *Service) autoObserveWithClosedLocked(now time.Time, conns, closed []model.Connection) bool {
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
		// 识别自动组固定节点不可用并被内核回退（Fixed != Now）的有效状态，跳过未就绪与 COMPATIBLE 占位态。
		fixedFallback := g.CanFix() && g.Fixed != "" && g.Now != "" && g.Now != "COMPATIBLE" && hasLoadedMembers(g.All) && g.Fixed != g.Now
		if r == nil || r.node != g.Now {
			prev := r
			if prev != nil && prev.cancel != nil {
				prev.cancel()
			}
			r = &autoSwitchRun{node: g.Now}
			// 常规成员变化进入冷却；但固定节点刚失效回退到新节点时免除冷却，立即允许接管确认。
			if prev != nil && !(fixedFallback && prev.node == g.Fixed) {
				r.cooldown = now.Add(time.Duration(cfg.CooldownSeconds) * time.Second)
			}
			s.autoRuns[g.Name] = r
		}
		// 嵌套子组实际节点变化或失去单一可解析节点时：中断低速窗口并递代，
		// 同时清空旧节点组内下载配额、目标假活状态与旧故障重试原因（保留旧节点的共享下载缓存）。
		if r.probeNode != "" && (!probeOK || curProbe != r.probeNode) {
			r.lowSince = time.Time{}
			r.lowGen++
			r.targets = nil
			r.deadTargets = nil
			r.slowFirstSeen = nil
			r.slowCounted = nil
			r.slowHits = nil
			r.slowPending = false
			r.stallPending = false
			r.stallTarget = ""
			r.logTarget = ""
			r.hardLogPending = false
			r.clearFixedRetained()
		}
		if probeOK {
			r.probeNode = curProbe
		} else {
			r.probeNode = ""
		}
		// 仅在同一固定回退态（原固定目标、实际叶、外组成员与降权版本均未变化）下维持保留标记；其余情形立即撤销。
		fixedRetained := fixedFallback && probeOK && r.matchesFixedRetained(g.Fixed, curProbe, g.All, s.manualAutoDeprioritizedVer[g.Name])
		if !fixedRetained {
			r.clearFixedRetained()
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
		stallTarget, stalledNow := r.observeTargets(now, path, conns, closed)
		slowNow := r.observeSlowTTFB(now, path, conns)
		// 真实假活/零回包或慢首包信号与拨号失败一样，须清除残留的旧带宽重试原因，避免跳过连通确认或在空闲时触发下载测速。
		if (stalledNow || slowNow) && r.retryReason == i18n.T("下载速度持续低于阈值") {
			r.retryReason = ""
			r.retryProbeNode = ""
			if !r.logPending {
				r.errorPending = false
			}
		}
		ready := !r.busy && !now.Before(r.cooldown)
		fromStall := (stalledNow || r.stallPending) && ready
		fromSlow := (slowNow || r.slowPending) && ready
		if stallTarget == "" && r.stallPending {
			stallTarget = r.stallTarget
		}
		fromError := r.errorPending && ready
		// 带宽备用重试沿用业务连接门槛；空闲时保留待重试状态但不发送下载请求（新拨号日志不受此限）。
		if r.retryReason == i18n.T("下载速度持续低于阈值") && r.lowSince.IsZero() && !r.logPending {
			fromError = false
		}
		hasBusiness := low || fromError || fromStall || fromSlow
		// 首次固定失效回退仍拥有最高接管优先权；同一回退态已确认保留健康子组后，若存在真实业务异常信号，
		// 先放行普通业务检查（并排除仍失效的原固定目标），仅在无业务信号时由固定回退复核。
		fromFixed := fixedFallback && ready && !(fixedRetained && hasBusiness)
		if !hasBusiness && !fromFixed {
			continue
		}
		if fromFixed {
			// 固定失效接管单独派发，不提前清空同帧尚未消费的日志与假活待办。
			dispatch := autoCheckDispatch{
				probeNode:     curProbe,
				fixedFallback: g.Fixed,
				lowGen:        r.lowGen,
				logSeq:        r.logSeq,
				hardFailure:   r.hardLogPending,
			}
			r.busy = true
			r.status = i18n.T("正在确认节点状态")
			name := g.Name
			s.goBackground(func() { s.autoCheckWith(name, r, cfg, dispatch) })
			continue
		}
		// 拨号日志与假活信号均可携带失败目标，供通用探针通过后的 A/B 差分对照使用。
		target := ""
		if r.logPending && fromError && r.logTarget != "" {
			target = r.logTarget
		} else if fromStall && stallTarget != "" {
			target = stallTarget
		}
		excludeNode := ""
		var retainedMembers []string
		if fixedRetained {
			excludeNode = g.Fixed
			retainedMembers = slices.Clone(g.All)
		}
		// 在调度锁内完整捕获触发来源随任务传递，避免派发到任务取锁间隙丢失来源或吞掉同帧真实日志。
		dispatch := autoCheckDispatch{
			probeNode:       curProbe,
			low:             low,
			fromLog:         r.logPending && fromError,
			fromStall:       fromStall,
			fromSlowTTFB:    fromSlow,
			target:          target,
			excludeNode:     excludeNode,
			retainedMembers: retainedMembers,
			retryReason:     r.retryReason,
			retryProbeNode:  r.retryProbeNode,
			lowGen:          r.lowGen,
			logSeq:          r.logSeq,
			hardFailure:     r.hardLogPending,
		}
		r.busy = true
		r.errorPending = false
		r.logPending = false
		r.logTarget = ""
		r.hardLogPending = false
		r.stallPending = false
		r.stallTarget = ""
		r.slowPending = false
		r.status = i18n.T("正在确认节点状态")
		name := g.Name
		s.goBackground(func() { s.autoCheckWith(name, r, cfg, dispatch) })
	}
	return emitProxies
}

// autoDialTarget 先在同一快照中确定完整的拨号目标，再处理规则和进程说明。
func autoDialTarget(payload string, snap model.ProxySnapshot) string {
	target, _ := autoDialEvent(payload, snap)
	return target
}

// autoDialEvent 解析拨号失败日志所属的代理组名与规范化外网 TCP 目标地址（host:port）。
// UDP 拨号失败仍返回组名以触发通用双源健康确认，但不返回目标地址，避免喂入纯 TCP CONNECT 差分探针。
func autoDialEvent(payload string, snap model.ProxySnapshot) (string, string) {
	isTCP := true
	body, ok := strings.CutPrefix(payload, "[TCP] dial ")
	if !ok {
		body, ok = strings.CutPrefix(payload, "[UDP] dial ")
		isTCP = false
	}
	if !ok {
		return "", ""
	}
	left, right, ok := strings.Cut(body, " --> ")
	dest, detail, failed := strings.Cut(right, " error: ")
	if !ok || !failed || dest == "" || detail == "" {
		return "", ""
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
		return "", ""
	}
	source := left[len(target)+1:]
	if rule, match := strings.CutPrefix(source, "(match "); match {
		_, source, _ = strings.Cut(rule, ") ")
	}
	if strings.HasSuffix(source, ")") {
		source, _, _ = strings.Cut(source, "(")
	}
	if source == "" || strings.Contains(source, " ") {
		return "", ""
	}
	if !isTCP {
		return target, ""
	}
	return target, normalizeAutoTarget(dest, "")
}

// isHardAutoDialFailure 判断内核是否明确报告建连超时、远端端口拒连或路由不可达。
// 这类错误已经指向一次真实建连层失败，自动切换应优先做目标级差分，避免再等待完整通用确认轮次。
func isHardAutoDialFailure(payload string) bool {
	return strings.Contains(payload, "context deadline exceeded") ||
		strings.Contains(payload, "i/o timeout") ||
		strings.Contains(payload, "connection refused") ||
		strings.Contains(payload, "actively refused") ||
		strings.Contains(payload, "network is unreachable") ||
		strings.Contains(payload, "no route to host")
}

// autoNow 安全获取服务时钟，兼容单元测试直接构造的零值 Service。
func (s *Service) autoNow() time.Time {
	if s.d.now != nil {
		return s.d.now()
	}
	return time.Now()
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
	target, dest := autoDialEvent(payload, snap)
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
		// 已确认在当前节点与健康备用节点上均不可达的目标处于负缓存期内时，忽略同一死站的重复拨号日志，避免周期探测风暴。
		if dest != "" && len(r.deadTargets) > 0 && r.deadTargetCooling(s.autoNow(), dest) {
			continue
		}
		// 真实拨号失败必须清除残留的旧带宽重试原因，避免空闲屏障吞掉故障或跳过连接确认。
		if r.retryReason == i18n.T("下载速度持续低于阈值") {
			r.retryReason = ""
			r.retryProbeNode = ""
		}
		r.errorPending = true
		r.logPending = true
		// 仅在携带合法外网 TCP 目标且明确超时时激活快速差分标记；已锁定的硬超时目标不被后续非超时普通日志覆盖错位。
		if dest != "" && isHardAutoDialFailure(payload) {
			r.logTarget = dest
			r.hardLogPending = true
		} else if dest != "" && !r.hardLogPending {
			r.logTarget = dest
		}
		r.logSeq++
	}
}

// autoDispatchFromLogLocked 在实时日志流 onLog 写入拨号失败待办后立即尝试零等待派发检测，
// 消除窗口隐藏到托盘后台（/connections 降频至 3–8 秒一帧）时的无谓等帧延迟。调用方持有 mu。
func (s *Service) autoDispatchFromLogLocked(now time.Time) bool {
	if s.streamCtx == nil || s.state.st.Core != model.CoreRunning || s.state.settings.Mode == model.ModeDirect {
		return false
	}
	cfg := s.state.settings.AutoSwitch
	if len(cfg.Groups) == 0 || len(s.autoRuns) == 0 {
		return false
	}
	dispatched := false
	byName := groupIndex(s.state.proxies)
	for _, g := range s.state.proxies.Groups {
		if !slices.Contains(cfg.Groups, g.Name) {
			continue
		}
		r := s.autoRuns[g.Name]
		if r == nil || !r.logPending || r.busy || now.Before(r.cooldown) || r.commitTarget != "" || r.unfixPending || r.node != g.Now {
			continue
		}
		curProbe, probeOK := resolveAutoProbeNode(s.state.proxies, byName, g.Now)
		if !probeOK || (r.probeNode != "" && curProbe != r.probeNode) {
			continue
		}
		fixedFallback := g.CanFix() && g.Fixed != "" && g.Now != "" && g.Now != "COMPATIBLE" && hasLoadedMembers(g.All) && g.Fixed != g.Now
		fixedRetained := fixedFallback && r.matchesFixedRetained(g.Fixed, curProbe, g.All, s.manualAutoDeprioritizedVer[g.Name])
		// 首次固定节点失效回退保留给连接帧按 fromFixed 独立接管；
		// 同一回退态已确认保留健康子组时，放行实时拨号失败日志立即派发，并排除仍失效的原固定目标。
		if fixedFallback && !fixedRetained {
			continue
		}
		excludeNode := ""
		var retainedMembers []string
		if fixedRetained {
			excludeNode = g.Fixed
			retainedMembers = slices.Clone(g.All)
		}
		r.probeNode = curProbe
		low := !r.lowSince.IsZero() && now.Sub(r.lowSince) >= time.Duration(cfg.LowSeconds)*time.Second && (r.lastDownload.IsZero() || now.Sub(r.lastDownload) >= autoDownloadCooldown)
		dispatch := autoCheckDispatch{
			probeNode:       curProbe,
			low:             low,
			fromLog:         true,
			fromStall:       r.stallPending,
			fromSlowTTFB:    r.slowPending,
			target:          r.logTarget,
			excludeNode:     excludeNode,
			retainedMembers: retainedMembers,
			retryReason:     r.retryReason,
			retryProbeNode:  r.retryProbeNode,
			lowGen:          r.lowGen,
			logSeq:          r.logSeq,
			hardFailure:     r.hardLogPending,
		}
		if dispatch.target == "" && r.stallPending {
			dispatch.target = r.stallTarget
		}
		r.busy = true
		r.errorPending = false
		r.logPending = false
		r.logTarget = ""
		r.hardLogPending = false
		r.stallPending = false
		r.stallTarget = ""
		r.slowPending = false
		r.status = i18n.T("正在确认节点状态")
		name := g.Name
		s.goBackground(func() { s.autoCheckWith(name, r, cfg, dispatch) })
		dispatched = true
	}
	return dispatched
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

// autoFixedFallbackValidLocked 核对自动组仍处于本次接管的固定失效回退态（未恢复也未被外部改写）。
func (s *Service) autoFixedFallbackValidLocked(group, fixed string) bool {
	if fixed == "" {
		return true
	}
	for _, g := range s.state.proxies.Groups {
		if g.Name == group {
			return g.CanFix() && g.Fixed == fixed && g.Now != "" && g.Now != "COMPATIBLE" && g.Fixed != g.Now
		}
	}
	return false
}

// autoRetainedAnchorValidLocked 复核保留态普通检查或候选筛选所依据的原固定失效回退态与外组成员快照未发生变化。
// 非保留态任务（fixed == "" 且 len(members) == 0）直接返回 true，不影响常规普通检查路径。
func (s *Service) autoRetainedAnchorValidLocked(group, fixed string, members []string) bool {
	if fixed == "" && len(members) == 0 {
		return true
	}
	if fixed != "" && !s.autoFixedFallbackValidLocked(group, fixed) {
		return false
	}
	if len(members) == 0 {
		return true
	}
	for _, g := range s.state.proxies.Groups {
		if g.Name == group {
			return slices.Equal(g.All, members)
		}
	}
	return false
}

// autoHandlesFixedFallbackLocked 判断该分组的固定失效回退当前是否由自动切换实时接管（用于在刷新快照时抑制抢跑警告 Toast）。
func (s *Service) autoHandlesFixedFallbackLocked(g model.ProxyGroup) bool {
	if s.state.st.Core != model.CoreRunning || s.state.settings.Mode == model.ModeDirect {
		return false
	}
	return g.CanFix() && g.Fixed != "" && slices.Contains(s.state.settings.AutoSwitch.Groups, g.Name)
}

// autoCanFixMemberLocked 判断 node 是否是 group 中可直接固定的具体节点（非子组、非内置策略）。
func (s *Service) autoCanFixMemberLocked(group, node string) bool {
	if node == "" || node == "DIRECT" || node == "REJECT" {
		return false
	}
	p, ok := s.state.proxies.Proxies[node]
	if !ok {
		return false
	}
	if _, isGroup := groupTypes[p.Type]; isGroup {
		return false
	}
	for _, g := range s.state.proxies.Groups {
		if g.Name == group {
			return slices.Contains(g.All, node)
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

func (s *Service) autoCheckValidWithRetained(group string, r *autoSwitchRun, cfg model.AutoSwitchSettings, probeNode string, checkLow bool, lowGen uint64, retainedFixed string, retainedMembers []string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.autoCheckValidLocked(group, r, cfg, probeNode, checkLow, lowGen) &&
		s.autoRetainedAnchorValidLocked(group, retainedFixed, retainedMembers)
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
	return measureAutoDownloadWithLimit(ctx, client, address, 0)
}

// measureAutoDownloadWithLimit 在限量读取 4MiB 样本的基础上，当提供正阈值 minSpeedBps 时支持低速早停：
// 若正文传输已持续满 4 秒且实时平均吞吐不足阈值一半，提前结束采样以缩短低速确认耗时并节省测速流量。
func measureAutoDownloadWithLimit(ctx context.Context, client *http.Client, address string, minSpeedBps int64) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	readCtx, cancelRead := context.WithCancel(ctx)
	defer cancelRead()
	req, err := http.NewRequestWithContext(readCtx, http.MethodGet, address, nil)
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
	var n int64
	var readErr error
	var received atomic.Int64
	var earlyStopped atomic.Bool
	stopWatch := make(chan struct{})
	watchDone := make(chan struct{})
	if minSpeedBps > 0 {
		go func() {
			defer close(watchDone)
			timer := time.NewTimer(autoDownloadEarlyStop)
			defer timer.Stop()
			select {
			case <-stopWatch:
				return
			case <-timer.C:
				// 仅在至少收到 1 字节正文后才允许 4 秒低速早停；零字节阻塞继续走既有超时网络错误逻辑。
				if got := received.Load(); got > 0 && float64(got)/time.Since(start).Seconds() < float64(minSpeedBps)*0.5 {
					earlyStopped.Store(true)
					cancelRead()
				}
			}
		}()
	} else {
		close(watchDone)
	}
	buf := make([]byte, 32<<10)
	for n < autoDownloadBytes {
		want := min(int64(len(buf)), autoDownloadBytes-n)
		nr, rerr := resp.Body.Read(buf[:want])
		if nr > 0 {
			n += int64(nr)
			received.Store(n)
			if minSpeedBps > 0 && n < autoDownloadBytes {
				if elapsed := time.Since(start); elapsed >= autoDownloadEarlyStop && float64(n)/elapsed.Seconds() < float64(minSpeedBps)*0.5 {
					earlyStopped.Store(true)
					break
				}
			}
		}
		if rerr != nil {
			if rerr == io.EOF && n >= autoDownloadBytes {
				readErr = nil
			} else {
				readErr = rerr
			}
			break
		}
	}
	close(stopWatch)
	<-watchDone
	elapsed := time.Since(start).Seconds()
	// 到达10秒且仍在收取正文，或已满4秒收到正文且确认不足半速提前早停，均是有效低速样本；其他中途错误不冒充带宽不足。
	if readErr != nil && !(n > 0 && earlyStopped.Load()) && !(n > 0 && ctx.Err() == context.DeadlineExceeded) {
		var networkErr net.Error
		if errors.As(readErr, &networkErr) {
			return 0, &autoDownloadNetworkError{fmt.Errorf(i18n.T("下载测试样本不足或中断：%w"), readErr)}
		}
		return 0, fmt.Errorf(i18n.T("下载测试样本不足或中断：%w"), readErr)
	}
	return int64(float64(n) / max(elapsed, 0.000001)), nil
}
