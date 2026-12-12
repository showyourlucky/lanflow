package app

import (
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
	return c
}

// autoSwitchRun 属于一个分组，由 Service.mu 保护；指针身份用来使旧任务失效。
type autoSwitchRun struct {
	node                                         string
	lowSince, lastSample, cooldown, lastDownload time.Time
	busy, errorPending                           bool
	status                                       string
	retryReason                                  string
	cancel                                       context.CancelFunc
}

type autoDownloadResult struct {
	at    time.Time
	speed int64
	err   error
}

// observe 只观察当前节点的真实业务连接；低流量从不直接执行切换。
func (r *autoSwitchRun) observe(now time.Time, g model.ProxyGroup, conns []model.Connection, cfg model.AutoSwitchSettings) bool {
	if r.node != g.Now {
		*r = autoSwitchRun{node: g.Now, cooldown: now.Add(time.Duration(cfg.CooldownSeconds) * time.Second)}
	}
	if !r.lastSample.IsZero() && now.Sub(r.lastSample) > 15*time.Second {
		r.lowSince = time.Time{}
	}
	r.lastSample = now
	var speed int64
	active := false
	for _, c := range conns {
		if c.IsInner() || c.CaptureReturn || slices.Contains(c.Chains, probeGroup) {
			continue
		}
		chains := c.Chains
		if c.CaptureLeg {
			chains = c.CaptureReturnChains
		}
		// 链路已按外层分组到节点排列，紧邻成员才能代表该组当前选择；末位可能是子组的节点。
		index := slices.Index(chains, g.Name)
		if index < 0 || index+1 >= len(chains) || chains[index+1] != g.Now {
			continue
		}
		active = active || c.Download > 0
		speed += max(0, c.DownSpeed)
	}
	if !active || speed >= int64(cfg.LowSpeedKiB)*1024 {
		r.lowSince = time.Time{}
		if active {
			if r.retryReason != "" {
				r.errorPending = false
			}
			r.retryReason = ""
		}
		return false
	}
	if r.lowSince.IsZero() {
		r.lowSince = now
	}
	return !r.busy && !now.Before(r.cooldown) && now.Sub(r.lowSince) >= time.Duration(cfg.LowSeconds)*time.Second && (r.lastDownload.IsZero() || now.Sub(r.lastDownload) >= 5*time.Minute)
}

// autoCandidates 保留核心提供的成员顺序，只选择可以直接固定的具体节点。
func autoCandidates(g model.ProxyGroup, px model.ProxySnapshot) []string {
	var out []string
	start := slices.Index(g.All, g.Now)
	for i := 1; i <= len(g.All); i++ {
		name := g.All[(start+i)%len(g.All)]
		p, ok := px.Proxies[name]
		_, group := groupTypes[p.Type]
		if !ok || group || name == g.Now || name == "DIRECT" || name == "REJECT" || slices.Contains(out, name) {
			continue
		}
		out = append(out, name)
	}
	return out
}

// autoObserveLocked 在连接快照更新时运行，不增加定时网络请求；调用方持有 mu。
func (s *Service) autoObserveLocked(now time.Time, conns []model.Connection) {
	if s.state.st.Core != model.CoreRunning || s.state.settings.Mode == model.ModeDirect {
		return
	}
	cfg := s.state.settings.AutoSwitch
	if len(cfg.Groups) == 0 {
		return
	}
	if s.autoRuns == nil {
		s.autoRuns = map[string]*autoSwitchRun{}
	}
	for _, g := range s.state.proxies.Groups {
		if !slices.Contains(cfg.Groups, g.Name) {
			continue
		}
		r := s.autoRuns[g.Name]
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
		low := r.observe(now, g, conns, cfg)
		fromError := r.errorPending && !r.busy && !now.Before(r.cooldown)
		// 带宽备用重试沿用业务连接门槛；空闲时保留待重试状态但不发送下载请求。
		if r.retryReason == i18n.T("下载速度持续低于阈值") && r.lowSince.IsZero() {
			fromError = false
		}
		if !low && !fromError {
			continue
		}
		r.busy = true
		r.errorPending = false
		r.status = i18n.T("正在确认节点状态")
		name := g.Name
		s.goBackground(func() { s.autoCheck(name, r, cfg, low) })
	}
}

// autoLogLocked 仅接受带明确 group[node] 归属的拨号失败，普通日志不会触发探测。
func (s *Service) autoLogLocked(level, payload string) {
	if level != "warning" && level != "error" {
		return
	}
	if !strings.Contains(payload, "dial") || (!strings.Contains(payload, "error") && !strings.Contains(payload, "failed") && !strings.Contains(payload, "timeout")) {
		return
	}
	for _, g := range s.state.proxies.Groups {
		if g.Now == "" || !slices.Contains(s.state.settings.AutoSwitch.Groups, g.Name) {
			continue
		}
		if !strings.Contains(payload, "using "+g.Name+"["+g.Now+"]") {
			continue
		}
		if s.autoRuns == nil {
			s.autoRuns = map[string]*autoSwitchRun{}
		}
		r := s.autoRuns[g.Name]
		if r == nil {
			r = &autoSwitchRun{node: g.Now}
			s.autoRuns[g.Name] = r
		}
		r.errorPending = true
	}
}

// resetAutoLocked 通过替换运行记录撤销旧结果，不改变用户保存的启用列表。
func (s *Service) resetAutoLocked() {
	for _, r := range s.autoRuns {
		if r.cancel != nil {
			r.cancel()
		}
	}
	s.autoRuns = nil
	s.autoDownloads = nil
	s.autoEpoch++
}

// manualAutoLocked 手动操作后继续开启，只重置计数并给予用户选择冷却期。
func (s *Service) manualAutoLocked(group, node string) {
	if s.autoRuns == nil {
		s.autoRuns = map[string]*autoSwitchRun{}
	}
	if r := s.autoRuns[group]; r != nil && r.cancel != nil {
		r.cancel()
	}
	s.autoRuns[group] = &autoSwitchRun{node: node, cooldown: s.d.now().Add(time.Duration(s.state.settings.AutoSwitch.CooldownSeconds) * time.Second), status: i18n.T("手动操作后冷却中")}
}

// autoCurrent 检测耗时期间可以发生手动操作、重载或关闭设置，提交前必须重查。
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
