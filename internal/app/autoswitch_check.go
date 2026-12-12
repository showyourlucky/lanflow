package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"lanflow/internal/i18n"
	"lanflow/internal/model"
)

// 冷却只限制当前节点的下载，不能阻止遍历其他候选。
var errAutoDownloadCooling = i18n.Error("下载检测冷却中")

// 探测通道被其他动作占用时让出本轮，随业务快照重试，不惩罚节点。
var errAutoProbeBusy = i18n.Error("其他检测占用通道，稍后重试")

// autoCheck 仅由业务异常启动；复用独立通道，忙时放弃本轮而不惩罚节点。
func (s *Service) autoCheck(group string, r *autoSwitchRun, cfg model.AutoSwitchSettings, download bool) {
	status := i18n.T("监测中")
	retrySoon := false
	defer func() {
		s.mu.Lock()
		if s.autoRuns[group] == r {
			r.busy = false
			r.status = status
			if retrySoon {
				r.cooldown = s.d.now().Add(2 * time.Second)
				r.errorPending = !download
			} else {
				r.lowSince = time.Time{}
				r.cooldown = s.d.now().Add(time.Duration(cfg.CooldownSeconds) * time.Second)
			}
		}
		s.mu.Unlock()
		s.em.emit(TopicProxies)
	}()
	s.mu.RLock()
	parent := s.streamCtx
	s.mu.RUnlock()
	if parent == nil {
		return
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	s.mu.Lock()
	current := s.autoCurrentLocked(group, r, cfg)
	if current {
		r.cancel = cancel
	}
	reason := r.retryReason
	s.mu.Unlock()
	if !current {
		return
	}
	s.em.emit(TopicProxies)
	var err error
	if reason == "" {
		reason, err = s.autoConfirm(ctx, r.node, cfg, download)
	}
	// 只有实际执行或复用过下载结果才消耗本组配额。
	s.mu.Lock()
	if cached, ok := s.autoDownloads[r.node]; ok && s.autoRuns[group] == r {
		r.lastDownload = cached.at
	}
	s.mu.Unlock()
	if err != nil {
		// 通道被占用不是节点问题：让出本轮并静默重试，避免刷警告日志。
		retrySoon = errors.Is(err, errAutoProbeBusy)
		status = err.Error()
		if !retrySoon {
			s.alog.Warnf(i18n.T("分组「%s」自动切换检测未完成：%v"), group, err)
		}
		return
	}
	if reason == "" {
		return
	}
	s.mu.RLock()
	var g model.ProxyGroup
	for _, item := range s.state.proxies.Groups {
		if item.Name == group {
			g = item
			break
		}
	}
	px := copySnapshot(s.state.proxies)
	s.mu.RUnlock()
	for _, node := range autoCandidates(g, px) {
		if !s.autoCurrent(group, r, cfg) || ctx.Err() != nil {
			return
		}
		ok, checkErr := s.autoCandidate(ctx, node, cfg, reason == i18n.T("下载速度持续低于阈值"))
		if checkErr != nil {
			// 通道占用同样只是退让，不算候选失败。
			retrySoon = errors.Is(checkErr, errAutoProbeBusy)
			status = checkErr.Error()
			return
		}
		if !ok {
			continue
		}
		old := r.node
		if err := s.autoCommit(group, node, r, cfg); err != nil {
			status = err.Error()
			return
		}
		status = fmt.Sprintf(i18n.T("已切换至 %s：%s"), node, reason)
		s.alog.Infof(i18n.T("分组「%s」自动固定切换：%s → %s，原因：%s"), group, old, node, reason)
		s.autoNotify(group, node, reason)
		return
	}
	status = i18n.T("没有检测通过的备用节点，保留当前节点")
	s.mu.Lock()
	if s.autoRuns[group] == r {
		r.errorPending = true
		r.retryReason = reason
	}
	s.mu.Unlock()
	s.alog.Warnf(i18n.T("分组「%s」%s，原因：%s"), group, status, reason)
}

// autoResponse 区分业务请求失败与本地控制器、探测通道故障。
func (s *Service) autoResponse(ctx context.Context, node string, cfg model.AutoSwitchSettings) (int, error) {
	ping, cancel := context.WithTimeout(ctx, ctrlTimeout)
	_, err := s.d.ctrl.Version(ping)
	cancel()
	if err != nil {
		return 0, fmt.Errorf(i18n.T("控制器不可用，暂不判断节点状态：%w"), err)
	}
	// 探测通道只在真正发请求的窗口内独占；忙时立即让出，不阻塞后台任务。
	if !s.probeExitMu.TryLock() {
		return 0, errAutoProbeBusy
	}
	defer s.probeExitMu.Unlock()
	client, err := s.exitClient(ctx, s.probeMember(node), 5*time.Second)
	if err != nil {
		return 0, err
	}
	primary, _ := s.delayParams()
	delay, sourceErr := autoResponseTime(ctx, client, primary)
	if delay >= 0 {
		return delay, nil
	}
	// 两个独立地址都失败才计为失败，单一站点异常不能直接切换。
	confirmed, confirmErr := autoResponseTime(ctx, client, cfg.ConfirmURL)
	if confirmed >= 0 {
		return confirmed, nil
	}
	if sourceErr != nil {
		return 0, sourceErr
	}
	return confirmed, confirmErr
}

func autoResponseTime(ctx context.Context, client *http.Client, address string) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return -1, fmt.Errorf(i18n.T("确认测试地址无效：%w"), err)
	}
	req.Header.Set("Cache-Control", "no-cache")
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return -1, nil
	}
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 400 {
		return -1, fmt.Errorf(i18n.T("确认测试地址返回无效状态（HTTP %d），暂不判断节点故障"), resp.StatusCode)
	}
	return max(1, int(time.Since(start)/time.Millisecond)), nil
}

// autoConfirm 的计数只属于本轮异常确认，避免历史偶发错误累积成切换。
func (s *Service) autoConfirm(ctx context.Context, node string, cfg model.AutoSwitchSettings, download bool) (string, error) {
	failures, slow := 0, 0
	for i := 0; i < max(cfg.FailureCount, cfg.SlowCount); i++ {
		delay, err := s.autoResponse(ctx, node, cfg)
		if err != nil {
			return "", err
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		switch {
		case delay < 0:
			failures++
			slow = 0
		case delay > cfg.SlowDelayMs:
			slow++
			failures = 0
		default:
			failures = 0
			slow = 0
		}
		if failures >= cfg.FailureCount {
			return i18n.T("多个测试地址连续连接失败"), nil
		}
		if slow >= cfg.SlowCount {
			return i18n.T("响应延迟持续超过阈值"), nil
		}
		if delay >= 0 && delay <= cfg.SlowDelayMs {
			break
		}
		if i+1 < max(cfg.FailureCount, cfg.SlowCount) && !autoWait(ctx, 5*time.Second) {
			return "", ctx.Err()
		}
	}
	if !download {
		return "", nil
	}
	speed, err := s.autoDownload(ctx, node, cfg)
	if err != nil {
		return "", err
	}
	if speed < int64(cfg.LowSpeedKiB)*1024 {
		return i18n.T("下载速度持续低于阈值"), nil
	}
	return "", nil
}

func (s *Service) autoCandidate(ctx context.Context, node string, cfg model.AutoSwitchSettings, download bool) (bool, error) {
	delay, err := s.autoResponse(ctx, node, cfg)
	if err != nil {
		return false, err
	}
	if delay < 0 || delay > cfg.SlowDelayMs {
		return false, nil
	}
	if !download {
		return true, nil
	}
	speed, err := s.autoDownload(ctx, node, cfg)
	// 取消任务必须立即结束，不能当成普通候选失败继续发请求。
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	var networkErr *autoDownloadNetworkError
	if errors.As(err, &networkErr) {
		return false, nil
	}
	if errors.Is(err, errAutoDownloadCooling) {
		return false, nil
	}
	return err == nil && speed >= int64(cfg.LowSpeedKiB)*1024, err
}

// autoDownload 每个样本自行独占探测通道；同节点的短期结果可供多个分组共享。
func (s *Service) autoDownload(ctx context.Context, node string, cfg model.AutoSwitchSettings) (int64, error) {
	now := s.d.now()
	s.mu.RLock()
	cached, ok := s.autoDownloads[node]
	epoch := s.autoEpoch
	s.mu.RUnlock()
	if ok && now.Sub(cached.at) < 30*time.Second {
		return cached.speed, cached.err
	}
	// 只有有效样本才进入 5 分钟冷却；错误结果只做 30 秒短复用，否则「冷却中」会掩盖测试源错误。
	if ok && cached.err == nil && now.Sub(cached.at) < 5*time.Minute {
		return 0, fmt.Errorf(i18n.T("节点「%s」：%w"), node, errAutoDownloadCooling)
	}
	result := autoDownloadResult{at: now}
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		// 手动切换或服务重载撤销的任务不应让其他分组进入下载冷却。
		// 通道占用不是节点属性，不写进共享缓存，免得其他分组跟着误判。
		if epoch != s.autoEpoch || ctx.Err() != nil || errors.Is(result.err, errAutoProbeBusy) {
			return
		}
		if s.autoDownloads == nil {
			s.autoDownloads = map[string]autoDownloadResult{}
		}
		result.at = s.d.now()
		s.autoDownloads[node] = result
	}()
	for i := 0; i < cfg.DownloadCount; i++ {
		result.speed, result.err = s.autoMeasure(ctx, node, cfg)
		if result.err != nil {
			return 0, result.err
		}
		if result.speed >= int64(cfg.LowSpeedKiB)*1024 {
			return result.speed, nil
		}
		if i+1 < cfg.DownloadCount && !autoWait(ctx, 5*time.Second) {
			result.err = ctx.Err()
			return 0, result.err
		}
	}
	return result.speed, result.err
}

// autoMeasure 在单次独占窗口内采样一个下载样本；窗口结束即释放，手动探测可插入轮次之间。
func (s *Service) autoMeasure(ctx context.Context, node string, cfg model.AutoSwitchSettings) (int64, error) {
	if !s.probeExitMu.TryLock() {
		return 0, errAutoProbeBusy
	}
	defer s.probeExitMu.Unlock()
	client, err := s.exitClient(ctx, s.probeMember(node), 10*time.Second)
	if err != nil {
		return 0, err
	}
	return measureAutoDownload(ctx, client, cfg.DownloadURL)
}

// autoCommit 与手动选择互斥，并在配置操作锁内重新确认任务仍有效。
func (s *Service) autoCommit(group, node string, r *autoSwitchRun, cfg model.AutoSwitchSettings) error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	s.autoSelectMu.Lock()
	defer s.autoSelectMu.Unlock()
	if !s.autoCurrent(group, r, cfg) {
		return i18n.Error("分组状态已变化，已撤销旧切换任务")
	}
	if err := s.selectProxy(group, node); err != nil {
		return err
	}
	s.mu.Lock()
	if s.autoRuns[group] == r {
		r.node = node
		// 旧节点的重试原因和下载配额不能沿用到新节点。
		r.retryReason = ""
		r.errorPending = false
		r.lastDownload = time.Time{}
	}
	s.mu.Unlock()
	return nil
}

// autoNotify 把一次自动切换告诉用户：只在设置里开启「切换后通知」时发送，
// 并且只走系统通知（窗口隐藏或托盘时也能看到），不弹应用内提示条。
func (s *Service) autoNotify(group, node, reason string) {
	s.mu.RLock()
	on := s.state.settings.AutoSwitch.Notify
	s.mu.RUnlock()
	if !on {
		return
	}
	s.notify(Notice{
		Kind:    "toast", // 级别仍按消息处理，但 NoToast 让窗口不再重复弹提示条。
		Title:   i18n.Tf("分组「%s」已自动切换到 %s", group, node),
		Detail:  reason,
		System:  true,
		NoToast: true,
	})
}
