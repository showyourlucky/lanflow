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

// 分组状态或低速窗口变化时撤销旧切换任务，区分于真实控制器错误。
var errAutoStale = i18n.Error("分组状态已变化，已撤销旧切换任务")

// autoCheck 仅由业务异常启动；复用独立通道，忙时放弃本轮而不惩罚节点。
func (s *Service) autoCheck(group string, r *autoSwitchRun, cfg model.AutoSwitchSettings, download bool) {
	s.mu.RLock()
	var d autoCheckDispatch
	d.low = download
	if r != nil {
		d.probeNode, _ = resolveAutoProbeNodeLocked(s.state.proxies, r.node)
		d.fromLog = r.logPending
		d.retryReason = r.retryReason
		d.retryProbeNode = r.retryProbeNode
		d.lowGen = r.lowGen
		d.logSeq = r.logSeq
	}
	s.mu.RUnlock()
	s.autoCheckWith(group, r, cfg, d)
}

func (s *Service) autoCheckWith(group string, r *autoSwitchRun, cfg model.AutoSwitchSettings, dispatch autoCheckDispatch) {
	status := i18n.T("监测中")
	retrySoon := false
	retryReason := ""
	stale := false
	switched := false
	deferCheckLow := false // 仅无独立真实错误且属于纯带宽收尾时启用 defer 锁内代次复核，保留控制器与非带宽错误文案
	download := dispatch.low
	var probeNode, oldNode string
	defer func() {
		s.mu.Lock()
		if s.autoRuns[group] == r {
			r.busy = false
			// 纯带宽非切换收尾时在同一把锁内复核代次，避免锁外校验到收尾加锁间隙清除新建窗口或追加冷却。
			if !stale && !retrySoon && !switched && deferCheckLow &&
				!s.autoCheckValidLocked(group, r, cfg, probeNode, true, dispatch.lowGen) {
				stale = true
			}
			if stale {
				// 状态撤销（如低速窗口恢复）仅结束忙态并恢复中性文案，不清撤销后新建立的低速窗口，也不追加完整冷却。
				r.status = i18n.T("监测中")
			} else {
				r.status = status
				if retrySoon {
					r.cooldown = s.d.now().Add(2 * time.Second)
					// 候选阶段遇忙时在同一把锁内复核指针+实际节点+代次，且不得覆盖更晚到达的拨号失败日志。
					if retryReason != "" {
						if s.autoCheckValidLocked(group, r, cfg, probeNode, retryReason == i18n.T("下载速度持续低于阈值"), dispatch.lowGen) {
							if r.logSeq == dispatch.logSeq {
								r.retryReason = retryReason
								r.retryProbeNode = probeNode
								r.errorPending = true
							}
						} else {
							r.status = i18n.T("监测中")
						}
					} else if r.logSeq == dispatch.logSeq {
						// 确认阶段遇忙时，若本轮消费了独立拨号失败日志（即便同帧也有低速触发），必须恢复日志待办。
						if dispatch.fromLog {
							r.errorPending = true
							r.logPending = true
						} else {
							r.errorPending = !download
						}
					}
				} else {
					r.lowSince = time.Time{}
					r.cooldown = s.d.now().Add(time.Duration(cfg.CooldownSeconds) * time.Second)
				}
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
	var probeOK bool
	var reason string
	staleStart := false
	if current {
		r.cancel = cancel
		oldNode = r.node
		probeNode, probeOK = resolveAutoProbeNodeLocked(s.state.proxies, r.node)
		// 启动前若子组已切换实际节点，丢弃旧原因与旧节点配额，防止跳过新节点健康确认。
		if r.lastDownloadProbeNode != "" && (!probeOK || r.lastDownloadProbeNode != probeNode) {
			r.lastDownload = time.Time{}
			r.lastDownloadProbeNode = ""
		}
		retryNodeChanged := dispatch.retryReason != "" && dispatch.retryProbeNode != "" && (!probeOK || dispatch.retryProbeNode != probeNode)
		if r.retryReason != "" && r.retryProbeNode != "" && (!probeOK || r.retryProbeNode != probeNode) {
			r.retryReason = ""
			r.retryProbeNode = ""
			r.lastDownload = time.Time{}
			r.lastDownloadProbeNode = ""
		}
		reason = r.retryReason
		// 按派发时记录的触发源校验代次与节点：避免带宽重试在派发后被 observe 清空原因而误按连接故障探测。
		wasBandwidth := dispatch.low || dispatch.retryReason == i18n.T("下载速度持续低于阈值")
		lowBroken := wasBandwidth && r.lowGen != dispatch.lowGen
		// 换点或失去可探测节点后，旧日志和带宽样本都不能用于新节点。
		if dispatch.probeNode != probeNode {
			staleStart = true
		} else if dispatch.fromLog {
			// 同帧消费了真实拨号失败日志：若带宽窗口同时恢复，仅关闭下载分支，保留连接确认不吞日志。
			if lowBroken {
				download = false
			}
		} else {
			if lowBroken || (!dispatch.low && (retryNodeChanged || (dispatch.retryReason != "" && reason == ""))) {
				staleStart = true
			}
		}
	}
	s.mu.Unlock()
	if !current {
		return
	}
	if staleStart {
		stale = true
		return
	}
	if !probeOK {
		status = i18n.T("当前成员无法解析到可探测节点，暂不自动切换")
		return
	}
	s.em.emit(TopicProxies)
	validDownloadLocked := func() bool {
		return ctx.Err() == nil && s.autoCheckValidLocked(group, r, cfg, probeNode, true, dispatch.lowGen)
	}
	validDownload := func() bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return validDownloadLocked()
	}
	var err error
	var usedDownload bool
	confirming := reason == ""
	if confirming {
		reason, usedDownload, err = s.autoConfirm(ctx, probeNode, cfg, download, validDownload, validDownloadLocked)
	}
	// 仅在本轮确实使用或复用了有效带宽结果且低速窗口未中断时，才更新本组 5 分钟配额。
	s.mu.Lock()
	lowStillValid := !download || s.autoCheckValidLocked(group, r, cfg, probeNode, true, dispatch.lowGen)
	if usedDownload && lowStillValid && s.autoRuns[group] == r {
		if cached, ok := s.autoDownloads[probeNode]; ok && cached.err == nil {
			r.lastDownload = cached.at
			r.lastDownloadProbeNode = probeNode
		}
	}
	// 仅本轮新确认的异常才记入故障历史。重试不续期，已撤销的任务不能污染新记录。
	if confirming && err == nil && reason != "" && ctx.Err() == nil && s.autoCheckValidLocked(group, r, cfg, probeNode, reason == i18n.T("下载速度持续低于阈值"), dispatch.lowGen) {
		if s.autoFaults == nil {
			s.autoFaults = make(map[string]time.Time)
		}
		s.autoFaults[probeNode] = s.d.now()
	}
	s.mu.Unlock()
	if err != nil {
		if errors.Is(err, errAutoStale) {
			stale = true
			return
		}
		// 共享下载冷却属于防刷流保护让出，不写故障级 Warning、不设短重试、不改变配额。
		if errors.Is(err, errAutoDownloadCooling) {
			deferCheckLow = download && !dispatch.fromLog
			status = i18n.T("下载检测冷却中")
			return
		}
		// 通道被占用或任务主动撤销均不视为故障：让出本轮或静默结束，避免刷警告日志。
		retrySoon = errors.Is(err, errAutoProbeBusy)
		if ctx.Err() == nil {
			status = err.Error()
		}
		if !retrySoon && ctx.Err() == nil {
			s.alog.Warnf(i18n.T("分组「%s」自动切换检测未完成：%v"), group, err)
		}
		return
	}
	if reason == "" {
		// 带宽下载途中窗口已中断而未确认异常时，启用 defer 锁内代次复核，不清除新建 lowSince 也不追加完整冷却。
		if download && !dispatch.fromLog {
			deferCheckLow = true
			if !lowStillValid {
				stale = true
			}
		}
		return
	}
	bandwidthReason := reason == i18n.T("下载速度持续低于阈值")
	deferCheckLow = bandwidthReason && !dispatch.fromLog
	for _, node := range s.rankedAutoCandidates(group, cfg.SlowDelayMs) {
		// 外组选子组且当前实际节点也在外组候选列表中时，跳过该节点避免固定到同一个实际节点。
		if node == probeNode {
			continue
		}
		if !s.autoCheckValid(group, r, cfg, probeNode, bandwidthReason, dispatch.lowGen) || ctx.Err() != nil {
			if ctx.Err() == nil {
				stale = true
			}
			return
		}
		ok, checkErr := s.autoCandidateWith(ctx, node, cfg, bandwidthReason, validDownload, validDownloadLocked)
		if checkErr != nil {
			if errors.Is(checkErr, errAutoStale) {
				stale = true
				return
			}
			// 通道占用只是退让并保留已确认原因；任务取消则静默结束。
			retrySoon = errors.Is(checkErr, errAutoProbeBusy)
			if retrySoon {
				retryReason = reason
			} else {
				// 候选阶段遇到真实错误（如控制器不可用）时关闭带宽撤销覆写，保留错误文案与正常冷却。
				deferCheckLow = false
			}
			if ctx.Err() == nil {
				status = checkErr.Error()
			}
			return
		}
		if !ok {
			continue
		}
		if err := s.autoCommit(group, node, probeNode, r, cfg, bandwidthReason, dispatch.lowGen); err != nil {
			if errors.Is(err, errAutoStale) {
				stale = true
				return
			}
			// 控制器提交失败属于真实错误，关闭带宽撤销覆写，保留错误文案与正常冷却。
			deferCheckLow = false
			if ctx.Err() == nil {
				status = err.Error()
			}
			return
		}
		switched = true
		status = fmt.Sprintf(i18n.T("已切换至 %s：%s"), node, reason)
		s.alog.Infof(i18n.T("分组「%s」自动固定切换：%s → %s，原因：%s"), group, oldNode, node, reason)
		s.autoNotify(group, node, reason)
		return
	}
	// 候选全部失败时在同一把锁内复核指针、实际节点与低速代次，且不得覆盖更晚到达的拨号失败日志。
	s.mu.Lock()
	valid := ctx.Err() == nil && s.autoCheckValidLocked(group, r, cfg, probeNode, bandwidthReason, dispatch.lowGen)
	if valid && r.logSeq == dispatch.logSeq {
		r.errorPending = true
		r.retryReason = reason
		r.retryProbeNode = probeNode
	}
	s.mu.Unlock()
	if !valid {
		if ctx.Err() == nil {
			stale = true
		}
		return
	}
	status = i18n.T("没有检测通过的备用节点，保留当前节点")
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
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if delay >= 0 {
		return delay, nil
	}
	// 主备测试地址相同时无法构成两个独立失败来源，按配置不足处理、不计节点故障。
	if SameDelayURL(primary, cfg.ConfirmURL) {
		return 0, i18n.Error("备用确认地址与主测速地址相同，无法独立确认节点故障")
	}
	// 两个独立地址都失败才计为失败，单一站点异常不能直接切换。
	confirmed, confirmErr := autoResponseTime(ctx, client, cfg.ConfirmURL)
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if confirmed >= 0 {
		return confirmed, nil
	}
	if sourceErr != nil {
		return 0, sourceErr
	}
	return confirmed, confirmErr
}

func autoResponseTime(ctx context.Context, client *http.Client, address string) (int, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, address, nil)
	if err != nil {
		return -1, fmt.Errorf(i18n.T("确认测试地址无效：%w"), err)
	}
	req.Header.Set("Cache-Control", "no-cache")
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		// 区分父任务取消与单次 5 秒超时/网络故障：取消必须立即向上传播。
		if ctx.Err() != nil {
			return -1, ctx.Err()
		}
		return -1, nil
	}
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 400 {
		return -1, fmt.Errorf(i18n.T("确认测试地址返回无效状态（HTTP %d），暂不判断节点故障"), resp.StatusCode)
	}
	return max(1, int(time.Since(start)/time.Millisecond)), nil
}

// autoConfirm 的计数只属于本轮异常确认，避免历史偶发错误累积成切换。
// 返回值中的 downloaded 表示本轮是否实际执行或复用了有效带宽下载样本。
func (s *Service) autoConfirm(ctx context.Context, node string, cfg model.AutoSwitchSettings, download bool, validDownload, validDownloadLocked func() bool) (string, bool, error) {
	failures, slow := 0, 0
	for i := 0; i < max(cfg.FailureCount, cfg.SlowCount); i++ {
		delay, err := s.autoResponse(ctx, node, cfg)
		if err != nil {
			return "", false, err
		}
		if ctx.Err() != nil {
			return "", false, ctx.Err()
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
			return i18n.T("多个测试地址连续连接失败"), false, nil
		}
		if slow >= cfg.SlowCount {
			return i18n.T("响应延迟持续超过阈值"), false, nil
		}
		if delay >= 0 && delay <= cfg.SlowDelayMs {
			break
		}
		if i+1 < max(cfg.FailureCount, cfg.SlowCount) && !autoWait(ctx, 5*time.Second) {
			return "", false, ctx.Err()
		}
	}
	if !download {
		return "", false, nil
	}
	if validDownload != nil && !validDownload() {
		return "", false, errAutoStale
	}
	speed, err := s.autoDownloadWith(ctx, node, cfg, validDownload, validDownloadLocked)
	if err != nil {
		return "", errors.Is(err, errAutoDownloadCooling), err
	}
	if speed < int64(cfg.LowSpeedKiB)*1024 {
		return i18n.T("下载速度持续低于阈值"), true, nil
	}
	return "", true, nil
}

func (s *Service) autoCandidate(ctx context.Context, node string, cfg model.AutoSwitchSettings, download bool) (bool, error) {
	return s.autoCandidateWith(ctx, node, cfg, download, nil, nil)
}

func (s *Service) autoCandidateWith(ctx context.Context, node string, cfg model.AutoSwitchSettings, download bool, validDownload, validDownloadLocked func() bool) (bool, error) {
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
	if validDownload != nil && !validDownload() {
		return false, errAutoStale
	}
	speed, err := s.autoDownloadWith(ctx, node, cfg, validDownload, validDownloadLocked)
	// 取消任务或低速窗口失效必须立即结束，不能当成普通候选失败继续发请求。
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if errors.Is(err, errAutoStale) {
		return false, errAutoStale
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
	return s.autoDownloadWith(ctx, node, cfg, nil, nil)
}

func (s *Service) autoDownloadWith(ctx context.Context, node string, cfg model.AutoSwitchSettings, valid, validLocked func() bool) (int64, error) {
	now := s.d.now()
	s.mu.Lock()
	cached, ok := s.autoDownloads[node]
	epoch := s.autoEpoch
	if ok && now.Sub(cached.at) < 30*time.Second {
		s.mu.Unlock()
		return cached.speed, cached.err
	}
	// 只有有效样本才进入 5 分钟冷却；错误结果只做 30 秒短复用，否则「冷却中」会掩盖测试源错误。
	if ok && cached.err == nil && now.Sub(cached.at) < autoDownloadCooldown {
		s.mu.Unlock()
		return 0, fmt.Errorf(i18n.T("节点「%s」：%w"), node, errAutoDownloadCooling)
	}
	// 同一个实际节点同时只允许一轮下载测试在飞，其他分组按忙退让以复用本轮结果、避免重复耗流。
	if s.autoDownloading[node] != 0 {
		s.mu.Unlock()
		return 0, errAutoProbeBusy
	}
	if s.autoDownloading == nil {
		s.autoDownloading = map[string]uint64{}
	}
	s.autoDownloadSeq++
	token := s.autoDownloadSeq
	s.autoDownloading[node] = token
	s.mu.Unlock()
	result := autoDownloadResult{at: now}
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		// 跨代重置后直接退出，绝不误删新一轮同节点的在飞占位，也不写入旧轮结果。
		if epoch != s.autoEpoch {
			return
		}
		if s.autoDownloading[node] == token {
			delete(s.autoDownloading, node)
		}
		// 手动切换、服务重载或低速窗口恢复撤销的任务不应让其他分组进入下载冷却。
		// 通道占用不是节点属性，不写进共享缓存，免得其他分组跟着误判。
		if ctx.Err() != nil || errors.Is(result.err, errAutoProbeBusy) || errors.Is(result.err, errAutoStale) {
			return
		}
		if validLocked != nil && !validLocked() {
			return
		}
		if s.autoDownloads == nil {
			s.autoDownloads = map[string]autoDownloadResult{}
		}
		result.at = s.d.now()
		// 不允许覆盖已存在的更新有效样本。
		if existing, exists := s.autoDownloads[node]; exists && existing.err == nil && !existing.at.Before(result.at) {
			return
		}
		s.autoDownloads[node] = result
	}()
	for i := 0; i < cfg.DownloadCount; i++ {
		if valid != nil && !valid() {
			result.err = errAutoStale
			return 0, errAutoStale
		}
		result.speed, result.err = s.autoMeasure(ctx, node, cfg)
		// 无论本次采样成功或失败，均先复核低速窗口有效性；已失效的任务按撤销返回，不写错误告警或清除新窗口。
		if valid != nil && !valid() {
			result.err = errAutoStale
			return 0, errAutoStale
		}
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

// autoCommit 与手动选择互斥，并在配置操作锁内重新确认任务、选择链与低速窗口仍有效。
func (s *Service) autoCommit(group, node, probeNode string, r *autoSwitchRun, cfg model.AutoSwitchSettings, checkLow bool, lowGen uint64) error {
	// 手动选择可能正在等控制器响应，排队期间先让其他设置操作继续。
	s.autoSelectMu.Lock()
	defer s.autoSelectMu.Unlock()
	s.opMu.Lock()
	defer s.opMu.Unlock()
	s.mu.Lock()
	if !s.autoCheckValidLocked(group, r, cfg, probeNode, checkLow, lowGen) {
		s.mu.Unlock()
		return errAutoStale
	}
	// 在调用控制器前登记提交目标，使 selectProxy 刷新快照期间的连接回调不会误替换本记录。
	r.commitTarget = node
	s.mu.Unlock()
	if err := s.selectProxy(group, node); err != nil {
		s.mu.Lock()
		if s.autoRuns[group] == r {
			r.commitTarget = ""
		}
		s.mu.Unlock()
		return err
	}
	s.mu.Lock()
	if s.autoRuns[group] == r {
		r.node = node
		r.probeNode = node
		r.commitTarget = ""
		r.unfixPending = false
		r.unfixAfterSeq = 0
		r.unfixOrig = ""
		// 旧节点的重试原因和下载配额不能沿用到新节点。
		r.retryReason = ""
		r.retryProbeNode = ""
		r.errorPending = false
		r.logPending = false
		r.lastDownload = time.Time{}
		r.lastDownloadProbeNode = ""
		r.lowSince = time.Time{}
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
