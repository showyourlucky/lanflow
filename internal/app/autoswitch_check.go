package app

import (
	"bufio"
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"lanflow/internal/i18n"
	"lanflow/internal/model"
)

const (
	autoConfirmRetryWait   = 1500 * time.Millisecond // 确认轮次之间的等待间隔（由 5 秒收敛为 1.5 秒以加快故障确认）
	autoPrefilterMax       = 6                       // 缺乏近期延迟历史时，单次并发 ProxyDelay 竞速预筛的最大候选数
	autoPrefilterTimeout   = 2 * time.Second         // 内核并发 ProxyDelay 预筛超时上限（不占 probeExitMu）
	autoDegradedDelayMinMs = 600                     // 触发卡顿/慢首包时，判定当前节点明显偏慢并尝试相对择优的最低延迟门槛
	autoDegradedFastMaxMs  = 250                     // 相对延迟劣化择优时，目标优质候选需达到的快速响应上限
	autoDegradedMinSaveMs  = 400                     // 相对延迟劣化择优时，候选相比当前节点至少需节省的 RTT 毫秒数
	autoDepReevalMax       = 8                       // 探测期间手动降权变化触发候选重算的最大轮次上限，防止极端并发死循环
)

// 内部哨兵错误：提交阶段发现该分组手动降权集合已变化，由调用方放弃过期决策并重新评估，不对外展示。
var errAutoDeprioritizedChanged = errors.New("auto deprioritized changed")

// 内部哨兵错误：非保留态常规故障切换提交降权兜底候选时发现外组成员集合已变化，触发有界重筛，不对外展示。
var errAutoMembersChanged = errors.New("auto switch group members changed")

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
		d.hardFailure = r.hardLogPending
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
	keepLowWindow := false // 固定回退单纯保留健康子组时维持正常冷却但不打断正在累计的有效低速窗口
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
						if s.autoCheckValidLocked(group, r, cfg, probeNode, retryReason == i18n.T("下载速度持续低于阈值"), dispatch.lowGen) &&
							s.autoRetainedAnchorValidLocked(group, dispatch.excludeNode, dispatch.retainedMembers) {
							if r.logSeq == dispatch.logSeq {
								r.retryReason = retryReason
								r.retryProbeNode = probeNode
								r.errorPending = true
							}
						} else {
							r.status = i18n.T("监测中")
						}
					} else if r.logSeq == dispatch.logSeq {
						// 确认阶段遇忙时，若本轮消费了独立拨号失败日志或假活信号，必须恢复对应待办和目标。
						if dispatch.fromLog {
							r.errorPending = true
							r.logPending = true
							// 恢复日志待办时保持硬超时标记与对应目标严格成对，不覆盖期间新到的硬超时目标。
							if dispatch.hardFailure && dispatch.target != "" {
								r.logTarget = dispatch.target
								r.hardLogPending = true
							} else if !r.hardLogPending && dispatch.target != "" {
								r.logTarget = dispatch.target
							}
						} else if dispatch.fromStall {
							r.stallPending = true
							r.stallTarget = dispatch.target
						} else if dispatch.fromSlowTTFB {
							r.slowPending = true
						} else if dispatch.fixedFallback == "" {
							r.errorPending = !download
						}
					}
				} else {
					if !keepLowWindow {
						r.lowSince = time.Time{}
					}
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
		} else if dispatch.fixedFallback != "" {
			if !s.autoFixedFallbackValidLocked(group, dispatch.fixedFallback) {
				staleStart = true
			}
		} else if !s.autoRetainedAnchorValidLocked(group, dispatch.excludeNode, dispatch.retainedMembers) {
			staleStart = true
		} else if dispatch.fromLog || dispatch.fromStall || dispatch.fromSlowTTFB {
			// 同帧消费了真实拨号失败日志、假活或慢首包信号：若带宽窗口同时恢复，仅关闭下载分支，保留连接确认。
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
	if dispatch.fixedFallback != "" {
		status, retrySoon, stale, switched, keepLowWindow = s.autoHandleFixedFallbackWithRetain(ctx, group, oldNode, probeNode, r, cfg, dispatch)
		return
	}
	// 内核明确报告 TCP 连接超时时，优先做目标级差分；若找到可达候选则直接切换。
	// 若未发生切换：
	//   - 当前节点目标已可达且同帧无持续低速（!download），直接结束避免多余请求；
	//   - 同帧存在持续低速（download），或目标不可达但无可用候选/候选同样不可达时，落回常规 autoConfirm，
	//     既保留持续低速的 4MiB 带宽复测，又在整节点彻底断网时补齐 autoFaults 降权、通用候选切换与 errorPending 重试。
	var hardDiffFallbackStatus string
	ranHardDiff := false
	if dispatch.hardFailure && dispatch.target != "" && dispatch.fromLog {
		diffRes := s.autoRunTargetDiff(ctx, group, oldNode, probeNode, r, cfg, dispatch)
		if diffRes.switched || diffRes.retrySoon || diffRes.stale || diffRes.abortedErr || ctx.Err() != nil {
			status, retrySoon, stale, switched = diffRes.status, diffRes.retrySoon, diffRes.stale, diffRes.switched
			return
		}
		if diffRes.currentReachable && !download {
			status = diffRes.status
			return
		}
		ranHardDiff = true
		hardDiffFallbackStatus = diffRes.status
	}
	validDownloadLocked := func() bool {
		return ctx.Err() == nil &&
			s.autoCheckValidLocked(group, r, cfg, probeNode, true, dispatch.lowGen) &&
			s.autoRetainedAnchorValidLocked(group, dispatch.excludeNode, dispatch.retainedMembers)
	}
	validDownload := func() bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return validDownloadLocked()
	}
	var err error
	var usedDownload bool
	var curDelay int
	confirming := reason == ""
	if confirming {
		reason, usedDownload, curDelay, err = s.autoConfirmWithDelay(ctx, probeNode, cfg, download, validDownload, validDownloadLocked)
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
			deferCheckLow = download && !dispatch.fromLog && !dispatch.fromStall && !dispatch.fromSlowTTFB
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
		// 硬超时快速路径已提前跑完目标差分且确认当前节点通用探针/带宽均健康时，保留差分结论（如目标站自身不可达）避免重复探测。
		if ranHardDiff {
			if hardDiffFallbackStatus != "" {
				status = hardDiffFallbackStatus
			}
			return
		}
		// 通用双探针健康但触发源携带具体失败目标时，进入目标级 A/B 差分对照，避免“其他页面正常但当前页打不开”。
		if dispatch.target != "" && (dispatch.fromLog || dispatch.fromStall) {
			status, retrySoon, stale, switched = s.autoHandleTargetDiff(ctx, group, oldNode, probeNode, r, cfg, dispatch)
			if switched || retrySoon || stale || !(dispatch.fromStall || dispatch.fromSlowTTFB) || curDelay < autoDegradedDelayMinMs {
				return
			}
		}
		// 业务已感知卡顿（多连接慢首包或连接假活）且当前节点实测延迟明显偏慢（>= 600ms，虽未超绝对阈值）时，
		// 检查是否存在延迟快 3 倍以上且 <= 250ms 的显著更优候选节点，果断择优切换以消除网页转圈慢。
		if (dispatch.fromSlowTTFB || dispatch.fromStall) && curDelay >= autoDegradedDelayMinMs {
			degStatus, degRetry, degStale, degSwitched := s.autoTryDegradedSwitch(ctx, group, oldNode, probeNode, curDelay, r, cfg, dispatch)
			if degSwitched || degRetry || degStale || degStatus != "" {
				if degStatus != "" {
					status = degStatus
				}
				retrySoon, stale, switched = degRetry, degStale, degSwitched
				return
			}
		}
		// 带宽下载途中窗口已中断而未确认异常时，启用 defer 锁内代次复核，不清除新建 lowSince 也不追加完整冷却。
		if download && !dispatch.fromLog && !dispatch.fromStall && !dispatch.fromSlowTTFB {
			deferCheckLow = true
			if !lowStillValid {
				stale = true
			}
		}
		return
	}
	bandwidthReason := reason == i18n.T("下载速度持续低于阈值")
	deferCheckLow = bandwidthReason && !dispatch.fromLog && !dispatch.fromStall && !dispatch.fromSlowTTFB
	isRetained := dispatch.excludeNode != "" || len(dispatch.retainedMembers) > 0
	hasCoolingHealthyNormal := false
	for reeval := 0; reeval < autoDepReevalMax; reeval++ {
		depVer := s.manualAutoDeprioritizedVersion(group)
		// 每轮重筛均须重置该标记，避免因降权或成员变化触发重算后残留上一轮冷却拦截结论。
		hasCoolingHealthyNormal = false
		depChanged := false
		membersChanged := false
		candidates, screenedMembers := s.orderedAutoCandidatesWithMembers(ctx, group, probeNode, cfg)
		for _, node := range candidates {
			// 外组选子组且当前实际节点也在外组候选列表中时，跳过该节点避免固定到同一个实际节点；
			// 健康子组保留期间普通检查亦排除仍失效的原固定目标。
			if node == probeNode || (dispatch.excludeNode != "" && node == dispatch.excludeNode) {
				continue
			}
			deprioritized := s.isManualAutoDeprioritized(group, node)
			// 若存在未降权候选仅因 5 分钟防刷流下载冷却跳过（且其近期有效样本速度不低于阈值，即达标），
			// 说明尚未确认所有未降权节点均不可用，跳过当前降权节点而不提前中断，避免漏掉后方恢复优先级的未降权候选。
			if deprioritized && hasCoolingHealthyNormal {
				continue
			}
			if !s.autoCheckValidWithRetained(group, r, cfg, probeNode, bandwidthReason, dispatch.lowGen, dispatch.excludeNode, dispatch.retainedMembers) || ctx.Err() != nil {
				if ctx.Err() == nil {
					stale = true
				}
				return
			}
			ok, coolingHealthy, checkErr := s.autoCandidateDetailed(ctx, node, cfg, bandwidthReason, validDownload, validDownloadLocked)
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
				if bandwidthReason && !deprioritized && coolingHealthy {
					hasCoolingHealthyNormal = true
				}
				continue
			}
			commitOpts := autoCommitOptions{
				fixedFallback:   dispatch.excludeNode,
				retainedMembers: dispatch.retainedMembers,
				checkDepVer:     true,
				depVer:          depVer,
				disconnectStale: true,
			}
			// 非保留态提交手动降权兜底候选时，携带本轮实际筛选成员快照与版本同锁核对，
			// 防止探测期间外部刷新新增健康普通成员却仍固定降权节点；保留态继续严格使用派发锚点与快照。
			if !isRetained && deprioritized {
				commitOpts.screenedMembers = screenedMembers
			}
			if err := s.autoCommitWith(group, node, probeNode, r, cfg, bandwidthReason, dispatch.lowGen, commitOpts); err != nil {
				if errors.Is(err, errAutoDeprioritizedChanged) {
					depChanged = true
					break
				}
				if errors.Is(err, errAutoMembersChanged) {
					membersChanged = true
					break
				}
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
		// 非保留态若本轮未切换且筛选后外部成员列表已变化，同样触发有界重筛以便立即检查新加入的普通候选。
		if !isRetained && !membersChanged && len(screenedMembers) > 0 {
			s.mu.RLock()
			membersChanged = !s.autoRetainedAnchorValidLocked(group, "", screenedMembers)
			s.mu.RUnlock()
		}
		// 若遍历或提交期间该分组降权状态或非保留态成员列表发生变化，放弃本轮旧排序结论并重新评估，避免过期提交或漏探新普通节点。
		if depChanged || membersChanged || s.manualAutoDeprioritizedVersion(group) != depVer {
			if reeval+1 >= autoDepReevalMax {
				// 触及重筛上限时，若本次确认的故障任务仍有效且未落后于新日志，保留待重试状态避免无故丢失重试机会。
				s.mu.Lock()
				valid := ctx.Err() == nil &&
					s.autoCheckValidLocked(group, r, cfg, probeNode, bandwidthReason, dispatch.lowGen) &&
					s.autoRetainedAnchorValidLocked(group, dispatch.excludeNode, dispatch.retainedMembers)
				if valid && r.logSeq == dispatch.logSeq {
					r.errorPending = true
					r.retryReason = reason
					r.retryProbeNode = probeNode
				}
				s.mu.Unlock()
				stale = ctx.Err() == nil
				return
			}
			continue
		}
		break
	}
	// 候选全部失败时在同一把锁内复核指针、实际节点、低速代次及保留态固定锚点/成员快照，且不得覆盖更晚到达的拨号失败日志。
	s.mu.Lock()
	valid := ctx.Err() == nil &&
		s.autoCheckValidLocked(group, r, cfg, probeNode, bandwidthReason, dispatch.lowGen) &&
		s.autoRetainedAnchorValidLocked(group, dispatch.excludeNode, dispatch.retainedMembers)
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
	if hasCoolingHealthyNormal {
		// 存在近期有效样本达标但处于 5 分钟防刷流下载冷却的普通备用节点，
		// 本次刻意保留当前节点并保持重试登记，不按全败输出警告日志。
		status = i18n.T("备用节点下载检测冷却，本次保留当前节点")
		s.alog.Infof(i18n.T("分组「%s」%s，原因：%s"), group, status, reason)
		return
	}
	status = i18n.T("没有检测通过的备用节点，保留当前节点")
	s.alog.Warnf(i18n.T("分组「%s」%s，原因：%s"), group, status, reason)
}

// autoCandidateReqTimeout 返回挑选候选节点时的单地址响应超时：
// 候选目标在于快速挑出响应良好的更优节点，无需陪死节点硬等满 5 秒。
func autoCandidateReqTimeout(cfg model.AutoSwitchSettings) time.Duration {
	t := time.Duration(cfg.SlowDelayMs)*time.Millisecond + time.Second
	return max(2*time.Second, min(5*time.Second, t))
}

// autoResponse 区分业务请求失败与本地控制器、探测通道故障。
// exitClient selects the candidate in the dedicated probe group and returns the local client routed through it.
func (s *Service) exitClient(ctx context.Context, member string, timeout time.Duration) (*http.Client, error) {
	ping, cancel := context.WithTimeout(ctx, ctrlTimeout)
	_, err := s.d.ctrl.Version(ping)
	cancel()
	if err != nil {
		return nil, fmt.Errorf(i18n.T("控制器不可用，暂不判断节点状态：%w"), err)
	}
	s.mu.RLock()
	port := s.state.probePort
	s.mu.RUnlock()
	if port == 0 {
		return nil, errProbePort
	}
	if err := s.d.ctrl.SelectProxy(ctx, probeGroup, member); err != nil {
		return nil, fmt.Errorf(i18n.T("切换探测节点「%s」失败：%v"), member, err)
	}
	return s.d.httpVia(port, timeout), nil
}
func (s *Service) autoResponse(ctx context.Context, node string, cfg model.AutoSwitchSettings) (int, error) {
	return s.autoResponseWithTimeout(ctx, node, cfg, 5*time.Second)
}

func (s *Service) autoResponseWithTimeout(ctx context.Context, node string, cfg model.AutoSwitchSettings, reqTimeout time.Duration) (int, error) {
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
	client, err := s.exitClient(ctx, s.probeMember(node), reqTimeout)
	if err != nil {
		return 0, err
	}
	primary, _ := s.delayParams()
	delay, sourceErr := autoResponseTimeWithTimeout(ctx, client, primary, reqTimeout)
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
	confirmed, confirmErr := autoResponseTimeWithTimeout(ctx, client, cfg.ConfirmURL, reqTimeout)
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
	return autoResponseTimeWithTimeout(ctx, client, address, 5*time.Second)
}

func autoResponseTimeWithTimeout(ctx context.Context, client *http.Client, address string, timeout time.Duration) (int, error) {
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, address, nil)
	if err != nil {
		return -1, fmt.Errorf(i18n.T("确认测试地址无效：%w"), err)
	}
	req.Header.Set("Cache-Control", "no-cache")
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		// 区分父任务取消与单次请求超时/网络故障：取消必须立即向上传播。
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

// orderedAutoCandidates 在进入候选逐个验证前执行两步选优增强：
//  1. 托盘后台模式下若代理快照已超过 15 秒未同步，先向本地控制器拉一次最新快照以获取最新测速历史；
//  2. 若候选池首位缺乏近 15 分钟已知达标延迟（如手动 Selector 组）且存在 ≥ 2 个未知非故障候选，
//     调用内核原生 ProxyDelay 对前 6 个未知候选并发执行一次 2 秒竞速预筛（不占 probeExitMu），
//     将实测最低延迟的健康节点排到队首、超时死节点推后，避免按列表顺序盲摸慢节点或串行卡在死节点上。
func (s *Service) orderedAutoCandidates(ctx context.Context, group, probeNode string, cfg model.AutoSwitchSettings) []string {
	nodes, _ := s.orderedAutoCandidatesWithMembers(ctx, group, probeNode, cfg)
	return nodes
}

// orderedAutoCandidatesWithMembers 返回按优先级排序后的候选节点及同一把读锁内捕获的外组成员列表快照，
// 供固定回退绑定保留标记与提交前成员复核使用，防止探测期间新加入的未筛成员被误当成已检查。
func (s *Service) orderedAutoCandidatesWithMembers(ctx context.Context, group, probeNode string, cfg model.AutoSwitchSettings) ([]string, []string) {
	s.refreshProxiesIfStaleForAuto(ctx)
	s.mu.RLock()
	var nodes []string
	var members []string
	for _, g := range s.state.proxies.Groups {
		if g.Name == group {
			members = slices.Clone(g.All)
			nodes = autoCandidates(g, s.state.proxies)
			break
		}
	}
	now := s.autoNow()
	baseRank := make(map[string]int, len(nodes))
	for _, node := range nodes {
		baseRank[node] = s.autoCandidateRankLocked(group, node, now, cfg.SlowDelayMs)
	}
	s.mu.RUnlock()
	slices.SortStableFunc(nodes, func(a, b string) int { return cmp.Compare(baseRank[a], baseRank[b]) })

	if s.d.ctrl == nil || ctx.Err() != nil {
		return nodes, members
	}
	unknownVal := cfg.SlowDelayMs + 1
	faultVal := cfg.SlowDelayMs + 2
	hasKnownTop := false
	var toPrefilter []string
	for _, node := range nodes {
		if node == probeNode {
			continue
		}
		r := baseRank[node]
		if r <= cfg.SlowDelayMs {
			hasKnownTop = true
			break
		}
		if r == unknownVal && len(toPrefilter) < autoPrefilterMax {
			toPrefilter = append(toPrefilter, node)
		}
	}
	if hasKnownTop || len(toPrefilter) < 2 {
		return nodes, members
	}
	primary, _ := s.delayParams()
	pCtx, cancel := context.WithTimeout(ctx, autoPrefilterTimeout)
	defer cancel()
	type probeRes struct {
		node  string
		delay int
		err   error
	}
	results := make([]probeRes, len(toPrefilter))
	var wg sync.WaitGroup
	for i, n := range toPrefilter {
		wg.Add(1)
		go func(idx int, node string) {
			defer wg.Done()
			d, err := s.d.ctrl.ProxyDelay(pCtx, node, primary, autoPrefilterTimeout)
			results[idx] = probeRes{node: node, delay: d, err: err}
		}(i, n)
	}
	wg.Wait()
	if ctx.Err() != nil {
		return nodes, members
	}

	// 5 层评分：实测达标(1..SlowDelayMs) < 未预筛未知(+1) < 实测超慢(+2) < 实测超时失败(+3) < 近期已确认故障(+4)。
	score := make(map[string]int, len(nodes))
	for _, node := range nodes {
		if baseRank[node] == faultVal {
			score[node] = cfg.SlowDelayMs + 4
		} else {
			score[node] = baseRank[node]
		}
	}
	for _, res := range results {
		switch {
		case res.err == nil && res.delay > 0 && res.delay <= cfg.SlowDelayMs:
			score[res.node] = res.delay
		case res.err == nil && res.delay > cfg.SlowDelayMs:
			score[res.node] = cfg.SlowDelayMs + 2
		default:
			score[res.node] = cfg.SlowDelayMs + 3
		}
	}
	slices.SortStableFunc(nodes, func(a, b string) int { return cmp.Compare(score[a], score[b]) })
	return nodes, members
}

// autoConfirm 的计数只属于本轮异常确认，避免历史偶发错误累积成切换。
// 返回值中的 downloaded 表示本轮是否实际执行或复用了有效带宽下载样本。
func (s *Service) autoConfirm(ctx context.Context, node string, cfg model.AutoSwitchSettings, download bool, validDownload, validDownloadLocked func() bool) (string, bool, error) {
	reason, downloaded, _, err := s.autoConfirmWithDelay(ctx, node, cfg, download, validDownload, validDownloadLocked)
	return reason, downloaded, err
}

func (s *Service) autoConfirmWithDelay(ctx context.Context, node string, cfg model.AutoSwitchSettings, download bool, validDownload, validDownloadLocked func() bool) (string, bool, int, error) {
	failures, slow, lastDelay := 0, 0, 0
	for i := 0; i < max(cfg.FailureCount, cfg.SlowCount); i++ {
		delay, err := s.autoResponse(ctx, node, cfg)
		if err != nil {
			return "", false, 0, err
		}
		if ctx.Err() != nil {
			return "", false, 0, ctx.Err()
		}
		if delay > 0 {
			lastDelay = delay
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
			return i18n.T("多个测试地址连续连接失败"), false, lastDelay, nil
		}
		if slow >= cfg.SlowCount {
			return i18n.T("响应延迟持续超过阈值"), false, lastDelay, nil
		}
		if delay >= 0 && delay <= cfg.SlowDelayMs {
			break
		}
		if i+1 < max(cfg.FailureCount, cfg.SlowCount) && !autoWait(ctx, autoConfirmRetryWait) {
			return "", false, lastDelay, ctx.Err()
		}
	}
	if !download {
		return "", false, lastDelay, nil
	}
	if validDownload != nil && !validDownload() {
		return "", false, lastDelay, errAutoStale
	}
	speed, err := s.autoDownloadWith(ctx, node, cfg, validDownload, validDownloadLocked)
	if err != nil {
		return "", errors.Is(err, errAutoDownloadCooling), lastDelay, err
	}
	if speed < int64(cfg.LowSpeedKiB)*1024 {
		return i18n.T("下载速度持续低于阈值"), true, lastDelay, nil
	}
	return "", true, lastDelay, nil
}

// autoTryDegradedSwitch 在业务已感知卡顿（多连接慢首包或假活）且当前节点延迟明显偏慢（>= 600ms）时，
// 检查排名前列的候选是否存在响应快 3 倍以上、<= 250ms 且至少省下 400ms 的显著更优节点，实现体验导向的择优切换。
func (s *Service) autoTryDegradedSwitch(ctx context.Context, group, oldNode, probeNode string, curDelay int, r *autoSwitchRun, cfg model.AutoSwitchSettings, dispatch autoCheckDispatch) (status string, retrySoon, stale, switched bool) {
	maxFast := min(autoDegradedFastMaxMs, curDelay/3, cfg.SlowDelayMs)
	if maxFast < 1 || curDelay-maxFast < autoDegradedMinSaveMs {
		return "", false, false, false
	}
	// 跨降权重算累计单次任务的候选响应实测次数，确保单次体验择优总计不超过 3 次。
	totalChecked := 0
	for reeval := 0; reeval < autoDepReevalMax; reeval++ {
		depVer := s.manualAutoDeprioritizedVersion(group)
		depChanged := false
		for _, node := range s.orderedAutoCandidates(ctx, group, probeNode, cfg) {
			// 体验择优属于当前节点仍可用时的相对优化，绝不主动切换到手动降权节点，并排除仍失效的原固定目标。
			if node == probeNode || (dispatch.excludeNode != "" && node == dispatch.excludeNode) || s.isManualAutoDeprioritized(group, node) {
				continue
			}
			if totalChecked >= 3 {
				break
			}
			if !s.autoCheckValidWithRetained(group, r, cfg, probeNode, false, dispatch.lowGen, dispatch.excludeNode, dispatch.retainedMembers) || ctx.Err() != nil {
				return "", false, ctx.Err() == nil, false
			}
			totalChecked++
			candDelay, err := s.autoResponseWithTimeout(ctx, node, cfg, autoCandidateReqTimeout(cfg))
			if err != nil {
				retrySoon = errors.Is(err, errAutoProbeBusy)
				if ctx.Err() == nil {
					status = err.Error()
				}
				return status, retrySoon, false, false
			}
			if candDelay <= 0 || candDelay > maxFast || curDelay-candDelay < autoDegradedMinSaveMs {
				continue
			}
			if dispatch.target != "" {
				targetOK, targetSkipped, targetErr := s.autoTargetCheck(ctx, node, dispatch.target, cfg)
				if targetErr != nil {
					retrySoon = errors.Is(targetErr, errAutoProbeBusy)
					if ctx.Err() == nil {
						status = targetErr.Error()
					}
					return status, retrySoon, false, false
				}
				if !targetSkipped && !targetOK {
					continue
				}
				if !targetSkipped && targetOK {
					// 候选节点实际探测该目标成功，在锁内复核任务有效后清除对应的旧节点-目标失败冷却，
					// 避免切到该节点后后续目标差分误跳过当前节点探测。
					s.mu.Lock()
					if s.autoCheckValidLocked(group, r, cfg, probeNode, false, dispatch.lowGen) {
						r.clearTargetFailure(node, dispatch.target)
					}
					s.mu.Unlock()
				}
			}
			reason := i18n.T("响应延迟明显劣化，已切至更优节点")
			commitOpts := autoCommitOptions{
				fixedFallback:   dispatch.excludeNode,
				retainedMembers: dispatch.retainedMembers,
				checkDepVer:     true,
				depVer:          depVer,
				disconnectStale: true,
			}
			if err := s.autoCommitWith(group, node, probeNode, r, cfg, false, dispatch.lowGen, commitOpts); err != nil {
				if errors.Is(err, errAutoDeprioritizedChanged) {
					depChanged = true
					break
				}
				if errors.Is(err, errAutoStale) {
					return "", false, true, false
				}
				if ctx.Err() == nil {
					status = err.Error()
				}
				return status, false, false, false
			}
			status = fmt.Sprintf(i18n.T("已切换至 %s：%s"), node, reason)
			s.alog.Infof(i18n.T("分组「%s」自动固定切换：%s → %s，原因：%s"), group, oldNode, node, reason)
			s.autoNotify(group, node, reason)
			return status, false, false, true
		}
		if depChanged || s.manualAutoDeprioritizedVersion(group) != depVer {
			// 降权版本已变且重算达到上限或单次任务探测额度耗尽时，按 stale 结束过期任务。
			if reeval+1 >= autoDepReevalMax || totalChecked >= 3 {
				return "", false, ctx.Err() == nil, false
			}
			continue
		}
		break
	}
	return "", false, false, false
}

func (s *Service) autoCandidate(ctx context.Context, node string, cfg model.AutoSwitchSettings, download bool) (bool, error) {
	return s.autoCandidateWith(ctx, node, cfg, download, nil, nil)
}

func (s *Service) autoCandidateWith(ctx context.Context, node string, cfg model.AutoSwitchSettings, download bool, validDownload, validDownloadLocked func() bool) (bool, error) {
	ok, _, err := s.autoCandidateDetailed(ctx, node, cfg, download, validDownload, validDownloadLocked)
	return ok, err
}

// autoCandidateDetailed 在候选验证的基础上返回是否因 5 分钟下载冷却跳过且该冷却样本速度不低于阈值（达标），
// 供调用方基于同一份缓存快照防止冷却穿透到手动降权节点，避免二次读锁/取时在 5 分钟边界产生竞态。
func (s *Service) autoCandidateDetailed(ctx context.Context, node string, cfg model.AutoSwitchSettings, download bool, validDownload, validDownloadLocked func() bool) (ok, coolingHealthy bool, err error) {
	delay, err := s.autoResponseWithTimeout(ctx, node, cfg, autoCandidateReqTimeout(cfg))
	if err != nil {
		return false, false, err
	}
	if delay < 0 || delay > cfg.SlowDelayMs {
		return false, false, nil
	}
	if !download {
		return true, false, nil
	}
	if validDownload != nil && !validDownload() {
		return false, false, errAutoStale
	}
	speed, err := s.autoDownloadWith(ctx, node, cfg, validDownload, validDownloadLocked)
	// 取消任务或低速窗口失效必须立即结束，不能当成普通候选失败继续发请求。
	if ctx.Err() != nil {
		return false, false, ctx.Err()
	}
	if errors.Is(err, errAutoStale) {
		return false, false, errAutoStale
	}
	var networkErr *autoDownloadNetworkError
	if errors.As(err, &networkErr) {
		return false, false, nil
	}
	if errors.Is(err, errAutoDownloadCooling) {
		return false, speed >= int64(cfg.LowSpeedKiB)*1024, nil
	}
	return err == nil && speed >= int64(cfg.LowSpeedKiB)*1024, false, err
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
	// 命中冷却时一并返回该缓存样本速度，供调用方基于同一时刻快照判断样本速度是否不低于阈值（达标）。
	if ok && cached.err == nil && now.Sub(cached.at) < autoDownloadCooldown {
		s.mu.Unlock()
		return cached.speed, fmt.Errorf(i18n.T("节点「%s」：%w"), node, errAutoDownloadCooling)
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
		if i+1 < cfg.DownloadCount && !autoWait(ctx, autoConfirmRetryWait) {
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
	return measureAutoDownloadWithLimit(ctx, client, cfg.DownloadURL, int64(cfg.LowSpeedKiB)*1024)
}

// autoCommitOptions 控制自动切换提交阶段的附加校验与旧连接清理策略。
type autoCommitOptions struct {
	fixedFallback   string   // 固定失效回退接管或保留态普通检查时校验原固定目标未被外部修改或恢复
	retainedMembers []string // 保留态普通检查或候选筛选时校验外组成员集合未发生外部增删变更（不匹配返回 errAutoStale）
	screenedMembers []string // 非保留态提交降权兜底候选时校验外组成员集合未变（不匹配返回 errAutoMembersChanged 供有界重筛）
	checkDepVer     bool     // 是否在同一锁内复核分组手动降权版本号未变
	depVer          uint64   // 本轮候选筛选开始前读取的分组手动降权版本号
	disconnectStale bool     // 全局 DisconnectOnSwitch 关闭时是否清理旧故障节点路径上的存量连接
}

// autoCommit 与手动选择互斥，并在配置操作锁内重新确认任务、选择链与低速窗口仍有效。
func (s *Service) autoCommit(group, node, probeNode string, r *autoSwitchRun, cfg model.AutoSwitchSettings, checkLow bool, lowGen uint64) error {
	return s.autoCommitWith(group, node, probeNode, r, cfg, checkLow, lowGen, autoCommitOptions{disconnectStale: true})
}

// autoCommitWith 在基础提交校验之外，支持固定失效回退与成员快照校验、降权版本号一致性复核与按场景控制旧连接清理。
func (s *Service) autoCommitWith(group, node, probeNode string, r *autoSwitchRun, cfg model.AutoSwitchSettings, checkLow bool, lowGen uint64, opts autoCommitOptions) error {
	// 手动选择可能正在等控制器响应，排队期间先让其他设置操作继续。
	s.autoSelectMu.Lock()
	defer s.autoSelectMu.Unlock()
	s.opMu.Lock()
	defer s.opMu.Unlock()
	s.mu.Lock()
	if !s.autoCheckValidLocked(group, r, cfg, probeNode, checkLow, lowGen) ||
		!s.autoRetainedAnchorValidLocked(group, opts.fixedFallback, opts.retainedMembers) {
		s.mu.Unlock()
		return errAutoStale
	}
	if opts.checkDepVer && s.manualAutoDeprioritizedVer[group] != opts.depVer {
		s.mu.Unlock()
		return errAutoDeprioritizedChanged
	}
	if len(opts.screenedMembers) > 0 && !s.autoRetainedAnchorValidLocked(group, "", opts.screenedMembers) {
		s.mu.Unlock()
		return errAutoMembersChanged
	}
	// 在调用控制器前登记提交目标，使 selectProxy 刷新快照期间的连接回调不会误替换本记录。
	oldMember := r.node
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
		// 旧节点的重试原因、目标假活状态、慢首包状态和下载配额不能沿用到新节点。
		r.retryReason = ""
		r.retryProbeNode = ""
		r.errorPending = false
		r.logPending = false
		r.logTarget = ""
		r.hardLogPending = false
		r.stallPending = false
		r.stallTarget = ""
		r.slowPending = false
		r.slowFirstSeen = nil
		r.slowCounted = nil
		r.slowHits = nil
		r.targets = nil
		r.deadTargets = nil
		r.lastDownload = time.Time{}
		r.lastDownloadProbeNode = ""
		r.lowSince = time.Time{}
		r.clearFixedRetained()
	}
	s.mu.Unlock()
	if opts.disconnectStale {
		// 即使全局未开「切换时断开连接」，自动故障换点后也精准清理仍挂在旧故障节点上的连接，让浏览器立即重连走新节点。
		s.disconnectStaleAutoConns(group, oldMember, probeNode, node)
	}
	return nil
}

// autoHandleFixedFallback 处理自动组固定节点失效回退（Fixed != Now）：
// 若内核回退节点未被手动降权，优先验证它并在健康且可直接固定时直接固定，消除「固定不可用」并保活存量连接；
// 若内核回退节点已被手动降权，优先在未降权候选中寻找健康节点（未确认回退节点故障时保留其健康存量连接），
// 仅在所有未降权节点均不可用时才兜底固定回退节点或其他已降权候选。
func (s *Service) autoHandleFixedFallback(ctx context.Context, group, oldNode, probeNode string, r *autoSwitchRun, cfg model.AutoSwitchSettings, dispatch autoCheckDispatch) (status string, retrySoon, stale, switched bool) {
	status, retrySoon, stale, switched, _ = s.autoHandleFixedFallbackWithRetain(ctx, group, oldNode, probeNode, r, cfg, dispatch)
	return
}

func (s *Service) autoHandleFixedFallbackWithRetain(ctx context.Context, group, oldNode, probeNode string, r *autoSwitchRun, cfg model.AutoSwitchSettings, dispatch autoCheckDispatch) (status string, retrySoon, stale, switched, retained bool) {
	status = i18n.T("监测中")
	stillValid := func() bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return ctx.Err() == nil && s.autoCheckValidLocked(group, r, cfg, probeNode, false, dispatch.lowGen) && s.autoFixedFallbackValidLocked(group, dispatch.fixedFallback)
	}
	if !stillValid() {
		return status, false, ctx.Err() == nil, false, false
	}

	// recordFaults 在任务仍有效时将已确认不可用的节点记入故障降权，并返回当前回退节点是否可直接固定。
	recordFaults := func(includeFixed, includeProbe bool) bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		canFixProbe := s.autoCanFixMemberLocked(group, probeNode)
		if ctx.Err() == nil && s.autoCheckValidLocked(group, r, cfg, probeNode, false, dispatch.lowGen) && s.autoFixedFallbackValidLocked(group, dispatch.fixedFallback) {
			now := s.d.now()
			if s.autoFaults == nil {
				s.autoFaults = make(map[string]time.Time)
			}
			if includeFixed && s.autoCanFixMemberLocked(group, dispatch.fixedFallback) {
				s.autoFaults[dispatch.fixedFallback] = now
			}
			if includeProbe {
				s.autoFaults[probeNode] = now
			}
		}
		return canFixProbe
	}

	// commitTarget 返回 done（流程已终结）和 depChanged（提交时发现降权版本变化需重算）。
	commitTarget := func(target, fromLabel, reason string, depVer uint64, disconnectStale bool, screenedMembers []string) (done, depChanged bool) {
		opts := autoCommitOptions{
			fixedFallback:   dispatch.fixedFallback,
			retainedMembers: screenedMembers,
			checkDepVer:     true,
			depVer:          depVer,
			disconnectStale: disconnectStale,
		}
		if err := s.autoCommitWith(group, target, probeNode, r, cfg, false, dispatch.lowGen, opts); err != nil {
			if errors.Is(err, errAutoDeprioritizedChanged) {
				return false, true
			}
			if errors.Is(err, errAutoStale) {
				stale = true
				return true, false
			}
			if ctx.Err() == nil {
				status = err.Error()
			}
			return true, false
		}
		status = fmt.Sprintf(i18n.T("已切换至 %s：%s"), target, reason)
		s.alog.Infof(i18n.T("分组「%s」自动固定切换：%s → %s，原因：%s"), group, fromLabel, target, reason)
		s.autoNotify(group, target, reason)
		switched = true
		return true, false
	}

	// candCache 在单次固定回退任务内跨重算复用已确定的候选通用探测结果（成功或失败），
	// 避免版本变化重算时重复探测同一候选；忙、取消、失效与控制器错误不写入缓存，曾成功但提交被拒的候选仍可重新参与提交。
	candCache := map[string]bool{}

	// tryCandidates 按要求筛选未降权或已降权候选；返回 done（已切换/出错/失效）与 depChanged（需重算）。
	tryCandidates := func(nodes, screenedMembers []string, onlyNormal, onlyDeprioritized bool, reason string, depVer uint64, disconnectStale bool) (done, depChanged bool) {
		for _, node := range nodes {
			if node == probeNode || node == dispatch.fixedFallback {
				continue
			}
			dep := s.isManualAutoDeprioritized(group, node)
			if (onlyNormal && dep) || (onlyDeprioritized && !dep) {
				continue
			}
			if !stillValid() {
				stale = ctx.Err() == nil
				return true, false
			}
			candOK, cached := candCache[node]
			if !cached {
				var candErr error
				candOK, candErr = s.autoCandidateWith(ctx, node, cfg, false, nil, nil)
				if candErr != nil {
					if errors.Is(candErr, errAutoStale) {
						stale = true
						return true, false
					}
					retrySoon = errors.Is(candErr, errAutoProbeBusy)
					if ctx.Err() == nil {
						status = candErr.Error()
					}
					return true, false
				}
				candCache[node] = candOK
			}
			if !candOK {
				continue
			}
			return commitTarget(node, oldNode, reason, depVer, disconnectStale, screenedMembers)
		}
		return false, false
	}

	checkProbe := func() (probeOK, aborted bool) {
		ok, err := s.autoCandidateWith(ctx, probeNode, cfg, false, nil, nil)
		if err != nil {
			if errors.Is(err, errAutoStale) {
				stale = true
				return false, true
			}
			retrySoon = errors.Is(err, errAutoProbeBusy)
			if ctx.Err() == nil {
				status = err.Error()
				if !retrySoon {
					s.alog.Warnf(i18n.T("分组「%s」自动切换检测未完成：%v"), group, err)
				}
			}
			return false, true
		}
		return ok, false
	}

	switchReason := i18n.T("固定节点不可用，已切至可用节点")
	probeChecked := false
	probeOK := false
	probeFaultRecorded := false
	// ensureProbeChecked 在单次固定回退任务内至多探测一次实际回退出口；
	// 正常完成且确认失败（!aborted && !probeOK）时，在任何基于 depVer 的重算跳转前经 recordFaults 校验记录一次出口故障，
	// 后续复用 probeOK 时不再重复续期，避免版本变化重算漏记已确认失败的回退出口。
	ensureProbeChecked := func() (aborted bool) {
		if probeChecked {
			return false
		}
		ok, stop := checkProbe()
		if stop {
			return true
		}
		probeChecked = true
		probeOK = ok
		if !probeOK && !probeFaultRecorded {
			recordFaults(false, true)
			probeFaultRecorded = true
		}
		return false
	}
	for reeval := 0; reeval < autoDepReevalMax; reeval++ {
		if !stillValid() {
			return status, false, ctx.Err() == nil, false, false
		}
		s.mu.RLock()
		depVer := s.manualAutoDeprioritizedVer[group]
		probeDep := s.isManualAutoDeprioritizedLocked(group, probeNode)
		s.mu.RUnlock()

		if probeDep {
			// 内核回退节点已被用户手动降权：先将原固定节点记入故障，并优先寻找未降权的健康候选，避免直接固定已降权节点。
			recordFaults(true, false)
			candidates, screenedMembers := s.orderedAutoCandidatesWithMembers(ctx, group, probeNode, cfg)
			// 仅在回退节点已确认故障时清理其旧连接；单纯按优先级从健康回退节点切到普通候选时保留存量连接。
			if done, depChanged := tryCandidates(candidates, screenedMembers, true, false, switchReason, depVer, probeChecked && !probeOK); depChanged {
				continue
			} else if done {
				return status, retrySoon, stale, switched, false
			}
			if s.manualAutoDeprioritizedVersion(group) != depVer {
				continue
			}
			// 所有未降权候选均不可用时，再兜底验证当前已降权的回退节点；健康则直接固定以减少断连。
			if !stillValid() {
				return status, false, ctx.Err() == nil, false, false
			}
			if ensureProbeChecked() {
				return status, retrySoon, stale, false, false
			}
			if s.manualAutoDeprioritizedVersion(group) != depVer {
				continue
			}
			canFixProbe := recordFaults(false, false)
			if probeOK && canFixProbe {
				if done, depChanged := commitTarget(probeNode, dispatch.fixedFallback, switchReason, depVer, false, screenedMembers); depChanged {
					continue
				} else if done {
					return status, retrySoon, stale, switched, false
				}
			}
			if s.manualAutoDeprioritizedVersion(group) != depVer {
				continue
			}
			reason := i18n.T("固定节点及回退节点均不可用")
			if probeOK {
				reason = switchReason
			}
			if done, depChanged := tryCandidates(candidates, screenedMembers, false, true, reason, depVer, !probeOK); depChanged {
				continue
			} else if done {
				return status, retrySoon, stale, switched, false
			}
			if s.manualAutoDeprioritizedVersion(group) != depVer {
				continue
			}
			if !stillValid() {
				return status, false, ctx.Err() == nil, false, false
			}
			s.mu.Lock()
			if s.autoRuns[group] == r {
				r.clearFixedRetained()
			}
			s.mu.Unlock()
			status = i18n.T("没有检测通过的备用节点，保留当前节点")
			s.alog.Warnf(i18n.T("分组「%s」%s，原因：%s"), group, status, reason)
			s.notifyFixedFallbackOnAutoFail(group, dispatch.fixedFallback, oldNode)
			return status, false, false, false, false
		}

		if ensureProbeChecked() {
			return status, retrySoon, stale, false, false
		}
		// 检测回退出口期间若手动降权状态变化，保留已确定的 probeOK（失败已记录一次故障）并立即进入有界重算，避免用过期版本继续排序与探测候选。
		if s.manualAutoDeprioritizedVersion(group) != depVer {
			continue
		}
		// 将已失效的原固定具体节点记入故障降权；实际回退出口失败已在 ensureProbeChecked 中记录一次且不重复续期。
		canFixProbe := recordFaults(true, false)
		if probeOK && canFixProbe {
			if done, depChanged := commitTarget(probeNode, dispatch.fixedFallback, switchReason, depVer, false, nil); depChanged {
				continue
			} else if done {
				return status, retrySoon, stale, switched, false
			}
		}

		reason := i18n.T("固定节点及回退节点均不可用")
		if probeOK {
			reason = switchReason
		}
		candidates, screenedMembers := s.orderedAutoCandidatesWithMembers(ctx, group, probeNode, cfg)
		// 回退实际出口健康且未降权但无法直接固定（如经由子组）时，仅尝试未降权直属候选；
		// 仅在回退出口确实探测失败（!probeOK）时才允许已降权候选兜底。
		if done, depChanged := tryCandidates(candidates, screenedMembers, probeOK, false, reason, depVer, !probeOK); depChanged {
			continue
		} else if done {
			return status, retrySoon, stale, switched, false
		}
		if s.manualAutoDeprioritizedVersion(group) != depVer {
			continue
		}
		if probeOK {
			// 在同一把锁内复核任务有效、固定回退态未变、当前外组成员与实际筛选快照一致且降权版本稳定后，
			// 绑定健康子组保留标记并撤销同叶已过期的非带宽通用连接/响应故障重试。
			s.mu.Lock()
			valid := ctx.Err() == nil &&
				s.autoCheckValidLocked(group, r, cfg, probeNode, false, dispatch.lowGen) &&
				s.autoFixedFallbackValidLocked(group, dispatch.fixedFallback)
			membersMatch := s.autoRetainedAnchorValidLocked(group, dispatch.fixedFallback, screenedMembers)
			verChanged := s.manualAutoDeprioritizedVer[group] != depVer
			if valid && membersMatch && !verChanged {
				r.fixedRetainedTarget = dispatch.fixedFallback
				r.fixedRetainedProbe = probeNode
				r.fixedRetainedMembers = screenedMembers
				r.fixedRetainedDepVer = depVer
				// 本次固定回退已确认同叶通用探针健康：仅清理同叶过期的非带宽故障重试与对应 errorPending，
				// 完整保留独立到达的拨号日志、假活、慢首包待办，以及带宽重试、低速窗口、共享下载样本与故障历史。
				if r.retryReason != "" &&
					r.retryReason != i18n.T("下载速度持续低于阈值") &&
					(r.retryProbeNode == "" || r.retryProbeNode == probeNode) {
					r.retryReason = ""
					r.retryProbeNode = ""
					if !r.logPending {
						r.errorPending = false
					}
				}
			}
			if valid && !membersMatch && s.autoRuns[group] == r {
				r.clearFixedRetained()
			}
			s.mu.Unlock()
			if !valid || !membersMatch {
				return status, false, ctx.Err() == nil, false, false
			}
			if verChanged {
				continue
			}
			// 无可用未降权直属候选时保留当前健康子组出口：维持中性「监测中」状态，不记故障、不清连接、不输出全败告警，
			// 并在版本稳定且仍处同一回退态时按既有去重与冷却规则补发原固定失效应用内提醒（传外组成员名 oldNode）。
			s.notifyFixedFallbackOnAutoFail(group, dispatch.fixedFallback, oldNode)
			return status, false, false, false, true
		}
		if !stillValid() {
			return status, false, ctx.Err() == nil, false, false
		}
		s.mu.Lock()
		if s.autoRuns[group] == r {
			r.clearFixedRetained()
		}
		s.mu.Unlock()
		status = i18n.T("没有检测通过的备用节点，保留当前节点")
		s.alog.Warnf(i18n.T("分组「%s」%s，原因：%s"), group, status, reason)
		// 自动接管未能切换到任何健康备用节点时，兜底补发应用内固定节点回退警告 Toast（受同一去重与冷却保护）。
		s.notifyFixedFallbackOnAutoFail(group, dispatch.fixedFallback, oldNode)
		return status, false, false, false, false
	}
	return status, false, ctx.Err() == nil, false, false
}

// targetDiffResult 汇总一次目标级 A/B 差分探测的细分结果，供常规差分与硬超时快速路径复用。
type targetDiffResult struct {
	status           string
	retrySoon        bool
	stale            bool
	switched         bool
	abortedErr       bool // 控制器或探测通道报错中断，调用方不得继续追加通用探测
	currentReachable bool // 当前节点目标已可达（或跳过探测/命中死站负缓存）
}

// autoHandleTargetDiff 在通用双探针正常但具体业务目标持续失败时执行 A/B 差分对照：
// 仅当当前节点连不上该目标且存在既通过通用健康检查又能连上该目标的候选节点时才切换，
// 避免目标网站自身宕机时误切健康节点。
func (s *Service) autoHandleTargetDiff(ctx context.Context, group, oldNode, probeNode string, r *autoSwitchRun, cfg model.AutoSwitchSettings, dispatch autoCheckDispatch) (status string, retrySoon, stale, switched bool) {
	res := s.autoRunTargetDiff(ctx, group, oldNode, probeNode, r, cfg, dispatch)
	return res.status, res.retrySoon, res.stale, res.switched
}

func (s *Service) autoRunTargetDiff(ctx context.Context, group, oldNode, probeNode string, r *autoSwitchRun, cfg model.AutoSwitchSettings, dispatch autoCheckDispatch) targetDiffResult {
	res := targetDiffResult{status: i18n.T("监测中")}
	s.mu.RLock()
	validNow := ctx.Err() == nil &&
		s.autoCheckValidLocked(group, r, cfg, probeNode, false, dispatch.lowGen) &&
		s.autoRetainedAnchorValidLocked(group, dispatch.excludeNode, dispatch.retainedMembers)
	now := s.autoNow()
	deadCooling := validNow && len(r.deadTargets) > 0 && r.deadTargetCooling(now, dispatch.target)
	currentCooling := validNow && r.targetFailureCooling(now, probeNode, dispatch.target)
	s.mu.RUnlock()
	if !validNow {
		res.stale = ctx.Err() == nil
		return res
	}
	if deadCooling {
		res.status = i18n.Tf("目标 %s 在备用节点同样不可达，保留当前节点", dispatch.target)
		res.currentReachable = true
		return res
	}
	reachable, skipped := false, false
	var err error
	if !currentCooling {
		reachable, skipped, err = s.autoTargetCheck(ctx, probeNode, dispatch.target, cfg)
	}
	if err != nil {
		res.retrySoon = errors.Is(err, errAutoProbeBusy)
		res.abortedErr = !res.retrySoon
		if ctx.Err() == nil {
			res.status = err.Error()
			if !res.retrySoon {
				s.alog.Warnf(i18n.T("分组「%s」自动切换检测未完成：%v"), group, err)
			}
		}
		return res
	}
	if skipped || reachable {
		if reachable {
			s.mu.Lock()
			if s.autoCheckValidLocked(group, r, cfg, probeNode, false, dispatch.lowGen) {
				r.clearTargetFailure(probeNode, dispatch.target)
			}
			s.mu.Unlock()
		}
		res.currentReachable = true
		return res
	}
	if !currentCooling {
		s.mu.Lock()
		if s.autoCheckValidLocked(group, r, cfg, probeNode, false, dispatch.lowGen) {
			r.recordTargetFailure(s.autoNow(), probeNode, dispatch.target)
		}
		s.mu.Unlock()
	}
	reason := i18n.Tf("无法访问目标 %s", dispatch.target)
	// 跨降权重算累计单次任务的实际备用目标探测次数（上限 autoTargetProbeMax），
	// 并单独记录本次调用中实际探测目标失败的节点集合，与累计额度分离。
	totalChecked := 0
	failedThisCall := map[string]struct{}{}
	for reeval := 0; reeval < autoDepReevalMax; reeval++ {
		depVer := s.manualAutoDeprioritizedVersion(group)
		depChanged := false
		roundFailedEvidence := 0
		roundSkippedCooling := 0
		quotaTruncated := false
		candidates, screenedMembers := s.orderedAutoCandidatesWithMembers(ctx, group, probeNode, cfg)
		for _, node := range candidates {
			// 目标级差分属于单目标不可达切换，按节点整体可用性语义绝不切向手动降权节点，并排除仍失效的原固定目标；
			// 若整节点已故障，硬超时未切换后会落回常规 autoConfirm 并在未降权节点全败时合法兜底。
			if node == probeNode || (dispatch.excludeNode != "" && node == dispatch.excludeNode) || s.isManualAutoDeprioritized(group, node) {
				continue
			}
			if !s.autoCheckValidWithRetained(group, r, cfg, probeNode, false, dispatch.lowGen, dispatch.excludeNode, dispatch.retainedMembers) || ctx.Err() != nil {
				res.stale = ctx.Err() == nil
				return res
			}
			// 先检查该候选针对此目标的失败冷却，冷却中直接跳过，不触发通用探测也不消耗目标探测配额。
			s.mu.RLock()
			targetCooling := r.targetFailureCooling(s.autoNow(), node, dispatch.target)
			s.mu.RUnlock()
			if targetCooling {
				roundSkippedCooling++
				// 若该节点已在本次任务较早重算轮次实测目标失败，保留有效失败证据，防止次轮命中冷却后漏写死站负缓存。
				if _, failedHere := failedThisCall[node]; failedHere {
					roundFailedEvidence++
				}
				continue
			}
			if totalChecked >= autoTargetProbeMax {
				quotaTruncated = true
				break
			}
			candOK, candErr := s.autoCandidateWith(ctx, node, cfg, false, nil, nil)
			if candErr != nil {
				if errors.Is(candErr, errAutoStale) {
					res.stale = true
					return res
				}
				res.retrySoon = errors.Is(candErr, errAutoProbeBusy)
				res.abortedErr = !res.retrySoon
				if ctx.Err() == nil {
					res.status = candErr.Error()
				}
				return res
			}
			if !candOK {
				continue
			}
			targetOK, targetSkipped, targetErr := s.autoTargetCheck(ctx, node, dispatch.target, cfg)
			if targetErr != nil {
				res.retrySoon = errors.Is(targetErr, errAutoProbeBusy)
				res.abortedErr = !res.retrySoon
				if ctx.Err() == nil {
					res.status = targetErr.Error()
				}
				return res
			}
			if !targetSkipped {
				totalChecked++
			}
			if targetSkipped || !targetOK {
				if !targetSkipped {
					s.mu.Lock()
					valid := s.autoCheckValidLocked(group, r, cfg, probeNode, false, dispatch.lowGen)
					if valid {
						r.recordTargetFailure(s.autoNow(), node, dispatch.target)
					}
					s.mu.Unlock()
					if valid {
						failedThisCall[node] = struct{}{}
						roundFailedEvidence++
					}
				}
				continue
			}
			delete(failedThisCall, node)
			s.mu.Lock()
			if s.autoCheckValidLocked(group, r, cfg, probeNode, false, dispatch.lowGen) {
				r.clearTargetFailure(node, dispatch.target)
			}
			s.mu.Unlock()
			commitOpts := autoCommitOptions{
				fixedFallback:   dispatch.excludeNode,
				retainedMembers: dispatch.retainedMembers,
				checkDepVer:     true,
				depVer:          depVer,
				disconnectStale: true,
			}
			if err := s.autoCommitWith(group, node, probeNode, r, cfg, false, dispatch.lowGen, commitOpts); err != nil {
				if errors.Is(err, errAutoDeprioritizedChanged) {
					depChanged = true
					break
				}
				if errors.Is(err, errAutoStale) {
					res.stale = true
					return res
				}
				res.abortedErr = true
				if ctx.Err() == nil {
					res.status = err.Error()
				}
				return res
			}
			res.switched = true
			res.status = fmt.Sprintf(i18n.T("已切换至 %s：%s"), node, reason)
			s.alog.Infof(i18n.T("分组「%s」自动固定切换：%s → %s，原因：%s"), group, oldNode, node, reason)
			s.autoNotify(group, node, reason)
			return res
		}
		if depChanged {
			// 版本变化且达到重算上限或单次目标探测额度耗尽时，按 stale 结束过期任务，不凭不完整候选集写站点负缓存。
			if reeval+1 >= autoDepReevalMax || totalChecked >= autoTargetProbeMax {
				res.stale = ctx.Err() == nil
				return res
			}
			continue
		}
		// 降权重算轮次因累计配额耗尽而截断未探测普通候选时，无法确认新恢复候选不可达，按 stale 退出且不写死站负缓存。
		if reeval > 0 && quotaTruncated {
			res.stale = ctx.Err() == nil
			return res
		}
		// 在同一把 s.mu 临界区内完成最终降权版本、保留态固定锚点/成员快照、本轮筛选成员快照复核与站点负缓存写入，
		// 杜绝取消降权、外部变更或探测中途新增普通成员后回写过期缓存。
		s.mu.Lock()
		stillValid := ctx.Err() == nil &&
			s.autoCheckValidLocked(group, r, cfg, probeNode, false, dispatch.lowGen) &&
			s.autoRetainedAnchorValidLocked(group, dispatch.excludeNode, dispatch.retainedMembers)
		verChanged := s.manualAutoDeprioritizedVer[group] != depVer
		membersChanged := len(screenedMembers) > 0 && !s.autoRetainedAnchorValidLocked(group, "", screenedMembers)
		if stillValid && !verChanged && !membersChanged && roundFailedEvidence > 0 {
			// 仅在版本与成员稳定且确实有合格普通候选在本次调用中实测目标不可达时，写入短期死站负缓存防周期探测风暴。
			r.recordDeadTarget(s.autoNow(), dispatch.target)
		}
		s.mu.Unlock()
		if !stillValid {
			res.stale = ctx.Err() == nil
			return res
		}
		if verChanged || membersChanged {
			if reeval+1 >= autoDepReevalMax || totalChecked >= autoTargetProbeMax {
				res.stale = ctx.Err() == nil
				return res
			}
			continue
		}
		if roundFailedEvidence == 0 && roundSkippedCooling == 0 {
			// 没有任何备用节点通过通用健康检查（且无冷却跳过候选）时，实际未对备用节点执行过目标探测，不能误报目标站点自身不可达。
			res.status = i18n.T("没有检测通过的备用节点，保留当前节点")
			return res
		}
		// 所有健康候选均无法访问该目标时视为目标站点自身异常，保留当前节点且不记入节点故障降权。
		res.status = i18n.Tf("目标 %s 在备用节点同样不可达，保留当前节点", dispatch.target)
		return res
	}
	res.stale = ctx.Err() == nil
	return res
}

// autoTargetCheck 通过独立探测通道对指定外网目标执行只读建连/TLS 握手探测。
// 在未提供 autoTargetProbe 且 httpVia 已被测试替换时优雅跳过，避免单元测试拨号假端口。
func (s *Service) autoTargetCheck(ctx context.Context, node, target string, cfg model.AutoSwitchSettings) (reachable, skipped bool, err error) {
	probeFn := s.d.autoTargetProbe
	if probeFn == nil {
		if !isDefaultViaHook(s.d.httpVia) {
			return false, true, nil
		}
		probeFn = probeTargetVia
	}
	ping, cancel := context.WithTimeout(ctx, ctrlTimeout)
	_, err = s.d.ctrl.Version(ping)
	cancel()
	if err != nil {
		return false, false, fmt.Errorf(i18n.T("控制器不可用，暂不判断节点状态：%w"), err)
	}
	if !s.probeExitMu.TryLock() {
		return false, false, errAutoProbeBusy
	}
	defer s.probeExitMu.Unlock()
	s.mu.RLock()
	port := s.state.probePort
	s.mu.RUnlock()
	if port == 0 {
		return false, false, errProbePort
	}
	member := s.probeMember(node)
	if err := s.d.ctrl.SelectProxy(ctx, probeGroup, member); err != nil {
		return false, false, fmt.Errorf(i18n.T("切换探测节点「%s」失败：%v"), member, err)
	}
	delay, err := probeFn(ctx, port, target)
	if err != nil {
		return false, false, err
	}
	return delay >= 0 && delay <= cfg.SlowDelayMs, false, nil
}

// probeTargetVia 通过本地 HTTP 代理端口对目标做无副作用只读建连探测：
// 常见 TLS 端口补做 TLS 握手（含 SNI），常见 HTTP 端口域名补做极简 HEAD 请求，
// 服务端主动发首包（Banner）端口只读等待首字节，避免流代理协议懒拨号导致的本地 CONNECT 假 200。
func probeTargetVia(ctx context.Context, port int, target string) (int, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	proxyAddr := fmt.Sprintf("127.0.0.1:%d", port)
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(reqCtx, "tcp", proxyAddr)
	if err != nil {
		if ctx.Err() != nil {
			return -1, ctx.Err()
		}
		return -1, fmt.Errorf(i18n.T("探测通道不可用：%w"), err)
	}
	defer conn.Close()
	// 仅把单次 5 秒超时写入 socket 死线；父 ctx 的取消/超时交由 AfterFunc 触发，
	// 保证唤醒读取时 ctx.Err() 已就绪，避免 Windows 下 socket 定时器略早于 context 定时器触发导致漏判取消。
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	stopCancel := context.AfterFunc(reqCtx, func() { _ = conn.SetDeadline(time.Now()) })
	defer stopCancel()
	start := time.Now()
	req := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", target, target)
	if _, err := conn.Write([]byte(req)); err != nil {
		if ctx.Err() != nil {
			return -1, ctx.Err()
		}
		return -1, nil
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil {
		if ctx.Err() != nil {
			return -1, ctx.Err()
		}
		return -1, nil
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return -1, nil
	}
	host, dstPort, err := net.SplitHostPort(target)
	if err != nil {
		return -1, nil
	}
	switch dstPort {
	case "443", "8443", "2053", "2083", "2087", "2096", "9443", "853", "465", "993", "995", "636":
		tlsCfg := &tls.Config{InsecureSkipVerify: true}
		if net.ParseIP(host) == nil {
			tlsCfg.ServerName = host
		}
		tlsConn := tls.Client(conn, tlsCfg)
		if err := tlsConn.HandshakeContext(reqCtx); err != nil {
			if ctx.Err() != nil {
				return -1, ctx.Err()
			}
			return -1, nil
		}
		// HTTPS 的 TLS 握手成功后还需收到无副作用 HEAD 的 HTTP 响应；非 HTTP TLS 服务只验证握手。
		if slices.Contains([]string{"443", "8443", "2053", "2083", "2087", "2096", "9443"}, dstPort) {
			head := fmt.Sprintf("HEAD / HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", target)
			if _, err := tlsConn.Write([]byte(head)); err != nil {
				if ctx.Err() != nil {
					return -1, ctx.Err()
				}
				return -1, nil
			}
			tlsResp, err := http.ReadResponse(bufio.NewReader(tlsConn), &http.Request{Method: http.MethodHead})
			if err != nil {
				if ctx.Err() != nil {
					return -1, ctx.Err()
				}
				return -1, nil
			}
			_ = tlsResp.Body.Close()
		}
	case "80", "8080", "8880", "2052", "2082", "2086", "2095":
		// 仅对域名目标发只读 HEAD 检查端到端连通，纯 IP（如 MTProto 等非 HTTP 协议）止步于 CONNECT。
		if net.ParseIP(host) == nil {
			head := fmt.Sprintf("HEAD / HTTP/1.0\r\nHost: %s\r\nConnection: close\r\n\r\n", host)
			if _, err := conn.Write([]byte(head)); err != nil {
				if ctx.Err() != nil {
					return -1, ctx.Err()
				}
				return -1, nil
			}
			line, err := br.ReadString('\n')
			if err != nil || !strings.HasPrefix(line, "HTTP/") {
				if ctx.Err() != nil {
					return -1, ctx.Err()
				}
				return -1, nil
			}
		}
	case "22", "21", "25", "587", "110", "143":
		// SSH/FTP/SMTP/POP3/IMAP 由服务端主动发送欢迎 Banner，只读等待首字节即可零副作用击穿假 200 黑洞。
		if _, err := br.Peek(1); err != nil {
			if ctx.Err() != nil {
				return -1, ctx.Err()
			}
			return -1, nil
		}
	}
	return max(1, int(time.Since(start)/time.Millisecond)), nil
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
	s.Raise(NewNotice(EvAutoSwitched,
		i18n.Tf("分组「%s」已自动切换到 %s", group, node), reason).About(group))
}
