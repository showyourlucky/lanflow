package i18n

// 自动切换的配置、运行状态与检测错误沿用全局语言目录。
func init() {
	registerEN(func() map[string]string {
		return map[string]string{
			"自动切换":    "Automatic switching",
			"自动切换 %s": "Automatic switching for %s",
			"平时观察已有连接，持续低速或连接异常时才主动复测；确认异常后按分组原始顺序切换。手动操作后仍保持开启。": "Observes existing connections and tests only after sustained low speed or connection errors. Confirmed problems switch nodes in the group's original order. Manual changes keep this enabled.",
			"暂无分组，请先加载配置": "No groups available. Load a configuration first.",
			"监测中":         "Monitoring",
			"低速阈值（KiB/s）":       "Low speed threshold (KiB/s)",
			"持续低速（秒）":           "Low speed duration (seconds)",
			"响应慢阈值（毫秒）":         "Slow response threshold (ms)",
			"响应慢确认次数":           "Slow response confirmations",
			"失败确认轮数":            "Failure confirmation rounds",
			"下载慢确认次数":           "Slow download confirmations",
			"切换冷却（秒）":           "Switch cooldown (seconds)",
			"下载测试地址":            "Download test URL",
			"备用确认地址":            "Secondary confirmation URL",
			"下载复测每次最多4MiB、10秒；同一节点两轮检测至少间隔5分钟。没有业务连接时不测下载，低流量不会直接切换。": "Download tests use up to 4 MiB and 10 seconds each, with at least 5 minutes between rounds per node. No download test runs without business connections. Low traffic alone never switches nodes.",
			"输入无效，请检查地址或数值范围":                "Invalid input. Check the URL or value range.",
			"切换后通知":                            "Notify after switching",
			"自动切换成功后发系统通知，窗口隐藏或托盘时也能看到": "Sends a system notification after an automatic switch, also while the window is hidden or in the tray",
			"分组「%s」已自动切换到 %s":                  "Group [%s] switched automatically to %s",
			"正在确认节点状态":                       "Checking node health",
			"手动操作后冷却中":                       "Cooling down after a manual change",
			"下载测试地址无效：%w":                    "Invalid download test URL: %w",
			"下载测试请求失败：%w":                    "Download test request failed: %w",
			"下载测试源响应无效（HTTP %d）":             "Invalid download test source response (HTTP %d)",
			"下载测试样本不足或中断：%w":                 "Download sample too short or interrupted: %w",
			"下载检测冷却中":                        "Download test cooling down",
			"其他检测占用通道，稍后重试":                  "Another test is using the channel. Retrying shortly.",
			"分组「%s」自动切换检测未完成：%v":             "Automatic switching check for group [%s] did not complete: %v",
			"下载速度持续低于阈值":                     "Download speed stayed below the threshold",
			"已切换至 %s：%s":                     "Switched to %s: %s",
			"分组「%s」自动固定切换：%s → %s，原因：%s":     "Group [%s] automatically fixed from %s to %s; reason: %s",
			"没有检测通过的备用节点，保留当前节点":             "No backup node passed the checks. Keeping the current node.",
			"分组「%s」%s，原因：%s":                 "Group [%s] %s; reason: %s",
			"控制器不可用，暂不判断节点状态：%w":             "Controller unavailable. Node health cannot be assessed: %w",
			"确认测试地址无效：%w":                    "Invalid confirmation test URL: %w",
			"确认测试地址返回无效状态（HTTP %d），暂不判断节点故障": "Confirmation URL returned an invalid status (HTTP %d). Node failure cannot be assessed.",
			"多个测试地址连续连接失败":                   "Repeated connection failures to multiple test URLs",
			"响应延迟持续超过阈值":                     "Response latency stayed above the threshold",
			"节点「%s」：%w":                      "Node [%s]: %w",
			"分组状态已变化，已撤销旧切换任务":               "Group state changed. The previous switching task was cancelled.",
		}
	})
}
