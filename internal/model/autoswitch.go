package model

// AutoSwitchSettings 是分组自动切换的共用规则；未开启任何分组时不产生检测流量。
type AutoSwitchSettings struct {
	Groups          []string `json:",omitempty"` // 已开启的分组名称，其他分组仍在界面中显示。
	Notify          bool     // 自动切换成功后发系统通知（不弹应用内提示条）；默认关闭。
	LowSpeedKiB     int      // 下载低速阈值，单位 KiB/s。
	LowSeconds      int      // 业务连接持续低速多久后才进行主动复测。
	SlowDelayMs     int      // 主动确认时的响应慢阈值。
	SlowCount       int      // 连续响应慢次数。
	FailureCount    int      // 连续失败轮数，每轮都使用第二个地址确认。
	DownloadCount   int      // 连续下载慢次数。
	CooldownSeconds int      // 自动或手动切换后的冷却时间。
	DownloadURL     string   // 下载测试文件，至少可返回4MiB正文。
	ConfirmURL      string   // 主测速地址失败时的独立确认地址。
}
