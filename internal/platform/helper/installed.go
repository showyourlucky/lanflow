//go:build windows || darwin || linux

package helper

import "lanflow/internal/platform/helper/service"

// InstalledDataDir returns the data directory the installed privileged helper
// runs the core in — the one its install recorded — and "" when that cannot be
// read: no helper installed, a config of another release, or a location the
// current user may not read (Program Files on Windows is world-readable, a
// config under /etc or /Library needs root).
//
// 权限组件把内核的工作目录、配置和日志都钉在安装时记录的数据目录里
// （service.Config.DataDir），应用据此判断「已安装的组件是否还认得现在的
// 数据目录」：搬迁过数据目录的便携安装需要知道这一点，否则 TUN 只会在启动
// 内核时莫名失败。
func InstalledDataDir() string {
	cfg, err := service.LoadConfig(service.ConfigPath)
	if err != nil || cfg.DataDir == "" {
		return ""
	}
	return cfg.DataDir
}
