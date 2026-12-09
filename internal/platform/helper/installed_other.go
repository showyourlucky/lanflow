//go:build !windows && !darwin && !linux

package helper

// InstalledDataDir reports "" on platforms without the privileged helper.
func InstalledDataDir() string { return "" }
