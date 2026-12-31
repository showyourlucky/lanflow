package i18n

// English of the texts added while integrating the review fixes.
func init() {
	registerEN(func() map[string]string {
		return map[string]string{
			// main.go
			"迁移数据目录到 %s 失败：%v（继续使用 %s）": "Failed to move the data directory to %s: %v (keeping %s)",
		}
	})
}
