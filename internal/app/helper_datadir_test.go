package app

import (
	"os"
	"path/filepath"
	"testing"
)

// TestMovedDataDir 守的是「便携副本搬过数据目录之后，已安装权限组件的绑定
// 目录要不要判成不可用」这条判断：判错的两个方向都会伤人——该报不报，用户
// 开 TUN 只会看到内核起不来的怪错误；不该报乱报，正常用户被无故要求重装组件。
func TestMovedDataDir(t *testing.T) {
	dir := t.TempDir()
	old := filepath.Join(dir, "Roaming", "Lanflow") // 搬迁之后已不存在
	fresh := filepath.Join(dir, "app", "data")      // 现在的数据目录，存在
	if err := os.MkdirAll(fresh, 0o700); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name      string
		portable  bool
		installed string
		current   string
		want      string
	}{
		{"便携安装且组件记的是另一个存在的目录", true, dir, fresh, dir},
		{"便携安装且组件记的正是现在的目录", true, fresh, fresh, ""},
		{"非便携安装不比较", false, old, fresh, ""},
		{"读不到组件配置时不比较", true, "", fresh, ""},
		{"组件记的目录已不存在时算不同", true, old, fresh, old},
	}
	for _, c := range cases {
		if got := movedDataDir(c.portable, c.installed, c.current); got != c.want {
			t.Fatalf("%s: movedDataDir(%v, %q, %q) = %q, want %q", c.name, c.portable, c.installed, c.current, got, c.want)
		}
	}
}

// TestSameDataDir 守的是同一目录的判定：经过符号链接的写法算同一个，不存在
// 的目录算不同的。
func TestSameDataDir(t *testing.T) {
	dir := t.TempDir()
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Skipf("无法创建符号链接（Windows 需要开发者模式或管理员权限）：%v", err)
	}
	if !sameDataDir(dir, link) {
		t.Fatalf("sameDataDir(%q, %q) = false, want true：符号链接指向同一个目录", dir, link)
	}
	if sameDataDir(dir, filepath.Join(dir, "missing")) {
		t.Fatal("不存在的目录不应判为同一个")
	}
}
