package settings

import (
	"github.com/egoist/mygo/ui"
	"lanflow/internal/app/fake"
	"slices"
	"testing"
)

// 守门：设置区直接显示所有分组，开关只更改目标分组，不影响其他配置。
func TestAutoSwitchGroupSettings(t *testing.T) {
	f := fake.NewInstant()
	e, _ := testEnv(f)
	p := New(e)
	tt := ui.NewTester(func(c *ui.Context) { p.autoSwitchSection(c, c.Theme(), p.current()) }, 1000, 2000)
	for _, g := range f.Proxies().Groups {
		if !tt.HasText(g.Name) {
			t.Fatalf("列表缺少分组：%s", g.Name)
		}
	}
	groups := f.Proxies().Groups
	if len(groups) == 0 {
		t.Fatal("测试数据缺少分组")
	}
	selected := groups[0].Name
	before := f.Settings()
	clickRole(t, tt, ui.RoleSwitch, "自动切换 "+selected)
	tt.Frame()
	if !slices.Contains(f.Settings().AutoSwitch.Groups, selected) {
		t.Fatal("分组开关没有保存")
	}
	if f.Settings().MixedPort != before.MixedPort {
		t.Fatal("分组开关不应改变代理端口")
	}
	clickRole(t, tt, ui.RoleSwitch, "自动切换 "+selected)
	tt.Frame()
	if slices.Contains(f.Settings().AutoSwitch.Groups, selected) {
		t.Fatal("分组开关没有关闭")
	}
}

// 守门：切换后通知默认关闭，点击开关后保存且能再次关闭。
func TestAutoSwitchNotifyToggle(t *testing.T) {
	f := fake.NewInstant()
	e, _ := testEnv(f)
	p := New(e)
	tt := ui.NewTester(func(c *ui.Context) { p.autoSwitchSection(c, c.Theme(), p.current()) }, 1000, 2000)
	if f.Settings().AutoSwitch.Notify {
		t.Fatal("切换后通知默认应关闭")
	}
	clickRole(t, tt, ui.RoleSwitch, "切换后通知")
	tt.Frame()
	if !f.Settings().AutoSwitch.Notify {
		t.Fatal("开关没有保存")
	}
	clickRole(t, tt, ui.RoleSwitch, "切换后通知")
	tt.Frame()
	if f.Settings().AutoSwitch.Notify {
		t.Fatal("开关没有关闭")
	}
}
