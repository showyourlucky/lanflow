package settings

import (
	"fmt"
	"slices"
	"testing"

	"github.com/egoist/mygo/ui"
	"lanflow/internal/app/fake"
	"lanflow/internal/i18n"
	"lanflow/internal/model"
)

// 只替换分组列表，开关保存仍走原有的设置接口。
type autoGroupAPI struct {
	*fake.Fake
	groups []model.ProxyGroup
}

func (a *autoGroupAPI) Proxies() model.ProxySnapshot {
	return model.ProxySnapshot{Groups: a.groups}
}

// 守门：长说明使用与其他设置一致的行样式，避免挤在分组标题旁或缩成小字。
func TestAutoSwitchExplanationsUseSettingRows(t *testing.T) {
	f := fake.NewInstant()
	e, _ := testEnv(f)
	p := New(e)
	tt := ui.NewTester(func(c *ui.Context) { p.autoSwitchSection(c, c.Theme(), p.current()) }, 1000, 2000)

	for _, label := range []string{"运行规则", "下载复测"} {
		if !slices.Contains(tt.Texts(), label) {
			t.Errorf("自动切换说明应使用独立设置行 %q", label)
		}
	}
}

// 守门：短列表不占满高度，长列表独立滚动，末行开关可用且不带动下方阈值。
func TestAutoSwitchGroupScroll(t *testing.T) {
	f := fake.NewInstant()
	e, _ := testEnv(f)
	api := &autoGroupAPI{Fake: f}
	e.API = api
	p := New(e)
	for i := 1; i <= 30; i++ {
		api.groups = append(api.groups, model.ProxyGroup{Name: fmt.Sprintf("测试分组%02d", i)})
	}
	view := func(c *ui.Context) {
		ui.Scroll(c.Key("settings")).Fill().Children(func() { p.autoSwitchSection(c, c.Theme(), p.current()) })
	}
	groups := api.groups
	api.groups = groups[:1]
	tt := ui.NewTester(view, 900, 650)
	threshold := func() float32 {
		t.Helper()
		r, ok := tt.Find("低速阈值（KiB/s）")
		if !ok {
			t.Fatal("未找到低速阈值")
		}
		return r.Y
	}
	shortY := threshold()
	api.groups = groups
	tt.Frame()
	first, ok := tt.Find(groups[0].Name)
	if !ok {
		t.Fatal("未找到首个分组")
	}
	y := threshold()
	if y <= shortY || y-first.Y > 280 {
		t.Fatalf("分组区高度异常，首行位置 %.0f，单组和多组时阈值位置分别为 %.0f、%.0f", first.Y, shortY, y)
	}
	tt.Scroll(first.X+10, first.Y+10, 0, 2000)
	tt.Frame()
	if got := threshold(); got != y {
		t.Fatalf("列表滚动带动了外层设置页，阈值位置从 %.0f 变为 %.0f", y, got)
	}
	last := groups[len(groups)-1].Name
	clickRole(t, tt, ui.RoleSwitch, "自动切换 "+last)
	tt.Frame()
	if !slices.Equal(f.Settings().AutoSwitch.Groups, []string{last}) {
		t.Fatalf("滚动后未正确保存末行开关：%v", f.Settings().AutoSwitch.Groups)
	}
}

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

// 守门（Q2-04）：已启用但当前配置中未找到的分组在空快照与非空快照下均可关闭，且分组恢复后不重复显示。
func TestAutoSwitchMissingGroupsCanDisable(t *testing.T) {
	f := fake.NewInstant()
	base := f.Settings()
	s := model.CloneSettings(base)
	s.AutoSwitch.Groups = []string{"已消失组", "保留残留组"}
	if err := f.UpdateSettings(base, s); err != nil {
		t.Fatalf("预置残留分组设置失败：%v", err)
	}
	e, _ := testEnv(f)
	api := &autoGroupAPI{Fake: f, groups: nil}
	e.API = api
	p := New(e)
	tt := ui.NewTester(func(c *ui.Context) { p.autoSwitchSection(c, c.Theme(), p.current()) }, 1000, 2000)

	if !tt.HasText("已消失组") || !tt.HasText("当前配置中未找到") {
		t.Fatal("空快照下应展示已启用的残留分组与中性提示")
	}
	clickRole(t, tt, ui.RoleSwitch, "自动切换 已消失组")
	tt.Frame()
	if got := f.Settings().AutoSwitch.Groups; !slices.Equal(got, []string{"保留残留组"}) {
		t.Fatalf("关闭单个残留分组不应影响其他分组：%v", got)
	}

	// 分组重新出现后不应重复渲染。
	api.groups = []model.ProxyGroup{{Name: "保留残留组"}}
	tt.Frame()
	count := 0
	for _, n := range tt.AccessAll() {
		if n.Role == ui.RoleSwitch && n.Name == "自动切换 保留残留组" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("分组重新出现后开关数量应为 1，实际：%d", count)
	}
}

// 守门（Q3-04）：输入框使用稳定 ASCII 字段键，切换中英文后不产生重复键且错误文案随语言变化。
func TestAutoSwitchInputStableKeyAcrossLocale(t *testing.T) {
	prev := i18n.Lang()
	t.Cleanup(func() { i18n.SetLang(prev) })
	i18n.SetLang(i18n.ZH)

	f := fake.NewInstant()
	e, _ := testEnv(f)
	p := New(e)
	p.autoErrors = map[string]string{autoKeyLowSpeedKiB: autoErrInvalid}
	tt := ui.NewTester(func(c *ui.Context) { p.autoSwitchSection(c, c.Theme(), p.current()) }, 1000, 2000)
	if !tt.HasText("输入无效，请检查地址或数值范围") {
		t.Fatal("中文界面下应显示中文错误提示")
	}
	keysZH := len(p.autoFields)

	i18n.SetLang(i18n.EN)
	tt.Frame()
	if !tt.HasText("Invalid input. Check the URL or value range.") {
		t.Fatal("切换英文后错误提示应随之更新为英文")
	}
	if len(p.autoFields) != keysZH {
		t.Fatalf("切换语言后字段映射不应新增重复键：zh=%d en=%d", keysZH, len(p.autoFields))
	}
}

// 守门（AS-007）：慢响应阈值录入上限小于 5000ms，接受 4999、拒绝 5000/8000；超范围旧配置原样回显并显示可见提示。
func TestAutoSwitchSlowDelayThresholdBounds(t *testing.T) {
	f := fake.NewInstant()
	base := f.Settings()
	s := model.CloneSettings(base)
	s.AutoSwitch.SlowDelayMs = 8000
	if err := f.UpdateSettings(base, s); err != nil {
		t.Fatalf("预置超范围旧配置失败：%v", err)
	}
	e, _ := testEnv(f)
	p := New(e)
	tt := ui.NewTester(func(c *ui.Context) { p.autoSwitchSection(c, c.Theme(), p.current()) }, 1000, 2000)

	// 超范围旧配置 8000 必须原样回显且展示可见提示，不得静默重置。
	if f.Settings().AutoSwitch.SlowDelayMs != 8000 {
		t.Fatalf("超范围旧配置不应被静默重置：%d", f.Settings().AutoSwitch.SlowDelayMs)
	}
	if got := p.autoFields[autoKeySlowDelayMs].text; got != "8000" {
		t.Fatalf("超范围旧配置应原样回显 8000，实际：%q", got)
	}
	if !tt.HasText("当前已保存的值达到或超过 5000 毫秒请求超时，超时会按连接失败计，请调整为 1–4999") {
		t.Fatal("超范围旧配置应展示可见提示")
	}

	// 提交 5000 与 8000 均被拒绝。
	for _, bad := range []string{"5000", "8000"} {
		clickRole(t, tt, ui.RoleTextField, "响应慢阈值（毫秒）")
		tt.Key(ui.Cmd, ui.KeyA)
		tt.Type(bad)
		tt.Key(0, ui.KeyEnter)
		tt.Frame()
		if p.autoErrors[autoKeySlowDelayMs] != autoErrInvalid {
			t.Fatalf("输入 %s 应被拒绝并标记错误", bad)
		}
		if f.Settings().AutoSwitch.SlowDelayMs != 8000 {
			t.Fatalf("非法输入 %s 不应改写已保存值：%d", bad, f.Settings().AutoSwitch.SlowDelayMs)
		}
	}

	// 提交 4999 成功保存，并切换为常规范围提示。
	clickRole(t, tt, ui.RoleTextField, "响应慢阈值（毫秒）")
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("4999")
	tt.Key(0, ui.KeyEnter)
	tt.Frame()
	if f.Settings().AutoSwitch.SlowDelayMs != 4999 {
		t.Fatalf("输入 4999 应成功保存，实际：%d", f.Settings().AutoSwitch.SlowDelayMs)
	}
	if p.autoErrors[autoKeySlowDelayMs] != "" {
		t.Fatalf("输入 4999 保存后不应残留错误：%q", p.autoErrors[autoKeySlowDelayMs])
	}
	if !tt.HasText("范围 1–4999 毫秒；单地址 5 秒超时按连接失败计") {
		t.Fatal("合法值保存后应显示常规范围与超时说明")
	}
}

// 守门（第 4 轮 AS-015 + AS-016）：前后端 URL 校验统一拒绝无主机地址，且设置页拒绝将备用确认地址设为主测速地址。
func TestAutoSwitchURLValidationMatchesService(t *testing.T) {
	for _, bad := range []string{"https://?x=1", "https://#x", "http://", "ftp://example.com/a"} {
		if validDelayURL(bad) {
			t.Fatalf("无主机或非法协议 URL 应被拒绝：%q", bad)
		}
	}
	if !validDelayURL("https://example.com/test") {
		t.Fatal("合法 https URL 应通过校验")
	}

	f := fake.NewInstant()
	base := f.Settings()
	s := model.CloneSettings(base)
	s.DelayURL = "https://primary.example/204"
	s.AutoSwitch.DownloadURL = "https://custom.example/file"
	s.AutoSwitch.ConfirmURL = "https://confirm.example/204"
	if err := f.UpdateSettings(base, s); err != nil {
		t.Fatalf("预置自定义 URL 失败：%v", err)
	}
	e, _ := testEnv(f)
	p := New(e)
	tt := ui.NewTester(func(c *ui.Context) { p.autoSwitchSection(c, c.Theme(), p.current()) }, 1000, 2000)

	// 提交无主机 DownloadURL 必须被拦截，不得静默回退默认值。
	clickRole(t, tt, ui.RoleTextField, "下载测试地址")
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("https://?x=1")
	tt.Key(0, ui.KeyEnter)
	tt.Frame()
	if p.autoErrors[autoKeyDownloadURL] != autoErrInvalid {
		t.Fatal("无主机下载测试地址应被前端标记为无效")
	}
	if f.Settings().AutoSwitch.DownloadURL != "https://custom.example/file" {
		t.Fatalf("无效下载测试地址不应改写或重置原配置：%q", f.Settings().AutoSwitch.DownloadURL)
	}

	// 提交与主测速地址相同的 ConfirmURL 必须被拦截。
	clickRole(t, tt, ui.RoleTextField, "备用确认地址")
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("https://primary.example/204")
	tt.Key(0, ui.KeyEnter)
	tt.Frame()
	if p.autoErrors[autoKeyConfirmURL] != autoErrInvalid {
		t.Fatal("与主测速地址相同的备用确认地址应被拒绝")
	}
	if f.Settings().AutoSwitch.ConfirmURL != "https://confirm.example/204" {
		t.Fatalf("与主测速地址相同的输入不应改写原备用地址：%q", f.Settings().AutoSwitch.ConfirmURL)
	}
	// 主测速地址反向改成备用地址时，在提交给服务端之前就应显示错误。
	p.delayURL.text = "  " + s.AutoSwitch.ConfirmURL + " "
	p.commitDelayURL(p.current())
	if p.delayURLErr == "" || f.Settings().DelayURL != s.DelayURL {
		t.Fatal("主测速地址与备用地址相同时应即时拒绝保存")
	}
	p.delayURL.text = "https://other.example/204"
	p.commitDelayURL(p.current())
	tt.Frame()
	if p.delayURLErr != "" || f.Settings().DelayURL != "https://other.example/204" {
		t.Fatalf("改为独立地址后应允许保存：%s", p.delayURLErr)
	}
}

func TestAutoSwitchTrimSavedDelayURL(t *testing.T) {
	const main = "https://main.example/204"
	const backup = "https://confirm.example/204"
	for _, tc := range []struct {
		stored, input string
		reject        bool
	}{
		{" " + main + " ", main, false}, {" " + backup + " ", backup, false}, {main, backup, true},
	} {
		f := fake.NewInstant()
		base := f.Settings()
		s := model.CloneSettings(base)
		s.DelayURL, s.AutoSwitch.ConfirmURL = tc.stored, backup
		if err := f.UpdateSettings(base, s); err != nil {
			t.Fatal(err)
		}
		e, _ := testEnv(f)
		p := New(e)
		tt := ui.NewTester(func(c *ui.Context) { p.autoSwitchSection(c, c.Theme(), p.current()) }, 1000, 2000)
		p.delayURL.text = tc.input
		p.commitDelayURL(p.current())
		tt.Frame()
		want := tc.input
		if tc.reject {
			want = tc.stored
		}
		if f.Settings().DelayURL != want || (p.delayURLErr != "") != tc.reject {
			t.Errorf("存储 %q，输入 %q，实际保存 %q，提示 %q", tc.stored, tc.input, f.Settings().DelayURL, p.delayURLErr)
		}
	}
}

func TestAutoSwitchGlobalToggleReload(t *testing.T) {
	f := fake.NewInstant()
	e, _ := testEnv(f)
	e.API = &autoGroupAPI{Fake: f, groups: []model.ProxyGroup{{Name: "GLOBAL"}}}
	for _, on := range []bool{true, false} {
		// 每次重建设置页，第二次点击必须能关闭上一次保存的开关。
		p := New(e)
		tt := ui.NewTester(func(c *ui.Context) { p.autoSwitchSection(c, c.Theme(), p.current()) }, 1000, 2000)
		clickRole(t, tt, ui.RoleSwitch, "自动切换 GLOBAL")
		tt.Frame()
		if slices.Contains(f.Settings().AutoSwitch.Groups, "GLOBAL") != on {
			t.Fatalf("重载后 GLOBAL 开关保存错误，预期 %v", on)
		}
	}
}
