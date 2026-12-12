package settings

import (
	"slices"
	"strconv"
	"strings"

	"github.com/egoist/mygo/ui"
	"lanflow/internal/app"
	"lanflow/internal/i18n"
	"lanflow/internal/model"
)

// autoSwitchSection 显示所有分组，不按分组类型隐藏用户的配置。
func (p *Page) autoSwitchSection(c *ui.Context, t *ui.Theme, s model.Settings) {
	cfg := app.NormalizeSettings(s).AutoSwitch
	p.e.Kit.Section(c, i18n.T("自动切换"), i18n.T("平时观察已有连接，持续低速或连接异常时才主动复测；确认异常后按分组原始顺序切换。手动操作后仍保持开启。"), func() {
		groups := p.e.API.Proxies().Groups
		if len(groups) == 0 {
			ui.Text(c, i18n.T("暂无分组，请先加载配置"))
		}
		for _, g := range groups {
			on := slices.Contains(cfg.Groups, g.Name)
			desc := i18n.T("未开启")
			if on {
				desc = i18n.T("监测中")
				if g.AutoSwitchStatus != "" {
					desc = g.AutoSwitchStatus
				}
			}
			p.e.Kit.Row(c, g.Name, desc, func() {
				if ui.Switch(c.Key("auto-group:"+g.Name), &on).Label(i18n.Tf("自动切换 %s", g.Name)).Disabled(p.saving).Changed() {
					next := model.CloneSettings(s)
					next.AutoSwitch = cfg
					next.AutoSwitch.Groups = slices.DeleteFunc(slices.Clone(cfg.Groups), func(n string) bool { return n == g.Name })
					if on {
						next.AutoSwitch.Groups = append(next.AutoSwitch.Groups, g.Name)
					}
					p.save(next, "", nil)
				}
			})
		}
		p.autoNumber(c, t, s, i18n.T("低速阈值（KiB/s）"), cfg.LowSpeedKiB, 1, 1048576, func(v int, a *model.AutoSwitchSettings) { a.LowSpeedKiB = v })
		p.autoNumber(c, t, s, i18n.T("持续低速（秒）"), cfg.LowSeconds, 1, 3600, func(v int, a *model.AutoSwitchSettings) { a.LowSeconds = v })
		p.autoNumber(c, t, s, i18n.T("响应慢阈值（毫秒）"), cfg.SlowDelayMs, 1, 20000, func(v int, a *model.AutoSwitchSettings) { a.SlowDelayMs = v })
		p.autoNumber(c, t, s, i18n.T("响应慢确认次数"), cfg.SlowCount, 1, 10, func(v int, a *model.AutoSwitchSettings) { a.SlowCount = v })
		p.autoNumber(c, t, s, i18n.T("失败确认轮数"), cfg.FailureCount, 1, 10, func(v int, a *model.AutoSwitchSettings) { a.FailureCount = v })
		p.autoNumber(c, t, s, i18n.T("下载慢确认次数"), cfg.DownloadCount, 1, 10, func(v int, a *model.AutoSwitchSettings) { a.DownloadCount = v })
		p.autoNumber(c, t, s, i18n.T("切换冷却（秒）"), cfg.CooldownSeconds, 1, 3600, func(v int, a *model.AutoSwitchSettings) { a.CooldownSeconds = v })
		p.autoText(c, t, s, i18n.T("下载测试地址"), cfg.DownloadURL, func(v string, a *model.AutoSwitchSettings) { a.DownloadURL = v })
		p.autoText(c, t, s, i18n.T("备用确认地址"), cfg.ConfirmURL, func(v string, a *model.AutoSwitchSettings) { a.ConfirmURL = v })
		p.switchRow(c, i18n.T("切换后通知"), i18n.T("自动切换成功后发系统通知，窗口隐藏或托盘时也能看到"), cfg.Notify, func(on bool) {
			next := model.CloneSettings(s)
			next.AutoSwitch = cfg
			next.AutoSwitch.Notify = on
			p.save(next, "", nil)
		})
		ui.Text(c, i18n.T("下载复测每次最多4MiB、10秒；同一节点两轮检测至少间隔5分钟。没有业务连接时不测下载，低流量不会直接切换。")).FontSize(11).TextColor(t.TextMuted)
	})
}

// autoInput 复用现有失焦或回车保存模式；输入错误时保留原值并展示原因。
func (p *Page) autoInput(c *ui.Context, t *ui.Theme, label, value string, commit func(string) bool) {
	if p.autoFields == nil {
		p.autoFields = map[string]*field{}
		p.autoErrors = map[string]string{}
	}
	f := p.autoFields[label]
	if f == nil {
		f = &field{}
		p.autoFields[label] = f
	}
	p.e.Kit.Row(c, i18n.T(label), p.autoErrors[label], func() {
		if p.autoErrors[label] == "" {
			f.show(value)
		}
		in := ui.TextInput(c.Key("auto-input:"+label), &f.text).Width(240).Label(i18n.T(label)).Invalid(p.autoErrors[label] != "").Disabled(p.saving)
		if in.Changed() {
			p.autoErrors[label] = ""
		}
		if f.commit(in) && !commit(f.text) {
			p.autoErrors[label] = i18n.T("输入无效，请检查地址或数值范围")
		}
	})
}

func (p *Page) autoNumber(c *ui.Context, t *ui.Theme, s model.Settings, label string, value, minValue, maxValue int, set func(int, *model.AutoSwitchSettings)) {
	p.autoInput(c, t, label, strconv.Itoa(value), func(text string) bool {
		n, err := strconv.Atoi(text)
		if err != nil || n < minValue || n > maxValue {
			return false
		}
		next := model.CloneSettings(s)
		next.AutoSwitch = app.NormalizeSettings(s).AutoSwitch
		set(n, &next.AutoSwitch)
		p.save(next, "", nil)
		return true
	})
}

func (p *Page) autoText(c *ui.Context, t *ui.Theme, s model.Settings, label, value string, set func(string, *model.AutoSwitchSettings)) {
	p.autoInput(c, t, label, value, func(text string) bool {
		text = strings.TrimSpace(text)
		if !validDelayURL(text) {
			return false
		}
		next := model.CloneSettings(s)
		next.AutoSwitch = app.NormalizeSettings(s).AutoSwitch
		set(text, &next.AutoSwitch)
		p.save(next, "", nil)
		return true
	})
}
