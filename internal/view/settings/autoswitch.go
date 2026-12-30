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

// 稳定 ASCII 字段键，避免界面切换语言后产生重复表单状态或残留旧语言错误。
const (
	autoKeyLowSpeedKiB     = "LowSpeedKiB"
	autoKeyLowSeconds      = "LowSeconds"
	autoKeySlowDelayMs     = "SlowDelayMs"
	autoKeySlowCount       = "SlowCount"
	autoKeyFailureCount    = "FailureCount"
	autoKeyDownloadCount   = "DownloadCount"
	autoKeyCooldownSeconds = "CooldownSeconds"
	autoKeyDownloadURL     = "DownloadURL"
	autoKeyConfirmURL      = "ConfirmURL"
	autoErrInvalid         = "invalid"
	// 单地址响应确认超时固定为 5000ms，慢响应阈值须严格小于超时值才会生效。
	autoMaxSlowDelayMs = 4999
)

// autoSwitchSection 显示所有分组，不按分组类型隐藏用户的配置。
func (p *Page) autoSwitchSection(c *ui.Context, t *ui.Theme, s model.Settings) {
	cfg := app.NormalizeSettings(s).AutoSwitch
	p.e.Kit.Section(c, i18n.T("自动切换"), "", func() {
		p.e.Kit.Row(c, i18n.T("运行规则"), i18n.T("持续低速或连接异常时才主动复测。确认异常后，优先检查近 15 分钟内延迟达标且较低的节点，近 10 分钟内确认异常的节点最后检查；手动降权仅对当前组自动切换生效，且仅在所有未降权节点均不可用时兜底使用。手动切换后仍保持开启。"), nil)
		groups := p.e.API.Proxies().Groups
		live := make(map[string]bool, len(groups))
		for _, g := range groups {
			live[g.Name] = true
		}
		// 收集已启用但当前配置中未找到的分组名，支持用户在界面手动关闭，不在后台静默删改。
		var missing []string
		for _, name := range cfg.Groups {
			if !live[name] {
				missing = append(missing, name)
			}
		}
		if len(groups) == 0 && len(missing) == 0 {
			ui.Text(c, i18n.T("暂无分组，请先加载配置"))
		} else {
			// 短列表按内容收起，长列表独立滚动，避免分组把下方的共用设置推得太远。
			ui.Scroll(c.Key("auto-groups")).MaxHeight(260).Shrink(0).KeepScrollbars(true).Dividers(1, t.Border).Children(func() {
				for _, g := range groups {
					p.autoGroupRow(c, s, cfg, g)
				}
				for _, name := range missing {
					p.autoGroupRow(c, s, cfg, model.ProxyGroup{
						Name:             name,
						AutoSwitchStatus: i18n.T("当前配置中未找到"),
					})
				}
			})
		}
		slowHint := i18n.T("范围 1–4999 毫秒；单地址 5 秒超时按连接失败计")
		if cfg.SlowDelayMs > autoMaxSlowDelayMs {
			slowHint = i18n.T("当前已保存的值达到或超过 5000 毫秒请求超时，超时会按连接失败计，请调整为 1–4999")
		}
		p.autoNumber(c, t, s, autoKeyLowSpeedKiB, i18n.T("低速阈值（KiB/s）"), "", cfg.LowSpeedKiB, 1, 1048576, func(v int, a *model.AutoSwitchSettings) { a.LowSpeedKiB = v })
		p.autoNumber(c, t, s, autoKeyLowSeconds, i18n.T("持续低速（秒）"), "", cfg.LowSeconds, 1, 3600, func(v int, a *model.AutoSwitchSettings) { a.LowSeconds = v })
		p.autoNumber(c, t, s, autoKeySlowDelayMs, i18n.T("响应慢阈值（毫秒）"), slowHint, cfg.SlowDelayMs, 1, autoMaxSlowDelayMs, func(v int, a *model.AutoSwitchSettings) { a.SlowDelayMs = v })
		p.autoNumber(c, t, s, autoKeySlowCount, i18n.T("响应慢确认次数"), "", cfg.SlowCount, 1, 10, func(v int, a *model.AutoSwitchSettings) { a.SlowCount = v })
		p.autoNumber(c, t, s, autoKeyFailureCount, i18n.T("失败确认轮数"), "", cfg.FailureCount, 1, 10, func(v int, a *model.AutoSwitchSettings) { a.FailureCount = v })
		p.autoNumber(c, t, s, autoKeyDownloadCount, i18n.T("下载慢确认次数"), "", cfg.DownloadCount, 1, 10, func(v int, a *model.AutoSwitchSettings) { a.DownloadCount = v })
		p.autoNumber(c, t, s, autoKeyCooldownSeconds, i18n.T("切换冷却（秒）"), "", cfg.CooldownSeconds, 1, 3600, func(v int, a *model.AutoSwitchSettings) { a.CooldownSeconds = v })
		p.autoText(c, t, s, autoKeyDownloadURL, i18n.T("下载测试地址"), cfg.DownloadURL, func(v string, a *model.AutoSwitchSettings) { a.DownloadURL = v })
		p.autoInput(c, t, autoKeyConfirmURL, i18n.T("备用确认地址"), "", cfg.ConfirmURL, func(text string) bool {
			text = strings.TrimSpace(text)
			// 备用确认地址须合法且与主测速地址不同，确保双源独立确认。
			if !validDelayURL(text) || app.SameDelayURL(text, app.NormalizeSettings(s).DelayURL) {
				return false
			}
			next := model.CloneSettings(s)
			next.AutoSwitch = app.NormalizeSettings(s).AutoSwitch
			next.AutoSwitch.ConfirmURL = text
			p.save(next, "", nil)
			return true
		})
		p.switchRow(c, i18n.T("切换后通知"), i18n.T("自动切换成功后发系统通知，窗口隐藏或托盘时也能看到"), cfg.Notify, func(on bool) {
			next := model.CloneSettings(s)
			next.AutoSwitch = cfg
			next.AutoSwitch.Notify = on
			p.save(next, "", nil)
		})
		p.e.Kit.Row(c, i18n.T("下载复测"), i18n.T("下载复测每次最多4MiB、10秒；同一节点两轮检测至少间隔5分钟。没有业务连接时不测下载，低流量不会直接切换。"), nil)
	})
}

// 分组开关按名称绑定，滚动后仍只更新用户点击的分组。
func (p *Page) autoGroupRow(c *ui.Context, s model.Settings, cfg model.AutoSwitchSettings, g model.ProxyGroup) {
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

// autoInput 复用现有失焦或回车保存模式；使用稳定字段键隔离状态，错误按种类在渲染时翻译。
func (p *Page) autoInput(c *ui.Context, t *ui.Theme, key, label, hint, value string, commit func(string) bool) {
	if p.autoFields == nil {
		p.autoFields = map[string]*field{}
	}
	if p.autoErrors == nil {
		p.autoErrors = map[string]string{}
	}
	f := p.autoFields[key]
	if f == nil {
		f = &field{}
		p.autoFields[key] = f
	}
	desc := hint
	if p.autoErrors[key] == autoErrInvalid {
		desc = i18n.T("输入无效，请检查地址或数值范围")
	}
	p.e.Kit.Row(c, label, desc, func() {
		if p.autoErrors[key] == "" {
			f.show(value)
		}
		in := ui.TextInput(c.Key("auto-input:"+key), &f.text).Width(240).Label(label).Invalid(p.autoErrors[key] != "").Disabled(p.saving)
		if in.Changed() {
			p.autoErrors[key] = ""
		}
		if f.commit(in) && !commit(f.text) {
			p.autoErrors[key] = autoErrInvalid
		}
	})
}

func (p *Page) autoNumber(c *ui.Context, t *ui.Theme, s model.Settings, key, label, hint string, value, minValue, maxValue int, set func(int, *model.AutoSwitchSettings)) {
	p.autoInput(c, t, key, label, hint, strconv.Itoa(value), func(text string) bool {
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

func (p *Page) autoText(c *ui.Context, t *ui.Theme, s model.Settings, key, label, value string, set func(string, *model.AutoSwitchSettings)) {
	p.autoInput(c, t, key, label, "", value, func(text string) bool {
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
