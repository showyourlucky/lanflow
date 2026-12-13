package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"lanflow/internal/controller"
	"lanflow/internal/model"
)

// 自动切换测试只连接本地服务，避免测试结果依赖机场或公共测速源。
func autoHarness(t *testing.T, handler func(*harness, http.ResponseWriter, *http.Request)) (*harness, model.AutoSwitchSettings, *autoSwitchRun) {
	t.Helper()
	h := newHarness(t, nil)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) { handler(h, w, req) }))
	t.Cleanup(srv.Close)
	cfg := defaultAutoSwitch()
	cfg.Groups = []string{"自动选择"}
	cfg.FailureCount = 1
	cfg.SlowCount = 1
	cfg.DownloadCount = 1
	cfg.DownloadURL = srv.URL + "/file"
	cfg.ConfirmURL = srv.URL + "/confirm"
	r := &autoSwitchRun{node: "香港 01", busy: true}
	h.s.mu.Lock()
	h.s.state.st.Core = model.CoreRunning
	h.s.state.settings.AutoSwitch = cfg
	h.s.state.settings.DelayURL = srv.URL + "/primary"
	h.s.state.proxies = buildSnapshot(h.ctrl.proxies, h.s.state.testing, "")
	h.s.autoRuns = map[string]*autoSwitchRun{"自动选择": r}
	h.s.streamCtx = h.s.rootCtx
	h.s.state.probePort = 40000
	h.s.mu.Unlock()
	return h, cfg, r
}

// 守门：确认异常后必须实际固定到配置顺序的下一个可用节点。
func TestAutoSwitchFixesNextHealthyNode(t *testing.T) {
	h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
		h.ctrl.mu.Lock()
		node := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		if node == "香港 01" {
			autoFailConnection(w)
			return
		}
		w.WriteHeader(204)
	})
	h.s.autoCheck("自动选择", r, cfg, false)
	h.ctrl.mu.Lock()
	g := h.ctrl.proxies["自动选择"]
	h.ctrl.mu.Unlock()
	if g.Now != "东京 03" || g.Fixed != "东京 03" {
		t.Fatalf("没有固定下一个节点：%+v", g)
	}
	if !strings.Contains(h.s.Proxies().Groups[0].AutoSwitchStatus, "切换") {
		found := false
		for _, group := range h.s.Proxies().Groups {
			found = found || strings.Contains(group.AutoSwitchStatus, "切换")
		}
		if !found {
			t.Fatal("缺少切换结果状态")
		}
	}
}

// 守门：即使配置顺序更靠后，近期达标且延迟更低的节点也应先验证。
func TestAutoSwitchRecentDelay(t *testing.T) {
	for _, tc := range []struct {
		name      string
		tokyo, us int
		age       time.Duration
		want      string
	}{
		{"低延迟优先", 80, 30, time.Minute, "美国 05"},
		{"达标边界优先于未知", 0, 1500, 14 * time.Minute, "美国 05"},
		{"同延迟保留循环顺序", 30, 30, time.Minute, "东京 03"},
		{"过期不优先", 80, 10, 15 * time.Minute, "东京 03"},
		{"未来时间不优先", 80, 10, -time.Minute, "东京 03"},
		{"超阈值不优先", 0, 1501, time.Minute, "东京 03"},
		{"最近一次失败不沿用旧成绩", 80, 0, time.Minute, "东京 03"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
			now := h.s.d.now()
			h.s.mu.Lock()
			h.s.state.rawProxy = map[string]controller.Proxy{
				"东京 03": {History: []controller.DelayHistory{{Time: now, Delay: tc.tokyo}}},
				"美国 05": {History: []controller.DelayHistory{{Time: now.Add(-10 * time.Minute), Delay: 1}, {Time: now.Add(-tc.age), Delay: tc.us}}},
			}
			r.retryReason = "多个测试地址连续连接失败"
			h.s.mu.Unlock()
			h.s.autoCheck("自动选择", r, cfg, false)
			if r.node != tc.want {
				t.Fatalf("实际切到 %s，期望 %s", r.node, tc.want)
			}
		})
	}
}

// 守门：香港确认故障后，即使恢复可用，也应先试另一个没有故障记录的节点。
func TestAutoSwitchDefersConfirmedFault(t *testing.T) {
	h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
		h.ctrl.mu.Lock()
		current := h.ctrl.proxies["自动选择"].Now
		probe := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		if current == probe {
			autoFailConnection(w)
			return
		}
		w.WriteHeader(204)
	})
	// 首轮从香港切到美国。下一轮从美国开始循环，本应先试香港。
	h.s.mu.Lock()
	h.s.state.rawProxy = map[string]controller.Proxy{"美国 05": {History: []controller.DelayHistory{{Time: h.s.d.now(), Delay: 20}}}}
	h.s.mu.Unlock()
	h.s.autoCheck("自动选择", r, cfg, false)
	if r.node != "美国 05" {
		t.Fatalf("第一轮未优先选择美国，实际为 %s", r.node)
	}
	h.s.autoCheck("自动选择", r, cfg, false)
	if r.node != "东京 03" {
		t.Fatalf("第二轮应推迟刚确认故障的香港，实际为 %s", r.node)
	}
}

// 守门：已确认故障的节点排到最后但不剔除，降权到期后重新按近期延迟参与排序。
func TestAutoSwitchRankWindows(t *testing.T) {
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { t.Error("排序不应请求网络") })
	now := h.s.d.now()
	h.s.mu.Lock()
	h.s.state.rawProxy = sampleProxies()
	p := h.s.state.rawProxy["美国 05"]
	p.History = []controller.DelayHistory{{Time: now.Add(-time.Minute), Delay: 10}}
	h.s.state.rawProxy["美国 05"] = p
	h.s.autoFaults = map[string]time.Time{"美国 05": now, "东京 03": now}
	h.s.mu.Unlock()
	check := func(first, second string) {
		t.Helper()
		if got := h.s.rankedAutoCandidates("自动选择", cfg.SlowDelayMs); !slices.Equal(got, []string{first, second}) {
			t.Fatalf("候选顺序为 %v，期望 %s、%s", got, first, second)
		}
	}
	check("东京 03", "美国 05")
	h.s.mu.Lock()
	delete(h.s.autoFaults, "东京 03")
	h.s.mu.Unlock()
	check("东京 03", "美国 05")
	h.s.mu.Lock()
	h.s.autoFaults["美国 05"] = now.Add(-10 * time.Minute)
	h.s.mu.Unlock()
	check("美国 05", "东京 03")
	// 用户刚测速后再更改自动切换开关，仍应能使用同一网络下的最新测量。
	old := h.s.Settings()
	updated := old
	updated.AutoSwitch.Notify = !old.AutoSwitch.Notify
	if err := h.s.storeSettings(old, updated, true); err != nil {
		t.Fatal(err)
	}
	check("美国 05", "东京 03")
	// 网络变化后，核心仍可能返回上一个网络下的测速结果。
	h.s.mu.Lock()
	h.s.resetAutoLocked()
	h.s.mu.Unlock()
	check("东京 03", "美国 05")
}

func TestAutoSwitchKeepsNodeWhenAllFail(t *testing.T) {
	h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { autoFailConnection(w) })
	h.s.autoCheck("自动选择", r, cfg, false)
	h.ctrl.mu.Lock()
	g := h.ctrl.proxies["自动选择"]
	h.ctrl.mu.Unlock()
	if g.Now != "香港 01" || g.Fixed != "" {
		t.Fatalf("全部失败时不得换节点：%+v", g)
	}
	if !strings.Contains(r.status, "保留当前节点") || !r.cooldown.After(time.Now()) {
		t.Fatalf("应提示原因并冷却：%+v", r)
	}
	if !r.errorPending {
		t.Fatal("候选全部失败后应在冷却结束继续尝试")
	}
	// 候选一次验证失败不记故障，重试也不能延长当前节点的故障窗口。
	h.s.mu.Lock()
	if len(h.s.autoFaults) != 1 || h.s.autoFaults[r.node].IsZero() {
		h.s.mu.Unlock()
		t.Fatal("只能记录本轮确认异常的当前节点")
	}
	confirmed := h.s.d.now().Add(-time.Minute)
	h.s.autoFaults[r.node] = confirmed
	h.s.mu.Unlock()
	h.s.autoCheck("自动选择", r, cfg, false)
	h.s.mu.RLock()
	defer h.s.mu.RUnlock()
	if !h.s.autoFaults[r.node].Equal(confirmed) || len(h.s.autoFaults) != 1 {
		t.Fatalf("重试不应新增或延长故障记录：%v", h.s.autoFaults)
	}
}

// 守门：用户在检测期间换节点或取消固定，旧结果不能覆盖，开关继续开启。
func TestAutoSwitchManualOperationInvalidatesPendingResult(t *testing.T) {
	for _, unfix := range []bool{false, true} {
		t.Run(fmt.Sprint(unfix), func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once
			h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) {
				once.Do(func() { close(entered); <-release })
				w.WriteHeader(503)
			})
			done := make(chan struct{})
			go func() { defer close(done); h.s.autoCheck("自动选择", r, cfg, false) }()
			<-entered
			var err error
			if unfix {
				err = h.s.UnfixProxy("自动选择")
			} else {
				err = h.s.SelectProxy("自动选择", "美国 05")
			}
			close(release)
			<-done
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Contains(h.s.Settings().AutoSwitch.Groups, "自动选择") {
				t.Fatal("手动操作不能关闭自动切换")
			}
			h.ctrl.mu.Lock()
			g := h.ctrl.proxies["自动选择"]
			h.ctrl.mu.Unlock()
			if unfix && g.Fixed != "" {
				t.Fatal("旧检测覆盖了取消固定")
			}
			if !unfix && g.Now != "美国 05" {
				t.Fatal("旧检测覆盖了手动选择")
			}
			h.s.mu.RLock()
			current := h.s.autoRuns["自动选择"]
			h.s.mu.RUnlock()
			if current == r || !current.cooldown.After(time.Now()) {
				t.Fatal("必须撤销旧任务并冷却")
			}
		})
	}
}

func TestAutoSwitchInvalidDownloadDoesNotSwitch(t *testing.T) {
	h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/file" {
			w.WriteHeader(503)
		} else {
			w.WriteHeader(204)
		}
	})
	h.s.autoCheck("自动选择", r, cfg, true)
	h.ctrl.mu.Lock()
	g := h.ctrl.proxies["自动选择"]
	h.ctrl.mu.Unlock()
	if g.Now != "香港 01" {
		t.Fatal("测试源故障不能触发切换")
	}
	if !strings.Contains(r.status, "下载测试源响应无效") {
		t.Fatalf("应显示测试源故障：%s", r.status)
	}
}

// 守门：测试站点返回错误页说明已连通，不能记成节点连接失败。
func TestAutoSwitchBadHTTPStatusIsSourceError(t *testing.T) {
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) })
	_, err := h.s.autoResponse(h.s.rootCtx, "香港 01", cfg)
	if err == nil {
		t.Fatal("两个测试源错误页不应被判为节点连接失败")
	}
}

// 用真实断开的HTTP连接重现网络失败，避免把服务端错误页混同于节点错误。
func autoFailConnection(w http.ResponseWriter) {
	conn, _, err := w.(http.Hijacker).Hijack()
	if err == nil {
		_ = conn.Close()
	}
}

// 守门：通道竞争不能消耗下载配额，应保留低速窗口并尽快重试。
func TestAutoSwitchBusyGateRetries(t *testing.T) {
	h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	start := time.Now().Add(-time.Minute)
	r.lowSince = start
	h.s.probeExitMu.Lock()
	h.s.autoCheck("自动选择", r, cfg, true)
	h.s.probeExitMu.Unlock()
	if !r.lastDownload.IsZero() || !r.lowSince.Equal(start) || r.cooldown.After(time.Now().Add(3*time.Second)) {
		t.Fatalf("通道占用应保留待确认状态：%+v", r)
	}
}

// 守门：下载结果共享，冷却候选只跳过自身，不能阻止后面的健康节点。
func TestAutoDownloadSharedAndCoolingCandidate(t *testing.T) {
	downloads := 0
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/file" {
			downloads++
			_, _ = w.Write(make([]byte, autoDownloadBytes))
			return
		}
		w.WriteHeader(204)
	})
	h.s.autoDownloads = map[string]autoDownloadResult{"东京 03": {at: time.Now().Add(-time.Minute), speed: 1}}
	ok, err := h.s.autoCandidate(h.s.rootCtx, "东京 03", cfg, true)
	if ok || err != nil {
		t.Fatalf("冷却候选应跳过：%v %v", ok, err)
	}
	for range 2 {
		ok, err = h.s.autoCandidate(h.s.rootCtx, "美国 05", cfg, true)
		if !ok || err != nil {
			t.Fatalf("健康候选未通过：%v %v", ok, err)
		}
	}
	if downloads != 1 {
		t.Fatalf("30秒内必须共享下载结果，实际请求%d次", downloads)
	}
}

// 守门：低流量只能启动复测，空闲、探测和已切走节点的旧连接不能触发。
func TestAutoSwitchObservation(t *testing.T) {
	cfg := defaultAutoSwitch()
	g := model.ProxyGroup{Name: "组", Type: model.GroupSelect, Now: "A"}
	start := time.Unix(1000, 0)
	r := autoSwitchRun{node: "A"}
	idle := []model.Connection{{Chains: []string{"组", "A"}}}
	if r.observe(start, g, idle, cfg) || r.observe(start.Add(time.Minute), g, idle, cfg) {
		t.Fatal("空闲连接不应触发复测")
	}
	active := []model.Connection{{Download: 4096, Chains: []string{"组", "A"}, DownSpeed: 100}}
	if r.observe(start.Add(time.Minute), g, active, cfg) {
		t.Fatal("第一次低速不应触发")
	}
	r.observe(start.Add(70*time.Second), g, active, cfg)
	if r.observe(start.Add(79*time.Second), g, active, cfg) {
		t.Fatal("未满20秒不应触发")
	}
	if !r.observe(start.Add(80*time.Second), g, active, cfg) {
		t.Fatal("持续低速应触发复测")
	}
	active[0].Chains = []string{"组", "B"}
	if r.observe(start.Add(2*time.Minute), g, active, cfg) {
		t.Fatal("旧节点连接不能触发当前节点检测")
	}
	active[0].Chains = []string{probeGroup, "组", "A"}
	if r.observe(start.Add(3*time.Minute), g, active, cfg) {
		t.Fatal("探测流量不能作为业务流量")
	}
}

// 守门：使用控制器的真实链路顺序，嵌套分组应累计低速，旧成员连接不能触发。
func TestAutoSwitchNestedObservation(t *testing.T) {
	for _, tc := range []struct {
		name, member string
		chains       []string
		want         bool
	}{
		{"嵌套成员", "子组", []string{"节点A", "子组", "外组"}, true},
		{"深层成员", "子组", []string{"节点A", "内组", "子组", "外组"}, true},
		{"旧成员连接", "节点B", []string{"节点A", "子组", "外组"}, false},
		{"非紧邻成员", "节点A", []string{"节点A", "子组", "外组"}, false},
		{"不含本组", "子组", []string{"节点A", "子组"}, false},
		{"缺少成员", "子组", []string{"外组"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := defaultAutoSwitch()
			g := model.ProxyGroup{Name: "外组", Type: model.GroupSelect, Now: tc.member}
			r := autoSwitchRun{node: tc.member}
			c := toConnection(controller.Connection{Download: 4096, Chains: tc.chains})
			c.DownSpeed = 100
			start := time.Unix(1000, 0)
			r.observe(start, g, []model.Connection{c}, cfg)
			r.observe(start.Add(10*time.Second), g, []model.Connection{c}, cfg)
			if got := r.observe(start.Add(20*time.Second), g, []model.Connection{c}, cfg); got != tc.want {
				t.Fatalf("嵌套链路低速判定错误：得到%v，期望%v，链路%v", got, tc.want, c.Chains)
			}
		})
	}
}

// 守门：自动切换不再限制分组类型，分组类型变化后已启用分组仍保留运行状态。
func TestAutoSwitchStatusAfterGroupTypeChange(t *testing.T) {
	h := newHarness(t, nil)
	h.s.mu.Lock()
	h.s.state.settings.AutoSwitch.Groups = []string{"组"}
	h.s.state.proxies.Groups = []model.ProxyGroup{{Name: "组", Type: model.GroupSelect}}
	h.s.autoRuns = map[string]*autoSwitchRun{"组": {status: "正在确认节点状态"}}
	h.s.mu.Unlock()
	if got := h.s.Proxies().Groups[0].AutoSwitchStatus; got == "" {
		t.Fatal("已启用分组应有状态")
	}
	h.s.mu.Lock()
	h.s.state.proxies.Groups[0].Type = model.GroupLoadBalance
	h.s.mu.Unlock()
	if got := h.s.Proxies().Groups[0].AutoSwitchStatus; got != "正在确认节点状态" {
		t.Fatalf("分组类型变更后仍应保留自动切换状态：%q", got)
	}
}

// 守门：配置顺序循环，嵌套组和直连不参与自动切换。
func TestAutoSwitchCandidateOrder(t *testing.T) {
	px := model.ProxySnapshot{Proxies: map[string]model.Proxy{"A": {Type: "Shadowsocks"}, "B": {Type: "Shadowsocks"}, "C": {Type: "Shadowsocks"}, "子组": {Type: "Selector"}}}
	g := model.ProxyGroup{Now: "B", All: []string{"A", "DIRECT", "B", "子组", "C", "REJECT"}}
	if got := autoCandidates(g, px); !reflect.DeepEqual(got, []string{"C", "A"}) {
		t.Fatalf("候选顺序错误：%v", got)
	}
}

// 守门：真实HTTP响应决定下载样本有效性，短文件和错误页不能被当成慢节点。
func TestAutoDownloadSamples(t *testing.T) {
	for _, tc := range []struct {
		name         string
		status, size int
		valid        bool
	}{{"完整", 200, 4 << 20, true}, {"短文件", 200, 100, false}, {"错误页", 503, 100, false}} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Accept-Encoding") != "identity" || r.Header.Get("Cache-Control") != "no-cache" {
					t.Error("测速必须禁用压缩和缓存")
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write(make([]byte, tc.size))
			}))
			defer srv.Close()
			speed, err := measureAutoDownload(context.Background(), srv.Client(), srv.URL)
			if (err == nil) != tc.valid {
				t.Fatalf("样本有效性错误：速度=%d，错误=%v", speed, err)
			}
			if tc.valid && speed <= 0 {
				t.Fatal("完整样本应有下载速度")
			}
		})
	}
}

// 守门：旧配置默认不开启，设置能持久化，首尾带空格的地址会被规范化去除，外部修改快照不能污染服务状态。
func TestAutoSwitchSettingsRoundTrip(t *testing.T) {
	cfg := normalizeAutoSwitch(model.AutoSwitchSettings{
		DownloadURL: " https://example.com/file ",
		ConfirmURL:  " https://example.com/confirm ",
	})
	if len(cfg.Groups) != 0 || cfg.LowSpeedKiB != 500 || cfg.LowSeconds != 20 {
		t.Fatalf("默认设置错误：%+v", cfg)
	}
	if cfg.DownloadURL != "https://example.com/file" || cfg.ConfirmURL != "https://example.com/confirm" {
		t.Fatalf("测速地址首尾空格未清理：%+v", cfg)
	}
	cfg.Groups = []string{"节点选择", "自动选择"}
	s := defaultSettings()
	s.AutoSwitch = cfg
	dir := t.TempDir()
	if err := saveSettings(dir, s); err != nil {
		t.Fatal(err)
	}
	loaded, err := loadSettings(dir)
	if err != nil || !reflect.DeepEqual(loaded.AutoSwitch, normalizeAutoSwitch(cfg)) {
		t.Fatalf("自动切换设置未完整保存：%+v %v", loaded.AutoSwitch, err)
	}
	copied := copySettings(loaded)
	copied.AutoSwitch.Groups[0] = "外部修改"
	if slices.Contains(loaded.AutoSwitch.Groups, "外部修改") {
		t.Fatal("设置快照共享了底层分组列表")
	}
}

// 守门：用户撤销中的检测不能把取消错误发布成共享缓存或下载冷却。
func TestAutoDownloadCancelledDoesNotCache(t *testing.T) {
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	ctx, cancel := context.WithCancel(h.s.rootCtx)
	cancel()
	if _, err := h.s.autoDownload(ctx, "香港 01", cfg); err == nil {
		t.Fatal("取消后应结束下载")
	}
	h.s.mu.RLock()
	_, cached := h.s.autoDownloads["香港 01"]
	h.s.mu.RUnlock()
	if cached {
		t.Fatal("被撤销的检测污染了共享缓存")
	}
}

// 守门：带宽异常必须要求候选带宽达标，冷却候选不会阻断后续切换。
func TestAutoSwitchLowBandwidthSkipsCoolingCandidate(t *testing.T) {
	h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/file" {
			t.Error("有效共享结果应避免重复下载")
		}
		w.WriteHeader(204)
	})
	now := time.Now()
	h.s.autoDownloads = map[string]autoDownloadResult{
		"香港 01": {at: now, speed: 1},
		"东京 03": {at: now.Add(-time.Minute), speed: 1},
		"美国 05": {at: now, speed: int64(cfg.LowSpeedKiB)*1024 + 1},
	}
	h.s.autoCheck("自动选择", r, cfg, true)
	h.ctrl.mu.Lock()
	g := h.ctrl.proxies["自动选择"]
	h.ctrl.mu.Unlock()
	if g.Now != "美国 05" || g.Fixed != "美国 05" {
		t.Fatalf("没有跳过冷却节点并固定带宽达标节点：%+v", g)
	}
}

// 守门：带宽异常的备用重试也必须有业务连接，不能在用户空闲时测速。
func TestAutoSwitchBandwidthRetryNeedsBusinessConnection(t *testing.T) {
	h, _, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	h.s.mu.Lock()
	r.busy = false
	r.errorPending = true
	r.retryReason = "下载速度持续低于阈值"
	h.s.autoObserveLocked(time.Now(), nil)
	started := r.busy
	h.s.mu.Unlock()
	if started {
		t.Fatal("空闲时启动了带宽备用重试")
	}
}

// 守门：备用重试成功后，新节点必须重新确认，不能继承旧异常而继续换节点。
func TestAutoSwitchRetrySuccessRechecksNewNode(t *testing.T) {
	var recovered atomic.Bool
	h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) {
		if !recovered.Load() {
			autoFailConnection(w)
			return
		}
		w.WriteHeader(204)
	})
	h.s.autoCheck("自动选择", r, cfg, false)
	recovered.Store(true)
	h.s.autoCheck("自动选择", r, cfg, false)
	h.s.autoCheck("自动选择", r, cfg, false)
	h.ctrl.mu.Lock()
	g := h.ctrl.proxies["自动选择"]
	h.ctrl.mu.Unlock()
	if g.Now != "东京 03" || g.Fixed != "东京 03" {
		t.Fatalf("健康的新节点被旧异常再次切走：%+v", g)
	}
}

// 守门：候选的下载连接失败只跳过该候选，公共测试源错误仍终止本轮。
func TestAutoSwitchCandidateDownloadFailure(t *testing.T) {
	for _, sourceFailure := range []bool{false, true} {
		t.Run(fmt.Sprint(sourceFailure), func(t *testing.T) {
			h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
				h.ctrl.mu.Lock()
				node := h.ctrl.proxies[probeGroup].Now
				h.ctrl.mu.Unlock()
				if req.URL.Path != "/file" {
					w.WriteHeader(204)
					return
				}
				if node == "东京 03" {
					if sourceFailure {
						w.WriteHeader(503)
					} else {
						autoFailConnection(w)
					}
					return
				}
				_, _ = w.Write(make([]byte, autoDownloadBytes))
			})
			h.s.autoDownloads = map[string]autoDownloadResult{"香港 01": {at: time.Now(), speed: 1}}
			h.s.autoCheck("自动选择", r, cfg, true)
			h.ctrl.mu.Lock()
			g := h.ctrl.proxies["自动选择"]
			h.ctrl.mu.Unlock()
			want := "美国 05"
			if sourceFailure {
				want = "香港 01"
			}
			if g.Now != want {
				t.Fatalf("候选下载失败处理错误：当前%q，期望%q，状态%s", g.Now, want, r.status)
			}
		})
	}
}

// 守门：下载被取消时必须返回取消原因，不能按候选网络失败吞掉。
func TestAutoSwitchCandidateDownloadCancellation(t *testing.T) {
	var cancel context.CancelFunc
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/file" {
			cancel()
			autoFailConnection(w)
			return
		}
		w.WriteHeader(204)
	})
	ctx, stop := context.WithCancel(h.s.rootCtx)
	cancel = stop
	defer stop()
	ok, err := h.s.autoCandidate(ctx, "东京 03", cfg, true)
	if ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("取消被候选检测吞掉：通过%v，错误%v", ok, err)
	}
}

// 守门：手动冷却期结束后恢复监测状态，设置仍保持开启。
func TestAutoSwitchManualCooldownStatusExpires(t *testing.T) {
	h, _, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	h.s.mu.Lock()
	h.s.manualAutoLocked("自动选择", "香港 01")
	h.s.autoRuns["自动选择"].cooldown = time.Now().Add(-time.Second)
	h.s.mu.Unlock()
	for _, g := range h.s.Proxies().Groups {
		if g.Name == "自动选择" && g.AutoSwitchStatus != "监测中" {
			t.Fatalf("冷却状态未恢复：%s", g.AutoSwitchStatus)
		}
	}
}

// 守门：探测通道只在单次请求窗口内独占，结束即释放；被占用时立即让出，不阻塞后台任务。
func TestAutoSwitchReleasesProbeGate(t *testing.T) {
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	if delay, err := h.s.autoResponse(h.s.rootCtx, "东京 03", cfg); err != nil || delay <= 0 {
		t.Fatalf("通道空闲时应自行取锁完成响应确认：%d %v", delay, err)
	}
	if !h.s.probeExitMu.TryLock() {
		t.Fatal("请求结束后必须立即释放探测通道")
	}
	h.s.probeExitMu.Unlock()
	h.s.probeExitMu.Lock()
	defer h.s.probeExitMu.Unlock()
	if _, err := h.s.autoResponse(h.s.rootCtx, "东京 03", cfg); !errors.Is(err, errAutoProbeBusy) {
		t.Fatalf("通道被占用应立即让出：%v", err)
	}
}

// 守门：测试源错误不能变成 5 分钟下载冷却，否则真实原因被「冷却中」掩盖。
func TestAutoDownloadErrorDoesNotCool(t *testing.T) {
	downloads := 0
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/file" {
			downloads++
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(204)
	})
	h.s.autoDownloads = map[string]autoDownloadResult{"东京 03": {at: time.Now().Add(-time.Minute), err: errors.New("测试源错误")}}
	if _, err := h.s.autoDownload(h.s.rootCtx, "东京 03", cfg); err == nil || errors.Is(err, errAutoDownloadCooling) {
		t.Fatalf("错误结果不能变成冷却：%v", err)
	}
	if downloads != 1 {
		t.Fatalf("错误结果超过30秒必须重新测速，实际请求%d次", downloads)
	}
}

// 守门：只有开启「切换后通知」才发通知，且只走系统通知、不弹应用内提示条。
func TestAutoSwitchNotifiesOnlyWhenEnabled(t *testing.T) {
	healthy := func(h *harness, w http.ResponseWriter, _ *http.Request) {
		h.ctrl.mu.Lock()
		node := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		if node == "香港 01" {
			autoFailConnection(w)
			return
		}
		w.WriteHeader(204)
	}
	for _, on := range []bool{false, true} {
		t.Run(fmt.Sprintf("通知开关=%v", on), func(t *testing.T) {
			h, cfg, r := autoHarness(t, healthy)
			h.s.mu.Lock()
			cfg.Notify = on
			h.s.state.settings.AutoSwitch = cfg // 与 cfg 保持一致，否则任务会被判为已失效
			h.s.mu.Unlock()
			h.s.TakeNotices()
			h.s.autoCheck("自动选择", r, cfg, false)
			ns := h.s.TakeNotices()
			if !on {
				if len(ns) != 0 {
					t.Fatalf("未开启通知时不应发送：%+v", ns)
				}
				return
			}
			if len(ns) != 1 || !ns[0].System || !ns[0].NoToast || !strings.Contains(ns[0].Title, "东京 03") {
				t.Fatalf("应只发一条系统通知：%+v", ns)
			}
		})
	}
}

// autoCtrlHook 在不修改共享 fakeCtrl 的前提下，按测试需要拦截控制器调用。
type autoCtrlHook struct {
	*fakeCtrl
	onSelect  func(group, name string) error
	onUnfix   func(group string) error
	onProxies func() (map[string]controller.Proxy, error)
	onPatch   func(p controller.ConfigPatch) error
}

func (c *autoCtrlHook) SelectProxy(ctx context.Context, group, name string) error {
	if c.onSelect != nil {
		if err := c.onSelect(group, name); err != nil {
			return err
		}
	}
	return c.fakeCtrl.SelectProxy(ctx, group, name)
}

func (c *autoCtrlHook) UnfixProxy(ctx context.Context, group string) error {
	if c.onUnfix != nil {
		if err := c.onUnfix(group); err != nil {
			return err
		}
	}
	return c.fakeCtrl.UnfixProxy(ctx, group)
}

func (c *autoCtrlHook) Proxies(ctx context.Context) (map[string]controller.Proxy, error) {
	if c.onProxies != nil {
		return c.onProxies()
	}
	return c.fakeCtrl.Proxies(ctx)
}

func (c *autoCtrlHook) PatchConfigs(ctx context.Context, p controller.ConfigPatch) error {
	if c.onPatch != nil {
		if err := c.onPatch(p); err != nil {
			return err
		}
	}
	return c.fakeCtrl.PatchConfigs(ctx, p)
}

// 守门（AS-001）：外组选择普通子组时，探测必须解析到子组的实际节点；子组中途改点撤销旧提交；无法解析时给出明确状态。
func TestAutoSwitchNestedSubgroupProbe(t *testing.T) {
	t.Run("子组解析到实际节点并切到备用成员", func(t *testing.T) {
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" {
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})
		hook := &autoCtrlHook{
			fakeCtrl: h.ctrl,
			onSelect: func(group, name string) error {
				// 模拟真实 Mihomo 探测组：拒绝普通子组名，仅接受具体节点。
				if group == probeGroup && name == "子组" {
					return errors.New("proxy not found in probe group")
				}
				return nil
			},
		}
		h.s.d.ctrl = hook
		h.ctrl.mu.Lock()
		h.ctrl.proxies["子组"] = controller.Proxy{Name: "子组", Type: "Selector", Now: "香港 01", All: []string{"香港 01", "美国 05"}}
		h.ctrl.proxies["外组"] = controller.Proxy{Name: "外组", Type: "Selector", Now: "子组", All: []string{"子组", "东京 03"}}
		h.ctrl.mu.Unlock()
		cfg.Groups = []string{"外组"}
		r.node = "子组"
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.state.proxies = buildSnapshot(h.ctrl.proxies, h.s.state.testing, "")
		h.s.autoRuns = map[string]*autoSwitchRun{"外组": r}
		h.s.mu.Unlock()

		h.s.autoCheck("外组", r, cfg, false)
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["外组"].Now
		h.ctrl.mu.Unlock()
		if got != "东京 03" {
			t.Fatalf("普通子组探测未切到备用成员：当前=%q，状态=%s", got, r.status)
		}
	})

	t.Run("检查中子组切换节点应撤销旧提交", func(t *testing.T) {
		var switchedSub atomic.Bool
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" {
				autoFailConnection(w)
				return
			}
			if switchedSub.CompareAndSwap(false, true) {
				h.ctrl.mu.Lock()
				sub := h.ctrl.proxies["子组"]
				sub.Now = "美国 05"
				h.ctrl.proxies["子组"] = sub
				h.ctrl.mu.Unlock()
				h.s.mu.Lock()
				h.s.state.proxies = buildSnapshot(h.ctrl.proxies, h.s.state.testing, "")
				h.s.mu.Unlock()
			}
			w.WriteHeader(204)
		})
		h.ctrl.mu.Lock()
		h.ctrl.proxies["子组"] = controller.Proxy{Name: "子组", Type: "Selector", Now: "香港 01", All: []string{"香港 01", "美国 05"}}
		h.ctrl.proxies["外组"] = controller.Proxy{Name: "外组", Type: "Selector", Now: "子组", All: []string{"子组", "东京 03"}}
		h.ctrl.mu.Unlock()
		cfg.Groups = []string{"外组"}
		r.node = "子组"
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.state.proxies = buildSnapshot(h.ctrl.proxies, h.s.state.testing, "")
		h.s.autoRuns = map[string]*autoSwitchRun{"外组": r}
		h.s.mu.Unlock()

		h.s.autoCheck("外组", r, cfg, false)
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["外组"].Now
		h.ctrl.mu.Unlock()
		if got != "子组" {
			t.Fatalf("子组中途改点后不应提交旧切换：当前=%q", got)
		}
	})

	t.Run("指向负载均衡子组无法解析时给出明确提示", func(t *testing.T) {
		h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
		h.ctrl.mu.Lock()
		h.ctrl.proxies["均衡子组"] = controller.Proxy{Name: "均衡子组", Type: "LoadBalance", Now: "香港 01", All: []string{"香港 01"}}
		h.ctrl.proxies["外组"] = controller.Proxy{Name: "外组", Type: "Selector", Now: "均衡子组", All: []string{"均衡子组", "东京 03"}}
		h.ctrl.mu.Unlock()
		cfg.Groups = []string{"外组"}
		r.node = "均衡子组"
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.state.proxies = buildSnapshot(h.ctrl.proxies, h.s.state.testing, "")
		h.s.autoRuns = map[string]*autoSwitchRun{"外组": r}
		h.s.mu.Unlock()

		h.s.autoCheck("外组", r, cfg, false)
		if !strings.Contains(r.status, "无法解析") {
			t.Fatalf("无法解析成员应展示明确原因，实际：%q", r.status)
		}
	})
}

// 守门（AS-002）：候选验证期间带宽恢复、业务空闲或恢复后再次低速，旧带宽任务均不得切节点或发通知。
func TestAutoSwitchBandwidthRecoveryCancelsCommit(t *testing.T) {
	for _, scenario := range []string{"恢复高速", "业务空闲", "恢复后再次低速"} {
		t.Run(scenario, func(t *testing.T) {
			var injected atomic.Bool
			var cfg model.AutoSwitchSettings
			var h *harness
			var r *autoSwitchRun
			h, cfg, r = autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
				if req.URL.Path != "/file" {
					w.WriteHeader(204)
					return
				}
				if injected.CompareAndSwap(false, true) {
					now := time.Now()
					fast := []model.Connection{{Download: 4096, DownSpeed: int64(cfg.LowSpeedKiB)*1024 + 1024, Chains: []string{"自动选择", "香港 01"}}}
					slow := []model.Connection{{Download: 4096, DownSpeed: 100, Chains: []string{"自动选择", "香港 01"}}}
					h.s.mu.Lock()
					switch scenario {
					case "恢复高速":
						h.s.autoObserveLocked(now, fast)
					case "业务空闲":
						h.s.autoObserveLocked(now, nil)
					case "恢复后再次低速":
						h.s.autoObserveLocked(now, fast)
						h.s.autoObserveLocked(now.Add(time.Second), slow)
					}
					h.s.mu.Unlock()
				}
				_, _ = w.Write(make([]byte, autoDownloadBytes))
			})
			cfg.Notify = true
			h.s.mu.Lock()
			h.s.state.settings.AutoSwitch = cfg
			h.s.autoDownloads = map[string]autoDownloadResult{"香港 01": {at: time.Now(), speed: 1}}
			r.lowSince = time.Now().Add(-30 * time.Second)
			h.s.mu.Unlock()
			h.s.TakeNotices()

			h.s.autoCheck("自动选择", r, cfg, true)
			h.ctrl.mu.Lock()
			got := h.ctrl.proxies["自动选择"].Now
			h.ctrl.mu.Unlock()
			if got != "香港 01" {
				t.Fatalf("%s 后旧任务不应切走节点：当前=%q", scenario, got)
			}
			if ns := h.s.TakeNotices(); len(ns) != 0 {
				t.Fatalf("%s 后旧任务不应发送通知：%+v", scenario, ns)
			}
		})
	}
}

// 守门（AS-003）：下载测试源返回错误后不占用本组 5 分钟配额，30 秒后且普通冷却已过可重测。
func TestAutoSwitchDownloadErrorDoesNotConsumeGroupQuota(t *testing.T) {
	h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/file" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(204)
	})
	h.s.autoCheck("自动选择", r, cfg, true)
	h.s.mu.RLock()
	lastDL := r.lastDownload
	h.s.mu.RUnlock()
	if !lastDL.IsZero() {
		t.Fatalf("下载源错误不应占用本组 5 分钟配额：lastDownload=%v", lastDL)
	}
	now := time.Now().Add(time.Minute + 5*time.Second)
	g := model.ProxyGroup{Name: "自动选择", Now: "香港 01"}
	slow := []model.Connection{{Download: 4096, DownSpeed: 100, Chains: []string{"自动选择", "香港 01"}}}
	r.cooldown = now.Add(-time.Second)
	r.lowSince = now.Add(-time.Duration(cfg.LowSeconds) * time.Second)
	r.lastSample = now.Add(-time.Second)
	if !r.observe(now, g, slow, cfg) {
		t.Fatal("下载源错误超过冷却后应允许再次观察触发")
	}
}

// 守门（AS-004）：候选阶段通道被占时保留已确认原因与 2 秒短重试，不重复下载当前节点；业务恢复后不再重试。
func TestAutoSwitchCandidateBusyShortRetry(t *testing.T) {
	var currentDownloads atomic.Int32
	var blockOnce atomic.Bool
	h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
		h.ctrl.mu.Lock()
		node := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		if req.URL.Path == "/file" && node == "香港 01" {
			currentDownloads.Add(1)
		}
		w.WriteHeader(204)
	})
	// 预先为当前节点写入有效低速缓存，并在候选验证前人为占锁模拟通道忙。
	now := time.Now()
	h.s.mu.Lock()
	h.s.autoDownloads = map[string]autoDownloadResult{"香港 01": {at: now, speed: 1}}
	r.lowSince = now.Add(-30 * time.Second)
	h.s.mu.Unlock()
	h.s.probeExitMu.Lock()
	blockOnce.Store(true)
	// 用已确认的 retryReason 直接进入候选阶段测试通道忙路径。
	h.s.mu.Lock()
	r.retryReason = "下载速度持续低于阈值"
	r.lastDownload = now
	h.s.mu.Unlock()
	h.s.autoCheck("自动选择", r, cfg, true)
	h.s.probeExitMu.Unlock()

	h.s.mu.RLock()
	errPending := r.errorPending
	reason := r.retryReason
	cd := r.cooldown
	h.s.mu.RUnlock()
	if !errPending || reason != "下载速度持续低于阈值" {
		t.Fatalf("候选遇忙后应保留短重试标记与原因：errorPending=%v reason=%q", errPending, reason)
	}
	if time.Until(cd) > 5*time.Second {
		t.Fatalf("候选遇忙后应使用 2 秒短冷却，实际剩余：%v", time.Until(cd))
	}
	// 2 秒后通道空闲，业务持续低速应立即通过短重试切到健康候选，且不重复下载当前节点。
	h.s.mu.Lock()
	h.s.autoDownloads["东京 03"] = autoDownloadResult{at: now, speed: int64(cfg.LowSpeedKiB)*1024 + 1}
	r.cooldown = now.Add(-time.Second)
	r.lowSince = now.Add(-30 * time.Second)
	r.busy = false
	h.s.mu.Unlock()
	h.s.autoCheck("自动选择", r, cfg, true)
	h.ctrl.mu.Lock()
	got := h.ctrl.proxies["自动选择"].Now
	h.ctrl.mu.Unlock()
	if got != "东京 03" {
		t.Fatalf("短重试后未切到候选节点：当前=%q，状态=%s", got, r.status)
	}
	if currentDownloads.Load() != 0 {
		t.Fatalf("短重试不应重复下载当前节点，实际下载 %d 次", currentDownloads.Load())
	}
}

// 守门（AS-005）：SetMode 实际改变模式时撤销旧自动切换任务；同值调用或切换失败回滚不撤销。
func TestAutoSwitchSetModeResetsRuns(t *testing.T) {
	h, _, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	defer h.s.Shutdown()
	var cancelled atomic.Bool
	h.s.mu.Lock()
	h.s.state.settings.Mode = model.ModeRule
	h.s.state.st.Mode = model.ModeRule
	r.cancel = func() { cancelled.Store(true) }
	h.s.mu.Unlock()

	// 同模式调用不撤销。
	if err := h.s.SetMode(model.ModeRule); err != nil {
		t.Fatalf("同模式调用失败：%v", err)
	}
	if cancelled.Load() {
		t.Fatal("同模式调用不应撤销自动切换任务")
	}

	// 控制器拒绝切换时回滚，不撤销。
	hook := &autoCtrlHook{
		fakeCtrl: h.ctrl,
		onPatch:  func(controller.ConfigPatch) error { return errors.New("patch refused") },
	}
	h.s.d.ctrl = hook
	if err := h.s.SetMode(model.ModeDirect); err == nil {
		t.Fatal("预期模式切换失败")
	}
	if cancelled.Load() {
		t.Fatal("模式切换失败回滚时不应撤销自动切换任务")
	}

	// 成功切到直连再切回规则，旧任务必须被撤销并清空。
	hook.onPatch = nil
	if err := h.s.SetMode(model.ModeDirect); err != nil {
		t.Fatalf("切换直连失败：%v", err)
	}
	if !cancelled.Load() {
		t.Fatal("实际改变模式时必须取消在飞自动切换任务")
	}
	h.s.mu.RLock()
	empty := len(h.s.autoRuns) == 0
	h.s.mu.RUnlock()
	if !empty {
		t.Fatal("模式变化后应清空旧 autoRuns")
	}
}

// 守门（iss-4ea3b4ce35f0 + Q2-03）：负载均衡无单一节点与全局模式非路径分组均应如实展示状态，链缺失不做绝对判断。
func TestAutoSwitchLoadBalanceAndGlobalStatus(t *testing.T) {
	h := newHarness(t, nil)
	raw := map[string]controller.Proxy{
		"GLOBAL": {Name: "GLOBAL", Type: "Selector", Now: "主组", All: []string{"主组", "香港 01"}},
		"主组":     {Name: "主组", Type: "Selector", Now: "香港 01", All: []string{"香港 01"}},
		"旁路组":    {Name: "旁路组", Type: "Selector", Now: "香港 01", All: []string{"香港 01"}},
		"均衡组":    {Name: "均衡组", Type: "LoadBalance", Now: "香港 01", All: []string{"香港 01"}},
		"香港 01":  {Name: "香港 01", Type: "Shadowsocks"},
	}
	h.s.mu.Lock()
	h.s.state.settings.AutoSwitch.Groups = []string{"GLOBAL", "主组", "旁路组", "均衡组"}
	h.s.state.settings.Mode = model.ModeGlobal
	h.s.state.proxies = buildSnapshot(raw, nil, "主组")
	h.s.mu.Unlock()

	byName := map[string]string{}
	for _, g := range h.s.Proxies().Groups {
		byName[g.Name] = g.AutoSwitchStatus
	}
	if !strings.Contains(byName["均衡组"], "负载均衡") {
		t.Fatalf("负载均衡组不应显示监测中：%q", byName["均衡组"])
	}
	if byName["GLOBAL"] != "监测中" || byName["主组"] != "监测中" {
		t.Fatalf("全局路径上的 GLOBAL 与主组应保持监测中：GLOBAL=%q 主组=%q", byName["GLOBAL"], byName["主组"])
	}
	if !strings.Contains(byName["旁路组"], "未经过") {
		t.Fatalf("不在全局选择链的分组应提示未经过：%q", byName["旁路组"])
	}

	// GLOBAL 直选节点时，主组也不在路径上。
	raw["GLOBAL"] = controller.Proxy{Name: "GLOBAL", Type: "Selector", Now: "香港 01", All: []string{"主组", "香港 01"}}
	h.s.mu.Lock()
	h.s.state.proxies = buildSnapshot(raw, nil, "主组")
	h.s.mu.Unlock()
	for _, g := range h.s.Proxies().Groups {
		if g.Name == "主组" && !strings.Contains(g.AutoSwitchStatus, "未经过") {
			t.Fatalf("GLOBAL 直选节点时主组应提示未经过：%q", g.AutoSwitchStatus)
		}
	}

	// 缺失 GLOBAL 快照时不做绝对判断，保持监测中。
	delete(raw, "GLOBAL")
	h.s.mu.Lock()
	h.s.state.proxies = buildSnapshot(raw, nil, "主组")
	h.s.mu.Unlock()
	for _, g := range h.s.Proxies().Groups {
		if g.Name == "旁路组" && g.AutoSwitchStatus != "监测中" {
			t.Fatalf("缺少 GLOBAL 快照时不应误判未经过：%q", g.AutoSwitchStatus)
		}
	}
}

// 守门（Q2-01 + Q3-02）：手动操作失败保留原状态；UnfixProxy 成功后刷新或首次快照仅回填节点名、不重置冷却。
func TestAutoSwitchManualFailureAndUnfixBackfill(t *testing.T) {
	h, _, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	origCD := time.Now().Add(5 * time.Second)
	r.status = "原状态"
	r.cooldown = origCD

	var failSelect, failUnfix, failProxies atomic.Bool
	hook := &autoCtrlHook{
		fakeCtrl: h.ctrl,
		onSelect: func(string, string) error {
			if failSelect.Load() {
				return errors.New("select rejected")
			}
			return nil
		},
		onUnfix: func(string) error {
			if failUnfix.Load() {
				return errors.New("unfix rejected")
			}
			return nil
		},
		onProxies: func() (map[string]controller.Proxy, error) {
			if failProxies.Load() {
				return nil, errors.New("proxies unavailable")
			}
			return h.ctrl.Proxies(context.Background())
		},
	}
	h.s.d.ctrl = hook

	// 控制器拒绝时保留原任务与状态。
	failSelect.Store(true)
	if err := h.s.SelectProxy("自动选择", "东京 03"); err == nil {
		t.Fatal("预期 SelectProxy 失败")
	}
	failUnfix.Store(true)
	if err := h.s.UnfixProxy("自动选择"); err == nil {
		t.Fatal("预期 UnfixProxy 失败")
	}
	h.s.mu.RLock()
	same := h.s.autoRuns["自动选择"] == r && r.status == "原状态" && r.cooldown.Equal(origCD)
	h.s.mu.RUnlock()
	if !same {
		t.Fatal("手动操作失败后不应覆盖原运行记录或冷却")
	}

	// UnfixProxy 成功但刷新快照失败时，保留待回填标记；首次连接快照只回填节点名，保留状态和原冷却截止时间。
	failUnfix.Store(false)
	failProxies.Store(true)
	if err := h.s.UnfixProxy("自动选择"); err != nil {
		t.Fatalf("UnfixProxy 失败：%v", err)
	}
	h.s.mu.RLock()
	run := h.s.autoRuns["自动选择"]
	cdAfterUnfix := run.cooldown
	pending := run.unfixPending
	h.s.mu.RUnlock()
	if !pending || run.status != "手动操作后冷却中" {
		t.Fatalf("刷新失败时应保留待回填标记与冷却状态：pending=%v status=%q", pending, run.status)
	}

	h.s.mu.Lock()
	h.s.autoObserveLocked(time.Now().Add(2*time.Second), nil)
	afterNode := run.node
	afterPending := run.unfixPending
	afterStatus := run.status
	afterCD := run.cooldown
	stillSame := h.s.autoRuns["自动选择"] == run
	h.s.mu.Unlock()
	if !stillSame || afterNode != "香港 01" || afterPending || afterStatus != "手动操作后冷却中" || !afterCD.Equal(cdAfterUnfix) {
		t.Fatalf("首次快照回填异常：same=%v node=%q pending=%v status=%q cdChanged=%v", stillSame, afterNode, afterPending, afterStatus, !afterCD.Equal(cdAfterUnfix))
	}
}

// 守门（Q2-02 + Q3-03）：父上下文取消时响应探测立即短路不请求备用地址，autoCandidate 返回取消错误，且 autoCheck 不写警告日志。
func TestAutoSwitchCancelSilentAndResponseShortCircuit(t *testing.T) {
	var confirmCalls atomic.Int32
	var cancel context.CancelFunc
	h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/primary" {
			cancel()
			autoFailConnection(w)
			return
		}
		if req.URL.Path == "/confirm" {
			confirmCalls.Add(1)
		}
		w.WriteHeader(204)
	})
	ctx, stop := context.WithCancel(h.s.rootCtx)
	cancel = stop
	defer stop()

	ok, err := h.s.autoCandidate(ctx, "东京 03", cfg, false)
	if ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("响应阶段取消必须传播 context.Canceled：ok=%v err=%v", ok, err)
	}
	if confirmCalls.Load() != 0 {
		t.Fatalf("主探测取消后不应继续请求备用地址，实际调用 %d 次", confirmCalls.Load())
	}

	// autoCheck 确认阶段取消时不得写 warning 日志。
	ctx2, stop2 := context.WithCancel(h.s.rootCtx)
	cancel = stop2
	defer stop2()
	h.s.mu.Lock()
	h.s.streamCtx = ctx2
	h.s.mu.Unlock()
	beforeLogs := len(h.s.AppLogs())
	h.s.autoCheck("自动选择", r, cfg, false)
	for _, entry := range h.s.AppLogs()[beforeLogs:] {
		if entry.Level == "warning" && strings.Contains(entry.Payload, "自动切换检测未完成") {
			t.Fatalf("任务主动取消不应写 warning 日志：%s", entry.Payload)
		}
	}
}

// 守门（Q3-01）：autoCommit 在刷新快照前后并发收到连接观察，不得误撤销或丢失「已切换至」状态。
func TestAutoSwitchCommitObserveRaceKeepsStatus(t *testing.T) {
	h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
		h.ctrl.mu.Lock()
		node := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		if node == "香港 01" {
			autoFailConnection(w)
			return
		}
		w.WriteHeader(204)
	})
	hook := &autoCtrlHook{
		fakeCtrl: h.ctrl,
		onSelect: func(group, name string) error {
			if group == "自动选择" {
				// 刷新前：连接回调仍看到旧节点，不应误替换记录。
				h.s.mu.Lock()
				h.s.autoObserveLocked(time.Now(), nil)
				h.s.mu.Unlock()
			}
			return nil
		},
		onProxies: func() (map[string]controller.Proxy, error) {
			out, err := h.ctrl.Proxies(context.Background())
			// 模拟刷新后快照已更新为目标节点时，连接回调抢在 autoCommit 返回前到达。
			h.s.mu.Lock()
			h.s.state.proxies = buildSnapshot(out, h.s.state.testing, "")
			h.s.autoObserveLocked(time.Now(), nil)
			h.s.mu.Unlock()
			return out, err
		},
	}
	h.s.d.ctrl = hook
	h.s.autoCheck("自动选择", r, cfg, false)
	h.s.mu.RLock()
	same := h.s.autoRuns["自动选择"] == r
	status := r.status
	node := r.node
	h.s.mu.RUnlock()
	if !same || node != "东京 03" || !strings.Contains(status, "已切换至 东京 03") {
		t.Fatalf("提交并发观察丢失了切换成功状态：same=%v node=%q status=%q", same, node, status)
	}
}
