package app

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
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

// 守门：多个独立业务连接同时慢首包时触发检测，单条慢连接与空闲连接不触发。
func TestAutoSwitchObserveSlowTTFB(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.Local)
	path := []string{"自动选择", "香港 01"}
	newConn := func(id, host string, start time.Time, upload, download int64) model.Connection {
		return model.Connection{
			ID: id, Host: host, Chains: path, Start: start, Upload: upload, Download: download,
		}
	}

	t.Run("独立慢首包达到阈值后触发", func(t *testing.T) {
		r := &autoSwitchRun{}
		conns := []model.Connection{
			newConn("1", "one.example:443", now.Add(-4*time.Second), 1, 0),
			newConn("2", "two.example:443", now.Add(-4*time.Second), 1, 0),
			newConn("3", "three.example:443", now.Add(-4*time.Second), 1, 0),
		}
		if !r.observeSlowTTFB(now, path, conns) {
			t.Fatal("三个慢首包连接未触发检测")
		}
	})

	t.Run("单条慢连接和空闲连接不触发", func(t *testing.T) {
		r := &autoSwitchRun{}
		conns := []model.Connection{
			newConn("1", "one.example:443", now.Add(-4*time.Second), 1, 0),
			newConn("2", "idle.example:443", now.Add(-10*time.Second), 0, 0),
		}
		if r.observeSlowTTFB(now, path, conns) {
			t.Fatal("不足三个慢首包连接时不应触发检测")
		}
	})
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
	g := []string{"组", "A"}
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
		name         string
		path, chains []string
		want         bool
	}{
		{"嵌套成员", []string{"外组", "子组", "节点A"}, []string{"节点A", "子组", "外组"}, true},
		{"深层成员", []string{"外组", "子组", "内组", "节点A"}, []string{"节点A", "内组", "子组", "外组"}, true},
		{"旧成员连接", []string{"外组", "节点B"}, []string{"节点A", "子组", "外组"}, false},
		{"非紧邻成员", []string{"外组", "节点A"}, []string{"节点A", "子组", "外组"}, false},
		{"不含本组", []string{"外组", "子组", "节点A"}, []string{"节点A", "子组"}, false},
		{"缺少成员", []string{"外组", "子组", "节点A"}, []string{"外组"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := defaultAutoSwitch()
			g := tc.path
			r := autoSwitchRun{node: tc.path[1]}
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
func TestAutoDownloadStopsBlockedLowSpeedReadEarly(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1048576")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("x"))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-r.Context().Done()
	}))
	defer srv.Close()

	started := time.Now()
	speed, err := measureAutoDownloadWithLimit(context.Background(), srv.Client(), srv.URL, 1024)
	if err != nil {
		t.Fatalf("低速早停不应当作下载错误：%v", err)
	}
	if elapsed := time.Since(started); elapsed > 7*time.Second {
		t.Fatalf("阻塞读取未在早停窗口附近结束：耗时 %v", elapsed)
	}
	if speed >= 512 {
		t.Fatalf("应保留低速样本结果，实际速度 %d B/s", speed)
	}
}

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
			if len(ns) != 1 || !ns[0].System || ns[0].Event != EvAutoSwitched || ns[0].Form != FormNone || !strings.Contains(ns[0].Title, "东京 03") {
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
	onVersion func() error
}

func (c *autoCtrlHook) Version(ctx context.Context) (string, error) {
	if c.onVersion != nil {
		if err := c.onVersion(); err != nil {
			return "", err
		}
	}
	return c.fakeCtrl.Version(ctx)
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
	g := []string{"自动选择", "香港 01"}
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

	// Q2-03：GLOBAL 经过无单一选择的中间负载均衡组时，路径不确定，下游组不得断言未经过。
	rawLB := map[string]controller.Proxy{
		"GLOBAL": {Name: "GLOBAL", Type: "Selector", Now: "均衡组", All: []string{"均衡组", "旁路组"}},
		"均衡组":    {Name: "均衡组", Type: "LoadBalance", Now: "", All: []string{"旁路组", "香港 01"}},
		"旁路组":    {Name: "旁路组", Type: "Selector", Now: "香港 01", All: []string{"香港 01"}},
		"香港 01":  {Name: "香港 01", Type: "Shadowsocks"},
	}
	h.s.mu.Lock()
	h.s.state.proxies = buildSnapshot(rawLB, nil, "旁路组")
	h.s.mu.Unlock()
	byName = map[string]string{}
	for _, g := range h.s.Proxies().Groups {
		byName[g.Name] = g.AutoSwitchStatus
	}
	if !strings.Contains(byName["均衡组"], "负载均衡") {
		t.Fatalf("均衡组自身仍应显示负载均衡提示：%q", byName["均衡组"])
	}
	if byName["旁路组"] != "监测中" {
		t.Fatalf("GLOBAL 经过负载均衡中间组时下游组不应断言未经过：%q", byName["旁路组"])
	}

	// Q2-03：环路与 16 层上限均应返回不确定。
	cycle := []model.ProxyGroup{
		{Name: "GLOBAL", Now: "G1"},
		{Name: "G1", Now: "G2"},
		{Name: "G2", Now: "G1"},
	}
	if _, ok := globalRouteGroups(cycle); ok {
		t.Fatal("全局链存在环路时应返回不确定")
	}
	deep := make([]model.ProxyGroup, 0, 18)
	deep = append(deep, model.ProxyGroup{Name: "GLOBAL", Now: "G0"})
	for i := 0; i < 17; i++ {
		next := fmt.Sprintf("G%d", i+1)
		if i == 16 {
			next = "香港 01"
		}
		deep = append(deep, model.ProxyGroup{Name: fmt.Sprintf("G%d", i), Now: next})
	}
	if _, ok := globalRouteGroups(deep); ok {
		t.Fatal("全局链超过 16 层上限时应返回不确定")
	}

	// Q2-03 补充（含观察）：确定不在全局路径上时，优先显示路径说明而非陈旧切换结果。
	rawOut := map[string]controller.Proxy{
		"GLOBAL": {Name: "GLOBAL", Type: "Selector", Now: "香港 01", All: []string{"旁路组", "香港 01"}},
		"旁路组":    {Name: "旁路组", Type: "Selector", Now: "香港 01", All: []string{"香港 01"}},
		"香港 01":  {Name: "香港 01", Type: "Shadowsocks"},
	}
	h.s.mu.Lock()
	h.s.state.proxies = buildSnapshot(rawOut, nil, "旁路组")
	h.s.autoRuns = map[string]*autoSwitchRun{"旁路组": {node: "香港 01", status: "已切换至 香港 01：响应延迟持续超过阈值"}}
	h.s.mu.Unlock()
	for _, g := range h.s.Proxies().Groups {
		if g.Name == "旁路组" && !strings.Contains(g.AutoSwitchStatus, "未经过") {
			t.Fatalf("确定不在全局路径上时应优先显示未经过而非陈旧结果：%q", g.AutoSwitchStatus)
		}
	}

	// Q2-03 补充：直连模式优先显示暂停说明，切回规则模式恢复正常显示。
	h.s.mu.Lock()
	h.s.state.settings.Mode = model.ModeDirect
	h.s.mu.Unlock()
	for _, g := range h.s.Proxies().Groups {
		if g.Name == "旁路组" && g.AutoSwitchStatus != "直连模式不自动切换" {
			t.Fatalf("直连模式下应显示暂停说明：%q", g.AutoSwitchStatus)
		}
	}
	h.s.mu.Lock()
	h.s.state.settings.Mode = model.ModeRule
	h.s.autoRuns = nil
	h.s.mu.Unlock()
	for _, g := range h.s.Proxies().Groups {
		if g.Name == "旁路组" && g.AutoSwitchStatus != "监测中" {
			t.Fatalf("切回规则模式后应恢复监测中：%q", g.AutoSwitchStatus)
		}
	}
}

// 守门（Q2-01 + Q3-02）：手动操作失败保留原状态；UnfixProxy 成功后待回填期跳过普通连接帧，
// 仅接受本次取消固定之后成功落地的代理刷新；首次仍返回旧成员时允许后续有效刷新在冷却期内修正且不重起冷却。
func TestAutoSwitchManualFailureAndUnfixBackfill(t *testing.T) {
	h, _, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	origCD := time.Now().Add(5 * time.Second)
	r.status = "原状态"
	r.cooldown = origCD

	var failSelect, failUnfix, failProxies atomic.Bool
	var curNow atomic.Value
	curNow.Store("香港 01")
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
			out, err := h.ctrl.Proxies(context.Background())
			if err == nil {
				g := out["自动选择"]
				g.Now = curNow.Load().(string)
				out["自动选择"] = g
			}
			return out, err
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

	// 场景 1：刷新失败后注入旧 A 连接帧，普通连接帧必须跳过且不消费 unfixPending；随后有效刷新返回 B 才清标记且不重起冷却。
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
	stillPending := run.unfixPending
	stillSame := h.s.autoRuns["自动选择"] == run
	h.s.mu.Unlock()
	if !stillSame || !stillPending {
		t.Fatalf("待回填期间普通连接帧不得提前消费 unfixPending：same=%v pending=%v", stillSame, stillPending)
	}

	failProxies.Store(false)
	curNow.Store("东京 03")
	if !h.s.refreshProxiesCtx(nil) {
		t.Fatal("预期代理刷新成功")
	}
	h.s.mu.RLock()
	afterNode := run.node
	afterPending := run.unfixPending
	afterStatus := run.status
	afterCD := run.cooldown
	stillSame = h.s.autoRuns["自动选择"] == run
	h.s.mu.RUnlock()
	if !stillSame || afterNode != "东京 03" || afterPending || afterStatus != "手动操作后冷却中" || !afterCD.Equal(cdAfterUnfix) {
		t.Fatalf("有效代理刷新回填异常：same=%v node=%q pending=%v status=%q cdChanged=%v", stillSame, afterNode, afterPending, afterStatus, !afterCD.Equal(cdAfterUnfix))
	}

	// 场景 2：首次有效刷新仍返回旧值 A，冷却期内后续有效刷新变为 B 时应原地修正且不重起冷却。
	curNow.Store("香港 01")
	h.s.refreshProxiesCtx(nil)
	if err := h.s.UnfixProxy("自动选择"); err != nil {
		t.Fatalf("第二次 UnfixProxy 失败：%v", err)
	}
	h.s.mu.RLock()
	run2 := h.s.autoRuns["自动选择"]
	cd2 := run2.cooldown
	h.s.mu.RUnlock()
	curNow.Store("美国 05")
	if !h.s.refreshProxiesCtx(nil) {
		t.Fatal("预期后续代理刷新成功")
	}
	h.s.mu.RLock()
	same2 := h.s.autoRuns["自动选择"] == run2
	node2 := run2.node
	status2 := run2.status
	cd2After := run2.cooldown
	h.s.mu.RUnlock()
	if !same2 || node2 != "美国 05" || status2 != "手动操作后冷却中" || !cd2After.Equal(cd2) {
		t.Fatalf("首次旧值后由后续刷新修正异常：same=%v node=%q status=%q cdChanged=%v", same2, node2, status2, !cd2After.Equal(cd2))
	}

	// 场景 3：始终为 A 时，原冷却到期后正常观察且清除修正期；场景 4：另行手选 C 使旧回填失效。
	curNow.Store("香港 01")
	h.s.refreshProxiesCtx(nil)
	if err := h.s.UnfixProxy("自动选择"); err != nil {
		t.Fatalf("第三次 UnfixProxy 失败：%v", err)
	}
	h.s.mu.Lock()
	run3 := h.s.autoRuns["自动选择"]
	h.s.autoObserveLocked(run3.cooldown.Add(time.Second), nil)
	seqCleared := run3.unfixAfterSeq == 0
	h.s.mu.Unlock()
	if !seqCleared {
		t.Fatal("始终为旧成员时，冷却到期后应结束修正期并恢复正常观察")
	}
	failSelect.Store(false)
	if err := h.s.SelectProxy("自动选择", "新加坡 04"); err != nil {
		t.Fatalf("手动选择失败：%v", err)
	}
	h.s.mu.RLock()
	replaced := h.s.autoRuns["自动选择"] != run3 && h.s.autoRuns["自动选择"].unfixAfterSeq == 0
	h.s.mu.RUnlock()
	if !replaced {
		t.Fatal("新手动操作应使旧取消固定回填失效")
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

// 守门（AS-002）：派发后取锁前或候选响应返回前业务空闲，后续下载次数、切换与通知均为零。
func TestAutoSwitchBandwidthStaleBeforeLockAndCandidateDownload(t *testing.T) {
	t.Run("任务取锁前已空闲", func(t *testing.T) {
		var downloads atomic.Int32
		h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/file" {
				downloads.Add(1)
			}
			w.WriteHeader(204)
		})
		cfg.Notify = true
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		r.lowSince = time.Now().Add(-30 * time.Second)
		startLowGen := r.lowGen
		startLogSeq := r.logSeq
		// 模拟派发后、任务尚未取锁时收到空闲连接帧，递增 lowGen。
		h.s.autoObserveLocked(time.Now(), nil)
		h.s.mu.Unlock()
		h.s.TakeNotices()

		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{probeNode: "香港 01", low: true, lowGen: startLowGen, logSeq: startLogSeq})
		if downloads.Load() != 0 {
			t.Fatalf("任务取锁前已空闲不应发起任何下载，实际下载 %d 次", downloads.Load())
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"].Now
		h.ctrl.mu.Unlock()
		if got != "香港 01" {
			t.Fatalf("取锁前已空闲不应切节点：当前=%q", got)
		}
		if ns := h.s.TakeNotices(); len(ns) != 0 {
			t.Fatalf("取锁前已空闲不应发通知：%+v", ns)
		}
	})

	t.Run("候选响应返回前已空闲不发起候选下载", func(t *testing.T) {
		var candidateDownloads atomic.Int32
		var injected atomic.Bool
		var h *harness
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if req.URL.Path == "/primary" && node == "东京 03" && injected.CompareAndSwap(false, true) {
				h.s.mu.Lock()
				h.s.autoObserveLocked(time.Now(), nil)
				h.s.mu.Unlock()
			}
			if req.URL.Path == "/file" && node != "香港 01" {
				candidateDownloads.Add(1)
			}
			w.WriteHeader(204)
		})
		cfg.Notify = true
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.autoDownloads = map[string]autoDownloadResult{"香港 01": {at: time.Now(), speed: 1}}
		r.lowSince = time.Now().Add(-30 * time.Second)
		h.s.mu.Unlock()
		h.s.TakeNotices()

		h.s.autoCheck("自动选择", r, cfg, true)
		if candidateDownloads.Load() != 0 {
			t.Fatalf("候选响应期间业务已空闲，不应发起候选下载，实际 %d 次", candidateDownloads.Load())
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"].Now
		h.ctrl.mu.Unlock()
		if got != "香港 01" {
			t.Fatalf("业务空闲后不应切节点：当前=%q", got)
		}
		if ns := h.s.TakeNotices(); len(ns) != 0 {
			t.Fatalf("业务空闲后不应发通知：%+v", ns)
		}
	})
}

// 守门（AS-004 + AS-006 + AS-010）：统一验证重试原因生命周期、子组换点失效与真实拨号失败优先级。
func TestAutoSwitchRetryReasonLifecycle(t *testing.T) {
	t.Run("AS-004_恢复后遇忙不写回过期原因", func(t *testing.T) {
		h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
		now := time.Now()
		h.s.mu.Lock()
		h.s.autoDownloads = map[string]autoDownloadResult{"香港 01": {at: now, speed: 1}}
		r.lowSince = now.Add(-30 * time.Second)
		r.retryReason = "下载速度持续低于阈值"
		r.retryProbeNode = "香港 01"
		startLowGen := r.lowGen
		startLogSeq := r.logSeq
		// 模拟候选阶段业务恢复高速且通道忙。
		fast := []model.Connection{{Download: 4096, DownSpeed: int64(cfg.LowSpeedKiB)*1024 + 1024, Chains: []string{"自动选择", "香港 01"}}}
		h.s.autoObserveLocked(now, fast)
		h.s.mu.Unlock()

		h.s.probeExitMu.Lock()
		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
			probeNode:      "香港 01",
			low:            true,
			retryReason:    "下载速度持续低于阈值",
			retryProbeNode: "香港 01",
			lowGen:         startLowGen,
			logSeq:         startLogSeq,
		})
		h.s.probeExitMu.Unlock()

		h.s.mu.RLock()
		reason := r.retryReason
		errPending := r.errorPending
		h.s.mu.RUnlock()
		if reason != "" || errPending {
			t.Fatalf("业务恢复后遇忙不得写回过期原因或待重试标记：reason=%q errorPending=%v", reason, errPending)
		}
	})

	t.Run("AS-006_子组换点后外组丢弃旧故障原因不覆盖用户选择", func(t *testing.T) {
		h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
		raw := map[string]controller.Proxy{
			"外组":       {Name: "外组", Type: "Selector", Now: "子组", All: []string{"子组", "东京 03"}},
			"子组":       {Name: "子组", Type: "Selector", Now: "香港 01", All: []string{"香港 01", "新加坡 04"}},
			"香港 01":    {Name: "香港 01", Type: "Shadowsocks"},
			"东京 03":    {Name: "东京 03", Type: "Shadowsocks"},
			"新加坡 04":   {Name: "新加坡 04", Type: "Shadowsocks"},
			probeGroup: {Name: probeGroup, Type: "Selector", Now: "香港 01", All: []string{"香港 01", "东京 03", "新加坡 04"}},
		}
		h.ctrl.mu.Lock()
		h.ctrl.proxies = raw
		h.ctrl.mu.Unlock()
		cfg.Groups = []string{"外组"}
		cfg.Notify = true
		now := time.Now()
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.state.proxies = buildSnapshot(raw, nil, "外组")
		h.s.autoRuns = map[string]*autoSwitchRun{
			"外组": {
				node:           "子组",
				errorPending:   true,
				retryReason:    "多个测试地址连续连接失败",
				retryProbeNode: "香港 01",
				cooldown:       now.Add(-time.Second),
			},
		}
		h.s.mu.Unlock()
		h.s.TakeNotices()

		// 用户将子组手动切换到健康的新加坡 04。
		if err := h.s.SelectProxy("子组", "新加坡 04"); err != nil {
			t.Fatalf("子组手动切换失败：%v", err)
		}
		// 冷却结束后通过观察器收到空连接快照，外组必须丢弃旧故障并保持选择子组。
		h.s.mu.Lock()
		h.s.autoObserveLocked(now.Add(time.Second), nil)
		rOuter := h.s.autoRuns["外组"]
		reason := rOuter.retryReason
		pending := rOuter.errorPending
		h.s.mu.Unlock()
		h.s.wg.Wait()

		h.ctrl.mu.Lock()
		outerNow := h.ctrl.proxies["外组"].Now
		h.ctrl.mu.Unlock()
		if outerNow != "子组" || reason != "" || pending {
			t.Fatalf("子组换点后外组应丢弃旧故障并保持子组：outerNow=%q reason=%q pending=%v", outerNow, reason, pending)
		}
		if ns := h.s.TakeNotices(); len(ns) != 0 {
			t.Fatalf("子组换点后外组不应触发自动切换通知：%+v", ns)
		}
	})

	t.Run("AS-010_正序与反序_真实拨号失败不被带宽原因吞掉或覆盖", func(t *testing.T) {
		var primaryHits atomic.Int32
		h, _, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if req.URL.Path == "/primary" && node == "香港 01" {
				primaryHits.Add(1)
				autoFailConnection(w)
				return
			}
			if req.URL.Path == "/confirm" && node == "香港 01" {
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})
		now := time.Now()
		h.s.mu.Lock()
		r.busy = false
		r.retryReason = "下载速度持续低于阈值"
		r.retryProbeNode = "香港 01"
		r.errorPending = true
		r.lowSince = time.Time{}
		r.cooldown = now.Add(-time.Second)
		// 注入非当前成员日志与提交窗口日志不应污染记录。
		h.s.autoLogLocked("warning", "[TCP] dial 东京 03 192.168.1.23:5001 --> example.com:443 error: timeout")
		// 注入当前成员真实拨号失败日志：应清除旧带宽原因并标记新日志。
		h.s.autoLogLocked("warning", autoDialFailure)
		cleared := r.retryReason == "" && r.logPending
		h.s.autoObserveLocked(now, nil)
		h.s.mu.Unlock()
		h.s.wg.Wait()

		if !cleared {
			t.Fatal("真实拨号失败日志到达后应清除旧带宽重试原因")
		}
		if primaryHits.Load() == 0 {
			t.Fatal("真实拨号失败后应进入当前节点连接确认，不应被空闲屏障吞掉")
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"].Now
		h.ctrl.mu.Unlock()
		if got != "东京 03" {
			t.Fatalf("真实拨号失败确认后应切到健康候选：当前=%q", got)
		}

		// 反序：带宽轮次候选全失败收尾前收到更晚的拨号失败日志，旧轮次不得覆盖新日志事件。
		h2, cfg2, r2 := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if req.URL.Path == "/primary" && node == "东京 03" {
				// 候选检测期间收到新的真实拨号失败日志。
				h.s.mu.Lock()
				h.s.autoLogLocked("warning", autoDialFailure)
				h.s.mu.Unlock()
			}
			autoFailConnection(w)
		})
		h2.s.mu.Lock()
		r2.lowSince = time.Now().Add(-30 * time.Second)
		r2.retryReason = "下载速度持续低于阈值"
		r2.retryProbeNode = "香港 01"
		startLowGen := r2.lowGen
		startLogSeq := r2.logSeq
		h2.s.mu.Unlock()

		h2.s.autoCheckWith("自动选择", r2, cfg2, autoCheckDispatch{
			probeNode:      "香港 01",
			low:            true,
			retryReason:    "下载速度持续低于阈值",
			retryProbeNode: "香港 01",
			lowGen:         startLowGen,
			logSeq:         startLogSeq,
		})
		h2.s.mu.RLock()
		reason2 := r2.retryReason
		errPending2 := r2.errorPending
		h2.s.mu.RUnlock()
		if !errPending2 || reason2 == "下载速度持续低于阈值" {
			t.Fatalf("在飞带宽轮次收尾不得覆盖更晚到达的拨号失败事件：errorPending=%v reason=%q", errPending2, reason2)
		}
	})
}

// 守门（AS-008）：手动冷却首次到期时清除状态并仅发一次 TopicProxies，后续连接帧不重复发。
func TestAutoSwitchManualCooldownExpireEmitsProxiesOnce(t *testing.T) {
	h, _, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	var emits atomic.Int32
	unsub := h.s.OnChange(func(tp Topic) {
		if tp == TopicProxies {
			emits.Add(1)
		}
	})
	defer unsub()

	now := time.Now()
	h.s.mu.Lock()
	r := h.s.setManualAutoLocked("自动选择", "香港 01", false)
	r.cooldown = now.Add(10 * time.Second)
	h.s.mu.Unlock()

	// 冷却未到期：不发 TopicProxies。
	h.s.d.now = func() time.Time { return now.Add(5 * time.Second) }
	h.s.onConnections(controller.Connections{})
	time.Sleep(80 * time.Millisecond)
	if emits.Load() != 0 {
		t.Fatalf("冷却未到期不应发送 TopicProxies，实际 %d 次", emits.Load())
	}

	// 冷却首次到期：清状态并发一次 TopicProxies。
	h.s.d.now = func() time.Time { return now.Add(11 * time.Second) }
	h.s.onConnections(controller.Connections{})
	time.Sleep(80 * time.Millisecond)
	if emits.Load() != 1 {
		t.Fatalf("冷却首次到期应合并发一次 TopicProxies，实际 %d 次", emits.Load())
	}
	if got := h.s.Proxies().Groups[0].AutoSwitchStatus; got != "监测中" {
		t.Fatalf("冷却到期后应恢复监测中：%q", got)
	}

	// 后续连接帧不再重复发 TopicProxies。
	h.s.d.now = func() time.Time { return now.Add(12 * time.Second) }
	h.s.onConnections(controller.Connections{})
	time.Sleep(80 * time.Millisecond)
	if emits.Load() != 1 {
		t.Fatalf("冷却到期后的后续连接帧不应重复发 TopicProxies，实际 %d 次", emits.Load())
	}
}

// 守门（AS-009）：成员变化只在 autoObserveLocked 中统一取消旧任务、替换指针并只计一次冷却。
func TestAutoSwitchMemberChangeCancelsAndReplacesOnce(t *testing.T) {
	h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	var cancelled atomic.Bool
	now := time.Now()
	h.s.mu.Lock()
	r.cancel = func() { cancelled.Store(true) }
	h.s.state.proxies.Groups[0].Now = "东京 03"
	h.s.autoObserveLocked(now, nil)
	r2 := h.s.autoRuns["自动选择"]
	h.s.mu.Unlock()

	if !cancelled.Load() {
		t.Fatal("成员变化后应取消旧任务")
	}
	if r2 == r || r2.node != "东京 03" {
		t.Fatalf("成员变化后应替换运行记录指针：same=%v node=%q", r2 == r, r2.node)
	}
	wantCD := now.Add(time.Duration(cfg.CooldownSeconds) * time.Second)
	if !r2.cooldown.Equal(wantCD) {
		t.Fatalf("成员变化后冷却应仅计算一次：got=%v want=%v", r2.cooldown, wantCD)
	}
}

// 守门（AS-011）：带宽任务在 autoCommit 前因窗口恢复被撤销时，恢复中性状态、保留新低速窗口且不追加完整冷却；
// 真实控制器失败则继续保留错误状态文案。
func TestAutoSwitchCommitStaleRestoresNeutralStatus(t *testing.T) {
	t.Run("状态撤销恢复中性状态并保留新窗口", func(t *testing.T) {
		var h *harness
		var newWindowStart time.Time
		var cfg model.AutoSwitchSettings
		var r *autoSwitchRun
		h, cfg, r = autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
		now := time.Now()
		cfg.Notify = true
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.autoDownloads = map[string]autoDownloadResult{
			"香港 01": {at: now, speed: 1},
			"东京 03": {at: now, speed: int64(cfg.LowSpeedKiB)*1024 + 1024},
		}
		r.lowSince = now.Add(-30 * time.Second)
		r.cooldown = now.Add(-time.Second)
		origCD := r.cooldown
		h.s.mu.Unlock()
		h.s.TakeNotices()

		// 在候选全部通过后、autoCommit 内部复核前，经 hook 注入恢复高速再重新建立新低速窗口。
		// 为稳定卡在 autoCommit 之前，直接在候选响应完成后的下一次下载前或 selectProxy 前不行，这里拦截 autoSelectMu。
		h.s.autoSelectMu.Lock()
		done := make(chan struct{})
		go func() {
			defer close(done)
			h.s.autoCheck("自动选择", r, cfg, true)
		}()
		// 等待任务走到候选通过并阻塞在 autoCommit 的 autoSelectMu。
		time.Sleep(60 * time.Millisecond)
		newWindowStart = now.Add(2 * time.Second)
		fast := []model.Connection{{Download: 4096, DownSpeed: int64(cfg.LowSpeedKiB)*1024 + 1024, Chains: []string{"自动选择", "香港 01"}}}
		slow := []model.Connection{{Download: 4096, DownSpeed: 100, Chains: []string{"自动选择", "香港 01"}}}
		h.s.mu.Lock()
		h.s.autoObserveLocked(now.Add(time.Second), fast)
		h.s.autoObserveLocked(newWindowStart, slow)
		h.s.mu.Unlock()
		h.s.autoSelectMu.Unlock()
		<-done

		h.s.mu.RLock()
		status := r.status
		lowSince := r.lowSince
		cd := r.cooldown
		h.s.mu.RUnlock()
		if status != "监测中" {
			t.Fatalf("状态撤销应恢复中性文案监测中，实际：%q", status)
		}
		if !lowSince.Equal(newWindowStart) {
			t.Fatalf("状态撤销不应清除撤销后新建立的低速窗口：got=%v want=%v", lowSince, newWindowStart)
		}
		if !cd.Equal(origCD) {
			t.Fatalf("状态撤销不应追加完整冷却：got=%v orig=%v", cd, origCD)
		}
		if ns := h.s.TakeNotices(); len(ns) != 0 {
			t.Fatalf("状态撤销不应发通知：%+v", ns)
		}
	})

	t.Run("真实控制器失败仍保留错误状态", func(t *testing.T) {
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
		h.s.d.ctrl = &autoCtrlHook{
			fakeCtrl: h.ctrl,
			onSelect: func(group, _ string) error {
				if group == "自动选择" {
					return errors.New("controller refused")
				}
				return nil
			},
		}
		h.s.autoCheck("自动选择", r, cfg, false)
		h.s.mu.RLock()
		status := r.status
		h.s.mu.RUnlock()
		if !strings.Contains(status, "controller refused") {
			t.Fatalf("真实控制器失败应保留错误文案：%q", status)
		}
	})
}

// 守门（Q2-02 补充）：共享下载冷却让出不写 Warning 日志、不设 2 秒短重试、沿用原样本时间记账；真实测试源故障仍写 Warning。
func TestAutoSwitchDownloadCoolingNoWarning(t *testing.T) {
	var downloads atomic.Int32
	h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/file" {
			downloads.Add(1)
		}
		w.WriteHeader(204)
	})
	sampleAt := time.Now().Add(-time.Minute)
	h.s.mu.Lock()
	// 模拟分组甲 1 分钟前取得有效样本（超过 30 秒共享复用期，落在 5 分钟冷却期内）。
	h.s.autoDownloads = map[string]autoDownloadResult{"香港 01": {at: sampleAt, speed: 1}}
	h.s.mu.Unlock()

	beforeLogs := len(h.s.AppLogs())
	h.s.autoCheck("自动选择", r, cfg, true)
	if downloads.Load() != 0 {
		t.Fatalf("命中共享下载冷却不应新增下载，实际 %d 次", downloads.Load())
	}
	for _, entry := range h.s.AppLogs()[beforeLogs:] {
		if entry.Level == "warning" && strings.Contains(entry.Payload, "自动切换检测未完成") {
			t.Fatalf("共享下载冷却让出不应写 Warning 日志：%s", entry.Payload)
		}
	}
	h.s.mu.RLock()
	lastDL := r.lastDownload
	status := r.status
	errPending := r.errorPending
	cd := r.cooldown
	h.s.mu.RUnlock()
	if !lastDL.Equal(sampleAt) {
		t.Fatalf("冷却让出应沿用原样本时间记账：got=%v want=%v", lastDL, sampleAt)
	}
	if status != "下载检测冷却中" || errPending || time.Until(cd) < 10*time.Second {
		t.Fatalf("冷却让出状态/重试异常：status=%q errPending=%v cd=%v", status, errPending, time.Until(cd))
	}

	// 真实下载源 503 错误仍须写 Warning。
	h2, cfg2, r2 := autoHarness(t, func(_ *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/file" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(204)
	})
	before2 := len(h2.s.AppLogs())
	h2.s.autoCheck("自动选择", r2, cfg2, true)
	foundWarn := false
	for _, entry := range h2.s.AppLogs()[before2:] {
		if entry.Level == "warning" && strings.Contains(entry.Payload, "自动切换检测未完成") {
			foundWarn = true
			break
		}
	}
	if !foundWarn {
		t.Fatal("真实下载源故障应继续写入 Warning 日志")
	}
}

// 守门（第 3 轮 AS-002 + AS-010）：验证派发触发源保留，带宽重试派发后恢复不误探测，同帧低速+日志不丢真实日志。
func TestAutoSwitchDispatchSourceAndCoincidentLog(t *testing.T) {
	t.Run("AS-002_download=false带宽重试派发后高速恢复不误探测", func(t *testing.T) {
		var hits atomic.Int32
		h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			autoFailConnection(w)
		})
		now := time.Now()
		h.s.mu.Lock()
		r.lastDownload = now
		r.retryReason = "下载速度持续低于阈值"
		r.retryProbeNode = "香港 01"
		r.lowSince = now.Add(-30 * time.Second)
		dispatch := autoCheckDispatch{
			probeNode:      "香港 01",
			low:            false,
			retryReason:    r.retryReason,
			retryProbeNode: r.retryProbeNode,
			lowGen:         r.lowGen,
			logSeq:         r.logSeq,
		}
		// 派发后、任务取锁前收到高速帧：observe 递增 lowGen 并清空 retryReason。
		fast := []model.Connection{{Download: 4096, DownSpeed: int64(cfg.LowSpeedKiB)*1024 + 1024, Chains: []string{"自动选择", "香港 01"}}}
		h.s.autoObserveLocked(now, fast)
		h.s.mu.Unlock()

		h.s.autoCheckWith("自动选择", r, cfg, dispatch)
		if hits.Load() != 0 {
			t.Fatalf("已恢复的带宽重试不应再发起任何探测，实际请求 %d 次", hits.Load())
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"].Now
		h.ctrl.mu.Unlock()
		if got != "香港 01" {
			t.Fatalf("已恢复的带宽重试不应切节点：当前=%q", got)
		}
	})

	t.Run("AS-010_同帧双触发后高速恢复仍保留真实拨号日志确认", func(t *testing.T) {
		var primaryHits, downloads atomic.Int32
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if req.URL.Path == "/file" {
				downloads.Add(1)
			}
			if node == "香港 01" {
				if req.URL.Path == "/primary" {
					primaryHits.Add(1)
				}
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})
		now := time.Now()
		h.s.mu.Lock()
		r.lowSince = now.Add(-30 * time.Second)
		r.logPending = true
		r.errorPending = true
		r.logSeq = 1
		dispatch := autoCheckDispatch{
			probeNode: "香港 01",
			low:       true,
			fromLog:   true,
			lowGen:    r.lowGen,
			logSeq:    r.logSeq,
		}
		// 派发后、入锁前业务恢复高速。
		fast := []model.Connection{{Download: 4096, DownSpeed: int64(cfg.LowSpeedKiB)*1024 + 1024, Chains: []string{"自动选择", "香港 01"}}}
		h.s.autoObserveLocked(now, fast)
		h.s.mu.Unlock()

		h.s.autoCheckWith("自动选择", r, cfg, dispatch)
		if primaryHits.Load() == 0 {
			t.Fatal("同帧双触发后业务恢复高速不应吞掉真实拨号日志，必须进入连接确认")
		}
		if downloads.Load() != 0 {
			t.Fatalf("同帧双触发在业务恢复后应关闭下载分支，实际下载 %d 次", downloads.Load())
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"].Now
		h.ctrl.mu.Unlock()
		if got != "东京 03" {
			t.Fatalf("真实拨号失败确认后应切到健康候选：当前=%q", got)
		}
	})

	t.Run("AS-010_同帧双触发确认遇忙后恢复日志待办", func(t *testing.T) {
		h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
		now := time.Now()
		h.s.mu.Lock()
		r.lowSince = now.Add(-30 * time.Second)
		r.logSeq = 1
		dispatch := autoCheckDispatch{
			probeNode: "香港 01",
			low:       true,
			fromLog:   true,
			lowGen:    r.lowGen,
			logSeq:    r.logSeq,
		}
		h.s.mu.Unlock()

		h.s.probeExitMu.Lock()
		h.s.autoCheckWith("自动选择", r, cfg, dispatch)
		h.s.probeExitMu.Unlock()

		h.s.mu.RLock()
		errPending := r.errorPending
		logPending := r.logPending
		h.s.mu.RUnlock()
		if !errPending || !logPending {
			t.Fatalf("同帧双触发确认遇忙后必须恢复日志待办：errorPending=%v logPending=%v", errPending, logPending)
		}
	})
}

// 守门（第 3 轮 AS-012）：末次下载采样途中窗口失效，不写共享缓存、不占本组配额、不清除撤销后新建的低速窗口。
func TestAutoSwitchLastDownloadSampleStaleDoesNotPolluteQuotaOrWindow(t *testing.T) {
	var injected atomic.Bool
	var newWindowStart time.Time
	var h *harness
	var cfg model.AutoSwitchSettings
	var r *autoSwitchRun
	h, cfg, r = autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/file" && injected.CompareAndSwap(false, true) {
			now := time.Now()
			newWindowStart = now.Add(2 * time.Second)
			fast := []model.Connection{{Download: 4096, DownSpeed: int64(cfg.LowSpeedKiB)*1024 + 1024, Chains: []string{"自动选择", "香港 01"}}}
			slow := []model.Connection{{Download: 4096, DownSpeed: 100, Chains: []string{"自动选择", "香港 01"}}}
			h.s.mu.Lock()
			h.s.autoObserveLocked(now, fast)
			h.s.autoObserveLocked(newWindowStart, slow)
			h.s.mu.Unlock()
			_, _ = w.Write(make([]byte, autoDownloadBytes))
			return
		}
		w.WriteHeader(204)
	})
	now := time.Now()
	h.s.mu.Lock()
	r.lowSince = now.Add(-30 * time.Second)
	r.cooldown = now.Add(-time.Second)
	origCD := r.cooldown
	h.s.mu.Unlock()

	h.s.autoCheck("自动选择", r, cfg, true)

	h.s.mu.RLock()
	_, cached := h.s.autoDownloads["香港 01"]
	lastDL := r.lastDownload
	lowSince := r.lowSince
	cd := r.cooldown
	status := r.status
	h.s.mu.RUnlock()
	if cached {
		t.Fatal("末次采样途中窗口失效不应写入共享下载缓存")
	}
	if !lastDL.IsZero() {
		t.Fatalf("末次采样途中窗口失效不应占用本组下载配额：lastDownload=%v", lastDL)
	}
	if !lowSince.Equal(newWindowStart) {
		t.Fatalf("末次采样途中窗口失效不应清除新建的低速窗口：got=%v want=%v", lowSince, newWindowStart)
	}
	if !cd.Equal(origCD) || status != "监测中" {
		t.Fatalf("末次采样途中窗口失效不应追加完整冷却或错误状态：cdChanged=%v status=%q", !cd.Equal(origCD), status)
	}
}

// 守门（第 3 轮 AS-013）：无故障重试时子组换点，外组清空旧节点健康下载配额，同时保留旧节点共享缓存。
func TestAutoSwitchSubgroupChangeResetsHealthyDownloadQuota(t *testing.T) {
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	raw := map[string]controller.Proxy{
		"外组":       {Name: "外组", Type: "Selector", Now: "子组", All: []string{"子组", "东京 03"}},
		"子组":       {Name: "子组", Type: "Selector", Now: "香港 01", All: []string{"香港 01", "新加坡 04"}},
		"香港 01":    {Name: "香港 01", Type: "Shadowsocks"},
		"东京 03":    {Name: "东京 03", Type: "Shadowsocks"},
		"新加坡 04":   {Name: "新加坡 04", Type: "Shadowsocks"},
		probeGroup: {Name: probeGroup, Type: "Selector", Now: "香港 01", All: []string{"香港 01", "东京 03", "新加坡 04"}},
	}
	h.ctrl.mu.Lock()
	h.ctrl.proxies = raw
	h.ctrl.mu.Unlock()
	cfg.Groups = []string{"外组"}
	now := time.Now()
	h.s.mu.Lock()
	h.s.state.settings.AutoSwitch = cfg
	h.s.state.proxies = buildSnapshot(raw, nil, "外组")
	h.s.autoDownloads = map[string]autoDownloadResult{"香港 01": {at: now, speed: int64(cfg.LowSpeedKiB)*1024 + 1024}}
	h.s.autoRuns = map[string]*autoSwitchRun{
		"外组": {
			node:                  "子组",
			lastDownload:          now,
			lastDownloadProbeNode: "香港 01",
		},
	}
	h.s.mu.Unlock()

	// 用户将子组切到新加坡 04（外组仍指向子组，无 retryReason）。
	if err := h.s.SelectProxy("子组", "新加坡 04"); err != nil {
		t.Fatalf("子组切换失败：%v", err)
	}
	h.s.mu.Lock()
	h.s.autoObserveLocked(now.Add(time.Second), nil)
	rOuter := h.s.autoRuns["外组"]
	lastDL := rOuter.lastDownload
	dlNode := rOuter.lastDownloadProbeNode
	_, oldCached := h.s.autoDownloads["香港 01"]
	h.s.mu.Unlock()

	if !lastDL.IsZero() || dlNode != "" {
		t.Fatalf("子组换点后外组应清空旧节点下载配额：lastDownload=%v node=%q", lastDL, dlNode)
	}
	if !oldCached {
		t.Fatal("子组换点不应清除旧节点在共享下载缓存中的有效样本")
	}
}

// 守门（第 3 轮 Q3-02）：并发代理刷新乱序返回时，较早发起的旧响应不得回退已落地的新成员。
func TestAutoSwitchOutOfOrderProxyRefreshDoesNotRollback(t *testing.T) {
	h, _, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	r1Entered := make(chan struct{})
	r1Release := make(chan struct{})
	var callNum atomic.Int32
	h.s.d.ctrl = &autoCtrlHook{
		fakeCtrl: h.ctrl,
		onProxies: func() (map[string]controller.Proxy, error) {
			n := callNum.Add(1)
			out, err := h.ctrl.Proxies(context.Background())
			if err != nil {
				return nil, err
			}
			g := out["自动选择"]
			if n == 1 {
				g.Now = "香港 01" // 较早发起的刷新携带旧成员 A
				out["自动选择"] = g
				close(r1Entered)
				<-r1Release
			} else {
				g.Now = "东京 03" // 较晚发起的刷新携带新成员 B
				out["自动选择"] = g
			}
			return out, nil
		},
	}

	r1Done := make(chan struct{})
	go func() {
		defer close(r1Done)
		h.s.refreshProxiesCtx(nil)
	}()
	<-r1Entered

	// R2 晚于 R1 发起但先成功落地为东京 03。
	if !h.s.refreshProxiesCtx(nil) {
		t.Fatal("预期 R2 刷新成功")
	}
	// 放行 R1 乱序返回，不得把快照回退为香港 01。
	close(r1Release)
	<-r1Done

	var curNow string
	for _, g := range h.s.Proxies().Groups {
		if g.Name == "自动选择" {
			curNow = g.Now
			break
		}
	}
	if curNow != "东京 03" {
		t.Fatalf("乱序旧刷新响应不得回退已落地的新成员：当前=%q", curNow)
	}
}

// 守门（第 3 轮 AS-008 补充）：unfixPending 期间刷新持续失败，冷却到期后必须清理标记、合并发一次 TopicProxies 并恢复观察与日志监听。
func TestAutoSwitchUnfixPendingExpiresAndResumesObservation(t *testing.T) {
	h, _, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	var emits atomic.Int32
	unsub := h.s.OnChange(func(tp Topic) {
		if tp == TopicProxies {
			emits.Add(1)
		}
	})
	defer unsub()

	h.s.d.ctrl = &autoCtrlHook{
		fakeCtrl:  h.ctrl,
		onProxies: func() (map[string]controller.Proxy, error) { return nil, errors.New("refresh failed") },
	}
	now := time.Now()
	h.s.d.now = func() time.Time { return now }
	if err := h.s.UnfixProxy("自动选择"); err != nil {
		t.Fatalf("UnfixProxy 失败：%v", err)
	}
	time.Sleep(80 * time.Millisecond)
	emits.Store(0)

	// 冷却未到期：继续跳过普通连接帧，不发 TopicProxies。
	h.s.d.now = func() time.Time { return now.Add(10 * time.Second) }
	h.s.onConnections(controller.Connections{})
	time.Sleep(80 * time.Millisecond)
	h.s.mu.RLock()
	stillPending := h.s.autoRuns["自动选择"].unfixPending
	h.s.mu.RUnlock()
	if !stillPending || emits.Load() != 0 {
		t.Fatalf("冷却未到期应保持待回填且不发事件：pending=%v emits=%d", stillPending, emits.Load())
	}

	// 冷却到期：清除待回填、恢复监测中、合并发一次 TopicProxies，且后续帧不重复发。
	h.s.d.now = func() time.Time { return now.Add(65 * time.Second) }
	h.s.onConnections(controller.Connections{})
	time.Sleep(80 * time.Millisecond)
	if emits.Load() != 1 {
		t.Fatalf("冷却到期应合并发一次 TopicProxies，实际 %d 次", emits.Load())
	}
	h.s.mu.Lock()
	r := h.s.autoRuns["自动选择"]
	pendingAfter := r.unfixPending
	statusAfter := r.status
	// 验证日志监听已恢复正常（不再被 unfixPending 吞掉）。
	h.s.autoLogLocked("warning", autoDialFailure)
	logAccepted := r.errorPending && r.logPending
	h.s.mu.Unlock()
	if pendingAfter || statusAfter != "监测中" || !logAccepted {
		t.Fatalf("冷却到期后应结束待回填并恢复观察与日志监听：pending=%v status=%q logAccepted=%v", pendingAfter, statusAfter, logAccepted)
	}

	// 后续连接帧不重复发 TopicProxies（清除刚注入的日志避免后台派发发事件）。
	h.s.mu.Lock()
	r.errorPending = false
	r.logPending = false
	h.s.mu.Unlock()
	h.s.d.now = func() time.Time { return now.Add(66 * time.Second) }
	h.s.onConnections(controller.Connections{})
	time.Sleep(80 * time.Millisecond)
	if emits.Load() != 1 {
		t.Fatalf("冷却到期后的后续帧不应重复发 TopicProxies，实际 %d 次", emits.Load())
	}
}

// 守门（第 4 轮 AS-010）：高速帧清理旧非带宽重试原因时，必须保留独立到达的拨号失败日志待办。
func TestAutoSwitchHighSpeedPreservesLogPending(t *testing.T) {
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
	now := time.Now()
	h.s.mu.Lock()
	r.busy = false
	r.retryReason = "响应延迟持续超过阈值"
	r.retryProbeNode = "香港 01"
	r.errorPending = true
	r.logPending = true
	r.cooldown = now.Add(30 * time.Second)
	fast := []model.Connection{{Download: 4096, DownSpeed: int64(cfg.LowSpeedKiB)*1024 + 1024, Chains: []string{"自动选择", "香港 01"}}}
	h.s.autoObserveLocked(now, fast)
	reasonAfter := r.retryReason
	errPendingAfter := r.errorPending
	logPendingAfter := r.logPending
	h.s.mu.Unlock()

	if reasonAfter != "" || !errPendingAfter || !logPendingAfter {
		t.Fatalf("高速帧应清旧重试原因但保留独立日志待办：reason=%q errorPending=%v logPending=%v", reasonAfter, errPendingAfter, logPendingAfter)
	}

	// 冷却结束后即便业务空闲，保留的日志待办仍必须触发连接确认并切走故障节点。
	h.s.mu.Lock()
	h.s.autoObserveLocked(now.Add(35*time.Second), nil)
	h.s.mu.Unlock()
	h.s.wg.Wait()

	h.ctrl.mu.Lock()
	got := h.ctrl.proxies["自动选择"].Now
	h.ctrl.mu.Unlock()
	if got != "东京 03" {
		t.Fatalf("保留的日志待办在冷却后应触发切换：当前=%q", got)
	}
}

// 守门（第 4 轮 AS-012）：低速窗口在下载途中已失效后即使测试源返回 503，也应按撤销收尾，不写 Warning、不清除新窗口、不追加冷却。
func TestAutoSwitchStaleDownloadErrorDoesNotResetNewWindow(t *testing.T) {
	var injected atomic.Bool
	var newWindowStart time.Time
	var h *harness
	var cfg model.AutoSwitchSettings
	var r *autoSwitchRun
	h, cfg, r = autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/file" && injected.CompareAndSwap(false, true) {
			now := time.Now()
			newWindowStart = now.Add(2 * time.Second)
			fast := []model.Connection{{Download: 4096, DownSpeed: int64(cfg.LowSpeedKiB)*1024 + 1024, Chains: []string{"自动选择", "香港 01"}}}
			slow := []model.Connection{{Download: 4096, DownSpeed: 100, Chains: []string{"自动选择", "香港 01"}}}
			h.s.mu.Lock()
			h.s.autoObserveLocked(now, fast)
			h.s.autoObserveLocked(newWindowStart, slow)
			h.s.mu.Unlock()
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(204)
	})
	now := time.Now()
	h.s.mu.Lock()
	r.lowSince = now.Add(-30 * time.Second)
	r.cooldown = now.Add(-time.Second)
	origCD := r.cooldown
	h.s.mu.Unlock()

	beforeLogs := len(h.s.AppLogs())
	h.s.autoCheck("自动选择", r, cfg, true)

	for _, entry := range h.s.AppLogs()[beforeLogs:] {
		if entry.Level == "warning" && strings.Contains(entry.Payload, "自动切换检测未完成") {
			t.Fatalf("失效窗口的下载错误不应写 Warning 日志：%s", entry.Payload)
		}
	}
	h.s.mu.RLock()
	_, cached := h.s.autoDownloads["香港 01"]
	lowSince := r.lowSince
	cd := r.cooldown
	status := r.status
	h.s.mu.RUnlock()
	if cached {
		t.Fatal("失效窗口的下载错误不应写入共享缓存")
	}
	if !lowSince.Equal(newWindowStart) {
		t.Fatalf("失效窗口的下载错误不应清除新建低速窗口：got=%v want=%v", lowSince, newWindowStart)
	}
	if !cd.Equal(origCD) || status != "监测中" {
		t.Fatalf("失效窗口的下载错误不应追加完整冷却或报错状态：cdChanged=%v status=%q", !cd.Equal(origCD), status)
	}
}

// 守门（第 4 轮 AS-014）：多个分组针对同一实际节点并发进入下载轮次时，后者按忙退让不重复耗流，结束后直接复用缓存。
func TestAutoSwitchConcurrentSameNodeDownloadSerialized(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var fileHits atomic.Int32
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/file" {
			fileHits.Add(1)
			close(entered)
			<-release
			_, _ = w.Write(make([]byte, autoDownloadBytes))
			return
		}
		w.WriteHeader(204)
	})
	cfg.DownloadCount = 1

	done1 := make(chan error, 1)
	go func() {
		_, err := h.s.autoDownload(h.s.rootCtx, "香港 01", cfg)
		done1 <- err
	}()
	<-entered

	// 第二组在第一组下载在飞期间尝试对同一节点下载：必须立即返回 errAutoProbeBusy。
	if _, err := h.s.autoDownload(h.s.rootCtx, "香港 01", cfg); !errors.Is(err, errAutoProbeBusy) {
		t.Fatalf("同节点已有在飞下载时应返回 errAutoProbeBusy，实际：%v", err)
	}
	close(release)
	if err := <-done1; err != nil {
		t.Fatalf("首轮下载失败：%v", err)
	}
	if fileHits.Load() != 1 {
		t.Fatalf("同节点并发下载只应发起 1 次真实下载，实际 %d 次", fileHits.Load())
	}

	// 首轮完成后，第二组在 30 秒内再次调用直接复用缓存，不新增下载。
	if _, err := h.s.autoDownload(h.s.rootCtx, "香港 01", cfg); err != nil {
		t.Fatalf("复用缓存失败：%v", err)
	}
	if fileHits.Load() != 1 {
		t.Fatalf("缓存复用期间不应新增下载，实际 %d 次", fileHits.Load())
	}
}

// 守门（第 4 轮 AS-015）：主测速地址与备用确认地址相同时，主请求失败不得计为双独立来源节点故障。
func TestAutoSwitchSamePrimaryAndConfirmURLNotNodeFault(t *testing.T) {
	h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) {
		autoFailConnection(w)
	})
	h.s.mu.Lock()
	cfg.ConfirmURL = h.s.state.settings.DelayURL
	h.s.state.settings.AutoSwitch = cfg
	h.s.mu.Unlock()

	if _, err := h.s.autoResponse(h.s.rootCtx, "香港 01", cfg); err == nil || !strings.Contains(err.Error(), "相同") {
		t.Fatalf("主备地址相同时应返回明确的非节点故障错误，实际：%v", err)
	}
	h.s.autoCheck("自动选择", r, cfg, false)
	h.ctrl.mu.Lock()
	got := h.ctrl.proxies["自动选择"].Now
	h.ctrl.mu.Unlock()
	if got != "香港 01" {
		t.Fatalf("主备地址相同时不应触发节点切换：当前=%q", got)
	}
}

// 守门（第 4 轮 AS-017）：网络变化或唤醒重置自动切换运行记录时，仅在原有记录存在时发一次 TopicProxies 刷新远端缓存。
func TestAutoSwitchRecheckResetEmitsProxiesOnce(t *testing.T) {
	h, _, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	var emits atomic.Int32
	unsub := h.s.OnChange(func(tp Topic) {
		if tp == TopicProxies {
			emits.Add(1)
		}
	})
	defer unsub()

	// 设为非运行态以避免 recheckWith 触发核心重启干扰，聚焦验证 resetAutoLocked 的事件发出。
	h.s.mu.Lock()
	h.s.state.st.Core = model.CoreStopped
	h.s.autoRuns = map[string]*autoSwitchRun{"自动选择": {node: "香港 01", status: "手动操作后冷却中"}}
	h.s.mu.Unlock()

	h.s.recheckWith(model.NetInfo{}, nil, true, false, nil)
	time.Sleep(80 * time.Millisecond)
	if emits.Load() != 1 {
		t.Fatalf("网络变化清空运行记录后应发一次 TopicProxies，实际 %d 次", emits.Load())
	}

	// 再次网络变化时已无运行记录，不应重复发 TopicProxies。
	h.s.recheckWith(model.NetInfo{}, nil, true, false, nil)
	time.Sleep(80 * time.Millisecond)
	if emits.Load() != 1 {
		t.Fatalf("无运行记录时重置不应重复发 TopicProxies，实际 %d 次", emits.Load())
	}
}

// 守门（第 5 轮 AS-014）：跨代重置后，旧下载轮次收尾不得误删新一轮同节点占位，也不得写回旧缓存。
func TestAutoSwitchDownloadResetDoesNotClearNewEpochToken(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/file" {
			close(entered)
			<-release
			_, _ = w.Write(make([]byte, autoDownloadBytes))
			return
		}
		w.WriteHeader(204)
	})
	cfg.DownloadCount = 1

	done := make(chan error, 1)
	go func() {
		_, err := h.s.autoDownload(h.s.rootCtx, "香港 01", cfg)
		done <- err
	}()
	<-entered

	// 旧下载在飞期间发生重置并登记新一轮同节点占位。
	h.s.mu.Lock()
	h.s.resetAutoRunsLocked()
	h.s.autoDownloadSeq++
	newToken := h.s.autoDownloadSeq
	h.s.autoDownloading = map[string]uint64{"香港 01": newToken}
	h.s.mu.Unlock()

	close(release)
	<-done

	h.s.mu.RLock()
	gotToken := h.s.autoDownloading["香港 01"]
	_, cached := h.s.autoDownloads["香港 01"]
	h.s.mu.RUnlock()
	if gotToken != newToken {
		t.Fatalf("跨代重置后旧下载收尾不得删除新代占位：got=%d want=%d", gotToken, newToken)
	}
	if cached {
		t.Fatal("跨代重置后旧下载结果不得写回新代共享缓存")
	}
}

// 守门（第 5 轮 AS-018）：子组实际节点切换时，外组立即中断低速窗口并递增 lowGen，阻断旧带宽窗口延续。
func TestAutoSwitchSubgroupChangeResetsLowWindow(t *testing.T) {
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	raw := map[string]controller.Proxy{
		"外组":       {Name: "外组", Type: "Selector", Now: "子组", All: []string{"子组", "东京 03"}},
		"子组":       {Name: "子组", Type: "Selector", Now: "香港 01", All: []string{"香港 01", "新加坡 04"}},
		"香港 01":    {Name: "香港 01", Type: "Shadowsocks"},
		"东京 03":    {Name: "东京 03", Type: "Shadowsocks"},
		"新加坡 04":   {Name: "新加坡 04", Type: "Shadowsocks"},
		probeGroup: {Name: probeGroup, Type: "Selector", Now: "香港 01", All: []string{"香港 01", "东京 03", "新加坡 04"}},
	}
	h.ctrl.mu.Lock()
	h.ctrl.proxies = raw
	h.ctrl.mu.Unlock()
	cfg.Groups = []string{"外组"}
	now := time.Now()
	h.s.mu.Lock()
	h.s.state.settings.AutoSwitch = cfg
	h.s.state.proxies = buildSnapshot(raw, nil, "外组")
	r := &autoSwitchRun{node: "子组", probeNode: "香港 01", lowSince: now.Add(-15 * time.Second), lastSample: now.Add(-time.Second)}
	h.s.autoRuns = map[string]*autoSwitchRun{"外组": r}
	lowGenBefore := r.lowGen
	h.s.mu.Unlock()

	// 用户将子组切到新加坡 04，随后收到空连接帧或旧连接帧时应立即断窗并递代。
	if err := h.s.SelectProxy("子组", "新加坡 04"); err != nil {
		t.Fatalf("子组切换失败：%v", err)
	}
	h.s.mu.Lock()
	h.s.autoObserveLocked(now, []model.Connection{{Chains: []string{"外组", "子组", "香港 01"}, Download: 4096, DownSpeed: 100}})
	lowSinceAfter := r.lowSince
	lowGenAfter := r.lowGen
	probeAfter := r.probeNode
	h.s.mu.Unlock()

	if !lowSinceAfter.IsZero() || lowGenAfter <= lowGenBefore || probeAfter != "新加坡 04" {
		t.Fatalf("子组换点后外组应中断低速窗口并递代：lowSince=%v lowGen=%d->%d probe=%q", lowSinceAfter, lowGenBefore, lowGenAfter, probeAfter)
	}
}

// 守门（第 5 轮 AS-019）：外组选择子组且子组当前实际节点也在外组候选列表中时，不得把当前实际节点当作备用节点固定。
func TestAutoSwitchSkipsCurrentResolvedProbeNodeAsCandidate(t *testing.T) {
	var confirmDone atomic.Bool
	h, cfg, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
		h.ctrl.mu.Lock()
		node := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		// 确认阶段让香港 01 失败一次后立刻恢复，若未跳过 probeNode 就会把外组固定到香港 01。
		if node == "香港 01" && !confirmDone.Load() {
			autoFailConnection(w)
			return
		}
		if node == "东京 03" {
			autoFailConnection(w)
			return
		}
		w.WriteHeader(204)
	})
	raw := map[string]controller.Proxy{
		"外组":       {Name: "外组", Type: "Selector", Now: "子组", All: []string{"子组", "香港 01", "东京 03"}},
		"子组":       {Name: "子组", Type: "Selector", Now: "香港 01", All: []string{"香港 01"}},
		"香港 01":    {Name: "香港 01", Type: "Shadowsocks"},
		"东京 03":    {Name: "东京 03", Type: "Shadowsocks"},
		probeGroup: {Name: probeGroup, Type: "Selector", Now: "香港 01", All: []string{"香港 01", "东京 03"}},
	}
	h.ctrl.mu.Lock()
	h.ctrl.proxies = raw
	h.ctrl.mu.Unlock()
	cfg.Groups = []string{"外组"}
	r := &autoSwitchRun{node: "子组", busy: true, retryReason: "多个测试地址连续连接失败", retryProbeNode: "香港 01"}
	h.s.mu.Lock()
	h.s.state.settings.AutoSwitch = cfg
	h.s.state.proxies = buildSnapshot(raw, nil, "外组")
	h.s.autoRuns = map[string]*autoSwitchRun{"外组": r}
	h.s.mu.Unlock()
	confirmDone.Store(true)

	h.s.autoCheck("外组", r, cfg, false)
	h.ctrl.mu.Lock()
	got := h.ctrl.proxies["外组"].Now
	h.ctrl.mu.Unlock()
	if got != "子组" {
		t.Fatalf("外组不应把当前子组实际节点香港 01 当作备用节点固定：当前=%q", got)
	}
}

// 守门（第 5 轮 AS-020）：仅修改主测速地址 DelayURL 时，也必须重置旧自动切换运行记录与旧故障原因。
func TestAutoSwitchDelayURLChangeResetsRuns(t *testing.T) {
	h, _, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	var cancelled atomic.Bool
	h.s.mu.Lock()
	old := copySettings(h.s.state.settings)
	r.cancel = func() { cancelled.Store(true) }
	r.retryReason = "多个测试地址连续连接失败"
	h.s.mu.Unlock()

	next := copySettings(old)
	next.DelayURL = "https://example.org/generate_204"
	if err := h.s.storeSettings(old, next, true); err != nil {
		t.Fatalf("保存 DelayURL 失败：%v", err)
	}
	if !cancelled.Load() {
		t.Fatal("修改 DelayURL 后应取消在飞自动切换任务")
	}
	h.s.mu.RLock()
	empty := len(h.s.autoRuns) == 0
	h.s.mu.RUnlock()
	if !empty {
		t.Fatal("修改 DelayURL 后应清空旧 autoRuns")
	}
}

// 守门（第 5 轮 AS-021）：带宽轮次中途窗口恢复时，控制器真实错误与非带宽候选全败收尾仍须保留错误文案与正常冷却。
func TestAutoSwitchDeferPreservesRealErrorsWhenBandwidthRecovers(t *testing.T) {
	t.Run("控制器真实错误保留错误文案与完整冷却", func(t *testing.T) {
		h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
		now := time.Now()
		h.s.mu.Lock()
		r.lowSince = now.Add(-30 * time.Second)
		r.cooldown = now.Add(-time.Second)
		h.s.mu.Unlock()

		// 控制器 Version 报错前先注入业务高速恢复，递增 lowGen。
		h.s.d.ctrl = &autoCtrlHook{
			fakeCtrl: h.ctrl,
			onVersion: func() error {
				fast := []model.Connection{{Download: 4096, DownSpeed: int64(cfg.LowSpeedKiB)*1024 + 1024, Chains: []string{"自动选择", "香港 01"}}}
				h.s.mu.Lock()
				h.s.autoObserveLocked(now, fast)
				h.s.mu.Unlock()
				return errors.New("ctrl down")
			},
		}
		h.s.autoCheck("自动选择", r, cfg, true)

		h.s.mu.RLock()
		status := r.status
		cd := r.cooldown
		h.s.mu.RUnlock()
		if !strings.Contains(status, "ctrl down") {
			t.Fatalf("控制器真实错误应保留错误文案，实际：%q", status)
		}
		if time.Until(cd) < 10*time.Second {
			t.Fatalf("控制器真实错误应追加完整冷却，实际剩余：%v", time.Until(cd))
		}
	})

	t.Run("非带宽失败候选全败保留收尾文案与完整冷却", func(t *testing.T) {
		var injected atomic.Bool
		var h *harness
		var cfg model.AutoSwitchSettings
		var r *autoSwitchRun
		h, cfg, r = autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "东京 03" && injected.CompareAndSwap(false, true) {
				fast := []model.Connection{{Download: 4096, DownSpeed: int64(cfg.LowSpeedKiB)*1024 + 1024, Chains: []string{"自动选择", "香港 01"}}}
				h.s.mu.Lock()
				h.s.autoObserveLocked(time.Now(), fast)
				h.s.mu.Unlock()
			}
			autoFailConnection(w)
		})
		now := time.Now()
		h.s.mu.Lock()
		r.lowSince = now.Add(-30 * time.Second)
		r.cooldown = now.Add(-time.Second)
		h.s.mu.Unlock()

		h.s.autoCheck("自动选择", r, cfg, true)

		h.s.mu.RLock()
		status := r.status
		cd := r.cooldown
		h.s.mu.RUnlock()
		if !strings.Contains(status, "没有检测通过的备用节点") {
			t.Fatalf("非带宽原因候选全败应保留收尾文案，实际：%q", status)
		}
		if time.Until(cd) < 10*time.Second {
			t.Fatalf("非带宽原因候选全败应追加完整冷却，实际剩余：%v", time.Until(cd))
		}
	})
}

const autoDialFailure = "[TCP] dial 自动选择 192.168.1.23:5001 --> example.com:443 error: timeout"

// 日志只归属目标组及其当前选中的子组。备用组、同前缀的组和直指节点均不能反推归属。
func TestAutoSwitchDialRoute(t *testing.T) {
	const tail = " 192.168.1.23:5001 --> example.com:443 error: timeout"
	for _, tc := range []struct{ level, line, now, want string }{
		{"warning", "[TCP] dial GLOBAL" + tail, "香港 01", "香港 组"},
		{"error", "[UDP] dial 外层 (match DomainSuffix/example.com)" + tail, "香港 01", "香港 组"},
		{"warning", "[TCP] dial 香港 组" + tail, "香港 01", "香港 组"},
		{"warning", "[TCP] dial 香港" + tail, "香港 01", "香港"},
		{"warning", "[TCP] dial 香港 01" + tail, "香港 01", ""},
		{"warning", "[TCP] dial 香港 01 (match Match/)" + tail, "香港 01", ""},
		{"warning", "[TCP] dial 香港 01(专线) (match Match/) 127.0.0.1:5000(browser.exe) --> example.com:443 error: timeout", "香港 01", ""},
		{"warning", "[TCP] dial 香港 01(专线) [::1]:5000(示例 程序) --> example.com:443 error: timeout", "香港 01", ""},
		{"error", "[UDP] dial 香港 组(专线) [::1]:5000(示例 程序) --> example.com:53 error: timeout", "香港 01", "香港 组(专线)"},
		{"warning", "[UDP] dial 香港 组 [::1]:1234(示例 程序) --> example.com:53 error: timeout", "香港 01", "香港 组"},
		{"warning", "[TCP] dial 香港 组外" + tail, "香港 01", ""},
		{"warning", "[TCP] dial 外层" + tail, "丢失", ""},
		{"warning", "[TCP] dial 外层" + tail, "GLOBAL", ""},
		{"warning", "[TCP] dial 外层" + tail, "", ""},
		{"info", "[TCP] dial GLOBAL" + tail, "香港 01", ""},
		{"warning", "[TCP] dial 香港 组 192.168.1.23:5001 --> example.com:443", "香港 01", ""},
		{"error", "using 香港 组[香港 01] dial tcp timeout", "香港 01", ""},
	} {
		s := &Service{}
		s.state.st.Core = model.CoreRunning
		s.state.settings.AutoSwitch.Groups = []string{"香港", "香港 组", "香港 组(专线)"}
		s.state.proxies = model.ProxySnapshot{Groups: []model.ProxyGroup{
			{Name: "GLOBAL", Now: "外层"}, {Name: "外层", Now: "香港 组", All: []string{"香港", "香港 组"}},
			{Name: "香港", Now: "香港 01"}, {Name: "香港 组", Now: tc.now},
			{Name: "香港 组(专线)", Now: tc.now},
		}, Proxies: map[string]model.Proxy{"香港 01": {Name: "香港 01"}, "香港 01(专线)": {Name: "香港 01(专线)"}}}
		for _, g := range s.state.proxies.Groups {
			s.state.proxies.Proxies[g.Name] = model.Proxy{Name: g.Name, Type: "Selector"}
		}
		s.autoLogLocked(tc.level, tc.line)
		r := s.autoRuns[tc.want]
		if tc.want == "" && len(s.autoRuns) != 0 || tc.want != "" && (len(s.autoRuns) != 1 || r == nil || !r.logPending || !r.errorPending || r.logSeq != 1) {
			t.Errorf("日志 %q，当前成员 %q，应只触发 %q，实际 %v", tc.line, tc.now, tc.want, s.autoRuns)
		}
	}
}

func TestAutoSwitchDialGuards(t *testing.T) {
	h, _, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	r.commitTarget = "东京 03"
	h.s.autoLogLocked("warning", autoDialFailure)
	r.commitTarget = ""
	r.unfixPending = true
	h.s.autoLogLocked("warning", autoDialFailure)
	r.unfixPending = false
	r.node = "东京 03"
	h.s.autoLogLocked("warning", autoDialFailure)
	r.node = "香港 01"
	h.s.state.settings.Mode = model.ModeDirect
	h.s.autoLogLocked("warning", autoDialFailure)
	if r.logSeq != 0 {
		t.Fatal("提交、回填、换点或直连期间不应接收日志")
	}
}

// 父子组同时启用时各排队一次，复用同一个实际节点的健康下载样本。
func TestAutoSwitchDialNestedDownload(t *testing.T) {
	var downloads atomic.Int32
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/file" {
			downloads.Add(1)
			_, _ = w.Write(make([]byte, autoDownloadBytes))
			return
		}
		w.WriteHeader(204)
	})
	cfg.Groups = []string{"节点选择", "自动选择"}
	cfg.LowSpeedKiB = 1
	g := h.ctrl.proxies["节点选择"]
	g.Now = "自动选择"
	h.ctrl.proxies[g.Name] = g
	h.s.state.proxies = buildSnapshot(h.ctrl.proxies, h.s.state.testing, "")
	h.s.state.settings.AutoSwitch = cfg
	h.s.autoLogLocked("warning", "[TCP] dial 节点选择 (match Match/) 127.0.0.1:5000 --> example.com:443 error: timeout")
	for _, group := range cfg.Groups {
		r := h.s.autoRuns[group]
		if r == nil || r.logSeq != 1 || !r.logPending {
			t.Fatalf("%s 未收到唯一一次日志", group)
		}
		r.busy = true
		r.logPending, r.errorPending = false, false
		h.s.autoCheckWith(group, r, cfg, autoCheckDispatch{probeNode: "香港 01", low: true, fromLog: true, logSeq: r.logSeq})
		if r.lastDownload.IsZero() || r.logPending || r.errorPending {
			t.Fatalf("%s 健康样本未记账或旧日志被重排", group)
		}
	}
	if downloads.Load() != 1 {
		t.Fatalf("父子组共下载 %d 次", downloads.Load())
	}
	for _, selection := range h.ctrl.selected {
		if selection[0] != probeGroup {
			t.Fatalf("健康节点不应被切换：%v", selection)
		}
	}
}

// 在下载前复核通过后、读取共享冷却样本前重建窗口，准确覆盖早退收尾的代次竞争。
func TestAutoSwitchCoolingGeneration(t *testing.T) {
	for _, fromLog := range []bool{false, true} {
		h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
		now := time.Now()
		r.lowSince = now.Add(-time.Minute)
		h.s.autoDownloads = map[string]autoDownloadResult{"香港 01": {at: r.lowSince, speed: 1}}
		var once sync.Once
		h.s.d.now = func() time.Time {
			once.Do(func() {
				h.s.mu.Lock()
				defer h.s.mu.Unlock()
				r.lowGen++
				r.lowSince = now
				h.s.autoLogLocked("warning", autoDialFailure)
			})
			return now
		}
		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{probeNode: "香港 01", low: true, fromLog: fromLog})
		if !fromLog && (!r.lowSince.Equal(now) || !r.cooldown.IsZero() || r.status != "监测中") {
			t.Errorf("纯带宽收尾覆盖了新窗口：%+v", r)
		}
		if fromLog && (!r.lowSince.IsZero() || !r.cooldown.After(now) || r.status != "下载检测冷却中") {
			t.Errorf("混合日志未正常收尾：%+v", r)
		}
		if !r.logPending || !r.errorPending || r.logSeq != 1 {
			t.Error("冷却早退时未保留后到日志")
		}
	}
}

// 已完成连接确认后才遇到共享下载冷却，不应恢复已经消费的日志。
func TestAutoSwitchCoolingConsumedLog(t *testing.T) {
	for _, alternate := range []bool{false, true} {
		var primary, backup atomic.Int32
		h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/primary" && primary.Add(1) == 1 {
				// 第二次断连必须发生在新连接上，避免复用连接失败时传输层自动重发 GET。
				w.Header().Set("Connection", "close")
				w.WriteHeader(204)
				return
			}
			if req.URL.Path == "/confirm" {
				backup.Add(1)
			}
			autoFailConnection(w)
		})
		if alternate {
			// 第一次响应慢，第二次双源连接失败，两者都没有连续达到两次。
			cfg.SlowDelayMs, cfg.SlowCount, cfg.FailureCount = 0, 2, 2
			h.s.state.settings.AutoSwitch = cfg
		}
		r.logSeq = 1
		h.s.autoDownloads = map[string]autoDownloadResult{"香港 01": {at: time.Now().Add(-time.Minute), speed: 1}}
		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{probeNode: "香港 01", low: true, fromLog: true, logSeq: r.logSeq})
		if r.status != "下载检测冷却中" || r.logPending || r.errorPending || r.logSeq != 1 {
			t.Fatalf("已消费的日志不应重新排队：%+v", r)
		}
		if alternate && (primary.Load() != 2 || backup.Load() != 1) || !alternate && (primary.Load() != 1 || backup.Load() != 0) {
			t.Fatalf("连接确认次数不符，主 %d 次，备 %d 次", primary.Load(), backup.Load())
		}
	}
}

// 手动选择正在等待控制器时，排队中的自动提交不能占着设置操作锁。
func TestAutoSwitchCommitAllowsSave(t *testing.T) {
	s := newHarness(t, nil).s
	s.autoSelectMu.Lock()
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		done <- s.autoCommit("自动选择", "东京 03", "香港 01", &autoSwitchRun{}, defaultAutoSwitch(), false, 0)
	}()
	<-started
	time.Sleep(60 * time.Millisecond)
	saved := make(chan error, 1)
	go func() { saved <- s.SaveSettings(s.Settings()) }()
	select {
	case err := <-saved:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(2 * time.Second):
		t.Error("等待手动选择时阻塞了设置保存")
	}
	s.autoSelectMu.Unlock()
	if err := <-done; !errors.Is(err, errAutoStale) {
		t.Fatalf("过期提交未被拦截：%v", err)
	}
}

func TestAutoSwitchLocalURLConflict(t *testing.T) {
	h := newHarness(t, nil)
	base := h.s.Settings()
	if err := h.s.SaveSettings(base); err != nil {
		t.Fatal(err)
	}
	before, err := loadSettings(h.dir)
	if err != nil {
		t.Fatal(err)
	}
	main, backup := base, base
	main.DelayURL = " " + base.AutoSwitch.ConfirmURL + " "
	backup.AutoSwitch.ConfirmURL = base.DelayURL
	for _, save := range []func() error{
		func() error { return h.s.SaveSettings(main) },
		func() error { return h.s.UpdateSettings(base, backup) },
		func() error {
			return EditSettings(h.s, func(s *model.Settings) {
				s.DelayURL = "https://test.example/a"
				s.AutoSwitch.ConfirmURL = s.DelayURL + " "
			})
		},
	} {
		if err := save(); err == nil || !strings.Contains(err.Error(), "相同") {
			t.Errorf("主备冲突未返回明确错误：%v", err)
		}
		after, err := loadSettings(h.dir)
		if err != nil || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(base, h.s.Settings()) {
			t.Fatalf("拒绝后磁盘或内存设置变化：%v", err)
		}
	}
}

// 历史重复配置仍能同步、导入和回滚，也能继续修改其他选项或纠正地址。
func TestAutoSwitchLegacyURLConflict(t *testing.T) {
	h, _, dir := syncHarness(t)
	doc := buildDoc(h.s.snapshotLocal(), linksPlain)
	doc.Settings.DelayURL = doc.Settings.AutoSwitch.ConfirmURL
	if _, err := h.s.applyDoc(doc, false); err != nil {
		t.Fatal(err)
	}
	check := func(s *Service) {
		t.Helper()
		if s.Settings().DelayURL != doc.Settings.DelayURL {
			t.Fatal("未保留历史主备同址配置")
		}
	}
	check(h.s)
	path := filepath.Join(dir, "settings.json")
	if err := h.s.ExportSettings(path, false); err != nil {
		t.Fatal(err)
	}
	dst := newHarness(t, nil).s
	if _, err := dst.ImportSettings(path); err != nil {
		t.Fatal(err)
	}
	check(dst)
	p := &applyPlan{cur: h.s.snapshotLocal()}
	if err := EditSettings(h.s, func(s *model.Settings) { s.DelayTimeoutMs++; s.DelayURL = " " + s.DelayURL + " " }); err != nil {
		t.Fatal(err)
	}
	if err := EditSettings(h.s, func(s *model.Settings) { s.DelayURL = "https://other.example/204" }); err != nil {
		t.Fatal(err)
	}
	h.s.undoPlanSettings(p)
	check(h.s)
}

// 模拟控制器已更新子组、但尚未收到下一帧业务连接的时刻。
func changeAutoSubgroupLocked(s *Service) {
	for i, g := range s.state.proxies.Groups {
		if g.Name == "节点选择" {
			s.state.proxies.Groups[i].Now = "香港 01"
		}
	}
}

// AS-018：派发和换点都在同一把锁内完成，后台任务只能在换点后启动。
func TestAutoSwitchChangedProbeBeforeStart(t *testing.T) {
	for _, tc := range []struct {
		name     string
		low, log bool
	}{
		{"仅低速", true, false}, {"仅日志", false, true}, {"低速和日志", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
				w.WriteHeader(204)
			})
			now := time.Now()
			cfg.Groups = []string{"流媒体"}
			r := &autoSwitchRun{node: "节点选择", logPending: tc.log, errorPending: tc.log}
			var conns []model.Connection
			if tc.low {
				r.lowSince = now.Add(-time.Minute)
				conns = []model.Connection{{Chains: []string{"流媒体", "节点选择", "东京 03"}, Download: 4096, DownSpeed: 100}}
			}
			h.s.mu.Lock()
			h.s.state.settings.AutoSwitch = cfg
			h.s.autoRuns["流媒体"] = r
			h.s.autoObserveLocked(now, conns)
			dispatched := r.busy
			changeAutoSubgroupLocked(h.s)
			// 新节点的日志必须留给下一次派发，不能因旧任务撤销而丢失。
			h.s.autoLogLocked("warning", "[TCP] dial 流媒体 127.0.0.1:1234 --> example.com:443 error: timeout")
			h.s.mu.Unlock()
			h.s.wg.Wait()
			if !dispatched || hits.Load() != 0 || r.busy || !r.cooldown.IsZero() || !r.errorPending || !r.logPending {
				t.Fatalf("换点后旧任务应撤销并保留新日志，派发=%v，请求=%d，状态=%+v", dispatched, hits.Load(), r)
			}
		})
	}
}

// AS-024(b)：读取过期状态不应抢先消费连接帧发给远端的刷新通知。
func TestAutoSwitchDownloadCoolingExpires(t *testing.T) {
	for _, change := range []bool{false, true} {
		h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
		cfg.Groups = []string{"流媒体"}
		h.s.state.settings.AutoSwitch = cfg
		at := time.Now()
		now := at.Add(5*time.Minute - time.Nanosecond)
		h.s.d.now = func() time.Time { return now }
		r := &autoSwitchRun{node: "节点选择", lastDownload: at, lastDownloadProbeNode: "东京 03", status: "下载检测冷却中"}
		h.s.autoRuns["流媒体"] = r
		status := func() string {
			for _, g := range h.s.Proxies().Groups {
				if g.Name == "流媒体" {
					return g.AutoSwitchStatus
				}
			}
			return ""
		}
		var emits atomic.Int32
		off := h.s.OnChange(func(topic Topic) {
			if topic == TopicProxies {
				emits.Add(1)
			}
		})
		h.s.onConnections(controller.Connections{})
		if status() != "下载检测冷却中" || emits.Load() != 0 {
			t.Fatal("样本未满五分钟时不应提前清理或通知")
		}
		if change {
			h.s.mu.Lock()
			changeAutoSubgroupLocked(h.s)
			h.s.mu.Unlock()
		} else {
			now = at.Add(5 * time.Minute)
		}
		if got := status(); got != "监测中" {
			t.Errorf("换点=%v，下一帧前仍显示 %q", change, got)
		}
		h.s.onConnections(controller.Connections{})
		off()
		h.s.mu.Lock()
		repeated := h.s.autoObserveLocked(now, nil)
		h.s.mu.Unlock()
		if r.status != "监测中" || emits.Load() != 1 || repeated {
			t.Errorf("换点=%v，状态=%q，通知=%d，重复刷新=%v", change, r.status, emits.Load(), repeated)
		}
	}
}

// R3-001：下载冷却有效期内，外组外部换点但新旧成员解析到同一实际叶节点时，
// 过渡快照不应继续展示旧冷却提示，且首帧连接观察在替换旧记录前须发出一次 TopicProxies。
func TestAutoSwitchDownloadCoolingSameLeafMemberChange(t *testing.T) {
	for _, tc := range []struct {
		name  string
		group string
		from  string
		to    string
		setup func(s *Service)
	}{
		{
			name:  "子组切叶节点",
			group: "节点选择",
			from:  "自动选择",
			to:    "香港 01",
			setup: func(s *Service) {
				for i, g := range s.state.proxies.Groups {
					if g.Name == "节点选择" {
						s.state.proxies.Groups[i].Now = "自动选择"
					}
				}
			},
		},
		{
			name:  "叶节点切子组",
			group: "流媒体",
			from:  "香港 01",
			to:    "节点选择",
			setup: func(s *Service) {
				for i, g := range s.state.proxies.Groups {
					if g.Name == "节点选择" || g.Name == "流媒体" {
						s.state.proxies.Groups[i].Now = "香港 01"
					}
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
			cfg.Groups = []string{tc.group}
			at := time.Now()
			now := at.Add(time.Minute)
			h.s.d.now = func() time.Time { return now }
			oldRun := &autoSwitchRun{
				node:                  tc.from,
				lastDownload:          at,
				lastDownloadProbeNode: "香港 01",
				status:                "下载检测冷却中",
			}
			h.s.mu.Lock()
			h.s.state.settings.AutoSwitch = cfg
			tc.setup(h.s)
			h.s.autoRuns[tc.group] = oldRun
			h.s.mu.Unlock()

			status := func() string {
				for _, g := range h.s.Proxies().Groups {
					if g.Name == tc.group {
						return g.AutoSwitchStatus
					}
				}
				return ""
			}
			var emits atomic.Int32
			off := h.s.OnChange(func(topic Topic) {
				if topic == TopicProxies {
					emits.Add(1)
				}
			})
			defer off()

			// 换点前仍处于 5 分钟下载冷却期内：维持冷却提示且不发刷新通知。
			h.s.onConnections(controller.Connections{})
			if got := status(); got != "下载检测冷却中" || emits.Load() != 0 {
				t.Fatalf("换点前应维持下载检测冷却中且不通知，状态=%q，通知=%d", got, emits.Load())
			}

			// 模拟控制器已将外组切换为同叶节点的新成员，但尚未收到下一帧业务连接。
			h.s.mu.Lock()
			for i, g := range h.s.state.proxies.Groups {
				if g.Name == tc.group {
					h.s.state.proxies.Groups[i].Now = tc.to
				}
			}
			h.s.mu.Unlock()

			// 过渡快照应立即过滤旧成员的下载冷却提示，且读取本身不触发通知。
			if got := status(); got != "监测中" || emits.Load() != 0 {
				t.Fatalf("同叶节点外组换点后，过渡快照应显示监测中且不发通知，状态=%q，通知=%d", got, emits.Load())
			}

			// 首帧连接观察替换旧记录前须合并发出恰好一次 TopicProxies，且新记录不携带旧冷却状态。
			h.s.onConnections(controller.Connections{})
			h.s.mu.Lock()
			newRun := h.s.autoRuns[tc.group]
			repeatedSameTime := h.s.autoObserveLocked(now, nil)
			repeatedAfterExpire := h.s.autoObserveLocked(at.Add(5*time.Minute), nil)
			h.s.mu.Unlock()
			if emits.Load() != 1 || repeatedSameTime || repeatedAfterExpire {
				t.Fatalf("首帧应恰发一次通知且后续帧不重复，通知=%d，同刻重复=%v，到期重复=%v", emits.Load(), repeatedSameTime, repeatedAfterExpire)
			}
			if newRun == nil || newRun == oldRun || newRun.node != tc.to || newRun.status != "" || !newRun.lastDownload.IsZero() || newRun.lastDownloadProbeNode != "" {
				t.Fatalf("换点后应替换为干净的新运行记录，旧=%p，新=%+v", oldRun, newRun)
			}
			if got := status(); got != "监测中" {
				t.Fatalf("换点清理后快照应显示监测中，实际=%q", got)
			}
		})
	}
}

// 只检查持锁派发时的窗口和忙态，避免后台确认的耗时影响采样断言。
func TestAutoSwitchCurrentChainTraffic(t *testing.T) {
	old := model.Connection{Chains: []string{"外组", "子组", "内组", "A"}, Download: 4096, DownSpeed: 100}
	fast := old
	fast.DownSpeed = 2 << 20
	current := model.Connection{Chains: []string{"外组", "子组", "内组", "B"}, Download: 4096, DownSpeed: 100}
	other := model.Connection{Chains: []string{"外组", "子组", "旧内组", "B"}, Download: 4096, DownSpeed: 100}
	for _, tc := range []struct {
		name  string
		conns []model.Connection
		want  bool
	}{
		{"仅旧连接", []model.Connection{old}, false},
		{"旧高速不抵消新低速", []model.Connection{fast, current}, true},
		{"仅新连接", []model.Connection{current}, true},
		{"相同终点但中间组已变", []model.Connection{other}, false},
		{"捕获连接使用回程链", []model.Connection{{CaptureLeg: true, Chains: old.Chains, CaptureReturnChains: current.Chains, Download: 4096}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Service{closing: true}
			s.state.st.Core = model.CoreRunning
			s.state.settings.AutoSwitch = defaultAutoSwitch()
			s.state.settings.AutoSwitch.Groups = []string{"外组"}
			s.state.proxies.Groups = []model.ProxyGroup{{Name: "外组", Now: "子组"}, {Name: "子组", Now: "内组"}, {Name: "内组", Now: "B"}}
			now := time.Unix(1000, 0)
			for i := 0; i <= 2; i++ {
				s.autoObserveLocked(now.Add(time.Duration(i)*10*time.Second), tc.conns)
				r := s.autoRuns["外组"]
				if r.busy != (tc.want && i == 2) || r.lowSince.IsZero() == tc.want {
					t.Fatalf("第 %d 帧的低速窗口或派发状态错误，记录为 %+v", i+1, r)
				}
			}
		})
	}
}

func TestAutoSwitchReservedGroupNames(t *testing.T) {
	for _, tc := range []struct{ in, want []string }{
		{[]string{"", probeGroup, "GLOBAL", "已消失组"}, []string{"GLOBAL", "已消失组"}},
		{[]string{probeGroup, ""}, nil},
		{[]string{"GLOBAL", " ", "GLOBAL", probeGroup + " "}, []string{" ", "GLOBAL", probeGroup + " "}},
	} {
		original := slices.Clone(tc.in)
		cfg := normalizeAutoSwitch(model.AutoSwitchSettings{Groups: tc.in})
		if !slices.Equal(cfg.Groups, tc.want) || !slices.Equal(original, tc.in) {
			t.Errorf("组名过滤结果错误，输入 %q，原切片现值 %q，输出 %q", original, tc.in, cfg.Groups)
		}
	}
}

// 自动提交后关闭开关并重新加载同一订阅，合法选择仍可恢复，失效选择让默认出口接管。
func TestAutoSwitchGlobalSelectionReload(t *testing.T) {
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	cfg.Groups = []string{"GLOBAL"}
	r := &autoSwitchRun{node: "节点选择"}
	h.s.state.settings.AutoSwitch = cfg
	h.s.autoRuns = map[string]*autoSwitchRun{"GLOBAL": r}
	if err := h.s.autoCommit("GLOBAL", "美国 05", "东京 03", r, cfg, false, 0); err != nil {
		t.Fatal(err)
	}
	if err := EditSettings(h.s, func(s *model.Settings) { s.AutoSwitch.Groups = nil }); err != nil {
		t.Fatal(err)
	}
	for _, removed := range []bool{false, true} {
		h.ctrl.mu.Lock()
		g := h.ctrl.proxies["GLOBAL"]
		g.Now = "DIRECT"
		if removed {
			g.All = slices.DeleteFunc(g.All, func(n string) bool { return n == "美国 05" })
		}
		h.ctrl.proxies["GLOBAL"] = g
		h.ctrl.mu.Unlock()
		h.s.selMu.Lock()
		h.s.selections = nil
		h.s.selMu.Unlock()
		h.s.refreshProxies()
		h.s.restoreSelections()
		if removed && groupNowOf(h.s, "GLOBAL") != "DIRECT" {
			t.Fatal("已移除的出口不应恢复")
		}
		h.s.ensureGlobalExit()
		want := "美国 05"
		if removed {
			want = h.s.Proxies().MainGroup
		}
		if got := groupNowOf(h.s, "GLOBAL"); got != want {
			t.Fatalf("全局出口为 %q，期望 %q", got, want)
		}
	}
}

// GLOBAL 可以作为路径起点，也可由用户单独启用。两条入口都只派发已启用的组。
func TestAutoSwitchGlobalDispatch(t *testing.T) {
	for _, groups := range [][]string{nil, {"GLOBAL"}, {"节点选择"}, {"GLOBAL", "节点选择"}} {
		for _, fromLog := range []bool{false, true} {
			s := &Service{closing: true}
			s.state.st.Core = model.CoreRunning
			s.state.settings.Mode = model.ModeGlobal
			s.state.settings.AutoSwitch = normalizeAutoSwitch(model.AutoSwitchSettings{Groups: append(slices.Clone(groups), "", probeGroup)})
			s.state.proxies = buildSnapshot(sampleProxies(), nil, "")
			start := time.Unix(1000, 0)
			if fromLog {
				s.autoLogLocked("warning", "[TCP] dial GLOBAL 127.0.0.1:5000 --> example.com:443 error: timeout")
				s.autoObserveLocked(start, nil)
			} else {
				for i := 0; i <= 2; i++ {
					s.autoObserveLocked(start.Add(time.Duration(i)*10*time.Second), []model.Connection{{Chains: []string{"GLOBAL", "节点选择", "东京 03"}, Download: 4096, DownSpeed: 100}})
				}
			}
			if len(s.autoRuns) != len(groups) {
				t.Fatalf("启用 %v，日志触发 %v，实际任务 %v", groups, fromLog, s.autoRuns)
			}
			for _, name := range groups {
				if r := s.autoRuns[name]; r == nil || !r.busy {
					t.Fatalf("日志触发 %v，未派发 %s", fromLog, name)
				}
			}
		}
	}
}

// 辅助函数：等待指定分组的自动切换后台任务退出忙态。
func waitAutoRunIdle(t *testing.T, s *Service, group string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.RLock()
		r := s.autoRuns[group]
		busy := r != nil && r.busy
		s.mu.RUnlock()
		if !busy {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("分组 %s 自动切换任务超时未完成", group)
}

// 守门：自动组固定节点不可用并由内核回退（Fixed != Now）时，不区分手动/自动固定，
// 若当前回退节点健康则直接固定到该回退节点以消除「固定不可用」，且从原固定节点回退瞬间免冷却触发。
func TestAutoSwitchFixedFallbackFixesHealthyFallbackNode(t *testing.T) {
	for _, manualOrigin := range []bool{false, true} {
		name := "自动固定来源"
		if manualOrigin {
			name = "手动固定来源"
		}
		t.Run(name, func(t *testing.T) {
			h, _, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
				h.ctrl.mu.Lock()
				node := h.ctrl.proxies[probeGroup].Now
				h.ctrl.mu.Unlock()
				if node == "香港 01" {
					autoFailConnection(w)
					return
				}
				w.WriteHeader(204)
			})
			now := time.Unix(2000, 0)
			h.s.d.now = func() time.Time { return now }

			if manualOrigin {
				// 用户手动固定「香港 01」，处于手动冷却期内。
				if err := h.s.SelectProxy("自动选择", "香港 01"); err != nil {
					t.Fatalf("手动固定失败：%v", err)
				}
			} else {
				h.s.mu.Lock()
				h.s.autoRuns["自动选择"] = &autoSwitchRun{node: "香港 01"}
				h.s.mu.Unlock()
			}

			// 内核判定固定节点「香港 01」不可用并临时回退到「东京 03」（Fixed != Now）。
			h.ctrl.mu.Lock()
			g := h.ctrl.proxies["自动选择"]
			g.Fixed = "香港 01"
			g.Now = "东京 03"
			h.ctrl.proxies["自动选择"] = g
			h.ctrl.mu.Unlock()
			h.s.refreshProxies()

			h.s.mu.Lock()
			h.s.autoObserveWithClosedLocked(now.Add(time.Second), nil, nil)
			h.s.mu.Unlock()
			waitAutoRunIdle(t, h.s, "自动选择")

			h.ctrl.mu.Lock()
			got := h.ctrl.proxies["自动选择"]
			h.ctrl.mu.Unlock()
			if got.Now != "东京 03" || got.Fixed != "东京 03" {
				t.Fatalf("固定不可用回退到健康节点后应固定到「东京 03」，实际：%+v", got)
			}
			h.s.mu.RLock()
			_, faulted := h.s.autoFaults["香港 01"]
			h.s.mu.RUnlock()
			if !faulted {
				t.Fatal("已失效的原固定节点「香港 01」应记入故障降权")
			}
		})
	}
}

// 守门：自动组固定节点不可用回退后，若回退节点本身也不可用，必须跳过原固定节点与回退节点，
// 自动固定到下一个健康候选，并将原固定节点和失败回退节点一并降权。
func TestAutoSwitchFixedFallbackSwitchesWhenFallbackAlsoFails(t *testing.T) {
	h, _, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
		h.ctrl.mu.Lock()
		node := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		if node == "香港 01" || node == "东京 03" {
			autoFailConnection(w)
			return
		}
		w.WriteHeader(204)
	})
	now := time.Unix(2000, 0)
	h.s.d.now = func() time.Time { return now }
	h.s.mu.Lock()
	h.s.autoRuns["自动选择"] = &autoSwitchRun{node: "香港 01"}
	h.s.mu.Unlock()

	h.ctrl.mu.Lock()
	g := h.ctrl.proxies["自动选择"]
	g.Fixed = "香港 01"
	g.Now = "东京 03"
	h.ctrl.proxies["自动选择"] = g
	h.ctrl.mu.Unlock()
	h.s.refreshProxies()

	h.s.mu.Lock()
	h.s.autoObserveWithClosedLocked(now.Add(time.Second), nil, nil)
	h.s.mu.Unlock()
	waitAutoRunIdle(t, h.s, "自动选择")

	h.ctrl.mu.Lock()
	got := h.ctrl.proxies["自动选择"]
	h.ctrl.mu.Unlock()
	if got.Now != "美国 05" || got.Fixed != "美国 05" {
		t.Fatalf("固定节点与回退节点均不可用时应切至健康候选「美国 05」，实际：%+v", got)
	}
	h.s.mu.RLock()
	_, faultA := h.s.autoFaults["香港 01"]
	_, faultB := h.s.autoFaults["东京 03"]
	h.s.mu.RUnlock()
	if !faultA || !faultB {
		t.Fatalf("原固定节点与不可用回退节点均应降权：香港01=%v 东京03=%v", faultA, faultB)
	}
}

// 守门：固定失效回退边界——未就绪/COMPATIBLE 占位态不触发，全不可用进入冷却，检测途中取消固定撤销提交。
func TestAutoSwitchFixedFallbackGuards(t *testing.T) {
	t.Run("未就绪或COMPATIBLE占位态不触发", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			all  []string
			now  string
		}{
			{"仅含COMPATIBLE", []string{"COMPATIBLE"}, "COMPATIBLE"},
			{"当前为COMPATIBLE", []string{"香港 01", "东京 03"}, "COMPATIBLE"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := &Service{closing: true}
				s.state.st.Core = model.CoreRunning
				s.state.settings.AutoSwitch = normalizeAutoSwitch(model.AutoSwitchSettings{Groups: []string{"自动选择"}})
				raw := sampleProxies()
				g := raw["自动选择"]
				g.Fixed = "香港 01"
				g.Now = tc.now
				g.All = tc.all
				raw["自动选择"] = g
				s.state.proxies = buildSnapshot(raw, nil, "")
				s.autoObserveWithClosedLocked(time.Unix(3000, 0), nil, nil)
				if r := s.autoRuns["自动选择"]; r != nil && r.busy {
					t.Fatalf("占位态不应派发固定回退检测：%+v", r)
				}
			})
		}
	})

	t.Run("全部不可用时保留当前节点并进入冷却", func(t *testing.T) {
		var probes atomic.Int32
		h, _, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			probes.Add(1)
			autoFailConnection(w)
		})
		now := time.Unix(3000, 0)
		h.s.d.now = func() time.Time { return now }
		h.s.mu.Lock()
		h.s.autoRuns["自动选择"] = &autoSwitchRun{node: "香港 01"}
		h.s.mu.Unlock()
		h.ctrl.mu.Lock()
		g := h.ctrl.proxies["自动选择"]
		g.Fixed = "香港 01"
		g.Now = "东京 03"
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()

		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(now.Add(time.Second), nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")

		before := probes.Load()
		// 冷却期内再次收到连接帧不得重复触发探测。
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(now.Add(10*time.Second), nil, nil)
		h.s.mu.Unlock()
		if probes.Load() != before {
			t.Fatalf("冷却期内不应重复触发固定回退探测：before=%d after=%d", before, probes.Load())
		}
		h.s.mu.RLock()
		st := h.s.autoRuns["自动选择"].status
		h.s.mu.RUnlock()
		if !strings.Contains(st, "没有检测通过的备用节点") {
			t.Fatalf("全不可用状态不符：%q", st)
		}
	})

	t.Run("检测期间外部取消固定应撤销提交", func(t *testing.T) {
		var once sync.Once
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			once.Do(func() {
				// 模拟检测期间外部把 Fixed 清空（取消固定）。
				h.ctrl.mu.Lock()
				g := h.ctrl.proxies["自动选择"]
				g.Fixed = ""
				h.ctrl.proxies["自动选择"] = g
				h.ctrl.mu.Unlock()
				h.s.refreshProxies()
			})
			w.WriteHeader(204)
		})
		h.ctrl.mu.Lock()
		g := h.ctrl.proxies["自动选择"]
		g.Fixed = "香港 01"
		g.Now = "东京 03"
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()
		h.s.mu.Lock()
		r.node = "东京 03"
		r.busy = true
		h.s.mu.Unlock()

		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
			probeNode:     "东京 03",
			fixedFallback: "香港 01",
		})
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"]
		h.ctrl.mu.Unlock()
		if got.Fixed != "" {
			t.Fatalf("外部已取消固定，旧任务不应重新写回固定状态：%+v", got)
		}
	})
}

// 守门：目标级假活/零回包观察——覆盖挂起 ≥ 10s、30s 内 ≥ 2 次零回包关闭、同组正常流量不掩盖、
// 同目标恢复清零、纯空闲/UDP 53/私网/休眠跨度不误触与内存上界淘汰。
func TestAutoSwitchStallObservation(t *testing.T) {
	path := []string{"组", "节点A"}
	start := time.Unix(1000, 0)

	t.Run("纯空闲与挂起时长边界", func(t *testing.T) {
		r := autoSwitchRun{node: "节点A"}
		idle := []model.Connection{{Host: "example.com:443", Chains: []string{"组", "节点A"}}}
		if _, hit := r.observeTargets(start, path, idle, nil); hit {
			t.Fatal("纯空闲连接不应触发假活")
		}
		if _, hit := r.observeTargets(start.Add(20*time.Second), path, idle, nil); hit {
			t.Fatal("持续纯空闲连接不应触发假活")
		}
		stalled := []model.Connection{{Host: "Blocked.Example:443", Upload: 512, Download: 0, Chains: []string{"组", "节点A"}}}
		if _, hit := r.observeTargets(start.Add(30*time.Second), path, stalled, nil); hit {
			t.Fatal("首次挂起不应立即触发")
		}
		if _, hit := r.observeTargets(start.Add(39*time.Second), path, stalled, nil); hit {
			t.Fatal("挂起未满 10 秒不应触发")
		}
		target, hit := r.observeTargets(start.Add(40*time.Second), path, stalled, nil)
		if !hit || target != "blocked.example:443" {
			t.Fatalf("挂起满 10 秒应命中规范化目标：hit=%v target=%q", hit, target)
		}
	})

	t.Run("同组其他页面正常下载不掩盖卡死目标且同目标恢复即清零", func(t *testing.T) {
		r := autoSwitchRun{node: "节点A"}
		both := []model.Connection{
			{Host: "other.example:443", Upload: 200, Download: 8192, DownSpeed: 102400, Chains: []string{"组", "节点A"}},
			{Host: "stuck.example:443", Upload: 512, Download: 0, Chains: []string{"组", "节点A"}},
		}
		r.observeTargets(start, path, both, nil)
		target, hit := r.observeTargets(start.Add(10*time.Second), path, both, nil)
		if !hit || target != "stuck.example:443" {
			t.Fatalf("同组其他页面有正常流量时卡死目标仍应触发：hit=%v target=%q", hit, target)
		}
		// 同目标恢复下载回包后，挂起计时必须清零。
		r.observeTargets(start.Add(20*time.Second), path, both, nil)
		recovered := []model.Connection{
			{Host: "stuck.example:443", Upload: 512, Download: 4096, DownSpeed: 2048, Chains: []string{"组", "节点A"}},
		}
		r.observeTargets(start.Add(25*time.Second), path, recovered, nil)
		if _, hit := r.observeTargets(start.Add(31*time.Second), path, both, nil); hit {
			t.Fatal("同目标恢复下载后应清零旧挂起计时")
		}
	})

	t.Run("30秒内连续2次零回包关闭触发且超窗不触发", func(t *testing.T) {
		r := autoSwitchRun{node: "节点A"}
		closedZero := []model.Connection{{Host: "retry.example:443", Upload: 300, Download: 0, Chains: []string{"组", "节点A"}}}
		if _, hit := r.observeTargets(start, path, nil, closedZero); hit {
			t.Fatal("单次零回包关闭不应触发")
		}
		// 超过 30 秒后旧记录过期，第二次关闭仍只计 1 次。
		if _, hit := r.observeTargets(start.Add(31*time.Second), path, nil, closedZero); hit {
			t.Fatal("超 30 秒时间窗的零回包关闭不应累加触发")
		}
		// 30 秒内再次关闭，满足 2 次立即触发。
		target, hit := r.observeTargets(start.Add(40*time.Second), path, nil, closedZero)
		if !hit || target != "retry.example:443" {
			t.Fatalf("30 秒内连续 2 次零回包关闭应触发：hit=%v target=%q", hit, target)
		}
	})

	t.Run("UDP53跳过、私网不产外网键、休眠清挂起与64项上限", func(t *testing.T) {
		r := autoSwitchRun{node: "节点A"}
		dns := []model.Connection{{Host: "8.8.8.8:53", Network: "udp", Upload: 100, Download: 0, Chains: []string{"组", "节点A"}}}
		r.observeTargets(start, path, dns, nil)
		if _, hit := r.observeTargets(start.Add(15*time.Second), path, dns, nil); hit {
			t.Fatal("UDP 53 DNS 查询不应触发假活")
		}
		if got := normalizeAutoTarget("192.168.1.10:443", ""); got != "" {
			t.Fatalf("私网地址不应作为外网探测目标：%q", got)
		}
		if got := normalizeAutoTarget("localhost:8080", ""); got != "" {
			t.Fatalf("localhost 不应作为外网探测目标：%q", got)
		}
		// 采样间隔 > 15s（休眠唤醒）时 observe 会清空 stallSince。
		cfg := defaultAutoSwitch()
		stalled := []model.Connection{{Host: "sleep.example:443", Upload: 100, Download: 0, Chains: []string{"组", "节点A"}}}
		r.observe(start, path, stalled, cfg)
		r.observeTargets(start, path, stalled, nil)
		r.observe(start.Add(20*time.Second), path, stalled, cfg)
		if _, hit := r.observeTargets(start.Add(20*time.Second), path, stalled, nil); hit {
			t.Fatal("超过 15 秒采样间隔后不应把休眠跨度算作持续挂起")
		}
		// 写入 80 个不同目标，表规模必须被裁剪到上限 64 以内。
		var many []model.Connection
		for i := range 80 {
			many = append(many, model.Connection{
				Host:   fmt.Sprintf("host-%d.example:443", i),
				Upload: 64,
				Chains: []string{"组", "节点A"},
			})
		}
		r.observeTargets(start.Add(21*time.Second), path, many, nil)
		if len(r.targets) > autoTargetMaxEntries {
			t.Fatalf("目标追踪表超出上限：%d > %d", len(r.targets), autoTargetMaxEntries)
		}
	})

	t.Run("握手后发请求无回包持续10秒触发且空闲KeepAlive不误触", func(t *testing.T) {
		r := autoSwitchRun{node: "节点A"}
		// 正常空闲 Keep-Alive 长连接：之前下载过（Download > 0），此刻 UpSpeed=0、DownSpeed=0，绝不应点亮挂起。
		keepAlive := []model.Connection{{Host: "idle.example:443", Upload: 1024, Download: 4096, UpSpeed: 0, DownSpeed: 0, Chains: []string{"组", "节点A"}}}
		r.observeTargets(start, path, keepAlive, nil)
		if _, hit := r.observeTargets(start.Add(15*time.Second), path, keepAlive, nil); hit {
			t.Fatal("空闲 Keep-Alive 长连接不应触发假活")
		}
		// 握手后已收到 2KiB 证书包（Download > 0），客户端发新请求（UpSpeed > 0, DownSpeed == 0），随后干等 10 秒无回包。
		sendReq := []model.Connection{{Host: "midstall.example:443", Upload: 1500, Download: 2048, UpSpeed: 512, DownSpeed: 0, Chains: []string{"组", "节点A"}}}
		waiting := []model.Connection{{Host: "midstall.example:443", Upload: 1500, Download: 2048, UpSpeed: 0, DownSpeed: 0, Chains: []string{"组", "节点A"}}}
		if _, hit := r.observeTargets(start.Add(20*time.Second), path, sendReq, nil); hit {
			t.Fatal("首次发出请求不应立即触发")
		}
		if _, hit := r.observeTargets(start.Add(29*time.Second), path, waiting, nil); hit {
			t.Fatal("干等未满 10 秒不应触发")
		}
		target, hit := r.observeTargets(start.Add(30*time.Second), path, waiting, nil)
		if !hit || target != "midstall.example:443" {
			t.Fatalf("握手后发新请求无回包满 10 秒应命中：hit=%v target=%q", hit, target)
		}
	})

	t.Run("极微弱滴水不打断挂起、握手少量回包后超时关闭计入失败且不误伤正常短请求与空闲KeepAlive", func(t *testing.T) {
		r := autoSwitchRun{node: "节点A"}
		// 1. 极微弱滴水（DownSpeed = 64 B/s < 1 KiB/s）不应打断 10 秒挂起计时。
		sendReq := []model.Connection{{Host: "trickle.example:443", Upload: 1024, Download: 2048, UpSpeed: 512, DownSpeed: 0, Chains: []string{"组", "节点A"}}}
		trickle := []model.Connection{{Host: "trickle.example:443", Upload: 1024, Download: 2112, UpSpeed: 0, DownSpeed: 64, Chains: []string{"组", "节点A"}}}
		r.observeTargets(start, path, sendReq, nil)
		if _, hit := r.observeTargets(start.Add(5*time.Second), path, trickle, nil); hit {
			t.Fatal("滴水未满 10 秒不应触发")
		}
		target, hit := r.observeTargets(start.Add(10*time.Second), path, trickle, nil)
		if !hit || target != "trickle.example:443" {
			t.Fatalf("持续极微弱滴水满 10 秒应命中：hit=%v target=%q", hit, target)
		}

		// 2. 握手收了 2KiB 后发请求挂起 6 秒超时断开，30 秒内连续 2 次应触发。
		t0 := start.Add(20 * time.Second)
		req1 := []model.Connection{{Host: "tls-timeout.example:443", Upload: 1200, Download: 2048, UpSpeed: 400, DownSpeed: 0, Start: t0, Chains: []string{"组", "节点A"}}}
		r.observeTargets(t0, path, req1, nil)
		close1 := []model.Connection{{Host: "tls-timeout.example:443", Upload: 1200, Download: 2048, Start: t0, ClosedAt: t0.Add(6 * time.Second), Chains: []string{"组", "节点A"}}}
		if _, hit := r.observeTargets(t0.Add(6*time.Second), path, nil, close1); hit {
			t.Fatal("单次握手后超时关闭不应触发")
		}
		t1 := t0.Add(8 * time.Second)
		req2 := []model.Connection{{Host: "tls-timeout.example:443", Upload: 1200, Download: 2048, UpSpeed: 400, DownSpeed: 0, Start: t1, Chains: []string{"组", "节点A"}}}
		r.observeTargets(t1, path, req2, nil)
		close2 := []model.Connection{{Host: "tls-timeout.example:443", Upload: 1200, Download: 2048, Start: t1, ClosedAt: t1.Add(6 * time.Second), Chains: []string{"组", "节点A"}}}
		target, hit = r.observeTargets(t1.Add(6*time.Second), path, nil, close2)
		if !hit || target != "tls-timeout.example:443" {
			t.Fatalf("30 秒内连续 2 次握手少量回包后超时关闭应命中：hit=%v target=%q", hit, target)
		}

		// 3. 正常短 API（300ms 完成，Download=512）与空闲 Keep-Alive 关闭（未点亮挂起，存活 60s）绝不应触发。
		t2 := start.Add(60 * time.Second)
		fastAPI := []model.Connection{{Host: "api.example:443", Upload: 300, Download: 512, Start: t2.Add(-300 * time.Millisecond), ClosedAt: t2, Chains: []string{"组", "节点A"}}}
		idleClose := []model.Connection{{Host: "keepalive.example:443", Upload: 300, Download: 2048, Start: t2.Add(-60 * time.Second), ClosedAt: t2, Chains: []string{"组", "节点A"}}}
		r.observeTargets(t2, path, nil, fastAPI)
		if _, hit := r.observeTargets(t2.Add(time.Second), path, nil, fastAPI); hit {
			t.Fatal("正常短 API 关闭不应触发假活")
		}
		r.observeTargets(t2.Add(2*time.Second), path, nil, idleClose)
		if _, hit := r.observeTargets(t2.Add(3*time.Second), path, nil, idleClose); hit {
			t.Fatal("未挂起的空闲 Keep-Alive 长连接关闭不应触发假活")
		}
	})
}

// 守门：假活信号触发时必须清除残留的旧带宽重试原因，不得在无活跃下载时偷跑 4MiB 下载测速，
// 且应正常执行连通确认与目标级差分对照。
func TestAutoSwitchStallClearsStaleBandwidthRetry(t *testing.T) {
	var fileHits atomic.Int32
	h, _, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/file" {
			fileHits.Add(1)
		}
		w.WriteHeader(204)
	})
	h.s.d.autoTargetProbe = func(ctx context.Context, port int, target string) (int, error) {
		h.ctrl.mu.Lock()
		node := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		if node == "东京 03" {
			return 60, nil
		}
		return -1, nil
	}
	now := time.Unix(7000, 0)
	h.s.d.now = func() time.Time { return now }
	h.s.mu.Lock()
	h.s.autoRuns["自动选择"] = &autoSwitchRun{
		node:           "香港 01",
		errorPending:   true,
		retryReason:    "下载速度持续低于阈值",
		retryProbeNode: "香港 01",
	}
	closed := []model.Connection{{Host: "blocked.example:443", Upload: 512, Download: 0, Chains: []string{"自动选择", "香港 01"}}}
	h.s.autoObserveWithClosedLocked(now, nil, closed)
	h.s.autoObserveWithClosedLocked(now.Add(5*time.Second), nil, closed)
	h.s.mu.Unlock()
	waitAutoRunIdle(t, h.s, "自动选择")

	if fileHits.Load() != 0 {
		t.Fatalf("假活触发在无下载业务时不应发起 4MiB 下载请求：hits=%d", fileHits.Load())
	}
	h.ctrl.mu.Lock()
	got := h.ctrl.proxies["自动选择"]
	h.ctrl.mu.Unlock()
	if got.Now != "东京 03" || got.Fixed != "东京 03" {
		t.Fatalf("清除旧带宽重试后应走目标差分对照切至「东京 03」，实际：%+v", got)
	}
}

// 守门：固定失效接管同帧存在拨号失败日志时，不得提前吞掉未消费的日志待办；
// 若接管因外部取消固定撤销，日志待办和目标必须保留。
func TestAutoSwitchFixedFallbackPreservesCoincidentLog(t *testing.T) {
	var once sync.Once
	h, _, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
		once.Do(func() {
			h.ctrl.mu.Lock()
			g := h.ctrl.proxies["自动选择"]
			g.Fixed = ""
			h.ctrl.proxies["自动选择"] = g
			h.ctrl.mu.Unlock()
			h.s.refreshProxies()
		})
		w.WriteHeader(204)
	})
	now := time.Unix(8000, 0)
	h.s.d.now = func() time.Time { return now }
	h.ctrl.mu.Lock()
	g := h.ctrl.proxies["自动选择"]
	g.Fixed = "香港 01"
	g.Now = "东京 03"
	h.ctrl.proxies["自动选择"] = g
	h.ctrl.mu.Unlock()
	h.s.refreshProxies()

	h.s.mu.Lock()
	h.s.autoRuns["自动选择"] = &autoSwitchRun{node: "东京 03"}
	h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> keep.example:443 error: timeout")
	h.s.autoObserveWithClosedLocked(now, nil, nil)
	h.s.mu.Unlock()
	waitAutoRunIdle(t, h.s, "自动选择")

	h.s.mu.RLock()
	r := h.s.autoRuns["自动选择"]
	pending, logPending, target := r.errorPending, r.logPending, r.logTarget
	h.s.mu.RUnlock()
	if !pending || !logPending || target != "keep.example:443" {
		t.Fatalf("固定失效接管撤销后同帧拨号失败待办不应丢失：pending=%v logPending=%v target=%q", pending, logPending, target)
	}
}

// 守门：通用双探针正常但当前访问目标不可达时，目标级 A/B 差分对照仅在找到能访问该目标的健康候选时切换。
func TestAutoSwitchTargetDiffSwitchesWhenCandidateReachesTarget(t *testing.T) {
	for _, trigger := range []string{"stall", "log"} {
		t.Run(trigger, func(t *testing.T) {
			// 通用双探针全部返回 204（模拟「其他页面都正常，唯独当前页打不开」）。
			h, _, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
				w.WriteHeader(204)
			})
			h.s.d.autoTargetProbe = func(ctx context.Context, port int, target string) (int, error) {
				h.ctrl.mu.Lock()
				node := h.ctrl.proxies[probeGroup].Now
				h.ctrl.mu.Unlock()
				if target != "blocked.example:443" {
					t.Errorf("意外的差分探测目标：%q", target)
				}
				// 当前节点「香港 01」与第一个候选「东京 03」都连不上目标，只有「美国 05」能连上。
				if node == "美国 05" {
					return 80, nil
				}
				return -1, nil
			}
			now := time.Unix(4000, 0)
			h.s.d.now = func() time.Time { return now }
			h.s.mu.Lock()
			h.s.autoRuns["自动选择"] = &autoSwitchRun{node: "香港 01"}
			h.s.mu.Unlock()

			if trigger == "stall" {
				closed := []model.Connection{{Host: "blocked.example:443", Upload: 512, Download: 0, Chains: []string{"自动选择", "香港 01"}}}
				h.s.mu.Lock()
				h.s.autoObserveWithClosedLocked(now, nil, closed)
				h.s.autoObserveWithClosedLocked(now.Add(5*time.Second), nil, closed)
				h.s.mu.Unlock()
			} else {
				h.s.mu.Lock()
				h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> blocked.example:443 error: timeout")
				h.s.autoObserveWithClosedLocked(now, nil, nil)
				h.s.mu.Unlock()
			}
			waitAutoRunIdle(t, h.s, "自动选择")

			h.ctrl.mu.Lock()
			got := h.ctrl.proxies["自动选择"]
			h.ctrl.mu.Unlock()
			if got.Now != "美国 05" || got.Fixed != "美国 05" {
				t.Fatalf("目标差分对照应精准切到可达候选「美国 05」，实际：%+v", got)
			}
		})
	}
}

// 守门：当目标网站自身宕机（当前节点与所有候选都连不上目标，但通用双探针健康）时，
// 不得误切当前节点，也不得将当前节点记入全局故障降权。
func TestAutoSwitchTargetDiffKeepsNodeWhenSiteDown(t *testing.T) {
	h, _, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(204)
	})
	h.s.d.autoTargetProbe = func(ctx context.Context, port int, target string) (int, error) {
		return -1, nil
	}
	now := time.Unix(5000, 0)
	h.s.d.now = func() time.Time { return now }
	h.s.mu.Lock()
	h.s.autoRuns["自动选择"] = &autoSwitchRun{node: "香港 01"}
	h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> down.example:443 error: timeout")
	h.s.autoObserveWithClosedLocked(now, nil, nil)
	h.s.mu.Unlock()
	waitAutoRunIdle(t, h.s, "自动选择")

	h.ctrl.mu.Lock()
	got := h.ctrl.proxies["自动选择"]
	h.ctrl.mu.Unlock()
	if got.Now != "香港 01" || got.Fixed != "" {
		t.Fatalf("目标站点自身宕机时不应误切节点：%+v", got)
	}
	h.s.mu.RLock()
	st := h.s.autoRuns["自动选择"].status
	_, faulted := h.s.autoFaults["香港 01"]
	h.s.mu.RUnlock()
	if !strings.Contains(st, "down.example:443") || !strings.Contains(st, "保留当前节点") {
		t.Fatalf("目标全不可达状态文案不符：%q", st)
	}
	if faulted {
		t.Fatal("目标站点自身宕机不应惩罚当前节点写入 autoFaults")
	}
}

// 守门：当通用双探针和当前节点目标探测均通过时，不执行切换。
func TestAutoSwitchTargetDiffSkipsWhenCurrentReachesTarget(t *testing.T) {
	h, _, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(204)
	})
	h.s.d.autoTargetProbe = func(ctx context.Context, port int, target string) (int, error) {
		return 50, nil
	}
	now := time.Unix(6000, 0)
	h.s.d.now = func() time.Time { return now }
	h.s.mu.Lock()
	h.s.autoRuns["自动选择"] = &autoSwitchRun{node: "香港 01"}
	h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> ok.example:443 error: timeout")
	h.s.autoObserveWithClosedLocked(now, nil, nil)
	h.s.mu.Unlock()
	waitAutoRunIdle(t, h.s, "自动选择")

	h.ctrl.mu.Lock()
	got := h.ctrl.proxies["自动选择"]
	h.ctrl.mu.Unlock()
	if got.Now != "香港 01" || got.Fixed != "" {
		t.Fatalf("当前节点能连上目标时不应切换：%+v", got)
	}
}

// 守门：验证 probeTargetVia 对本地 CONNECT 代理的真实建连、假 200 黑洞 TLS 识别与本地端口故障区分。
func TestAutoSwitchProbeTargetViaRealLocalProxy(t *testing.T) {
	var tlsRequests atomic.Int32
	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead && r.URL.Path == "/" {
			tlsRequests.Add(1)
		}
		w.WriteHeader(204)
	}))
	defer tlsSrv.Close()
	tlsAddr := tlsSrv.Listener.Addr().String()

	startMockProxy := func(t *testing.T, mode string) int {
		t.Helper()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("监听模拟代理失败：%v", err)
		}
		t.Cleanup(func() { ln.Close() })
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				go func(c net.Conn) {
					defer c.Close()
					br := bufio.NewReader(c)
					if _, err := http.ReadRequest(br); err != nil {
						return
					}
					switch mode {
					case "502":
						_, _ = io.WriteString(c, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
					case "blackhole":
						// 模拟代理入口返回 200 但出口黑洞/立刻断开。
						_, _ = io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
					case "tls-ok":
						up, err := net.DialTimeout("tcp", tlsAddr, 2*time.Second)
						if err != nil {
							_, _ = io.WriteString(c, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
							return
						}
						defer up.Close()
						_, _ = io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
						go io.Copy(up, br)
						_, _ = io.Copy(c, up)
					}
				}(c)
			}
		}()
		return ln.Addr().(*net.TCPAddr).Port
	}

	ctx := context.Background()
	if d, err := probeTargetVia(ctx, startMockProxy(t, "502"), "example.com:443"); err != nil || d >= 0 {
		t.Fatalf("代理返回 502 应判定目标不可达：d=%d err=%v", d, err)
	}
	if d, err := probeTargetVia(ctx, startMockProxy(t, "blackhole"), "example.com:443"); err != nil || d >= 0 {
		t.Fatalf("假 200 黑洞应被 TLS 握手识破：d=%d err=%v", d, err)
	}
	if d, err := probeTargetVia(ctx, startMockProxy(t, "tls-ok"), "example.com:443"); err != nil || d <= 0 {
		t.Fatalf("正常 TLS 隧道应返回正延迟：d=%d err=%v", d, err)
	}
	if d, err := probeTargetVia(ctx, startMockProxy(t, "tls-ok"), "example.com:853"); err != nil || d <= 0 {
		t.Fatalf("DoT 目标应通过 TLS 握手确认可达: d=%d err=%v", d, err)
	}
	if tlsRequests.Load() != 1 {
		t.Fatalf("TLS 握手成功后还应确认目标返回 HTTP 响应，实际收到 HEAD 请求 %d 次", tlsRequests.Load())
	}
	// 获取一个未监听端口验证本地代理故障返回 error。
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("分配空闲端口失败：%v", err)
	}
	deadPort := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	if _, err := probeTargetVia(ctx, deadPort, "example.com:443"); err == nil {
		t.Fatal("本地代理端口未监听时应返回通道错误")
	}
	// 验证上下文取消时能立刻打断阻塞的 CONNECT 读取，而不是傻等 5 秒超时。
	hangLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("监听挂起模拟代理失败：%v", err)
	}
	defer hangLn.Close()
	go func() {
		c, err := hangLn.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		time.Sleep(5 * time.Second)
	}()
	cancelCtx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	begin := time.Now()
	_, err = probeTargetVia(cancelCtx, hangLn.Addr().(*net.TCPAddr).Port, "example.com:443")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("上下文取消时应返回上下文错误，实际：%v", err)
	}
	if elapsed := time.Since(begin); elapsed > time.Second {
		t.Fatalf("取消响应过慢（耗时 %v），未及时打断阻塞读取", elapsed)
	}
}

// 守门：内核明确报告 context deadline exceeded 时，应优先做目标级差分，
// 不能再等待完整的通用延迟确认轮次，避免用户长时间卡在旧节点。
func TestAutoSwitchHardDialFailureFastPath(t *testing.T) {
	var primaryHits atomic.Int32
	h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
		h.ctrl.mu.Lock()
		node := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		if req.URL.Path == "/primary" && node == "香港 01" {
			primaryHits.Add(1)
		}
		w.WriteHeader(204)
	})
	h.s.mu.Lock()
	h.s.autoLogLocked("warning", "[TCP] dial 自动选择 192.168.1.23:5001 --> blocked.example:443 error: connect error: context deadline exceeded")
	hardLogPending := r.hardLogPending
	logTarget := r.logTarget
	h.s.mu.Unlock()
	if !hardLogPending || logTarget != "blocked.example:443" {
		t.Fatalf("硬拨号日志应记录快速路径标记与目标：hard=%v target=%q", hardLogPending, logTarget)
	}
	h.s.mu.Lock()
	r.logPending = false
	r.errorPending = false
	h.s.mu.Unlock()

	var targetHits atomic.Int32
	h.s.d.autoTargetProbe = func(_ context.Context, _ int, target string) (int, error) {
		targetHits.Add(1)
		if target != "blocked.example:443" {
			return -1, nil
		}
		h.ctrl.mu.Lock()
		node := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		if node == "香港 01" {
			return -1, nil
		}
		return 20, nil
	}
	h.s.mu.Lock()
	r.busy = true
	r.logSeq = 1
	h.s.mu.Unlock()

	h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
		probeNode:   "香港 01",
		fromLog:     true,
		target:      "blocked.example:443",
		hardFailure: true,
		logSeq:      r.logSeq,
	})

	if primaryHits.Load() != 0 {
		t.Fatalf("硬拨号失败应先走目标差分，不应先发起通用延迟确认：%d", primaryHits.Load())
	}
	if targetHits.Load() < 2 {
		t.Fatalf("目标差分应至少检查当前节点和一个候选节点，实际 %d 次", targetHits.Load())
	}
	h.ctrl.mu.Lock()
	got := h.ctrl.proxies["自动选择"]
	h.ctrl.mu.Unlock()
	if got.Now != "东京 03" || got.Fixed != "东京 03" {
		t.Fatalf("硬拨号失败后应切到可达候选，实际：%+v", got)
	}
}

// 守门：验证硬超时快速路径的完整边界——整节点断网回退通用确认与降权、同帧低速不吞带宽检测、
// UDP 协议不误闯纯 TCP 差分探针，以及硬超时目标不被后续普通日志错位覆盖。
func TestAutoSwitchHardDialFailureBoundaries(t *testing.T) {
	t.Run("整节点断网且候选全败时写入降权并置待重试而不误报死站", func(t *testing.T) {
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			autoFailConnection(w)
		})
		h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
			return -1, nil
		}
		h.s.mu.Lock()
		r.busy = true
		r.logSeq = 1
		h.s.mu.Unlock()

		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
			probeNode:   "香港 01",
			fromLog:     true,
			target:      "down.example:443",
			hardFailure: true,
			logSeq:      1,
		})

		h.s.mu.RLock()
		_, faulted := h.s.autoFaults["香港 01"]
		errPending := r.errorPending
		retryReason := r.retryReason
		status := r.status
		h.s.mu.RUnlock()
		if !faulted {
			t.Fatal("整节点通用探针全挂时应将当前节点记入 autoFaults 降权")
		}
		if !errPending || retryReason == "" {
			t.Fatalf("候选全部不可用时应保留待重试状态：pending=%v reason=%q", errPending, retryReason)
		}
		if !strings.Contains(status, "没有检测通过的备用节点") {
			t.Fatalf("候选通用检查全败时不应误报目标站不可达，实际状态：%q", status)
		}
	})

	t.Run("整节点断网碰巧访问死站但有健康候选时应回退通用确认并切换恢复", func(t *testing.T) {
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
		// 目标站自身不可达，当前节点与所有候选的目标探测均返回失败。
		h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
			return -1, nil
		}
		h.s.mu.Lock()
		r.busy = true
		r.logSeq = 1
		h.s.mu.Unlock()

		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
			probeNode:   "香港 01",
			fromLog:     true,
			target:      "dead.example:443",
			hardFailure: true,
			logSeq:      1,
		})

		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"]
		h.ctrl.mu.Unlock()
		if got.Now != "东京 03" || got.Fixed != "东京 03" {
			t.Fatalf("原节点自身通用网络已断时不应卡在死节点上，实际：%+v", got)
		}
		h.s.mu.RLock()
		_, faulted := h.s.autoFaults["香港 01"]
		h.s.mu.RUnlock()
		if !faulted {
			t.Fatal("确认原节点通用断网后应记入 autoFaults")
		}
	})

	t.Run("同帧持续低速与偶发超时日志共存时目标可达不吞没带宽复测", func(t *testing.T) {
		var fileHits atomic.Int32
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/file" {
				fileHits.Add(1)
				w.Header().Set("Content-Length", fmt.Sprint(autoDownloadBytes))
				w.WriteHeader(200)
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
				time.Sleep(60 * time.Millisecond)
				_, _ = w.Write(make([]byte, autoDownloadBytes))
				return
			}
			w.WriteHeader(204)
		})
		// 调高阈值使香港 01 实测约 100 MiB/s 判定为低速（40ms 完成，无需睡 10s），东京 03 共享样本达标。
		cfg.DownloadCount = 1
		cfg.LowSpeedKiB = 512 * 1024 // 512 MiB/s
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		r.lowSince = time.Unix(1000, 0)
		r.lowGen = 3
		r.busy = true
		r.logSeq = 1
		now := h.s.d.now()
		h.s.autoDownloads = map[string]autoDownloadResult{
			"东京 03": {at: now.Add(-5 * time.Second), speed: 800 * 1024 * 1024},
		}
		h.s.mu.Unlock()
		h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
			return 25, nil // 空载握手可达
		}

		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
			probeNode:   "香港 01",
			low:         true,
			fromLog:     true,
			target:      "cdn.example:443",
			hardFailure: true,
			lowGen:      3,
			logSeq:      1,
		})

		if fileHits.Load() == 0 {
			t.Fatal("目标空载握手可达但同帧处于持续低速时，必须继续发起 /file 带宽复测")
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"]
		h.ctrl.mu.Unlock()
		if got.Now != "东京 03" || got.Fixed != "东京 03" {
			t.Fatalf("持续低速带宽复测确认后应切换到东京 03，实际：%+v", got)
		}
	})

	t.Run("UDP超时日志与非53端口UDP假活不喂入纯TCP差分探针", func(t *testing.T) {
		h, _, r := autoHarness(t, nil)
		h.s.mu.Lock()
		r.busy = false
		h.s.autoLogLocked("warning", "[UDP] dial 自动选择 192.168.1.23:5001 --> quic.example:443 error: i/o timeout")
		logPending := r.logPending
		logTarget := r.logTarget
		hardPending := r.hardLogPending
		h.s.mu.Unlock()
		if !logPending || logTarget != "" || hardPending {
			t.Fatalf("UDP 拨号日志应触发通用确认但不记录 TCP 差分目标或硬超时快速路径：pending=%v target=%q hard=%v", logPending, logTarget, hardPending)
		}

		run := autoSwitchRun{node: "香港 01"}
		start := time.Unix(2000, 0)
		udpClosed := []model.Connection{{
			Host:    "turn.example:3478",
			Network: "udp",
			Upload:  512,
			Chains:  []string{"自动选择", "香港 01"},
		}}
		if _, hit := run.observeTargets(start, []string{"自动选择", "香港 01"}, nil, udpClosed); hit {
			t.Fatal("单次 UDP 零回包关闭不应触发")
		}
		target, hit := run.observeTargets(start.Add(5*time.Second), []string{"自动选择", "香港 01"}, nil, udpClosed)
		if !hit || target != "" {
			t.Fatalf("连续 2 次非 53 端口 UDP 零回包关闭应触发通用确认但返回空 TCP 探测目标：hit=%v target=%q", hit, target)
		}
	})

	t.Run("已锁定的硬超时目标不被后续普通非超时日志覆盖错位", func(t *testing.T) {
		h, _, r := autoHarness(t, nil)
		h.s.mu.Lock()
		r.busy = false
		h.s.autoLogLocked("warning", "[TCP] dial 自动选择 192.168.1.23:5001 --> dead.example:443 error: context deadline exceeded")
		h.s.autoLogLocked("warning", "[TCP] dial 自动选择 192.168.1.23:5002 --> alive.example:443 error: connection reset by peer")
		hard := r.hardLogPending
		target := r.logTarget
		h.s.mu.Unlock()
		if !hard || target != "dead.example:443" {
			t.Fatalf("硬超时目标不应被后续普通日志篡改：hard=%v target=%q", hard, target)
		}
	})
}

// 守门：目标网站自身宕机被确认在备用节点同样不可达后，10 分钟负缓存内同一死站后台重连不重复引发探测风暴，
// 收到真实下载回包或缓存到期后自动恢复监测。
func TestAutoSwitchDeadTargetNegativeCache(t *testing.T) {
	var targetProbes atomic.Int32
	h, _, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(204)
	})
	h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
		targetProbes.Add(1)
		return -1, nil
	}
	var clockMu sync.Mutex
	now := time.Unix(10000, 0)
	h.s.d.now = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	setNow := func(ts time.Time) {
		clockMu.Lock()
		now = ts
		clockMu.Unlock()
	}

	h.s.mu.Lock()
	h.s.autoRuns["自动选择"] = &autoSwitchRun{node: "香港 01"}
	h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> down.example:443 error: i/o timeout")
	h.s.autoObserveWithClosedLocked(now, nil, nil)
	h.s.mu.Unlock()
	waitAutoRunIdle(t, h.s, "自动选择")

	firstRoundProbes := targetProbes.Load()
	if firstRoundProbes < 2 {
		t.Fatalf("首轮应正常探测当前节点与候选节点，实际 %d 次", firstRoundProbes)
	}

	// 推进 2 分钟（已过 60 秒切换冷却，仍在 10 分钟死站负缓存内）：日志与零回包关闭均不应再触发探测风暴。
	t1 := now.Add(2 * time.Minute)
	setNow(t1)
	closed := []model.Connection{{Host: "down.example:443", Upload: 512, Download: 0, Chains: []string{"自动选择", "香港 01"}}}
	h.s.mu.Lock()
	h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> down.example:443 error: i/o timeout")
	h.s.autoObserveWithClosedLocked(t1, nil, closed)
	h.s.autoObserveWithClosedLocked(t1.Add(5*time.Second), nil, closed)
	busy := h.s.autoRuns["自动选择"].busy
	h.s.mu.Unlock()
	if busy || targetProbes.Load() != firstRoundProbes {
		t.Fatalf("负缓存有效期内同一死站不应再次触发探测：busy=%v probes=%d->%d", busy, firstRoundProbes, targetProbes.Load())
	}

	// 模拟该目标站点恢复上线产生有效下载回包（>= 1 KiB/s），负缓存应立即解除。
	t2 := t1.Add(30 * time.Second)
	setNow(t2)
	recovered := []model.Connection{{Host: "down.example:443", Upload: 512, Download: 8192, DownSpeed: 4096, Chains: []string{"自动选择", "香港 01"}}}
	h.s.mu.Lock()
	h.s.autoObserveWithClosedLocked(t2, recovered, nil)
	coolingAfterRecover := h.s.autoRuns["自动选择"].deadTargetCooling(t2, "down.example:443")
	h.s.mu.Unlock()
	if coolingAfterRecover {
		t.Fatal("目标出现有效下载回包后应立即清除死站负缓存")
	}
}

// 守门：验证 probeTargetVia 对非 443 标准 TLS 端口（如 2053）与服务端主动发 Banner 端口（如 SSH 22）
// 能零副作用识破本地代理懒拨号返回的假 200 黑洞。
func TestAutoSwitchProbeTargetViaExtendedPorts(t *testing.T) {
	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(204)
	}))
	defer tlsSrv.Close()
	tlsAddr := tlsSrv.Listener.Addr().String()

	sshLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("监听模拟 SSH 服务失败：%v", err)
	}
	defer sshLn.Close()
	go func() {
		for {
			c, err := sshLn.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.WriteString(c, "SSH-2.0-OpenSSH_9.6\r\n")
			}(c)
		}
	}()
	sshAddr := sshLn.Addr().String()

	startProxy := func(t *testing.T, upstream string) int {
		t.Helper()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("监听模拟代理失败：%v", err)
		}
		t.Cleanup(func() { ln.Close() })
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				go func(c net.Conn) {
					defer c.Close()
					br := bufio.NewReader(c)
					if _, err := http.ReadRequest(br); err != nil {
						return
					}
					if upstream == "" {
						// 假 200 黑洞：返回 200 后无任何上游数据并断开。
						_, _ = io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
						return
					}
					up, err := net.DialTimeout("tcp", upstream, 2*time.Second)
					if err != nil {
						_, _ = io.WriteString(c, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
						return
					}
					defer up.Close()
					_, _ = io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
					go io.Copy(up, br)
					_, _ = io.Copy(c, up)
				}(c)
			}
		}()
		return ln.Addr().(*net.TCPAddr).Port
	}

	ctx := context.Background()
	blackholePort := startProxy(t, "")
	if d, err := probeTargetVia(ctx, blackholePort, "cf.example.com:2053"); err != nil || d >= 0 {
		t.Fatalf("2053 TLS 端口假 200 黑洞应被识破：d=%d err=%v", d, err)
	}
	if d, err := probeTargetVia(ctx, startProxy(t, tlsAddr), "cf.example.com:2053"); err != nil || d <= 0 {
		t.Fatalf("2053 TLS 端口正常隧道应通过：d=%d err=%v", d, err)
	}
	if d, err := probeTargetVia(ctx, blackholePort, "git.example.com:22"); err != nil || d >= 0 {
		t.Fatalf("SSH 22 端口假 200 黑洞应被只读 Banner 等待识破：d=%d err=%v", d, err)
	}
	if d, err := probeTargetVia(ctx, startProxy(t, sshAddr), "git.example.com:22"); err != nil || d <= 0 {
		t.Fatalf("SSH 22 端口收到服务端欢迎 Banner 应判定可达：d=%d err=%v", d, err)
	}
}

// 守门：已开启自动切换的分组发生固定节点失效回退时，refreshProxies 抑制抢跑警告 Toast；
// 若自动接管成功自愈则全程无报错 Toast，若所有备用节点均不可用无法自愈则兜底补发一次应用内警告 Toast。
func TestAutoSwitchSuppressesPrematureFixedFallbackToast(t *testing.T) {
	t.Run("自动接管成功自愈时不弹抢跑报错Toast", func(t *testing.T) {
		h, _, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" {
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})
		now := time.Unix(12000, 0)
		h.s.d.now = func() time.Time { return now }
		_ = h.s.TakeNotices()

		h.s.mu.Lock()
		h.s.autoRuns["自动选择"] = &autoSwitchRun{node: "香港 01"}
		h.s.mu.Unlock()

		h.ctrl.mu.Lock()
		g := h.ctrl.proxies["自动选择"]
		g.Fixed = "香港 01"
		g.Now = "东京 03"
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()

		h.s.refreshProxies()
		if ns := h.s.TakeNotices(); len(ns) != 0 {
			t.Fatalf("自动切换托管组在接管前不应弹出抢跑报错 Toast：%+v", ns)
		}

		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(now.Add(time.Second), nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")

		if ns := h.s.TakeNotices(); len(ns) != 0 {
			t.Fatalf("未开启系统切换通知且自动接管成功自愈时不应产生报错 Toast：%+v", ns)
		}
	})

	t.Run("所有备用节点全败无法自愈时兜底补发应用内回退Toast且不刷屏", func(t *testing.T) {
		h, _, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			autoFailConnection(w)
		})
		now := time.Unix(15000, 0)
		h.s.d.now = func() time.Time { return now }
		_ = h.s.TakeNotices()

		h.s.mu.Lock()
		h.s.autoRuns["自动选择"] = &autoSwitchRun{node: "香港 01"}
		h.s.mu.Unlock()

		h.ctrl.mu.Lock()
		g := h.ctrl.proxies["自动选择"]
		g.Fixed = "香港 01"
		g.Now = "东京 03"
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()

		h.s.refreshProxies()
		if ns := h.s.TakeNotices(); len(ns) != 0 {
			t.Fatalf("接管探测完成前不应抢跑弹 Toast：%+v", ns)
		}

		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(now.Add(time.Second), nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")

		ns := h.s.TakeNotices()
		if len(ns) != 1 || ns[0].Event != EvFixedSwitched || ns[0].System || !strings.Contains(ns[0].Title, "自动选择") {
			t.Fatalf("备用节点全部失败无法自愈时应兜底补发 1 条回退警告 Toast，实际：%+v", ns)
		}
	})
}

// 守门：节点对单个目标失败后只临时跳过该节点-目标组合，其他目标不受影响且到期可重新探测。
func TestAutoSwitchNodeTargetFailureCoolingIsIsolatedAndExpires(t *testing.T) {
	now := time.Unix(20000, 0)
	r := &autoSwitchRun{}
	r.recordTargetFailure(now, "节点A", "linux.do:443")

	if !r.targetFailureCooling(now.Add(time.Minute), "节点A", "linux.do:443") {
		t.Fatal("失败节点访问同一目标应在降权期内被跳过")
	}
	if r.targetFailureCooling(now.Add(time.Minute), "节点A", "example.com:443") {
		t.Fatal("同一节点访问其他目标不应受影响")
	}
	if r.targetFailureCooling(now.Add(time.Minute), "节点B", "linux.do:443") {
		t.Fatal("其他节点访问同一目标不应受影响")
	}
	if r.targetFailureCooling(now.Add(autoDeadTargetTTL), "节点A", "linux.do:443") {
		t.Fatal("节点-目标降权到期后应允许重新探测")
	}

	r.clearTargetFailure("节点A", "linux.do:443")
	if r.targetFailureCooling(now.Add(time.Minute), "节点A", "linux.do:443") {
		t.Fatal("该节点成功访问目标后应清除对应降权")
	}

	r.recordTargetFailure(now.Add(time.Hour), "节点A", "future.example:443")
	if r.targetFailureCooling(now, "节点A", "future.example:443") {
		t.Fatal("系统时间回拨时，未来时间戳不应继续让目标永久处于降权状态")
	}
	for i := 0; i < autoTargetMaxEntries+10; i++ {
		r.recordTargetFailure(now, "节点A", fmt.Sprintf("site-%d.example:443", i))
	}
	if len(r.targetFailures) > autoTargetMaxEntries {
		t.Fatalf("节点-目标降权记录应受容量上限约束，实际 %d 条", len(r.targetFailures))
	}
}

// 守门：手动降权只影响指定自动组，并在自动运行记录重建后持续生效。
func TestAutoSwitchManualDeprioritizeUntilRestart(t *testing.T) {
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { t.Error("排序不应请求网络") })
	now := h.s.d.now()
	h.s.mu.Lock()
	h.s.state.rawProxy = sampleProxies()
	h.s.state.rawProxy["美国 05"] = controller.Proxy{History: []controller.DelayHistory{{Time: now, Delay: 10}}}
	h.s.state.rawProxy["东京 03"] = controller.Proxy{History: []controller.DelayHistory{{Time: now, Delay: 50}}}
	// 让东京节点处于确认故障状态，并增加两个未知候选，强制进入并发延迟预筛路径。
	if h.s.autoFaults == nil {
		h.s.autoFaults = map[string]time.Time{}
	}
	h.s.autoFaults["东京 03"] = now
	h.s.state.proxies.Proxies["未知候选 A"] = model.Proxy{Name: "未知候选 A", Type: "Shadowsocks"}
	h.s.state.proxies.Proxies["未知候选 B"] = model.Proxy{Name: "未知候选 B", Type: "Shadowsocks"}
	for i := range h.s.state.proxies.Groups {
		if h.s.state.proxies.Groups[i].Name == "自动选择" {
			h.s.state.proxies.Groups[i].All = append(h.s.state.proxies.Groups[i].All, "未知候选 A", "未知候选 B")
			break
		}
	}
	h.s.mu.Unlock()

	if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
		t.Fatal(err)
	}
	if got := h.s.rankedAutoCandidates("自动选择", cfg.SlowDelayMs); !slices.Equal(got, []string{"未知候选 A", "未知候选 B", "东京 03", "美国 05"}) {
		t.Fatalf("降权后候选顺序为 %v，期望东京优先、美国靠后", got)
	}

	h.s.mu.Lock()
	h.s.resetAutoRunsLocked()
	h.s.mu.Unlock()
	if got := h.s.rankedAutoCandidates("自动选择", cfg.SlowDelayMs); !slices.Equal(got, []string{"未知候选 A", "未知候选 B", "东京 03", "美国 05"}) {
		t.Fatalf("自动运行记录重建后候选顺序为 %v，期望降权仍保留", got)
	}
	if got := h.s.orderedAutoCandidates(context.Background(), "自动选择", "", cfg); got[len(got)-1] != "美国 05" {
		t.Fatalf("自动切换实际候选顺序为 %v，期望降权节点排最后", got)
	}
}

// 守门：手动降权按「分组+节点」透出到快照、触发 TopicProxies 刷新、支持精准取消并恢复候选排序，且自动过滤未启用组与过期节点。
func TestAutoSwitchDeprioritizeSnapshotAndClear(t *testing.T) {
	h, cfg, _ := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) { t.Error("排序不应请求网络") })
	now := h.s.d.now()
	h.s.mu.Lock()
	h.s.state.settings.AutoSwitch.Groups = []string{"自动选择", "节点选择"}
	h.s.state.rawProxy = sampleProxies()
	h.s.state.rawProxy["美国 05"] = controller.Proxy{History: []controller.DelayHistory{{Time: now, Delay: 10}}}
	h.s.state.rawProxy["东京 03"] = controller.Proxy{History: []controller.DelayHistory{{Time: now, Delay: 50}}}
	// 确保「节点选择」和「自动选择」都包含「美国 05」，用于验证跨组隔离。
	for i := range h.s.state.proxies.Groups {
		if h.s.state.proxies.Groups[i].Name == "节点选择" && !slices.Contains(h.s.state.proxies.Groups[i].All, "美国 05") {
			h.s.state.proxies.Groups[i].All = append(h.s.state.proxies.Groups[i].All, "美国 05")
		}
	}
	h.s.mu.Unlock()

	proxyCh := make(chan struct{}, 8)
	unsub := h.s.OnChange(func(topic Topic) {
		if topic == TopicProxies {
			select {
			case proxyCh <- struct{}{}:
			default:
			}
		}
	})
	defer unsub()
	waitProxyEvent := func(label string) {
		t.Helper()
		select {
		case <-proxyCh:
		case <-time.After(time.Second):
			t.Fatalf("%s 后未收到 TopicProxies 通知", label)
		}
	}

	depOf := func(group string) []string {
		for _, g := range h.s.Proxies().Groups {
			if g.Name == group {
				return g.AutoSwitchDeprioritized
			}
		}
		return nil
	}

	// 1. 仅降权「自动选择」中的「美国 05」：发出 TopicProxies，且只在该分组快照中呈现。
	if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
		t.Fatal(err)
	}
	waitProxyEvent("设置降权")
	if got := depOf("自动选择"); !slices.Equal(got, []string{"美国 05"}) {
		t.Fatalf("「自动选择」降权快照不符：%v", got)
	}
	if got := depOf("节点选择"); len(got) != 0 {
		t.Fatalf("未降权的同名节点分组不应串状态：%v", got)
	}
	if got := h.s.rankedAutoCandidates("自动选择", cfg.SlowDelayMs); got[len(got)-1] != "美国 05" {
		t.Fatalf("降权后「美国 05」应排在候选末尾，实际 %v", got)
	}

	// 2. 同时降权「节点选择」中的「美国 05」，再仅取消「自动选择」中的降权：互不干扰且恢复排序。
	if err := h.s.SetAutoSwitchNodeDeprioritized("节点选择", "美国 05"); err != nil {
		t.Fatal(err)
	}
	waitProxyEvent("跨组设置降权")
	if err := h.s.ClearAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
		t.Fatal(err)
	}
	waitProxyEvent("取消降权")
	if got := depOf("自动选择"); len(got) != 0 {
		t.Fatalf("取消降权后「自动选择」快照应立即清空：%v", got)
	}
	if got := depOf("节点选择"); !slices.Equal(got, []string{"美国 05"}) {
		t.Fatalf("取消「自动选择」降权不应影响「节点选择」：%v", got)
	}
	if got := h.s.rankedAutoCandidates("自动选择", cfg.SlowDelayMs); got[0] != "美国 05" {
		t.Fatalf("取消降权后低延迟节点「美国 05」应恢复优先排序，实际 %v", got)
	}

	// 3. 过滤陈旧记录：关闭分组自动切换或移除节点后，快照不再透出；非法分组/节点取消应报错。
	h.s.mu.Lock()
	h.s.state.settings.AutoSwitch.Groups = []string{"自动选择"}
	h.s.manualAutoDeprioritized["自动选择"] = map[string]struct{}{"已删除节点": {}}
	h.s.mu.Unlock()
	if got := depOf("节点选择"); len(got) != 0 {
		t.Fatalf("关闭自动切换后分组不应继续透出降权标记：%v", got)
	}
	if got := depOf("自动选择"); len(got) != 0 {
		t.Fatalf("已不存在的陈旧节点不应出现在降权快照中：%v", got)
	}
	if err := h.s.ClearAutoSwitchNodeDeprioritized("节点选择", "美国 05"); err == nil {
		t.Fatal("未启用自动切换的分组取消降权应返回错误")
	}
	if err := h.s.ClearAutoSwitchNodeDeprioritized("自动选择", "不存在节点"); err == nil {
		t.Fatal("不存在的节点取消降权应返回错误")
	}
}

// 守门（R1-B2-01）：固定节点不可用回退到健康节点并直接固定该回退节点时，
// 实际出站节点未变化，不得误断仍挂在该健康回退节点上的存量业务连接。
func TestAutoSwitchFixedFallbackKeepsHealthyFallbackConns(t *testing.T) {
	h, _, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
		h.ctrl.mu.Lock()
		node := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		if node == "香港 01" {
			autoFailConnection(w)
			return
		}
		w.WriteHeader(204)
	})
	now := time.Unix(21000, 0)
	h.s.d.now = func() time.Time { return now }

	// 原固定节点「香港 01」失效，内核已回退到健康节点「东京 03」，且默认关闭全局切换断连。
	h.ctrl.mu.Lock()
	g := h.ctrl.proxies["自动选择"]
	g.Fixed = "香港 01"
	g.Now = "东京 03"
	h.ctrl.proxies["自动选择"] = g
	h.ctrl.mu.Unlock()
	h.s.refreshProxies()

	h.s.mu.Lock()
	h.s.state.settings.DisconnectOnSwitch = false
	h.s.autoRuns["自动选择"] = &autoSwitchRun{node: "东京 03", probeNode: "东京 03"}
	h.s.state.conns = []model.Connection{
		{ID: "conn-healthy-direct", Chains: []string{"自动选择", "东京 03"}},
		{ID: "conn-healthy-nested", Chains: []string{"自动选择", "子组", "东京 03"}},
	}
	h.s.autoObserveWithClosedLocked(now.Add(time.Second), nil, nil)
	h.s.mu.Unlock()
	waitAutoRunIdle(t, h.s, "自动选择")

	h.ctrl.mu.Lock()
	got := h.ctrl.proxies["自动选择"]
	closedIDs := append([]string(nil), h.ctrl.closedIDs...)
	h.ctrl.mu.Unlock()
	if got.Now != "东京 03" || got.Fixed != "东京 03" {
		t.Fatalf("固定回退应直接固定到健康节点「东京 03」，实际：%+v", got)
	}
	if len(closedIDs) != 0 {
		t.Fatalf("实际节点未变化时不得误断健康存量连接，实际关闭：%v", closedIDs)
	}
}

// 守门（R1-C3-01）：目标差分遍历候选时，冷却中候选不发通用探测也不消耗 autoTargetProbeMax 配额；
// 且当所有备用候选均在冷却期时，不误写 deadTargets，同时保留目标不可达状态文案。
func TestAutoSwitchTargetDiffSkipsCoolingBeforeQuota(t *testing.T) {
	t.Run("前8个冷却候选不消耗配额且不触发通用探测，第9个可用候选可正常接管", func(t *testing.T) {
		var probedMu sync.Mutex
		generalProbed := map[string]int{}
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			probedMu.Lock()
			generalProbed[node]++
			probedMu.Unlock()
			w.WriteHeader(204)
		})
		now := time.Unix(22000, 0)
		h.s.d.now = func() time.Time { return now }

		// 构造 8 个冷却候选 + 1 个排在第 9 位的可用候选。
		coolingNodes := make([]string, autoTargetProbeMax)
		allMembers := []string{"香港 01"}
		h.ctrl.mu.Lock()
		for i := 0; i < autoTargetProbeMax; i++ {
			name := fmt.Sprintf("冷却 %02d", i+1)
			coolingNodes[i] = name
			allMembers = append(allMembers, name)
			h.ctrl.proxies[name] = controller.Proxy{Name: name, Type: "Shadowsocks", History: []controller.DelayHistory{{Time: now, Delay: 10 + i}}}
		}
		allMembers = append(allMembers, "可用 09")
		h.ctrl.proxies["可用 09"] = controller.Proxy{Name: "可用 09", Type: "Shadowsocks", History: []controller.DelayHistory{{Time: now, Delay: 200}}}
		g := h.ctrl.proxies["自动选择"]
		g.All = allMembers
		g.Now = "香港 01"
		g.Fixed = "香港 01"
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()

		h.s.mu.Lock()
		for _, name := range coolingNodes {
			r.recordTargetFailure(now, name, "blocked.example:443")
		}
		r.node = "香港 01"
		r.probeNode = "香港 01"
		r.busy = true
		h.s.mu.Unlock()

		h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "可用 09" {
				return 30, nil
			}
			return -1, nil
		}

		res := h.s.autoRunTargetDiff(context.Background(), "自动选择", "香港 01", "香港 01", r, cfg, autoCheckDispatch{
			probeNode: "香港 01",
			target:    "blocked.example:443",
		})
		if !res.switched {
			t.Fatalf("第 9 个可用候选应被探测并切换，实际结果：%+v", res)
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"]
		h.ctrl.mu.Unlock()
		if got.Now != "可用 09" || got.Fixed != "可用 09" {
			t.Fatalf("应切换到「可用 09」，实际：%+v", got)
		}
		probedMu.Lock()
		defer probedMu.Unlock()
		for _, name := range coolingNodes {
			if generalProbed[name] > 0 {
				t.Fatalf("冷却候选 %s 不应触发通用探测，实际探测 %d 次", name, generalProbed[name])
			}
		}
	})

	t.Run("全部备用候选均处于目标冷却时不误写死站缓存且保持目标不可达文案", func(t *testing.T) {
		h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(204)
		})
		now := time.Unix(22500, 0)
		h.s.d.now = func() time.Time { return now }

		h.s.mu.Lock()
		r.node = "香港 01"
		r.probeNode = "香港 01"
		r.busy = true
		r.recordTargetFailure(now, "东京 03", "only-cooling.example:443")
		r.recordTargetFailure(now, "美国 05", "only-cooling.example:443")
		h.s.mu.Unlock()

		h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
			return -1, nil
		}

		res := h.s.autoRunTargetDiff(context.Background(), "自动选择", "香港 01", "香港 01", r, cfg, autoCheckDispatch{
			probeNode: "香港 01",
			target:    "only-cooling.example:443",
		})
		if res.switched {
			t.Fatalf("全部备用均冷却时不应切换，实际：%+v", res)
		}
		if r.deadTargetCooling(now.Add(time.Second), "only-cooling.example:443") {
			t.Fatal("未对任何备用节点实际执行目标探测时不得写入 deadTargets")
		}
		wantStatus := "目标 only-cooling.example:443 在备用节点同样不可达，保留当前节点"
		if res.status != wantStatus {
			t.Fatalf("状态文案错误：期望 %q，实际 %q", wantStatus, res.status)
		}
	})
}

// 守门（R1-C3-02）：当前节点收到目标的有效下载回包后，必须同步清除对应的节点-目标失败冷却，
// 后续再次进入目标差分时会重新探测当前节点，避免因旧冷却记录误切健康节点。
func TestAutoSwitchDownProgressClearsTargetFailureCooling(t *testing.T) {
	h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(204)
	})
	now := time.Unix(23000, 0)
	h.s.d.now = func() time.Time { return now }

	h.s.mu.Lock()
	r.node = "香港 01"
	r.probeNode = "香港 01"
	r.busy = true
	r.recordTargetFailure(now, "香港 01", "recover.example:443")
	// 收到目标的有效下载回包，应同步清除当前节点的失败冷却。
	r.observeTargets(now.Add(10*time.Second), []string{"自动选择", "香港 01"}, []model.Connection{{
		ID:        "conn-down-ok",
		Host:      "recover.example:443",
		Network:   "tcp",
		Download:  2048,
		DownSpeed: 2048,
		Chains:    []string{"自动选择", "香港 01"},
	}}, nil)
	stillCooling := r.targetFailureCooling(now.Add(20*time.Second), "香港 01", "recover.example:443")
	h.s.mu.Unlock()
	if stillCooling {
		t.Fatal("收到目标有效下载回包后必须清除当前节点的 targetFailures 冷却记录")
	}

	var currentProbed atomic.Int32
	h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
		h.ctrl.mu.Lock()
		node := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		if node == "香港 01" {
			currentProbed.Add(1)
			return 20, nil
		}
		return 20, nil
	}

	res := h.s.autoRunTargetDiff(context.Background(), "自动选择", "香港 01", "香港 01", r, cfg, autoCheckDispatch{
		probeNode: "香港 01",
		target:    "recover.example:443",
	})
	if currentProbed.Load() == 0 {
		t.Fatal("冷却清除后再次差分必须重新探测当前节点，不应跳过")
	}
	if res.switched || !res.currentReachable {
		t.Fatalf("当前节点已恢复可达时应保留当前节点，实际：%+v", res)
	}
}

// 守门（R1-C3-03）：下载测速返回 200 响应头后若正文持续零字节阻塞满 4 秒，
// 不得被早停定时器当作 0 B/s 有效低速样本放行，必须按样本不足/超时错误处理。
func TestAutoDownloadZeroBytesDoesNotEarlyStopAsValidSample(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1048576")
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-r.Context().Done()
	}))
	defer srv.Close()

	// 设置 5 秒超时（大于 4 秒早停窗口），验证 4 秒时不会误早停返回 (0, nil)。
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := time.Now()
	speed, err := measureAutoDownloadWithLimit(ctx, srv.Client(), srv.URL, 1024)
	if err == nil {
		t.Fatalf("零字节正文阻塞不得返回有效低速样本，实际速度=%d B/s", speed)
	}
	if elapsed := time.Since(started); elapsed < 4500*time.Millisecond {
		t.Fatalf("零字节正文阻塞不应在 4 秒早停窗口被提前取消，实际耗时 %v", elapsed)
	}
}

// 守门（R2-B2-01）：延迟劣化择优切换对候选节点执行目标探测成功并切换后，
// 必须清除该候选节点对应的旧节点-目标失败冷却，确保后续同目标差分会重新探测当前节点而不误切。
func TestAutoSwitchDegradedSwitchClearsTargetFailureCooling(t *testing.T) {
	h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(204)
	})
	now := time.Unix(24000, 0)
	h.s.d.now = func() time.Time { return now }

	// 预置候选节点「东京 03」对目标 degraded.example:443 存在未过期的失败冷却。
	h.s.mu.Lock()
	r.node = "香港 01"
	r.probeNode = "香港 01"
	r.busy = true
	r.recordTargetFailure(now, "东京 03", "degraded.example:443")
	h.s.mu.Unlock()

	var targetProbeCalls atomic.Int32
	var probedTokyoAfterSwitch atomic.Int32
	switchedPhase := atomic.Bool{}
	h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
		targetProbeCalls.Add(1)
		h.ctrl.mu.Lock()
		node := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		if switchedPhase.Load() && node == "东京 03" {
			probedTokyoAfterSwitch.Add(1)
		}
		return 20, nil
	}

	_, retrySoon, stale, switched := h.s.autoTryDegradedSwitch(
		context.Background(),
		"自动选择",
		"香港 01",
		"香港 01",
		900,
		r,
		cfg,
		autoCheckDispatch{
			probeNode: "香港 01",
			target:    "degraded.example:443",
		},
	)
	if retrySoon || stale || !switched {
		t.Fatalf("延迟劣化择优应成功切换至更优候选：retrySoon=%v stale=%v switched=%v", retrySoon, stale, switched)
	}
	h.ctrl.mu.Lock()
	got := h.ctrl.proxies["自动选择"]
	h.ctrl.mu.Unlock()
	if got.Now != "东京 03" || got.Fixed != "东京 03" {
		t.Fatalf("应切换至「东京 03」，实际：%+v", got)
	}
	h.s.mu.RLock()
	stillCooling := r.targetFailureCooling(now.Add(time.Minute), "东京 03", "degraded.example:443")
	h.s.mu.RUnlock()
	if stillCooling {
		t.Fatal("降级择优目标探测成功切换后必须清除「东京 03」对应的 targetFailures 冷却记录")
	}

	// 冷却有效期内同一目标再次触发差分时，应真实探测当前节点「东京 03」并保留当前节点，不得跳过或误切。
	switchedPhase.Store(true)
	res := h.s.autoRunTargetDiff(context.Background(), "自动选择", "东京 03", "东京 03", r, cfg, autoCheckDispatch{
		probeNode: "东京 03",
		target:    "degraded.example:443",
	})
	if probedTokyoAfterSwitch.Load() == 0 {
		t.Fatal("切换后再次触发同目标差分时，必须重新探测当前节点「东京 03」")
	}
	if res.switched || !res.currentReachable {
		t.Fatalf("当前节点「东京 03」可达时应保留当前节点，实际：%+v", res)
	}
}

// 守门：固定节点不可用回退到已手动降权节点时，优先切到健康未降权候选；
// 仅在所有未降权候选均不可用时才兜底固定健康的已降权回退节点。
func TestAutoSwitchFixedFallbackAvoidsDeprioritizedNode(t *testing.T) {
	t.Run("存在健康未降权候选时不得直接固定已降权回退节点", func(t *testing.T) {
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
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "东京 03"); err != nil {
			t.Fatal(err)
		}
		// 模拟固定节点「香港 01」不可用，内核回退到已降权的「东京 03」。
		h.ctrl.mu.Lock()
		g := h.ctrl.proxies["自动选择"]
		g.Fixed = "香港 01"
		g.Now = "东京 03"
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()

		h.s.mu.Lock()
		h.s.state.settings.DisconnectOnSwitch = false
		h.s.state.conns = []model.Connection{
			{ID: "conn-fallback-healthy", Chains: []string{"自动选择", "东京 03"}},
		}
		r.node = "东京 03"
		r.probeNode = "东京 03"
		r.busy = true
		h.s.mu.Unlock()

		_, retrySoon, stale, switched := h.s.autoHandleFixedFallback(
			context.Background(),
			"自动选择",
			"东京 03",
			"东京 03",
			r,
			cfg,
			autoCheckDispatch{probeNode: "东京 03", fixedFallback: "香港 01"},
		)
		if retrySoon || stale || !switched {
			t.Fatalf("应切至健康未降权候选：retrySoon=%v stale=%v switched=%v", retrySoon, stale, switched)
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"]
		closedIDs := append([]string(nil), h.ctrl.closedIDs...)
		h.ctrl.mu.Unlock()
		if got.Now != "美国 05" || got.Fixed != "美国 05" {
			t.Fatalf("存在健康未降权节点时应切换至「美国 05」而非固定已降权的「东京 03」，实际：%+v", got)
		}
		if len(closedIDs) != 0 {
			t.Fatalf("仅因优先级从健康回退节点切至未降权候选且全局断连关闭时不得断开回退节点存量连接，实际关闭：%v", closedIDs)
		}
		h.s.mu.RLock()
		_, faultFixed := h.s.autoFaults["香港 01"]
		h.s.mu.RUnlock()
		if !faultFixed {
			t.Fatal("已失效的原固定节点「香港 01」应记入故障降权")
		}
	})

	t.Run("未降权候选与已降权回退节点均失败时由另一已降权候选接管并清理故障连接", func(t *testing.T) {
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" || node == "东京 03" || node == "美国 05" {
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})
		// 追加第四个成员「新加坡 06」作为另一个已降权候选。
		h.ctrl.mu.Lock()
		g := h.ctrl.proxies["自动选择"]
		g.All = append(g.All, "新加坡 06")
		g.Fixed = "香港 01"
		g.Now = "东京 03"
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.proxies["新加坡 06"] = controller.Proxy{Name: "新加坡 06", Type: "Shadowsocks"}
		pg := h.ctrl.proxies[probeGroup]
		pg.All = append(pg.All, "新加坡 06")
		h.ctrl.proxies[probeGroup] = pg
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()

		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "东京 03"); err != nil {
			t.Fatal(err)
		}
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "新加坡 06"); err != nil {
			t.Fatal(err)
		}
		h.s.mu.Lock()
		h.s.state.settings.DisconnectOnSwitch = false
		h.s.state.conns = []model.Connection{
			{ID: "conn-fallback-broken", Chains: []string{"自动选择", "东京 03"}},
		}
		r.node = "东京 03"
		r.probeNode = "东京 03"
		r.busy = true
		h.s.mu.Unlock()

		_, retrySoon, stale, switched := h.s.autoHandleFixedFallback(
			context.Background(),
			"自动选择",
			"东京 03",
			"东京 03",
			r,
			cfg,
			autoCheckDispatch{probeNode: "东京 03", fixedFallback: "香港 01"},
		)
		if retrySoon || stale || !switched {
			t.Fatalf("应由另一健康已降权候选「新加坡 06」接管：retrySoon=%v stale=%v switched=%v", retrySoon, stale, switched)
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"]
		closedIDs := append([]string(nil), h.ctrl.closedIDs...)
		h.ctrl.mu.Unlock()
		if got.Now != "新加坡 06" || got.Fixed != "新加坡 06" {
			t.Fatalf("期望切向「新加坡 06」，实际：%+v", got)
		}
		if !slices.Contains(closedIDs, "conn-fallback-broken") {
			t.Fatalf("回退节点确认故障后切离应关闭其旧连接，实际关闭：%v", closedIDs)
		}
		h.s.mu.RLock()
		_, faultFallback := h.s.autoFaults["东京 03"]
		h.s.mu.RUnlock()
		if !faultFallback {
			t.Fatal("已确认故障的回退节点「东京 03」应写入 autoFaults")
		}
	})

	t.Run("固定回退所有候选均失败时保留当前节点并补发回退失败提醒", func(t *testing.T) {
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			autoFailConnection(w)
		})
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "东京 03"); err != nil {
			t.Fatal(err)
		}
		h.ctrl.mu.Lock()
		g := h.ctrl.proxies["自动选择"]
		g.Fixed = "香港 01"
		g.Now = "东京 03"
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()
		h.s.TakeNotices()

		h.s.mu.Lock()
		r.node = "东京 03"
		r.probeNode = "东京 03"
		r.busy = true
		h.s.mu.Unlock()

		status, retrySoon, stale, switched := h.s.autoHandleFixedFallback(
			context.Background(),
			"自动选择",
			"东京 03",
			"东京 03",
			r,
			cfg,
			autoCheckDispatch{probeNode: "东京 03", fixedFallback: "香港 01"},
		)
		if retrySoon || stale || switched {
			t.Fatalf("全部失败时不得切换：retrySoon=%v stale=%v switched=%v", retrySoon, stale, switched)
		}
		if status != "没有检测通过的备用节点，保留当前节点" {
			t.Fatalf("全部失败状态文案不符：%q", status)
		}
		ns := h.s.TakeNotices()
		if len(ns) == 0 {
			t.Fatal("固定回退接管全部失败后应补发回退提醒 Notice")
		}
	})

	t.Run("所有未降权候选均不可用时兜底固定健康的已降权回退节点", func(t *testing.T) {
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" || node == "美国 05" {
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "东京 03"); err != nil {
			t.Fatal(err)
		}
		h.ctrl.mu.Lock()
		g := h.ctrl.proxies["自动选择"]
		g.Fixed = "香港 01"
		g.Now = "东京 03"
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()

		h.s.mu.Lock()
		r.node = "东京 03"
		r.probeNode = "东京 03"
		r.busy = true
		h.s.mu.Unlock()

		_, retrySoon, stale, switched := h.s.autoHandleFixedFallback(
			context.Background(),
			"自动选择",
			"东京 03",
			"东京 03",
			r,
			cfg,
			autoCheckDispatch{probeNode: "东京 03", fixedFallback: "香港 01"},
		)
		if retrySoon || stale || !switched {
			t.Fatalf("未降权候选全部不可用时应兜底固定回退节点：retrySoon=%v stale=%v switched=%v", retrySoon, stale, switched)
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"]
		h.ctrl.mu.Unlock()
		if got.Now != "东京 03" || got.Fixed != "东京 03" {
			t.Fatalf("未降权候选全败后应兜底固定「东京 03」，实际：%+v", got)
		}
	})
}

// 守门：延迟劣化体验择优在当前节点仍可用时绝不主动切换到手动降权节点。
func TestAutoSwitchDegradedSwitchSkipsDeprioritizedNodes(t *testing.T) {
	h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
		h.ctrl.mu.Lock()
		node := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		if node == "美国 05" {
			autoFailConnection(w)
			return
		}
		w.WriteHeader(204)
	})
	if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "东京 03"); err != nil {
		t.Fatal(err)
	}
	h.s.mu.Lock()
	r.node = "香港 01"
	r.probeNode = "香港 01"
	r.busy = true
	h.s.mu.Unlock()

	_, retrySoon, stale, switched := h.s.autoTryDegradedSwitch(
		context.Background(),
		"自动选择",
		"香港 01",
		"香港 01",
		900,
		r,
		cfg,
		autoCheckDispatch{probeNode: "香港 01", fromSlowTTFB: true},
	)
	if retrySoon || stale || switched {
		t.Fatalf("体验择优不得切换到手动降权节点：retrySoon=%v stale=%v switched=%v", retrySoon, stale, switched)
	}
	h.ctrl.mu.Lock()
	got := h.ctrl.proxies["自动选择"]
	h.ctrl.mu.Unlock()
	if got.Now != "香港 01" {
		t.Fatalf("应保留当前节点「香港 01」，实际：%q", got.Now)
	}
}

// 守门：下载低速切换时，若存在未降权候选仅因 5 分钟下载冷却跳过且其近期有效样本速度达标，
// 不得穿透切换到手动降权节点；若冷却缓存已确认低速且无其他可用未降权节点，才允许兜底切换。
func TestAutoSwitchBandwidthCoolingHealthyNormalBlocksDeprioritized(t *testing.T) {
	runCase := func(t *testing.T, cachedTokyoSpeed int64, wantNode string, wantUSDownload bool) {
		t.Helper()
		payload := make([]byte, autoDownloadBytes)
		var usDownloads atomic.Int32
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/file" {
				h.ctrl.mu.Lock()
				node := h.ctrl.proxies[probeGroup].Now
				h.ctrl.mu.Unlock()
				if node == "美国 05" {
					usDownloads.Add(1)
				}
				w.Header().Set("Content-Type", "application/octet-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(payload)
				return
			}
			w.WriteHeader(204)
		})
		now := time.Unix(30000, 0)
		h.s.d.now = func() time.Time { return now }
		cfg.DownloadCount = 1
		cfg.LowSpeedKiB = 500
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.mu.Unlock()

		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		h.s.mu.Lock()
		r.node = "香港 01"
		r.probeNode = "香港 01"
		r.busy = true
		r.lowSince = now.Add(-time.Minute)
		r.retryReason = "下载速度持续低于阈值"
		r.retryProbeNode = "香港 01"
		// 预置未降权节点「东京 03」处于 5 分钟下载冷却期（已过 30 秒短复用窗，仍在 5 分钟冷却内）。
		h.s.autoDownloads = map[string]autoDownloadResult{
			"东京 03": {at: now.Add(-2 * time.Minute), speed: cachedTokyoSpeed},
		}
		h.s.mu.Unlock()

		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
			probeNode:      "香港 01",
			low:            true,
			retryReason:    "下载速度持续低于阈值",
			retryProbeNode: "香港 01",
			lowGen:         r.lowGen,
		})

		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"].Now
		h.ctrl.mu.Unlock()
		if got != wantNode {
			t.Fatalf("冷却样本速度 %d B/s 时期望节点为 %q，实际为 %q", cachedTokyoSpeed, wantNode, got)
		}
		if gotUS := usDownloads.Load() > 0; gotUS != wantUSDownload {
			t.Fatalf("冷却样本速度 %d B/s 时是否探测已降权节点「美国 05」=%v，期望=%v", cachedTokyoSpeed, gotUS, wantUSDownload)
		}
	}

	t.Run("未降权节点冷却期样本达标时禁止穿透切到已降权节点", func(t *testing.T) {
		payload := make([]byte, autoDownloadBytes)
		var usDownloads atomic.Int32
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/file" {
				h.ctrl.mu.Lock()
				node := h.ctrl.proxies[probeGroup].Now
				h.ctrl.mu.Unlock()
				if node == "美国 05" {
					usDownloads.Add(1)
				}
				w.Header().Set("Content-Type", "application/octet-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(payload)
				return
			}
			w.WriteHeader(204)
		})
		now := time.Unix(30000, 0)
		h.s.d.now = func() time.Time { return now }
		cfg.DownloadCount = 1
		cfg.LowSpeedKiB = 500
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.mu.Unlock()

		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		h.s.mu.Lock()
		r.node = "香港 01"
		r.probeNode = "香港 01"
		r.busy = true
		r.lowSince = now.Add(-time.Minute)
		r.retryReason = "下载速度持续低于阈值"
		r.retryProbeNode = "香港 01"
		// 预置未降权节点「东京 03」处于 5 分钟下载冷却期且近期有效样本速度达标（2 MiB/s）。
		h.s.autoDownloads = map[string]autoDownloadResult{
			"东京 03": {at: now.Add(-2 * time.Minute), speed: 2 << 20},
		}
		h.s.mu.Unlock()
		h.s.ClearAppLogs()

		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
			probeNode:      "香港 01",
			low:            true,
			retryReason:    "下载速度持续低于阈值",
			retryProbeNode: "香港 01",
			lowGen:         r.lowGen,
		})

		h.ctrl.mu.Lock()
		gotNode := h.ctrl.proxies["自动选择"].Now
		h.ctrl.mu.Unlock()
		if gotNode != "香港 01" {
			t.Fatalf("普通候选冷却达标时应保留当前节点「香港 01」，实际为 %q", gotNode)
		}
		if usDownloads.Load() != 0 {
			t.Fatalf("普通候选冷却达标时不得探测降权节点「美国 05」，实际探测 %d 次", usDownloads.Load())
		}
		const wantStatus = "备用节点下载检测冷却，本次保留当前节点"
		h.s.mu.RLock()
		gotStatus := r.status
		gotPending := r.errorPending
		gotRetryReason := r.retryReason
		gotRetryNode := r.retryProbeNode
		h.s.mu.RUnlock()
		if gotStatus != wantStatus {
			t.Fatalf("备用冷却拦截降权时状态应为 %q，实际为 %q", wantStatus, gotStatus)
		}
		if !gotPending || gotRetryReason != "下载速度持续低于阈值" || gotRetryNode != "香港 01" {
			t.Fatalf("备用冷却拦截后应保留后续重试登记：pending=%v reason=%q node=%q", gotPending, gotRetryReason, gotRetryNode)
		}
		// 核验新独立状态键不会因当前出口「香港 01」未处于下载冷却而被 Proxies() 或 autoObserveLocked 误过滤/清空。
		snap := h.s.Proxies()
		var snapStatus string
		for _, g := range snap.Groups {
			if g.Name == "自动选择" {
				snapStatus = g.AutoSwitchStatus
				break
			}
		}
		if snapStatus != wantStatus {
			t.Fatalf("Proxies() 应原样透出 %q，实际为 %q", wantStatus, snapStatus)
		}
		h.s.mu.Lock()
		h.s.autoObserveLocked(now.Add(time.Second), nil)
		afterObserve := r.status
		h.s.mu.Unlock()
		if afterObserve != wantStatus {
			t.Fatalf("当前出口未冷却时 autoObserveLocked 不得清除备用冷却状态：期望 %q，实际 %q", wantStatus, afterObserve)
		}
		// 核验仅输出 info 日志，不输出全败文案或 warning 告警。
		var sawInfo bool
		for _, entry := range h.s.AppLogs() {
			if strings.Contains(entry.Payload, "没有检测通过的备用节点") {
				t.Fatalf("备用冷却拦截时不得输出无可用备用节点日志：%s", entry.Payload)
			}
			if strings.Contains(entry.Payload, wantStatus) {
				if entry.Level == "warning" {
					t.Fatalf("备用冷却拦截时不得按 warning 级别告警：%s", entry.Payload)
				}
				sawInfo = true
			}
		}
		if !sawInfo {
			t.Fatalf("应记录包含 %q 的 info 日志，实际日志：%v", wantStatus, h.s.AppLogs())
		}
	})

	t.Run("未降权节点冷却期样本已确认低速时允许兜底切到已降权节点", func(t *testing.T) {
		runCase(t, 100<<10, "美国 05", true)
	})

	t.Run("重算次轮冷却失效且全部候选失败时重置冷却标记并回落无可用备用告警", func(t *testing.T) {
		now := time.Unix(30000, 0)
		var nowMu sync.Mutex
		var triggeredReeval atomic.Bool
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/file" {
				h.ctrl.mu.Lock()
				node := h.ctrl.proxies[probeGroup].Now
				h.ctrl.mu.Unlock()
				// 首轮探测另一普通节点「新加坡 06」时，推进时钟令「东京 03」冷却过期并取消「美国 05」降权以触发重筛。
				if node == "新加坡 06" && triggeredReeval.CompareAndSwap(false, true) {
					nowMu.Lock()
					now = now.Add(6 * time.Minute)
					nowMu.Unlock()
					_ = h.s.ClearAutoSwitchNodeDeprioritized("自动选择", "美国 05")
				}
				// 所有候选下载测试统一按网络断连失败（ok=false, err=nil），验证次轮重算不得残留上一轮的 hasCoolingHealthyNormal 标记。
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})
		h.s.d.now = func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return now
		}
		cfg.DownloadCount = 1
		cfg.LowSpeedKiB = 500
		h.ctrl.mu.Lock()
		g := h.ctrl.proxies["自动选择"]
		g.All = []string{"香港 01", "东京 03", "新加坡 06", "美国 05"}
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.proxies["新加坡 06"] = controller.Proxy{
			Name: "新加坡 06",
			Type: "Shadowsocks",
		}
		pg := h.ctrl.proxies[probeGroup]
		pg.All = append(pg.All, "新加坡 06")
		h.ctrl.proxies[probeGroup] = pg
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()

		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.mu.Unlock()
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		h.s.mu.Lock()
		r = h.s.autoRuns["自动选择"]
		r.node = "香港 01"
		r.probeNode = "香港 01"
		r.busy = true
		r.lowSince = now.Add(-time.Minute)
		r.retryReason = "下载速度持续低于阈值"
		r.retryProbeNode = "香港 01"
		// 首轮让「东京 03」命中 5 分钟下载冷却且样本达标；探测「新加坡 06」时冷却将过期并触发重算。
		h.s.autoDownloads = map[string]autoDownloadResult{
			"东京 03": {at: now.Add(-2 * time.Minute), speed: 2 << 20},
		}
		h.s.mu.Unlock()
		h.s.ClearAppLogs()

		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
			probeNode:      "香港 01",
			low:            true,
			retryReason:    "下载速度持续低于阈值",
			retryProbeNode: "香港 01",
			lowGen:         r.lowGen,
		})

		if !triggeredReeval.Load() {
			t.Fatal("测试前置未触发重算路径")
		}
		h.s.mu.RLock()
		gotStatus := r.status
		h.s.mu.RUnlock()
		const wantFailStatus = "没有检测通过的备用节点，保留当前节点"
		if gotStatus != wantFailStatus {
			t.Fatalf("次轮重算所有候选均实测失败后状态应回落为 %q，实际为 %q", wantFailStatus, gotStatus)
		}
		var sawWarn bool
		for _, entry := range h.s.AppLogs() {
			if strings.Contains(entry.Payload, wantFailStatus) && entry.Level == "warning" {
				sawWarn = true
				break
			}
		}
		if !sawWarn {
			t.Fatalf("次轮全部实测失败后应输出 warning 告警日志，实际日志：%v", h.s.AppLogs())
		}
	})
}

// 守门（LF-02）：探测期间新增手动降权时，提交前版本复核必须拒绝旧决策并重新评估，不得切向新降权节点。
func TestAutoSwitchDeprioritizeMidProbeAbandonsStaleCommit(t *testing.T) {
	t.Run("体验择优探测候选期间将该候选降权时放弃提交", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "美国 05" {
				autoFailConnection(w)
				return
			}
			if node == "东京 03" {
				once.Do(func() {
					close(entered)
					<-release
				})
			}
			w.WriteHeader(204)
		})
		h.s.mu.Lock()
		r.node = "香港 01"
		r.probeNode = "香港 01"
		r.busy = true
		h.s.mu.Unlock()

		done := make(chan bool, 1)
		go func() {
			_, _, _, switched := h.s.autoTryDegradedSwitch(
				context.Background(),
				"自动选择",
				"香港 01",
				"香港 01",
				900,
				r,
				cfg,
				autoCheckDispatch{probeNode: "香港 01", fromSlowTTFB: true},
			)
			done <- switched
		}()

		<-entered
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "东京 03"); err != nil {
			t.Fatal(err)
		}
		close(release)

		if switched := <-done; switched {
			t.Fatal("探测期间将候选降权后，旧体验择优任务不得继续提交该节点")
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"].Now
		h.ctrl.mu.Unlock()
		if got != "香港 01" {
			t.Fatalf("应保留当前节点「香港 01」，实际：%q", got)
		}
	})

	t.Run("固定回退首轮探测候选期间将其降权时放弃旧决策并重算", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" {
				autoFailConnection(w)
				return
			}
			if node == "美国 05" {
				once.Do(func() {
					close(entered)
					<-release
				})
			}
			w.WriteHeader(204)
		})
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "东京 03"); err != nil {
			t.Fatal(err)
		}
		h.ctrl.mu.Lock()
		g := h.ctrl.proxies["自动选择"]
		g.Fixed = "香港 01"
		g.Now = "东京 03"
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()

		h.s.mu.Lock()
		r.node = "东京 03"
		r.probeNode = "东京 03"
		r.busy = true
		h.s.mu.Unlock()

		done := make(chan bool, 1)
		go func() {
			_, _, _, switched := h.s.autoHandleFixedFallback(
				context.Background(),
				"自动选择",
				"东京 03",
				"东京 03",
				r,
				cfg,
				autoCheckDispatch{probeNode: "东京 03", fixedFallback: "香港 01"},
			)
			done <- switched
		}()

		<-entered
		// 在「美国 05」响应前将其也降权，重算后无未降权节点，应就地兜底固定健康的回退节点「东京 03」。
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		close(release)

		if switched := <-done; !switched {
			t.Fatal("重算后应兜底固定健康的回退节点「东京 03」")
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"]
		h.ctrl.mu.Unlock()
		if got.Now != "东京 03" || got.Fixed != "东京 03" {
			t.Fatalf("候选「美国 05」在探测期间被降权后不得提交它，应兜底固定「东京 03」，实际：%+v", got)
		}
	})
}

// 守门（LF-03）：固定回退探测已降权回退节点期间取消另一候选降权时，无论回退节点健康或失败均不得漏掉刚恢复优先级的候选。
func TestAutoSwitchFixedFallbackClearDeprioritizeMidProbe(t *testing.T) {
	for _, tc := range []struct {
		name           string
		fallbackOK     bool
		wantDisconnect bool
	}{
		{name: "回退节点健康时重算切向刚恢复的普通候选且不断健康连接", fallbackOK: true, wantDisconnect: false},
		{name: "回退节点失败时重算切向刚恢复的普通候选且不误报无备用", fallbackOK: false, wantDisconnect: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once
			h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
				h.ctrl.mu.Lock()
				node := h.ctrl.proxies[probeGroup].Now
				h.ctrl.mu.Unlock()
				if node == "香港 01" {
					autoFailConnection(w)
					return
				}
				if node == "东京 03" {
					once.Do(func() {
						close(entered)
						<-release
					})
					if !tc.fallbackOK {
						autoFailConnection(w)
						return
					}
				}
				w.WriteHeader(204)
			})
			// 初始状态下回退节点「东京 03」和候选「美国 05」均已降权。
			if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "东京 03"); err != nil {
				t.Fatal(err)
			}
			if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
				t.Fatal(err)
			}
			h.ctrl.mu.Lock()
			g := h.ctrl.proxies["自动选择"]
			g.Fixed = "香港 01"
			g.Now = "东京 03"
			h.ctrl.proxies["自动选择"] = g
			h.ctrl.mu.Unlock()
			h.s.refreshProxies()

			h.s.mu.Lock()
			h.s.state.settings.DisconnectOnSwitch = false
			h.s.state.conns = []model.Connection{
				{ID: "conn-fallback-mid", Chains: []string{"自动选择", "东京 03"}},
			}
			r.node = "东京 03"
			r.probeNode = "东京 03"
			r.busy = true
			h.s.mu.Unlock()

			done := make(chan bool, 1)
			go func() {
				_, _, _, switched := h.s.autoHandleFixedFallback(
					context.Background(),
					"自动选择",
					"东京 03",
					"东京 03",
					r,
					cfg,
					autoCheckDispatch{probeNode: "东京 03", fixedFallback: "香港 01"},
				)
				done <- switched
			}()

			<-entered
			// 探测回退节点「东京 03」期间恢复「美国 05」为普通节点。
			if err := h.s.ClearAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
				t.Fatal(err)
			}
			close(release)

			if switched := <-done; !switched {
				t.Fatal("恢复普通候选后应成功切换至「美国 05」")
			}
			h.ctrl.mu.Lock()
			got := h.ctrl.proxies["自动选择"]
			closedIDs := append([]string(nil), h.ctrl.closedIDs...)
			h.ctrl.mu.Unlock()
			if got.Now != "美国 05" || got.Fixed != "美国 05" {
				t.Fatalf("应切向刚恢复优先级的「美国 05」，实际：%+v", got)
			}
			gotDisconnected := slices.Contains(closedIDs, "conn-fallback-mid")
			if gotDisconnected != tc.wantDisconnect {
				t.Fatalf("断开回退节点连接=%v，期望=%v，closedIDs=%v", gotDisconnected, tc.wantDisconnect, closedIDs)
			}
			// 守门（R2-A-02）：回退节点探测失败后即使因版本变化触发重算并切向恢复的普通候选，
			// 也必须记入 autoFaults；回退节点健康时不得记入 autoFaults。
			h.s.mu.RLock()
			_, tokyoFaulted := h.s.autoFaults["东京 03"]
			h.s.mu.RUnlock()
			if tokyoFaulted == tc.fallbackOK {
				t.Fatalf("回退节点「东京 03」autoFaults=%v，期望=%v（fallbackOK=%v）", tokyoFaulted, !tc.fallbackOK, tc.fallbackOK)
			}
		})
	}

	t.Run("普通回退节点探测失败期间被用户降权触发重算时仍记录出口autoFaults", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" {
				autoFailConnection(w)
				return
			}
			if node == "东京 03" {
				once.Do(func() {
					close(entered)
					<-release
				})
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})
		h.ctrl.mu.Lock()
		g := h.ctrl.proxies["自动选择"]
		g.Fixed = "香港 01"
		g.Now = "东京 03"
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()

		h.s.mu.Lock()
		r.node = "东京 03"
		r.probeNode = "东京 03"
		r.busy = true
		h.s.mu.Unlock()

		done := make(chan bool, 1)
		go func() {
			_, _, _, switched := h.s.autoHandleFixedFallback(
				context.Background(),
				"自动选择",
				"东京 03",
				"东京 03",
				r,
				cfg,
				autoCheckDispatch{probeNode: "东京 03", fixedFallback: "香港 01"},
			)
			done <- switched
		}()

		<-entered
		// 在未降权回退节点「东京 03」探测失败返回前将其手动降权，迫使重算进入 probeDep 分支并切向「美国 05」。
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "东京 03"); err != nil {
			t.Fatal(err)
		}
		close(release)

		if switched := <-done; !switched {
			t.Fatal("重算后应切换至健康普通候选「美国 05」")
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"]
		h.ctrl.mu.Unlock()
		if got.Now != "美国 05" || got.Fixed != "美国 05" {
			t.Fatalf("期望切换至「美国 05」，实际：%+v", got)
		}
		h.s.mu.RLock()
		_, tokyoFaulted := h.s.autoFaults["东京 03"]
		h.s.mu.RUnlock()
		if !tokyoFaulted {
			t.Fatal("探测失败期间由普通转为降权触发重算后，不得漏记失败回退出口「东京 03」的 autoFaults")
		}
	})
}

// 守门（LF-04）：目标级差分按节点整体可用性语义跳过手动降权节点；
// 硬超时快速路径未切换后仍会落回常规确认，在整节点确认故障且无普通节点可用时合法兜底切向降权节点。
func TestAutoSwitchTargetDiffSkipsDeprioritizedAndPreservesFullFaultFallback(t *testing.T) {
	t.Run("常规目标差分跳过手动降权节点", func(t *testing.T) {
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(204)
		})
		h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			// 仅已降权节点「美国 05」可达该目标，普通节点均不可达。
			if node == "美国 05" {
				return 30, nil
			}
			return -1, nil
		}
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		h.s.mu.Lock()
		r.node = "香港 01"
		r.probeNode = "香港 01"
		r.busy = true
		h.s.mu.Unlock()

		_, retrySoon, stale, switched := h.s.autoHandleTargetDiff(
			context.Background(),
			"自动选择",
			"香港 01",
			"香港 01",
			r,
			cfg,
			autoCheckDispatch{probeNode: "香港 01", fromLog: true, target: "example.com:443"},
		)
		if retrySoon || stale || switched {
			t.Fatalf("单目标不可达时不得切向手动降权节点：retrySoon=%v stale=%v switched=%v", retrySoon, stale, switched)
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"].Now
		h.ctrl.mu.Unlock()
		if got != "香港 01" {
			t.Fatalf("应保留当前节点「香港 01」，实际：%q", got)
		}
	})

	t.Run("硬超时入口：当前节点通用健康时不切降权，整节点故障时落回常规确认合法兜底", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			currentDead bool
			wantNode    string
		}{
			{name: "当前节点通用健康仅单目标超时不切降权", currentDead: false, wantNode: "香港 01"},
			{name: "当前节点整节点故障且无普通节点可用时合法兜底切向降权", currentDead: true, wantNode: "美国 05"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
					h.ctrl.mu.Lock()
					node := h.ctrl.proxies[probeGroup].Now
					h.ctrl.mu.Unlock()
					if node == "东京 03" || (tc.currentDead && node == "香港 01") {
						autoFailConnection(w)
						return
					}
					w.WriteHeader(204)
				})
				cfg.FailureCount = 1
				h.s.mu.Lock()
				h.s.state.settings.AutoSwitch = cfg
				h.s.mu.Unlock()
				h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
					h.ctrl.mu.Lock()
					node := h.ctrl.proxies[probeGroup].Now
					h.ctrl.mu.Unlock()
					if node == "美国 05" {
						return 30, nil
					}
					return -1, nil
				}
				if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
					t.Fatal(err)
				}
				h.s.mu.Lock()
				r.node = "香港 01"
				r.probeNode = "香港 01"
				r.busy = true
				h.s.mu.Unlock()

				h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
					probeNode:   "香港 01",
					fromLog:     true,
					hardFailure: true,
					target:      "example.com:443",
				})

				h.ctrl.mu.Lock()
				got := h.ctrl.proxies["自动选择"].Now
				h.ctrl.mu.Unlock()
				if got != tc.wantNode {
					t.Fatalf("期望节点 %q，实际 %q", tc.wantNode, got)
				}
			})
		}
	})
}

// 守门（LF-05）：带宽候选循环中已有冷却达标普通节点时，遇到中途降权节点或后方恢复为普通节点时不得 break 截断漏探。
func TestAutoSwitchBandwidthCoolingContinuesPastMidLoopDeprioritized(t *testing.T) {
	payload := make([]byte, autoDownloadBytes)
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
		h.ctrl.mu.Lock()
		node := h.ctrl.proxies[probeGroup].Now
		h.ctrl.mu.Unlock()
		if req.URL.Path == "/file" {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			return
		}
		if node == "东京 03" {
			once.Do(func() {
				close(entered)
				<-release
			})
		}
		w.WriteHeader(204)
	})
	// 追加第四个候选「新加坡 06」，形成顺序：东京 03（冷却达标）→ 美国 05（探测期间被降权）→ 新加坡 06（健康普通节点）。
	h.ctrl.mu.Lock()
	g := h.ctrl.proxies["自动选择"]
	g.All = append(g.All, "新加坡 06")
	h.ctrl.proxies["自动选择"] = g
	h.ctrl.proxies["新加坡 06"] = controller.Proxy{Name: "新加坡 06", Type: "Shadowsocks"}
	pg := h.ctrl.proxies[probeGroup]
	pg.All = append(pg.All, "新加坡 06")
	h.ctrl.proxies[probeGroup] = pg
	h.ctrl.mu.Unlock()
	h.s.refreshProxies()

	now := time.Unix(32000, 0)
	h.s.d.now = func() time.Time { return now }
	cfg.DownloadCount = 1
	cfg.LowSpeedKiB = 500
	h.s.mu.Lock()
	h.s.state.settings.AutoSwitch = cfg
	r.node = "香港 01"
	r.probeNode = "香港 01"
	r.busy = true
	r.lowSince = now.Add(-time.Minute)
	r.retryReason = "下载速度持续低于阈值"
	r.retryProbeNode = "香港 01"
	h.s.autoDownloads = map[string]autoDownloadResult{
		"东京 03": {at: now.Add(-2 * time.Minute), speed: 2 << 20},
	}
	h.s.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
			probeNode:      "香港 01",
			low:            true,
			retryReason:    "下载速度持续低于阈值",
			retryProbeNode: "香港 01",
			lowGen:         r.lowGen,
		})
	}()

	<-entered
	// 列表生成后将「美国 05」降权；遍历到它时不得 break，应继续探测后方普通节点「新加坡 06」并接管。
	if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
		t.Fatal(err)
	}
	close(release)
	<-done

	h.ctrl.mu.Lock()
	got := h.ctrl.proxies["自动选择"].Now
	h.ctrl.mu.Unlock()
	if got != "新加坡 06" {
		t.Fatalf("遇到中途降权节点「美国 05」后不得提前 break，应由后方健康普通节点「新加坡 06」接管，实际：%q", got)
	}
}

// 守门（LF-06 & LF-07）：覆盖 30 秒短复用、恰满 30 秒冷却、5 分钟跨界原子判断、恰满 5 分钟复测以及缓存错误超 30 秒重测。
func TestAutoSwitchBandwidthCoolingTimeBoundaries(t *testing.T) {
	t.Run("跨 5 分钟边界时命中冷却仍基于同一快照阻止穿透降权节点", func(t *testing.T) {
		payload := make([]byte, autoDownloadBytes)
		var usDownloads atomic.Int32
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/file" {
				h.ctrl.mu.Lock()
				node := h.ctrl.proxies[probeGroup].Now
				h.ctrl.mu.Unlock()
				if node == "美国 05" {
					usDownloads.Add(1)
				}
				w.Header().Set("Content-Type", "application/octet-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(payload)
				return
			}
			w.WriteHeader(204)
		})
		sampleAt := time.Unix(40000, 0)
		// 第一次读钟为 4m59s（命中冷却），之后推进到 5m01s（若存在二次读钟会误判样本过期）。
		var clockCalls atomic.Int32
		h.s.d.now = func() time.Time {
			if clockCalls.Add(1) <= 2 {
				return sampleAt.Add(autoDownloadCooldown - time.Second)
			}
			return sampleAt.Add(autoDownloadCooldown + time.Second)
		}
		cfg.DownloadCount = 1
		cfg.LowSpeedKiB = 500
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.mu.Unlock()
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		h.s.mu.Lock()
		r.node = "香港 01"
		r.probeNode = "香港 01"
		r.busy = true
		r.lowSince = sampleAt
		r.retryReason = "下载速度持续低于阈值"
		r.retryProbeNode = "香港 01"
		h.s.autoDownloads = map[string]autoDownloadResult{
			"东京 03": {at: sampleAt, speed: 2 << 20},
		}
		h.s.mu.Unlock()

		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
			probeNode:      "香港 01",
			low:            true,
			retryReason:    "下载速度持续低于阈值",
			retryProbeNode: "香港 01",
			lowGen:         r.lowGen,
		})

		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"].Now
		h.ctrl.mu.Unlock()
		if got != "香港 01" || usDownloads.Load() != 0 {
			t.Fatalf("跨 5 分钟边界命中冷却时不得穿透切向降权节点：got=%q usDownloads=%d", got, usDownloads.Load())
		}
	})

	for _, tc := range []struct {
		name           string
		age            time.Duration
		cachedErr      error
		wantNode       string
		wantTokyoDowns int32
	}{
		{name: "30 秒内达标样本直接复用切换不重复下载", age: 29 * time.Second, wantNode: "东京 03", wantTokyoDowns: 0},
		{name: "恰满 30 秒进入 5 分钟冷却并阻止穿透降权节点", age: 30 * time.Second, wantNode: "香港 01", wantTokyoDowns: 0},
		{name: "恰满 5 分钟到期立即复测普通节点并切换", age: autoDownloadCooldown, wantNode: "东京 03", wantTokyoDowns: 1},
		{name: "缓存错误超过 30 秒不进冷却直接重测并切换", age: 31 * time.Second, cachedErr: errors.New("测试源错误"), wantNode: "东京 03", wantTokyoDowns: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := make([]byte, autoDownloadBytes)
			var tokyoDownloads atomic.Int32
			h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
				if req.URL.Path == "/file" {
					h.ctrl.mu.Lock()
					node := h.ctrl.proxies[probeGroup].Now
					h.ctrl.mu.Unlock()
					if node == "东京 03" {
						tokyoDownloads.Add(1)
					}
					w.Header().Set("Content-Type", "application/octet-stream")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(payload)
					return
				}
				w.WriteHeader(204)
			})
			now := time.Unix(45000, 0)
			h.s.d.now = func() time.Time { return now }
			cfg.DownloadCount = 1
			cfg.LowSpeedKiB = 500
			h.s.mu.Lock()
			h.s.state.settings.AutoSwitch = cfg
			h.s.mu.Unlock()
			if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
				t.Fatal(err)
			}
			h.s.mu.Lock()
			r.node = "香港 01"
			r.probeNode = "香港 01"
			r.busy = true
			r.lowSince = now.Add(-time.Minute)
			r.retryReason = "下载速度持续低于阈值"
			r.retryProbeNode = "香港 01"
			h.s.autoDownloads = map[string]autoDownloadResult{
				"东京 03": {at: now.Add(-tc.age), speed: 2 << 20, err: tc.cachedErr},
			}
			h.s.mu.Unlock()

			h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
				probeNode:      "香港 01",
				low:            true,
				retryReason:    "下载速度持续低于阈值",
				retryProbeNode: "香港 01",
				lowGen:         r.lowGen,
			})

			h.ctrl.mu.Lock()
			got := h.ctrl.proxies["自动选择"].Now
			h.ctrl.mu.Unlock()
			if got != tc.wantNode {
				t.Fatalf("期望节点 %q，实际 %q", tc.wantNode, got)
			}
			if tokyoDownloads.Load() != tc.wantTokyoDowns {
				t.Fatalf("期望「东京 03」下载次数 %d，实际 %d", tc.wantTokyoDowns, tokyoDownloads.Load())
			}
		})
	}
}

// 守门（R1-A-01）：实际取消节点降权时清空本组 deadTargets 负缓存（保留他组负缓存与各节点 targetFailures），
// 且 autoRunTargetDiff 末尾版本复核与写入负缓存位于同一临界区，避免旧任务在清空后回写过期死站缓存。
func TestAutoSwitchClearDeprioritizedInvalidatesDeadTargetsAndBlocksStaleBackfill(t *testing.T) {
	t.Run("取消降权后在负缓存到期前重送同目标失败日志，恢复节点可接管且不影响他组与节点冷却", func(t *testing.T) {
		h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(204)
		})
		now := time.Unix(50000, 0)
		h.s.d.now = func() time.Time { return now }

		// 额外配置一个启用自动切换的分组，验证取消降权仅清理本组 deadTargets。
		h.ctrl.mu.Lock()
		h.ctrl.proxies["备用组"] = controller.Proxy{
			Name: "备用组",
			Type: "URLTest",
			Now:  "香港 01",
			All:  []string{"香港 01", "东京 03"},
		}
		h.ctrl.mu.Unlock()
		cfg.Groups = []string{"自动选择", "备用组"}
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		otherRun := &autoSwitchRun{node: "香港 01"}
		otherRun.recordDeadTarget(now, "example.com:443")
		h.s.autoRuns["备用组"] = otherRun
		h.s.mu.Unlock()
		h.s.refreshProxies()

		h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "美国 05" {
				return 25, nil
			}
			return -1, nil
		}
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}

		// 第 1 次：美国 05 已降权被跳过，东京 03 实测失败，组内写入死站负缓存与东京节点-目标冷却。
		h.s.mu.Lock()
		r.node = "香港 01"
		r.probeNode = "香港 01"
		r.busy = true
		h.s.mu.Unlock()
		res := h.s.autoRunTargetDiff(context.Background(), "自动选择", "香港 01", "香港 01", r, cfg, autoCheckDispatch{
			probeNode: "香港 01",
			fromLog:   true,
			target:    "example.com:443",
		})
		if res.switched {
			t.Fatalf("降权期间不应切换：%+v", res)
		}
		h.s.mu.Lock()
		r.busy = false
		r.cooldown = now.Add(time.Duration(cfg.CooldownSeconds) * time.Second)
		deadBefore := r.deadTargetCooling(now.Add(2*time.Minute), "example.com:443")
		tokyoCoolingBefore := r.targetFailureCooling(now.Add(2*time.Minute), "东京 03", "example.com:443")
		h.s.mu.Unlock()
		if !deadBefore || !tokyoCoolingBefore {
			t.Fatalf("首次差分后应写入组死站缓存与节点失败冷却：dead=%v tokyoCooling=%v", deadBefore, tokyoCoolingBefore)
		}

		// 推进至分组冷却结束、10 分钟负缓存尚未到期：未取消降权前日志应仍被死站负缓存过滤。
		now = now.Add(2 * time.Minute)
		h.s.mu.Lock()
		h.s.autoLogLocked("warning", autoDialFailure)
		logSeqBeforeClear := r.logSeq
		h.s.mu.Unlock()
		if logSeqBeforeClear != 0 {
			t.Fatalf("未取消降权时负缓存应继续拦截重复日志，实际 logSeq=%d", logSeqBeforeClear)
		}

		// 取消「美国 05」降权：仅清空「自动选择」的 deadTargets，保留「东京 03」冷却与「备用组」死站缓存。
		if err := h.s.ClearAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		h.s.mu.Lock()
		deadAfter := r.deadTargetCooling(now, "example.com:443")
		tokyoCoolingAfter := r.targetFailureCooling(now, "东京 03", "example.com:443")
		otherDeadAfter := otherRun.deadTargetCooling(now, "example.com:443")
		h.s.mu.Unlock()
		if deadAfter {
			t.Fatal("取消降权后应立即清空本组 deadTargets 负缓存")
		}
		if !tokyoCoolingAfter {
			t.Fatal("取消降权应保留各节点独立的 targetFailures 冷却记录")
		}
		if !otherDeadAfter {
			t.Fatal("取消降权不得清除其他分组的 deadTargets 负缓存")
		}

		// 再次送入同目标拨号失败日志并触发观察，「美国 05」应被探测并接管。
		h.s.mu.Lock()
		h.s.autoLogLocked("warning", autoDialFailure)
		logSeqAfterClear := r.logSeq
		h.s.autoObserveWithClosedLocked(now.Add(time.Second), nil, nil)
		h.s.mu.Unlock()
		if logSeqAfterClear == 0 {
			t.Fatal("清空本组负缓存后应重新接收同目标失败日志")
		}
		waitAutoRunIdle(t, h.s, "自动选择")

		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"].Now
		h.ctrl.mu.Unlock()
		if got != "美国 05" {
			t.Fatalf("取消降权后应由「美国 05」探测并接管，实际：%q", got)
		}
	})

	t.Run("并发取消降权时旧任务同锁复核版本，不得回写过期死站负缓存且重算切向恢复节点", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(204)
		})
		now := time.Unix(51000, 0)
		h.s.d.now = func() time.Time { return now }
		h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "东京 03" {
				once.Do(func() {
					close(entered)
					<-release
				})
				return -1, nil
			}
			if node == "美国 05" {
				return 20, nil
			}
			return -1, nil
		}
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		h.s.mu.Lock()
		r.node = "香港 01"
		r.probeNode = "香港 01"
		r.busy = true
		h.s.mu.Unlock()

		done := make(chan targetDiffResult, 1)
		go func() {
			done <- h.s.autoRunTargetDiff(context.Background(), "自动选择", "香港 01", "香港 01", r, cfg, autoCheckDispatch{
				probeNode: "香港 01",
				fromLog:   true,
				target:    "race.example:443",
			})
		}()

		<-entered
		if err := h.s.ClearAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		close(release)

		res := <-done
		if !res.switched {
			t.Fatalf("探测期间取消「美国 05」降权后应重算并切换，而非写入死站负缓存退出：%+v", res)
		}
		h.s.mu.Lock()
		dead := r.deadTargetCooling(now, "race.example:443")
		h.s.mu.Unlock()
		if dead {
			t.Fatal("版本变化后旧任务不得回写 deadTargets 负缓存")
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"].Now
		h.ctrl.mu.Unlock()
		if got != "美国 05" {
			t.Fatalf("期望重算切向「美国 05」，实际：%q", got)
		}
	})
}

// 守门（R1-A-02）：降权变化触发重算时，目标差分（8 次）与体验择优（3 次）严守单次任务总探测配额；
// 固定回退跨重算复用已确定候选结果并在 !probeDep 分支提前复核版本；目标差分保留本任务有效失败证据不漏写 deadTargets。
func TestAutoSwitchDeprioritizeReevalRespectsProbeBudgetsAndEvidence(t *testing.T) {
	t.Run("目标差分跨重算严守8次备用目标探测上限，版本变且额度耗尽按stale退出且不写deadTargets", func(t *testing.T) {
		h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(204)
		})
		now := time.Unix(52000, 0)
		h.s.d.now = func() time.Time { return now }

		// 构造 10 个普通健康备用候选（按延迟排序：备用 01 .. 备用 10）。
		allMembers := []string{"香港 01"}
		h.ctrl.mu.Lock()
		for i := 1; i <= 10; i++ {
			name := fmt.Sprintf("备用 %02d", i)
			allMembers = append(allMembers, name)
			h.ctrl.proxies[name] = controller.Proxy{
				Name:    name,
				Type:    "Shadowsocks",
				History: []controller.DelayHistory{{Time: now, Delay: 10 + i}},
			}
		}
		g := h.ctrl.proxies["自动选择"]
		g.All = allMembers
		g.Now = "香港 01"
		g.Fixed = "香港 01"
		h.ctrl.proxies["自动选择"] = g
		pg := h.ctrl.proxies[probeGroup]
		pg.All = append([]string(nil), allMembers...)
		h.ctrl.proxies[probeGroup] = pg
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()

		var backupProbes atomic.Int32
		var curProbes atomic.Int32
		var probedMu sync.Mutex
		probedNodes := map[string]int{}
		h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" {
				curProbes.Add(1)
				return -1, nil
			}
			n := backupProbes.Add(1)
			probedMu.Lock()
			probedNodes[node]++
			probedMu.Unlock()
			// 在第 8 个备用候选探测期间将「备用 01」降权触发版本变化，检验不会突破 8 次上限继续探测第 9/10 个。
			if n == int32(autoTargetProbeMax) {
				if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "备用 01"); err != nil {
					t.Errorf("降权失败：%v", err)
				}
			}
			return -1, nil
		}

		h.s.mu.Lock()
		r.node = "香港 01"
		r.probeNode = "香港 01"
		r.busy = true
		h.s.mu.Unlock()

		res := h.s.autoRunTargetDiff(context.Background(), "自动选择", "香港 01", "香港 01", r, cfg, autoCheckDispatch{
			probeNode: "香港 01",
			fromLog:   true,
			target:    "quota.example:443",
		})
		if curProbes.Load() != 1 {
			t.Fatalf("当前节点应只探测 1 次，实际 %d 次", curProbes.Load())
		}
		if backupProbes.Load() != int32(autoTargetProbeMax) {
			t.Fatalf("单次目标差分备用探测总次数不得超过 %d，实际 %d", autoTargetProbeMax, backupProbes.Load())
		}
		probedMu.Lock()
		p9, p10 := probedNodes["备用 09"], probedNodes["备用 10"]
		probedMu.Unlock()
		if p9 != 0 || p10 != 0 {
			t.Fatalf("配额耗尽后不应继续探测第 9/10 候选：p9=%d p10=%d", p9, p10)
		}
		if !res.stale || res.switched {
			t.Fatalf("版本变化且额度耗尽时应按 stale 结束过期任务：%+v", res)
		}
		h.s.mu.Lock()
		dead := r.deadTargetCooling(now, "quota.example:443")
		h.s.mu.Unlock()
		if dead {
			t.Fatal("版本变化且额度耗尽时不得凭不完整候选集写入 deadTargets")
		}
	})

	t.Run("目标差分重算次轮原失败候选命中节点冷却时保留本任务失败证据，不漏写deadTargets", func(t *testing.T) {
		h, cfg, r := autoHarness(t, func(_ *harness, w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(204)
		})
		now := time.Unix(53000, 0)
		h.s.d.now = func() time.Time { return now }
		// 排序：东京 03（第 1，目标失败）→ 美国 05（第 2，目标成功但在提交前被降权触发重算）。
		h.ctrl.mu.Lock()
		h.ctrl.proxies["东京 03"] = controller.Proxy{
			Name:    "东京 03",
			Type:    "Shadowsocks",
			History: []controller.DelayHistory{{Time: now, Delay: 20}},
		}
		h.ctrl.proxies["美国 05"] = controller.Proxy{
			Name:    "美国 05",
			Type:    "Shadowsocks",
			History: []controller.DelayHistory{{Time: now, Delay: 40}},
		}
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()

		var depOnce sync.Once
		h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "美国 05" {
				depOnce.Do(func() {
					_ = h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05")
				})
				return 30, nil
			}
			return -1, nil
		}

		h.s.mu.Lock()
		r.node = "香港 01"
		r.probeNode = "香港 01"
		r.busy = true
		h.s.mu.Unlock()

		res := h.s.autoRunTargetDiff(context.Background(), "自动选择", "香港 01", "香港 01", r, cfg, autoCheckDispatch{
			probeNode: "香港 01",
			fromLog:   true,
			target:    "no-omit.example:443",
		})
		if res.switched || res.stale {
			t.Fatalf("重算后所有剩余合格普通候选均已确认不可达，应正常结束不切点：%+v", res)
		}
		h.s.mu.Lock()
		dead := r.deadTargetCooling(now, "no-omit.example:443")
		h.s.mu.Unlock()
		if !dead {
			t.Fatal("首轮实测失败的「东京 03」在次轮命中节点冷却时，仍应保留本任务失败证据并写入 deadTargets")
		}
		if !strings.Contains(res.status, "no-omit.example:443") {
			t.Fatalf("应返回目标不可达状态文案，实际：%q", res.status)
		}
	})

	t.Run("体验择优跨降权重算严守3次候选响应实测上限", func(t *testing.T) {
		var respProbes atomic.Int32
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			n := respProbes.Add(1)
			// 每次响应耗时略长或由慢节点响应延迟导致不符合 3 倍提速；第 3 次实测时变更无关节点降权触发重算。
			if n == 3 {
				_ = h.s.SetAutoSwitchNodeDeprioritized("自动选择", "择优 01")
			}
			time.Sleep(15 * time.Millisecond)
			w.WriteHeader(204)
		})
		now := time.Unix(54000, 0)
		h.s.d.now = func() time.Time { return now }

		allMembers := []string{"香港 01"}
		h.ctrl.mu.Lock()
		for i := 1; i <= 5; i++ {
			name := fmt.Sprintf("择优 %02d", i)
			allMembers = append(allMembers, name)
			h.ctrl.proxies[name] = controller.Proxy{
				Name:    name,
				Type:    "Shadowsocks",
				History: []controller.DelayHistory{{Time: now, Delay: 100 + i}},
			}
		}
		g := h.ctrl.proxies["自动选择"]
		g.All = allMembers
		g.Now = "香港 01"
		g.Fixed = "香港 01"
		h.ctrl.proxies["自动选择"] = g
		pg := h.ctrl.proxies[probeGroup]
		pg.All = append([]string(nil), allMembers...)
		h.ctrl.proxies[probeGroup] = pg
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()

		// curDelay=600ms -> maxFast=200ms，但测试设 SlowDelayMs=10 使得 maxFast=10ms，15ms 响应均不达标。
		cfg.SlowDelayMs = 10
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		r.node = "香港 01"
		r.probeNode = "香港 01"
		r.busy = true
		h.s.mu.Unlock()

		_, _, stale, switched := h.s.autoTryDegradedSwitch(
			context.Background(),
			"自动选择",
			"香港 01",
			"香港 01",
			600,
			r,
			cfg,
			autoCheckDispatch{probeNode: "香港 01", fromSlowTTFB: true},
		)
		if switched {
			t.Fatal("所有候选均未达标时不应切换")
		}
		if !stale {
			t.Fatal("降权变化且累计 3 次响应实测耗尽时应按 stale 结束过期任务")
		}
		if got := respProbes.Load(); got != 3 {
			t.Fatalf("体验择优跨重算候选响应实测总次数应为 3，实际 %d", got)
		}
	})

	t.Run("固定回退跨重算复用已确定候选结果且!probeDep在排序前复核版本", func(t *testing.T) {
		var probeMu sync.Mutex
		probeCounts := map[string]int{}
		var preCheckOnce sync.Once
		var commitRejectOnce sync.Once
		var depErrs []error
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			// autoResponseWithTimeout 仅在主地址 /primary 失败时才回退请求 /confirm，主地址返回 204 即立即成功；
			// 因此按 /primary 统计每个节点的实际探测次数。
			if req.URL.Path == "/primary" {
				probeMu.Lock()
				probeCounts[node]++
				probeMu.Unlock()
			}
			switch node {
			case "东京 03":
				// 第 1 次版本变化：回退节点探测期间将「备用 07」降权，验证 !probeDep 在 checkProbe 后、排序前先重算。
				preCheckOnce.Do(func() {
					if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "备用 07"); err != nil {
						probeMu.Lock()
						depErrs = append(depErrs, err)
						probeMu.Unlock()
					}
				})
				autoFailConnection(w)
				return
			case "新加坡 06", "备用 07":
				autoFailConnection(w)
				return
			case "美国 05":
				// 第 2 次版本变化：在「美国 05」首次 /primary 成功响应前取消「备用 07」降权，
				// 使「美国 05」首次 commitTarget 因 depVer 变化被拒并进入重算；
				// 下一轮恢复普通资格且延迟更低的「备用 07」会先被实测失败，此前失败的「新加坡 06」与成功的「美国 05」均直接复用缓存不重测。
				if req.URL.Path == "/primary" {
					commitRejectOnce.Do(func() {
						if err := h.s.ClearAutoSwitchNodeDeprioritized("自动选择", "备用 07"); err != nil {
							probeMu.Lock()
							depErrs = append(depErrs, err)
							probeMu.Unlock()
						}
					})
				}
				// 关闭长连接复用，避免 Go http.Transport 在下一候选「备用 07」触发 Hijack 断连时对幂等 GET 自动重试干扰计数。
				w.Header().Set("Connection", "close")
				w.WriteHeader(204)
				return
			default:
				w.WriteHeader(204)
			}
		})
		now := time.Unix(55000, 0)
		h.s.d.now = func() time.Time { return now }
		h.ctrl.mu.Lock()
		h.ctrl.proxies["新加坡 06"] = controller.Proxy{
			Name:    "新加坡 06",
			Type:    "Shadowsocks",
			History: []controller.DelayHistory{{Time: now, Delay: 10}},
		}
		h.ctrl.proxies["备用 07"] = controller.Proxy{
			Name:    "备用 07",
			Type:    "Shadowsocks",
			History: []controller.DelayHistory{{Time: now, Delay: 15}},
		}
		h.ctrl.proxies["美国 05"] = controller.Proxy{
			Name:    "美国 05",
			Type:    "Shadowsocks",
			History: []controller.DelayHistory{{Time: now, Delay: 20}},
		}
		g := h.ctrl.proxies["自动选择"]
		g.All = []string{"香港 01", "东京 03", "新加坡 06", "备用 07", "美国 05"}
		g.Fixed = "香港 01"
		g.Now = "东京 03"
		h.ctrl.proxies["自动选择"] = g
		pg := h.ctrl.proxies[probeGroup]
		pg.All = append([]string(nil), g.All...)
		h.ctrl.proxies[probeGroup] = pg
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()

		h.s.mu.Lock()
		r.node = "东京 03"
		r.probeNode = "东京 03"
		r.busy = true
		h.s.mu.Unlock()

		_, retrySoon, stale, switched := h.s.autoHandleFixedFallback(
			context.Background(),
			"自动选择",
			"东京 03",
			"东京 03",
			r,
			cfg,
			autoCheckDispatch{probeNode: "东京 03", fixedFallback: "香港 01"},
		)
		if !switched || retrySoon || stale {
			t.Fatalf("重算后应复用成功结果提交「美国 05」：switched=%v retrySoon=%v stale=%v", switched, retrySoon, stale)
		}
		probeMu.Lock()
		errs := append([]error(nil), depErrs...)
		probeMu.Unlock()
		if len(errs) != 0 {
			t.Fatalf("降权/取消降权不应返回错误：%v", errs)
		}
		if gotVer := h.s.manualAutoDeprioritizedVersion("自动选择"); gotVer != 2 {
			t.Fatalf("应实际经历 2 次降权版本变化以触发排序前复核与候选提交被拒重算，实际 ver=%d", gotVer)
		}
		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"]
		h.ctrl.mu.Unlock()
		if got.Now != "美国 05" || got.Fixed != "美国 05" {
			t.Fatalf("期望最终固定「美国 05」，实际：%+v", got)
		}
		probeMu.Lock()
		defer probeMu.Unlock()
		// 「备用 07」被实测 1 次直接证明候选提交被拒后的重算轮次已执行；
		// 同时「新加坡 06」与「美国 05」仅各实测 1 次，守住失败与成功缓存复用。
		for _, node := range []string{"东京 03", "新加坡 06", "备用 07", "美国 05"} {
			if probeCounts[node] != 1 {
				t.Fatalf("固定回退跨重算时节点 %q 应仅实测 1 次，实际 %d 次（全部计数：%v）", node, probeCounts[node], probeCounts)
			}
		}
	})
}

// 守门（R1-A-03）：固定失效回退到健康未降权子组（实际出口不可直接固定）时，
// 仅尝试外组未降权直属候选；无合格者保留健康子组并按去重规则补发原固定失效提醒，不改选降权节点；
// 存在健康普通候选时优先固定普通候选不断健康连接；仅当子组实际出口确实失败时才放行降权兜底。
func TestAutoSwitchHealthySubgroupFallbackPreservesPathWithoutDeprioritized(t *testing.T) {
	setupSubgroupTopology := func(t *testing.T, withNormalDirect bool, leafOK bool) (*harness, model.AutoSwitchSettings, *autoSwitchRun) {
		t.Helper()
		h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" || (!leafOK && node == "子组叶 B") {
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})
		now := time.Unix(60000, 0)
		h.s.d.now = func() time.Time { return now }

		h.ctrl.mu.Lock()
		h.ctrl.proxies["子组叶 B"] = controller.Proxy{
			Name:    "子组叶 B",
			Type:    "Shadowsocks",
			History: []controller.DelayHistory{{Time: now, Delay: 30}},
		}
		h.ctrl.proxies["子组 S"] = controller.Proxy{
			Name: "子组 S",
			Type: "Selector",
			Now:  "子组叶 B",
			All:  []string{"子组叶 B"},
		}
		outerAll := []string{"香港 01", "子组 S", "美国 05"}
		if withNormalDirect {
			h.ctrl.proxies["新加坡 06"] = controller.Proxy{
				Name:    "新加坡 06",
				Type:    "Shadowsocks",
				History: []controller.DelayHistory{{Time: now, Delay: 40}},
			}
			outerAll = append(outerAll, "新加坡 06")
		}
		g := h.ctrl.proxies["自动选择"]
		g.All = outerAll
		g.Fixed = "香港 01"
		g.Now = "子组 S"
		h.ctrl.proxies["自动选择"] = g
		pg := h.ctrl.proxies[probeGroup]
		pg.All = []string{"香港 01", "子组叶 B", "美国 05", "新加坡 06"}
		h.ctrl.proxies[probeGroup] = pg
		h.ctrl.mu.Unlock()

		cfg.Notify = true
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.state.settings.DisconnectOnSwitch = false
		h.s.state.conns = []model.Connection{
			{ID: "conn-subgroup-healthy", Chains: []string{"自动选择", "子组 S", "子组叶 B"}},
		}
		h.s.mu.Unlock()
		h.s.refreshProxies()
		_ = h.s.TakeNotices()

		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		h.s.mu.Lock()
		r.node = "子组 S"
		r.probeNode = "子组叶 B"
		r.busy = true
		h.s.mu.Unlock()
		return h, cfg, r
	}

	t.Run("无健康普通直属候选时保留健康子组，不切降权且仅补发一次去重应用内提醒", func(t *testing.T) {
		h, cfg, r := setupSubgroupTopology(t, false, true)
		now := h.s.d.now()

		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
			probeNode:     "子组叶 B",
			fixedFallback: "香港 01",
		})

		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"]
		closedIDs := append([]string(nil), h.ctrl.closedIDs...)
		h.ctrl.mu.Unlock()
		if got.Now != "子组 S" || got.Fixed != "香港 01" {
			t.Fatalf("应保留健康回退子组「子组 S」且不得改选降权节点，实际：%+v", got)
		}
		if len(closedIDs) != 0 {
			t.Fatalf("保留健康子组时不得断开存量连接，实际关闭：%v", closedIDs)
		}
		h.s.mu.Lock()
		gotStatus := r.status
		_, leafFaulted := h.s.autoFaults["子组叶 B"]
		cooldownUntil := r.cooldown
		h.s.mu.Unlock()
		if gotStatus != "监测中" {
			t.Fatalf("保留健康子组时状态应保持中性「监测中」，实际：%q", gotStatus)
		}
		if leafFaulted {
			t.Fatal("健康子组实际出口「子组叶 B」不得被记入故障表")
		}
		if !cooldownUntil.After(now) {
			t.Fatalf("保留健康子组返回后应进入正常冷却防忙循环，cooldown=%v now=%v", cooldownUntil, now)
		}

		ns := h.s.TakeNotices()
		if len(ns) != 1 || ns[0].Event != EvFixedSwitched || ns[0].System ||
			!strings.Contains(ns[0].Title, "子组 S") || !strings.Contains(ns[0].Detail, "香港 01") {
			t.Fatalf("应仅补发 1 条指向外组子组名「子组 S」的应用内回退提醒且无系统切换通知，实际：%+v", ns)
		}

		// 重复触发同回退态检查时，同一回退持续期间去重保护不得刷屏。
		h.s.mu.Lock()
		r.busy = true
		h.s.mu.Unlock()
		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
			probeNode:     "子组叶 B",
			fixedFallback: "香港 01",
		})
		if ns2 := h.s.TakeNotices(); len(ns2) != 0 {
			t.Fatalf("同一回退持续期间重复观察不应重复弹窗，实际：%+v", ns2)
		}
	})

	t.Run("存在健康未降权直属候选时优先固定普通候选且不断健康连接", func(t *testing.T) {
		h, cfg, r := setupSubgroupTopology(t, true, true)
		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
			probeNode:     "子组叶 B",
			fixedFallback: "香港 01",
		})

		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"]
		closedIDs := append([]string(nil), h.ctrl.closedIDs...)
		h.ctrl.mu.Unlock()
		if got.Now != "新加坡 06" || got.Fixed != "新加坡 06" {
			t.Fatalf("应优先固定健康未降权直属候选「新加坡 06」，实际：%+v", got)
		}
		if len(closedIDs) != 0 {
			t.Fatalf("健康子组按优先级改选普通候选时应保留存量连接，实际关闭：%v", closedIDs)
		}
		for _, n := range h.s.TakeNotices() {
			if n.Event == EvFixedSwitched {
				t.Fatalf("已成功固定健康普通候选时不应补发回退失败提醒：%+v", n)
			}
		}
	})

	t.Run("子组实际出口确实失败时允许已降权直属候选合法兜底接管", func(t *testing.T) {
		h, cfg, r := setupSubgroupTopology(t, false, false)
		h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
			probeNode:     "子组叶 B",
			fixedFallback: "香港 01",
		})

		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"]
		closedIDs := append([]string(nil), h.ctrl.closedIDs...)
		h.ctrl.mu.Unlock()
		if got.Now != "美国 05" || got.Fixed != "美国 05" {
			t.Fatalf("子组实际出口失败且无普通直属候选时应允许降权节点「美国 05」兜底，实际：%+v", got)
		}
		if !slices.Contains(closedIDs, "conn-subgroup-healthy") {
			t.Fatalf("回退出口故障切向兜底节点时应清理故障旧连接，closedIDs=%v", closedIDs)
		}
		h.s.mu.Lock()
		_, leafFaulted := h.s.autoFaults["子组叶 B"]
		h.s.mu.Unlock()
		if !leafFaulted {
			t.Fatal("探测失败的子组实际出口「子组叶 B」应记入故障表")
		}
	})
}

// 守门（R2-A-01）：保留健康子组后，跨多个冷却周期出现真实业务信号（拨号失败日志、持续低速带宽）时，
// 普通业务检查优先于固定回退执行且排除仍失效的原固定目标；单纯保留复核不重置有效低速窗口；
// 固定恢复、成员变更、实际叶变化或取消降权时立即撤销保留标记。
func TestAutoSwitchRetainedHealthySubgroupAllowsBusinessChecksAcrossCooldowns(t *testing.T) {
	setupRetainedHarness := func(t *testing.T, handler func(*harness, http.ResponseWriter, *http.Request)) (*harness, model.AutoSwitchSettings, *time.Time) {
		t.Helper()
		h, cfg, _ := autoHarness(t, handler)
		now := time.Unix(70000, 0)
		h.s.d.now = func() time.Time { return now }

		h.ctrl.mu.Lock()
		h.ctrl.proxies["子组叶 B"] = controller.Proxy{
			Name:    "子组叶 B",
			Type:    "Shadowsocks",
			History: []controller.DelayHistory{{Time: now, Delay: 30}},
		}
		h.ctrl.proxies["子组 S"] = controller.Proxy{
			Name: "子组 S",
			Type: "Selector",
			Now:  "子组叶 B",
			All:  []string{"子组叶 B"},
		}
		g := h.ctrl.proxies["自动选择"]
		g.All = []string{"香港 01", "子组 S", "美国 05"}
		g.Fixed = "香港 01"
		g.Now = "子组 S"
		h.ctrl.proxies["自动选择"] = g
		pg := h.ctrl.proxies[probeGroup]
		pg.All = []string{"香港 01", "子组叶 B", "美国 05"}
		h.ctrl.proxies[probeGroup] = pg
		h.ctrl.mu.Unlock()

		cfg.CooldownSeconds = 30
		cfg.LowSeconds = 45
		cfg.LowSpeedKiB = 500
		cfg.DownloadCount = 1
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.autoRuns = map[string]*autoSwitchRun{"自动选择": {node: "香港 01"}}
		h.s.mu.Unlock()
		h.s.refreshProxies()
		_ = h.s.TakeNotices()

		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		// 首次观察由固定回退优先接管并建立健康子组保留标记。
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(now, nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")
		return h, cfg, &now
	}

	t.Run("跨冷却周期消费目标失败日志与实时日志派发，排除原固定目标且维持降权门槛", func(t *testing.T) {
		var hkProbes atomic.Int32
		var targetProbes atomic.Int32
		var leafDead atomic.Bool
		h, _, now := setupRetainedHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" {
				hkProbes.Add(1)
				autoFailConnection(w)
				return
			}
			if node == "子组叶 B" && leafDead.Load() {
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})
		h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" {
				hkProbes.Add(1)
				return 10, nil
			}
			targetProbes.Add(1)
			if node == "美国 05" {
				return 20, nil
			}
			return -1, nil
		}

		// 首次保留应已发出 1 条去重应用内回退提醒。
		if ns := h.s.TakeNotices(); len(ns) != 1 || ns[0].Event != EvFixedSwitched {
			t.Fatalf("首次保留健康子组应补发 1 条回退提醒，实际：%+v", ns)
		}

		// 冷却期间到达单目标超时日志；冷却到期后普通检查应优先消费日志并跑目标差分，
		// 既不探测仍失效的原固定目标「香港 01」，也不因单目标不可达抢切降权节点「美国 05」。
		*now = now.Add(10 * time.Second)
		h.s.mu.Lock()
		h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> target.example:443 error: i/o timeout")
		h.s.mu.Unlock()

		*now = now.Add(25 * time.Second) // 超过 30 秒冷却
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(*now, nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")

		if targetProbes.Load() == 0 {
			t.Fatal("保留健康子组后冷却到期时，挂起的目标拨号失败日志应被普通检查消费并触发目标探测")
		}
		if hkProbes.Load() != 0 {
			t.Fatalf("普通路径应继续排除仍失效的原固定目标「香港 01」，实际探测 %d 次", hkProbes.Load())
		}
		h.ctrl.mu.Lock()
		gotNow := h.ctrl.proxies["自动选择"].Now
		h.ctrl.mu.Unlock()
		if gotNow != "子组 S" {
			t.Fatalf("单目标不可达且子组出口通用健康时不得抢切降权节点，实际：%q", gotNow)
		}

		// 冷却到期后验证实时日志派发 autoDispatchFromLogLocked：当子组实际出口真故障时，应零等待派发并允许降权节点兜底接管。
		*now = now.Add(35 * time.Second)
		leafDead.Store(true)
		h.s.mu.Lock()
		h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> down.example:443 error: i/o timeout")
		dispatched := h.s.autoDispatchFromLogLocked(*now)
		h.s.mu.Unlock()
		if !dispatched {
			t.Fatal("健康子组保留态下冷却到期时，autoDispatchFromLogLocked 应放行实时拨号失败日志立即派发")
		}
		waitAutoRunIdle(t, h.s, "自动选择")

		h.ctrl.mu.Lock()
		gotAfterFail := h.ctrl.proxies["自动选择"]
		h.ctrl.mu.Unlock()
		if gotAfterFail.Now != "美国 05" || gotAfterFail.Fixed != "美国 05" {
			t.Fatalf("普通检查确认子组出口故障且无普通候选时应允许降权节点「美国 05」合法兜底，实际：%+v", gotAfterFail)
		}
	})

	t.Run("低速窗口长于冷却时，空闲保留复核不重置lowSince，达标后经确定性样本完成带宽确认与对照", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			leafSpeed   int64
			wantNode    string
			wantFaulted bool
			wantUSProbe bool
		}{
			{
				name:        "子组出口带宽样本不达标时确认低速故障并允许降权兜底",
				leafSpeed:   100 << 10, // 100 KiB/s < 500 KiB/s
				wantNode:    "美国 05",
				wantFaulted: true,
				wantUSProbe: true,
			},
			{
				name:        "子组出口带宽样本达标时不切换且不记故障",
				leafSpeed:   2 << 20, // 2 MiB/s >= 500 KiB/s
				wantNode:    "子组 S",
				wantFaulted: false,
				wantUSProbe: false,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var usProbes atomic.Int32
				var fileReqs atomic.Int32
				h, _, now := setupRetainedHarness(t, func(h *harness, w http.ResponseWriter, req *http.Request) {
					h.ctrl.mu.Lock()
					node := h.ctrl.proxies[probeGroup].Now
					h.ctrl.mu.Unlock()
					if node == "香港 01" {
						autoFailConnection(w)
						return
					}
					if req.URL.Path == "/file" {
						fileReqs.Add(1)
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					if node == "美国 05" {
						usProbes.Add(1)
					}
					w.WriteHeader(204)
				})
				_ = h.s.TakeNotices()

				slowConns := []model.Connection{{
					ID:        "conn-slow-sub",
					Chains:    []string{"自动选择", "子组 S", "子组叶 B"},
					Download:  100 << 10,
					DownSpeed: 10 << 10, // 10 KiB/s < 500 KiB/s
				}}
				// 按常规采样间隔（<= 15s < autoSleepGap）推进模拟时间：t+10s 开始低速窗口（LowSeconds=45s，CooldownSeconds=30s）。
				*now = now.Add(10 * time.Second)
				h.s.mu.Lock()
				h.s.autoObserveWithClosedLocked(*now, slowConns, nil)
				lowStart := h.s.autoRuns["自动选择"].lowSince
				h.s.mu.Unlock()
				if lowStart.IsZero() {
					t.Fatal("低速连接应点亮 lowSince")
				}

				// 中间一帧保持连接采样连续，不触发 20s 休眠重置。
				*now = now.Add(15 * time.Second) // t+25s，仍在冷却期
				h.s.mu.Lock()
				h.s.autoObserveWithClosedLocked(*now, slowConns, nil)
				h.s.mu.Unlock()

				// t+35s 冷却到期但低速仅持续 25s < 45s：空闲固定回退复核保留健康子组，不得清空 lowSince，也不得重复弹窗或抢切降权。
				*now = now.Add(10 * time.Second)
				h.s.mu.Lock()
				h.s.autoObserveWithClosedLocked(*now, slowConns, nil)
				h.s.mu.Unlock()
				waitAutoRunIdle(t, h.s, "自动选择")

				h.s.mu.RLock()
				lowAfterIdle := h.s.autoRuns["自动选择"].lowSince
				h.s.mu.RUnlock()
				if !lowAfterIdle.Equal(lowStart) {
					t.Fatalf("固定回退单纯保留健康子组时不得清空有效 lowSince：before=%v after=%v", lowStart, lowAfterIdle)
				}
				if ns := h.s.TakeNotices(); len(ns) != 0 {
					t.Fatalf("重复保留同一健康子组不得重复弹出回退提醒：%+v", ns)
				}
				h.ctrl.mu.Lock()
				midNow := h.ctrl.proxies["自动选择"].Now
				h.ctrl.mu.Unlock()
				if midNow != "子组 S" || usProbes.Load() != 0 {
					t.Fatalf("低速窗口达标前不应抢切或探测降权节点：now=%q usProbes=%d", midNow, usProbes.Load())
				}

				// 推进至达标前两帧（t+50s、t+60s）维持低速窗口连续，并在达标帧（t+70s）前注入 30 秒内确定性下载样本，
				// 消除真实墙钟 4MiB 吞吐依赖。
				for _, step := range []time.Duration{15 * time.Second, 10 * time.Second} {
					*now = now.Add(step)
					h.s.mu.Lock()
					h.s.autoObserveWithClosedLocked(*now, slowConns, nil)
					h.s.mu.Unlock()
				}
				*now = now.Add(10 * time.Second) // t+70s，冷却到期且低速已持续 60s >= 45s
				sampleAt := now.Add(-5 * time.Second)
				h.s.mu.Lock()
				h.s.autoDownloads = map[string]autoDownloadResult{
					"子组叶 B": {at: sampleAt, speed: tc.leafSpeed},
					"美国 05": {at: sampleAt, speed: 2 << 20},
				}
				h.s.autoObserveWithClosedLocked(*now, slowConns, nil)
				h.s.mu.Unlock()
				waitAutoRunIdle(t, h.s, "自动选择")

				if fileReqs.Load() != 0 {
					t.Fatalf("注入 30 秒内确定性样本后不应依赖真实 4MiB 下载吞吐，实际请求 %d 次", fileReqs.Load())
				}
				h.ctrl.mu.Lock()
				finalGroup := h.ctrl.proxies["自动选择"]
				h.ctrl.mu.Unlock()
				if finalGroup.Now != tc.wantNode {
					t.Fatalf("期望最终成员 %q，实际：%+v", tc.wantNode, finalGroup)
				}
				if tc.wantNode == "美国 05" && finalGroup.Fixed != "美国 05" {
					t.Fatalf("兜底切换后应固定「美国 05」，实际：%+v", finalGroup)
				}
				h.s.mu.RLock()
				_, leafFaulted := h.s.autoFaults["子组叶 B"]
				lastDown := h.s.autoRuns["自动选择"].lastDownload
				h.s.mu.RUnlock()
				if leafFaulted != tc.wantFaulted {
					t.Fatalf("子组叶 B 低速故障标记=%v，期望=%v", leafFaulted, tc.wantFaulted)
				}
				if tc.wantUSProbe != (usProbes.Load() > 0) {
					t.Fatalf("降权候选「美国 05」被检查=%v（次数 %d），期望=%v", usProbes.Load() > 0, usProbes.Load(), tc.wantUSProbe)
				}
				if !tc.wantFaulted && !lastDown.Equal(sampleAt) {
					t.Fatalf("带宽达标对照组应实际走过带宽确认并登记样本时间 %v，实际 lastDownload=%v", sampleAt, lastDown)
				}
			})
		}
	})

	t.Run("固定恢复、成员变化、实际叶变化与取消降权均立即撤销保留标记", func(t *testing.T) {
		h, _, now := setupRetainedHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" {
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})
		isRetained := func() bool {
			h.s.mu.RLock()
			defer h.s.mu.RUnlock()
			r := h.s.autoRuns["自动选择"]
			return r != nil && r.fixedRetainedTarget != ""
		}
		if !isRetained() {
			t.Fatal("首次保留健康子组后应建立保留标记")
		}

		// 1. 取消降权立即撤销保留标记，且冷却到期后即使有挂起日志也优先由固定回退接管刚恢复的「美国 05」。
		if err := h.s.ClearAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		if isRetained() {
			t.Fatal("实际取消降权后应立即撤销健康子组保留标记")
		}
		// 重新降权并重建保留标记，验证成员变化、实际叶变化与固定恢复均撤销标记。
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		*now = now.Add(35 * time.Second)
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(*now, nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")
		if !isRetained() {
			t.Fatal("重新保留健康子组后应重建保留标记")
		}

		// 2. 外组成员集合变化（新增普通成员）撤销保留标记。
		h.ctrl.mu.Lock()
		h.ctrl.proxies["新加坡 06"] = controller.Proxy{Name: "新加坡 06", Type: "Shadowsocks"}
		g := h.ctrl.proxies["自动选择"]
		g.All = append(append([]string(nil), g.All...), "新加坡 06")
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()
		*now = now.Add(5 * time.Second)
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(*now, nil, nil)
		h.s.mu.Unlock()
		if isRetained() {
			t.Fatal("外组成员列表变更时应立即撤销保留标记")
		}

		// 3. 恢复原成员列表重建保留标记，再验证子组实际叶变化撤销保留标记。
		h.ctrl.mu.Lock()
		g = h.ctrl.proxies["自动选择"]
		g.All = []string{"香港 01", "子组 S", "美国 05"}
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()
		*now = now.Add(35 * time.Second)
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(*now, nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")
		if !isRetained() {
			t.Fatal("应已重建保留标记")
		}
		h.ctrl.mu.Lock()
		h.ctrl.proxies["子组叶 C"] = controller.Proxy{Name: "子组叶 C", Type: "Shadowsocks"}
		sub := h.ctrl.proxies["子组 S"]
		sub.Now = "子组叶 C"
		sub.All = []string{"子组叶 B", "子组叶 C"}
		h.ctrl.proxies["子组 S"] = sub
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()
		*now = now.Add(5 * time.Second)
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(*now, nil, nil)
		h.s.mu.Unlock()
		if isRetained() {
			t.Fatal("子组实际叶节点变更时应立即撤销保留标记")
		}

		// 4. 固定目标恢复（Fixed == Now）撤销保留标记。
		h.ctrl.mu.Lock()
		sub = h.ctrl.proxies["子组 S"]
		sub.Now = "子组叶 B"
		h.ctrl.proxies["子组 S"] = sub
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()
		*now = now.Add(35 * time.Second)
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(*now, nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")
		if !isRetained() {
			t.Fatal("应已再次重建保留标记")
		}
		h.ctrl.mu.Lock()
		g = h.ctrl.proxies["自动选择"]
		g.Now = "香港 01"
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()
		*now = now.Add(5 * time.Second)
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(*now, nil, nil)
		h.s.mu.Unlock()
		if isRetained() {
			t.Fatal("原固定目标恢复（Fixed == Now）时应撤销保留标记")
		}
	})
}

// 守门（R3-A-01）：保留态普通检查及固定回退在探测途中若遇外部取消/改写 Fixed 或外部新增成员并刷新快照，
// 旧任务必须按 stale 撤销，不得按旧决策固定降权节点、断连、通知、写入旧集合负缓存/重试或绑定未检查的新成员列表。
func TestAutoSwitchRetainedInFlightAbortsOnExternalUnfixOrMemberChange(t *testing.T) {
	setupRetained := func(t *testing.T, handler func(*harness, http.ResponseWriter, *http.Request)) (*harness, *time.Time) {
		t.Helper()
		h, cfg, _ := autoHarness(t, handler)
		now := time.Unix(80000, 0)
		h.s.d.now = func() time.Time { return now }

		h.ctrl.mu.Lock()
		h.ctrl.proxies["子组叶 B"] = controller.Proxy{
			Name:    "子组叶 B",
			Type:    "Shadowsocks",
			History: []controller.DelayHistory{{Time: now, Delay: 30}},
		}
		h.ctrl.proxies["子组 S"] = controller.Proxy{
			Name: "子组 S",
			Type: "Selector",
			Now:  "子组叶 B",
			All:  []string{"子组叶 B"},
		}
		g := h.ctrl.proxies["自动选择"]
		g.All = []string{"香港 01", "子组 S", "美国 05"}
		g.Fixed = "香港 01"
		g.Now = "子组 S"
		h.ctrl.proxies["自动选择"] = g
		pg := h.ctrl.proxies[probeGroup]
		pg.All = []string{"香港 01", "子组叶 B", "美国 05"}
		h.ctrl.proxies[probeGroup] = pg
		h.ctrl.mu.Unlock()

		cfg.CooldownSeconds = 30
		cfg.Notify = true
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.state.settings.DisconnectOnSwitch = false
		h.s.state.conns = []model.Connection{{ID: "conn-retained-live", Chains: []string{"自动选择", "子组 S", "子组叶 B"}}}
		h.s.autoRuns = map[string]*autoSwitchRun{"自动选择": {node: "香港 01"}}
		h.s.mu.Unlock()
		h.s.refreshProxies()
		_ = h.s.TakeNotices()

		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		// 首次固定回退建立健康子组保留态。
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(now, nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")
		_ = h.s.TakeNotices()
		return h, &now
	}

	for _, tc := range []struct {
		name     string
		newFixed string
	}{
		{name: "外部清空Fixed刷新快照后在途普通任务放弃旧提交", newFixed: ""},
		{name: "外部改写Fixed刷新快照后在途普通任务放弃旧提交", newFixed: "美国 05"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var leafDead atomic.Bool
			usEntered := make(chan struct{})
			usRelease := make(chan struct{})
			var blockOnce sync.Once
			h, now := setupRetained(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
				h.ctrl.mu.Lock()
				node := h.ctrl.proxies[probeGroup].Now
				h.ctrl.mu.Unlock()
				if node == "子组叶 B" && leafDead.Load() {
					autoFailConnection(w)
					return
				}
				if node == "美国 05" {
					blockOnce.Do(func() {
						close(usEntered)
						<-usRelease
					})
				}
				w.WriteHeader(204)
			})

			*now = now.Add(35 * time.Second)
			leafDead.Store(true)
			h.s.mu.Lock()
			h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> stale.example:443 error: dial failed")
			dispatched := h.s.autoDispatchFromLogLocked(*now)
			h.s.mu.Unlock()
			if !dispatched {
				t.Fatal("保留态下实时拨号失败日志应立即派发普通检查")
			}

			<-usEntered
			// 外部控制器清空或改写 Fixed（Now=子组 S、叶 B 与降权版本均未变），通过普通 refreshProxies 更新快照。
			h.ctrl.mu.Lock()
			g := h.ctrl.proxies["自动选择"]
			g.Fixed = tc.newFixed
			h.ctrl.proxies["自动选择"] = g
			h.ctrl.mu.Unlock()
			h.s.refreshProxies()
			_ = h.s.TakeNotices()
			close(usRelease)
			waitAutoRunIdle(t, h.s, "自动选择")

			h.ctrl.mu.Lock()
			got := h.ctrl.proxies["自动选择"]
			closedIDs := append([]string(nil), h.ctrl.closedIDs...)
			h.ctrl.mu.Unlock()
			if got.Now != "子组 S" || got.Fixed != tc.newFixed {
				t.Fatalf("外部修改 Fixed 后旧在途任务不得重新固定降权节点：got=%+v wantFixed=%q", got, tc.newFixed)
			}
			if len(closedIDs) != 0 {
				t.Fatalf("旧任务撤销时不得误断存量连接：%v", closedIDs)
			}
			for _, n := range h.s.TakeNotices() {
				if n.Event == EvAutoSwitched {
					t.Fatalf("旧任务撤销时不得发送切换成功通知：%+v", n)
				}
			}
		})
	}

	t.Run("探测期间外部新增普通直属候选时，在途普通任务不提交降权节点且不写旧集合重试", func(t *testing.T) {
		var leafDead atomic.Bool
		usEntered := make(chan struct{})
		usRelease := make(chan struct{})
		var blockOnce sync.Once
		h, now := setupRetained(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "子组叶 B" && leafDead.Load() {
				autoFailConnection(w)
				return
			}
			if node == "美国 05" {
				blockOnce.Do(func() {
					close(usEntered)
					<-usRelease
				})
				// 令美国 05 也失败以同时检验全败收尾不得写回旧集合 errorPending/retryReason。
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})

		*now = now.Add(35 * time.Second)
		leafDead.Store(true)
		h.s.mu.Lock()
		h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> member.example:443 error: dial failed")
		h.s.autoObserveWithClosedLocked(*now, nil, nil)
		h.s.mu.Unlock()

		<-usEntered
		h.ctrl.mu.Lock()
		h.ctrl.proxies["新加坡 06"] = controller.Proxy{Name: "新加坡 06", Type: "Shadowsocks"}
		g := h.ctrl.proxies["自动选择"]
		g.All = []string{"香港 01", "子组 S", "美国 05", "新加坡 06"}
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()
		close(usRelease)
		waitAutoRunIdle(t, h.s, "自动选择")

		h.s.mu.RLock()
		r := h.s.autoRuns["自动选择"]
		errPending := r.errorPending
		retryReason := r.retryReason
		status := r.status
		h.s.mu.RUnlock()
		if errPending || retryReason != "" || status != "监测中" {
			t.Fatalf("成员变化后旧任务全败不得写回过期重试或告警状态：errPending=%v retryReason=%q status=%q", errPending, retryReason, status)
		}
	})

	// 守门（R4-A-03）：真正走目标级差分探测路径并在最后一次备用目标探测返回前外部新增普通成员，
	// 直接验证 autoswitch_check.go 锁内成员复核阻止旧集合写入 deadTargets（成员不变对照正常写入）。
	t.Run("探测期间外部新增普通直属候选时，在途目标差分不写旧集合deadTargets且成员不变对照正常写入", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			addMember    bool
			wantDeadMark bool
		}{
			{name: "在途新增普通直属成员时不写入旧集合deadTargets", addMember: true, wantDeadMark: false},
			{name: "对照：成员不变时目标差分正常写入deadTargets", addMember: false, wantDeadMark: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var tokyoHealthy atomic.Bool
				var tokyoTargetProbes atomic.Int32
				probeEntered := make(chan struct{})
				probeRelease := make(chan struct{})
				var blockOnce sync.Once
				h, cfg, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
					h.ctrl.mu.Lock()
					node := h.ctrl.proxies[probeGroup].Now
					h.ctrl.mu.Unlock()
					if node == "香港 01" || (node == "东京 03" && !tokyoHealthy.Load()) {
						autoFailConnection(w)
						return
					}
					w.WriteHeader(204)
				})
				now := time.Unix(81000, 0)
				h.s.d.now = func() time.Time { return now }

				h.ctrl.mu.Lock()
				h.ctrl.proxies["子组叶 B"] = controller.Proxy{
					Name:    "子组叶 B",
					Type:    "Shadowsocks",
					History: []controller.DelayHistory{{Time: now, Delay: 30}},
				}
				h.ctrl.proxies["子组 S"] = controller.Proxy{
					Name: "子组 S",
					Type: "Selector",
					Now:  "子组叶 B",
					All:  []string{"子组叶 B"},
				}
				h.ctrl.proxies["东京 03"] = controller.Proxy{
					Name:    "东京 03",
					Type:    "Shadowsocks",
					History: []controller.DelayHistory{{Time: now, Delay: 20}},
				}
				g := h.ctrl.proxies["自动选择"]
				g.All = []string{"香港 01", "子组 S", "东京 03", "美国 05"}
				g.Fixed = "香港 01"
				g.Now = "子组 S"
				h.ctrl.proxies["自动选择"] = g
				pg := h.ctrl.proxies[probeGroup]
				pg.All = []string{"香港 01", "子组叶 B", "东京 03", "美国 05"}
				h.ctrl.proxies[probeGroup] = pg
				h.ctrl.mu.Unlock()

				cfg.CooldownSeconds = 30
				h.s.mu.Lock()
				h.s.state.settings.AutoSwitch = cfg
				h.s.autoRuns = map[string]*autoSwitchRun{"自动选择": {node: "香港 01"}}
				h.s.mu.Unlock()
				h.s.refreshProxies()
				_ = h.s.TakeNotices()

				if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
					t.Fatal(err)
				}
				// 先在「东京 03」暂时失败状态下建立健康子组保留态。
				h.s.mu.Lock()
				h.s.autoObserveWithClosedLocked(now, nil, nil)
				h.s.mu.Unlock()
				waitAutoRunIdle(t, h.s, "自动选择")

				// 保留态建立后恢复「东京 03」通用健康，使目标差分真实对普通备用「东京 03」执行目标探测并均失败。
				tokyoHealthy.Store(true)
				h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
					h.ctrl.mu.Lock()
					node := h.ctrl.proxies[probeGroup].Now
					h.ctrl.mu.Unlock()
					if node == "东京 03" {
						tokyoTargetProbes.Add(1)
						if tc.addMember {
							blockOnce.Do(func() {
								close(probeEntered)
								<-probeRelease
							})
						}
					}
					return -1, nil
				}

				now = now.Add(35 * time.Second)
				h.s.mu.Lock()
				h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> diff-member.example:443 error: i/o timeout")
				dispatched := h.s.autoDispatchFromLogLocked(now)
				h.s.mu.Unlock()
				if !dispatched {
					t.Fatal("保留态下硬超时日志应立即派发目标差分")
				}

				if tc.addMember {
					<-probeEntered
					h.ctrl.mu.Lock()
					h.ctrl.proxies["新加坡 06"] = controller.Proxy{Name: "新加坡 06", Type: "Shadowsocks"}
					g = h.ctrl.proxies["自动选择"]
					g.All = []string{"香港 01", "子组 S", "东京 03", "美国 05", "新加坡 06"}
					h.ctrl.proxies["自动选择"] = g
					h.ctrl.mu.Unlock()
					h.s.refreshProxies()
					close(probeRelease)
				}
				waitAutoRunIdle(t, h.s, "自动选择")

				if tokyoTargetProbes.Load() != 1 {
					t.Fatalf("应真实对未降权普通备用「东京 03」执行 1 次目标探测，实际 %d 次", tokyoTargetProbes.Load())
				}
				h.ctrl.mu.Lock()
				gotNow := h.ctrl.proxies["自动选择"].Now
				h.ctrl.mu.Unlock()
				if gotNow != "子组 S" {
					t.Fatalf("不应发生切换，实际：%q", gotNow)
				}
				h.s.mu.RLock()
				deadMarked := h.s.autoRuns["自动选择"].deadTargetCooling(now, "diff-member.example:443")
				h.s.mu.RUnlock()
				if deadMarked != tc.wantDeadMark {
					t.Fatalf("deadTargets 写入状态=%v，期望=%v（addMember=%v）", deadMarked, tc.wantDeadMark, tc.addMember)
				}
			})
		}
	})

	t.Run("固定回退探测期间外部新增普通直属候选时，不得把未检查的新成员列表绑定到保留标记", func(t *testing.T) {
		normalEntered := make(chan struct{})
		normalRelease := make(chan struct{})
		var blockOnce sync.Once
		h, cfg, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" {
				autoFailConnection(w)
				return
			}
			if node == "东京 03" {
				blockOnce.Do(func() {
					close(normalEntered)
					<-normalRelease
				})
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})
		now := time.Unix(82000, 0)
		h.s.d.now = func() time.Time { return now }

		h.ctrl.mu.Lock()
		h.ctrl.proxies["子组叶 B"] = controller.Proxy{Name: "子组叶 B", Type: "Shadowsocks"}
		h.ctrl.proxies["子组 S"] = controller.Proxy{Name: "子组 S", Type: "Selector", Now: "子组叶 B", All: []string{"子组叶 B"}}
		g := h.ctrl.proxies["自动选择"]
		g.All = []string{"香港 01", "子组 S", "东京 03", "美国 05"}
		g.Fixed = "香港 01"
		g.Now = "子组 S"
		h.ctrl.proxies["自动选择"] = g
		pg := h.ctrl.proxies[probeGroup]
		pg.All = []string{"香港 01", "子组叶 B", "东京 03", "美国 05"}
		h.ctrl.proxies[probeGroup] = pg
		h.ctrl.mu.Unlock()

		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.autoRuns = map[string]*autoSwitchRun{"自动选择": {node: "香港 01"}}
		h.s.mu.Unlock()
		h.s.refreshProxies()
		_ = h.s.TakeNotices()
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}

		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(now, nil, nil)
		h.s.mu.Unlock()

		<-normalEntered
		// 在普通直属候选「东京 03」探测期间，外部快照新增健康普通成员「新加坡 06」。
		h.ctrl.mu.Lock()
		h.ctrl.proxies["新加坡 06"] = controller.Proxy{Name: "新加坡 06", Type: "Shadowsocks"}
		g = h.ctrl.proxies["自动选择"]
		g.All = []string{"香港 01", "子组 S", "东京 03", "美国 05", "新加坡 06"}
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()
		close(normalRelease)
		waitAutoRunIdle(t, h.s, "自动选择")

		h.s.mu.RLock()
		r := h.s.autoRuns["自动选择"]
		retainedTarget := r.fixedRetainedTarget
		retainedMembers := slices.Clone(r.fixedRetainedMembers)
		h.s.mu.RUnlock()
		if retainedTarget != "" || len(retainedMembers) != 0 {
			t.Fatalf("探测期间成员列表已变时不得把未检查的新成员列表绑定进保留标记：target=%q members=%v", retainedTarget, retainedMembers)
		}
	})
}

// 守门（R3-A-02）：固定回退确认同叶健康并重新绑定保留标记时，撤销同叶过期的非带宽通用故障重试，
// 防止次轮跳过健康确认误切降权节点；同时完整保留真实新日志待办与带宽低速重试。
func TestAutoSwitchHealthySubgroupRetentionClearsStaleGeneralRetryOnly(t *testing.T) {
	setupScenario := func(t *testing.T, leafDead *atomic.Bool, usDead *atomic.Bool) (*harness, *time.Time) {
		t.Helper()
		h, cfg, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" || (node == "子组叶 B" && leafDead.Load()) || (node == "美国 05" && usDead.Load()) {
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})
		now := time.Unix(85000, 0)
		h.s.d.now = func() time.Time { return now }

		h.ctrl.mu.Lock()
		h.ctrl.proxies["子组叶 B"] = controller.Proxy{Name: "子组叶 B", Type: "Shadowsocks"}
		h.ctrl.proxies["子组 S"] = controller.Proxy{Name: "子组 S", Type: "Selector", Now: "子组叶 B", All: []string{"子组叶 B"}}
		g := h.ctrl.proxies["自动选择"]
		g.All = []string{"香港 01", "子组 S", "美国 05"}
		g.Fixed = "香港 01"
		g.Now = "子组 S"
		h.ctrl.proxies["自动选择"] = g
		pg := h.ctrl.proxies[probeGroup]
		pg.All = []string{"香港 01", "子组叶 B", "美国 05"}
		h.ctrl.proxies[probeGroup] = pg
		h.ctrl.mu.Unlock()

		cfg.CooldownSeconds = 30
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		h.s.state.settings.DisconnectOnSwitch = false
		h.s.state.conns = []model.Connection{{ID: "conn-r3-a-02", Chains: []string{"自动选择", "子组 S", "子组叶 B"}}}
		h.s.autoRuns = map[string]*autoSwitchRun{"自动选择": {node: "香港 01"}}
		h.s.mu.Unlock()
		h.s.refreshProxies()
		_ = h.s.TakeNotices()

		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(now, nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")
		return h, &now
	}

	t.Run("四步完整复现：B恢复并经固定回退确认健康后清除过期通用故障重试，次轮无新业务不切降权C且不断连", func(t *testing.T) {
		var leafDead, usDead atomic.Bool
		h, now := setupScenario(t, &leafDead, &usDead)

		// 步骤 1：保留 S 后，真实业务日志触发普通检查，B 与 C 双双连接失败，写下 errorPending + 通用连接 retryReason。
		leafDead.Store(true)
		usDead.Store(true)
		*now = now.Add(35 * time.Second)
		h.s.mu.Lock()
		h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> fail.example:443 error: dial failed")
		h.s.autoObserveWithClosedLocked(*now, nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")

		h.s.mu.RLock()
		r := h.s.autoRuns["自动选择"]
		if !r.errorPending || r.retryReason == "" || r.retryProbeNode != "子组叶 B" {
			h.s.mu.RUnlock()
			t.Fatalf("步骤 1 应写入同叶通用故障重试：errorPending=%v retryReason=%q retryProbeNode=%q", r.errorPending, r.retryReason, r.retryProbeNode)
		}
		h.s.mu.RUnlock()

		// 步骤 2：冷却期间 B 与 C 恢复，取消再重新降权 C 清掉旧保留标记（无高速业务帧，旧通用故障仍残留）。
		leafDead.Store(false)
		usDead.Store(false)
		if err := h.s.ClearAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}
		if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
			t.Fatal(err)
		}

		// 步骤 3：冷却到期时先派发固定回退，实测 B 健康并重新绑定保留标记，应同锁撤销已过期的通用连接故障重试。
		*now = now.Add(35 * time.Second)
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(*now, nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")

		h.s.mu.RLock()
		if r.errorPending || r.retryReason != "" || r.retryProbeNode != "" {
			h.s.mu.RUnlock()
			t.Fatalf("健康复核绑定保留标记后应撤销同叶过期通用故障重试：errorPending=%v retryReason=%q retryProbeNode=%q", r.errorPending, r.retryReason, r.retryProbeNode)
		}
		h.s.mu.RUnlock()

		// 步骤 4：下一冷却周期无新业务时，不得拿旧故障跳过确认切向降权节点 C，也不得断开存量连接。
		*now = now.Add(35 * time.Second)
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(*now, nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")

		h.ctrl.mu.Lock()
		got := h.ctrl.proxies["自动选择"]
		closedIDs := append([]string(nil), h.ctrl.closedIDs...)
		h.ctrl.mu.Unlock()
		if got.Now != "子组 S" || got.Fixed != "香港 01" {
			t.Fatalf("B 已确认健康且无新业务时不得切向降权节点「美国 05」：%+v", got)
		}
		if len(closedIDs) != 0 {
			t.Fatalf("不得断开健康存量连接：%v", closedIDs)
		}
	})

	t.Run("对照：复核健康时完整保留新到达的拨号日志待办与带宽低速重试", func(t *testing.T) {
		var leafDead, usDead atomic.Bool
		h, now := setupScenario(t, &leafDead, &usDead)

		// 子对照 A：同时存在旧通用连接故障与新拨号失败日志时，撤销旧 retryReason 但保留 logPending/logTarget/hardLogPending/errorPending。
		h.s.mu.Lock()
		r := h.s.autoRuns["自动选择"]
		r.errorPending = true
		r.retryReason = "多个测试地址连续连接失败"
		r.retryProbeNode = "子组叶 B"
		r.logPending = true
		r.logTarget = "new-log.example:443"
		r.hardLogPending = true
		r.clearFixedRetained()
		h.s.mu.Unlock()

		*now = now.Add(35 * time.Second)
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(*now, nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")

		h.s.mu.RLock()
		if r.retryReason != "" || r.retryProbeNode != "" {
			h.s.mu.RUnlock()
			t.Fatalf("应清除旧通用连接重试：retryReason=%q retryProbeNode=%q", r.retryReason, r.retryProbeNode)
		}
		if !r.errorPending || !r.logPending || r.logTarget != "new-log.example:443" || !r.hardLogPending {
			h.s.mu.RUnlock()
			t.Fatalf("不得吞掉独立到达的真实拨号日志待办：err=%v log=%v target=%q hard=%v", r.errorPending, r.logPending, r.logTarget, r.hardLogPending)
		}
		h.s.mu.RUnlock()

		// 子对照 B：原因为「下载速度持续低于阈值」的带宽重试、lowSince 与 autoFaults 严禁被通用健康复核清除。
		// 保持持续低速连接与正常采样间隔（<= 15s < autoSleepGap），确保 r.observe 不因空闲或休眠提前清空 lowSince。
		slowConns := []model.Connection{{
			ID:        "conn-r3-a-02-slow",
			Chains:    []string{"自动选择", "子组 S", "子组叶 B"},
			Download:  100 << 10,
			DownSpeed: 10 << 10,
		}}
		*now = now.Add(10 * time.Second)
		h.s.mu.Lock()
		r.logPending = false
		r.logTarget = ""
		r.hardLogPending = false
		r.errorPending = true
		r.retryReason = "下载速度持续低于阈值"
		r.retryProbeNode = "子组叶 B"
		r.lastSample = *now
		r.lowSince = *now
		lowStart := *now
		h.s.autoFaults = map[string]time.Time{"子组叶 B": *now}
		r.clearFixedRetained()
		h.s.mu.Unlock()

		// 步进至冷却到期（总计 +35s，分步避免触发 20s 休眠重置），此时 r.clearFixedRetained 已撤销保留标记，
		// 固定回退优先执行并确认 B 通用健康，但严禁清除带宽重试与 lowSince。
		for _, step := range []time.Duration{15 * time.Second, 10 * time.Second, 10 * time.Second} {
			*now = now.Add(step)
			h.s.mu.Lock()
			h.s.autoObserveWithClosedLocked(*now, slowConns, nil)
			h.s.mu.Unlock()
		}
		waitAutoRunIdle(t, h.s, "自动选择")

		h.s.mu.RLock()
		_, faultKept := h.s.autoFaults["子组叶 B"]
		if !r.errorPending || r.retryReason != "下载速度持续低于阈值" || r.retryProbeNode != "子组叶 B" || !r.lowSince.Equal(lowStart) || !faultKept {
			h.s.mu.RUnlock()
			t.Fatalf("通用健康复核不得清除带宽低速重试、lowSince 或故障历史：err=%v reason=%q probe=%q lowSince=%v faultKept=%v", r.errorPending, r.retryReason, r.retryProbeNode, r.lowSince, faultKept)
		}
		h.s.mu.RUnlock()
	})
}

// 守门（R4-A-01）：非保留态普通故障切换探测降权兜底候选期间，若外部刷新新增健康普通成员，
// 锁内成员复核必须拒绝旧降权提交并在有界重筛内优先检查并切向新普通成员；成员不变对照仍合法兜底。
func TestAutoSwitchNonRetainedFailoverRescreensOnExternalMemberAdd(t *testing.T) {
	for _, tc := range []struct {
		name      string
		addNormal bool
		wantNode  string
	}{
		{name: "探测降权候选期间外部刷新新增健康普通成员时拒绝降权提交并重筛切向新普通成员", addNormal: true, wantNode: "新加坡 06"},
		{name: "对照：成员列表不变时唯一降权备用合法兜底切换", addNormal: false, wantNode: "美国 05"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			usEntered := make(chan struct{})
			usRelease := make(chan struct{})
			var blockOnce sync.Once
			h, cfg, r := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
				h.ctrl.mu.Lock()
				node := h.ctrl.proxies[probeGroup].Now
				h.ctrl.mu.Unlock()
				if node == "香港 01" {
					autoFailConnection(w)
					return
				}
				if node == "美国 05" && tc.addNormal {
					blockOnce.Do(func() {
						close(usEntered)
						<-usRelease
					})
				}
				w.WriteHeader(204)
			})
			now := time.Unix(90000, 0)
			h.s.d.now = func() time.Time { return now }

			// 构造无固定回退的普通组：仅含故障当前节点「香港 01」与已手动降权备用「美国 05」。
			h.ctrl.mu.Lock()
			g := h.ctrl.proxies["自动选择"]
			g.All = []string{"香港 01", "美国 05"}
			g.Now = "香港 01"
			g.Fixed = ""
			h.ctrl.proxies["自动选择"] = g
			pg := h.ctrl.proxies[probeGroup]
			pg.All = []string{"香港 01", "美国 05", "新加坡 06"}
			h.ctrl.proxies[probeGroup] = pg
			h.ctrl.mu.Unlock()

			cfg.Notify = true
			h.s.mu.Lock()
			h.s.state.settings.AutoSwitch = cfg
			h.s.state.settings.DisconnectOnSwitch = false
			h.s.state.conns = []model.Connection{{ID: "conn-r4-a-01", Chains: []string{"自动选择", "香港 01"}}}
			r.node = "香港 01"
			r.probeNode = "香港 01"
			r.busy = true
			h.s.mu.Unlock()
			h.s.refreshProxies()
			_ = h.s.TakeNotices()

			if err := h.s.SetAutoSwitchNodeDeprioritized("自动选择", "美国 05"); err != nil {
				t.Fatal(err)
			}

			done := make(chan struct{})
			go func() {
				defer close(done)
				h.s.autoCheckWith("自动选择", r, cfg, autoCheckDispatch{
					probeNode: "香港 01",
					fromLog:   true,
				})
			}()

			if tc.addNormal {
				<-usEntered
				// 在降权节点「美国 05」响应返回前，通过外部控制器快照刷新新增健康普通成员「新加坡 06」。
				h.ctrl.mu.Lock()
				h.ctrl.proxies["新加坡 06"] = controller.Proxy{
					Name:    "新加坡 06",
					Type:    "Shadowsocks",
					History: []controller.DelayHistory{{Time: now, Delay: 15}},
				}
				g = h.ctrl.proxies["自动选择"]
				g.All = []string{"香港 01", "美国 05", "新加坡 06"}
				h.ctrl.proxies["自动选择"] = g
				h.ctrl.mu.Unlock()
				h.s.refreshProxies()
				close(usRelease)
			}
			<-done

			h.ctrl.mu.Lock()
			got := h.ctrl.proxies["自动选择"].Now
			h.ctrl.mu.Unlock()
			if got != tc.wantNode {
				t.Fatalf("期望最终切向 %q，实际：%q", tc.wantNode, got)
			}
			ns := h.s.TakeNotices()
			var switchedTitles []string
			for _, n := range ns {
				if n.Event == EvAutoSwitched {
					switchedTitles = append(switchedTitles, n.Title)
				}
			}
			if len(switchedTitles) != 1 || !strings.Contains(switchedTitles[0], tc.wantNode) {
				t.Fatalf("应仅产生 1 条指向 %q 的切换成功通知，实际：%v", tc.wantNode, switchedTitles)
			}
		})
	}
}

// 守门（R4-A-02）：外部清空固定目标（或新增未降权普通候选）并刷新快照时，
// refreshProxiesCtx 须在接纳快照的同一锁内即时清空受影响组 deadTargets（早于后续日志过滤），
// 保留逐节点 targetFailures、组冷却与他组负缓存；快照不变对照仍抑制重复日志。
func TestAutoSwitchExternalUnfixInvalidatesDeadTargetsForRestoredCandidate(t *testing.T) {
	t.Run("外部清空Fixed后即时清本组deadTargets，重送同目标日志恢复的A可接管且保留节点冷却与他组缓存", func(t *testing.T) {
		var tokyoHealthy atomic.Bool
		var hkHealthy atomic.Bool
		h, cfg, _ := autoHarness(t, func(h *harness, w http.ResponseWriter, _ *http.Request) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if (node == "香港 01" && !hkHealthy.Load()) || (node == "东京 03" && !tokyoHealthy.Load()) {
				autoFailConnection(w)
				return
			}
			w.WriteHeader(204)
		})
		now := time.Unix(95000, 0)
		h.s.d.now = func() time.Time { return now }

		h.ctrl.mu.Lock()
		h.ctrl.proxies["子组叶 B"] = controller.Proxy{
			Name:    "子组叶 B",
			Type:    "Shadowsocks",
			History: []controller.DelayHistory{{Time: now, Delay: 30}},
		}
		h.ctrl.proxies["子组 S"] = controller.Proxy{
			Name: "子组 S",
			Type: "Selector",
			Now:  "子组叶 B",
			All:  []string{"子组叶 B"},
		}
		h.ctrl.proxies["东京 03"] = controller.Proxy{
			Name:    "东京 03",
			Type:    "Shadowsocks",
			History: []controller.DelayHistory{{Time: now, Delay: 20}},
		}
		h.ctrl.proxies["香港 01"] = controller.Proxy{
			Name:    "香港 01",
			Type:    "Shadowsocks",
			History: []controller.DelayHistory{{Time: now, Delay: 25}},
		}
		g := h.ctrl.proxies["自动选择"]
		g.All = []string{"香港 01", "子组 S", "东京 03"}
		g.Fixed = "香港 01"
		g.Now = "子组 S"
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.proxies["备用组"] = controller.Proxy{
			Name: "备用组",
			Type: "URLTest",
			Now:  "香港 01",
			All:  []string{"香港 01", "东京 03"},
		}
		pg := h.ctrl.proxies[probeGroup]
		pg.All = []string{"香港 01", "子组叶 B", "东京 03"}
		h.ctrl.proxies[probeGroup] = pg
		h.ctrl.mu.Unlock()

		cfg.CooldownSeconds = 30
		cfg.Groups = []string{"自动选择", "备用组"}
		h.s.mu.Lock()
		h.s.state.settings.AutoSwitch = cfg
		otherRun := &autoSwitchRun{node: "香港 01"}
		otherRun.recordDeadTarget(now, "x.example:443")
		h.s.autoRuns = map[string]*autoSwitchRun{
			"自动选择": {node: "香港 01"},
			"备用组":  otherRun,
		}
		h.s.mu.Unlock()
		h.s.refreshProxies()

		// 1. 建立健康子组 S 保留态（此时「香港 01」固定失效、「东京 03」暂不可用）。
		h.s.mu.Lock()
		h.s.autoObserveWithClosedLocked(now, nil, nil)
		h.s.mu.Unlock()
		waitAutoRunIdle(t, h.s, "自动选择")

		// 2. 恢复「东京 03」和「香港 01」通用健康；目标 x.example:443 仅「香港 01」可达，
		// 但因「香港 01」仍为原固定目标被排除，目标差分在叶 B 与「东京 03」失败后真实写入 deadTargets["x.example:443"]。
		tokyoHealthy.Store(true)
		hkHealthy.Store(true)
		h.s.d.autoTargetProbe = func(_ context.Context, _ int, _ string) (int, error) {
			h.ctrl.mu.Lock()
			node := h.ctrl.proxies[probeGroup].Now
			h.ctrl.mu.Unlock()
			if node == "香港 01" {
				return 20, nil
			}
			return -1, nil
		}

		now = now.Add(35 * time.Second)
		h.s.mu.Lock()
		h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> x.example:443 error: i/o timeout")
		dispatched := h.s.autoDispatchFromLogLocked(now)
		h.s.mu.Unlock()
		if !dispatched {
			t.Fatal("首次保留态硬超时日志应立即派发目标差分")
		}
		waitAutoRunIdle(t, h.s, "自动选择")

		h.s.mu.RLock()
		r := h.s.autoRuns["自动选择"]
		deadBefore := r.deadTargetCooling(now, "x.example:443")
		tokyoCoolingBefore := r.targetFailureCooling(now, "东京 03", "x.example:443")
		cooldownBefore := r.cooldown
		h.s.mu.RUnlock()
		if !deadBefore || !tokyoCoolingBefore {
			t.Fatalf("首次差分应写入组 deadTargets 与东京节点冷却：dead=%v tokyoCooling=%v", deadBefore, tokyoCoolingBefore)
		}

		// 3. 外部快照不变刷新对照：deadTargets 不得被误清，TTL 内重复日志仍应被抑制。
		now = now.Add(35 * time.Second) // 超过 30 秒组冷却，但远小于 10 分钟负缓存 TTL
		h.s.refreshProxies()
		h.s.mu.Lock()
		deadAfterNoop := r.deadTargetCooling(now, "x.example:443")
		seqBefore := r.logSeq
		h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> x.example:443 error: i/o timeout")
		seqAfterNoop := r.logSeq
		h.s.mu.Unlock()
		if !deadAfterNoop || seqAfterNoop != seqBefore {
			t.Fatalf("快照未变化时应保持 deadTargets 并继续抑制重复日志：dead=%v seq=%d->%d", deadAfterNoop, seqBefore, seqAfterNoop)
		}

		// 4. 外部控制器清空 Fixed 并刷新快照：refreshProxies 返回后立即清空本组 deadTargets（不依赖连接帧），
		// 同时保留「东京 03」节点冷却、原组冷却与「备用组」负缓存。
		h.ctrl.mu.Lock()
		g = h.ctrl.proxies["自动选择"]
		g.Fixed = ""
		h.ctrl.proxies["自动选择"] = g
		h.ctrl.mu.Unlock()
		h.s.refreshProxies()

		h.s.mu.RLock()
		deadAfterUnfix := r.deadTargetCooling(now, "x.example:443")
		tokyoCoolingAfter := r.targetFailureCooling(now, "东京 03", "x.example:443")
		otherDeadAfter := otherRun.deadTargetCooling(now, "x.example:443")
		cooldownAfter := r.cooldown
		h.s.mu.RUnlock()
		if deadAfterUnfix {
			t.Fatal("外部取消固定刷新快照后应在同一锁内立即清空受影响组 deadTargets")
		}
		if !tokyoCoolingAfter {
			t.Fatal("清空组 deadTargets 时必须保留逐节点 targetFailures 冷却")
		}
		if !otherDeadAfter {
			t.Fatal("清空受影响组 deadTargets 时不得影响其他分组负缓存")
		}
		if !cooldownAfter.Equal(cooldownBefore) {
			t.Fatalf("清空 deadTargets 不得改写原组冷却：before=%v after=%v", cooldownBefore, cooldownAfter)
		}

		// 5. 无需连接帧，直接重送同目标拨号失败日志并实时派发：恢复为普通候选的「香港 01」应探测并接管。
		h.s.mu.Lock()
		h.s.autoLogLocked("warning", "[TCP] dial 自动选择 127.0.0.1:5000 --> x.example:443 error: i/o timeout")
		dispatchedAfter := h.s.autoDispatchFromLogLocked(now)
		h.s.mu.Unlock()
		if !dispatchedAfter {
			t.Fatal("清空 deadTargets 后同目标失败日志应立即被接收并派发")
		}
		waitAutoRunIdle(t, h.s, "自动选择")

		h.ctrl.mu.Lock()
		finalNow := h.ctrl.proxies["自动选择"].Now
		h.ctrl.mu.Unlock()
		if finalNow != "香港 01" {
			t.Fatalf("外部取消固定后应由恢复为普通候选的「香港 01」接管，实际：%q", finalNow)
		}
	})
}
