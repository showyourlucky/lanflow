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
