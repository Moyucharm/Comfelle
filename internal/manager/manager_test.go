package manager

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"golang.org/x/oauth2"

	"comfelle/internal/colab"
	"comfelle/internal/config"
)

type fakeColabAPI struct {
	mu           sync.Mutex
	listed       []colab.Assignment
	assignedEP   string
	unassignedEP []string
	unassignCh   chan string
	assignFn     func(ctx context.Context, notebookHash uuid.UUID, gpu string, highMem bool) (*colab.Assignment, error)
	listFn       func(ctx context.Context) ([]colab.Assignment, error)
	unassignFn   func(ctx context.Context, endpoint string) error
}

func (f *fakeColabAPI) ListAssignments(ctx context.Context) ([]colab.Assignment, error) {
	f.mu.Lock()
	fn := f.listFn
	cp := append([]colab.Assignment(nil), f.listed...)
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return cp, nil
}

func (f *fakeColabAPI) Assign(ctx context.Context, notebookHash uuid.UUID, gpu string, highMem bool) (*colab.Assignment, error) {
	f.mu.Lock()
	fn := f.assignFn
	f.assignedEP = "gpu-l4-test-ep"
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, notebookHash, gpu, highMem)
	}
	// 故意返回一个无法连通的本地地址，触发 EnsureKernel 失败，验证是否会自动 Unassign。
	return &colab.Assignment{
		Accelerator: "L4",
		Endpoint:    "gpu-l4-test-ep",
		RuntimeProxyInfo: colab.RuntimeProxyInfo{
			URL:                   "http://127.0.0.1:1",
			Token:                 "fake-tok",
			TokenExpiresInSeconds: 3600,
		},
	}, nil
}

func (f *fakeColabAPI) Unassign(ctx context.Context, endpoint string) error {
	f.mu.Lock()
	f.unassignedEP = append(f.unassignedEP, endpoint)
	fn := f.unassignFn
	f.mu.Unlock()
	select {
	case f.unassignCh <- endpoint:
	default:
	}
	if fn != nil {
		return fn(ctx, endpoint)
	}
	return nil
}

func (f *fakeColabAPI) GetCCUInfo(ctx context.Context) (*colab.CCUInfo, error) {
	f.mu.Lock()
	n := len(f.listed)
	f.mu.Unlock()
	return &colab.CCUInfo{CurrentBalance: 100, AssignmentsCount: n}, nil
}

func (f *fakeColabAPI) PropagateDriveCredentials(ctx context.Context, endpoint string, dryRun bool) (*colab.DrivePropagationResult, error) {
	return &colab.DrivePropagationResult{Success: true}, nil
}

func TestStartTimeoutShowsActionableMessage(t *testing.T) {
	cfg := config.Default()
	store, err := OpenStateStore(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	api := &fakeColabAPI{
		assignFn: func(context.Context, uuid.UUID, string, bool) (*colab.Assignment, error) {
			return nil, context.DeadlineExceeded
		},
	}
	mgr := New(cfg, api, store)
	mgr.grab.queueReentryMin = 5 * time.Millisecond
	mgr.grab.queueReentryMax = 10 * time.Millisecond
	mgr.state = StateStarting
	mgr.runStartFlow(context.Background(), 0, "L4", false)

	snap := mgr.Status(context.Background())
	if snap.State != StateError {
		t.Fatalf("expected ERROR after allocation timeout, got %s", snap.State)
	}
	for _, want := range []string{"申请 Colab 实例超时", "检查网络", "活跃实例"} {
		if !strings.Contains(snap.ErrorMessage, want) {
			t.Fatalf("expected timeout guidance %q in %q", want, snap.ErrorMessage)
		}
	}
	if strings.Contains(snap.ErrorMessage, "context deadline exceeded") {
		t.Fatalf("raw context error must not be shown: %q", snap.ErrorMessage)
	}
}

func TestStartFailureAutoUnassignsVM(t *testing.T) {
	cfg := config.Default()
	cfg.Colab.StateFile = filepath.Join(t.TempDir(), "state.json")
	store, err := OpenStateStore(cfg.Colab.StateFile)
	if err != nil {
		t.Fatalf("OpenStateStore failed: %v", err)
	}

	api := &fakeColabAPI{unassignCh: make(chan string, 1)}
	mgr := New(cfg, api, store)
	defer mgr.Shutdown()

	if err := mgr.Start("L4", false); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	select {
	case ep := <-api.unassignCh:
		if ep != "gpu-l4-test-ep" {
			t.Fatalf("expected unassign ep gpu-l4-test-ep, got %q", ep)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for automatic Unassign after startup failure")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		snap := mgr.Status(context.Background())
		if snap.State == StateError && !snap.HasActiveVM {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	snap := mgr.Status(context.Background())
	t.Fatalf("expected StateError with HasActiveVM=false after cleanup, got state=%s hasActive=%v", snap.State, snap.HasActiveVM)
}

func TestNeverTouchesUnownedAssignments(t *testing.T) {
	cfg := config.Default()
	cfg.Colab.StateFile = filepath.Join(t.TempDir(), "state.json")
	store, err := OpenStateStore(cfg.Colab.StateFile)
	if err != nil {
		t.Fatalf("OpenStateStore failed: %v", err)
	}

	const trainingEP = "gpu-a100-user-training"
	api := &fakeColabAPI{
		listed: []colab.Assignment{
			{
				Accelerator: "A100",
				Endpoint:    trainingEP,
				RuntimeProxyInfo: colab.RuntimeProxyInfo{
					URL:                   "http://127.0.0.1:2",
					Token:                 "train-tok",
					TokenExpiresInSeconds: 3600,
				},
			},
		},
		unassignCh: make(chan string, 4),
	}
	mgr := New(cfg, api, store)
	defer mgr.Shutdown()

	// 1. Reconcile 绝不认领外部训练实例
	mgr.Reconcile(context.Background())
	snap := mgr.Status(context.Background())
	if snap.State != StateStopped || snap.HasActiveVM {
		t.Fatalf("expected STOPPED and HasActiveVM=false despite external VM, got state=%s hasActive=%v", snap.State, snap.HasActiveVM)
	}

	// 2. Stop(true) 绝不关闭外部训练实例
	if err := mgr.Stop(true); err != nil {
		t.Fatalf("Stop(true) failed: %v", err)
	}
	time.Sleep(100 * time.Millisecond)

	// 3. Start 绝不劫持外部训练实例，而是走独立 Assign；即使启动失败也只释放自己新开的 gpu-l4-test-ep
	if err := mgr.Start("L4", false); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	select {
	case ep := <-api.unassignCh:
		if ep == trainingEP {
			t.Fatalf("BUG: unassigned external training VM %q!", ep)
		}
		if ep != "gpu-l4-test-ep" {
			t.Fatalf("expected unassign only own ep gpu-l4-test-ep, got %q", ep)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for own ep cleanup")
	}

	api.mu.Lock()
	defer api.mu.Unlock()
	for _, ep := range api.unassignedEP {
		if ep == trainingEP {
			t.Fatalf("external training VM %q must NEVER be unassigned", trainingEP)
		}
	}
}

func TestStopTreatsUnassign404AsStoppedWhenCloudConfirmsGone(t *testing.T) {
	cfg := config.Default()
	cfg.Colab.StateFile = filepath.Join(t.TempDir(), "state.json")
	store, err := OpenStateStore(cfg.Colab.StateFile)
	if err != nil {
		t.Fatalf("OpenStateStore failed: %v", err)
	}
	const ep = "gpu-l4-s-already-gone"
	_ = store.Update(func(st *PersistedState) {
		st.Endpoint = ep
	})

	api := &fakeColabAPI{
		listed: nil, // 云端权威列表已无该实例
		unassignFn: func(ctx context.Context, endpoint string) error {
			return &colab.APIError{
				StatusCode: http.StatusNotFound,
				Method:     http.MethodGet,
				Endpoint:   "/tun/m/unassign/" + endpoint,
				Body:       `<!DOCTYPE html><title>Error 404 (Not Found)!!1</title>`,
			}
		},
	}
	mgr := New(cfg, api, store)
	defer mgr.Shutdown()

	if err := mgr.Stop(true); err != nil {
		t.Fatalf("Stop(true) failed: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap := mgr.Status(context.Background())
		if snap.State == StateStopped && !snap.HasActiveVM {
			if snap.ErrorMessage != "" {
				t.Fatalf("expected empty error message, got %q", snap.ErrorMessage)
			}
			if store.Snapshot().Endpoint != "" {
				t.Fatalf("expected persisted endpoint cleared, got %q", store.Snapshot().Endpoint)
			}
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	snap := mgr.Status(context.Background())
	t.Fatalf("expected StateStopped with HasActiveVM=false, got state=%s hasActive=%v err=%q", snap.State, snap.HasActiveVM, snap.ErrorMessage)
}

func TestStopFailsWhenUnassign404ButEndpointStillListed(t *testing.T) {
	cfg := config.Default()
	cfg.Colab.StateFile = filepath.Join(t.TempDir(), "state.json")
	store, err := OpenStateStore(cfg.Colab.StateFile)
	if err != nil {
		t.Fatalf("OpenStateStore failed: %v", err)
	}
	const ep = "gpu-l4-s-still-billing"
	_ = store.Update(func(st *PersistedState) {
		st.Endpoint = ep
	})

	api := &fakeColabAPI{
		listed: []colab.Assignment{
			{Accelerator: "L4", Endpoint: ep},
		},
		unassignFn: func(ctx context.Context, endpoint string) error {
			return &colab.APIError{
				StatusCode: http.StatusNotFound,
				Method:     http.MethodGet,
				Endpoint:   "/tun/m/unassign/" + endpoint,
				Body:       `<!DOCTYPE html><title>Error 404 (Not Found)!!1</title>`,
			}
		},
	}
	mgr := New(cfg, api, store)
	defer mgr.Shutdown()

	if err := mgr.Stop(true); err != nil {
		t.Fatalf("Stop(true) failed: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap := mgr.Status(context.Background())
		if snap.State == StateError {
			if !snap.HasActiveVM {
				t.Fatalf("expected HasActiveVM=true when cloud still lists VM")
			}
			if strings.Contains(snap.ErrorMessage, "<!DOCTYPE") {
				t.Fatalf("expected summarized error without raw HTML, got %q", snap.ErrorMessage)
			}
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	snap := mgr.Status(context.Background())
	t.Fatalf("expected StateError when VM is still listed, got state=%s", snap.State)
}

func TestForceStopSupersedesInFlightStopWithoutErrorRace(t *testing.T) {
	cfg := config.Default()
	cfg.Colab.StateFile = filepath.Join(t.TempDir(), "state.json")
	store, err := OpenStateStore(cfg.Colab.StateFile)
	if err != nil {
		t.Fatalf("OpenStateStore failed: %v", err)
	}
	const ep = "gpu-l4-s-race"
	_ = store.Update(func(st *PersistedState) {
		st.Endpoint = ep
	})

	firstStarted := make(chan struct{})
	firstCancelled := make(chan struct{})
	var callNum int
	var mu sync.Mutex

	api := &fakeColabAPI{
		listed: []colab.Assignment{{Accelerator: "L4", Endpoint: ep}},
	}
	api.unassignFn = func(ctx context.Context, endpoint string) error {
		mu.Lock()
		callNum++
		n := callNum
		mu.Unlock()
		if n == 1 {
			close(firstStarted)
			<-ctx.Done()
			close(firstCancelled)
			// 即使旧协程忽略 ctx 并返回 404，也不应覆盖新协程的 STOPPED 状态。
			return &colab.APIError{
				StatusCode: http.StatusNotFound,
				Method:     http.MethodGet,
				Endpoint:   "/tun/m/unassign/" + endpoint,
				Body:       `<!DOCTYPE html><title>Error 404 (Not Found)!!1</title>`,
			}
		}
		// 第二次强制关机成功释放云端实例
		api.mu.Lock()
		api.listed = nil
		api.mu.Unlock()
		return nil
	}

	mgr := New(cfg, api, store)
	defer mgr.Shutdown()

	// 先发起一次强制关机并卡在 Unassign 中，再发起第二次强制关机接管
	if err := mgr.Stop(true); err != nil {
		t.Fatalf("first Stop failed: %v", err)
	}
	<-firstStarted

	if err := mgr.Stop(true); err != nil {
		t.Fatalf("second Stop failed: %v", err)
	}
	select {
	case <-firstCancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("expected first Stop context to be cancelled by superseding Stop")
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap := mgr.Status(context.Background())
		if snap.State == StateStopped && !snap.HasActiveVM {
			// 等待片刻确认旧协程不会回写 StateError
			time.Sleep(100 * time.Millisecond)
			snap2 := mgr.Status(context.Background())
			if snap2.State != StateStopped || snap2.ErrorMessage != "" {
				t.Fatalf("stale Stop goroutine clobbered state: state=%s err=%q", snap2.State, snap2.ErrorMessage)
			}
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	snap := mgr.Status(context.Background())
	t.Fatalf("expected final StateStopped, got state=%s err=%q", snap.State, snap.ErrorMessage)
}

func TestKeepaliveStopsOnPrunedAndNeverRunsWhenNotRunning(t *testing.T) {
	cfg := config.Default()
	cfg.Colab.StateFile = filepath.Join(t.TempDir(), "state.json")
	store, err := OpenStateStore(cfg.Colab.StateFile)
	if err != nil {
		t.Fatalf("OpenStateStore failed: %v", err)
	}

	api := &fakeColabAPI{listed: nil}
	mgr := New(cfg, api, store)
	defer mgr.Shutdown()

	// 1. 模拟运行中实例被 Colab 云端回收：runKeepaliveTick 必须取消 keepaliveCancel，防止残留僵尸协程。
	kaCtx, kaCancel := context.WithCancel(context.Background())
	mgr.mu.Lock()
	mgr.state = StateRunning
	mgr.endpoint = "gpu-l4-pruned"
	mgr.keepaliveCancel = kaCancel
	mgr.mu.Unlock()

	failures := 0
	mgr.runKeepaliveTick(kaCtx, &failures)

	if kaCtx.Err() == nil {
		t.Fatal("expected keepalive context to be cancelled when session is pruned")
	}
	if snap := mgr.Status(context.Background()); snap.State != StateStopped || snap.HasActiveVM {
		t.Fatalf("expected STOPPED with HasActiveVM=false, got state=%s hasActive=%v", snap.State, snap.HasActiveVM)
	}

	// 2. 非 RUNNING 状态（如启动失败残留 endpoint 的 StateError）不得启动或执行保活。
	mgr.mu.Lock()
	mgr.state = StateError
	mgr.endpoint = "gpu-l4-failed-start"
	mgr.proxyURL = "http://127.0.0.1:1"
	mgr.proxyToken = "fake-tok"
	mgr.proxyTokenExp = time.Now().Add(time.Hour)
	mgr.mu.Unlock()

	mgr.startKeepalive()
	mgr.mu.RLock()
	hasKA := mgr.keepaliveCancel != nil
	mgr.mu.RUnlock()
	if hasKA {
		t.Fatal("startKeepalive must be a no-op when state is not RUNNING")
	}

	mgr.runKeepaliveTick(context.Background(), &failures)
	if snap := mgr.Status(context.Background()); snap.State != StateError || !snap.HasActiveVM {
		t.Fatalf("runKeepaliveTick must not touch non-RUNNING state, got state=%s hasActive=%v", snap.State, snap.HasActiveVM)
	}
}

func TestStructuredStageProgressAndRcloneStatus(t *testing.T) {
	cfg := config.Default()
	cfg.Colab.StateFile = filepath.Join(t.TempDir(), "state.json")
	cfg.Colab.RcloneConfig = "./rclone.conf"
	store, err := OpenStateStore(cfg.Colab.StateFile)
	if err != nil {
		t.Fatalf("OpenStateStore failed: %v", err)
	}

	api := &fakeColabAPI{}
	mgr := New(cfg, api, store)
	defer mgr.Shutdown()

	if snap := mgr.Status(context.Background()); !snap.RcloneMode {
		t.Fatalf("expected RcloneMode=true when rclone_config is set")
	}

	// 模拟 deploy.py 输出结构化 [STAGE <pct>] 行与普通详情行
	mgr.setProgress(35, "准备部署", "启动云端部署脚本")
	mgr.appendStreamOutput("[STAGE 62] 恢复 custom_nodes 插件\n[NODES] 正在通过 rclone copyto 拉取插件快照\n")

	snap := mgr.Status(context.Background())
	if snap.ProgressPct != 62 {
		t.Fatalf("expected ProgressPct=62, got %d", snap.ProgressPct)
	}
	if snap.ProgressStage != "恢复 custom_nodes 插件" {
		t.Fatalf("unexpected ProgressStage: %q", snap.ProgressStage)
	}
	if !strings.Contains(snap.ProgressDetail, "rclone copyto") {
		t.Fatalf("unexpected ProgressDetail: %q", snap.ProgressDetail)
	}
}

func TestCancelDuringAssignAutoUnassignsOrphanVM(t *testing.T) {
	cfg := config.Default()
	cfg.Colab.StateFile = filepath.Join(t.TempDir(), "state.json")
	store, err := OpenStateStore(cfg.Colab.StateFile)
	if err != nil {
		t.Fatalf("OpenStateStore failed: %v", err)
	}

	assignEntered := make(chan struct{})
	releaseAssign := make(chan struct{})
	const orphanEP = "gpu-h100-inflight-ep"

	api := &fakeColabAPI{
		unassignCh: make(chan string, 2),
		assignFn: func(ctx context.Context, notebookHash uuid.UUID, gpu string, highMem bool) (*colab.Assignment, error) {
			close(assignEntered)
			<-releaseAssign
			return &colab.Assignment{
				Accelerator: "H100",
				Endpoint:    orphanEP,
				RuntimeProxyInfo: colab.RuntimeProxyInfo{
					URL:                   "http://127.0.0.1:1",
					Token:                 "tok",
					TokenExpiresInSeconds: 3600,
				},
			}, nil
		},
	}

	mgr := New(cfg, api, store)
	defer mgr.Shutdown()

	if err := mgr.Start("H100", false); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	<-assignEntered

	// 在 Assign 尚未返回、本地尚无 Endpoint 时点击强制关机
	if err := mgr.Stop(true); err != nil {
		t.Fatalf("Stop(true) during Assign failed: %v", err)
	}
	close(releaseAssign)

	select {
	case ep := <-api.unassignCh:
		if ep != orphanEP {
			t.Fatalf("expected orphan VM %q to be unassigned, got %q", orphanEP, ep)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for cancelled in-flight Assign to auto-unassign orphan VM")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if snap := mgr.Status(context.Background()); snap.State == StateStopped && !snap.HasActiveVM {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	snap := mgr.Status(context.Background())
	t.Fatalf("expected final STOPPED with HasActiveVM=false, got state=%s hasActive=%v", snap.State, snap.HasActiveVM)
}

func TestReconcileYieldsToConcurrentUserStop(t *testing.T) {
	cfg := config.Default()
	cfg.Colab.StateFile = filepath.Join(t.TempDir(), "state.json")
	store, err := OpenStateStore(cfg.Colab.StateFile)
	if err != nil {
		t.Fatalf("OpenStateStore failed: %v", err)
	}
	const staleEP = "gpu-l4-reconcile-race"
	_ = store.Update(func(st *PersistedState) {
		st.Endpoint = staleEP
	})

	listEntered := make(chan struct{})
	releaseList := make(chan struct{})
	var once sync.Once

	api := &fakeColabAPI{
		unassignCh: make(chan string, 2),
		listFn: func(ctx context.Context) ([]colab.Assignment, error) {
			once.Do(func() {
				close(listEntered)
				<-releaseList
			})
			return nil, nil
		},
	}

	mgr := New(cfg, api, store)
	defer mgr.Shutdown()

	reconcileDone := make(chan struct{})
	go func() {
		defer close(reconcileDone)
		mgr.Reconcile(context.Background())
	}()

	<-listEntered
	// 对账卡在远端请求期间，用户在面板发起了强制关机与重新启动
	if err := mgr.Stop(true); err != nil {
		t.Fatalf("Stop(true) failed: %v", err)
	}
	close(releaseList)
	<-reconcileDone

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		snap := mgr.Status(context.Background())
		if snap.State == StateStopped && !snap.HasActiveVM {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	snap := mgr.Status(context.Background())
	t.Fatalf("expected StateStopped with HasActiveVM=false, got state=%s hasActive=%v", snap.State, snap.HasActiveVM)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func newFakeRuntimeServer(t *testing.T, onExec func(code string) string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && (r.URL.Path == "/api/kernels" || r.URL.Path == "/api/kernels/kern-1"):
			if r.URL.Path == "/api/kernels" {
				_, _ = w.Write([]byte(`[{"id":"kern-1"}]`))
			} else {
				_, _ = w.Write([]byte(`{"id":"kern-1"}`))
			}
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/kernels/"):
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/api/kernels/kern-1/channels":
			upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			var req struct {
				Header  map[string]any `json:"header"`
				Content map[string]any `json:"content"`
			}
			if err := conn.ReadJSON(&req); err != nil {
				return
			}
			code, _ := req.Content["code"].(string)
			out := onExec(code)
			parent := map[string]any{"msg_id": req.Header["msg_id"]}
			_ = conn.WriteJSON(map[string]any{
				"header":        map[string]any{"msg_id": "s1", "msg_type": "stream"},
				"parent_header": parent,
				"content":       map[string]any{"name": "stdout", "text": out},
			})
			_ = conn.WriteJSON(map[string]any{
				"header":        map[string]any{"msg_id": "s2", "msg_type": "status"},
				"parent_header": parent,
				"content":       map[string]any{"execution_state": "idle"},
			})
			_ = conn.WriteJSON(map[string]any{
				"header":        map[string]any{"msg_id": "s3", "msg_type": "execute_reply"},
				"parent_header": parent,
				"content":       map[string]any{"status": "ok"},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
}

func TestStartupTunnelRebuildsOnDeadInitialTunnelWithoutUnassigningVM(t *testing.T) {
	cfg := config.Default()
	cfg.Colab.StateFile = filepath.Join(t.TempDir(), "state.json")
	cfg.Colab.KeepaliveIntervalSec = 3600
	store, err := OpenStateStore(cfg.Colab.StateFile)
	if err != nil {
		t.Fatal(err)
	}

	var restartCalls int
	var mu sync.Mutex
	rtSrv := newFakeRuntimeServer(t, func(code string) string {
		switch {
		case code == colab.CheckDriveMountCode:
			return "DRIVE_IS_MOUNTED\n"
		case code == colab.RestartTunnelCode:
			mu.Lock()
			restartCalls++
			mu.Unlock()
			return "[READY_URL] https://healthy-second-edge.trycloudflare.com\n"
		default:
			return "[READY_URL] https://dead-first-edge.trycloudflare.com\n"
		}
	})
	defer rtSrv.Close()

	api := &fakeColabAPI{
		unassignCh: make(chan string, 2),
		assignFn: func(context.Context, uuid.UUID, string, bool) (*colab.Assignment, error) {
			return &colab.Assignment{
				Accelerator: "L4",
				Endpoint:    "gpu-l4-precious-ep",
				RuntimeProxyInfo: colab.RuntimeProxyInfo{
					URL:                   rtSrv.URL,
					Token:                 "proxy-tok",
					TokenExpiresInSeconds: 3600,
				},
			}, nil
		},
	}

	mgr := New(cfg, api, store)
	defer mgr.Shutdown()
	mgr.tunnelVerifyRounds = 4
	mgr.tunnelProbeAttempts = 3
	mgr.tunnelProbeInterval = 5 * time.Millisecond
	mgr.probe = &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			status := http.StatusBadGateway
			if req.URL.Host == "healthy-second-edge.trycloudflare.com" && strings.HasPrefix(req.Header.Get("Authorization"), "Basic ") {
				status = http.StatusOK
			} else if req.URL.Host == "dead-first-edge.trycloudflare.com" {
				status = 530
			}
			return &http.Response{
				StatusCode: status,
				Body:       io.NopCloser(strings.NewReader("probe")),
				Header:     make(http.Header),
			}, nil
		}),
	}

	if err := mgr.Start("L4", false); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		snap := mgr.Status(context.Background())
		if snap.State == StateRunning {
			break
		}
		if snap.State == StateError {
			t.Fatalf("expected startup to recover via tunnel rebuild, got ERROR: %s", snap.ErrorMessage)
		}
		time.Sleep(20 * time.Millisecond)
	}

	snap := mgr.Status(context.Background())
	if snap.State != StateRunning || !snap.TunnelHealthy {
		t.Fatalf("expected RUNNING with healthy tunnel, got state=%s healthy=%v err=%q", snap.State, snap.TunnelHealthy, snap.ErrorMessage)
	}
	target := mgr.ProxyTarget()
	if !target.Ready || target.URL.Host != "healthy-second-edge.trycloudflare.com" {
		t.Fatalf("expected proxy target switched to second tunnel, got ready=%v url=%v", target.Ready, target.URL)
	}

	mu.Lock()
	gotRestarts := restartCalls
	mu.Unlock()
	if gotRestarts != 1 {
		t.Fatalf("expected exactly 1 tunnel rebuild, got %d", gotRestarts)
	}

	api.mu.Lock()
	unassigned := append([]string(nil), api.unassignedEP...)
	api.mu.Unlock()
	if len(unassigned) != 0 {
		t.Fatalf("precious L4 VM must NOT be unassigned on recoverable tunnel glitch, unassigned=%v", unassigned)
	}

	logs, _, unsub := mgr.SubscribeLogs()
	unsub()
	joinedLogs := strings.Join(logs, "\n")
	if strings.Contains(joinedLogs, "dead-first-edge") || strings.Contains(joinedLogs, "healthy-second-edge") {
		t.Fatalf("secret tunnel subdomain leaked into logs:\n%s", joinedLogs)
	}
}

func TestStartupTunnelAutoUnassignsOnlyAfterAllRebuildRoundsExhausted(t *testing.T) {
	cfg := config.Default()
	cfg.Colab.StateFile = filepath.Join(t.TempDir(), "state.json")
	store, err := OpenStateStore(cfg.Colab.StateFile)
	if err != nil {
		t.Fatal(err)
	}

	var restartCalls int
	var mu sync.Mutex
	rtSrv := newFakeRuntimeServer(t, func(code string) string {
		switch {
		case code == colab.CheckDriveMountCode:
			return "DRIVE_IS_MOUNTED\n"
		case code == colab.RestartTunnelCode:
			mu.Lock()
			restartCalls++
			n := restartCalls
			mu.Unlock()
			return fmt.Sprintf("[READY_URL] https://broken-rebuild-%d.trycloudflare.com\n", n)
		default:
			return "[READY_URL] https://broken-initial.trycloudflare.com\n"
		}
	})
	defer rtSrv.Close()

	api := &fakeColabAPI{
		unassignCh: make(chan string, 2),
		assignFn: func(context.Context, uuid.UUID, string, bool) (*colab.Assignment, error) {
			return &colab.Assignment{
				Accelerator: "L4",
				Endpoint:    "gpu-l4-exhausted-ep",
				RuntimeProxyInfo: colab.RuntimeProxyInfo{
					URL:                   rtSrv.URL,
					Token:                 "proxy-tok",
					TokenExpiresInSeconds: 3600,
				},
			}, nil
		},
	}

	mgr := New(cfg, api, store)
	defer mgr.Shutdown()
	mgr.tunnelVerifyRounds = 4
	mgr.tunnelProbeAttempts = 2
	mgr.tunnelProbeInterval = 5 * time.Millisecond
	mgr.probe = &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusBadGateway,
				Body:       io.NopCloser(strings.NewReader("bad gateway")),
				Header:     make(http.Header),
			}, nil
		}),
	}

	if err := mgr.Start("L4", false); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	select {
	case ep := <-api.unassignCh:
		if ep != "gpu-l4-exhausted-ep" {
			t.Fatalf("expected gpu-l4-exhausted-ep unassigned, got %q", ep)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for auto-unassign after exhausting all tunnel rebuild rounds")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		snap := mgr.Status(context.Background())
		if snap.State == StateError && !snap.HasActiveVM {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	mu.Lock()
	gotRestarts := restartCalls
	mu.Unlock()
	if gotRestarts != 3 {
		t.Fatalf("expected 3 tunnel rebuilds across 4 rounds before unassigning, got %d", gotRestarts)
	}

	snap := mgr.Status(context.Background())
	if snap.State != StateError || snap.HasActiveVM {
		t.Fatalf("expected StateError with HasActiveVM=false, got state=%s hasActive=%v", snap.State, snap.HasActiveVM)
	}
	for _, want := range []string{"连续 4 轮", "HTTP 502"} {
		if !strings.Contains(snap.ErrorMessage, want) {
			t.Fatalf("expected %q in error message %q", want, snap.ErrorMessage)
		}
	}
	if strings.Contains(snap.ErrorMessage, "broken-") {
		t.Fatalf("secret tunnel subdomain leaked into error message: %q", snap.ErrorMessage)
	}
}

func TestGrabInstanceAdaptiveModesDetailedLogsAndUserStop(t *testing.T) {
	cfg := config.Default()
	cfg.Colab.StateFile = filepath.Join(t.TempDir(), "state.json")
	cfg.Colab.KeepaliveIntervalSec = 3600
	store, err := OpenStateStore(cfg.Colab.StateFile)
	if err != nil {
		t.Fatal(err)
	}

	rtSrv := newFakeRuntimeServer(t, func(code string) string {
		if code == colab.CheckDriveMountCode {
			return "DRIVE_IS_MOUNTED\n"
		}
		return "[READY_URL] https://grab-won.trycloudflare.com\n"
	})
	defer rtSrv.Close()

	var attempt int
	var mu sync.Mutex
	api := &fakeColabAPI{
		listed:     []colab.Assignment{{Accelerator: "T4", Endpoint: "other-notebook"}},
		unassignCh: make(chan string, 2),
		assignFn: func(context.Context, uuid.UUID, string, bool) (*colab.Assignment, error) {
			mu.Lock()
			attempt++
			n := attempt
			mu.Unlock()
			switch n {
			case 1:
				return nil, &colab.APIError{StatusCode: http.StatusPreconditionFailed, Method: "POST", Endpoint: "/tun/m/assign"}
			case 2:
				return nil, &colab.APIError{StatusCode: http.StatusPreconditionFailed, Method: "POST", Endpoint: "/tun/m/assign"}
			case 3:
				return nil, &colab.APIError{StatusCode: http.StatusTooManyRequests, Method: "POST", Endpoint: "/tun/m/assign"}
			case 4:
				time.Sleep(25 * time.Millisecond) // 超过 slowThreshold (15ms)，模拟云端排队返回 503
				return nil, &colab.APIError{StatusCode: http.StatusServiceUnavailable, Method: "POST", Endpoint: "/tun/m/assign"}
			default:
				return &colab.Assignment{
					Accelerator: "L4",
					Endpoint:    "gpu-l4-grab-winner",
					RuntimeProxyInfo: colab.RuntimeProxyInfo{
						URL:                   rtSrv.URL,
						Token:                 "proxy-tok",
						TokenExpiresInSeconds: 3600,
					},
				}, nil
			}
		},
	}

	mgr := New(cfg, api, store)
	defer mgr.Shutdown()
	mgr.grab = grabPolicy{
		maxDuration:     5 * time.Second,
		attemptTimeout:  2 * time.Second,
		slowThreshold:   15 * time.Millisecond,
		queueReentryMin: 5 * time.Millisecond,
		queueReentryMax: 8 * time.Millisecond,
		burstAttempts:   1,
		burstMin:        5 * time.Millisecond,
		burstMax:        8 * time.Millisecond,
		cruiseMin:       8 * time.Millisecond,
		cruiseMax:       12 * time.Millisecond,
		rateLimitMin:    10 * time.Millisecond,
		rateLimitMax:    15 * time.Millisecond,
		maxTimeouts:     3,
	}
	mgr.probe = &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader("ok")),
				Header:     make(http.Header),
			}, nil
		}),
	}

	if err := mgr.Start("L4", false); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap := mgr.Status(context.Background())
		if snap.State == StateRunning {
			break
		}
		if snap.State == StateError {
			t.Fatalf("unexpected ERROR during grab test: %s", snap.ErrorMessage)
		}
		time.Sleep(15 * time.Millisecond)
	}

	if snap := mgr.Status(context.Background()); snap.State != StateRunning {
		t.Fatalf("expected StateRunning after 5th attempt won GPU, got %s", snap.State)
	}

	logs, _, unsub := mgr.SubscribeLogs()
	unsub()
	joined := strings.Join(logs, "\n")
	for _, want := range []string{
		"[GRAB #1]",
		"前段冲刺 1/1",
		"[GRAB #2]",
		"防风控巡航",
		"[GRAB #3] 触发限流保护：HTTP 429",
		"限流冷却保护",
		"[GRAB #4]",
		"HTTP 503 云端排队未分到卡",
		"队列秒重入",
		"[1/4] 抢卡成功！第 5 次尝试锁定实例: gpu-l4-grab-winner",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected grab log %q in:\n%s", want, joined)
		}
	}

	// 再验证持续 412 等待期间点击「停止抢机」(Stop(true)) 可毫秒级立即中止回 STOPPED
	if err := mgr.Stop(true); err != nil {
		t.Fatalf("Stop running VM failed: %v", err)
	}
	for time.Now().Before(time.Now().Add(2 * time.Second)) {
		if mgr.Status(context.Background()).State == StateStopped {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	first412 := make(chan struct{})
	var once sync.Once
	api.assignFn = func(context.Context, uuid.UUID, string, bool) (*colab.Assignment, error) {
		once.Do(func() { close(first412) })
		return nil, &colab.APIError{StatusCode: http.StatusPreconditionFailed, Method: "POST", Endpoint: "/tun/m/assign"}
	}
	mgr.grab.burstMin = 5 * time.Second
	mgr.grab.burstMax = 6 * time.Second

	if err := mgr.Start("L4", false); err != nil {
		t.Fatalf("second Start failed: %v", err)
	}
	<-first412
	time.Sleep(20 * time.Millisecond)

	if err := mgr.Stop(true); err != nil {
		t.Fatalf("Stop during grab wait failed: %v", err)
	}
	stopDeadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(stopDeadline) {
		snap := mgr.Status(context.Background())
		if snap.State == StateStopped && !snap.HasActiveVM {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected immediate STOPPED on user cancel during grab sleep, got %s", mgr.Status(context.Background()).State)
}

func TestGrabAbortsImmediatelyOnRevokedOAuthTokenWithoutNetworkJitterMislabel(t *testing.T) {
	cfg := config.Default()
	store, err := OpenStateStore(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}

	var assignAttempts int
	api := &fakeColabAPI{
		assignFn: func(context.Context, uuid.UUID, string, bool) (*colab.Assignment, error) {
			assignAttempts++
			return nil, &url.Error{
				Op:  "Get",
				URL: "https://colab.research.google.com/tun/m/assign",
				Err: &oauth2.RetrieveError{
					Response:         &http.Response{StatusCode: http.StatusBadRequest},
					ErrorCode:        "invalid_grant",
					ErrorDescription: "Token has been expired or revoked.",
				},
			}
		},
	}

	mgr := New(cfg, api, store)
	mgr.grab.burstMin = 5 * time.Millisecond
	mgr.grab.burstMax = 10 * time.Millisecond
	mgr.state = StateStarting
	mgr.runStartFlow(context.Background(), 0, "L4", false)

	if assignAttempts != 1 {
		t.Fatalf("expected grabInstance to abort immediately on attempt 1, got %d attempts", assignAttempts)
	}
	snap := mgr.Status(context.Background())
	if snap.State != StateError {
		t.Fatalf("expected StateError on revoked OAuth token, got %s", snap.State)
	}
	for _, want := range []string{"Google OAuth 凭据已失效或被吊销", "invalid_grant", "comfelle auth"} {
		if !strings.Contains(snap.ErrorMessage, want) {
			t.Fatalf("expected %q in ErrorMessage %q", want, snap.ErrorMessage)
		}
	}

	logs, _, unsub := mgr.SubscribeLogs()
	unsub()
	joined := strings.Join(logs, "\n")
	if strings.Contains(joined, "网络波动") || strings.Contains(joined, "[GRAB #") {
		t.Fatalf("revoked OAuth token must NEVER be logged or retried as 网络波动:\n%s", joined)
	}
}

func TestRcloneModeMergesMountAndDeployIntoSingleExecution(t *testing.T) {
	tmpDir := t.TempDir()
	rclonePath := filepath.Join(tmpDir, "rclone.conf")
	const secretToken = "SUPER_SECRET_RCLONE_REFRESH_TOKEN"
	if err := os.WriteFile(rclonePath, []byte("[gdrive]\ntype = drive\ntoken = "+secretToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := config.Default()
	cfg.Colab.StateFile = filepath.Join(tmpDir, "state.json")
	cfg.Colab.KeepaliveIntervalSec = 3600
	cfg.Colab.RcloneConfig = rclonePath
	cfg.Colab.RcloneRemote = "gdrive:Colab/ComfyUI/"
	store, err := OpenStateStore(cfg.Colab.StateFile)
	if err != nil {
		t.Fatal(err)
	}

	var (
		mu             sync.Mutex
		execCodes      []string
		kernelGetCalls int
	)
	rtSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/kernels":
			mu.Lock()
			kernelGetCalls++
			mu.Unlock()
			_, _ = w.Write([]byte(`[{"id":"kern-single"}]`))
		case r.URL.Path == "/api/kernels/kern-single/channels":
			upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			var req struct {
				Header  map[string]any `json:"header"`
				Content map[string]any `json:"content"`
			}
			if err := conn.ReadJSON(&req); err != nil {
				return
			}
			code, _ := req.Content["code"].(string)
			mu.Lock()
			execCodes = append(execCodes, code)
			mu.Unlock()
			parent := map[string]any{"msg_id": req.Header["msg_id"]}
			_ = conn.WriteJSON(map[string]any{
				"header":        map[string]any{"msg_id": "s1", "msg_type": "stream"},
				"parent_header": parent,
				"content":       map[string]any{"name": "stdout", "text": "[STAGE 46] 并发拉取 ComfyUI、插件与增量依赖快照\n[READY_URL] https://fast-single-exec.trycloudflare.com\n"},
			})
			_ = conn.WriteJSON(map[string]any{
				"header":        map[string]any{"msg_id": "s2", "msg_type": "status"},
				"parent_header": parent,
				"content":       map[string]any{"execution_state": "idle"},
			})
			_ = conn.WriteJSON(map[string]any{
				"header":        map[string]any{"msg_id": "s3", "msg_type": "execute_reply"},
				"parent_header": parent,
				"content":       map[string]any{"status": "ok"},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer rtSrv.Close()

	api := &fakeColabAPI{
		assignFn: func(context.Context, uuid.UUID, string, bool) (*colab.Assignment, error) {
			return &colab.Assignment{
				Accelerator: "L4",
				Endpoint:    "gpu-l4-rclone-fast",
				RuntimeProxyInfo: colab.RuntimeProxyInfo{
					URL:                   rtSrv.URL,
					Token:                 "proxy-tok",
					TokenExpiresInSeconds: 3600,
				},
			}, nil
		},
	}

	mgr := New(cfg, api, store)
	defer mgr.Shutdown()
	mgr.probe = &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader("ok")),
				Header:     make(http.Header),
			}, nil
		}),
	}

	if err := mgr.Start("L4", false); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap := mgr.Status(context.Background())
		if snap.State == StateRunning {
			break
		}
		if snap.State == StateError {
			t.Fatalf("unexpected startup error: %s", snap.ErrorMessage)
		}
		time.Sleep(15 * time.Millisecond)
	}
	if snap := mgr.Status(context.Background()); snap.State != StateRunning {
		t.Fatalf("expected RUNNING, got %s", snap.State)
	}

	mu.Lock()
	codes := append([]string(nil), execCodes...)
	gets := kernelGetCalls
	mu.Unlock()

	if len(codes) != 1 {
		t.Fatalf("expected rclone startup to merge into exactly 1 rt.Execute call, got %d", len(codes))
	}
	if !strings.Contains(codes[0], `os.environ["RCLONE_CONF_TEXT"]`) || !strings.Contains(codes[0], `gdrive:Colab/ComfyUI`) || !strings.Contains(codes[0], `VENV_ARCHIVE_NAME`) {
		t.Fatalf("merged execute code missing expected rclone/deploy markers")
	}
	if gets != 1 {
		t.Fatalf("expected single GET /api/kernels (reused across EnsureKernel + Execute), got %d", gets)
	}

	logs, _, unsub := mgr.SubscribeLogs()
	unsub()
	joined := strings.Join(logs, "\n")
	if strings.Contains(joined, secretToken) || strings.Contains(joined, "fast-single-exec") {
		t.Fatalf("sensitive rclone token or tunnel URL leaked into logs:\n%s", joined)
	}
}

func TestStopStillUnassignsVMWhenOpContextAlreadyExpiredAfterSync(t *testing.T) {
	cfg := config.Default()
	store, err := OpenStateStore(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}

	unassigned := make(chan string, 1)
	api := &fakeColabAPI{
		unassignFn: func(ctx context.Context, endpoint string) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			unassigned <- endpoint
			return nil
		},
	}

	mgr := New(cfg, api, store)
	_ = store.Update(func(st *PersistedState) {
		st.Endpoint = "gpu-stop-timeout-safe"
	})

	// 模拟关机总 ctx 已因停机前慢速同步耗尽超时，但当前关机操作 opID 未被新操作取代：仍须用兜底上下文完成 Unassign 防止孤儿扣费
	expiredCtx, cancel := context.WithCancel(context.Background())
	cancel()
	mgr.mu.Lock()
	mgr.opSeq = 7
	mgr.state = StateStopping
	mgr.endpoint = "gpu-stop-timeout-safe"
	mgr.mu.Unlock()

	mgr.runStopFlow(expiredCtx, func() {}, 7, false, "gpu-stop-timeout-safe", "http://127.0.0.1:1", "proxy-tok", "kern-1", "sess-1")

	select {
	case ep := <-unassigned:
		if ep != "gpu-stop-timeout-safe" {
			t.Fatalf("unexpected unassigned endpoint: %s", ep)
		}
	default:
		t.Fatalf("expected Unassign to execute with fallback context even when stop ctx expired")
	}

	snap := mgr.Status(context.Background())
	if snap.State != StateStopped || snap.HasActiveVM {
		t.Fatalf("expected STOPPED with no active VM, got state=%s active=%v", snap.State, snap.HasActiveVM)
	}
}
