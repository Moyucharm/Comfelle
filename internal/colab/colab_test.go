package colab

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

func TestUUIDToWebSafeBase64(t *testing.T) {
	id := uuid.MustParse("12345678-1234-5678-1234-567812345678")
	got := UUIDToWebSafeBase64(id)
	want := "12345678_1234_5678_1234_567812345678........"
	if got != want || len(got) != 44 {
		t.Fatalf("got %q (len %d), want %q", got, len(got), want)
	}
}

func TestPropagateDriveCredentialsUsesStandardEmptyNotebook(t *testing.T) {
	var seenRecord string
	var seenFileID string
	var seenXSRF string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/tun/m/credentials-propagation/ep-1") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(")]}'\n" + `{"token":"xsrf-tok-1"}`))
			return
		}
		if r.Method == http.MethodPost {
			seenRecord = r.URL.Query().Get("record")
			seenXSRF = r.Header.Get("x-goog-colab-token")
			_ = r.ParseMultipartForm(1 << 20)
			seenFileID = r.FormValue("file_id")
			_, _ = w.Write([]byte(")]}'\n" + `{"success":true}`))
			return
		}
	}))
	defer srv.Close()

	c := NewClient(srv.Client(), "0")
	c.SetDomain(srv.URL)

	for _, dryRun := range []bool{true, false} {
		seenRecord, seenFileID, seenXSRF = "", "", ""
		res, err := c.PropagateDriveCredentials(context.Background(), "ep-1", dryRun)
		if err != nil {
			t.Fatalf("PropagateDriveCredentials(dryRun=%v) failed: %v", dryRun, err)
		}
		if !res.Success {
			t.Fatalf("expected success=true for dryRun=%v", dryRun)
		}
		if seenRecord != "false" || seenFileID != "empty.ipynb" || seenXSRF != "xsrf-tok-1" {
			t.Fatalf("unexpected params for dryRun=%v: record=%q file_id=%q xsrf=%q", dryRun, seenRecord, seenFileID, seenXSRF)
		}
	}
}

func TestRuntimeExecuteWithColabDriveHook(t *testing.T) {
	var gotColabReply bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/kernels":
			_, _ = w.Write([]byte(`[]`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/kernels":
			_, _ = w.Write([]byte(`{"id":"kern-42"}`))
		case r.URL.Path == "/api/kernels/kern-42/channels":
			upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()

			var execReq jupyterMessage
			if err := conn.ReadJSON(&execReq); err != nil {
				return
			}
			parent := map[string]any{"msg_id": execReq.Header.MsgID}

			// 模拟 Colab 发起 dfs_ephemeral Drive 授权拦截请求
			_ = conn.WriteJSON(map[string]any{
				"header":        map[string]any{"msg_id": "req-1", "msg_type": "colab_request"},
				"parent_header": parent,
				"metadata":      map[string]any{"colab_msg_id": "cmsg-99"},
				"content":       map[string]any{"request": map[string]any{"authType": "dfs_ephemeral"}},
				"msg_type":      "colab_request",
			})

			var reply jupyterMessage
			if err := conn.ReadJSON(&reply); err == nil {
				if reply.Header.MsgType == "input_reply" && reply.Channel == "stdin" {
					val, _ := reply.Content["value"].(map[string]any)
					if val["colab_msg_id"] == "cmsg-99" {
						gotColabReply = true
					}
				}
			}

			// 回传 stdout、status:idle 和 execute_reply
			_ = conn.WriteJSON(map[string]any{
				"header":        map[string]any{"msg_id": "m2", "msg_type": "stream"},
				"parent_header": parent,
				"content":       map[string]any{"name": "stdout", "text": "Mounted at /content/drive\n"},
			})
			_ = conn.WriteJSON(map[string]any{
				"header":        map[string]any{"msg_id": "m3", "msg_type": "status"},
				"parent_header": parent,
				"content":       map[string]any{"execution_state": "idle"},
			})
			_ = conn.WriteJSON(map[string]any{
				"header":        map[string]any{"msg_id": "m4", "msg_type": "execute_reply"},
				"parent_header": parent,
				"content":       map[string]any{"status": "ok"},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	rt := NewRuntimeClient(srv.URL, "proxy-tok", "", "sess-1")
	hookCalled := false
	res, err := rt.Execute(context.Background(), MountDriveCode, ExecuteOptions{
		AllowStdin:  true,
		IdleTimeout: 5 * time.Second,
		OnDriveAuthRequest: func(ctx context.Context, colabMsgID string) error {
			hookCalled = (colabMsgID == "cmsg-99")
			return nil
		},
	})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if !hookCalled || !gotColabReply {
		t.Fatalf("expected colab_request hook & reply, hookCalled=%v gotColabReply=%v", hookCalled, gotColabReply)
	}
	if !strings.Contains(res.Stdout, "Mounted at /content/drive") {
		t.Fatalf("unexpected stdout: %q", res.Stdout)
	}
}

func TestAPIErrorSummarizesHTMLBody(t *testing.T) {
	htmlBody := `<!DOCTYPE html><html lang=en><title>Error 404 (Not Found)!!1</title><style>*{margin:0}</style><body>404.</body></html>`
	apiErr := &APIError{
		StatusCode: http.StatusNotFound,
		Method:     http.MethodGet,
		Endpoint:   "/tun/m/unassign/gpu-l4-test",
		Body:       htmlBody,
	}
	got := apiErr.Error()
	if strings.Contains(got, "<style>") || strings.Contains(got, "<!DOCTYPE") {
		t.Fatalf("expected HTML tags to be stripped from error string, got %q", got)
	}
	if !strings.Contains(got, "Error 404 (Not Found)!!1") {
		t.Fatalf("expected title summary in error string, got %q", got)
	}

	plainErr := &APIError{
		StatusCode: http.StatusBadRequest,
		Method:     http.MethodPost,
		Endpoint:   "/tun/m/assign",
		Body:       `{"error":"quota exceeded"}`,
	}
	if !strings.Contains(plainErr.Error(), `{"error":"quota exceeded"}`) {
		t.Fatalf("expected plain JSON body to be preserved, got %q", plainErr.Error())
	}
}

func TestBuildRcloneMountCodeEscapesConfigAndRemote(t *testing.T) {
	code := BuildRcloneMountCode("[gdrive]\ntype = drive\ntoken = {\"access_token\":\"abc\"}\n", "gdrive:Colab/ComfyUI/")
	for _, want := range []string{"fuse3", `"--vfs-cache-mode", "full"`, `"--vfs-cache-max-size", "15G"`, `"--vfs-read-chunk-streams", "8"`, `"--dir-cache-time", "1h"`, `"--timeout", "60s"`, "need_rclone_apt"} {
		if !strings.Contains(code, want) {
			t.Fatalf("expected %s in rclone mount script", want)
		}
	}
	if !strings.Contains(code, `"gdrive:Colab/ComfyUI"`) {
		t.Fatalf("expected trimmed remote path in rclone mount script, got:\n%s", code)
	}
	if strings.Contains(code, "--allow-other") {
		t.Fatalf("must not pass --allow-other on Colab root container")
	}
}

func TestRuntimeExecuteRetriesTransientWSDialFailure(t *testing.T) {
	wsAttempts := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/kernels":
			_, _ = w.Write([]byte(`[{"id":"kern-retry"}]`))
		case r.URL.Path == "/api/kernels/kern-retry/channels":
			wsAttempts++
			if wsAttempts == 1 {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			var execReq jupyterMessage
			if err := conn.ReadJSON(&execReq); err != nil {
				return
			}
			parent := map[string]any{"msg_id": execReq.Header.MsgID}
			_ = conn.WriteJSON(map[string]any{
				"header":        map[string]any{"msg_id": "m1", "msg_type": "stream"},
				"parent_header": parent,
				"content":       map[string]any{"name": "stdout", "text": "OK_AFTER_RETRY\n"},
			})
			_ = conn.WriteJSON(map[string]any{
				"header":        map[string]any{"msg_id": "m2", "msg_type": "status"},
				"parent_header": parent,
				"content":       map[string]any{"execution_state": "idle"},
			})
			_ = conn.WriteJSON(map[string]any{
				"header":        map[string]any{"msg_id": "m3", "msg_type": "execute_reply"},
				"parent_header": parent,
				"content":       map[string]any{"status": "ok"},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	rt := NewRuntimeClient(srv.URL, "proxy-tok", "", "sess-retry")
	res, err := rt.Execute(context.Background(), `print("OK_AFTER_RETRY")`, ExecuteOptions{IdleTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("expected Execute to succeed after WS retry, got: %v", err)
	}
	if wsAttempts != 2 || !strings.Contains(res.Stdout, "OK_AFTER_RETRY") {
		t.Fatalf("expected 2 WS attempts and OK_AFTER_RETRY, got attempts=%d stdout=%q", wsAttempts, res.Stdout)
	}
}

func TestPluginSyncSerializesProcesses(t *testing.T) {
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// 从实际部署代码提取辅助脚本，仅将存储路径映射到临时目录，不执行部署或访问云盘。
	cmd := exec.CommandContext(ctx, py, "-B", "-c", `
import ast, fcntl, hashlib, pathlib, select, subprocess, sys, tarfile, tempfile

tree = ast.parse(sys.stdin.read())
call = next(n for n in ast.walk(tree) if isinstance(n, ast.Call)
    and isinstance(n.func, ast.Attribute) and n.func.attr == 'write_text'
    and isinstance(n.func.value, ast.Name) and n.func.value.id == 'SYNC_PLUGINS_SCRIPT')
script = ast.literal_eval(call.args[0])
with tempfile.TemporaryDirectory() as tmp:
    root = pathlib.Path(tmp)
    paths = {
        '/content/ComfyUI/custom_nodes': root / 'nodes',
        '/content/drive/MyDrive/Colab/ComfyUI/custom_nodes.tar.gz': root / 'persist/custom_nodes.tar.gz',
        '/content/.rclone.conf': root / 'rclone.conf',
        '/content/.rclone_remote': root / 'rclone_remote',
        '/tmp/.custom_nodes.manifest': root / 'manifest',
        '/tmp/custom_nodes.tar.gz.tmp': root / 'archive.tmp',
        '/tmp/.custom_nodes.sync.lock': root / 'sync.lock',
    }
    for old, new in paths.items():
        script = script.replace(old, str(new))
    script = script.replace('from pathlib import Path',
        'from pathlib import Path\nos.path.ismount = lambda _: True')
    lock_call = 'fcntl.flock(lock_file, fcntl.LOCK_EX)'
    assert lock_call in script, 'sync script must acquire the process lock'
    script = script.replace(lock_call, 'print("LOCK_READY", flush=True)\n' + lock_call)
    nodes = root / 'nodes'
    nodes.mkdir()
    node = nodes / 'node.py'
    node.write_text('before lock')
    children = []
    try:
        with open(root / 'sync.lock', 'a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            for args in ([], ['--force'], ['--record-only']):
                proc = subprocess.Popen([sys.executable, '-B', '-c', script, *args],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                children.append(proc)
                assert proc.stdout.readline().strip() == 'LOCK_READY'
                assert not select.select([proc.stdout], [], [], 0.15)[0], 'sync ran while lock was held'
                assert proc.poll() is None, 'sync must wait, not skip on contention'
            # 等待锁期间发生的变更必须被锁内的指纹计算与打包捕获。
            node.write_text('updated while waiting')
            fcntl.flock(lock, fcntl.LOCK_UN)
        outputs = []
        for proc in children:
            out, err = proc.communicate(timeout=10)
            assert proc.returncode == 0, (out, err)
            outputs.append(out)
        assert '[SYNC] ok' in outputs[1], 'forced sync must upload after waiting'
        with tarfile.open(root / 'persist/custom_nodes.tar.gz') as archive:
            assert archive.extractfile('./node.py').read() == b'updated while waiting'
        st = node.stat()
        expected = hashlib.sha256(f'F:node.py:{st.st_size}:{st.st_mtime_ns}'.encode()).hexdigest()
        assert (root / 'manifest').read_text().strip() == expected
    finally:
        for proc in children:
            if proc.poll() is None:
                proc.kill()
            proc.wait()
`)
	cmd.Stdin = strings.NewReader(deployScript)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("plugin sync process-lock regression failed: %v\n%s", err, out)
	}
}

func TestBuildDeployCodeExcludesGitAndThrottlesRcloneMigration(t *testing.T) {
	code := BuildDeployCode("pw123", "hf_tok", "civ_tok")
	for _, want := range []string{
		`"--exclude=.git"`,
		`'--exclude', '.git/**'`,
		`'--transfers', '4'`,
		`'--tpslimit', '8'`,
		`'--drive-pacer-min-sleep', '100ms'`,
		`gzip on;`,
		`application/json`,
		`/tmp/.custom_nodes.manifest`,
		`/content/start_comfy.py`,
		`/content/.comfy_env.json`,
		`registered tunnel connection`,
		`start_tunnel.py failed after`,
	} {
		if !strings.Contains(code, want) {
			t.Fatalf("expected deploy.py to contain %s", want)
		}
	}
	if strings.Contains(code, `'--transfers', '32'`) {
		t.Fatalf("deploy.py must not use 32 concurrent rclone transfers against Google Drive")
	}

	if py, err := exec.LookPath("python3"); err == nil {
		for name, src := range map[string]string{
			"deploy":       code,
			"rclone_mount": BuildRcloneMountCode("[gdrive]\ntype=drive\n", "gdrive:Colab/ComfyUI"),
			"sync_force":   BuildSyncPluginsCode(true),
			"sync_auto":    BuildSyncPluginsCode(false),
			"rotate_auth":  BuildRotateAuthAndGetURLCode("pw123"),
			"restart":      RestartComfyCode,
			"tunnel":       RestartTunnelCode,
		} {
			// compile 同时检查语法与作用域，ast.parse 无法发现非法 nonlocal。
			cmd := exec.Command(py, "-c", "import sys; compile(sys.stdin.read(), '<embedded>', 'exec')")
			cmd.Stdin = strings.NewReader(src)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("embedded python %q has syntax error: %v\n%s", name, err, string(out))
			}
		}

		// 验证 START_TUNNEL_SCRIPT 生成的独立脚本本身也具备合法语法。
		verifyTunnelCmd := exec.Command(py, "-c", `
import ast, sys
tree = ast.parse(sys.stdin.read())
call = next(n for n in ast.walk(tree) if isinstance(n, ast.Call)
    and isinstance(n.func, ast.Attribute) and n.func.attr == 'write_text'
    and isinstance(n.func.value, ast.Name) and n.func.value.id == 'START_TUNNEL_SCRIPT')
# START_TUNNEL_SCRIPT 使用 JoinedStr (f-string)，将 FormattedValue 替换为常量字符串后编译校验语法
class DummyFmt(ast.NodeTransformer):
    def visit_JoinedStr(self, node):
        parts = []
        for v in node.values:
            if isinstance(v, ast.Constant):
                parts.append(str(v.value))
            else:
                parts.append("'/tmp/dummy'")
        return ast.Constant(value="".join(parts))
fixed = DummyFmt().visit(call.args[0])
compile(fixed.value, '<start_tunnel.py>', 'exec')
`)
		verifyTunnelCmd.Stdin = strings.NewReader(deployScript)
		if out, err := verifyTunnelCmd.CombinedOutput(); err != nil {
			t.Fatalf("START_TUNNEL_SCRIPT generated python has syntax error: %v\n%s", err, string(out))
		}
	}
}

func TestAssignReusesCachedXSRFTokenOn412AndReconcilesOn503(t *testing.T) {
	var getCalls, postCalls int
	var lastPostTok string
	step := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/tun/m/assign" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method == http.MethodGet {
			getCalls++
			if getCalls == 3 {
				// 模拟 503 后对账发现云端其实已成功创建实例
				_, _ = w.Write([]byte(")]}'\n" + `{"endpoint":"gpu-l4-reconciled","accelerator":"L4","runtimeProxyInfo":{"url":"https://rt.example.com","token":"ptok","tokenExpiresInSeconds":3600}}`))
				return
			}
			tok := "xsrf-1"
			if getCalls >= 2 {
				tok = "xsrf-2"
			}
			_, _ = w.Write([]byte(")]}'\n" + `{"token":"` + tok + `"}`))
			return
		}
		if r.Method == http.MethodPost {
			postCalls++
			step++
			lastPostTok = r.Header.Get("X-Goog-Colab-Token")
			switch step {
			case 1, 2:
				// 前两次 412：第二次应直接复用 xsrf-1，不额外发 GET
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = w.Write([]byte(`{"error":"no capacity"}`))
			case 3:
				// 第三次模拟缓存令牌过期返 403，应自动 GET 换取 xsrf-2 并重试一次 POST
				w.WriteHeader(http.StatusForbidden)
			case 4:
				// 紧接上面的自动重试：模拟触发 429 并附带 Retry-After
				w.Header().Set("Retry-After", "17")
				w.WriteHeader(http.StatusTooManyRequests)
			case 5:
				// 第五次模拟云端排队网关 503，但后台已建好机器，触发 GET #3 对账拿回实例
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		}
	}))
	defer srv.Close()

	c := NewClient(srv.Client(), "0")
	c.SetDomain(srv.URL)
	nbh := uuid.New()

	// 第 1 次尝试：GET #1 + POST #1 -> 412
	if _, err := c.Assign(context.Background(), nbh, "L4", false); err == nil {
		t.Fatal("expected 412 error on attempt 1")
	}
	if getCalls != 1 || postCalls != 1 {
		t.Fatalf("attempt 1 expected get=1 post=1, got get=%d post=%d", getCalls, postCalls)
	}

	// 第 2 次尝试：直接复用缓存的 xsrf-1，仅发 POST #2（getCalls 保持为 1！）
	if _, err := c.Assign(context.Background(), nbh, "L4", false); err == nil {
		t.Fatal("expected 412 error on attempt 2")
	}
	if getCalls != 1 || postCalls != 2 || lastPostTok != "xsrf-1" {
		t.Fatalf("attempt 2 expected cached token reuse (get=1 post=2 tok=xsrf-1), got get=%d post=%d tok=%q", getCalls, postCalls, lastPostTok)
	}

	// 第 3 次尝试：POST #3 遇 403 -> 自动 GET #2 刷新为 xsrf-2 -> POST #4 返 429 (Retry-After: 17)
	_, err := c.Assign(context.Background(), nbh, "L4", false)
	var apiErr *APIError
	if err == nil || !strings.Contains(err.Error(), "429") {
		t.Fatalf("expected 429 error after token refresh retry, got %v", err)
	}
	if lastPostTok != "xsrf-2" {
		t.Fatalf("expected refreshed token xsrf-2, got %q", lastPostTok)
	}
	if ok := (err != nil); ok {
		if ae, ok := err.(*APIError); !ok || ae.RetryAfter != 17*time.Second {
			t.Fatalf("expected RetryAfter=17s on APIError, got %#v", err)
		} else {
			_ = apiErr
		}
	}

	// 第 4 次尝试：GET #3? 注意上一步 429 已清空缓存 -> 这里先调整：让新 nbh2 验证 503 对账
	nbh2 := uuid.New()
	getCalls = 2 // 下一次 GET 将是第 3 次（返回已分配实例）
	// 先预置缓存令牌使本次直接进 POST #5 (503) -> 触发 reconcile GET #3 拿回实例
	c.storeAssignToken(nbh2, "xsrf-pre", 1)
	got, err := c.Assign(context.Background(), nbh2, "L4", false)
	if err != nil {
		t.Fatalf("expected 503 reconciliation to recover assigned VM, got err: %v", err)
	}
	if got.Endpoint != "gpu-l4-reconciled" {
		t.Fatalf("unexpected reconciled endpoint: %q", got.Endpoint)
	}
}

func TestOAuthRevokedRefreshTokenSurfacesAuthErrorWithoutReconcile(t *testing.T) {
	var colabHits, tokenHits int
	tokenStatus := http.StatusBadRequest
	tokenBody := `{"error":"invalid_grant","error_description":"Token has been expired or revoked."}`

	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tokenHits++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(tokenStatus)
		_, _ = w.Write([]byte(tokenBody))
	}))
	defer tokenSrv.Close()

	colabSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		colabHits++
		w.WriteHeader(http.StatusOK)
	}))
	defer colabSrv.Close()

	tokFile := filepath.Join(t.TempDir(), "token.json")
	rawTok, _ := json.Marshal(StoredToken{
		Token:        "expired-access",
		RefreshToken: "revoked-refresh",
		TokenURI:     tokenSrv.URL,
		ClientID:     "test-client",
		ClientSecret: "test-secret",
		Expiry:       time.Now().Add(-time.Hour).UTC().Format(time.RFC3339),
	})
	if err := os.WriteFile(tokFile, rawTok, 0o600); err != nil {
		t.Fatal(err)
	}

	ts, err := LoadTokenSource(tokFile)
	if err != nil {
		t.Fatalf("LoadTokenSource failed: %v", err)
	}
	c := NewClient(ts.HTTPClient(5*time.Second), "0")
	c.SetDomain(colabSrv.URL)

	nbh := uuid.New()
	c.storeAssignToken(nbh, "cached-xsrf", 1)

	_, err = c.Assign(context.Background(), nbh, "L4", false)
	if !IsAuthError(err) {
		t.Fatalf("expected IsAuthError=true for 400 invalid_grant, got err=%v", err)
	}
	var authErr *AuthError
	if !errors.As(err, &authErr) || authErr.Code != "invalid_grant" {
		t.Fatalf("expected AuthError with Code=invalid_grant, got %#v", err)
	}
	if strings.Contains(err.Error(), colabSrv.URL) {
		t.Fatalf("expected raw request URL wrapper to be stripped, got %q", err.Error())
	}
	for _, want := range []string{"Google OAuth 凭据已失效或被吊销", "invalid_grant", "comfelle auth"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("expected %q in error message %q", want, err.Error())
		}
	}
	if tokenHits != 1 || colabHits != 0 {
		t.Fatalf("expected single token refresh attempt without extra reconcile GET, got tokenHits=%d colabHits=%d", tokenHits, colabHits)
	}

	// 验证 OAuth 令牌端点瞬态 503 不会被误判为凭据吊销
	tokenStatus = http.StatusServiceUnavailable
	tokenBody = `{"error":"temporarily_unavailable"}`
	_, err = c.ListAssignments(context.Background())
	if IsAuthError(err) {
		t.Fatalf("transient 503 from token endpoint must not be classified as AuthError: %v", err)
	}
	if got := OAuthTransientStatus(err); got != http.StatusServiceUnavailable {
		t.Fatalf("expected OAuthTransientStatus=503, got %d (err=%v)", got, err)
	}
}
