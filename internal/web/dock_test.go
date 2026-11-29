package web

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	"comfelle/internal/auth"
	"comfelle/internal/colab"
)

func TestDockDownloaderAndFreePosition(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node unavailable")
	}
	dock, err := assetsFS.ReadFile("assets/dock.js")
	if err != nil {
		t.Fatal(err)
	}
	// 使用真正生成给远端的扩展代码，验证下载器与本地悬浮球的事件契约。
	_, frontend, ok := strings.Cut(colab.BuildDeployCode("pw", "", ""), "DOWNLOADER_FRONTEND_SOURCE = r'''")
	if !ok {
		t.Fatal("downloader frontend missing")
	}
	frontend, _, ok = strings.Cut(frontend, "\n'''")
	if !ok {
		t.Fatal("downloader frontend terminator missing")
	}
	payload, err := json.Marshal(map[string]string{"dock": string(dock), "frontend": frontend})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, node, "-e", `
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const source = JSON.parse(fs.readFileSync(0, 'utf8'));

class Element {
  constructor(tag = 'div') {
    this.tagName = tag;
    this.style = {};
    this.children = [];
    this.nodes = new Map();
    this.listeners = new Map();
    this.classes = new Set();
    this.classList = {
      add: name => this.classes.add(name),
      remove: name => this.classes.delete(name),
      contains: name => this.classes.has(name),
      toggle: (name, enabled) => enabled ? this.classes.add(name) : this.classes.delete(name)
    };
  }
  appendChild(child) { this.children.push(child); }
  attachShadow() { this.shadow = new Element(); return this.shadow; }
  getElementById(id) {
    if (!this.nodes.has(id)) this.nodes.set(id, new Element());
    return this.nodes.get(id);
  }
  querySelector(selector) { return this.getElementById(selector); }
  addEventListener(name, fn) { this.listeners.set(name, fn); }
  dispatchEvent(event) { return this.listeners.get(event.type)?.(event); }
  setAttribute() {}
  setPointerCapture() {}
  releasePointerCapture() {}
}

async function check(saved) {
  const document = new Element();
  document.body = new Element();
  document.documentElement = new Element();
  document.createElement = tag => new Element(tag);
  const stored = new Map(saved ? [['colab_comfy_dock_pos_v1', JSON.stringify(saved)]] : []);
  const window = { innerWidth: 1000, innerHeight: 800, addEventListener() {}, location: {} };
  const requests = [];
  let setup;
  const context = vm.createContext({
    window, document, console,
    localStorage: { getItem: key => stored.get(key), setItem: (key, value) => stored.set(key, value) },
    CustomEvent: class { constructor(type) { this.type = type; } },
    app: { registerExtension: extension => { setup = extension.setup; } },
    setInterval() {},
    fetch: async path => {
      requests.push(path);
      return { ok: true, status: 200, json: async () =>
        path.endsWith('/dirs') ? { dirs: ['loras'] } :
        path.endsWith('/tasks') ? { tasks: [] } : { state: 'RUNNING', tunnel_healthy: true } };
    }
  });
  vm.runInContext(source.frontend.replace(/^import[^\n]*\n/, ''), context);
  await setup();
  assert.equal(document.body.children.length, 1, 'only the hidden download modal is mounted');
  assert.equal(document.body.children[0].tagName, 'div', 'no fixed downloader button');
  const modal = document.body.children[0];
  assert(modal.style.cssText.includes('display:none'), 'download modal starts hidden');

  vm.runInContext(source.dock, context);
  const shadow = document.documentElement.children[0].shadow;
  const wrap = shadow.getElementById('fab-wrap');
  const ball = shadow.getElementById('ball-btn');
  if (saved?.side === 'left') assert.equal(wrap.style.left, '12px', 'old positions still load');
  await shadow.getElementById('download-btn').onclick();
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(modal.style.display, 'block');
  assert(requests.includes('/colab_downloader/dirs'));
  assert(requests.includes('/colab_downloader/tasks'));
  modal.querySelector('#cd-close').onclick();
  assert.equal(modal.style.display, 'none');

  const dx = 300 - parseFloat(wrap.style.left);
  const dy = 250 - parseFloat(wrap.style.top);
  ball.listeners.get('pointerdown')({ button: 0, pointerType: 'mouse', pointerId: 1, clientX: 0, clientY: 0 });
  ball.listeners.get('pointermove')({ pointerId: 1, clientX: dx, clientY: dy });
  ball.listeners.get('pointerup')({ pointerId: 1 });
  assert.equal(wrap.style.left, '300px', 'release must not snap to an edge');
  assert.equal(wrap.style.top, '250px');
  assert.deepEqual(JSON.parse(stored.get('colab_comfy_dock_pos_v1')), { xRatio: 0.3, yRatio: 0.3125 });

  // 模拟刷新，恢复非边缘的横纵位置。
  window.__colabComfyDockMounted = false;
  vm.runInContext(source.dock, context);
  const restored = document.documentElement.children[1].shadow.getElementById('fab-wrap');
  assert.equal(restored.style.left, '300px');
  assert.equal(restored.style.top, '250px');
}
(async () => {
  await check(null);
  await check({ side: 'left', yRatio: 0.2 });
  await check({ xRatio: 0.4, yRatio: 0.3 });
})().catch(error => { console.error(error); process.exitCode = 1; });
`)
	cmd.Stdin = strings.NewReader(string(payload))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("dock interaction regression failed: %v\n%s", err, out)
	}
}

func TestPanelIconServedWithoutAuthAndLinkedInPages(t *testing.T) {
	hash, err := auth.HashPassword("secret123")
	if err != nil {
		t.Fatal(err)
	}
	auther, err := auth.New("admin", hash, "test-secret-key-0123456789abcdef", time.Hour, false, false)
	if err != nil {
		t.Fatal(err)
	}
	h := auther.RequireAuth(New(auther, nil))

	// 未登录访问 /panel/icon.svg 必须直接返回 200 SVG，使登录页与未开机标签页能正常加载图标
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/panel/icon.svg", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for unauthenticated /panel/icon.svg, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "image/svg+xml") {
		t.Fatalf("unexpected Content-Type %q", ct)
	}
	if !strings.Contains(rec.Body.String(), "<svg") {
		t.Fatalf("expected SVG body, got %q", rec.Body.String())
	}

	// 未登录访问 /panel 仍必须被鉴权重定向到 /panel/login
	recPanel := httptest.NewRecorder()
	reqPanel := httptest.NewRequest(http.MethodGet, "/panel", nil)
	reqPanel.Header.Set("Accept", "text/html")
	h.ServeHTTP(recPanel, reqPanel)
	if recPanel.Code != http.StatusFound || recPanel.Header().Get("Location") != "/panel/login" {
		t.Fatalf("expected 302 redirect to /panel/login, got %d loc=%q", recPanel.Code, recPanel.Header().Get("Location"))
	}

	for _, asset := range []string{"assets/login.html", "assets/panel.html"} {
		raw, err := assetsFS.ReadFile(asset)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), `href="/panel/icon.svg"`) {
			t.Fatalf("expected %s to link /panel/icon.svg", asset)
		}
	}
}
