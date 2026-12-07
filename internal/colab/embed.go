package colab

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"strings"
)

//go:embed deploy.py
var deployScript string

// BuildDeployCode 生成带环境变量注入的远端部署 Python 脚本。
func BuildDeployCode(comfyPassword, hfToken, civitaiToken string) string {
	return BuildDeployCodeWithRclone(comfyPassword, hfToken, civitaiToken, "", "")
}

// BuildDeployCodeWithRclone 生成合并了可选 rclone 挂载与 ComfyUI 并发部署的单次执行脚本。
// 当 rcloneConf 非空时，远端脚本将在单次执行内并发完成 rclone 挂载、单次 apt-get、快照拉取与提前隧道拉起。
func BuildDeployCodeWithRclone(comfyPassword, hfToken, civitaiToken, rcloneConf, rcloneRemote string) string {
	var b strings.Builder
	b.WriteString("import os\n")
	writeEnv := func(k, v string) {
		valJSON, _ := json.Marshal(v)
		fmt.Fprintf(&b, "os.environ[%q] = %s\n", k, string(valJSON))
	}
	writeEnv("COMFY_PASSWORD", comfyPassword)
	writeEnv("HF_TOKEN", hfToken)
	writeEnv("CIVITAI_TOKEN", civitaiToken)
	if strings.TrimSpace(rcloneConf) != "" {
		remote := strings.TrimRight(strings.TrimSpace(rcloneRemote), "/")
		if remote == "" {
			remote = "gdrive:Colab/ComfyUI"
		}
		writeEnv("RCLONE_CONF_TEXT", rcloneConf)
		writeEnv("RCLONE_REMOTE", remote)
	}
	b.WriteString("\n")
	b.WriteString(deployScript)
	return b.String()
}

// CheckDriveMountCode 检查持久化存储（原生 Drive 或 rclone）是否已挂载。
const CheckDriveMountCode = `import os
mounted = os.path.ismount("/content/drive") or os.path.ismount("/content/drive/MyDrive/Colab/ComfyUI")
print("DRIVE_IS_MOUNTED" if mounted else "DRIVE_NOT_MOUNTED")
`

// MountDriveCode 触发 Colab 原生 Google Drive 挂载（未配置 rclone 时的兜底方案）。
const MountDriveCode = `from google.colab import drive
drive.mount("/content/drive")
`

// KeepalivePingCode 轻量保活心跳代码。
const KeepalivePingCode = `print("ping")`

// BuildSyncPluginsCode 生成流式调用 /content/sync_plugins.py（及可选增量 /content/sync_venv.py）的代码；
// 执行期间实时转发日志并输出周期心跳防止长传触发 IdleTimeout；force=true 时仅强制上传 custom_nodes。
func BuildSyncPluginsCode(force bool) string {
	extra := ""
	if force {
		extra = `, "--force"`
	}
	return fmt.Sprintf(`import subprocess, sys, threading, time
from pathlib import Path

def _run_sync(label, argv, fatal):
    start = time.monotonic()
    proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    tail = []
    done = threading.Event()
    def _reader():
        try:
            assert proc.stdout is not None
            for line in proc.stdout:
                print(line, end="", flush=True)
                tail.append(line)
                if len(tail) > 25:
                    del tail[:-25]
        finally:
            done.set()
    t = threading.Thread(target=_reader, daemon=True)
    t.start()
    while proc.poll() is None:
        if done.wait(15):
            break
        if proc.poll() is None:
            print(f"[{label}] 正在打包上传快照，已耗时 {int(time.monotonic() - start)}s...", flush=True)
    proc.wait()
    t.join(timeout=2)
    if proc.returncode != 0:
        msg = "".join(tail)[-1200:]
        if fatal:
            raise RuntimeError(f"{argv[1]} failed (exit {proc.returncode}): {msg}")
        print(f"[{label}] warning (exit {proc.returncode}): {msg[-600:]}", flush=True)

script = Path("/content/sync_plugins.py")
if script.is_file():
    _run_sync("SYNC", [sys.executable, str(script)%s], True)
else:
    print("[SYNC] skipped (sync_plugins.py absent)", flush=True)

venv_script = Path("/content/sync_venv.py")
if venv_script.is_file():
    _run_sync("VENV-SYNC", [sys.executable, str(venv_script)], False)
`, extra)
}

// BuildRotateAuthAndGetURLCode 用于网关重启后热接管存活会话：
// 1. 仅在 ComfyUI 已存活时平滑轮换 nginx Basic Auth 密码（零中断）；
// 2. 若 tunnel 仍存活则直接返回现有 URL，否则调用统一脚本 /content/start_tunnel.py 重拉。
func BuildRotateAuthAndGetURLCode(comfyPassword string) string {
	pwJSON, _ := json.Marshal(comfyPassword)
	return fmt.Sprintf(`import os, re, subprocess, sys, urllib.request
from pathlib import Path

pw = %s
def comfy_up():
    try:
        with urllib.request.urlopen("http://127.0.0.1:8188/system_stats", timeout=3) as r:
            return r.status == 200
    except Exception:
        return False

if not comfy_up():
    print("[RECONCILE] COMFY_NOT_RUNNING")
else:
    ht = subprocess.run(["htpasswd", "-niB", "comfy"], input=pw + "\n", capture_output=True, text=True, check=True).stdout
    Path("/content/.comfy_htpasswd").write_text(ht)
    os.chmod("/content/.comfy_htpasswd", 0o644)
    conf = Path("/content/nginx-comfy.conf")
    pidf = Path("/content/nginx-comfy.pid")
    if conf.exists() and pidf.exists():
        subprocess.run(["nginx", "-s", "reload", "-c", str(conf)], check=False)
    url = ""
    urlf = Path("/content/comfy_url.txt")
    cf_alive = subprocess.run(["pgrep", "-f", "cloudflared tunnel"], stdout=subprocess.DEVNULL).returncode == 0
    if cf_alive and urlf.exists():
        m = re.search(r"https://[a-zA-Z0-9-]+\.trycloudflare\.com", urlf.read_text(errors="replace"))
        if m:
            url = m.group(0)
    if url:
        print("[READY_URL] " + url)
    elif Path("/content/start_tunnel.py").is_file():
        r = subprocess.run([sys.executable, "/content/start_tunnel.py"], capture_output=True, text=True)
        if r.stdout:
            print(r.stdout, end="", flush=True)
        if r.stderr:
            print(r.stderr, end="", file=sys.stderr, flush=True)
        if r.returncode != 0:
            raise RuntimeError(f"start_tunnel.py failed (exit {r.returncode}): {(r.stderr or r.stdout)[-1200:]}")
    else:
        print("[RECONCILE] NO_URL")
`, string(pwJSON))
}

// RestartTunnelCode 在隧道掉线但 VM 存活时调用统一脚本 /content/start_tunnel.py 重拉隧道。
const RestartTunnelCode = `import subprocess, sys
r = subprocess.run([sys.executable, "/content/start_tunnel.py"], capture_output=True, text=True)
if r.stdout:
    print(r.stdout, end="", flush=True)
if r.stderr:
    print(r.stderr, end="", file=sys.stderr, flush=True)
if r.returncode != 0:
    raise RuntimeError(f"start_tunnel.py failed (exit {r.returncode}): {(r.stderr or r.stdout)[-1200:]}")
`

// RestartComfyCode 调用统一脚本 /content/start_comfy.py --restart 重启 ComfyUI 进程（保留 VM、存储挂载、环境变量与隧道）。
const RestartComfyCode = `import subprocess, sys
proc = subprocess.Popen(
    [sys.executable, "/content/start_comfy.py", "--restart"],
    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
)
tail = []
assert proc.stdout is not None
for line in proc.stdout:
    print(line, end="", flush=True)
    tail.append(line)
    if len(tail) > 25:
        del tail[:-25]
proc.wait()
if proc.returncode != 0:
    raise RuntimeError(f"start_comfy.py --restart failed (exit {proc.returncode}): {''.join(tail)[-1200:]}")
`
