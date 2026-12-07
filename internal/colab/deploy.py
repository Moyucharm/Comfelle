"""在 Google Colab VM 内执行的幂等 ComfyUI 部署脚本。

特性：
- 仅持久化 app / models / custom_nodes / workflows / venv 增量依赖快照到持久化存储；
- 绝不持久化图片（output / input / temp / user 均排除在同步之外，不启用任何本地收图扩展）；
- 使用本机 nginx (127.0.0.1:8787) 对全路径启用 HTTP Basic Auth（用户名 comfy，bcrypt 哈希）；
- 通过 Cloudflare Quick Tunnel 暴露加密隧道并输出 [READY_URL]；
- 并发 DAG 启动：单次合并 apt-get、并行拉取快照与提前预热加密隧道；
- 幂等设计：对已运行的 ComfyUI / nginx / 插件与依赖同步守护支持平滑接管与密码热轮换。
"""

import contextlib
import hashlib
import importlib.metadata
import json
import os
import re
import shutil
import site
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

DRIVE_MOUNT_PATH = '/content/drive'
PERSIST_ROOT = Path('/content/drive/MyDrive/Colab/ComfyUI')
LOCAL_COMFY_PATH = Path('/content/ComfyUI')
CUSTOM_NODES_STAGING = Path('/content/.custom_nodes_staging')
COMFY_REPO_URL = 'https://github.com/comfyanonymous/ComfyUI.git'
COMFY_REPO_BRANCH = 'master'
PERSIST_NODES_DIR = PERSIST_ROOT / 'custom_nodes'
MANAGER_REPO_URL = 'https://github.com/ltdrdata/ComfyUI-Manager.git'
VENV_PATH = Path('/content/venv')
VENV_PYTHON = VENV_PATH / 'bin' / 'python'
VENV_ARCHIVE_NAME = 'venv.tar.gz'
VENV_META_NAME = 'venv.meta.json'
VENV_LOCAL_META = VENV_PATH / '.comfelle_venv_meta.json'
SYS_MIRROR_MARKER = 'comfelle-sys-mirror'
PROTECTED_SYSTEM_PKGS = ('torch', 'torchvision', 'torchaudio', 'triton', 'xformers')
PEP440_RE = re.compile(
    r'^v?(?:\d+!)?\d+(?:\.\d+)*(?:(?:a|b|rc)\d+)?(?:\.post\d+)?(?:\.dev\d+)?(?:\+[a-zA-Z0-9]+(?:\.[a-zA-Z0-9]+)*)?$',
    re.IGNORECASE,
)
COMFY_PORT = 8188
PROXY_PORT = 8787
COMFY_LAUNCH_ARGS = ['--dont-print-server', '--disable-mmap']
PLUGIN_SYNC_INTERVAL_SEC = 300
CLOUDFLARED_URL = 'https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64'
CLOUDFLARED_BIN = '/usr/local/bin/cloudflared'
URL_FILE = Path('/content/comfy_url.txt')
NGINX_CONF = Path('/content/nginx-comfy.conf')
NGINX_PID = Path('/content/nginx-comfy.pid')
HTPASSWD_FILE = Path('/content/.comfy_htpasswd')
RCLONE_LOG = Path('/content/rclone.log')
TUNNEL_URL_RE = re.compile(r'https://[a-zA-Z0-9-]+\.trycloudflare\.com')
_PRINT_LOCK = threading.Lock()

DOWNLOADER_BACKEND_SOURCE = r'''"""Optional ComfyUI model downloader limited to Hugging Face and Civitai."""
import os
import queue
import re
import subprocess
import threading
import urllib.parse
import urllib.request
from pathlib import Path
from aiohttp import web
import folder_paths
import server

TASKS = []
Q = queue.Queue()
ALLOWED_DIRS = {'checkpoints','diffusion_models','text_encoders','vae','loras','clip','clip_vision','controlnet','unet','upscale_models','embeddings','hypernetworks','diffusers','ipadapter'}
ARIA2_ARGS = ['--console-log-level=error','--summary-interval=1','--max-connection-per-server=8','-x','8','-s','8','-c','--allow-overwrite=false']

def official_host(url):
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme != 'https' or parsed.username or parsed.password or parsed.port not in (None, 443):
        raise ValueError('HTTPS official download URL required')
    host = (parsed.hostname or '').lower()
    if host not in ('huggingface.co', 'www.civitai.com', 'civitai.com'):
        raise ValueError('Only huggingface.co and civitai.com are allowed')
    return host

USER_AGENT = 'ComfyUI-Colab-Downloader'

def resolve(url):
    host = official_host(url)
    headers = {'User-Agent': USER_AGENT}
    token = os.environ.get('HF_TOKEN', '') if host == 'huggingface.co' else os.environ.get('CIVITAI_TOKEN', '')
    if token:
        headers['Authorization'] = 'Bearer ' + token
    class SafeRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers_, newurl):
            dest = urllib.parse.urlparse(newurl)
            if dest.scheme != 'https':
                raise ValueError('Redirect must use HTTPS')
            next_req = super().redirect_request(req, fp, code, msg, headers_, newurl)
            if next_req is not None and dest.hostname != host:
                next_req.remove_header('Authorization')
            return next_req
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.build_opener(SafeRedirect()).open(req, timeout=90) as resp:
        final_url = resp.geturl()
        disp = resp.headers.get('Content-Disposition', '')
        m = re.search(r"filename\*=UTF-8''([^;]+)", disp, re.I)
        if m:
            filename = urllib.parse.unquote(m.group(1))
        else:
            m = re.search(r'filename="?([^";]+)', disp, re.I)
            filename = m.group(1) if m else urllib.parse.unquote(os.path.basename(urllib.parse.urlparse(final_url).path))
    filename = os.path.basename(filename.replace('\\', '/')).strip()
    if not filename or filename in ('.', '..') or '/' in filename or '\x00' in filename:
        raise ValueError('Could not resolve a safe filename')
    aria2_headers = ['User-Agent: ' + USER_AGENT]
    final_host = (urllib.parse.urlparse(final_url).hostname or '').lower()
    if token and final_host == host:
        aria2_headers.append('Authorization: Bearer ' + token)
    return final_url, filename, aria2_headers

def download(task, url, dest):
    try:
        final_url, filename, aria2_headers = resolve(url)
        task['filename'] = filename
        destfile = Path(dest) / filename
        if destfile.exists() and not Path(str(destfile) + '.aria2').exists():
            task['status'] = 'Already exists'
            return
        task['status'] = 'Downloading...'
        header_args = [f'--header={h}' for h in aria2_headers]
        cmd = ['aria2c', *ARIA2_ARGS, *header_args, '-d', str(dest), '-o', filename, final_url]
        proc = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        if proc.returncode:
            raise RuntimeError((proc.stderr or '')[-300:])
        task['status'] = '下载完成: ' + filename
        if hasattr(folder_paths, 'filename_list_cache'):
            folder_paths.filename_list_cache.clear()
    except Exception as exc:
        task['status'] = '失败: ' + str(exc)[:200]

def worker():
    while True:
        task, url, folder = Q.get()
        try:
            download(task, url, folder)
        finally:
            Q.task_done()

threading.Thread(target=worker, daemon=True).start()

@server.PromptServer.instance.routes.get('/colab_downloader/dirs')
async def dirs(request):
    base = Path(folder_paths.models_dir)
    return web.json_response({'dirs': sorted(p.name for p in base.iterdir() if p.is_dir() and p.name in ALLOWED_DIRS)})

@server.PromptServer.instance.routes.get('/colab_downloader/tasks')
async def tasks(request):
    return web.json_response({'tasks': TASKS[:100]})

@server.PromptServer.instance.routes.post('/colab_downloader/download')
async def add(request):
    try:
        data = await request.json()
        subdir = data.get('subdir', '')
        url = data.get('url', '').strip()
        if not isinstance(subdir, str) or subdir not in ALLOWED_DIRS:
            raise ValueError('Choose one of the allowed model directories')
        official_host(url)
        base = Path(folder_paths.models_dir).resolve()
        target = (base / subdir).resolve()
        if os.path.commonpath([str(base), str(target)]) != str(base):
            raise ValueError('Invalid model directory')
        target.mkdir(parents=True, exist_ok=True)
        task = {'subdir': subdir, 'filename': 'Waiting', 'status': '排队中'}
        TASKS.insert(0, task)
        Q.put((task, url, target))
        return web.json_response({'ok': True})
    except (ValueError, TypeError) as exc:
        return web.json_response({'error': str(exc)}, status=400)

NODE_CLASS_MAPPINGS = {}
WEB_DIRECTORY = './js'
'''

DOWNLOADER_FRONTEND_SOURCE = r'''import { app } from "../../scripts/app.js";

const esc = (s) => String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
app.registerExtension({
    name: "colab.ModelDownloader",
    async setup() {
        const modal = document.createElement("div");
        modal.style.cssText = "display:none;position:fixed;top:50px;right:20px;width:440px;background:#1e1e1e;color:#e5e5e5;border:1px solid #444;border-radius:6px;padding:16px;z-index:9999;box-shadow:0 8px 24px rgba(0,0,0,0.6);font-family:sans-serif;font-size:13px;";
        modal.innerHTML = `
            <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px;">
                <strong>模型下载器 (aria2c)</strong>
                <button id="cd-close" style="background:none;border:none;color:#aaa;cursor:pointer;font-size:16px;">X</button>
            </div>
            <div style="margin-bottom:8px;">
                <label style="display:block;margin-bottom:4px;">目标目录 (models/...):</label>
                <input id="cd-subdir" list="cd-dirs-list" type="text" placeholder="diffusion_models / text_encoders / vae / loras" style="width:100%;box-sizing:border-box;padding:6px;background:#2d2d2d;color:#fff;border:1px solid #555;border-radius:4px;" />
                <datalist id="cd-dirs-list"></datalist>
            </div>
            <div style="margin-bottom:12px;">
                <label style="display:block;margin-bottom:4px;">下载 URL:</label>
                <input id="cd-url" type="text" placeholder="https://..." style="width:100%;box-sizing:border-box;padding:6px;background:#2d2d2d;color:#fff;border:1px solid #555;border-radius:4px;" />
            </div>
            <button id="cd-submit" style="width:100%;padding:8px;background:#16a34a;color:#fff;border:none;border-radius:4px;cursor:pointer;font-weight:bold;">加入下载队列</button>
            <div id="cd-tasks" style="margin-top:12px;max-height:200px;overflow-y:auto;border-top:1px solid #333;padding-top:8px;"></div>
        `;
        document.body.appendChild(modal);

        async function refreshDirs() {
            const res = await fetch("/colab_downloader/dirs");
            const data = await res.json();
            const dl = modal.querySelector("#cd-dirs-list");
            dl.innerHTML = data.dirs.map(d => `<option value="${esc(d)}"></option>`).join("");
        }

        let completedSet = new Set();
        async function refreshTasks() {
            if (modal.style.display === "none") return;
            const res = await fetch("/colab_downloader/tasks");
            const data = await res.json();
            const box = modal.querySelector("#cd-tasks");
            box.innerHTML = data.tasks.map(t => `<div style="padding:4px 0;border-bottom:1px solid #2a2a2a;"><div><b>[${esc(t.subdir)}]</b> ${esc(t.filename)}</div><div style="color:#9ca3af;">${esc(t.status)}</div></div>`).join("") || "<div>暂无下载任务</div>";
            for (const t of data.tasks) {
                if (t.status.startsWith("下载完成:") && !completedSet.has(t.filename)) {
                    completedSet.add(t.filename);
                    if (app.refreshComboInNodes) {
                        await app.refreshComboInNodes();
                    }
                }
            }
        }

        document.addEventListener("comfelle:open-model-downloader", async () => {
            modal.style.display = "block";
            await refreshDirs();
            await refreshTasks();
        });
        modal.querySelector("#cd-close").onclick = () => { modal.style.display = "none"; };
        modal.querySelector("#cd-submit").onclick = async () => {
            const subdir = modal.querySelector("#cd-subdir").value.trim();
            const urlInput = modal.querySelector("#cd-url");
            const url = urlInput.value.trim();
            if (!subdir || !url) return;
            await fetch("/colab_downloader/download", {
                method: "POST",
                headers: {"Content-Type": "application/json"},
                body: JSON.stringify({subdir, url})
            });
            urlInput.value = "";
            await refreshDirs();
            await refreshTasks();
        };
        setInterval(refreshTasks, 2000);
    }
});
'''


def log(msg, *, file=None, end='\n'):
    with _PRINT_LOCK:
        print(msg, file=file or sys.stdout, end=end, flush=True)


def run(argv, **kwargs):
    return subprocess.run(argv, check=True, **kwargs)


def emit_stage(pct, title):
    log(f'[STAGE {pct}] {title}')


def run_with_heartbeat(label, argv, *, env=None, cwd=None, interval=8):
    start = time.monotonic()
    log(f'{label}...')
    proc = subprocess.Popen(
        argv,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
        cwd=cwd,
    )
    tail = []
    done = threading.Event()

    def _reader():
        try:
            assert proc.stdout is not None
            for raw in proc.stdout:
                line = raw.strip()
                if line:
                    tail.append(line)
                    if len(tail) > 25:
                        del tail[:-25]
        finally:
            done.set()

    t = threading.Thread(target=_reader, daemon=True)
    t.start()

    while proc.poll() is None:
        if done.wait(interval):
            break
        if proc.poll() is None:
            elapsed = int(time.monotonic() - start)
            hint = f' | {tail[-1][:80]}' if tail else ''
            log(f'{label} 进行中，已耗时 {elapsed}s{hint}')

    proc.wait()
    t.join(timeout=2)
    elapsed = int(time.monotonic() - start)
    if proc.returncode != 0:
        msg = '\n'.join('  ' + l for l in tail[-20:])
        raise RuntimeError(f'{label} 失败 (exit {proc.returncode}, {elapsed}s):\n{msg}')
    log(f'{label} 完成，耗时 {elapsed}s')


def comfy_is_up():
    try:
        with urllib.request.urlopen(f'http://127.0.0.1:{COMFY_PORT}/system_stats', timeout=3) as resp:
            return resp.status == 200
    except Exception:
        return False


RCLONE_CONF = Path('/content/.rclone.conf')
RCLONE_REMOTE_FILE = Path('/content/.rclone_remote')
COMFY_ENV_FILE = Path('/content/.comfy_env.json')
SYNC_PLUGINS_SCRIPT = Path('/content/sync_plugins.py')
SYNC_VENV_SCRIPT = Path('/content/sync_venv.py')
START_TUNNEL_SCRIPT = Path('/content/start_tunnel.py')
START_COMFY_SCRIPT = Path('/content/start_comfy.py')


def write_rclone_config(conf_text, remote):
    RCLONE_CONF.write_text(conf_text, encoding='utf-8')
    RCLONE_CONF.chmod(0o600)
    RCLONE_REMOTE_FILE.write_text(remote.strip().rstrip('/') + '\n', encoding='utf-8')
    RCLONE_REMOTE_FILE.chmod(0o600)


def persist_comfy_env():
    data = {
        'HF_TOKEN': os.environ.get('HF_TOKEN', ''),
        'CIVITAI_TOKEN': os.environ.get('CIVITAI_TOKEN', ''),
    }
    COMFY_ENV_FILE.write_text(json.dumps(data), encoding='utf-8')
    COMFY_ENV_FILE.chmod(0o600)


def rclone_remote_root():
    if RCLONE_CONF.is_file() and RCLONE_REMOTE_FILE.is_file() and shutil.which('rclone'):
        return RCLONE_REMOTE_FILE.read_text(encoding='utf-8').strip().rstrip('/')
    return ''


def storage_is_mounted():
    return os.path.ismount(PERSIST_ROOT) or os.path.ismount(DRIVE_MOUNT_PATH)


def rclone_lsf(rel_path):
    remote = rclone_remote_root()
    if not remote:
        return []
    target = f'{remote}/{rel_path.lstrip("/")}' if rel_path else remote
    r = subprocess.run(
        ['rclone', 'lsf', '--config', str(RCLONE_CONF), '--max-depth', '1', target],
        capture_output=True, text=True, timeout=30,
    )
    if r.returncode != 0:
        return []
    return [line.strip() for line in r.stdout.splitlines() if line.strip()]


def pull_json_meta(filename, remote_entries=None):
    remote = rclone_remote_root()
    if remote:
        entries = remote_entries if remote_entries is not None else set(rclone_lsf(''))
        if filename not in entries:
            return None
        r = subprocess.run(
            ['rclone', 'cat', '--config', str(RCLONE_CONF), f'{remote}/{filename}'],
            capture_output=True, text=True, timeout=30,
        )
        if r.returncode != 0 or not r.stdout.strip():
            return None
        try:
            data = json.loads(r.stdout)
            return data if isinstance(data, dict) else None
        except Exception:
            return None

    meta_file = PERSIST_ROOT / filename
    if not meta_file.is_file():
        return None
    try:
        data = json.loads(meta_file.read_text(encoding='utf-8'))
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def pull_archive(label, archive_name, dst_dir, remote_entries=None):
    dst_dir.mkdir(parents=True, exist_ok=True)
    remote = rclone_remote_root()
    if remote:
        entries = remote_entries if remote_entries is not None else set(rclone_lsf(''))
        if archive_name not in entries:
            return False
        local_tmp = Path('/tmp') / archive_name
        local_tmp.unlink(missing_ok=True)
        run_with_heartbeat(
            f'{label}（rclone 直拉单文件）',
            ['rclone', 'copyto', '--config', str(RCLONE_CONF), f'{remote}/{archive_name}', str(local_tmp)],
            interval=8,
        )
        size_mb = local_tmp.stat().st_size / (1024 * 1024)
        run_with_heartbeat(
            f'{label}（解压 {size_mb:.1f} MB）',
            ['tar', '-xzf', str(local_tmp), '-C', str(dst_dir)],
            interval=8,
        )
        local_tmp.unlink(missing_ok=True)
        return True

    src_archive = PERSIST_ROOT / archive_name
    if not src_archive.is_file() or src_archive.stat().st_size == 0:
        return False
    size_mb = src_archive.stat().st_size / (1024 * 1024)
    run_with_heartbeat(
        f'{label}（解压 {size_mb:.1f} MB）',
        ['tar', '-xzf', str(src_archive), '-C', str(dst_dir)],
        interval=8,
    )
    return True


def push_archive(label, src_dir, archive_name, excludes):
    start = time.monotonic()
    local_tmp = Path('/tmp') / (archive_name + '.tmp')
    local_tmp.unlink(missing_ok=True)
    try:
        is_gnu_tar = 'GNU' in subprocess.run(['tar', '--version'], capture_output=True, text=True).stdout
        warn_args = ['--warning=no-file-changed'] if is_gnu_tar else []
        run_with_heartbeat(f'{label}（本地打包）', ['tar', '-czf', str(local_tmp), *warn_args, *excludes, '-C', str(src_dir), '.'], interval=8)
        size_mb = local_tmp.stat().st_size / (1024 * 1024)
        remote = rclone_remote_root()
        if remote:
            run_with_heartbeat(
                f'{label}（rclone 同步上传 {size_mb:.1f} MB）',
                ['rclone', 'copyto', '--config', str(RCLONE_CONF), str(local_tmp), f'{remote}/{archive_name}'],
                interval=8,
            )
        else:
            dst_archive = PERSIST_ROOT / archive_name
            dst_archive.parent.mkdir(parents=True, exist_ok=True)
            remote_tmp = dst_archive.with_name(dst_archive.name + '.tmp')
            shutil.copyfile(local_tmp, remote_tmp)
            os.replace(remote_tmp, dst_archive)
    finally:
        local_tmp.unlink(missing_ok=True)
    elapsed = int(time.monotonic() - start)
    log(f'{label} 已写入持久化存储，大小 {size_mb:.1f} MB，耗时 {elapsed}s')


def ensure_helper_scripts():
    SYNC_PLUGINS_SCRIPT.write_text(
        '''#!/usr/bin/env python3
import fcntl, hashlib, os, shutil, subprocess, sys, time
from pathlib import Path

# 所有同步入口共用进程锁，覆盖指纹检查、打包、上传与指纹更新；锁文件不可删除。
lock_file = open("/tmp/.custom_nodes.sync.lock", "a")
fcntl.flock(lock_file, fcntl.LOCK_EX)

src = Path("/content/ComfyUI/custom_nodes")
dst = Path("/content/drive/MyDrive/Colab/ComfyUI/custom_nodes.tar.gz")
rclone_conf = Path("/content/.rclone.conf")
rclone_remote_file = Path("/content/.rclone_remote")
manifest_file = Path("/tmp/.custom_nodes.manifest")

force = "--force" in sys.argv[1:]
record_only = "--record-only" in sys.argv[1:]

TOP_SKIP = {"colab_model_downloader", "colab_local_image"}
DIR_SKIP = {".git", "__pycache__"}

def calc_digest(root: Path) -> str:
    entries = []
    root_str = str(root)
    for dirpath, dirnames, filenames in os.walk(root_str, followlinks=False):
        rel_dir = os.path.relpath(dirpath, root_str)
        if rel_dir == ".":
            dirnames[:] = sorted(d for d in dirnames if d not in TOP_SKIP and d not in DIR_SKIP)
        else:
            dirnames[:] = sorted(d for d in dirnames if d not in DIR_SKIP)
            entries.append(f"D:{rel_dir}")
        for fn in sorted(filenames):
            if fn.endswith(".pyc"):
                continue
            full = os.path.join(dirpath, fn)
            rel = fn if rel_dir == "." else f"{rel_dir}/{fn}"
            try:
                if os.path.islink(full):
                    entries.append(f"L:{rel}:{os.readlink(full)}")
                else:
                    st = os.stat(full, follow_symlinks=False)
                    entries.append(f"F:{rel}:{st.st_size}:{st.st_mtime_ns}")
            except OSError:
                continue
    return hashlib.sha256("\\n".join(entries).encode("utf-8")).hexdigest()

if not src.is_dir():
    print("[SYNC] skipped (custom_nodes absent)", flush=True)
    sys.exit(0)

digest = calc_digest(src)
if record_only:
    manifest_file.write_text(digest, encoding="utf-8")
    sys.exit(0)

has_rclone = rclone_conf.is_file() and rclone_remote_file.is_file() and shutil.which("rclone") is not None
mounted = os.path.ismount("/content/drive") or os.path.ismount("/content/drive/MyDrive/Colab/ComfyUI")
if not (has_rclone or mounted):
    print("[SYNC] skipped (storage unavailable)", flush=True)
    sys.exit(0)

if not force and manifest_file.is_file() and manifest_file.read_text(encoding="utf-8").strip() == digest:
    print("[SYNC] custom_nodes 未变更，跳过打包上传", flush=True)
    sys.exit(0)

start = time.monotonic()
local_tmp = Path("/tmp/custom_nodes.tar.gz.tmp")
local_tmp.unlink(missing_ok=True)
try:
    is_gnu_tar = "GNU" in subprocess.run(["tar", "--version"], capture_output=True, text=True).stdout
    warn_args = ["--warning=no-file-changed"] if is_gnu_tar else []
    r = subprocess.run([
        "tar", "-czf", str(local_tmp),
        *warn_args,
        "--exclude=./colab_model_downloader",
        "--exclude=./colab_local_image",
        "--exclude=.git",
        "--exclude=__pycache__",
        "--exclude=*.pyc",
        "-C", str(src), ".",
    ], capture_output=True, text=True)
    allowed_rc = (0, 1) if is_gnu_tar else (0,)
    if r.returncode not in allowed_rc or not local_tmp.is_file() or local_tmp.stat().st_size == 0:
        print(f"[SYNC] tar failed (exit {r.returncode}): {(r.stderr or r.stdout)[-500:]}", flush=True)
        sys.exit(r.returncode or 1)

    size_mb = local_tmp.stat().st_size / (1024 * 1024)
    if has_rclone:
        remote = rclone_remote_file.read_text(encoding="utf-8").strip().rstrip("/")
        up = subprocess.run(
            ["rclone", "copyto", "--config", str(rclone_conf), str(local_tmp), f"{remote}/custom_nodes.tar.gz"],
            capture_output=True, text=True,
        )
        if up.returncode != 0:
            print(f"[SYNC] rclone copyto failed (exit {up.returncode}): {(up.stderr or up.stdout)[-500:]}", flush=True)
            sys.exit(up.returncode)
        manifest_file.write_text(digest, encoding="utf-8")
        print(f"[SYNC] rclone ok ({size_mb:.1f} MB, {int(time.monotonic() - start)}s)", flush=True)
    else:
        dst.parent.mkdir(parents=True, exist_ok=True)
        remote_tmp = dst.with_name(dst.name + ".tmp")
        shutil.copyfile(local_tmp, remote_tmp)
        os.replace(remote_tmp, dst)
        manifest_file.write_text(digest, encoding="utf-8")
        print(f"[SYNC] ok ({size_mb:.1f} MB, {int(time.monotonic() - start)}s)", flush=True)
finally:
    local_tmp.unlink(missing_ok=True)
''',
        encoding='utf-8',
    )
    SYNC_PLUGINS_SCRIPT.chmod(0o755)

    SYNC_VENV_SCRIPT.write_text(
        '''#!/usr/bin/env python3
import fcntl, hashlib, json, os, shutil, subprocess, sys, time
from pathlib import Path

# 所有 venv 同步入口共用进程锁，覆盖镜像清理、指纹计算、打包上传与指纹更新；锁文件不可删除。
lock_file = open("/tmp/.venv.sync.lock", "a")
fcntl.flock(lock_file, fcntl.LOCK_EX)

src = Path("/content/venv")
comfy_root = Path("/content/ComfyUI")
dst = Path("/content/drive/MyDrive/Colab/ComfyUI/venv.tar.gz")
dst_meta = Path("/content/drive/MyDrive/Colab/ComfyUI/venv.meta.json")
local_meta = src / ".comfelle_venv_meta.json"
rclone_conf = Path("/content/.rclone.conf")
rclone_remote_file = Path("/content/.rclone_remote")
manifest_file = Path("/tmp/.venv.manifest")

force = "--force" in sys.argv[1:]
record_only = "--record-only" in sys.argv[1:]
daemon_mode = "--daemon" in sys.argv[1:]
DIR_SKIP = {"__pycache__"}
META_FILENAME = ".comfelle_venv_meta.json"

def installer_in_progress(venv_root: Path) -> bool:
    proc_root = Path("/proc")
    if not proc_root.is_dir():
        return False
    venv_str = str(venv_root)
    my_pid = os.getpid()
    for entry in proc_root.iterdir():
        if not entry.name.isdigit() or int(entry.name) == my_pid:
            continue
        try:
            args = [a for a in (entry / "cmdline").read_bytes().decode("utf-8", "ignore").split("\\x00") if a]
        except OSError:
            continue
        if not args:
            continue
        joined = " ".join(args)
        basenames = {os.path.basename(a) for a in args}
        if venv_str in joined and ("pip" in basenames or "install.py" in basenames):
            return True
        if os.path.basename(args[0]) == "uv" and "pip" in args and "install" in args:
            return True
    return False

def cleanup_sys_mirrors(venv_root: Path):
    for dist_info in venv_root.glob("lib/python*/site-packages/*.dist-info"):
        inst = dist_info / "INSTALLER"
        try:
            if inst.is_file() and inst.read_text(encoding="utf-8", errors="ignore").strip() == "comfelle-sys-mirror":
                shutil.rmtree(dist_info, ignore_errors=True)
        except OSError:
            continue

def calc_digest(root: Path) -> str:
    entries = []
    root_str = str(root)
    for dirpath, dirnames, filenames in os.walk(root_str, followlinks=False):
        rel_dir = os.path.relpath(dirpath, root_str)
        dirnames[:] = sorted(d for d in dirnames if d not in DIR_SKIP)
        if rel_dir != ".":
            entries.append(f"D:{rel_dir}")
        for fn in sorted(filenames):
            if fn.endswith(".pyc") or (rel_dir == "." and fn == META_FILENAME):
                continue
            full = os.path.join(dirpath, fn)
            rel = fn if rel_dir == "." else f"{rel_dir}/{fn}"
            try:
                if os.path.islink(full):
                    entries.append(f"L:{rel}:{os.readlink(full)}")
                else:
                    st = os.stat(full, follow_symlinks=False)
                    entries.append(f"F:{rel}:{st.st_size}:{st.st_mtime_ns}")
            except OSError:
                continue
    return hashlib.sha256("\\n".join(entries).encode("utf-8")).hexdigest()

def refresh_deps_digest_if_needed(meta_path: Path, comfy_dir: Path):
    if not meta_path.is_file() or not comfy_dir.is_dir():
        return
    try:
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        if not isinstance(meta, dict) or not meta.get("python"):
            return
    except Exception:
        return
    h = hashlib.sha256()
    h.update(f"py={meta.get('python','')}|exe={meta.get('base_executable','')}|torch={meta.get('torch','')}\\n".encode("utf-8"))
    files = []
    comfy_req = comfy_dir / "requirements.txt"
    if comfy_req.is_file():
        files.append(("requirements.txt", comfy_req))
    nodes_dir = comfy_dir / "custom_nodes"
    if nodes_dir.is_dir():
        for folder in sorted(nodes_dir.iterdir()):
            if not folder.is_dir() or folder.name.startswith(".") or folder.name in ("colab_model_downloader", "colab_local_image"):
                continue
            for fn in ("requirements.txt", "install.py"):
                p = folder / fn
                if p.is_file():
                    files.append((f"custom_nodes/{folder.name}/{fn}", p))
    for rel, path in files:
        fh = hashlib.sha256(path.read_bytes()).hexdigest()
        h.update(f"{rel}:{fh}\\n".encode("utf-8"))
    new_digest = h.hexdigest()
    if meta.get("deps_digest") != new_digest:
        meta["deps_digest"] = new_digest
        meta_path.write_text(json.dumps(meta, indent=2) + "\\n", encoding="utf-8")

if not (src / "bin" / "python").is_file():
    print("[VENV-SYNC] skipped (venv absent)", flush=True)
    sys.exit(0)

if daemon_mode and not force and not record_only and installer_in_progress(src):
    print("[VENV-SYNC] 检测到依赖正在安装中，延后至下一周期同步", flush=True)
    sys.exit(0)

cleanup_sys_mirrors(src)
digest = calc_digest(src)
if record_only:
    manifest_file.write_text(digest, encoding="utf-8")
    sys.exit(0)

has_rclone = rclone_conf.is_file() and rclone_remote_file.is_file() and shutil.which("rclone") is not None
mounted = os.path.ismount("/content/drive") or os.path.ismount("/content/drive/MyDrive/Colab/ComfyUI")
if not (has_rclone or mounted):
    print("[VENV-SYNC] skipped (storage unavailable)", flush=True)
    sys.exit(0)

if not force and manifest_file.is_file() and manifest_file.read_text(encoding="utf-8").strip() == digest:
    print("[VENV-SYNC] venv 未变更，跳过打包上传", flush=True)
    sys.exit(0)

refresh_deps_digest_if_needed(local_meta, comfy_root)

start = time.monotonic()
local_tmp = Path("/tmp/venv.tar.gz.tmp")
local_tmp.unlink(missing_ok=True)
try:
    is_gnu_tar = "GNU" in subprocess.run(["tar", "--version"], capture_output=True, text=True).stdout
    warn_args = ["--warning=no-file-changed"] if is_gnu_tar else []
    r = subprocess.run([
        "tar", "-czf", str(local_tmp),
        *warn_args,
        "--exclude=__pycache__",
        "--exclude=*.pyc",
        "-C", str(src), ".",
    ], capture_output=True, text=True)
    allowed_rc = (0, 1) if is_gnu_tar else (0,)
    if r.returncode not in allowed_rc or not local_tmp.is_file() or local_tmp.stat().st_size == 0:
        print(f"[VENV-SYNC] tar failed (exit {r.returncode}): {(r.stderr or r.stdout)[-500:]}", flush=True)
        sys.exit(r.returncode or 1)

    size_mb = local_tmp.stat().st_size / (1024 * 1024)
    if has_rclone:
        remote = rclone_remote_file.read_text(encoding="utf-8").strip().rstrip("/")
        up = subprocess.run(
            ["rclone", "copyto", "--config", str(rclone_conf), str(local_tmp), f"{remote}/venv.tar.gz"],
            capture_output=True, text=True,
        )
        if up.returncode != 0:
            print(f"[VENV-SYNC] rclone copyto failed (exit {up.returncode}): {(up.stderr or up.stdout)[-500:]}", flush=True)
            sys.exit(up.returncode)
        if local_meta.is_file():
            up_meta = subprocess.run(
                ["rclone", "copyto", "--config", str(rclone_conf), str(local_meta), f"{remote}/venv.meta.json"],
                capture_output=True, text=True,
            )
            if up_meta.returncode != 0:
                print(f"[VENV-SYNC] meta upload failed (exit {up_meta.returncode}): {(up_meta.stderr or up_meta.stdout)[-500:]}", flush=True)
                sys.exit(up_meta.returncode)
        manifest_file.write_text(digest, encoding="utf-8")
        print(f"[VENV-SYNC] rclone ok ({size_mb:.1f} MB, {int(time.monotonic() - start)}s)", flush=True)
    else:
        dst.parent.mkdir(parents=True, exist_ok=True)
        remote_tmp = dst.with_name(dst.name + ".tmp")
        shutil.copyfile(local_tmp, remote_tmp)
        os.replace(remote_tmp, dst)
        if local_meta.is_file():
            meta_tmp = dst_meta.with_name(dst_meta.name + ".tmp")
            shutil.copyfile(local_meta, meta_tmp)
            os.replace(meta_tmp, dst_meta)
        manifest_file.write_text(digest, encoding="utf-8")
        print(f"[VENV-SYNC] ok ({size_mb:.1f} MB, {int(time.monotonic() - start)}s)", flush=True)
finally:
    local_tmp.unlink(missing_ok=True)
''',
        encoding='utf-8',
    )
    SYNC_VENV_SCRIPT.chmod(0o755)

    START_TUNNEL_SCRIPT.write_text(
        f'''#!/usr/bin/env python3
import re, subprocess, sys, time
from pathlib import Path

pk = subprocess.run(["pkill", "-f", "cloudflared tunnel"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
if pk.returncode == 0:
    time.sleep(1)
cf_log = Path("/content/cloudflared.log")
cf_log.unlink(missing_ok=True)
with open(cf_log, "ab", buffering=0) as log_f:
    proc = subprocess.Popen(
        [{CLOUDFLARED_BIN!r}, "tunnel", "--protocol", "http2", "--url", "http://127.0.0.1:{PROXY_PORT}"],
        stdout=log_f, stderr=subprocess.STDOUT, start_new_session=True,
    )
pattern = re.compile(r"https://[a-zA-Z0-9-]+\\.trycloudflare\\.com")
reg_pattern = re.compile(r"registered tunnel connection|connection .* registered", re.IGNORECASE)
deadline = time.time() + 90
found_url = ""
url_seen_at = 0.0
while time.time() < deadline:
    if proc.poll() is not None:
        out = cf_log.read_text(errors="replace")[-1500:] if cf_log.exists() else ""
        print(f"[TUNNEL] cloudflared exited early (code {{proc.returncode}}):\\n{{out}}", file=sys.stderr, flush=True)
        sys.exit(1)
    if cf_log.exists():
        log_text = cf_log.read_text(errors="replace")
        if not found_url:
            m = pattern.search(log_text)
            if m:
                found_url = m.group(0)
                url_seen_at = time.time()
        if found_url and (reg_pattern.search(log_text) or time.time() - url_seen_at >= 15):
            Path({str(URL_FILE)!r}).write_text(found_url + "\\n", encoding="utf-8")
            print(f"[READY_URL] {{found_url}}", flush=True)
            sys.exit(0)
    time.sleep(1)
if found_url and proc.poll() is None:
    Path({str(URL_FILE)!r}).write_text(found_url + "\\n", encoding="utf-8")
    print(f"[READY_URL] {{found_url}}", flush=True)
    sys.exit(0)
print("[TUNNEL] Timeout waiting for Cloudflare Quick Tunnel URL", file=sys.stderr, flush=True)
sys.exit(1)
''',
        encoding='utf-8',
    )
    START_TUNNEL_SCRIPT.chmod(0o755)

    START_COMFY_SCRIPT.write_text(
        f'''#!/usr/bin/env python3
import json, os, subprocess, sys, time, urllib.request
from pathlib import Path

PORT = {COMFY_PORT}
MAIN_PY = Path({str(LOCAL_COMFY_PATH / 'main.py')!r})
VENV_DIR = Path({str(VENV_PATH)!r})
VENV_PY = VENV_DIR / "bin" / "python"
LAUNCH_ARGS = {COMFY_LAUNCH_ARGS!r}
ENV_FILE = Path({str(COMFY_ENV_FILE)!r})
LOG_PATH = Path("/content/comfyui.log")

def is_up():
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{{PORT}}/system_stats", timeout=3) as resp:
            return resp.status == 200
    except Exception:
        return False

restart = "--restart" in sys.argv[1:]
if restart:
    subprocess.run(["pkill", "-f", "ComfyUI/main.py"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(10):
        if subprocess.run(["pgrep", "-f", "ComfyUI/main.py"], stdout=subprocess.DEVNULL).returncode != 0:
            break
        time.sleep(0.5)
elif is_up():
    print(f"[RUN] ComfyUI already listening on 127.0.0.1:{{PORT}}", flush=True)
    sys.exit(0)

child_env = os.environ.copy()
for secret_key in ("COMFY_PASSWORD", "RCLONE_CONF_TEXT", "RCLONE_REMOTE"):
    child_env.pop(secret_key, None)
if ENV_FILE.is_file():
    try:
        saved = json.loads(ENV_FILE.read_text(encoding="utf-8"))
        for k in ("HF_TOKEN", "CIVITAI_TOKEN"):
            v = saved.get(k, "")
            if v:
                child_env[k] = v
            else:
                child_env.pop(k, None)
    except Exception:
        pass

py_exec = sys.executable
if VENV_PY.is_file():
    py_exec = str(VENV_PY)
    child_env["VIRTUAL_ENV"] = str(VENV_DIR)
    child_env["PATH"] = str(VENV_DIR / "bin") + os.pathsep + child_env.get("PATH", "")

with open(LOG_PATH, "ab", buffering=0) as log_f:
    proc = subprocess.Popen(
        [py_exec, str(MAIN_PY), "--listen", "127.0.0.1", "--port", str(PORT), *LAUNCH_ARGS],
        stdout=log_f, stderr=subprocess.STDOUT, env=child_env, start_new_session=True,
    )
print(f"[RUN] ComfyUI started (pid={{proc.pid}}, python={{py_exec}})", flush=True)
start_ts = time.monotonic()
last_report = start_ts
deadline = time.time() + 180
while time.time() < deadline:
    if proc.poll() is not None:
        tail = LOG_PATH.read_text(errors="replace")[-2000:] if LOG_PATH.exists() else ""
        print(f"ComfyUI exited early (code {{proc.returncode}}):\\n{{tail}}", file=sys.stderr, flush=True)
        sys.exit(1)
    if is_up():
        elapsed = int(time.monotonic() - start_ts)
        print(f"[RUN] ComfyUI HTTP endpoint ready，耗时 {{elapsed}}s", flush=True)
        sys.exit(0)
    now = time.monotonic()
    if now - last_report >= 8.0:
        elapsed = int(now - start_ts)
        last_line = ""
        try:
            lines = [l.strip() for l in LOG_PATH.read_text(errors="replace").splitlines() if l.strip()]
            if lines:
                last_line = f" | {{lines[-1][:80]}}"
        except Exception:
            pass
        print(f"[RUN] 等待 ComfyUI 启动就绪，已耗时 {{elapsed}}s{{last_line}}", flush=True)
        last_report = now
    time.sleep(2)

print(f"Timeout waiting for ComfyUI to listen on port {{PORT}}", file=sys.stderr, flush=True)
sys.exit(1)
''',
        encoding='utf-8',
    )
    START_COMFY_SCRIPT.chmod(0o755)


def start_plugin_sync_daemon(interval=PLUGIN_SYNC_INTERVAL_SEC):
    check = subprocess.run(['pgrep', '-f', '/content/plugin_sync.sh'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if check.returncode == 0:
        log('[SYNC] plugin sync daemon already running')
        return
    script = Path('/content/plugin_sync.sh')
    script.write_text(
        '#!/bin/bash\n'
        'while true; do\n'
        f'  sleep {interval}\n'
        f'  {sys.executable} {SYNC_PLUGINS_SCRIPT} >> /content/plugin_sync.log 2>&1\n'
        f'  [ -f {SYNC_VENV_SCRIPT} ] && {sys.executable} {SYNC_VENV_SCRIPT} --daemon >> /content/venv_sync.log 2>&1\n'
        'done\n',
        encoding='utf-8',
    )
    script.chmod(0o755)
    subprocess.Popen(['bash', str(script)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    log(f'[SYNC] detached plugin & venv archive sync daemon started ({interval}s interval)')


def start_venv_sync_async():
    if not SYNC_VENV_SCRIPT.is_file():
        return
    with open('/content/venv_sync.log', 'ab', buffering=0) as log_f:
        subprocess.Popen(
            [sys.executable, str(SYNC_VENV_SCRIPT)],
            stdout=log_f, stderr=subprocess.STDOUT, start_new_session=True,
        )
    log('[VENV-SYNC] 已在后台异步打包上传增量 venv 快照（不阻塞 ComfyUI 启动）')


def link_workflows():
    drive_dir = PERSIST_ROOT / 'workflows'
    drive_dir.mkdir(parents=True, exist_ok=True)
    local = LOCAL_COMFY_PATH / 'user' / 'default' / 'workflows'
    local.parent.mkdir(parents=True, exist_ok=True)
    if local.is_symlink():
        if local.resolve() == drive_dir.resolve():
            return
        local.unlink()
    elif local.is_dir():
        shutil.copytree(local, drive_dir, dirs_exist_ok=True)
        shutil.rmtree(local)
    elif local.exists():
        local.unlink()
    local.symlink_to(drive_dir, target_is_directory=True)
    log(f'[WORKFLOWS] linked -> {drive_dir}')


def link_storage_dirs():
    local = LOCAL_COMFY_PATH / 'models'
    remote = PERSIST_ROOT / 'models'
    remote.mkdir(parents=True, exist_ok=True)
    if local.is_symlink():
        if local.resolve() != remote.resolve():
            local.unlink()
            local.symlink_to(remote, target_is_directory=True)
    elif local.is_dir():
        for source in local.rglob('*'):
            if source.is_file():
                dst = remote / source.relative_to(local)
                if not dst.exists():
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(source, dst)
        shutil.rmtree(local)
        local.symlink_to(remote, target_is_directory=True)
    elif local.exists():
        raise RuntimeError(f'Unexpected model path: {local}')
    else:
        local.symlink_to(remote, target_is_directory=True)

    for name in ['input', 'output', 'temp', 'custom_nodes', 'user']:
        (LOCAL_COMFY_PATH / name).mkdir(exist_ok=True)
    link_workflows()
    log('[APP] Ready (models/workflows symlinked, zero image persistence).')


def normalize_pkg_name(name):
    return re.sub(r'[-_.]+', '-', name.strip()).lower()


def is_valid_pep440(version_str):
    return bool(version_str and PEP440_RE.match(version_str.strip()))


def get_system_pkg_version(pkg_name):
    try:
        return importlib.metadata.version(pkg_name)
    except Exception:
        return ''


def get_base_runtime_info():
    return {
        'python': f'{sys.version_info.major}.{sys.version_info.minor}',
        'base_executable': os.path.realpath(sys.executable),
        'torch': get_system_pkg_version('torch'),
        'torchvision': get_system_pkg_version('torchvision'),
        'torchaudio': get_system_pkg_version('torchaudio'),
    }


def runtime_compatible(meta, cur_rt):
    if not isinstance(meta, dict):
        return False
    return (
        meta.get('python') == cur_rt['python']
        and meta.get('base_executable') == cur_rt['base_executable']
        and meta.get('torch') == cur_rt['torch']
    )


def calc_deps_digest(comfy_root, runtime_info):
    h = hashlib.sha256()
    h.update(f"py={runtime_info['python']}|exe={runtime_info['base_executable']}|torch={runtime_info['torch']}\n".encode('utf-8'))
    files = []
    comfy_req = comfy_root / 'requirements.txt'
    if comfy_req.is_file():
        files.append(('requirements.txt', comfy_req))
    nodes_dir = comfy_root / 'custom_nodes'
    if nodes_dir.is_dir():
        for folder in sorted(nodes_dir.iterdir()):
            if not folder.is_dir() or folder.name.startswith('.') or folder.name in ('colab_model_downloader', 'colab_local_image'):
                continue
            for fn in ('requirements.txt', 'install.py'):
                p = folder / fn
                if p.is_file():
                    files.append((f'custom_nodes/{folder.name}/{fn}', p))
    for rel, path in files:
        fh = hashlib.sha256(path.read_bytes()).hexdigest()
        h.update(f'{rel}:{fh}\n'.encode('utf-8'))
    return h.hexdigest()


def venv_site_packages(venv_dir=VENV_PATH):
    py = venv_dir / 'bin' / 'python'
    if not py.is_file():
        return None
    try:
        r = subprocess.run(
            [str(py), '-c', 'import site, sys; assert sys.prefix != sys.base_prefix; print(site.getsitepackages()[0])'],
            capture_output=True, text=True, timeout=15,
        )
    except Exception:
        return None
    if r.returncode != 0:
        return None
    p = Path(r.stdout.strip())
    return p if p.is_dir() else None


def cleanup_system_dist_info_mirrors(venv_site):
    if venv_site is None or not venv_site.is_dir():
        return
    for dist_info in list(venv_site.glob('*.dist-info')):
        inst = dist_info / 'INSTALLER'
        try:
            if inst.is_file() and inst.read_text(encoding='utf-8', errors='ignore').strip() == SYS_MIRROR_MARKER:
                shutil.rmtree(dist_info, ignore_errors=True)
        except OSError:
            continue


def _read_dist_name_ver(meta_path):
    name, ver = '', ''
    try:
        with open(meta_path, 'r', encoding='utf-8', errors='replace') as f:
            for line in f:
                if not line.strip():
                    break
                if line.startswith('Name:') and not name:
                    name = line.split(':', 1)[1].strip()
                elif line.startswith('Version:') and not ver:
                    ver = line.split(':', 1)[1].strip()
                if name and ver:
                    break
    except OSError:
        return '', ''
    return name, ver


@contextlib.contextmanager
def system_dist_info_mirrors(venv_site):
    """临时将系统 site-packages 的 .dist-info 只读元数据镜像到 venv，让 uv 识别 Colab 预装包而不触碰系统目录。"""
    if venv_site is None or not venv_site.is_dir():
        yield
        return
    cleanup_system_dist_info_mirrors(venv_site)
    venv_resolved = venv_site.resolve()
    existing_pkgs = set()
    for d in venv_site.glob('*.dist-info'):
        name, _ = _read_dist_name_ver(d / 'METADATA')
        if name:
            existing_pkgs.add(normalize_pkg_name(name))

    sys_sites = []
    try:
        for sp in site.getsitepackages():
            p = Path(sp)
            if p.is_dir() and p.resolve() != venv_resolved:
                sys_sites.append(p)
    except Exception:
        pass

    mirrored = set()
    try:
        for sp in sys_sites:
            for src_dir in sp.glob('*.dist-info'):
                src_meta = src_dir / 'METADATA'
                if not src_meta.is_file():
                    continue
                name, ver = _read_dist_name_ver(src_meta)
                if not name or not is_valid_pep440(ver):
                    continue
                norm = normalize_pkg_name(name)
                if norm in existing_pkgs or norm in mirrored:
                    continue
                dst_dir = venv_site / src_dir.name
                if dst_dir.exists():
                    continue
                try:
                    dst_dir.mkdir(parents=True, exist_ok=False)
                    shutil.copyfile(src_meta, dst_dir / 'METADATA')
                    (dst_dir / 'RECORD').write_text('', encoding='utf-8')
                    (dst_dir / 'INSTALLER').write_text(SYS_MIRROR_MARKER + '\n', encoding='utf-8')
                    mirrored.add(norm)
                except OSError:
                    shutil.rmtree(dst_dir, ignore_errors=True)
        yield
    finally:
        cleanup_system_dist_info_mirrors(venv_site)


def write_system_constraints(path=Path('/tmp/comfelle_system_constraints.txt')):
    lines = []
    for pkg in PROTECTED_SYSTEM_PKGS:
        ver = get_system_pkg_version(pkg)
        if ver and is_valid_pep440(ver):
            lines.append(f'{pkg}=={ver}')
    if not lines:
        return None
    path.write_text('\n'.join(lines) + '\n', encoding='utf-8')
    log(f'[DEPS] 已锁定系统预装核心包版本: {", ".join(lines)}')
    return path


def ensure_venv(env=None):
    existing = venv_site_packages(VENV_PATH)
    if existing is not None:
        return existing
    if VENV_PATH.exists():
        shutil.rmtree(VENV_PATH, ignore_errors=True)
    created = False
    if shutil.which('uv') is not None:
        try:
            run_with_heartbeat(
                '[DEPS] 创建增量 venv 虚拟环境 (uv)',
                ['uv', 'venv', '--python', sys.executable, '--system-site-packages', '--seed', str(VENV_PATH)],
                env=env,
                interval=8,
            )
            created = True
        except RuntimeError as exc:
            log(f'[DEPS] uv venv 创建失败，回落内置 venv: {str(exc)[:200]}')
    if not created:
        run_with_heartbeat(
            '[DEPS] 创建增量 venv 虚拟环境 (venv)',
            [sys.executable, '-m', 'venv', '--system-site-packages', str(VENV_PATH)],
            interval=8,
        )
    site_dir = venv_site_packages(VENV_PATH)
    if site_dir is None:
        raise RuntimeError(f'增量 venv 创建后不可用: {VENV_PATH}')
    return site_dir


def venv_child_env(base_env=None):
    child_env = (base_env or os.environ).copy()
    child_env['VIRTUAL_ENV'] = str(VENV_PATH)
    child_env['PATH'] = str(VENV_PATH / 'bin') + os.pathsep + child_env.get('PATH', '')
    return child_env


def install_requirements(req_path, env=None, venv_site=None, constraints_file=None):
    req = str(req_path)
    req_name = Path(req).parent.name + '/' + Path(req).name
    target_py = str(VENV_PYTHON) if VENV_PYTHON.is_file() else sys.executable

    if shutil.which('uv') is not None:
        override_args = ['--overrides', str(constraints_file)] if constraints_file and constraints_file.is_file() else []
        cmd = ['uv', 'pip', 'install', '--python', target_py, '-q', *override_args, '-r', req]
        try:
            with system_dist_info_mirrors(venv_site):
                run_with_heartbeat(f'[DEPS] 安装依赖 {req_name} (uv)', cmd, env=env, interval=10)
            return
        except RuntimeError as exc:
            log(str(exc))

    pip_attempts = []
    if constraints_file and constraints_file.is_file():
        pip_attempts.append([target_py, '-m', 'pip', 'install', '-q', '--no-input', '-c', str(constraints_file), '-r', req])
    pip_attempts.append([target_py, '-m', 'pip', 'install', '-q', '--no-input', '-r', req])
    for cmd in pip_attempts:
        try:
            run_with_heartbeat(f'[DEPS] 安装依赖 {req_name} (pip)', cmd, env=venv_child_env(env) if target_py == str(VENV_PYTHON) else None, interval=10)
            return
        except RuntimeError as exc:
            log(str(exc))
    raise RuntimeError('Dependency install failed for ' + req)


def install_requirements_batch(req_paths, env=None, venv_site=None, constraints_file=None):
    reqs = [str(p) for p in req_paths if Path(p).is_file()]
    if not reqs:
        return
    req_args = []
    for r in reqs:
        req_args.extend(['-r', r])
    target_py = str(VENV_PYTHON) if VENV_PYTHON.is_file() else sys.executable
    label = f'[DEPS] 合并安装 {len(reqs)} 份依赖清单'
    if shutil.which('uv') is not None:
        override_args = ['--overrides', str(constraints_file)] if constraints_file and constraints_file.is_file() else []
        cmd = ['uv', 'pip', 'install', '--python', target_py, '-q', *override_args, *req_args]
        try:
            with system_dist_info_mirrors(venv_site):
                run_with_heartbeat(f'{label} (uv)', cmd, env=env, interval=10)
            return
        except RuntimeError as exc:
            log(f'[DEPS] 合并安装未一次性通过，将逐份安装兜底: {str(exc)[:200]}')
    for r in reqs:
        install_requirements(r, env=env, venv_site=venv_site, constraints_file=constraints_file)


def ensure_apt_packages(specs, *, lock=None, ran_update_event=None):
    missing = [pkg for pkg, bin_name in specs if shutil.which(bin_name) is None]
    if not missing:
        return
    ctx = lock if lock is not None else contextlib.nullcontext()
    with ctx:
        missing = [pkg for pkg, bin_name in specs if shutil.which(bin_name) is None]
        if not missing:
            return
        if not (ran_update_event and ran_update_event.is_set()):
            run_with_heartbeat('[ENV] 更新软件源', ['apt-get', 'update', '-qq'])
            if ran_update_event is not None:
                ran_update_event.set()
        run_with_heartbeat(f'[ENV] 安装系统工具 ({", ".join(missing)})', ['apt-get', 'install', '-y', '-qq', *missing])


def install_rclone_binary(apt_done_event=None, apt_ran_update=None, apt_lock=None):
    if shutil.which('rclone') is not None:
        return
    log('[RCLONE] 下载安装最新版 rclone...')
    r = subprocess.run(
        [
            'bash', '-c',
            'curl -fsSL --retry 2 https://downloads.rclone.org/rclone-current-linux-amd64.zip -o /tmp/rclone.zip '
            '&& unzip -qo /tmp/rclone.zip -d /tmp/rclone_unzip '
            '&& cp /tmp/rclone_unzip/rclone-*/rclone /usr/local/bin/rclone '
            '&& chmod 755 /usr/local/bin/rclone '
            '&& rm -rf /tmp/rclone.zip /tmp/rclone_unzip',
        ],
        capture_output=True, text=True,
    )
    if r.returncode == 0 and shutil.which('rclone') is not None:
        log('[RCLONE] rclone 二进制就绪')
        return
    if apt_done_event is not None:
        apt_done_event.wait()
    if shutil.which('rclone') is not None:
        return
    ctx = apt_lock if apt_lock is not None else contextlib.nullcontext()
    with ctx:
        if not (apt_ran_update and apt_ran_update.is_set()):
            run_with_heartbeat('[RCLONE] 更新软件源（rclone 兜底）', ['apt-get', 'update', '-qq'])
        run_with_heartbeat('[RCLONE] apt 兜底安装 rclone', ['apt-get', 'install', '-y', '-qq', 'rclone'])


def rclone_ensure_root_and_lsf(remote):
    """一次调用完成远端连通性校验与根目录文件列举；若目录尚不存在则自动创建。"""
    r = subprocess.run(
        ['rclone', 'lsf', '--config', str(RCLONE_CONF), '--max-depth', '1', remote],
        capture_output=True, text=True, timeout=30,
    )
    if r.returncode == 0:
        return {line.strip() for line in r.stdout.splitlines() if line.strip()}
    err_text = (r.stderr or r.stdout).strip()
    mk = subprocess.run(
        ['rclone', 'mkdir', '--config', str(RCLONE_CONF), remote],
        capture_output=True, text=True, timeout=30,
    )
    if mk.returncode != 0:
        raise RuntimeError(f'rclone 连接远端 {remote} 失败: {(mk.stderr or mk.stdout or err_text).strip()[-500:]}')
    return set()


def mount_rclone_storage(remote, skip_mkdir=False):
    if os.path.ismount(PERSIST_ROOT):
        log('[RCLONE] 存储已挂载，跳过重复挂载')
        return
    if not skip_mkdir:
        log(f'[RCLONE] 校验远端目录 {remote}...')
        mk = subprocess.run(
            ['rclone', 'mkdir', '--config', str(RCLONE_CONF), remote],
            capture_output=True, text=True, timeout=30,
        )
        if mk.returncode != 0:
            raise RuntimeError(f'rclone 连接远端 {remote} 失败: {(mk.stderr or mk.stdout).strip()[-500:]}')

    PERSIST_ROOT.mkdir(parents=True, exist_ok=True)
    pk = subprocess.run(['pkill', '-f', 'rclone mount'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if pk.returncode == 0:
        time.sleep(0.5)

    with open(RCLONE_LOG, 'ab', buffering=0) as log_f:
        proc = subprocess.Popen(
            [
                'rclone', 'mount', remote, str(PERSIST_ROOT),
                '--config', str(RCLONE_CONF),
                '--cache-dir', '/content/.rclone_cache',
                '--vfs-cache-mode', 'full',
                '--vfs-cache-max-size', '15G',
                '--vfs-write-back', '3s',
                '--vfs-read-chunk-size', '32M',
                '--vfs-read-chunk-streams', '8',
                '--vfs-read-ahead', '512M',
                '--buffer-size', '128M',
                '--dir-cache-time', '1h',
                '--drive-pacer-min-sleep', '100ms',
                '--contimeout', '15s',
                '--timeout', '60s',
                '--low-level-retries', '5',
                '--retries', '3',
            ],
            stdout=log_f, stderr=subprocess.STDOUT, start_new_session=True,
        )

    deadline = time.time() + 30
    while time.time() < deadline:
        if os.path.ismount(PERSIST_ROOT):
            log(f'[RCLONE] 已挂载 {remote} -> {PERSIST_ROOT}')
            return
        if proc.poll() is not None:
            tail = RCLONE_LOG.read_text(errors='replace')[-1200:] if RCLONE_LOG.exists() else ''
            raise RuntimeError(f'rclone mount 异常退出 (code {proc.returncode}):\n{tail}')
        time.sleep(0.5)
    tail = RCLONE_LOG.read_text(errors='replace')[-1200:] if RCLONE_LOG.exists() else ''
    raise RuntimeError(f'等待 rclone 挂载超时:\n{tail}')


def restore_comfy_app(remote_entries=None):
    tar_excludes = [
        '--exclude=./models', '--exclude=./custom_nodes',
        '--exclude=./input', '--exclude=./output',
        '--exclude=./temp', '--exclude=./user',
        '--exclude=./.git', '--exclude=__pycache__', '--exclude=*.pyc',
    ]
    if (LOCAL_COMFY_PATH / 'main.py').is_file():
        log('[APP] 本地 /content/ComfyUI 已就绪，跳过重复解压')
    elif not pull_archive('[APP] 恢复 ComfyUI 快照', 'app.tar.gz', LOCAL_COMFY_PATH, remote_entries=remote_entries):
        run_with_heartbeat('[APP] 极速拉取 ComfyUI 源码', ['git', 'clone', '--depth', '1', '-b', COMFY_REPO_BRANCH, COMFY_REPO_URL, str(LOCAL_COMFY_PATH)])
        push_archive('[APP] 上传单文件 ComfyUI 快照', LOCAL_COMFY_PATH, 'app.tar.gz', tar_excludes)


def finalize_custom_nodes(nodes_pulled, wait_for_rsync=None):
    local = LOCAL_COMFY_PATH / 'custom_nodes'
    if nodes_pulled and CUSTOM_NODES_STAGING.is_dir():
        if not local.exists():
            os.replace(CUSTOM_NODES_STAGING, local)
        elif local.is_dir() and not any(local.iterdir()):
            local.rmdir()
            os.replace(CUSTOM_NODES_STAGING, local)
        else:
            shutil.copytree(CUSTOM_NODES_STAGING, local, dirs_exist_ok=True)
            shutil.rmtree(CUSTOM_NODES_STAGING, ignore_errors=True)
    local.mkdir(parents=True, exist_ok=True)

    if not nodes_pulled:
        remote = rclone_remote_root()
        if remote:
            if rclone_lsf('custom_nodes'):
                run_with_heartbeat(
                    '[NODES] 首次迁移旧 custom_nodes 目录',
                    [
                        'rclone', 'copy',
                        '--config', str(RCLONE_CONF),
                        '--transfers', '4',
                        '--checkers', '8',
                        '--tpslimit', '8',
                        '--tpslimit-burst', '8',
                        '--drive-pacer-min-sleep', '100ms',
                        '--drive-chunk-size', '64M',
                        '--fast-list',
                        '--exclude', '.git/**',
                        '--exclude', '__pycache__/**',
                        '--exclude', '*.pyc',
                        '--exclude', 'colab_model_downloader/**',
                        '--exclude', 'colab_local_image/**',
                        '--stats', '5s',
                        '--stats-one-line',
                        '--stats-log-level', 'NOTICE',
                        f'{remote}/custom_nodes',
                        str(local),
                    ],
                    interval=6,
                )
                run_with_heartbeat('[NODES] 打包并上传 custom_nodes 快照', [sys.executable, str(SYNC_PLUGINS_SCRIPT), '--force'], interval=8)
                nodes_pulled = True
        elif PERSIST_NODES_DIR.is_dir() and any(PERSIST_NODES_DIR.iterdir()):
            if shutil.which('rsync') is None and wait_for_rsync is not None:
                wait_for_rsync()
            excludes = ['--exclude', '.git', '--exclude', '__pycache__', '--exclude', '*.pyc', '--exclude', 'colab_model_downloader', '--exclude', 'colab_local_image']
            run_with_heartbeat('[NODES] 首次从旧目录迁移 custom_nodes', ['rsync', '-a', *excludes, str(PERSIST_NODES_DIR) + '/', str(local) + '/'], interval=8)
            run_with_heartbeat('[NODES] 打包并上传 custom_nodes 快照', [sys.executable, str(SYNC_PLUGINS_SCRIPT), '--force'], interval=8)
            nodes_pulled = True

    stale_local_img = local / 'colab_local_image'
    if stale_local_img.exists():
        shutil.rmtree(stale_local_img, ignore_errors=True)

    manager = local / 'ComfyUI-Manager'
    cloned_manager = False
    if not manager.exists():
        run_with_heartbeat('[NODES] 克隆 ComfyUI-Manager', ['git', 'clone', '--depth', '1', MANAGER_REPO_URL, str(manager)])
        cloned_manager = True

    downloader = local / 'colab_model_downloader'
    (downloader / 'js').mkdir(parents=True, exist_ok=True)
    (downloader / '__init__.py').write_text(DOWNLOADER_BACKEND_SOURCE)
    (downloader / 'js' / 'downloader.js').write_text(DOWNLOADER_FRONTEND_SOURCE)

    return nodes_pulled, cloned_manager


def configure_nginx(password):
    hashed = subprocess.run(['htpasswd', '-niB', 'comfy'], input=password + '\n', capture_output=True, text=True, check=True).stdout
    HTPASSWD_FILE.write_text(hashed)
    os.chmod(HTPASSWD_FILE, 0o644)
    config = f'''worker_processes 1;
error_log /content/nginx-comfy-error.log warn;
pid {NGINX_PID};
events {{ worker_connections 1024; }}
http {{
  access_log off;
  server_tokens off;
  client_max_body_size 500m;
  gzip on;
  gzip_vary on;
  gzip_proxied any;
  gzip_comp_level 5;
  gzip_min_length 1024;
  gzip_types text/plain text/css application/json application/javascript text/javascript application/xml image/svg+xml;
  map $http_upgrade $connection_upgrade {{ default upgrade; '' close; }}
  server {{
    listen 127.0.0.1:{PROXY_PORT};
    auth_basic "Private ComfyUI";
    auth_basic_user_file {HTPASSWD_FILE};
    location / {{
      proxy_pass http://127.0.0.1:{COMFY_PORT};
      proxy_http_version 1.1;
      proxy_set_header Upgrade $http_upgrade;
      proxy_set_header Connection $connection_upgrade;
      proxy_set_header Host $host;
      proxy_set_header X-Real-IP $remote_addr;
      proxy_set_header Authorization "";
      proxy_set_header X-Forwarded-Proto https;
      proxy_read_timeout 3600s;
      proxy_send_timeout 3600s;
      proxy_buffering off;
    }}
  }}
}}
'''
    NGINX_CONF.write_text(config)
    run(['nginx', '-t', '-c', str(NGINX_CONF)])

    if NGINX_PID.exists():
        try:
            pid = int(NGINX_PID.read_text().strip())
            os.kill(pid, 0)
            run(['nginx', '-s', 'reload', '-c', str(NGINX_CONF)])
            log('[NGINX] reloaded with active Basic Auth')
            return
        except Exception:
            pass
    run(['nginx', '-c', str(NGINX_CONF)])
    log('[NGINX] started on 127.0.0.1:' + str(PROXY_PORT))


def active_tunnel_url():
    cf_alive = subprocess.run(['pgrep', '-f', 'cloudflared tunnel'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
    if not cf_alive or not URL_FILE.is_file():
        return ''
    m = TUNNEL_URL_RE.search(URL_FILE.read_text(errors='replace'))
    return m.group(0) if m else ''


def ensure_cloudflared_binary(apt_done_event=None, check_apt_fn=None):
    cf_path = Path(CLOUDFLARED_BIN)
    if cf_path.is_file() and os.access(cf_path, os.X_OK) and cf_path.stat().st_size > 0:
        return
    if shutil.which('curl') is None:
        if apt_done_event is not None:
            apt_done_event.wait()
            if check_apt_fn is not None:
                check_apt_fn()
        else:
            ensure_apt_packages([('curl', 'curl')])
    cf_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = Path(f'{CLOUDFLARED_BIN}.tmp.{os.getpid()}.{threading.get_ident()}')
    tmp_path.unlink(missing_ok=True)
    try:
        run_with_heartbeat('[ENV] 下载 cloudflared 隧道客户端', ['curl', '-fsSL', '--retry', '2', CLOUDFLARED_URL, '-o', str(tmp_path)])
        if not tmp_path.is_file() or tmp_path.stat().st_size == 0:
            raise RuntimeError('下载的 cloudflared 二进制文件为空')
        os.chmod(tmp_path, 0o755)
        os.replace(tmp_path, cf_path)
    finally:
        tmp_path.unlink(missing_ok=True)


def start_cloudflared(max_attempts=3):
    ensure_cloudflared_binary()
    last_err = ''
    for attempt in range(1, max_attempts + 1):
        res = subprocess.run([sys.executable, str(START_TUNNEL_SCRIPT)], capture_output=True, text=True)
        if res.stdout:
            log(res.stdout, end='')
        if res.stderr:
            log(res.stderr, file=sys.stderr, end='')
        if res.returncode == 0:
            return
        last_err = (res.stderr or res.stdout)[-1200:]
        if attempt < max_attempts:
            log(f'[TUNNEL] 第 {attempt}/{max_attempts} 次拉起 cloudflared 失败，3s 后自动重试...')
            time.sleep(3)
    raise RuntimeError(f'start_tunnel.py failed after {max_attempts} attempts: {last_err}')


def start_comfy():
    proc = subprocess.Popen(
        [sys.executable, str(START_COMFY_SCRIPT)],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    tail = []
    assert proc.stdout is not None
    for line in proc.stdout:
        log(line, end='')
        tail.append(line)
        if len(tail) > 25:
            del tail[:-25]
    proc.wait()
    if proc.returncode != 0:
        raise RuntimeError(f'start_comfy.py failed (exit {proc.returncode}): {"".join(tail)[-1200:]}')


def main():
    pw = (os.environ.pop('COMFY_PASSWORD', '') or '').strip()
    if not pw:
        raise RuntimeError('COMFY_PASSWORD environment variable is required')

    rclone_conf_text = os.environ.pop('RCLONE_CONF_TEXT', '')
    rclone_remote = (os.environ.pop('RCLONE_REMOTE', '') or '').strip().rstrip('/')
    if rclone_conf_text.strip():
        rclone_remote = rclone_remote or 'gdrive:Colab/ComfyUI'
        write_rclone_config(rclone_conf_text, rclone_remote)

    use_rclone = RCLONE_CONF.is_file() and RCLONE_REMOTE_FILE.is_file()
    if use_rclone and not rclone_remote:
        rclone_remote = RCLONE_REMOTE_FILE.read_text(encoding='utf-8').strip().rstrip('/')

    persist_comfy_env()
    ensure_helper_scripts()
    already_running = comfy_is_up() and (LOCAL_COMFY_PATH / 'main.py').is_file()
    if already_running:
        emit_stage(86, '复用运行中的 ComfyUI 并刷新隧道')
        fast_specs = [('nginx', 'nginx'), ('apache2-utils', 'htpasswd'), ('curl', 'curl')]
        if use_rclone and not storage_is_mounted():
            fast_specs.insert(0, ('fuse3', 'fusermount3'))
        ensure_apt_packages(fast_specs)
        if use_rclone and not storage_is_mounted():
            install_rclone_binary()
            mount_rclone_storage(rclone_remote)
        configure_nginx(pw)
        start_plugin_sync_daemon()
        live_url = active_tunnel_url()
        if live_url:
            log('[TUNNEL] 复用运行中的加密隧道')
            log(f'[READY_URL] {live_url}')
        else:
            start_cloudflared()
        return

    if not use_rclone:
        if not storage_is_mounted():
            raise RuntimeError('持久化存储未挂载到 /content/drive 或 /content/drive/MyDrive/Colab/ComfyUI')
        PERSIST_ROOT.mkdir(parents=True, exist_ok=True)

    emit_stage(36, '并发准备环境、拉取快照与预热隧道')

    errors = {}
    err_lock = threading.Lock()
    apt_lock = threading.Lock()
    apt_done = threading.Event()
    apt_ran_update = threading.Event()
    rclone_ready = threading.Event()
    remote_verified = threading.Event()
    uv_ready = threading.Event()
    mount_ready = threading.Event()

    def record_error(key, exc):
        with err_lock:
            errors[key] = exc

    def check_error(*keys):
        with err_lock:
            for k in keys:
                if k in errors:
                    raise errors[k]

    # 1. 合并单次 apt-get（包含 rclone 所需的 fuse3 与原系统工具，避免重复 apt-get update）
    apt_specs = [
        ('aria2', 'aria2c'), ('rsync', 'rsync'), ('nginx', 'nginx'),
        ('apache2-utils', 'htpasswd'), ('curl', 'curl'),
    ]
    if use_rclone and not storage_is_mounted():
        apt_specs.insert(0, ('fuse3', 'fusermount3'))

    def _apt_worker():
        try:
            ensure_apt_packages(apt_specs, lock=apt_lock, ran_update_event=apt_ran_update)
        except Exception as exc:
            record_error('apt', exc)
        finally:
            apt_done.set()

    # 2. 并行安装 rclone 二进制（就绪后即可直拉快照，无需等待 fuse3/mount）
    def _rclone_bin_worker():
        try:
            if use_rclone:
                install_rclone_binary(apt_done_event=apt_done, apt_ran_update=apt_ran_update, apt_lock=apt_lock)
        except Exception as exc:
            record_error('rclone_bin', exc)
        finally:
            rclone_ready.set()

    # 3. 并行安装 uv（若增量 venv 快照全命中，ComfyUI 启动不被其阻塞）
    def _uv_worker():
        try:
            if shutil.which('uv') is None:
                run_with_heartbeat('[ENV] 安装 uv 包管理器', [sys.executable, '-m', 'pip', 'install', '-q', 'uv'])
        except Exception as exc:
            record_error('uv', exc)
        finally:
            uv_ready.set()

    # 4. 后台挂载 rclone FUSE（待远端目录校验完成且 fuse3 就绪后立即挂起，跳过重复 mkdir）
    def _mount_worker():
        try:
            if use_rclone and not storage_is_mounted():
                remote_verified.wait()
                apt_done.wait()
                check_error('rclone_bin', 'remote_root', 'apt')
                mount_rclone_storage(rclone_remote, skip_mkdir=True)
        except Exception as exc:
            record_error('mount', exc)
        finally:
            mount_ready.set()

    # 5. 提前下载并拉起 cloudflared（趁解压、依赖处理与 ComfyUI 启动完成注册与 DNS 传播）
    def _tunnel_worker():
        try:
            ensure_cloudflared_binary(apt_done_event=apt_done, check_apt_fn=lambda: check_error('apt'))
            log('[TUNNEL] 提前在后台拉起并预热加密隧道...')
            start_cloudflared()
        except Exception as exc:
            record_error('tunnel', exc)

    apt_thread = threading.Thread(target=_apt_worker, daemon=True)
    rclone_thread = threading.Thread(target=_rclone_bin_worker, daemon=True)
    uv_thread = threading.Thread(target=_uv_worker, daemon=True)
    mount_thread = threading.Thread(target=_mount_worker, daemon=True)
    tunnel_thread = threading.Thread(target=_tunnel_worker, daemon=True)
    for t in (apt_thread, rclone_thread, uv_thread, mount_thread, tunnel_thread):
        t.start()

    # rclone 二进制就绪（或原生 Drive 模式）后立刻校验远端并单次列目录，再三路并发拉取快照
    rclone_ready.wait()
    if use_rclone:
        try:
            check_error('rclone_bin')
            remote_entries = rclone_ensure_root_and_lsf(rclone_remote)
        except Exception as exc:
            record_error('remote_root', exc)
            remote_verified.set()
            raise
        else:
            remote_verified.set()
    else:
        remote_entries = None
        remote_verified.set()

    emit_stage(46, '并发拉取 ComfyUI、插件与增量依赖快照')
    cur_rt = get_base_runtime_info()
    nodes_pulled = [False]
    venv_pulled = [False]

    def _pull_app_worker():
        try:
            restore_comfy_app(remote_entries=remote_entries)
        except Exception as exc:
            record_error('pull_app', exc)

    def _pull_nodes_worker():
        try:
            if CUSTOM_NODES_STAGING.exists():
                shutil.rmtree(CUSTOM_NODES_STAGING, ignore_errors=True)
            if pull_archive('[NODES] 恢复 custom_nodes 快照', 'custom_nodes.tar.gz', CUSTOM_NODES_STAGING, remote_entries=remote_entries):
                nodes_pulled[0] = True
            else:
                shutil.rmtree(CUSTOM_NODES_STAGING, ignore_errors=True)
        except Exception as exc:
            shutil.rmtree(CUSTOM_NODES_STAGING, ignore_errors=True)
            record_error('pull_nodes', exc)

    def _pull_venv_worker():
        try:
            if VENV_LOCAL_META.is_file() and venv_site_packages(VENV_PATH) is not None:
                try:
                    local_meta = json.loads(VENV_LOCAL_META.read_text(encoding='utf-8'))
                    if runtime_compatible(local_meta, cur_rt):
                        log('[DEPS] 本地 /content/venv 已存在且基础镜像匹配，跳过重复下载')
                        venv_pulled[0] = True
                        return
                except Exception:
                    pass
            remote_meta = pull_json_meta(VENV_META_NAME, remote_entries=remote_entries)
            if remote_meta is not None and not runtime_compatible(remote_meta, cur_rt):
                log(
                    f'[DEPS] 远端 venv 快照基础环境不匹配 '
                    f'(远端 py={remote_meta.get("python")} torch={remote_meta.get("torch")} / '
                    f'当前 py={cur_rt["python"]} torch={cur_rt["torch"]})，跳过旧快照将自动重建'
                )
                return
            if VENV_PATH.exists():
                shutil.rmtree(VENV_PATH, ignore_errors=True)
            if pull_archive('[DEPS] 恢复增量 venv 快照', VENV_ARCHIVE_NAME, VENV_PATH, remote_entries=remote_entries):
                venv_pulled[0] = True
            else:
                shutil.rmtree(VENV_PATH, ignore_errors=True)
        except Exception as exc:
            shutil.rmtree(VENV_PATH, ignore_errors=True)
            record_error('pull_venv', exc)

    app_thread = threading.Thread(target=_pull_app_worker, daemon=True)
    nodes_thread = threading.Thread(target=_pull_nodes_worker, daemon=True)
    venv_thread = threading.Thread(target=_pull_venv_worker, daemon=True)
    for t in (app_thread, nodes_thread, venv_thread):
        t.start()

    app_thread.join()
    nodes_thread.join()
    check_error('pull_app', 'pull_nodes')

    emit_stage(64, '整理插件并校验增量 venv 依赖')
    pulled_nodes_ok, cloned_manager = finalize_custom_nodes(
        nodes_pulled[0],
        wait_for_rsync=lambda: (apt_done.wait(), check_error('apt')),
    )

    local_nodes = LOCAL_COMFY_PATH / 'custom_nodes'
    req_list = []
    if (LOCAL_COMFY_PATH / 'requirements.txt').is_file():
        req_list.append(LOCAL_COMFY_PATH / 'requirements.txt')
    installers = []
    for folder in sorted(local_nodes.iterdir()):
        if not folder.is_dir() or folder.name.startswith('.'):
            continue
        req = folder / 'requirements.txt'
        if req.is_file():
            req_list.append(req)
        installer = folder / 'install.py'
        if installer.is_file():
            installers.append((folder, installer))

    deps_digest = calc_deps_digest(LOCAL_COMFY_PATH, cur_rt)

    venv_thread.join()
    with err_lock:
        venv_pull_err = errors.pop('pull_venv', None)
    if venv_pull_err is not None:
        log(f'[DEPS] 拉取增量 venv 快照异常，将回落重装依赖: {str(venv_pull_err)[:200]}')
        shutil.rmtree(VENV_PATH, ignore_errors=True)

    venv_hit = False
    if VENV_LOCAL_META.is_file():
        try:
            local_meta = json.loads(VENV_LOCAL_META.read_text(encoding='utf-8'))
        except Exception:
            local_meta = None
        if runtime_compatible(local_meta, cur_rt) and local_meta.get('deps_digest') == deps_digest:
            site_dir = venv_site_packages(VENV_PATH)
            if site_dir is not None:
                cleanup_system_dist_info_mirrors(site_dir)
                venv_hit = True
            else:
                log('[DEPS] 恢复的 venv 自检未通过，将自动重建增量 venv')
                shutil.rmtree(VENV_PATH, ignore_errors=True)
        elif local_meta is not None and not runtime_compatible(local_meta, cur_rt):
            log('[DEPS] 解压后的 venv 元数据与当前基础镜像不兼容，将清理并重建')
            shutil.rmtree(VENV_PATH, ignore_errors=True)

    if venv_hit:
        emit_stage(82, '命中增量 venv 快照，跳过重复装包')
        log(f'[DEPS] 命中增量 venv 快照 (Python {cur_rt["python"]}, torch {cur_rt["torch"] or "none"})，跳过 uv pip install 与 {len(installers)} 个 install.py')
        subprocess.run([sys.executable, str(SYNC_VENV_SCRIPT), '--record-only'], check=False)
    else:
        emit_stage(74, '增量安装 Python 依赖到 venv')
        uv_ready.wait()
        with err_lock:
            uv_err = errors.get('uv')
        if uv_err is not None:
            log(f'[DEPS] uv 安装异常，将回落 pip 安装依赖: {str(uv_err)[:200]}')

        env = os.environ.copy()
        env['UV_CACHE_DIR'] = '/content/uv_cache'
        venv_site = ensure_venv(env=env)
        constraints_file = write_system_constraints()
        install_requirements_batch(req_list, env=env, venv_site=venv_site, constraints_file=constraints_file)

        inst_env = venv_child_env(env)
        total = len(installers)
        for idx, (folder, installer) in enumerate(installers, 1):
            run_with_heartbeat(
                f'[NODES] 运行插件安装脚本 ({idx} 共 {total}): {folder.name}',
                [str(VENV_PYTHON), str(installer)],
                env=inst_env,
                cwd=folder,
            )

        meta_payload = {
            'python': cur_rt['python'],
            'base_executable': cur_rt['base_executable'],
            'torch': cur_rt['torch'],
            'deps_digest': deps_digest,
        }
        VENV_LOCAL_META.write_text(json.dumps(meta_payload, indent=2) + '\n', encoding='utf-8')
        start_venv_sync_async()

    if pulled_nodes_ok and not cloned_manager:
        subprocess.run([sys.executable, str(SYNC_PLUGINS_SCRIPT), '--record-only'], check=False)

    # 等待持久化存储挂载就绪后建立 models/workflows 软链，随即启动 ComfyUI（与剩余 apt/nginx 及隧道预热并行）
    mount_ready.wait()
    check_error('apt', 'mount')
    link_storage_dirs()

    emit_stage(88, '并行启动 ComfyUI 与加密鉴权代理')

    def _comfy_worker():
        try:
            start_comfy()
        except Exception as exc:
            record_error('comfy', exc)

    comfy_thread = threading.Thread(target=_comfy_worker, daemon=True)
    comfy_thread.start()

    apt_done.wait()
    check_error('apt')
    configure_nginx(pw)
    start_plugin_sync_daemon()

    comfy_thread.join()
    check_error('comfy')

    emit_stage(94, '确认加密隧道就绪')
    tunnel_thread.join()
    with err_lock:
        tunnel_err = errors.pop('tunnel', None)
    live_url = active_tunnel_url() if tunnel_err is None else ''
    if live_url:
        log('[TUNNEL] 预热加密隧道已就绪，直接放行连通探活')
        log(f'[READY_URL] {live_url}')
    else:
        if tunnel_err is not None:
            log(f'[TUNNEL] 后台预热隧道异常，正在补偿重试: {str(tunnel_err)[:200]}')
        else:
            log('[TUNNEL] 预热隧道已退出，正在重新拉起...')
        start_cloudflared()

    # 若 venv 全命中时 uv 安装线程仍在收尾，轻量等待避免残留孤儿进程（不因 uv 失败阻断已就绪服务）
    uv_thread.join(timeout=30)


if __name__ == '__main__':
    main()
