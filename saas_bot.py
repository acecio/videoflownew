"""
VideoFlow — Multi-user video downloader via Telegram
Users log in with phone+OTP, videos download and send to their Telegram Saved Messages.
"""

import os, asyncio, json, uuid, sqlite3, time, subprocess, tempfile, shutil, stat
import urllib.request, tarfile
from datetime import datetime, timezone, timedelta
from typing import Optional
from pathlib import Path

from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.types import User
from telethon.errors import SessionPasswordNeededError, PhoneCodeInvalidError
from aiohttp import web
from dotenv import load_dotenv

load_dotenv()

# ─── CONFIG ───────────────────────────────────────────────────────────
TELEGRAM_API_ID   = int(os.getenv("TELEGRAM_API_ID", "0"))
TELEGRAM_API_HASH = os.getenv("TELEGRAM_API_HASH", "")
PORT              = int(os.getenv("PORT", "8080"))
_default_db       = "/data/videoflow.db" if os.path.isdir("/data") else "videoflow.db"
DB_PATH           = os.getenv("DB_PATH", _default_db)
YOUTUBE_COOKIES_FILE = os.getenv("YOUTUBE_COOKIES_FILE", "")

# ─── DATABASE ─────────────────────────────────────────────────────────
def get_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = get_db()
    conn.executescript("""
    CREATE TABLE IF NOT EXISTS users (
        id          TEXT PRIMARY KEY,
        phone       TEXT UNIQUE NOT NULL,
        session     TEXT,
        token       TEXT UNIQUE,
        created_at  TEXT DEFAULT (datetime('now')),
        last_seen   TEXT
    );
    CREATE TABLE IF NOT EXISTS auth_sessions (
        phone           TEXT PRIMARY KEY,
        phone_code_hash TEXT,
        tmp_session     TEXT,
        created_at      REAL
    );
    CREATE TABLE IF NOT EXISTS downloads (
        id          TEXT PRIMARY KEY,
        user_id     TEXT,
        url         TEXT,
        title       TEXT,
        site        TEXT,
        quality     TEXT,
        status      TEXT DEFAULT 'pending',
        progress    INTEGER DEFAULT 0,
        eta         TEXT,
        speed       TEXT,
        total_size  TEXT,
        file_size   INTEGER,
        error       TEXT,
        chat_target TEXT DEFAULT 'me',
        created_at  TEXT DEFAULT (datetime('now'))
    );
    """)
    conn.commit(); conn.close()

def get_user_by_token(token: str) -> Optional[dict]:
    conn = get_db()
    row = conn.execute("SELECT * FROM users WHERE token=?", (token,)).fetchone()
    conn.close()
    return dict(row) if row else None

# ─── ACTIVE SESSIONS ──────────────────────────────────────────────────
active_sessions: dict = {}  # user_id -> {client, dl_count}

async def start_user_session(user_id: str, session_str: str):
    if user_id in active_sessions:
        try: await active_sessions[user_id]["client"].disconnect()
        except: pass
    client = TelegramClient(StringSession(session_str), TELEGRAM_API_ID, TELEGRAM_API_HASH)
    try:
        await client.connect()
        if not await client.is_user_authorized():
            print(f"[{user_id[:8]}] session expired")
            return False
        me = await client.get_me()
        active_sessions[user_id] = {"client": client, "me": me}
        print(f"[{user_id[:8]}] ✅ Online as {me.first_name} (@{me.username})")
        return True
    except Exception as e:
        print(f"[{user_id[:8]}] connect error: {e}")
        return False

# ─── BINARY RESOLUTION ────────────────────────────────────────────────
def _find_bin(name: str) -> str:
    import shutil as _sh, glob as _gl
    found = _sh.which(name)
    if found: return found
    for d in (["/app/.venv/bin", "/usr/bin", "/usr/local/bin", "/bin",
               "/nix/var/nix/profiles/default/bin", "/root/.nix-profile/bin"]
              + _gl.glob("/nix/store/*/bin")):
        p = Path(d) / name
        try:
            if p.is_file() and p.stat().st_mode & 0o111: return str(p)
        except: continue
    return ""

def _ensure_ffmpeg() -> tuple:
    for bin_dir in [Path("/app/ffmpeg_bin"), Path("/tmp/ffmpeg_bin")]:
        ff = bin_dir / "ffmpeg"; ffp = bin_dir / "ffprobe"
        if ff.is_file() and ffp.is_file():
            print(f"[ffmpeg] ✅ found at {bin_dir}")
            return str(ff), str(ffp)
    ff_path = _find_bin("ffmpeg"); ffp_path = _find_bin("ffprobe")
    if ff_path and ffp_path:
        print(f"[ffmpeg] ✅ found in PATH: {ff_path}")
        return ff_path, ffp_path
    bin_dir = Path("/tmp/ffmpeg_bin"); bin_dir.mkdir(parents=True, exist_ok=True)
    ff = bin_dir / "ffmpeg"; ffp = bin_dir / "ffprobe"
    print("[ffmpeg] downloading static build...")
    url = "https://github.com/yt-dlp/FFmpeg-Builds/releases/download/latest/ffmpeg-master-latest-linux64-gpl.tar.xz"
    try:
        with urllib.request.urlopen(url, timeout=120) as resp:
            with tarfile.open(fileobj=resp, mode="r|xz") as tar:
                for member in tar:
                    bn = Path(member.name).name
                    if bn in ("ffmpeg", "ffprobe") and member.isfile():
                        member.name = bn
                        tar.extract(member, path=str(bin_dir), filter="data")
        for p in [ff, ffp]:
            if p.is_file(): p.chmod(p.stat().st_mode | stat.S_IEXEC | stat.S_IXGRP | stat.S_IXOTH)
        if ff.is_file() and ffp.is_file():
            print(f"[ffmpeg] ✅ downloaded to {bin_dir}")
            return str(ff), str(ffp)
    except Exception as e:
        print(f"[ffmpeg] ❌ download failed: {e}")
    raise RuntimeError("ffmpeg not found. Check Railway build logs.")

YTDLP          = _find_bin("yt-dlp") or "/app/.venv/bin/yt-dlp"
FFMPEG, FFPROBE = _ensure_ffmpeg()
print(f"[bins] ffmpeg={FFMPEG}  ffprobe={FFPROBE}  yt-dlp={YTDLP}")

# ─── YOUTUBE CLIENT STRATEGIES ────────────────────────────────────────
# EU/Amsterdam datacenter IPs work best with ios and android_embedded clients.
# These bypass the nsig/po_token check that blocks 'web' and sometimes 'android'.
_YT_CLIENT_STRATEGIES = [
    "ios,android_embedded,tv_embedded",       # attempt 0 — best for EU DCs
    "ios,tv_embedded",                         # attempt 1
    "android_vr,android_embedded",             # attempt 2
    "android,tv_embedded",                     # attempt 3
    "mweb",                                    # attempt 4 — last resort
]

def _is_youtube(url: str) -> bool:
    try:
        from urllib.parse import urlparse
        h = urlparse(url).hostname or ""
        return "youtube" in h or "youtu.be" in h
    except: return False

def _get_site(url: str) -> str:
    try:
        from urllib.parse import urlparse
        return urlparse(url).hostname.replace("www.", "")
    except: return "unknown"

def _yt_base_args(url: str, attempt: int = 0) -> list:
    args = ["--socket-timeout", "30", "--retries", "3", "--fragment-retries", "3"]
    if _is_youtube(url):
        strategy = _YT_CLIENT_STRATEGIES[min(attempt, len(_YT_CLIENT_STRATEGIES) - 1)]
        args += ["--extractor-args", f"youtube:player_client={strategy}"]
        if _bgutil_proc is not None:
            args += ["--extractor-args", "youtubepot-bgutilhttp:base_url=http://127.0.0.1:4416"]
    if YOUTUBE_COOKIES_FILE and os.path.isfile(YOUTUBE_COOKIES_FILE):
        args += ["--cookies", YOUTUBE_COOKIES_FILE]
    return args

# ─── FORMAT BUILDING ──────────────────────────────────────────────────
def _sort_string(height: int) -> str:
    return f"res:{height}"

def _format_id_for_height(height: int) -> str:
    return (
        f"bestvideo[height<={height}]+bestaudio"
        f"/bestvideo[height<={height}]+bestaudio[ext=m4a]"
        f"/best[height<={height}]"
        f"/bestvideo+bestaudio"
        f"/best"
    )

def _build_formats(info: dict) -> list:
    duration  = info.get("duration") or 0
    all_fmts  = info.get("formats", [])
    seen      = {}  # height -> best format for size data

    for f in all_fmts:
        fh = f.get("height") or 0
        if fh == 0: continue
        vc = f.get("vcodec", "")
        if not vc or vc == "none": continue
        def score(fmt):
            if fmt.get("filesize"):        return 3
            if fmt.get("filesize_approx"): return 2
            tbr = fmt.get("tbr") or fmt.get("vbr", 0)
            if tbr and duration:           return 1
            return 0
        if fh not in seen or score(f) > score(seen[fh]):
            seen[fh] = f

    heights = sorted(seen.keys(), reverse=True)
    max_avail = max(heights) if heights else 1080
    for h in [1080, 720, 480, 360, 240, 144]:
        if h not in heights and h <= max_avail:
            heights.append(h)
    heights = sorted(set(heights), reverse=True)

    result = []
    for fh in heights:
        f = seen.get(fh)
        size = None; src = "unknown"
        if f:
            if f.get("filesize"):
                size = f["filesize"]; src = "exact"
            elif f.get("filesize_approx"):
                size = f["filesize_approx"]; src = "approx"
            else:
                tbr = (f.get("tbr") or f.get("vbr", 0) or 0) + (f.get("abr", 0) or 0)
                if tbr and duration:
                    size = int(tbr * 1000 / 8 * duration); src = "est"
        result.append({
            "resolution":  f"{fh}p",
            "format_id":   _format_id_for_height(fh),
            "sort_string": _sort_string(fh),
            "height":      fh,
            "ext":         "mp4",
            "filesize":    size,
            "size_source": src,
        })
    return result

# ─── FFMPEG ASPECT RATIO ──────────────────────────────────────────────
def _vf_for_ratio(ratio: str, source_height: int = 480) -> str:
    h = max((source_height if source_height > 0 else 480), 2)
    h = h if h % 2 == 0 else h - 1
    ratio_map = {
        "21:9": 21/9, "2.35:1": 2.35, "2:1": 2.0,
        "16:9": 16/9, "16:10": 16/10, "3:2": 3/2,
        "5:4": 5/4,   "4:3": 4/3,     "1:1": 1.0,
        "3:4": 3/4,   "9:16": 9/16,   "9:18": 9/18, "9:21": 9/21,
    }
    if ratio == "original" or ratio not in ratio_map:
        return (f"scale=trunc(iw*min(1\\\\,{h}/max(ih\\\\,1))/2)*2:"
                f"trunc(min(ih\\\\,{h})/2)*2,setsar=1")
    w = int(h * ratio_map[ratio])
    w = w if w % 2 == 0 else w - 1
    return (f"scale={w}:{h}:force_original_aspect_ratio=decrease,"
            f"pad={w}:{h}:-1:-1:black,setsar=1")

# ─── IN-MEMORY DOWNLOAD QUEUE ─────────────────────────────────────────
user_downloads: dict = {}
scheduled_jobs: dict = {}

def _get_downloads(uid):
    if uid not in user_downloads: user_downloads[uid] = []
    return user_downloads[uid]

# ─── YT-DLP AUTO UPDATE ───────────────────────────────────────────────
async def _ytdlp_version() -> str:
    try:
        p = await asyncio.create_subprocess_exec(YTDLP, "--version",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        out, _ = await p.communicate()
        return out.decode().strip()
    except: return "unknown"

async def auto_update_ytdlp():
    before = await _ytdlp_version()
    print(f"[yt-dlp] current version: {before}")
    try:
        p = await asyncio.create_subprocess_exec(
            "pip", "install", "-U", "yt-dlp", "--break-system-packages", "--quiet",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        await asyncio.wait_for(p.communicate(), timeout=120)
        if p.returncode == 0:
            after = await _ytdlp_version()
            print(f"[yt-dlp] ✅ {'updated ' + before + ' → ' + after if after != before else 'already latest (' + after + ')'}")
            return
    except Exception as e: print(f"[yt-dlp] update error: {e}")
    try:
        p2 = await asyncio.create_subprocess_exec(YTDLP, "-U",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        await asyncio.wait_for(p2.communicate(), timeout=60)
        print(f"[yt-dlp] ✅ self-updated → {await _ytdlp_version()}")
    except Exception as e: print(f"[yt-dlp] self-update error: {e}")

# ─── BGUTIL POTOKEN SERVER ────────────────────────────────────────────
_bgutil_proc = None

async def start_bgutil_server():
    global _bgutil_proc
    server_dir = "/app/bgutil-provider/server"
    if not Path(server_dir).exists():
        print("[bgutil] server dir not found — skipping poToken support")
        return
    try:
        _bgutil_proc = await asyncio.create_subprocess_exec(
            "node", "build/main.js", cwd=server_dir,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        await asyncio.sleep(2)
        import httpx as _hx
        async with _hx.AsyncClient() as c:
            await c.get("http://127.0.0.1:4416/", timeout=3)
        print("[bgutil] ✅ poToken server running on port 4416")
    except Exception as e:
        print(f"[bgutil] ⚠️  could not start: {e}")

# ─── PLAYLIST FETCH ───────────────────────────────────────────────────
async def fetch_playlist_entries(url: str) -> list:
    yt_args = _yt_base_args(url)
    loop = asyncio.get_event_loop()
    result = await loop.run_in_executor(None, lambda: subprocess.run(
        [YTDLP, "--flat-playlist", "-J", "--no-warnings"] + yt_args + [url],
        capture_output=True, text=True, timeout=60))
    if result.returncode != 0:
        raise Exception(result.stderr[-300:] or "Playlist fetch failed")
    info = json.loads(result.stdout)
    base = "https://www.youtube.com/watch?v="
    out = []
    for e in (info.get("entries") or []):
        if not e: continue
        eu = e.get("url") or e.get("webpage_url") or ""
        if eu and not eu.startswith("http"): eu = base + eu
        if eu: out.append({"url": eu, "title": e.get("title", "")})
    return out

# ─── CORE DOWNLOAD ────────────────────────────────────────────────────
_NOISE = (
    "github.com/yt-dlp", "yt-dlp/wiki", "how-do-i-pass-cookies",
    "from-browser or --cookies", "manually pass cookies",
    "effectively exporting", "Extractors#exporting",
    "See https://", "Also see https://", "cookies for the", "pass cookies",
)

async def _process_download(user_id, dl_id, url, format_id, title,
                             sort_string=None, height=480,
                             chat_target="me", aspect_ratio="16:9"):
    downloads = _get_downloads(user_id)
    dl = next((d for d in downloads if d["id"] == dl_id), None)
    if not dl: return
    sess = active_sessions.get(user_id)
    if not sess:
        if dl: dl["status"] = "failed"; dl["error"] = "Session not active"
        return
    client = sess["client"]
    site   = _get_site(url)
    dl.update({"progress": 0, "eta": "Starting...", "speed": None, "total_size_str": None})

    async def resolve_target():
        if not chat_target or chat_target == "me": return "me"
        try:
            return await client.get_input_entity(
                int(chat_target) if chat_target.lstrip("-").isdigit() else chat_target)
        except: return "me"

    try:
        target = await resolve_target()
        tmpdir = tempfile.mkdtemp(prefix="vf_")
        try:
            dl["status"] = "downloading"
            eff_sort = sort_string or _sort_string(height)
            eff_fmt  = format_id  or _format_id_for_height(height)

            async def _run_attempt(attempt: int):
                yt_args = _yt_base_args(url, attempt)
                raw_dir = os.path.join(tmpdir, f"raw{attempt}")
                os.makedirs(raw_dir, exist_ok=True)
                p = await asyncio.create_subprocess_exec(
                    YTDLP, "--no-playlist",
                    "-S", eff_sort, "-f", eff_fmt,
                    "--merge-output-format", "mp4",
                    "-o", os.path.join(raw_dir, "%(title).80s.%(ext)s"),
                    "--no-warnings", "--no-part", "--no-check-certificates",
                    "--extractor-retries", "2", "--newline",
                    *yt_args, url,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                errs = []
                async def _read():
                    async for raw in p.stdout:
                        line = raw.decode("utf-8", errors="ignore").strip()
                        if "[download]" in line and "%" in line:
                            try:
                                parts = line.split()
                                pct = next((x for x in parts if "%" in x), None)
                                if pct: dl["progress"] = min(round(float(pct.replace("%","")) * 0.8), 79)
                                if "ETA"  in parts: dl["eta"]            = parts[parts.index("ETA")+1]
                                if "at"   in parts: dl["speed"]          = parts[parts.index("at")+1]
                                if "of"   in parts: dl["total_size_str"] = parts[parts.index("of")+1]
                            except: pass
                        elif "[Merger]" in line or "Merging" in line:
                            dl["progress"] = 75; dl["eta"] = "Merging streams..."
                    async for raw_line in p.stderr:
                        errs.append(raw_line.decode("utf-8", errors="ignore").strip())
                await asyncio.gather(_read(), p.wait())
                return p.returncode, errs, raw_dir

            # Retry across client strategies
            last_msg = ""; downloaded = False; raw_path = None
            for attempt in range(len(_YT_CLIENT_STRATEGIES)):
                if attempt > 0:
                    dl["eta"] = f"Retrying (method {attempt+1})..."
                rc, errs, raw_dir = await _run_attempt(attempt)
                if rc == 0:
                    files = list(Path(raw_dir).glob("*"))
                    if files:
                        raw_path = files[0]; downloaded = True; break
                clean = [l for l in errs if l and not any(n in l for n in _NOISE)]
                if clean: last_msg = "\n".join(clean[-3:])

            if not downloaded:
                if "Sign in to confirm" in last_msg or "not a bot" in last_msg or not last_msg:
                    raise Exception("YouTube blocked this IP. Wait a moment and retry.")
                raise Exception(last_msg or "Download failed")

            # ffmpeg encode → H.264 + AAC + faststart
            dl["progress"] = 80; dl["eta"] = "Encoding for Telegram..."
            enc_dir  = os.path.join(tmpdir, "enc"); os.makedirs(enc_dir, exist_ok=True)
            enc_path = os.path.join(enc_dir, raw_path.stem + "_tc.mp4")

            vidMeta_dur = None
            try:
                dur_p = await asyncio.create_subprocess_exec(
                    FFPROBE, "-v", "error", "-show_entries", "format=duration",
                    "-of", "default=noprint_wrappers=1:nokey=1", str(raw_path),
                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
                dur_out, _ = await dur_p.communicate()
                vidMeta_dur = float(dur_out.decode().strip())
            except: pass

            async def _run_ffmpeg(in_path, out_path, copy=False):
                cmd = [FFMPEG, "-y", "-i", str(in_path)]
                if copy:
                    cmd += ["-c", "copy", "-movflags", "+faststart", "-f", "mp4", out_path]
                else:
                    # Build vf chain: pixel format conversion FIRST, then scale/pad.
                    # yuv420p must come before scale so libx264 gets the right input.
                    # Putting it after scale on VP9/AV1 sources causes black output.
                    vf_chain = f"format=yuv420p,{_vf_for_ratio(aspect_ratio, height)}"
                    cmd += [
                        "-c:v", "libx264", "-preset", "fast", "-crf", "23",
                        "-vf", vf_chain,
                        "-c:a", "aac", "-b:a", "128k", "-ar", "44100", "-ac", "2",
                        "-max_muxing_queue_size", "9999",
                        "-movflags", "+faststart", "-f", "mp4", out_path,
                    ]
                p = await asyncio.create_subprocess_exec(
                    *cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
                try:
                    _, stderr_bytes = await asyncio.wait_for(p.communicate(), timeout=600)
                    for line in (stderr_bytes or b"").decode("utf-8", errors="ignore").splitlines():
                        if "time=" in line and vidMeta_dur:
                            try:
                                t = line.split("time=")[1].split()[0]
                                h_, m_, s_ = t.split(":")
                                secs = float(h_)*3600 + float(m_)*60 + float(s_)
                                dl["progress"] = min(80 + int((secs / vidMeta_dur) * 17), 97)
                                dl["eta"] = f"Encoding {t} / {int(vidMeta_dur)}s"
                            except: pass
                except asyncio.TimeoutError:
                    p.kill(); raise Exception("ffmpeg timed out after 10 minutes")
                return p.returncode

            rc_ff = await _run_ffmpeg(raw_path, enc_path)
            if rc_ff != 0:
                dl["eta"] = "Re-muxing (fallback)..."
                copy_path = enc_path.replace("_tc.mp4", "_copy.mp4")
                rc_copy = await _run_ffmpeg(raw_path, copy_path, copy=True)
                if rc_copy == 0: enc_path = copy_path
                else: raise Exception("ffmpeg encoding failed on both attempts")

            fpath  = Path(enc_path)
            fsize  = fpath.stat().st_size
            vtitle = raw_path.stem
            dl["progress"] = 98; dl["eta"] = "Sending to Telegram..."; dl["speed"] = None

            def upload_progress(sent, total):
                if total:
                    dl["progress"] = min(98 + int((sent/total)*2), 99)
                    dl["eta"] = f"Uploading {sent//1024//1024}/{total//1024//1024}MB..."

            await client.send_file(
                target, str(fpath),
                caption=f"📥 {vtitle}\n🌐 {site}\n🎬 via VideoFlow",
                supports_streaming=True,
                progress_callback=upload_progress,
            )
            dl["status"] = "completed"; dl["title"] = vtitle
            dl["file_size"] = fsize; dl["progress"] = 100; dl["eta"] = None
            print(f"[{user_id[:8]}] ✅ Sent: {vtitle}")
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

    except Exception as e:
        err = str(e); el = err.lower()
        if "format is not available" in el or "requested format" in el:
            friendly = "Quality unavailable — try a different resolution."
        elif "video unavailable" in el or "private video" in el:
            friendly = "Video is unavailable or private."
        elif "age" in el and ("sign" in el or "restrict" in el):
            friendly = "Age-restricted video."
        elif "live" in el and "stream" in el:
            friendly = "Live streams cannot be downloaded."
        elif "blocked" in el or "not a bot" in el:
            friendly = "YouTube blocked this server IP. Try again in a moment."
        elif "ffmpeg" in el:
            friendly = "Encoding failed. Try a different quality or aspect ratio."
        elif "session not active" in el:
            friendly = "Session expired — please log out and log back in."
        else:
            friendly = err[:300]
        print(f"[{user_id[:8]}] ❌ {err}")
        if dl: dl["status"] = "failed"; dl["error"] = friendly; dl["progress"] = 0; dl["eta"] = None
        try:
            sess2 = active_sessions.get(user_id)
            if sess2: await sess2["client"].send_message("me", f"❌ Download failed\n🔗 {url}\n\n{friendly}")
        except: pass

# ─── AUTH MIDDLEWARE ──────────────────────────────────────────────────
def require_auth(handler):
    async def wrapper(request):
        token = (request.headers.get("Authorization") or "").replace("Bearer ", "").strip()
        if not token: token = request.cookies.get("vf_token", "")
        if not token: return web.json_response({"ok": False, "error": "Unauthorized"}, status=401)
        user = get_user_by_token(token)
        if not user: return web.json_response({"ok": False, "error": "Unauthorized"}, status=401)
        request["user"] = user
        return await handler(request)
    return wrapper

# ─── AUTH ENDPOINTS ───────────────────────────────────────────────────
async def api_auth_send_code(request):
    data  = await request.json()
    phone = data.get("phone", "").strip()
    if not phone: return web.json_response({"ok": False, "error": "Phone required"}, status=400)
    if not TELEGRAM_API_ID or not TELEGRAM_API_HASH:
        return web.json_response({"ok": False, "error": "Server not configured"}, status=500)
    tmp = TelegramClient(StringSession(), TELEGRAM_API_ID, TELEGRAM_API_HASH)
    try:
        await tmp.connect()
        result = await tmp.send_code_request(phone)
        tmp_session = tmp.session.save()
        conn = get_db()
        conn.execute("INSERT OR REPLACE INTO auth_sessions VALUES (?,?,?,?)",
                     (phone, result.phone_code_hash, tmp_session, time.time()))
        conn.commit(); conn.close()
        await tmp.disconnect()
        return web.json_response({"ok": True, "message": "OTP sent to your Telegram"})
    except Exception as e:
        try: await tmp.disconnect()
        except: pass
        return web.json_response({"ok": False, "error": str(e)}, status=400)

async def api_auth_verify_code(request):
    data     = await request.json()
    phone    = data.get("phone", "").strip()
    code     = data.get("code", "").strip()
    password = data.get("password", "").strip()
    if not phone or not code:
        return web.json_response({"ok": False, "error": "Phone and code required"}, status=400)
    conn = get_db()
    auth_row = conn.execute("SELECT * FROM auth_sessions WHERE phone=?", (phone,)).fetchone()
    conn.close()
    if not auth_row:
        return web.json_response({"ok": False, "error": "No pending auth. Send code first."}, status=400)
    if time.time() - auth_row["created_at"] > 600:
        return web.json_response({"ok": False, "error": "Code expired. Request a new one."}, status=400)
    tmp = TelegramClient(StringSession(auth_row["tmp_session"]), TELEGRAM_API_ID, TELEGRAM_API_HASH)
    try:
        await tmp.connect()
        try:
            await tmp.sign_in(phone, code, phone_code_hash=auth_row["phone_code_hash"])
        except SessionPasswordNeededError:
            if not password:
                await tmp.disconnect()
                return web.json_response({"ok": False, "error": "2FA_REQUIRED"}, status=200)
            await tmp.sign_in(password=password)
        except PhoneCodeInvalidError:
            await tmp.disconnect()
            return web.json_response({"ok": False, "error": "Invalid OTP code"}, status=400)
        session_str = tmp.session.save()
        me = await tmp.get_me()
        await tmp.disconnect()
        user_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, phone))
        token   = str(uuid.uuid4())
        conn = get_db()
        conn.execute("INSERT OR REPLACE INTO users (id,phone,session,token,last_seen) VALUES (?,?,?,?,datetime('now'))",
                     (user_id, phone, session_str, token))
        conn.execute("DELETE FROM auth_sessions WHERE phone=?", (phone,))
        conn.commit(); conn.close()
        await start_user_session(user_id, session_str)
        return web.json_response({"ok": True, "token": token, "session": session_str,
                                  "user": {"name": me.first_name, "username": me.username,
                                           "id": me.id, "phone": phone}})
    except Exception as e:
        try: await tmp.disconnect()
        except: pass
        return web.json_response({"ok": False, "error": str(e)}, status=400)

async def api_auth_verify_session(request):
    data    = await request.json()
    phone   = data.get("phone", "").strip()
    session = data.get("session", "").strip()
    if not phone or not session:
        return web.json_response({"ok": False, "error": "phone and session required"}, status=400)
    tmp = TelegramClient(StringSession(session), TELEGRAM_API_ID, TELEGRAM_API_HASH)
    try:
        await tmp.connect()
        if not await tmp.is_user_authorized():
            await tmp.disconnect()
            return web.json_response({"ok": False, "error": "Session expired"}, status=401)
        me = await tmp.get_me()
        session_str = tmp.session.save()
        await tmp.disconnect()
        user_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, phone))
        token   = str(uuid.uuid4())
        conn = get_db()
        conn.execute("INSERT OR REPLACE INTO users (id,phone,session,token,last_seen) VALUES (?,?,?,?,datetime('now'))",
                     (user_id, phone, session_str, token))
        conn.commit(); conn.close()
        await start_user_session(user_id, session_str)
        return web.json_response({"ok": True, "token": token, "session": session_str,
                                  "user": {"name": me.first_name, "username": me.username,
                                           "id": me.id, "phone": phone}})
    except Exception as e:
        try: await tmp.disconnect()
        except: pass
        return web.json_response({"ok": False, "error": str(e)}, status=400)

async def api_auth_logout(request):
    data  = await request.json()
    token = data.get("token", "")
    conn  = get_db()
    row   = conn.execute("SELECT id FROM users WHERE token=?", (token,)).fetchone()
    if row:
        user_id = row["id"]
        conn.execute("UPDATE users SET token=NULL WHERE id=?", (user_id,))
        conn.commit()
        sess = active_sessions.pop(user_id, None)
        if sess:
            try: await sess["client"].disconnect()
            except: pass
    conn.close()
    return web.json_response({"ok": True})

# ─── STATUS ───────────────────────────────────────────────────────────
@require_auth
async def api_status(request):
    user    = request["user"]
    user_id = user["id"]
    sess    = active_sessions.get(user_id)
    if not sess:
        asyncio.create_task(start_user_session(user_id, user.get("session", "")))
        return web.json_response({"ok": True, "online": False})
    me = sess.get("me")
    return web.json_response({"ok": True, "online": True,
                               "user": {"name": me.first_name, "username": me.username, "id": me.id} if me else None})

# ─── VIDEO FORMAT FETCH ───────────────────────────────────────────────
@require_auth
async def api_vf_formats(request):
    url = request.rel_url.query.get("url", "")
    if not url: return web.json_response({"error": "url required"}, status=400)
    try:
        loop = asyncio.get_event_loop()
        def _run(attempt):
            yt_args = _yt_base_args(url, attempt)
            return subprocess.run(
                [YTDLP, "--no-playlist", "-J", "--no-warnings", "--no-check-certificates"] + yt_args + [url],
                capture_output=True, text=True, timeout=60)
        result = None; fetch_err = ""
        for attempt in range(len(_YT_CLIENT_STRATEGIES)):
            result = await loop.run_in_executor(None, lambda a=attempt: _run(a))
            if result.returncode == 0: break
            print(f"[formats] attempt {attempt} stderr:\n{result.stderr[-300:]}")
            clean = [l for l in result.stderr.splitlines() if l and not any(n in l for n in _NOISE)]
            fetch_err = "\n".join(clean[-3:]) if clean else fetch_err
        if result.returncode != 0:
            if "Sign in to confirm" in result.stderr or "not a bot" in result.stderr:
                err_msg = "YouTube blocked this server IP. Try again in a moment."
            else:
                err_msg = fetch_err or "Failed to fetch video info — try again"
            return web.json_response({"error": err_msg}, status=400)
        info = json.loads(result.stdout)
        return web.json_response({
            "title":    info.get("title"),
            "thumbnail":info.get("thumbnail"),
            "duration": info.get("duration"),
            "uploader": info.get("uploader"),
            "site":     info.get("extractor_key") or _get_site(url),
            "formats":  _build_formats(info),
        })
    except Exception as e:
        return web.json_response({"error": str(e)}, status=500)

# ─── CHAT LIST ────────────────────────────────────────────────────────
@require_auth
async def api_vf_chats(request):
    user_id = request["user"]["id"]
    sess = active_sessions.get(user_id)
    if not sess: return web.json_response({"error": "Session not active"}, status=400)
    try:
        chats = []
        async for dialog in sess["client"].iter_dialogs(limit=40):
            if dialog.archived: continue
            chats.append({"id": str(dialog.id), "name": dialog.name or "Unknown",
                          "type": "dm" if isinstance(dialog.entity, User) else "group"})
        return web.json_response({"ok": True, "chats": chats})
    except Exception as e:
        return web.json_response({"error": str(e)}, status=500)

# ─── PLAYLIST ─────────────────────────────────────────────────────────
@require_auth
async def api_vf_playlist(request):
    url = request.rel_url.query.get("url", "")
    if not url: return web.json_response({"error": "url required"}, status=400)
    try:
        entries = await fetch_playlist_entries(url)
        return web.json_response({"ok": True, "count": len(entries), "entries": entries})
    except Exception as e:
        return web.json_response({"error": str(e)}, status=500)

# ─── SINGLE DOWNLOAD ──────────────────────────────────────────────────
@require_auth
async def api_vf_download(request):
    user    = request["user"]; user_id = user["id"]
    data    = await request.json()
    url          = data.get("url", "")
    format_id    = data.get("format_id") or _format_id_for_height(480)
    sort_string  = data.get("sort_string", "")
    height       = int(data.get("height", 480))
    title        = data.get("title", url)
    quality      = data.get("quality_label", f"{height}p")
    chat_target  = data.get("chat_target", "me")
    aspect_ratio = data.get("aspect_ratio", "16:9")
    if not url: return web.json_response({"error": "url required"}, status=400)
    if not active_sessions.get(user_id): return web.json_response({"error": "Session not active"}, status=400)
    dl_id = str(uuid.uuid4())[:8]
    dl = {"id": dl_id, "url": url, "title": title, "site": _get_site(url),
          "quality": quality, "status": "pending", "progress": 0,
          "created_at": datetime.now(timezone.utc).isoformat(),
          "file_size": None, "error": None, "chat_target": chat_target}
    downloads = _get_downloads(user_id)
    downloads.insert(0, dl); user_downloads[user_id] = downloads[:200]
    task = asyncio.create_task(_process_download(
        user_id, dl_id, url, format_id, title,
        sort_string=sort_string, height=height,
        chat_target=chat_target, aspect_ratio=aspect_ratio))
    scheduled_jobs[dl_id] = task
    return web.json_response({"ok": True, "downloadId": dl_id})

# ─── BATCH DOWNLOAD ───────────────────────────────────────────────────
@require_auth
async def api_vf_batch(request):
    user    = request["user"]; user_id = user["id"]
    data    = await request.json()
    height       = int(data.get("height", 480))
    chat_target  = data.get("chat_target", "me")
    aspect_ratio = data.get("aspect_ratio", "16:9")
    urls = data.get("urls") or []
    playlist_url = data.get("playlist_url", "")
    if playlist_url:
        try:
            entries = await fetch_playlist_entries(playlist_url)
            urls = [e["url"] for e in entries] + urls
        except Exception as e:
            return web.json_response({"error": f"Playlist fetch failed: {e}"}, status=400)
    if not urls: return web.json_response({"error": "No URLs"}, status=400)
    if not active_sessions.get(user_id): return web.json_response({"error": "Session not active"}, status=400)
    ids = []
    for url in urls[:50]:
        url = url.strip()
        if not url: continue
        dl_id = str(uuid.uuid4())[:8]
        dl = {"id": dl_id, "url": url, "title": url, "site": _get_site(url),
              "quality": f"{height}p", "status": "pending", "progress": 0,
              "created_at": datetime.now(timezone.utc).isoformat(),
              "file_size": None, "error": None, "chat_target": chat_target}
        downloads = _get_downloads(user_id)
        downloads.insert(0, dl); user_downloads[user_id] = downloads[:200]
        task = asyncio.create_task(_process_download(
            user_id, dl_id, url, _format_id_for_height(height), url,
            sort_string=_sort_string(height), height=height,
            chat_target=chat_target, aspect_ratio=aspect_ratio))
        scheduled_jobs[dl_id] = task; ids.append(dl_id)
    return web.json_response({"ok": True, "queued": len(ids), "ids": ids})

# ─── SCHEDULE ─────────────────────────────────────────────────────────
@require_auth
async def api_vf_schedule(request):
    user    = request["user"]; user_id = user["id"]
    data    = await request.json()
    url         = data.get("url", "")
    run_at_str  = data.get("run_at", "")
    height      = int(data.get("height", 480))
    chat_target = data.get("chat_target", "me")
    if not url or not run_at_str:
        return web.json_response({"error": "url and run_at required"}, status=400)
    try: run_at = datetime.fromisoformat(run_at_str.replace("Z", "+00:00"))
    except: return web.json_response({"error": "Invalid run_at format (ISO8601)"}, status=400)
    if not active_sessions.get(user_id): return web.json_response({"error": "Session not active"}, status=400)
    sch_id = str(uuid.uuid4())[:8]
    delay  = max((run_at - datetime.now(timezone.utc)).total_seconds(), 0)
    async def _delayed():
        if delay > 0: await asyncio.sleep(delay)
        dl_id = str(uuid.uuid4())[:8]
        dl = {"id": dl_id, "url": url, "title": url, "site": _get_site(url),
              "quality": f"{height}p", "status": "pending", "progress": 0,
              "created_at": datetime.now(timezone.utc).isoformat(),
              "file_size": None, "error": None, "chat_target": chat_target}
        _get_downloads(user_id).insert(0, dl)
        await _process_download(user_id, dl_id, url, _format_id_for_height(height), url,
                                 sort_string=_sort_string(height), height=height,
                                 chat_target=chat_target)
    scheduled_jobs[sch_id] = asyncio.create_task(_delayed())
    return web.json_response({"ok": True, "scheduledId": sch_id,
                               "run_at": run_at.isoformat(), "delay_seconds": int(delay)})

@require_auth
async def api_vf_schedules(request):
    jobs = [{"id": k, "status": "pending" if not t.done() else "done"}
            for k, t in scheduled_jobs.items()]
    return web.json_response({"ok": True, "schedules": jobs})

# ─── STATUS / QUEUE / ANALYTICS ───────────────────────────────────────
@require_auth
async def api_vf_status(request):
    user_id = request["user"]["id"]
    dl_id   = request.match_info["id"]
    dl = next((d for d in _get_downloads(user_id) if d["id"] == dl_id), None)
    if not dl: return web.json_response({"error": "Not found"}, status=404)
    return web.json_response(dl)

@require_auth
async def api_vf_queue(request):
    user_id = request["user"]["id"]
    return web.json_response({"ok": True, "queue": _get_downloads(user_id)[:50]})

@require_auth
async def api_vf_analytics(request):
    user_id   = request["user"]["id"]
    downloads = _get_downloads(user_id)
    total     = len(downloads)
    completed = sum(1 for d in downloads if d["status"] == "completed")
    failed    = sum(1 for d in downloads if d["status"] == "failed")
    sites     = {}
    for d in downloads:
        s = d.get("site", "unknown"); sites[s] = sites.get(s, 0) + 1
    return web.json_response({
        "downloads": downloads[:100],
        "stats": {"total": total, "completed": completed, "failed": failed,
                  "pending": total - completed - failed,
                  "unique_sites": len(sites),
                  "total_bytes": sum(d.get("file_size") or 0 for d in downloads)},
        "bySite": [{"site": k, "count": v} for k, v in sorted(sites.items(), key=lambda x: -x[1])],
    })

# ─── FRONTEND ─────────────────────────────────────────────────────────
async def serve_landing(request):
    return web.FileResponse(os.path.join(os.path.dirname(__file__), "landing.html"))

async def serve_index(request):
    return web.FileResponse(os.path.join(os.path.dirname(__file__), "index.html"))

# ─── APP SETUP ────────────────────────────────────────────────────────
def make_app():
    app = web.Application()
    app.router.add_get("/",           serve_landing)
    app.router.add_get("/app",        serve_index)
    app.router.add_get("/index.html", serve_index)
    # Auth
    app.router.add_post("/api/auth/send-code",      api_auth_send_code)
    app.router.add_post("/api/auth/verify-code",    api_auth_verify_code)
    app.router.add_post("/api/auth/verify-session", api_auth_verify_session)
    app.router.add_post("/api/auth/logout",         api_auth_logout)
    # Status
    app.router.add_get("/api/status", api_status)
    # VideoFlow
    app.router.add_get( "/api/vf/formats",      api_vf_formats)
    app.router.add_get( "/api/vf/chats",        api_vf_chats)
    app.router.add_get( "/api/vf/playlist",     api_vf_playlist)
    app.router.add_post("/api/vf/download",     api_vf_download)
    app.router.add_post("/api/vf/batch",        api_vf_batch)
    app.router.add_post("/api/vf/schedule",     api_vf_schedule)
    app.router.add_get( "/api/vf/schedules",    api_vf_schedules)
    app.router.add_get( "/api/vf/queue",        api_vf_queue)
    app.router.add_get( "/api/vf/status/{id}",  api_vf_status)
    app.router.add_get( "/api/vf/analytics",    api_vf_analytics)
    # CORS
    async def cors_middleware(app, handler):
        async def middleware(request):
            if request.method == "OPTIONS":
                return web.Response(headers={
                    "Access-Control-Allow-Origin":  "*",
                    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
                    "Access-Control-Allow-Headers": "Content-Type, Authorization",
                })
            resp = await handler(request)
            resp.headers["Access-Control-Allow-Origin"] = "*"
            return resp
        return middleware
    app.middlewares.append(cors_middleware)
    return app

# ─── STARTUP ──────────────────────────────────────────────────────────
async def restore_sessions():
    conn  = get_db()
    users = conn.execute(
        "SELECT id, session FROM users WHERE session IS NOT NULL AND token IS NOT NULL"
    ).fetchall()
    conn.close()
    print(f"[startup] Restoring {len(users)} user sessions...")
    for row in users:
        if row["session"]:
            asyncio.create_task(start_user_session(row["id"], row["session"]))
            await asyncio.sleep(0.3)

async def main():
    init_db()
    print("VideoFlow starting...")
    if not TELEGRAM_API_ID or not TELEGRAM_API_HASH:
        print("⚠️  WARNING: TELEGRAM_API_ID or TELEGRAM_API_HASH not set!")
    app = make_app()
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    print(f"✅ Server running on port {PORT}")
    await asyncio.sleep(1)
    asyncio.create_task(auto_update_ytdlp())
    asyncio.create_task(start_bgutil_server())
    await restore_sessions()
    await asyncio.Event().wait()

asyncio.run(main())
