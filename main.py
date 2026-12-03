import os
import re
import time
import json
import shutil
import sqlite3
import asyncio
from urllib.parse import quote
from concurrent.futures import ThreadPoolExecutor
import httpx
import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi import FastAPI, HTTPException, Request
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse, RedirectResponse, StreamingResponse, JSONResponse
from starlette.middleware.sessions import SessionMiddleware
from authlib.integrations.starlette_client import OAuth
from dotenv import load_dotenv
import yt_dlp
import syncedlyrics

try:
    from ytmusicapi import YTMusic
    ytmusic = YTMusic()
except Exception:
    ytmusic = None

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")

app = FastAPI()
app.add_middleware(SessionMiddleware, secret_key=os.getenv("SECRET_KEY", "dev-secret-key"))

# --- THREAD POOL & COOKIE FILE SETUP ---
EXECUTOR = ThreadPoolExecutor(max_workers=6)


class _QuietYDLLogger:
    def debug(self, msg):
        pass

    def warning(self, msg):
        pass

    def error(self, msg):
        pass


def _init_cookie_file() -> str | None:
    for src in ("/etc/secrets/cookies.txt", "cookies.txt"):
        if os.path.exists(src) and os.path.getsize(src) > 0:
            dst = "/tmp/cookies.txt" if os.path.isdir("/tmp") else src
            if dst != src:
                try:
                    shutil.copyfile(src, dst)
                    return dst
                except Exception:
                    return src
            return src
    return None


COOKIE_FILE = _init_cookie_file()

BASE_YDL_OPTS = {
    "quiet": True,
    "no_warnings": True,
    "logger": _QuietYDLLogger(),
    "noplaylist": True,
    "skip_download": True,
    "geo_bypass": True,
    "socket_timeout": 7,
    "retries": 1,
    "http_headers": {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/126.0.0.0 Safari/537.36"
        ),
    },
    **({"cookiefile": COOKIE_FILE} if COOKIE_FILE else {}),
}

YDL_SEARCH_OPTS = {
    **BASE_YDL_OPTS,
    "extract_flat": "in_playlist",
}

PIPED_INSTANCES = [
    "https://pipedapi.kavin.rocks",
    "https://pipedapi.adminforge.de",
    "https://api.piped.private.coffee",
    "https://pipedapi.ducks.party",
    "https://piped-api.lunar.icu",
]

INVIDIOUS_INSTANCES = [
    "https://inv.nadeko.net",
    "https://invidious.nerdvpn.de",
    "https://yt.artemislena.eu",
    "https://invidious.privacyredirect.com",
]

SAAVN_INSTANCES = [
    "https://saavn.dev/api",
    "https://jiosaavn-api-privatecvc2.vercel.app",
    "https://jiosavan-api-with-playlist.vercel.app/api",
]

# --- IN-MEMORY + SQLITE PERSISTENT STREAM CACHE (TTL: 4 Hours) ---
STREAM_CACHE: dict[str, tuple[float, dict]] = {}
CACHE_TTL = 14400
PLAYBACK_SESSIONS: dict[str, dict] = {}

# --- 1. GOOGLE OAUTH SETUP ---
oauth = OAuth()
oauth.register(
    name="google",
    client_id=os.getenv("GOOGLE_CLIENT_ID"),
    client_secret=os.getenv("GOOGLE_CLIENT_SECRET"),
    server_metadata_url="https://accounts.google.com/.well-known/openid-configuration",
    client_kwargs={"scope": "openid email profile"},
)

# --- 2. DATABASE SETUP (Postgres when DATABASE_URL is set, SQLite locally) ---
def get_sqlite_conn():
    return sqlite3.connect("music_hub.db")


def get_pg_conn():
    return psycopg2.connect(DATABASE_URL, sslmode="require")


def init_db():
    s_conn = get_sqlite_conn()
    sc = s_conn.cursor()
    sc.execute("""
        CREATE TABLE IF NOT EXISTS stream_cache (
            cache_key TEXT PRIMARY KEY,
            stream_url TEXT,
            title TEXT,
            created_at REAL
        )
    """)
    if not DATABASE_URL:
        sc.execute("""
            CREATE TABLE IF NOT EXISTS lyrics (
                query TEXT PRIMARY KEY,
                lrc_text TEXT
            )
        """)
        sc.execute("""
            CREATE TABLE IF NOT EXISTS library (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_email TEXT,
                track_id TEXT,
                title TEXT,
                artist TEXT,
                album TEXT DEFAULT 'Single',
                playlist_name TEXT DEFAULT 'Liked Songs',
                UNIQUE(user_email, track_id, playlist_name)
            )
        """)
    s_conn.commit()
    s_conn.close()

    if DATABASE_URL:
        p_conn = get_pg_conn()
        pc = p_conn.cursor()
        pc.execute("""
            CREATE TABLE IF NOT EXISTS lyrics (
                query TEXT PRIMARY KEY,
                lrc_text TEXT
            )
        """)
        pc.execute("""
            CREATE TABLE IF NOT EXISTS library (
                id SERIAL PRIMARY KEY,
                user_email TEXT,
                track_id TEXT,
                title TEXT,
                artist TEXT,
                album TEXT DEFAULT 'Single',
                playlist_name TEXT DEFAULT 'Liked Songs',
                UNIQUE(user_email, track_id, playlist_name)
            )
        """)
        p_conn.commit()
        pc.close()
        p_conn.close()


init_db()


def get_cached_stream(key: str):
    now = time.time()
    entry = STREAM_CACHE.get(key)
    if entry and (now - entry[0]) < CACHE_TTL and entry[1].get("stream_url"):
        return entry[1]

    conn = get_sqlite_conn()
    c = conn.cursor()
    c.execute("SELECT stream_url, title, created_at FROM stream_cache WHERE cache_key = ?", (key,))
    row = c.fetchone()
    conn.close()
    if row and row[0] and (now - row[2]) < CACHE_TTL:
        data = {"stream_url": row[0], "title": row[1]}
        STREAM_CACHE[key] = (row[2], data)
        return data
    return None


def set_cached_stream(key: str, data: dict):
    if not data.get("stream_url"):
        return
    now = time.time()
    STREAM_CACHE[key] = (now, data)
    conn = get_sqlite_conn()
    c = conn.cursor()
    c.execute(
        "INSERT OR REPLACE INTO stream_cache (cache_key, stream_url, title, created_at) VALUES (?, ?, ?, ?)",
        (key, data.get("stream_url"), data.get("title"), now),
    )
    conn.commit()
    conn.close()


def get_current_user(request: Request) -> str:
    user = request.session.get("user")
    return user["email"] if user else "guest@local"


@app.post("/api/audio/state")
async def update_audio_state(request: Request):
    data = await request.json()
    user_email = get_current_user(request)
    PLAYBACK_SESSIONS[user_email] = {
        "playing": bool(data.get("playing", False)),
        "reason": data.get("reason", ""),
        "updated_at": time.time(),
    }
    return {"status": "ok", "state": PLAYBACK_SESSIONS[user_email]}


# --- 3. GOOGLE AUTH ROUTES ---
@app.get("/auth/login")
async def login(request: Request):
    if not os.getenv("GOOGLE_CLIENT_ID"):
        raise HTTPException(status_code=400, detail="Google Client ID not configured in .env")
    redirect_uri = request.url_for("auth_callback")
    return await oauth.google.authorize_redirect(request, redirect_uri)


@app.get("/auth/callback")
async def auth_callback(request: Request):
    token = await oauth.google.authorize_access_token(request)
    user = token.get("userinfo")
    if user:
        request.session["user"] = {
            "email": user["email"],
            "name": user.get("name"),
        }
    return RedirectResponse(url="/")


@app.get("/auth/logout")
async def logout(request: Request):
    request.session.clear()
    return RedirectResponse(url="/")


@app.get("/api/me")
def get_me(request: Request):
    return {"user": request.session.get("user")}


# --- 4. FREE SPOTIFY PUBLIC PLAYLIST LINK IMPORTER ---
@app.post("/api/spotify/import-url")
async def import_spotify_url(request: Request):
    body = await request.json()
    playlist_url = body.get("url", "").strip()
    custom_name = body.get("name", "").strip()
    user_email = get_current_user(request)

    match = re.search(r"playlist/([a-zA-Z0-9]+)", playlist_url)
    if not match:
        raise HTTPException(status_code=400, detail="Invalid Spotify playlist URL.")

    playlist_id = match.group(1)
    embed_url = f"https://open.spotify.com/embed/playlist/{playlist_id}"
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

    async with httpx.AsyncClient(follow_redirects=True) as client:
        res = await client.get(embed_url, headers=headers)
        if res.status_code != 200:
            raise HTTPException(status_code=400, detail="Could not load playlist. Make sure it is set to Public in Spotify.")

    script_match = re.search(r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', res.text)
    if not script_match:
        raise HTTPException(status_code=500, detail="Could not parse playlist tracks.")

    data = json.loads(script_match.group(1))
    try:
        entity = data["props"]["pageProps"]["state"]["data"]["entity"]
        pl_title = custom_name or entity.get("title") or "Spotify Playlist"
        track_list = entity.get("trackList", [])
    except KeyError:
        raise HTTPException(status_code=500, detail="Unexpected Spotify page structure.")

    imported_tracks = []
    for idx, t in enumerate(track_list):
        title = t.get("title")
        artist = t.get("subtitle", "Unknown Artist")
        uri = t.get("uri", f"track_{idx}")
        if title:
            track_id = f"sp_{uri.split(':')[-1]}"
            imported_tracks.append((user_email, track_id, title, artist, pl_title, pl_title))

    if not imported_tracks:
        raise HTTPException(status_code=400, detail="No tracks found in this playlist.")

    if DATABASE_URL:
        conn = get_pg_conn()
        c = conn.cursor()
        c.executemany("""
            INSERT INTO library (user_email, track_id, title, artist, album, playlist_name)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (user_email, track_id, playlist_name)
            DO UPDATE SET title = EXCLUDED.title, artist = EXCLUDED.artist, album = EXCLUDED.album
        """, imported_tracks)
        conn.commit()
        c.close()
        conn.close()
    else:
        conn = get_sqlite_conn()
        c = conn.cursor()
        c.executemany("""
            INSERT OR REPLACE INTO library (user_email, track_id, title, artist, album, playlist_name)
            VALUES (?, ?, ?, ?, ?, ?)
        """, imported_tracks)
        conn.commit()
        conn.close()

    return {"status": "imported", "count": len(imported_tracks), "playlist": pl_title}


# --- 5. SONGS-ONLY SEARCH, STREAMING, AUDIO PROXY & BATCH PREFETCH ---
NON_SONG_PATTERN = re.compile(
    r"(?i)\b(reaction|review|tutorial|lesson|karaoke|instrumental\s*cover|piano\s*cover|guitar\s*cover|"
    r"8d\s*audio|slowed\s*\+?\s*reverb|nightcore|full\s*album|1\s*hour|loop|trailer|teaser|interview|podcast|episode)\b"
)


def _clean_song_query(q: str) -> str:
    cleaned = re.sub(r"\(.*?\)|\[.*?\]", " ", q or "")
    cleaned = re.sub(r"[|_]+", " ", cleaned)
    cleaned = re.sub(
        r"(?i)\b(official\s*(music\s*)?video|official\s*audio|lyric\s*video|lyrics|iplulyrics|hd|4k|visualizer|mv|music)\b",
        " ",
        cleaned,
    )
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned


def _pick_stream_url(info: dict | None) -> tuple[str | None, str]:
    if not info:
        return None, "Unknown Title"
    title = info.get("title") or "Unknown Title"
    if info.get("url"):
        return info["url"], title
    formats = info.get("formats") or []
    for f in reversed(formats):
        url = f.get("url")
        if url and f.get("acodec") not in (None, "none") and f.get("vcodec") == "none":
            return url, title
    for f in reversed(formats):
        url = f.get("url")
        if url and f.get("acodec") != "none":
            return url, title
    for f in reversed(formats):
        if f.get("url"):
            return f["url"], title
    return None, title


def _extract_from_piped_or_invidious(video_id: str) -> dict | None:
    if not video_id or video_id.startswith("sp_"):
        return None
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    with httpx.Client(timeout=4.0, follow_redirects=True, headers=headers) as client:
        for base in PIPED_INSTANCES:
            try:
                res = client.get(f"{base}/streams/{video_id}")
                if res.status_code != 200:
                    continue
                data = res.json()
                audio_streams = data.get("audioStreams") or []
                if audio_streams:
                    audio_streams.sort(key=lambda s: s.get("bitrate", 0), reverse=True)
                    url = audio_streams[0].get("url")
                    if url:
                        return {"stream_url": url, "title": data.get("title") or "Unknown Title"}
            except Exception:
                continue

        for base in INVIDIOUS_INSTANCES:
            try:
                res = client.get(f"{base}/api/v1/videos/{video_id}")
                if res.status_code != 200:
                    continue
                data = res.json()
                adaptive = data.get("adaptiveFormats") or []
                audio_only = [f for f in adaptive if str(f.get("type", "")).startswith("audio/") and f.get("url")]
                if audio_only:
                    audio_only.sort(key=lambda s: int(s.get("bitrate", 0) or 0), reverse=True)
                    return {"stream_url": audio_only[0]["url"], "title": data.get("title") or "Unknown Title"}
            except Exception:
                continue
    return None


def _extract_from_saavn(query: str) -> dict | None:
    clean_q = _clean_song_query(query)
    if not clean_q:
        return None
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    with httpx.Client(timeout=4.5, follow_redirects=True, headers=headers) as client:
        for base in SAAVN_INSTANCES:
            try:
                res = client.get(f"{base}/search/songs", params={"query": clean_q, "limit": 1})
                if res.status_code != 200:
                    continue
                payload = res.json()
                data_obj = payload.get("data")
                results = data_obj.get("results") if isinstance(data_obj, dict) else payload.get("results")
                if not results:
                    continue
                song = results[0]
                downloads = song.get("downloadUrl") or []
                if isinstance(downloads, list) and downloads:
                    for item in reversed(downloads):
                        url = item.get("url") or item.get("link") if isinstance(item, dict) else None
                        if url:
                            return {"stream_url": url, "title": song.get("name") or clean_q}
            except Exception:
                continue
    return None


def _extract_from_ydl(target: str) -> dict | None:
    cookie_opts = {"cookiefile": COOKIE_FILE} if COOKIE_FILE and os.path.exists(COOKIE_FILE) else {}
    no_cookie_base = {k: v for k, v in BASE_YDL_OPTS.items() if k != "cookiefile"}

    attempts = [
        {**BASE_YDL_OPTS, **cookie_opts, "extractor_args": {"youtube": {"player_client": ["tv_embedded"]}}},
        {**no_cookie_base, "extractor_args": {"youtube": {"player_client": ["android_vr"]}}},
    ]

    for opts in attempts:
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(target, download=False)
                if info and "entries" in info:
                    entries = [e for e in (info.get("entries") or []) if e]
                    if not entries:
                        continue
                    info = entries[0]
                stream_url, title = _pick_stream_url(info)
                if stream_url:
                    return {"stream_url": stream_url, "title": title}
        except Exception:
            continue
    return None


def _extract_stream_sync(track_id: str, q: str) -> dict | None:
    if not track_id or track_id == "undefined":
        return None

    clean_q = _clean_song_query(q)
    cache_key = f"{track_id}:{clean_q.lower()}"
    cached = get_cached_stream(cache_key)
    if cached:
        return cached

    resolved_id = track_id
    if track_id.startswith("sp_") and clean_q and ytmusic:
        try:
            ytm_hits = ytmusic.search(clean_q, filter="songs", limit=1)
            if ytm_hits and ytm_hits[0].get("videoId"):
                resolved_id = ytm_hits[0]["videoId"]
        except Exception:
            pass

    result = None
    if clean_q:
        result = _extract_from_saavn(clean_q)

    if not result and not resolved_id.startswith("sp_"):
        result = _extract_from_piped_or_invidious(resolved_id)

    if not result and not resolved_id.startswith("sp_"):
        result = _extract_from_ydl(f"https://www.youtube.com/watch?v={resolved_id}")

    if not result and clean_q:
        result = _extract_from_ydl(f"ytsearch1:{clean_q}")

    if result and result.get("stream_url"):
        set_cached_stream(cache_key, result)
        return result
    return None


@app.get("/api/search")
async def search_songs(q: str):
    if not q or not q.strip():
        return {"results": []}

    query = q.strip()

    def _search():
        if ytmusic:
            try:
                songs = ytmusic.search(query, filter="songs", limit=12)
                results = []
                seen_ids = set()
                for item in songs or []:
                    vid = item.get("videoId")
                    if not vid or vid in seen_ids:
                        continue
                    seen_ids.add(vid)
                    artists = ", ".join(a.get("name", "") for a in item.get("artists", []) if a.get("name"))
                    album_obj = item.get("album")
                    album_name = album_obj.get("name") if isinstance(album_obj, dict) else "Single"
                    results.append({
                        "id": vid,
                        "title": item.get("title", "Unknown Title"),
                        "artist": artists or "Unknown Artist",
                        "album": album_name or "Single",
                    })
                if results:
                    return {"results": results}
            except Exception as e:
                print(f"ytmusic search error: {e}")

        for search_expr in (f"ytsearch15:{query} Topic", f"ytsearch15:{query}"):
            try:
                with yt_dlp.YoutubeDL(YDL_SEARCH_OPTS) as ydl:
                    info = ydl.extract_info(search_expr, download=False)
                    entries = (info or {}).get("entries") or []
                    results = []
                    seen_ids = set()
                    for entry in entries:
                        if not entry:
                            continue
                        vid = entry.get("id")
                        if not vid or vid in seen_ids:
                            continue
                        seen_ids.add(vid)
                        title = entry.get("title") or ""
                        uploader = entry.get("uploader") or entry.get("channel") or ""
                        duration = entry.get("duration") or 0

                        if duration and (duration > 600 or duration < 45):
                            continue
                        if NON_SONG_PATTERN.search(title):
                            continue

                        is_topic = "- Topic" in uploader
                        clean_artist = re.sub(r"\s*-\s*Topic$", "", uploader, flags=re.IGNORECASE) or "Unknown Artist"
                        results.append({
                            "id": vid,
                            "title": title,
                            "artist": clean_artist,
                            "album": "Single",
                            "_score": 0 if is_topic else 1,
                        })

                    results.sort(key=lambda r: r["_score"])
                    for r in results:
                        r.pop("_score", None)
                    if results:
                        return {"results": results[:10]}
            except Exception as e:
                print(f"yt_dlp search error ({search_expr}): {e}")

        return {"results": []}

    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(EXECUTOR, _search)


@app.get("/api/stream/{track_id}")
async def get_audio_stream(track_id: str, q: str = ""):
    if not track_id or track_id == "undefined":
        raise HTTPException(status_code=400, detail="Invalid track_id")
    loop = asyncio.get_running_loop()
    data = await loop.run_in_executor(EXECUTOR, _extract_stream_sync, track_id, q)
    if not data or not data.get("stream_url"):
        return JSONResponse(
            status_code=503,
            content={"detail": "Audio stream temporarily unavailable on cloud server."},
        )
    proxy_url = f"/api/proxy-audio/{track_id}?q={quote(q)}"
    return {"stream_url": proxy_url, "title": data.get("title")}


@app.get("/api/proxy-audio/{track_id}")
async def proxy_audio(track_id: str, request: Request, q: str = ""):
    if not track_id or track_id == "undefined":
        raise HTTPException(status_code=400, detail="Invalid track_id")

    loop = asyncio.get_running_loop()
    data = await loop.run_in_executor(EXECUTOR, _extract_stream_sync, track_id, q)
    raw_url = data.get("stream_url") if data else None
    if not raw_url:
        raise HTTPException(status_code=503, detail="Stream URL unavailable")

    req_headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/126.0.0.0 Safari/537.36"
        ),
    }
    if "range" in request.headers:
        req_headers["Range"] = request.headers["range"]

    client = httpx.AsyncClient(follow_redirects=True, timeout=30.0)
    try:
        upstream_req = client.build_request("GET", raw_url, headers=req_headers)
        upstream_res = await client.send(upstream_req, stream=True)
    except Exception as e:
        await client.aclose()
        raise HTTPException(status_code=502, detail=f"Upstream audio error: {e}")

    forward_headers = {}
    for h in ("content-type", "content-length", "content-range", "accept-ranges"):
        if h in upstream_res.headers:
            forward_headers[h] = upstream_res.headers[h]

    async def stream_generator():
        try:
            async for chunk in upstream_res.aiter_bytes(chunk_size=65536):
                yield chunk
        finally:
            await upstream_res.aclose()
            await client.aclose()

    return StreamingResponse(
        stream_generator(),
        status_code=upstream_res.status_code,
        headers=forward_headers,
    )


@app.post("/api/prefetch")
async def prefetch_tracks(request: Request):
    body = await request.json()
    tracks = body.get("tracks", [])[:3]
    loop = asyncio.get_running_loop()

    tasks = []
    for t in tracks:
        tid = t.get("track_id") or t.get("id")
        q = f"{t.get('title', '')} {t.get('artist', '')}".strip()
        if tid and tid != "undefined":
            tasks.append(loop.run_in_executor(EXECUTOR, _extract_stream_sync, tid, q))

    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    return {"status": "prefetched", "count": len(tasks)}


# --- 6. LIBRARY, LIKES & 3-TIER LYRICS (SPOTIFY -> GENIUS -> OPEN) ---
@app.get("/api/library")
def get_library(request: Request):
    user_email = get_current_user(request)
    if DATABASE_URL:
        conn = get_pg_conn()
        c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute("SELECT * FROM library WHERE user_email = %s ORDER BY id ASC", (user_email,))
        tracks = [dict(row) for row in c.fetchall()]
        c.close()
        conn.close()
    else:
        conn = get_sqlite_conn()
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        c.execute("SELECT * FROM library WHERE user_email = ? ORDER BY id ASC", (user_email,))
        tracks = [dict(row) for row in c.fetchall()]
        conn.close()
    return {"tracks": tracks}


@app.post("/api/sync/like")
async def like_track(request: Request):
    data = await request.json()
    user_email = get_current_user(request)
    track_id = data.get("track_id") or data.get("id")
    title = data["title"]
    artist = data.get("artist", "Unknown Artist")
    album = data.get("album", "Single")
    playlist_name = data.get("playlist_name", "Liked Songs")

    if DATABASE_URL:
        conn = get_pg_conn()
        c = conn.cursor()
        c.execute("""
            INSERT INTO library (user_email, track_id, title, artist, album, playlist_name)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (user_email, track_id, playlist_name) DO NOTHING
        """, (user_email, track_id, title, artist, album, playlist_name))
        conn.commit()
        c.close()
        conn.close()
    else:
        conn = get_sqlite_conn()
        c = conn.cursor()
        c.execute("""
            INSERT OR IGNORE INTO library (user_email, track_id, title, artist, album, playlist_name)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (user_email, track_id, title, artist, album, playlist_name))
        conn.commit()
        conn.close()

    return {"status": "liked"}


@app.delete("/api/library/remove/{track_id}")
def remove_from_library(track_id: str, request: Request):
    user_email = get_current_user(request)
    if DATABASE_URL:
        conn = get_pg_conn()
        c = conn.cursor()
        c.execute("DELETE FROM library WHERE user_email = %s AND track_id = %s", (user_email, track_id))
        conn.commit()
        c.close()
        conn.close()
    else:
        conn = get_sqlite_conn()
        c = conn.cursor()
        c.execute("DELETE FROM library WHERE user_email = ? AND track_id = ?", (user_email, track_id))
        conn.commit()
        conn.close()
    return {"status": "removed"}


def clean_query_for_lyrics(title: str, artist: str) -> str:
    clean_t = re.sub(r"\(.*?\)|\[.*?\]", "", title)
    clean_t = re.sub(r"(?i)(official\s*(music\s*)?video|official\s*audio|lyric\s*video|lyrics|hd|4k|visualizer|mv)", "", clean_t)
    clean_t = re.sub(r"\s+", " ", clean_t).strip()

    clean_a = re.sub(r"(?i)(\s*-\s*topic|vevo|official)", "", artist).strip()
    if clean_a and clean_a.lower() not in clean_t.lower():
        return f"{clean_t} {clean_a}".strip()
    return clean_t


def fetch_spotify_lyrics(query: str) -> str | None:
    sp_dc = os.getenv("SPOTIFY_SP_DC", "").strip()
    if not sp_dc:
        return None
    try:
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "app-platform": "WebPlayer",
            "Cookie": f"sp_dc={sp_dc}",
        }
        with httpx.Client(timeout=5.0) as client:
            token_res = client.get(
                "https://open.spotify.com/get_access_token?reason=transport&productType=web_player",
                headers=headers,
            )
            access_token = token_res.json().get("accessToken")
            if not access_token:
                return None

            auth_headers = {**headers, "Authorization": f"Bearer {access_token}"}

            search_res = client.get(
                "https://api.spotify.com/v1/search",
                params={"q": query, "type": "track", "limit": 1},
                headers=auth_headers,
            )
            items = search_res.json().get("tracks", {}).get("items", [])
            if not items:
                return None
            track_id = items[0]["id"]

            lyr_res = client.get(
                f"https://spclient.wg.spotify.com/color-lyrics/v2/track/{track_id}",
                params={"format": "json", "vocalRemoval": "false"},
                headers=auth_headers,
            )
            if lyr_res.status_code != 200:
                return None

            lyrics_obj = lyr_res.json().get("lyrics", {})
            lines = lyrics_obj.get("lines", [])
            sync_type = lyrics_obj.get("syncType", "")
            lrc_lines = []

            for line in lines:
                words = line.get("words", "").strip()
                if not words:
                    continue
                if sync_type == "LINE_SYNCED" and "startTimeMs" in line:
                    ms_total = int(line["startTimeMs"])
                    mins = ms_total // 60000
                    secs = (ms_total % 60000) // 1000
                    centis = (ms_total % 1000) // 10
                    lrc_lines.append(f"[{mins:02d}:{secs:02d}.{centis:02d}] {words}")
                else:
                    lrc_lines.append(words)

            return "\n".join(lrc_lines) if lrc_lines else None
    except Exception:
        return None


def _read_cached_lyrics(q_key: str) -> str | None:
    if DATABASE_URL:
        conn = get_pg_conn()
        c = conn.cursor()
        c.execute("SELECT lrc_text FROM lyrics WHERE query = %s", (q_key,))
        row = c.fetchone()
        c.close()
        conn.close()
    else:
        conn = get_sqlite_conn()
        c = conn.cursor()
        c.execute("SELECT lrc_text FROM lyrics WHERE query = ?", (q_key,))
        row = c.fetchone()
        conn.close()

    if row and "Lyrics not found" not in row[0]:
        return row[0]
    return None


def _write_cached_lyrics(q_key: str, lrc: str):
    if DATABASE_URL:
        conn = get_pg_conn()
        c = conn.cursor()
        c.execute("""
            INSERT INTO lyrics (query, lrc_text)
            VALUES (%s, %s)
            ON CONFLICT (query) DO UPDATE SET lrc_text = EXCLUDED.lrc_text
        """, (q_key, lrc))
        conn.commit()
        c.close()
        conn.close()
    else:
        conn = get_sqlite_conn()
        c = conn.cursor()
        c.execute("INSERT OR REPLACE INTO lyrics (query, lrc_text) VALUES (?, ?)", (q_key, lrc))
        conn.commit()
        conn.close()


def _fetch_lyrics_sync(cleaned: str, refresh: bool) -> str:
    q_key = cleaned.lower()
    try:
        if not refresh:
            cached = _read_cached_lyrics(q_key)
            if cached:
                return cached

        lrc = fetch_spotify_lyrics(cleaned)
        if not lrc:
            lrc = syncedlyrics.search(cleaned, providers=["Musixmatch"])
        if not lrc:
            lrc = syncedlyrics.search(cleaned, providers=["Genius"])
        if not lrc:
            lrc = syncedlyrics.search(cleaned, providers=["Lrclib", "NetEase", "Megalobiz"])
        if not lrc:
            lrc = "[00:00.00] Lyrics not found for this track."

        _write_cached_lyrics(q_key, lrc)
        return lrc
    except Exception as e:
        return f"[00:00.00] Error: {str(e)}"


@app.get("/api/lyrics")
async def get_lyrics(title: str = "", artist: str = "", track: str = "", refresh: bool = False):
    cleaned = clean_query_for_lyrics(title or track, artist)
    loop = asyncio.get_running_loop()
    lrc = await loop.run_in_executor(EXECUTOR, _fetch_lyrics_sync, cleaned, refresh)
    return {"lyrics": lrc}


@app.get("/undefined")
def ignore_undefined():
    return JSONResponse(status_code=404, content={"detail": "Not found"})


app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/")
def read_root():
    return FileResponse(
        "static/index.html",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate"},
    )