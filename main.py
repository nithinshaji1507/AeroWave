import os
import re
import time
import json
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
import syncedlyrics

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")
JAMENDO_CLIENT_ID = os.getenv("JAMENDO_CLIENT_ID", "").strip()

app = FastAPI()
app.add_middleware(SessionMiddleware, secret_key=os.getenv("SECRET_KEY", "dev-secret-key"))

EXECUTOR = ThreadPoolExecutor(max_workers=6)

# --- IN-MEMORY + SQLITE PERSISTENT STREAM CACHE (TTL: 4 Hours) ---
STREAM_CACHE: dict[str, tuple[float, dict]] = {}
CACHE_TTL = 14400
PLAYBACK_SESSIONS: dict[str, dict] = {}

DEFAULT_AUDIUS_HOSTS = [
    "https://discoveryprovider.audius.co",
    "https://discoveryprovider2.audius.co",
    "https://discoveryprovider3.audius.co",
]
_CACHED_AUDIUS_HOSTS: list[str] = []
_AUDIUS_HOSTS_UPDATED_AT: float = 0.0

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


# --- 4. SPOTIFY PUBLIC PLAYLIST LINK IMPORTER ---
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


# --- 5. OPEN MUSIC PROVIDERS (AUDIUS + INTERNET ARCHIVE + JAMENDO) ---
def _clean_query(q: str) -> str:
    cleaned = re.sub(r"\(.*?\)|\[.*?\]", " ", q or "")
    cleaned = re.sub(r"[|_]+", " ", cleaned)
    cleaned = re.sub(
        r"(?i)\b(official\s*(music\s*)?video|official\s*audio|lyric\s*video|lyrics|hd|4k|visualizer|mv|music)\b",
        " ",
        cleaned,
    )
    return re.sub(r"\s+", " ", cleaned).strip()


def _get_audius_hosts(client: httpx.Client) -> list[str]:
    global _CACHED_AUDIUS_HOSTS, _AUDIUS_HOSTS_UPDATED_AT
    now = time.time()
    if _CACHED_AUDIUS_HOSTS and (now - _AUDIUS_HOSTS_UPDATED_AT) < 1800:
        return _CACHED_AUDIUS_HOSTS
    try:
        res = client.get("https://api.audius.co")
        if res.status_code == 200:
            hosts = [h.rstrip("/") for h in (res.json().get("data") or []) if isinstance(h, str) and h.startswith("http")]
            if hosts:
                _CACHED_AUDIUS_HOSTS = hosts[:5]
                _AUDIUS_HOSTS_UPDATED_AT = now
                return _CACHED_AUDIUS_HOSTS
    except Exception:
        pass
    _CACHED_AUDIUS_HOSTS = DEFAULT_AUDIUS_HOSTS
    _AUDIUS_HOSTS_UPDATED_AT = now
    return _CACHED_AUDIUS_HOSTS


def _search_audius(query: str, limit: int = 8) -> list[dict]:
    headers = {"User-Agent": "AeroWave/1.0", "Accept": "application/json"}
    with httpx.Client(timeout=6.0, follow_redirects=True, headers=headers) as client:
        for host in _get_audius_hosts(client):
            try:
                res = client.get(f"{host}/v1/tracks/search", params={"query": query, "limit": limit, "app_name": "AeroWave"})
                if res.status_code != 200:
                    continue
                tracks = res.json().get("data") or []
                out = []
                for t in tracks:
                    tid = t.get("id")
                    if not tid or t.get("is_streamable") is False:
                        continue
                    user_obj = t.get("user") or {}
                    artist = user_obj.get("name") or user_obj.get("handle") or "Unknown Artist"
                    out.append({
                        "id": f"aud_{tid}",
                        "title": t.get("title") or "Unknown Title",
                        "artist": artist,
                        "album": t.get("genre") or "Audius",
                        "_stream_url": f"{host}/v1/tracks/{tid}/stream?app_name=AeroWave",
                    })
                if out:
                    return out
            except Exception:
                continue
    return []


def _search_archive(query: str, limit: int = 6) -> list[dict]:
    headers = {"User-Agent": "AeroWave/1.0", "Accept": "application/json"}
    try:
        with httpx.Client(timeout=6.0, follow_redirects=True, headers=headers) as client:
            res = client.get(
                "https://archive.org/advancedsearch.php",
                params={
                    "q": f"({query}) AND mediatype:(audio)",
                    "fl[]": ["identifier", "title", "creator"],
                    "rows": limit,
                    "page": 1,
                    "output": "json",
                },
            )
            if res.status_code != 200:
                return []
            docs = ((res.json().get("response") or {}).get("docs")) or []
            out = []
            for doc in docs:
                ident = doc.get("identifier")
                if not ident:
                    continue
                creator = doc.get("creator")
                if isinstance(creator, list):
                    artist = ", ".join(str(x) for x in creator if x) or "Internet Archive"
                else:
                    artist = str(creator or "Internet Archive")
                out.append({
                    "id": f"ia_{ident}",
                    "title": str(doc.get("title") or ident),
                    "artist": artist,
                    "album": "Internet Archive",
                })
            return out
    except Exception:
        return []


def _resolve_archive_stream(identifier: str) -> str | None:
    headers = {"User-Agent": "AeroWave/1.0", "Accept": "application/json"}
    try:
        with httpx.Client(timeout=6.0, follow_redirects=True, headers=headers) as client:
            res = client.get(f"https://archive.org/metadata/{identifier}/files")
            if res.status_code != 200:
                return None
            files = res.json().get("result") or []
            for ext in (".mp3", ".ogg", ".flac", ".m4a", ".wav"):
                for f in files:
                    name = f.get("name") or ""
                    if name.lower().endswith(ext):
                        return f"https://archive.org/download/{identifier}/{quote(name)}"
    except Exception:
        return None
    return None


def _search_jamendo(query: str, limit: int = 6) -> list[dict]:
    if not JAMENDO_CLIENT_ID:
        return []
    headers = {"User-Agent": "AeroWave/1.0", "Accept": "application/json"}
    try:
        with httpx.Client(timeout=6.0, follow_redirects=True, headers=headers) as client:
            res = client.get(
                "https://api.jamendo.com/v3.0/tracks/",
                params={
                    "client_id": JAMENDO_CLIENT_ID,
                    "format": "json",
                    "limit": limit,
                    "search": query,
                    "audioformat": "mp32",
                },
            )
            if res.status_code != 200:
                return []
            rows = res.json().get("results") or []
            out = []
            for r in rows:
                audio_url = r.get("audio")
                if not audio_url:
                    continue
                out.append({
                    "id": f"jam_{r.get('id')}",
                    "title": r.get("name") or "Unknown Title",
                    "artist": r.get("artist_name") or "Unknown Artist",
                    "album": r.get("album_name") or "Jamendo",
                    "_stream_url": audio_url,
                })
            return out
    except Exception:
        return []


def _extract_stream_sync(track_id: str, q: str) -> dict | None:
    if not track_id or track_id == "undefined":
        return None

    clean_q = _clean_query(q)
    cache_key = f"{track_id}:{clean_q.lower()}"
    cached = get_cached_stream(cache_key)
    if cached:
        return cached

    result = None

    if track_id.startswith("aud_"):
        raw_tid = track_id[4:]
        headers = {"User-Agent": "AeroWave/1.0", "Accept": "application/json"}
        with httpx.Client(timeout=5.0, follow_redirects=True, headers=headers) as client:
            for host in _get_audius_hosts(client):
                stream_url = f"{host}/v1/tracks/{raw_tid}/stream?app_name=AeroWave"
                result = {"stream_url": stream_url, "title": clean_q or track_id}
                break

    elif track_id.startswith("ia_"):
        ident = track_id[3:]
        url = _resolve_archive_stream(ident)
        if url:
            result = {"stream_url": url, "title": clean_q or ident}

    if not result and clean_q:
        aud_hits = _search_audius(clean_q, limit=2)
        if aud_hits and aud_hits[0].get("_stream_url"):
            result = {"stream_url": aud_hits[0]["_stream_url"], "title": aud_hits[0]["title"]}

    if not result and clean_q and JAMENDO_CLIENT_ID:
        jam_hits = _search_jamendo(clean_q, limit=2)
        if jam_hits and jam_hits[0].get("_stream_url"):
            result = {"stream_url": jam_hits[0]["_stream_url"], "title": jam_hits[0]["title"]}

    if not result and clean_q:
        ia_hits = _search_archive(clean_q, limit=2)
        for hit in ia_hits:
            ident = hit["id"][3:]
            url = _resolve_archive_stream(ident)
            if url:
                result = {"stream_url": url, "title": hit["title"]}
                break

    if result and result.get("stream_url"):
        set_cached_stream(cache_key, result)
        return result
    return None


@app.get("/api/search")
async def search_songs(q: str):
    if not q or not q.strip():
        return {"results": []}

    query = _clean_query(q.strip()) or q.strip()

    def _search():
        combined: list[dict] = []
        seen_ids: set[str] = set()

        for provider_fn in (_search_audius, _search_jamendo, _search_archive):
            for item in provider_fn(query, limit=6):
                tid = item.get("id")
                if not tid or tid in seen_ids:
                    continue
                seen_ids.add(tid)
                clean_item = {k: v for k, v in item.items() if not k.startswith("_")}
                combined.append(clean_item)
                if len(combined) >= 12:
                    return {"results": combined}

        return {"results": combined}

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
            content={"detail": "Audio stream temporarily unavailable."},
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

    req_headers = {"User-Agent": "AeroWave/1.0"}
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


# --- 6. LIBRARY, LIKES & LYRICS ---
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

        lrc = syncedlyrics.search(cleaned, providers=["Lrclib", "Musixmatch", "Genius", "NetEase", "Megalobiz"])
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