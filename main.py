import os
import re
import time
import json
import base64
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

# --- PURE-PYTHON DES ECB DECRYPTION FOR JIOSAAVN CDN LINKS (NO EXTERNAL PACKAGES) ---
_IP = [
    58, 50, 42, 34, 26, 18, 10, 2, 60, 52, 44, 36, 28, 20, 12, 4,
    62, 54, 46, 38, 30, 22, 14, 6, 64, 56, 48, 40, 32, 24, 16, 8,
    57, 49, 41, 33, 25, 17, 9, 1, 59, 51, 43, 35, 27, 19, 11, 3,
    61, 53, 45, 37, 29, 21, 13, 5, 63, 55, 47, 39, 31, 23, 15, 7,
]
_FP = [
    40, 8, 48, 16, 56, 24, 64, 32, 39, 7, 47, 15, 55, 23, 63, 31,
    38, 6, 46, 14, 54, 22, 62, 30, 37, 5, 45, 13, 53, 21, 61, 29,
    36, 4, 44, 12, 52, 20, 60, 28, 35, 3, 43, 11, 51, 19, 59, 27,
    34, 2, 42, 10, 50, 18, 58, 26, 33, 1, 41, 9, 49, 17, 57, 25,
]
_E = [
    32, 1, 2, 3, 4, 5, 4, 5, 6, 7, 8, 9,
    8, 9, 10, 11, 12, 13, 12, 13, 14, 15, 16, 17,
    16, 17, 18, 19, 20, 21, 20, 21, 22, 23, 24, 25,
    24, 25, 26, 27, 28, 29, 28, 29, 30, 31, 32, 1,
]
_P = [
    16, 7, 20, 21, 29, 12, 28, 17, 1, 15, 23, 26, 5, 18, 31, 10,
    2, 8, 24, 14, 32, 27, 3, 9, 19, 13, 30, 6, 22, 11, 4, 25,
]
_PC1 = [
    57, 49, 41, 33, 25, 17, 9, 1, 58, 50, 42, 34, 26, 18,
    10, 2, 59, 51, 43, 35, 27, 19, 11, 3, 60, 52, 44, 36,
    63, 55, 47, 39, 31, 23, 15, 7, 62, 54, 46, 38, 30, 22,
    14, 6, 61, 53, 45, 37, 29, 21, 13, 5, 28, 20, 12, 4,
]
_PC2 = [
    14, 17, 11, 24, 1, 5, 3, 28, 15, 6, 21, 10,
    23, 19, 12, 4, 26, 8, 16, 7, 27, 20, 13, 2,
    41, 52, 31, 37, 47, 55, 30, 40, 51, 45, 33, 48,
    44, 49, 39, 56, 34, 53, 46, 42, 50, 36, 29, 32,
]
_SHIFTS = [1, 1, 2, 2, 2, 2, 2, 2, 1, 2, 2, 2, 2, 2, 2, 1]
_SBOX = [
    [
        [14, 4, 13, 1, 2, 15, 11, 8, 3, 10, 6, 12, 5, 9, 0, 7],
        [0, 15, 7, 4, 14, 2, 13, 1, 10, 6, 12, 11, 9, 5, 3, 8],
        [4, 1, 14, 8, 13, 6, 2, 11, 15, 12, 9, 7, 3, 10, 5, 0],
        [15, 12, 8, 2, 4, 9, 1, 7, 5, 11, 3, 14, 10, 0, 6, 13],
    ],
    [
        [15, 1, 8, 14, 6, 11, 3, 4, 9, 7, 2, 13, 12, 0, 5, 10],
        [3, 13, 4, 7, 15, 2, 8, 14, 12, 0, 1, 10, 6, 9, 11, 5],
        [0, 14, 7, 11, 10, 4, 13, 1, 5, 8, 12, 6, 9, 3, 2, 15],
        [13, 8, 10, 1, 3, 15, 4, 2, 11, 6, 7, 12, 0, 5, 14, 9],
    ],
    [
        [10, 0, 9, 14, 6, 3, 15, 5, 1, 13, 12, 7, 11, 4, 2, 8],
        [13, 7, 0, 9, 3, 4, 6, 10, 2, 8, 5, 14, 12, 11, 15, 1],
        [13, 6, 4, 9, 8, 15, 3, 0, 11, 1, 2, 12, 5, 10, 14, 7],
        [1, 10, 13, 0, 6, 9, 8, 7, 4, 15, 14, 3, 11, 5, 2, 12],
    ],
    [
        [7, 13, 14, 3, 0, 6, 9, 10, 1, 2, 8, 5, 11, 12, 4, 15],
        [13, 8, 11, 5, 6, 15, 0, 3, 4, 7, 2, 12, 1, 10, 14, 9],
        [10, 6, 9, 0, 12, 11, 7, 13, 15, 1, 3, 14, 5, 2, 8, 4],
        [3, 15, 0, 6, 10, 1, 13, 8, 9, 4, 5, 11, 12, 7, 2, 14],
    ],
    [
        [2, 12, 4, 1, 7, 10, 11, 6, 8, 5, 3, 15, 13, 0, 14, 9],
        [14, 11, 2, 12, 4, 7, 13, 1, 5, 0, 15, 10, 3, 9, 8, 6],
        [4, 2, 1, 11, 10, 13, 7, 8, 15, 9, 12, 5, 6, 3, 0, 14],
        [11, 8, 12, 7, 1, 14, 2, 13, 6, 15, 0, 9, 10, 4, 5, 3],
    ],
    [
        [12, 1, 10, 15, 9, 2, 6, 8, 0, 13, 3, 4, 14, 7, 5, 11],
        [10, 15, 4, 2, 7, 12, 9, 5, 6, 1, 13, 14, 0, 11, 3, 8],
        [9, 14, 15, 5, 2, 8, 12, 3, 7, 0, 4, 10, 1, 13, 11, 6],
        [4, 3, 2, 12, 9, 5, 15, 10, 11, 14, 1, 7, 6, 0, 8, 13],
    ],
    [
        [4, 11, 2, 14, 15, 0, 8, 13, 3, 12, 9, 7, 5, 10, 6, 1],
        [13, 0, 11, 7, 4, 9, 1, 10, 14, 3, 5, 12, 2, 15, 8, 6],
        [1, 4, 11, 13, 12, 3, 7, 14, 10, 15, 6, 8, 0, 5, 9, 2],
        [6, 11, 13, 8, 1, 4, 10, 7, 9, 5, 0, 15, 14, 2, 3, 12],
    ],
    [
        [13, 2, 8, 4, 6, 15, 11, 1, 10, 9, 3, 14, 5, 0, 12, 7],
        [1, 15, 13, 8, 10, 3, 7, 4, 12, 5, 6, 11, 0, 14, 9, 2],
        [7, 11, 4, 1, 9, 12, 14, 2, 0, 6, 10, 13, 15, 3, 5, 8],
        [2, 1, 14, 7, 4, 10, 8, 13, 15, 12, 9, 0, 3, 5, 6, 11],
    ],
]


def _permute(bits: list[int], table: list[int]) -> list[int]:
    return [bits[i - 1] for i in table]


def _bytes_to_bits(data: bytes) -> list[int]:
    return [(b >> (7 - i)) & 1 for b in data for i in range(8)]


def _bits_to_bytes(bits: list[int]) -> bytes:
    out = bytearray()
    for i in range(0, len(bits), 8):
        val = 0
        for b in bits[i : i + 8]:
            val = (val << 1) | b
        out.append(val)
    return bytes(out)


def _des_round_keys(key: bytes) -> list[list[int]]:
    kbits = _permute(_bytes_to_bits(key), _PC1)
    c, d = kbits[:28], kbits[28:]
    rkeys = []
    for s in _SHIFTS:
        c = c[s:] + c[:s]
        d = d[s:] + d[:s]
        rkeys.append(_permute(c + d, _PC2))
    return rkeys


_SAAVN_RKEYS = _des_round_keys(b"38346591")[::-1]


def _des_decrypt_block(block: bytes) -> bytes:
    bits = _permute(_bytes_to_bits(block), _IP)
    left, right = bits[:32], bits[32:]
    for rk in _SAAVN_RKEYS:
        exp = _permute(right, _E)
        xored = [exp[i] ^ rk[i] for i in range(48)]
        s_out = []
        for idx in range(8):
            chunk = xored[idx * 6 : (idx + 1) * 6]
            row = (chunk[0] << 1) | chunk[5]
            col = (chunk[1] << 3) | (chunk[2] << 2) | (chunk[3] << 1) | chunk[4]
            val = _SBOX[idx][row][col]
            s_out.extend([(val >> (3 - b)) & 1 for b in range(4)])
        f_out = _permute(s_out, _P)
        left, right = right, [left[i] ^ f_out[i] for i in range(32)]
    return _bits_to_bytes(_permute(right + left, _FP))


def _decrypt_saavn_url(enc_url: str) -> str:
    raw = base64.b64decode(enc_url.strip())
    dec = b"".join(_des_decrypt_block(raw[i : i + 8]) for i in range(0, len(raw), 8))
    pad = dec[-1]
    if 1 <= pad <= 8:
        dec = dec[:-pad]
    url = dec.decode("utf-8", errors="ignore").strip()
    return url.replace("_96.mp4", "_320.mp4").replace("_160.mp4", "_320.mp4")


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


# --- 5. EXACT SONG SEARCH & STREAMING (JIOSAAVN OFFICIAL CATALOG + AUDIUS FALLBACK) ---
def _clean_query(q: str) -> str:
    cleaned = re.sub(r"\(.*?\)|\[.*?\]", " ", q or "")
    cleaned = re.sub(r"[|_]+", " ", cleaned)
    cleaned = re.sub(
        r"(?i)\b(official\s*(music\s*)?video|official\s*audio|lyric\s*video|lyrics|hd|4k|visualizer|mv|music)\b",
        " ",
        cleaned,
    )
    return re.sub(r"\s+", " ", cleaned).strip()


def _unescape_html(text: str) -> str:
    return (
        (text or "")
        .replace("&quot;", '"')
        .replace("&amp;", "&")
        .replace("&#039;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
    )


def _search_jiosaavn(query: str, limit: int = 10) -> list[dict]:
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json",
    }
    try:
        with httpx.Client(timeout=6.0, follow_redirects=True, headers=headers) as client:
            res = client.get(
                "https://www.jiosaavn.com/api.php",
                params={
                    "__call": "search.getResults",
                    "_format": "json",
                    "_marker": "0",
                    "api_version": "4",
                    "ctx": "web6dot0",
                    "n": limit,
                    "p": "1",
                    "q": query,
                },
            )
            if res.status_code != 200:
                return []
            results = res.json().get("results") or []
            out = []
            for song in results:
                sid = song.get("id")
                more = song.get("more_info") or {}
                enc_url = more.get("encrypted_media_url") or song.get("encrypted_media_url")
                if not sid or not enc_url:
                    continue
                stream_url = _decrypt_saavn_url(enc_url)
                if not stream_url.startswith("http"):
                    continue

                artist_map = more.get("artistMap") or {}
                primary = artist_map.get("primary_artists") or artist_map.get("artists") or []
                artists = ", ".join(
                    _unescape_html(a.get("name", "")) for a in primary if isinstance(a, dict) and a.get("name")
                )
                if not artists:
                    artists = _unescape_html(song.get("subtitle") or "Unknown Artist")

                title = _unescape_html(song.get("title") or song.get("song") or "Unknown Title")
                album = _unescape_html(more.get("album") or song.get("album") or "Single")

                out.append({
                    "id": f"js_{sid}",
                    "title": title,
                    "artist": artists,
                    "album": album,
                    "_stream_url": stream_url,
                })
            return out
    except Exception as e:
        print(f"JioSaavn search error: {e}")
        return []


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


def _search_audius(query: str, limit: int = 6) -> list[dict]:
    headers = {"User-Agent": "AeroWave/1.0", "Accept": "application/json"}
    with httpx.Client(timeout=5.0, follow_redirects=True, headers=headers) as client:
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
                        "album": t.get("genre") or "Single",
                        "_stream_url": f"{host}/v1/tracks/{tid}/stream?app_name=AeroWave",
                    })
                if out:
                    return out
            except Exception:
                continue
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

    if track_id.startswith("js_"):
        raw_sid = track_id[3:]
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
            ),
            "Accept": "application/json",
        }
        try:
            with httpx.Client(timeout=6.0, follow_redirects=True, headers=headers) as client:
                res = client.get(
                    "https://www.jiosaavn.com/api.php",
                    params={
                        "__call": "song.getDetails",
                        "_format": "json",
                        "_marker": "0",
                        "api_version": "4",
                        "ctx": "web6dot0",
                        "pids": raw_sid,
                    },
                )
                if res.status_code == 200:
                    payload = res.json()
                    songs = payload.get("songs") or ([payload[raw_sid]] if raw_sid in payload else [])
                    if songs:
                        song = songs[0]
                        more = song.get("more_info") or {}
                        enc_url = more.get("encrypted_media_url") or song.get("encrypted_media_url")
                        if enc_url:
                            stream_url = _decrypt_saavn_url(enc_url)
                            if stream_url.startswith("http"):
                                result = {
                                    "stream_url": stream_url,
                                    "title": _unescape_html(song.get("title") or clean_q),
                                }
        except Exception:
            pass

    elif track_id.startswith("aud_"):
        raw_tid = track_id[4:]
        with httpx.Client(timeout=5.0, follow_redirects=True) as client:
            for host in _get_audius_hosts(client):
                result = {
                    "stream_url": f"{host}/v1/tracks/{raw_tid}/stream?app_name=AeroWave",
                    "title": clean_q or track_id,
                }
                break

    if not result and clean_q:
        js_hits = _search_jiosaavn(clean_q, limit=2)
        if js_hits:
            result = {"stream_url": js_hits[0]["_stream_url"], "title": js_hits[0]["title"]}

    if not result and clean_q:
        aud_hits = _search_audius(clean_q, limit=2)
        if aud_hits:
            result = {"stream_url": aud_hits[0]["_stream_url"], "title": aud_hits[0]["title"]}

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

        js_results = _search_jiosaavn(query, limit=10)
        for item in js_results:
            tid = item["id"]
            if tid in seen_ids:
                continue
            seen_ids.add(tid)
            set_cached_stream(f"{tid}:{_clean_query(item['title'] + ' ' + item['artist']).lower()}", {
                "stream_url": item["_stream_url"],
                "title": item["title"],
            })
            combined.append({k: v for k, v in item.items() if not k.startswith("_")})

        if len(combined) < 8:
            for item in _search_audius(query, limit=6):
                tid = item["id"]
                if tid in seen_ids:
                    continue
                seen_ids.add(tid)
                set_cached_stream(f"{tid}:{_clean_query(item['title'] + ' ' + item['artist']).lower()}", {
                    "stream_url": item["_stream_url"],
                    "title": item["title"],
                })
                combined.append({k: v for k, v in item.items() if not k.startswith("_")})

        return {"results": combined[:12]}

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

    req_headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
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