"""
AI Trading Bot v6 — Memorie Persistenta SQLite
===============================================
Bazat pe v5. Nou in v6:
- Baza de date SQLite (bot_memory.db) inlocuieste toate fisierele JSON volatile
- price_history   → tabel SQL cu index pe ticker+timestamp
- alerts          → tabel SQL persistent, nu se pierde la restart
- monitor_log     → tabel SQL, ultimele 2000 intrari permanente
- notified_sessions → tabel SQL, nu mai retrimite briefinguri dupa restart
- market_state    → stare piete (open/close + pret deschidere sesiune) persistent
- alert_cooldowns → cooldown per ticker+tip, evita spam Telegram
- WAL mode + thread-safe (nu mai exista race conditions intre thread-uri)
- Migrare automata din JSON-urile vechi la primul start
"""

from flask import Flask, request, jsonify, send_from_directory
from flask_cors import CORS
import requests, json, os, time, threading, re, csv, io, sqlite3, secrets
import logging
from werkzeug.security import generate_password_hash, check_password_hash
import shutil
from datetime import datetime, timedelta

from collections import defaultdict

logger = logging.getLogger("server")

# ── Multi-Provider Data Engine v15 ────────────────────────────────────────────
try:
    from data_providers import get_provider_manager, reinit_provider_manager
    _DP_AVAILABLE = True
except ImportError:
    _DP_AVAILABLE = False
    def get_provider_manager(config=None): return None
    def reinit_provider_manager(config): return None

# ── Server Patch v14 (error handlers, GPU, Waitress, screener routes) ─────────
try:
    from server_patch import apply_patch as _apply_server_patch, setup_gpu_memory as _setup_gpu
    _PATCH_OK = True
except ImportError:
    _PATCH_OK = False
    def _setup_gpu(): pass
    def _apply_server_patch(*a, **kw): return None

# ── yfinance pentru preturi reale ─────────────────────────────────────────────
try:
    import yfinance as _yf
    _YF_AVAILABLE = True
except ImportError:
    _yf = None
    _YF_AVAILABLE = False
    print("[WARN] yfinance nu este instalat — pip install yfinance")

# ── YFinance rate limiter v14 — previne 429 Too Many Requests ─────────────────
import threading as _srv_threading

_srv_yf_sem    = _srv_threading.Semaphore(3)   # max 3 cereri simultane yfinance
_predict_sem   = _srv_threading.Semaphore(2)   # max 2 predict_with_all_ai simultane (RAM)
_research_sem  = _srv_threading.Semaphore(1)   # max 1 research activ simultan
_srv_yf_local = _srv_threading.local()        # timestamp per thread
_SRV_YF_DELAY = 0.5                           # minim 0.5s intre cereri
_SRV_YF_RETRY = [2, 5, 15, 30]               # backoff la 429

def _srv_yf_throttle():
    """Delay minim intre cereri yfinance — previne rate limiting 429."""
    last = getattr(_srv_yf_local, "t", 0)
    wait = _SRV_YF_DELAY - (time.time() - last)
    if wait > 0:
        time.sleep(wait)
    _srv_yf_local.t = time.time()

def _srv_yf_retry(func, *args, **kwargs):
    """Apeleaza func cu retry la 429. Backoff: 2s→5s→15s→30s."""
    _srv_yf_throttle()
    for attempt, delay in enumerate([0] + _SRV_YF_RETRY):
        if delay > 0:
            time.sleep(delay)
        try:
            return func(*args, **kwargs)
        except Exception as exc:
            msg = str(exc).lower()
            if ("too many requests" in msg or "rate limit" in msg or "429" in msg) \
                    and attempt < len(_SRV_YF_RETRY):
                continue
            raise
    return None

# ── Bridge: criterii scanare, performanta, watchlist comun ────────────────────
try:
    import bridge as _bridge
    _BRIDGE_AVAILABLE = True
except ImportError:
    _bridge = None
    _BRIDGE_AVAILABLE = False

# ─────────────────────────────────────────────────────────────
#  MARKET SCHEDULE  (ore UTC)
# ─────────────────────────────────────────────────────────────
# Fiecare piata are: open_utc (HH:MM), close_utc (HH:MM), days (0=Mon..6=Sun)
MARKET_SCHEDULES = {
    # Actiuni SUA
    "NYSE":    {"open": "14:30", "close": "21:00", "days": [0,1,2,3,4], "label": "NYSE/NASDAQ"},
    "NASDAQ":  {"open": "14:30", "close": "21:00", "days": [0,1,2,3,4], "label": "NYSE/NASDAQ"},
    "US30":    {"open": "14:30", "close": "21:00", "days": [0,1,2,3,4], "label": "NYSE/NASDAQ"},
    "SP500":   {"open": "14:30", "close": "21:00", "days": [0,1,2,3,4], "label": "NYSE/NASDAQ"},
    # Forex (Londra deschide 08:00 UTC, NY 13:00 UTC)
    "EURUSD":  {"open": "08:00", "close": "21:00", "days": [0,1,2,3,4], "label": "Forex"},
    "GBPUSD":  {"open": "08:00", "close": "21:00", "days": [0,1,2,3,4], "label": "Forex"},
    "FOREX":   {"open": "08:00", "close": "21:00", "days": [0,1,2,3,4], "label": "Forex"},
    # Marfuri (futures, aproape 24/5)
    "GOLD":    {"open": "23:00", "close": "22:00", "days": [0,1,2,3,4], "label": "Commodities", "prev_day_open": True},
    "CRUDE_OIL":{"open":"23:00", "close": "22:00", "days": [0,1,2,3,4], "label": "Commodities", "prev_day_open": True},
    # Crypto — 24/7 (market_type="crypto" in JSON => mereu deschis)
    "BTCUSD":  {"open": "00:00", "close": "23:59", "days": [0,1,2,3,4,5,6], "label": "Crypto"},
    "CRYPTO":  {"open": "00:00", "close": "23:59", "days": [0,1,2,3,4,5,6], "label": "Crypto"},
}
# Tipuri de piata recunoscute din campul "market_type" din JSON
MARKET_TYPE_MAP = {
    "stock": "NYSE", "stocks": "NYSE", "actiuni": "NYSE",
    "forex": "FOREX", "fx": "FOREX",
    "crypto": "CRYPTO", "bitcoin": "CRYPTO",
    "gold": "GOLD", "commodity": "GOLD", "marfa": "GOLD",
    "index": "NYSE", "indice": "NYSE",
}
PREMARKET_MINUTES = 30   # cu cat timp inainte de deschidere se incarca fisierul

app = Flask(__name__, static_folder="static")
CORS(app)
_setup_gpu()  # v14: configureaza VRAM inainte de orice alt import GPU

# ── Initializeaza DataProviderManager la startup ──────────────────────────────
# Va fi reinitializat dupa salvarea config (set_config endpoint)
if _DP_AVAILABLE:
    import threading as _dp_thread
    def _init_dp_deferred():
        import time as _t; _t.sleep(3)  # asteapta sa se incarce config
        try:
            get_provider_manager(cfg())
            logger.info("[DataProviders] Manager initializat la startup")
        except Exception as _dp_exc:
            logger.warning(f"[DataProviders] Initializare amanata: {_dp_exc}")
    _dp_thread.Thread(target=_init_dp_deferred, daemon=True, name="DPInit").start()

BASE            = os.path.dirname(os.path.abspath(__file__))
CONFIG_FILE     = os.path.join(BASE, "config.json")
KB_FILE         = os.path.join(BASE, "knowledge_base.json")
KB_FILE2        = os.path.join(BASE, "data", "knowledge_base_permanent.json")

# ── KB Fragmentat — index mic + chunk-uri separate ────────────────────────────
KB_INDEX_FILE  = os.path.join(BASE, "knowledge_base_index.json")
KB_CHUNKS_DIR  = os.path.join(BASE, "data", "kb_chunks")
os.makedirs(KB_CHUNKS_DIR, exist_ok=True)

_kb_index_cache      = None
_kb_index_cache_time = 0.0
_kb_index_lock       = threading.Lock()

DEFAULT_KB_INDEX = {
    "version": 1,
    "created": "",
    "last_updated": "",
    "total": 0,
    # index[slug] = { topic, market, summary, tags, file, size_bytes, learned_at }
    "index": {},
    "research_queue": [],
    "researched_topics": [],
    # markets[market] = { concepts_count, last_researched, signals_count }
    "markets": {},
}

def _kb_index_path():
    return KB_INDEX_FILE

def load_kb_index() -> dict:
    """Incarca DOAR indexul (mic, rapid). Mereu in RAM cu cache."""
    global _kb_index_cache, _kb_index_cache_time
    with _kb_index_lock:
        try:
            mtime = os.path.getmtime(KB_INDEX_FILE) if os.path.exists(KB_INDEX_FILE) else 0
        except Exception:
            mtime = 0
        if _kb_index_cache is not None and mtime == _kb_index_cache_time:
            return _kb_index_cache

    if os.path.exists(KB_INDEX_FILE):
        try:
            with open(KB_INDEX_FILE, encoding="utf-8") as f:
                idx = json.load(f)
            # Asigura campurile necesare
            for k, v in DEFAULT_KB_INDEX.items():
                if k not in idx:
                    idx[k] = v
            for m in ["NASDAQ","US30","GOLD","EURUSD","GBPUSD","BTCUSD","CRUDE_OIL","SP500"]:
                if m not in idx["markets"]:
                    idx["markets"][m] = {"concepts_count": 0, "last_researched": None, "signals_count": 0}
            if not idx.get("research_queue"):
                done = set(idx.get("researched_topics", []))
                idx["research_queue"] = [t for t in build_research_queue() if t["topic"] not in done]
            with _kb_index_lock:
                _kb_index_cache = idx
                _kb_index_cache_time = mtime
            return idx
        except Exception as e:
            print(f"[KB Index] Eroare incarcare: {e}")

    # Creeaza index nou
    idx = dict(DEFAULT_KB_INDEX)
    idx["created"]          = datetime.now().isoformat()
    idx["research_queue"]   = build_research_queue()
    for m in ["NASDAQ","US30","GOLD","EURUSD","GBPUSD","BTCUSD","CRUDE_OIL","SP500"]:
        idx["markets"][m] = {"concepts_count": 0, "last_researched": None, "signals_count": 0}
    save_kb_index(idx)
    return idx

def save_kb_index(idx: dict):
    """Salveaza indexul (mic, rapid)."""
    global _kb_index_cache, _kb_index_cache_time
    idx["last_updated"] = datetime.now().isoformat()
    idx["total"]        = len(idx.get("index", {}))
    tmp = KB_INDEX_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(idx, f, indent=2, ensure_ascii=False)
    os.replace(tmp, KB_INDEX_FILE)
    with _kb_index_lock:
        _kb_index_cache      = idx
        try:
            _kb_index_cache_time = os.path.getmtime(KB_INDEX_FILE)
        except Exception:
            _kb_index_cache_time = 0

def save_kb_chunk(slug: str, data: dict) -> str:
    """
    Salveaza un chunk complet intr-un fisier separat.
    Returneaza calea fisierului creat.
    """
    # Nume fisier: market_slug_primele40chars.json
    market = data.get("market", "ALL").lower().replace("/", "_")
    safe   = re.sub(r"[^a-z0-9]", "_", slug.lower())[:50]
    fname  = f"{market}_{safe}.json"
    fpath  = os.path.join(KB_CHUNKS_DIR, fname)
    tmp    = fpath + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
    os.replace(tmp, fpath)
    return fpath

def load_kb_chunk(slug: str) -> dict | None:
    """
    Incarca un chunk specific dupa slug.
    Citeste din fisier DOAR cand e necesar — nu tine in RAM.
    """
    idx = load_kb_index()
    entry = idx.get("index", {}).get(slug)
    if not entry:
        return None
    fpath = entry.get("file", "")
    if not fpath or not os.path.exists(fpath):
        return None
    try:
        with open(fpath, encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        add_monitor_log(f"[KB Chunk] Eroare incarcare {slug}: {e}", "error")
        return None

def add_to_kb_fragmented(slug: str, topic: str, market: str,
                          summary: str, data: dict,
                          tags: list = None, source: str = "ai") -> bool:
    """
    Adauga o noua cunostinta in sistemul fragmentat:
    1. Salveaza continutul complet intr-un chunk separat
    2. Adauga doar rezumatul in index
    """
    try:
        chunk_data = {
            "slug":       slug,
            "topic":      topic,
            "market":     market,
            "summary":    summary,
            "tags":       tags or [],
            "source":     source,
            "learned_at": datetime.now().isoformat(),
            "data":       data,
        }
        # 1. Scrie chunk-ul pe disc
        fpath = save_kb_chunk(slug, chunk_data)
        fsize = os.path.getsize(fpath)

        # 2. Actualizeaza indexul (mic)
        idx = load_kb_index()
        idx["index"][slug] = {
            "topic":      topic,
            "market":     market,
            "summary":    summary[:200],    # doar rezumatul scurt in index
            "tags":       tags or [],
            "file":       fpath,
            "size_bytes": fsize,
            "source":     source,
            "learned_at": datetime.now().isoformat(),
        }
        # Actualizeaza contor market
        if market in idx["markets"]:
            idx["markets"][market]["concepts_count"] = (
                idx["markets"][market].get("concepts_count", 0) + 1)
            idx["markets"][market]["last_researched"] = datetime.now().isoformat()

        save_kb_index(idx)
        add_monitor_log(
            f"[KB] Salvat fragment: {slug} ({fsize//1024}KB) | Total: {len(idx['index'])}",
            "learn")
        return True
    except Exception as e:
        add_monitor_log(f"[KB Fragment] Eroare: {e}", "error")
        return False

def search_kb_index(query: str = "", market: str = "ALL",
                    limit: int = 5) -> list[dict]:
    """
    Cauta in INDEX (rapid, fara sa citeasca chunk-urile).
    Returneaza lista de { slug, topic, market, summary, file }.
    """
    idx     = load_kb_index()
    results = []
    q       = query.lower()

    for slug, entry in idx.get("index", {}).items():
        topic  = entry.get("topic", "").lower()
        tags   = " ".join(entry.get("tags", [])).lower()
        emark  = entry.get("market", "ALL")

        # Filtru market
        if market != "ALL" and emark not in (market, "ALL"):
            continue
        # Scor relevanta simplu
        score = 0
        if q:
            if q in topic:         score += 3
            if q in tags:          score += 2
            if q in entry.get("summary", "").lower(): score += 1
        else:
            score = 1

        if score > 0:
            results.append({**entry, "slug": slug, "score": score})

    results.sort(key=lambda x: -x["score"])
    return results[:limit]

def get_kb_context_fragmented(ticker: str = "GENERAL") -> str:
    """
    Contextul relevant din KB — citeste din index, incarca chunk-urile
    doar pentru top N rezultate relevante.
    Mult mai eficient decat a citi intreg knowledge_base.json.
    """
    result  = ""
    market  = MARKET_TYPE_MAP.get(ticker.upper(), ticker.upper())
    # Cauta in index (rapid, fara I/O pe chunk-uri)
    hits    = search_kb_index(query=ticker.lower(), market=market, limit=4)
    if not hits:
        hits = search_kb_index(query="", market=market, limit=3)

    summaries = []
    for hit in hits:
        summary = hit.get("summary", "")
        if summary:
            summaries.append(f"- {hit['topic']}: {summary}")

    if summaries:
        result += "\nCUNOSTINTE RELEVANTE (KB fragmentat):\n" + "\n".join(summaries)

    # Incarca detalii complete doar pentru primul rezultat (cel mai relevant)
    if hits:
        chunk = load_kb_chunk(hits[0]["slug"])
        if chunk:
            data = chunk.get("data", {})
            entry_rules = data.get("entry_rules", [])[:3]
            exit_rules  = data.get("exit_rules", [])[:2]
            tips        = data.get("pro_tips", [])[:2]
            if entry_rules:
                result += f"\nREGULI INTRARE ({hits[0]['topic'][:40]}): " + "; ".join(entry_rules)
            if tips:
                result += "\nSFATURI: " + "; ".join(tips)

    return result

def migrate_kb_to_fragmented():
    """
    Migreaza knowledge_base.json existent la sistemul fragmentat.
    Ruleaza o singura data la primul start.
    """
    idx = load_kb_index()
    if idx.get("_migrated"):
        return 0  # deja migrat

    if not os.path.exists(KB_FILE):
        idx["_migrated"] = True
        save_kb_index(idx)
        return 0

    try:
        with open(KB_FILE, encoding="utf-8") as f:
            old_kb = json.load(f)
    except Exception:
        return 0

    strategies = old_kb.get("strategies", {})
    migrated   = 0
    for slug, s in strategies.items():
        if slug in idx["index"]:
            continue
        topic   = s.get("topic", slug)
        market  = s.get("market", "ALL")
        data    = s.get("data", s)
        summary = data.get("summary", "") if isinstance(data, dict) else ""
        tags    = data.get("key_concepts", [])[:5] if isinstance(data, dict) else []

        ok = add_to_kb_fragmented(
            slug=slug, topic=topic, market=market,
            summary=summary, data=data, tags=tags,
            source=s.get("source", "migration")
        )
        if ok:
            migrated += 1

    # Marcheaza migrarea + copiaza queue si topics
    idx = load_kb_index()
    if old_kb.get("research_queue"):
        idx["research_queue"] = old_kb["research_queue"]
    if old_kb.get("researched_topics"):
        idx["researched_topics"] = old_kb["researched_topics"]
    idx["_migrated"] = True
    save_kb_index(idx)

    if migrated:
        add_monitor_log(
            f"[KB Migration] Migrat {migrated} strategii din knowledge_base.json → chunk-uri",
            "info")
    return migrated


LOG_FILE        = os.path.join(BASE, "research_log.json")
WATCHLIST_FILE  = os.path.join(BASE, "data", "watchlist.json")
ALERTS_FILE     = os.path.join(BASE, "data", "alerts.json")
PRICE_HIST_FILE = os.path.join(BASE, "data", "price_history.json")
DB_FILE         = os.path.join(BASE, "data", "bot_memory.db")
AUTH_DB         = os.path.join(BASE, "data", "web_auth.db")
IMPORT_WATCHLIST_FILE = os.path.join(BASE, "imports", "watchlist.json")

os.makedirs(os.path.join(BASE, "data"),    exist_ok=True)
os.makedirs(os.path.join(BASE, "imports"), exist_ok=True)
os.makedirs(os.path.join(BASE, "backups"), exist_ok=True)

print(f"[INIT] Folder bot: {BASE}")
print(f"[INIT] DB:         {DB_FILE}")
print(f"[INIT] KB:         {KB_FILE}")

# ─────────────────────────────────────────────────────────────
#  SQLITE — STRAT PERSISTENTA COMPLETA
# ─────────────────────────────────────────────────────────────
_db_local = threading.local()

def get_db():
    """Returneaza conexiunea SQLite pentru thread-ul curent (thread-local)."""
    if not hasattr(_db_local, "conn") or _db_local.conn is None:
        conn = sqlite3.connect(DB_FILE, check_same_thread=False,
                               timeout=30)          # asteapta 30s inainte de "locked"
        conn.execute("PRAGMA journal_mode=WAL")     # multi-reader, single-writer
        conn.execute("PRAGMA synchronous=NORMAL")   # rapid si sigur cu WAL
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=30000")   # 30 secunde timeout la lock
        conn.execute("PRAGMA cache_size=-8000")     # 8MB cache in memorie
        conn.execute("PRAGMA temp_store=MEMORY")    # temp tables in RAM
        conn.row_factory = sqlite3.Row
        _db_local.conn = conn
    return _db_local.conn

def init_db():
    """Creaza tabelele la primul start. Idempotent — safe la restart."""
    conn = get_db()
    conn.executescript("""
        -- Istoric preturi per ticker (inlocuieste price_history.json)
        CREATE TABLE IF NOT EXISTS price_history (
            id        INTEGER PRIMARY KEY AUTOINCREMENT,
            ticker    TEXT    NOT NULL,
            price     REAL    NOT NULL,
            ts        REAL    NOT NULL   -- unix timestamp
        );
        CREATE INDEX IF NOT EXISTS idx_ph_ticker_ts ON price_history(ticker, ts);

        -- Alerte generate (inlocuieste alerts.json)
        CREATE TABLE IF NOT EXISTS alerts (
            id        INTEGER PRIMARY KEY AUTOINCREMENT,
            ticker    TEXT    NOT NULL,
            type      TEXT    NOT NULL,
            severity  TEXT,
            data_json TEXT,             -- JSON cu detalii complete
            created   TEXT    NOT NULL  -- ISO datetime
        );
        CREATE INDEX IF NOT EXISTS idx_alerts_ticker ON alerts(ticker);
        CREATE INDEX IF NOT EXISTS idx_alerts_created ON alerts(created);

        -- Log monitor (inlocuieste monitor_log din memorie)
        CREATE TABLE IF NOT EXISTS monitor_log (
            id      INTEGER PRIMARY KEY AUTOINCREMENT,
            msg     TEXT    NOT NULL,
            level   TEXT    NOT NULL DEFAULT 'info',
            ticker  TEXT,
            ts      TEXT    NOT NULL  -- HH:MM:SS
        );

        -- Sesiuni pre-market notificate (inlocuieste notified_sessions dict)
        CREATE TABLE IF NOT EXISTS notified_sessions (
            session_key TEXT PRIMARY KEY,  -- ex: "NYSE/NASDAQ_2025-01-15"
            notified_at TEXT NOT NULL
        );

        -- Stare piete la restart (open/close + pret sesiune)
        CREATE TABLE IF NOT EXISTS market_state (
            ticker        TEXT PRIMARY KEY,
            was_open      INTEGER NOT NULL DEFAULT 0,  -- 0/1
            session_open_price REAL,
            updated_at    TEXT
        );

        -- Cooldown alerte per ticker+tip (evita spam Telegram)
        CREATE TABLE IF NOT EXISTS alert_cooldowns (
            ticker    TEXT NOT NULL,
            alert_type TEXT NOT NULL,
            last_sent  REAL NOT NULL,  -- unix timestamp
            PRIMARY KEY (ticker, alert_type)
        );

        -- Cunostinte introduse manual de utilizator (text, URL, PDF)
        CREATE TABLE IF NOT EXISTS user_knowledge (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            source_type TEXT    NOT NULL,  -- 'text', 'url', 'pdf'
            source_ref  TEXT,              -- URL-ul sau numele fisierului
            title       TEXT,              -- titlu dat de user sau extras automat
            raw_content TEXT,              -- continutul brut
            processed   TEXT,             -- JSON rezultat dupa procesare AI
            market      TEXT DEFAULT 'ALL', -- piata asociata
            ticker      TEXT,              -- ticker specific (optional)
            tags        TEXT,              -- JSON array de taguri
            added_by    TEXT DEFAULT 'web', -- 'web' sau 'telegram'
            created_at  TEXT NOT NULL,
            status      TEXT DEFAULT 'pending'  -- pending / processed / error
        );
        CREATE INDEX IF NOT EXISTS idx_uk_market  ON user_knowledge(market);
        CREATE INDEX IF NOT EXISTS idx_uk_ticker  ON user_knowledge(ticker);
        CREATE INDEX IF NOT EXISTS idx_uk_status  ON user_knowledge(status);

        -- Jurnal permanent: ce a invatat sistemul (KB, cercetare, notificari)
        CREATE TABLE IF NOT EXISTS learning_digest (
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            ts         TEXT    NOT NULL,
            kind       TEXT    NOT NULL,
            title      TEXT,
            summary    TEXT,
            meta_json  TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_ld_ts ON learning_digest(ts);

        -- Principii agregate pentru trade (trade_principles.py)
        CREATE TABLE IF NOT EXISTS trade_principles (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            line TEXT NOT NULL,
            source TEXT,
            priority INTEGER DEFAULT 0,
            created TEXT
        );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_tp_line ON trade_principles(line);
    """)
    conn.commit()
    print("[DB] SQLite initializat OK")

# ── Autentificare web (user + parola) + sesiuni ───────────────────────────────
_web_auth_lock = threading.Lock()

def init_web_auth_db():
    """Tabele user/parola si sesiuni pentru UI (alternativa la token admin)."""
    with _web_auth_lock:
        with sqlite3.connect(AUTH_DB) as c:
            c.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS web_users (
                    username TEXT PRIMARY KEY,
                    password_hash TEXT NOT NULL,
                    role TEXT NOT NULL DEFAULT 'user',
                    telegram_id TEXT NOT NULL DEFAULT '',
                    is_active INTEGER NOT NULL DEFAULT 1,
                    created_at REAL DEFAULT (strftime('%s','now'))
                );
                CREATE TABLE IF NOT EXISTS web_sessions (
                    token TEXT PRIMARY KEY,
                    username TEXT NOT NULL,
                    expires REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS web_watchlist (
                    username TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    type TEXT NOT NULL DEFAULT 'WATCH',
                    telegram_id TEXT NOT NULL DEFAULT '',
                    notes TEXT NOT NULL DEFAULT '',
                    added REAL DEFAULT (strftime('%s','now')),
                    PRIMARY KEY (username, ticker)
                );
                CREATE TABLE IF NOT EXISTS web_telegram_challenges (
                    username TEXT NOT NULL,
                    telegram_id TEXT NOT NULL,
                    code TEXT NOT NULL,
                    expires REAL NOT NULL,
                    used INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (username, code)
                );
                CREATE TABLE IF NOT EXISTS user_ui_state (
                    username TEXT NOT NULL,
                    state_key TEXT NOT NULL,
                    state_json TEXT NOT NULL DEFAULT '{}',
                    updated_at REAL DEFAULT (strftime('%s','now')),
                    PRIMARY KEY (username, state_key)
                );
                CREATE TABLE IF NOT EXISTS user_trailing_positions (
                    username TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    pos_json TEXT NOT NULL,
                    opened_at REAL DEFAULT (strftime('%s','now')),
                    updated_at REAL DEFAULT (strftime('%s','now')),
                    PRIMARY KEY (username, ticker)
                );
                CREATE TABLE IF NOT EXISTS user_trailing_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    username TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    entry REAL, exit_price REAL, shares INTEGER,
                    pnl REAL, duration TEXT, reason TEXT,
                    closed_at REAL DEFAULT (strftime('%s','now'))
                );
            """)
            # Migrare coloane vechi -> noi (best effort)
            cols = {r[1] for r in c.execute("PRAGMA table_info(web_users)").fetchall()}
            if "role" not in cols:
                c.execute("ALTER TABLE web_users ADD COLUMN role TEXT NOT NULL DEFAULT 'user'")
            if "telegram_id" not in cols:
                c.execute("ALTER TABLE web_users ADD COLUMN telegram_id TEXT NOT NULL DEFAULT ''")
            if "is_active" not in cols:
                c.execute("ALTER TABLE web_users ADD COLUMN is_active INTEGER NOT NULL DEFAULT 1")
            if "created_at" not in cols:
                # SQLite nu permite expresii/funcții în DEFAULT la ALTER TABLE.
                # Adaugăm cu DEFAULT constant, apoi backfill pentru date vechi.
                c.execute("ALTER TABLE web_users ADD COLUMN created_at REAL DEFAULT 0")
                try:
                    c.execute(
                        "UPDATE web_users SET created_at=? WHERE created_at=0 OR created_at IS NULL",
                        (time.time(),),
                    )
                except Exception:
                    pass
            n = c.execute("SELECT COUNT(*) FROM web_users").fetchone()[0]
            if n == 0:
                default_pw = os.getenv("TRADEBOT_WEB_PASSWORD", "admin1234")
                c.execute(
                    "INSERT INTO web_users(username, password_hash, role) VALUES(?,?,?)",
                    ("admin", generate_password_hash(default_pw), "admin"),
                )
                c.commit()
                print("[Auth] Utilizator default: admin / (seteaza TRADEBOT_WEB_PASSWORD sau schimba parola)")

def web_session_validate(token: str) -> str | None:
    """Returneaza username daca token-ul de sesiune e valid, altfel None."""
    if not token or len(token) < 16:
        return None
    try:
        with sqlite3.connect(AUTH_DB) as c:
            row = c.execute(
                "SELECT username, expires FROM web_sessions WHERE token=?",
                (token,),
            ).fetchone()
            if not row:
                return None
            if time.time() > float(row[1]):
                c.execute("DELETE FROM web_sessions WHERE token=?", (token,))
                c.commit()
                return None
            return row[0]
    except Exception:
        return None

def web_session_create(username: str) -> str:
    tok = secrets.token_hex(32)
    exp = time.time() + 7 * 86400
    with _web_auth_lock:
        with sqlite3.connect(AUTH_DB) as c:
            c.execute(
                "INSERT INTO web_sessions(token, username, expires) VALUES(?,?,?)",
                (tok, username, exp),
            )
            c.commit()
    return tok

def web_session_delete(token: str):
    if not token:
        return
    with _web_auth_lock:
        with sqlite3.connect(AUTH_DB) as c:
            c.execute("DELETE FROM web_sessions WHERE token=?", (token,))
            c.commit()


def get_auth_context() -> dict:
    """
    Returneaza contextul auth curent:
      {authorized, username, role, is_legacy_admin}
    """
    c = cfg()
    tok = _extract_auth_token()
    if not tok:
        return {"authorized": False, "username": None, "role": None, "is_legacy_admin": False}
    if tok == c.get("admin_token", "admin1234"):
        return {"authorized": True, "username": "admin", "role": "admin", "is_legacy_admin": True}
    user = web_session_validate(tok)
    if not user:
        return {"authorized": False, "username": None, "role": None, "is_legacy_admin": False}
    role = "user"
    try:
        with sqlite3.connect(AUTH_DB) as conn:
            row = conn.execute("SELECT role FROM web_users WHERE username=?", (user,)).fetchone()
            if row and row[0]:
                role = str(row[0])
    except Exception:
        pass
    return {"authorized": True, "username": user, "role": role, "is_legacy_admin": False}


def _wl_owner_username() -> str:
    ctx = get_auth_context()
    return str(ctx.get("username") or "admin")


def _load_user_watchlist(username: str) -> dict:
    if not username:
        username = "admin"
    init_web_auth_db()

    # ── Citeste din DB ────────────────────────────────────────────────────────
    db_stocks: list = []
    try:
        with sqlite3.connect(AUTH_DB) as conn:
            rows = conn.execute(
                """SELECT ticker, type, telegram_id, notes, added
                   FROM web_watchlist
                   WHERE username=?
                   ORDER BY added DESC""",
                (username,),
            ).fetchall()
        db_stocks = [{
            "ticker": r[0], "type": r[1], "telegram_id": r[2], "notes": r[3],
            "added": datetime.fromtimestamp(float(r[4] or time.time())).isoformat() if r[4] else datetime.now().isoformat(),
            "last_price": None, "last_analysis": None, "last_analysis_time": 0, "alerts_sent": 0, "active": True,
        } for r in rows]
    except Exception:
        pass

    # ── Citeste si din data/watchlist.json (screener scrie acolo) ─────────────
    json_stocks: list = []
    if username == "admin" and os.path.exists(WATCHLIST_FILE):
        try:
            with open(WATCHLIST_FILE, encoding="utf-8") as _f:
                _wd = json.load(_f)
            json_stocks = _wd.get("stocks", []) if isinstance(_wd, dict) else []
        except Exception:
            pass

    # ── Merge: DB prioritar, JSON completeaza ce lipseste ─────────────────────
    db_tickers = {s["ticker"].upper() for s in db_stocks}
    for js in json_stocks:
        t = str(js.get("ticker", "")).upper()
        if t and t not in db_tickers:
            db_stocks.append({
                "ticker":      t,
                "type":        str(js.get("type", "WATCH")).upper(),
                "telegram_id": str(js.get("telegram_id", "")),
                "notes":       str(js.get("notes", "")),
                "added":       str(js.get("added", datetime.now().isoformat())),
                "last_price": None, "last_analysis": None,
                "last_analysis_time": 0, "alerts_sent": 0, "active": True,
            })
            db_tickers.add(t)

    return {"stocks": db_stocks}


def _save_user_watchlist(username: str, wl: dict):
    if not username:
        username = "admin"
    init_web_auth_db()
    records = wl.get("stocks", []) if isinstance(wl, dict) else []
    with sqlite3.connect(AUTH_DB) as conn:
        conn.execute("DELETE FROM web_watchlist WHERE username=?", (username,))
        for s in records:
            conn.execute(
                """INSERT OR REPLACE INTO web_watchlist
                   (username, ticker, type, telegram_id, notes, added)
                   VALUES (?,?,?,?,?,?)""",
                (
                    username,
                    str(s.get("ticker", "")).upper(),
                    str(s.get("type", "WATCH")).upper(),
                    str(s.get("telegram_id", "")),
                    str(s.get("notes", "")),
                    time.time(),
                ),
            )
        conn.commit()

    # Sincronizeaza si data/watchlist.json (screener citeste/scrie acolo)
    # records = lista completa dorita (merge DB+JSON deja facut in _load_user_watchlist)
    if username == "admin":
        try:
            _json_stocks = []
            for s in records:
                t = str(s.get("ticker","")).upper()
                if not t:
                    continue
                _json_stocks.append({
                    "ticker":      t,
                    "type":        str(s.get("type","WATCH")).upper(),
                    "telegram_id": str(s.get("telegram_id","")),
                    "notes":       str(s.get("notes","")),
                    "added":       str(s.get("added", datetime.now().isoformat())),
                    "last_price":  s.get("last_price"),
                    "last_analysis": s.get("last_analysis"),
                    "last_analysis_time": s.get("last_analysis_time", 0),
                    "alerts_sent": s.get("alerts_sent", 0),
                    "active":      s.get("active", True),
                    "source":      s.get("source", "web"),
                })
            _tmp = WATCHLIST_FILE + ".tmp"
            with open(_tmp, "w", encoding="utf-8") as _jf:
                json.dump({"stocks": _json_stocks}, _jf, indent=2, ensure_ascii=False)
            os.replace(_tmp, WATCHLIST_FILE)
        except Exception as _je:
            logger.debug(f"[_save_user_watchlist] json sync: {_je}")

def record_learning_digest(kind: str, title: str, summary: str, meta: dict = None):
    """Persista in SQLite ce a invatat sistemul (vizibil in UI / API)."""
    try:
        conn = get_db()
        conn.execute(
            """INSERT INTO learning_digest(ts, kind, title, summary, meta_json)
               VALUES(?,?,?,?,?)""",
            (
                datetime.now().isoformat(),
                kind,
                (title or "")[:500],
                (summary or "")[:4000],
                json.dumps(meta or {}, ensure_ascii=False),
            ),
        )
        conn.commit()
    except Exception as exc:
        logger.debug(f"[LearningDigest] {exc}")

def db_migrate_from_json():
    """
    Migrare one-time: importa datele din fisierele JSON vechi in SQLite.
    Ruleaza o singura data la primul start dupa upgrade la v6.
    """
    conn = get_db()
    migrated = False

    # Migrare price_history.json
    if os.path.exists(PRICE_HIST_FILE):
        try:
            with open(PRICE_HIST_FILE) as f:
                hist = json.load(f)
            count = 0
            for ticker, pts in hist.items():
                for pt in pts:
                    conn.execute(
                        "INSERT OR IGNORE INTO price_history(ticker,price,ts) VALUES(?,?,?)",
                        (ticker, pt["p"], pt["t"]))
                    count += 1
            conn.commit()
            os.rename(PRICE_HIST_FILE, PRICE_HIST_FILE + ".migrated")
            print(f"[DB] Migrat price_history: {count} puncte")
            migrated = True
        except Exception as e:
            print(f"[DB] Eroare migrare price_history: {e}")

    # Migrare alerts.json
    if os.path.exists(ALERTS_FILE):
        try:
            with open(ALERTS_FILE) as f:
                data = json.load(f)
            count = 0
            for a in data.get("alerts", []):
                conn.execute(
                    "INSERT INTO alerts(ticker,type,severity,data_json,created) VALUES(?,?,?,?,?)",
                    (a.get("ticker","?"), a.get("type","?"), a.get("severity",""),
                     json.dumps(a), a.get("time", datetime.now().isoformat())))
                count += 1
            conn.commit()
            os.rename(ALERTS_FILE, ALERTS_FILE + ".migrated")
            print(f"[DB] Migrat alerts: {count} alerte")
            migrated = True
        except Exception as e:
            print(f"[DB] Eroare migrare alerts: {e}")

    if migrated:
        print("[DB] Migrare din JSON completata. Fisierele vechi redenumite cu .migrated")

# ── Price history (SQLite) ─────────────────────────────────────
def record_price(ticker, price):
    conn = get_db()
    conn.execute(
        "INSERT INTO price_history(ticker,price,ts) VALUES(?,?,?)",
        (ticker, price, time.time()))
    # Pastreaza ultimele 500 puncte per ticker
    conn.execute("""
        DELETE FROM price_history WHERE id IN (
            SELECT id FROM price_history WHERE ticker=?
            ORDER BY ts DESC LIMIT -1 OFFSET 10000
        )""", (ticker,))
    conn.commit()

def get_price_points(ticker, limit=200):
    conn = get_db()
    rows = conn.execute(
        "SELECT price, ts FROM price_history WHERE ticker=? ORDER BY ts DESC LIMIT ?",
        (ticker, limit)).fetchall()
    return [{"p": r["price"], "t": r["ts"]} for r in reversed(rows)]

def get_price_change_pct(ticker, minutes=5):
    pts = get_price_points(ticker, 200)
    if len(pts) < 2: return 0.0
    now    = time.time()
    cutoff = now - minutes * 60
    old    = next((p["p"] for p in reversed(pts) if p["t"] <= cutoff), None)
    if old is None: old = pts[0]["p"]
    current = pts[-1]["p"]
    if old == 0: return 0.0
    return ((current - old) / old) * 100

# ── Alerts (SQLite) ────────────────────────────────────────────
def save_alert(alert):
    conn = get_db()
    conn.execute(
        "INSERT INTO alerts(ticker,type,severity,data_json,created) VALUES(?,?,?,?,?)",
        (alert.get("ticker","?"), alert.get("type","?"),
         alert.get("severity",""), json.dumps(alert, ensure_ascii=False),
         datetime.now().isoformat()))
    conn.commit()

def load_alerts(limit=500, ticker_filter=None):
    conn = get_db()
    if ticker_filter:
        rows = conn.execute(
            "SELECT * FROM alerts WHERE ticker=? ORDER BY id DESC LIMIT ?",
            (ticker_filter.upper(), limit)).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM alerts ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
    result = []
    for r in rows:
        try:
            d = json.loads(r["data_json"])
        except Exception:
            d = {"ticker": r["ticker"], "type": r["type"]}
        d["time"] = r["created"]
        result.append(d)
    return {"alerts": result}

def clear_alerts_db():
    conn = get_db()
    conn.execute("DELETE FROM alerts")
    conn.commit()

# ── User Knowledge (SQLite) ────────────────────────────────────
def uk_add(source_type, raw_content, title="", source_ref="",
           market="ALL", ticker="", tags=None, added_by="web"):
    """Adauga o sursa noua de cunostinte de la utilizator."""
    conn = get_db()
    cur  = conn.execute(
        """INSERT INTO user_knowledge
           (source_type, source_ref, title, raw_content, market, ticker,
            tags, added_by, created_at, status)
           VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (source_type, source_ref, title, raw_content,
         market.upper(), ticker.upper() if ticker else "",
         json.dumps(tags or []), added_by,
         datetime.now().isoformat(), "pending"))
    conn.commit()
    return cur.lastrowid

def uk_update_processed(uk_id, processed_data, status="processed"):
    conn = get_db()
    conn.execute(
        "UPDATE user_knowledge SET processed=?, status=? WHERE id=?",
        (json.dumps(processed_data, ensure_ascii=False), status, uk_id))
    conn.commit()

def uk_list(limit=50, status_filter=None):
    conn = get_db()
    if status_filter:
        rows = conn.execute(
            "SELECT * FROM user_knowledge WHERE status=? ORDER BY id DESC LIMIT ?",
            (status_filter, limit)).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM user_knowledge ORDER BY id DESC LIMIT ?",
            (limit,)).fetchall()
    result = []
    for r in rows:
        d = dict(r)
        try:    d["tags"] = json.loads(d.get("tags") or "[]")
        except: d["tags"] = []
        try:    d["processed"] = json.loads(d.get("processed") or "null")
        except: d["processed"] = None
        result.append(d)
    return result

def uk_delete(uk_id):
    conn = get_db()
    conn.execute("DELETE FROM user_knowledge WHERE id=?", (uk_id,))
    conn.commit()

def uk_get_context_for_kb(market="ALL", ticker="", limit=10):
    """Extrage cunostintele procesate ale userului pentru a le injecta in KB context."""
    conn = get_db()
    if ticker:
        rows = conn.execute(
            """SELECT title, processed FROM user_knowledge
               WHERE status='processed' AND (ticker=? OR market=? OR market='ALL')
               ORDER BY id DESC LIMIT ?""",
            (ticker.upper(), market.upper(), limit)).fetchall()
    else:
        rows = conn.execute(
            """SELECT title, processed FROM user_knowledge
               WHERE status='processed' AND (market=? OR market='ALL')
               ORDER BY id DESC LIMIT ?""",
            (market.upper(), limit)).fetchall()
    parts = []
    for r in rows:
        try:
            d = json.loads(r["processed"] or "{}")
            summary = d.get("summary", "")
            if summary:
                parts.append(f"[USER] {r['title'] or 'Nota'}: {summary[:150]}")
        except Exception: pass
    return "\nCUNOSTINTE UTILIZATOR:\n" + "\n".join(parts) if parts else ""

def merge_user_knowledge_json_from_all_ai(messages, system, max_tokens=1200):
    """
    Apeleaza TOTI providerii disponibili (Ollama + OpenAI + Anthropic + DeepSeek)
    si unifica raspunsurile JSON (aceeasi schema ca la procesarea manuala KB).
    """
    c = cfg()
    providers = []
    if (c.get("ollama_url") or "").strip():
        try:
            requests.get(f"{c.get('ollama_url')}/api/tags", timeout=2)
            providers.append("ollama")
        except Exception:
            pass
    for p, kf in [("openai", "openai_key"),
                  ("anthropic", "anthropic_key"),
                  ("deepseek", "deepseek_key")]:
        if c.get(kf, ""):
            providers.append(p)
    if not providers:
        return None, "Niciun AI configurat (chei API / Ollama)", {}

    import concurrent.futures as _cfu

    def _uk_one(prov):
        try:
            _, reply, err = _call_single_provider(prov, messages, system, max_tokens)
            if not reply:
                return prov, None, err or "fara raspuns"
            clean = re.sub(r'```json|```', '', reply).strip()
            return prov, json.loads(clean), None
        except json.JSONDecodeError as e:
            return prov, None, f"JSON: {e}"
        except Exception as e:
            return prov, None, str(e)

    results = {}
    errors  = {}
    with _cfu.ThreadPoolExecutor(max_workers=min(4, len(providers))) as ex:
        futs = [ex.submit(_uk_one, p) for p in providers]
        for fut in _cfu.as_completed(futs, timeout=150):
            prov, data, err = fut.result()
            if data:
                results[prov] = data
            elif err:
                errors[prov] = err

    if not results:
        return None, "; ".join(f"{k}: {v}" for k, v in errors.items()) or "Niciun JSON valid", errors

    def merge_lists(*lists):
        seen, out = set(), []
        for lst in lists:
            for item in (lst or []):
                key = str(item).lower()[:80]
                if key not in seen:
                    seen.add(key)
                    out.append(item)
        return out

    vals = list(results.values())
    base = vals[0]
    merged = {
        "title":              base.get("title"),
        "summary":            base.get("summary", ""),
        "key_concepts":       merge_lists(*[r.get("key_concepts", []) for r in vals]),
        "entry_rules":        merge_lists(*[r.get("entry_rules", []) for r in vals]),
        "exit_rules":         merge_lists(*[r.get("exit_rules", []) for r in vals]),
        "manipulation_signs": merge_lists(*[r.get("manipulation_signs", []) for r in vals]),
        "indicators_used":    merge_lists(*[r.get("indicators_used", []) for r in vals]),
        "patterns_related":   merge_lists(*[r.get("patterns_related", []) for r in vals]),
        "pro_tips":           merge_lists(*[r.get("pro_tips", []) for r in vals]),
        "market":             base.get("market"),
        "ticker":             base.get("ticker") or "",
        "signal_example":     base.get("signal_example") or {},
        "source_quality":     max((r.get("source_quality") or 0) for r in vals),
        "user_insight":       " | ".join(
            r.get("user_insight", "") for r in vals if r.get("user_insight"))[:1500],
        "ai_sources":         list(results.keys()),
        "ai_per_provider":    {p: r.get("summary", "")[:400] for p, r in results.items()},
    }
    if len(results) > 1:
        merged["summary"] = " | ".join(
            f"[{p.upper()}] {r.get('summary', '')}"
            for p, r in results.items() if r.get("summary"))[:2500]
    merged["key_concepts"]       = merged["key_concepts"][:40]
    merged["pro_tips"]           = merged["pro_tips"][:25]
    merged["patterns_related"]   = merged["patterns_related"][:25]
    return merged, None, results

def process_user_knowledge(uk_id):
    """
    Proceseaza o intrare user_knowledge cu AI si salveaza rezultatul in KB.
    Ruleaza intr-un thread separat.
    """
    conn  = get_db()
    row   = conn.execute(
        "SELECT * FROM user_knowledge WHERE id=?", (uk_id,)).fetchone()
    if not row:
        return False

    # Converteste in dict pentru acces sigur cu .get()
    row = dict(row)

    title   = row.get("title") or f"Nota utilizator #{uk_id}"
    content = row.get("raw_content") or ""
    market  = row.get("market") or "ALL"
    ticker  = row.get("ticker") or ""
    stype   = row.get("source_type") or "text"

    add_monitor_log(f"Procesez cunostinta user #{uk_id}: {title[:50]}", "study")

    system = """Esti un expert trader. Analizeaza informatia primita de la utilizator si extrage
cunostintele de trading relevante. Raspunde STRICT in JSON:
{
  "title": "titlu scurt descriptiv",
  "summary": "rezumat 2-3 fraze cu esenta informatiei",
  "key_concepts": ["concept1", "concept2"],
  "entry_rules": ["regula intrare daca exista"],
  "exit_rules": ["regula iesire daca exista"],
  "manipulation_signs": ["semne manipulare daca exista"],
  "indicators_used": ["indicatori mentionati"],
  "patterns_related": ["pattern-uri tehnice"],
  "pro_tips": ["sfaturi practice extrase"],
  "market": "piata principala (NASDAQ/GOLD/FOREX/CRYPTO/ALL)",
  "ticker": "ticker specific sau gol",
  "signal_example": {
    "direction": "LONG/SHORT sau gol daca nu e clar",
    "entry": "conditie intrare",
    "stop_loss": "nivel SL",
    "target1": "target 1",
    "rr_ratio": "1:X sau gol"
  },
  "source_quality": 0-100,
  "user_insight": "ce insight unic aduce aceasta informatie fata de cunostintele standard"
}
Raspunde DOAR JSON valid. Fii detaliat si extrage ORICE informatie utila de trading."""

    # Imparte continutul lung in chunks de 3500 chars pentru a procesa tot
    MAX_CHUNK = 3500
    chunks = [content[i:i+MAX_CHUNK] for i in range(0, min(len(content), 35000), MAX_CHUNK)]
    chunk_info = f"(fragment 1/{len(chunks)})" if len(chunks) > 1 else ""

    prompt = f"""Informatia vine de la utilizatorul meu de trading.
Sursa: {stype.upper()} — {(row['source_ref'] or '') or 'input direct'}
Titlu: {title}
Piata vizata: {market} {('/ Ticker: ' + ticker) if ticker else ''}
{chunk_info}

CONTINUT:
{chunks[0]}

Extrage toate cunostintele de trading utile din acest text."""

    data, err, _per_ai = merge_user_knowledge_json_from_all_ai(
        [{"role": "user", "content": prompt}], system=system, max_tokens=1200)
    if err or not data:
        uk_update_processed(uk_id, {"error": err}, status="error")
        add_monitor_log(f"Eroare procesare user KB #{uk_id}: {err}", "error")
        return False

    # Actualizeaza titlul extras de AI daca userul nu a dat unul
    if data.get("title") and not row.get("title"):
        conn.execute("UPDATE user_knowledge SET title=? WHERE id=?",
                     (data["title"], uk_id))

    # Daca textul e lung, proceseaza si restul chunk-urilor si merge conceptele
    if len(chunks) > 1:
        all_concepts = list(data.get("key_concepts", []))
        all_tips     = list(data.get("pro_tips", []))
        all_patterns = list(data.get("patterns_related", []))
        all_entry    = list(data.get("entry_rules", []))
        all_exit     = list(data.get("exit_rules", []))
        all_manip    = list(data.get("manipulation_signs", []))

        for chunk_idx, chunk_text in enumerate(chunks[1:], 2):
            try:
                chunk_prompt = f"""Continua extragerea de cunostinte din urmatorul fragment ({chunk_idx}/{len(chunks)}) al aceluiasi document:
Titlu: {title}

CONTINUT FRAGMENT:
{chunk_text}

Raspunde STRICT JSON cu aceleasi campuri ca inainte. Extrage cunostinte NOI fata de fragmentul anterior."""
                d2, e2, _ = merge_user_knowledge_json_from_all_ai(
                    [{"role": "user", "content": chunk_prompt}],
                    system=system, max_tokens=800)
                if d2 and not e2:
                    all_concepts += [x for x in d2.get("key_concepts", []) if x not in all_concepts]
                    all_tips     += [x for x in d2.get("pro_tips", []) if x not in all_tips]
                    all_patterns += [x for x in d2.get("patterns_related", []) if x not in all_patterns]
                    all_entry    += [x for x in d2.get("entry_rules", []) if x not in all_entry]
                    all_exit     += [x for x in d2.get("exit_rules", []) if x not in all_exit]
                    all_manip    += [x for x in d2.get("manipulation_signs", []) if x not in all_manip]
            except Exception:
                pass

        # Merge in data principal
        data["key_concepts"]       = all_concepts[:30]
        data["pro_tips"]           = all_tips[:20]
        data["patterns_related"]   = all_patterns[:20]
        data["entry_rules"]        = all_entry[:15]
        data["exit_rules"]         = all_exit[:15]
        data["manipulation_signs"] = all_manip[:15]
        data["chunks_processed"]   = len(chunks)

    uk_update_processed(uk_id, data, status="processed")

    # Injecteaza in KB principal ca strategie cu sursa "user"
    slug = f"user_{uk_id}_{re.sub(r'\W+', '_', title[:40]).lower()}"
    mkt  = data.get("market", market)
    # Salveaza in sistemul fragmentat
    add_to_kb_fragmented(
        slug    = slug,
        topic   = data.get("title", title),
        market  = mkt,
        summary = data.get("summary", ""),
        data    = data,
        tags    = data.get("key_concepts", [])[:8],
        source  = "user",
    )
    # Compatibilitate backward
    kb   = load_kb()
    kb["strategies"][slug] = {
        "topic":   data.get("title", title), "market": mkt,
        "summary": data.get("summary", ""),
        "data":    {"summary": data.get("summary",""),
                    "key_concepts": data.get("key_concepts",[])[:5],
                    "pro_tips": data.get("pro_tips",[])[:3]},
        "ai_sources": data.get("ai_sources") or ["user_input"],
        "source": "user",
        "learned_at": datetime.now().isoformat(),
    }
    save_kb(kb)

    record_learning_digest(
        "user_kb",
        data.get("title", title) or f"Nota #{uk_id}",
        (data.get("summary") or "")[:600],
        {
            "uk_id": uk_id,
            "ai":    data.get("ai_sources", []),
            "quality": data.get("source_quality"),
        },
    )
    try:
        from trade_principles import refresh_trade_principles
        refresh_trade_principles()
    except Exception as _tp:
        logger.debug(f"[Principles] refresh dupa user KB: {_tp}")

    add_monitor_log(
        f"✅ Cunostinta user #{uk_id} procesata si adaugata in KB: {data.get('title', title)[:50]}",
        "learn")

    # Trimite confirmare Telegram celui care a adaugat cunostinta
    try:
        added_by = row.get("added_by", "web")
        if added_by == "telegram":
            # Gaseste ID-ul chat din title (format: "Telegram @username" sau din watchlist)
            tg_ids = get_all_telegram_ids()
            summary = data.get("summary", "")[:120]
            new_title = data.get("title", title)[:50]
            quality = data.get("source_quality", 0)
            confirm_msg = (
                f"✅ <b>Cunostinta procesata!</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"📚 <b>{new_title}</b>\n"
                f"💡 {summary}\n"
                f"⭐ Calitate: <b>{quality}/100</b>\n"
                f"🧠 Adaugata in Knowledge Base!"
            )
            # Trimite la toti utilizatorii din watchlist (cel care a trimis va primi)
            for tid in tg_ids:
                send_telegram(tid, confirm_msg)
    except Exception as _tg_err:
        add_monitor_log(f"[UK] Eroare confirmare TG: {_tg_err}", "warn")

    return True

def fetch_url_content(url):
    """Descarca continutul unui URL si extrage textul relevant."""
    try:
        headers = {"User-Agent": "Mozilla/5.0 (compatible; TradingBot/7.0)"}
        r = requests.get(url, headers=headers, timeout=15)
        r.raise_for_status()
        content = r.text

        # Curata HTML simplu — pastreaza doar textul
        content = re.sub(r'<script[^>]*>.*?</script>', '', content, flags=re.DOTALL)
        content = re.sub(r'<style[^>]*>.*?</style>',  '', content, flags=re.DOTALL)
        content = re.sub(r'<[^>]+>', ' ', content)
        content = re.sub(r'\s+', ' ', content).strip()
        return content[:8000], None
    except Exception as e:
        return None, str(e)


_monitor_log_cache = []   # cache in-memorie pentru UI rapid
_monitor_log_lock  = threading.Lock()

def add_monitor_log(msg, level="info", ticker=None):
    ts    = datetime.now().strftime("%H:%M:%S")
    entry = {"msg": msg, "level": level, "ticker": ticker, "time": ts}
    with _monitor_log_lock:
        _monitor_log_cache.insert(0, entry)
        if len(_monitor_log_cache) > 500:
            _monitor_log_cache.pop()
    # Scrie si in DB
    try:
        conn = get_db()
        conn.execute(
            "INSERT INTO monitor_log(msg,level,ticker,ts) VALUES(?,?,?,?)",
            (msg, level, ticker, ts))
        # Pastreaza ultimele 100.000 intrari (tot istoricul operational)
        conn.execute(
            "DELETE FROM monitor_log WHERE id NOT IN "
            "(SELECT id FROM monitor_log ORDER BY id DESC LIMIT 100000)")
        conn.commit()
    except Exception as e:
        print(f"[DB LOG ERR] {e}")
    print(f"[{level.upper()}] {msg}")

def get_monitor_log(limit=50):
    """Returneaza log-ul din cache memorie (rapid) sau DB la startup."""
    with _monitor_log_lock:
        if _monitor_log_cache:
            return _monitor_log_cache[:limit]
    # Fallback la DB (la restart inainte ca cache-ul sa se umple)
    try:
        conn = get_db()
        rows = conn.execute(
            "SELECT * FROM monitor_log ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [{"msg": r["msg"], "level": r["level"],
                 "ticker": r["ticker"], "time": r["ts"]} for r in rows]
    except Exception:
        return []

def _load_monitor_log_cache():
    """La startup, incarca ultimele 200 intrari din DB in cache."""
    global _monitor_log_cache
    try:
        conn = get_db()
        rows = conn.execute(
            "SELECT * FROM monitor_log ORDER BY id DESC LIMIT 200").fetchall()
        with _monitor_log_lock:
            _monitor_log_cache = [{"msg": r["msg"], "level": r["level"],
                                   "ticker": r["ticker"], "time": r["ts"]} for r in rows]
        print(f"[DB] Incarcat {len(_monitor_log_cache)} intrari log din DB")
    except Exception as e:
        print(f"[DB] Eroare incarcare log: {e}")

# ── Notified sessions (SQLite) ─────────────────────────────────
def is_session_notified(session_key):
    conn = get_db()
    row  = conn.execute(
        "SELECT 1 FROM notified_sessions WHERE session_key=?", (session_key,)).fetchone()
    return row is not None

def mark_session_notified(session_key):
    conn = get_db()
    conn.execute(
        "INSERT OR REPLACE INTO notified_sessions(session_key,notified_at) VALUES(?,?)",
        (session_key, datetime.now().isoformat()))
    # Curata sesiuni mai vechi de 90 zile (evita re-trimitere briefinguri)
    conn.execute(
        "DELETE FROM notified_sessions WHERE notified_at < ?",
        ((datetime.now() - timedelta(days=90)).isoformat(),))
    conn.commit()

# ── Market state (SQLite) ──────────────────────────────────────
def get_market_state(ticker):
    """Returneaza (was_open: bool, session_open_price: float|None)"""
    conn = get_db()
    row  = conn.execute(
        "SELECT was_open, session_open_price FROM market_state WHERE ticker=?",
        (ticker,)).fetchone()
    if row is None:
        return None, None  # necunoscut (prima rulare)
    return bool(row["was_open"]), row["session_open_price"]

def set_market_state(ticker, is_open, session_open_price=None):
    conn = get_db()
    conn.execute(
        """INSERT OR REPLACE INTO market_state(ticker,was_open,session_open_price,updated_at)
           VALUES(?,?,?,?)""",
        (ticker, 1 if is_open else 0,
         session_open_price,
         datetime.now().isoformat()))
    conn.commit()

# ── Alert cooldowns (SQLite) ───────────────────────────────────
ALERT_COOLDOWNS = {
    "SUDDEN_MOVE":      15 * 60,   # 15 minute
    "MANIPULATION":     20 * 60,   # 20 minute
    "V_SHAPE":          20 * 60,
    "AI_ANALYSIS":       5 * 60,   # 5 minute
    "SIGNAL":           10 * 60,
}

def can_send_alert(ticker, alert_type):
    """True daca nu a fost trimis un alert similar recent (cooldown)."""
    cooldown = ALERT_COOLDOWNS.get(alert_type, 0)
    if cooldown == 0: return True
    conn = get_db()
    row  = conn.execute(
        "SELECT last_sent FROM alert_cooldowns WHERE ticker=? AND alert_type=?",
        (ticker, alert_type)).fetchone()
    if row is None: return True
    return (time.time() - row["last_sent"]) >= cooldown

def mark_alert_sent(ticker, alert_type):
    conn = get_db()
    conn.execute(
        "INSERT OR REPLACE INTO alert_cooldowns(ticker,alert_type,last_sent) VALUES(?,?,?)",
        (ticker, alert_type, time.time()))
    conn.commit()


# ─────────────────────────────────────────────────────────────
#  CONFIG
# ─────────────────────────────────────────────────────────────
DEFAULT_CFG = {
    "anthropic_key": "", "openai_key": "", "deepseek_key": "",
    "telegram_bot_token": "",  # Alpha Vantage eliminat (inlocuit cu Finnhub /indicator)
    "finnhub_key":    "",   # finnhub.io — gratuit 60 req/min (insider, earnings, sentiment)
    "fmp_key":        "",   # financialmodelingprep.com — fundamentale
    "twelvedata_key": "",   # twelvedata.com — gratuit 800 req/zi, indicatori tehnici precisi
    "polygon_key":    "",   # polygon.io — gratuit 5 req/min, delayed 15min; paid=real-time
    "ollama_url": "http://localhost:11434", "ollama_model": "llama3.2",
    "active_ai": ["anthropic", "openai", "deepseek"],
    "port": 5000,
    "auto_research": True, "research_interval_min": 30,
    "monitor_interval_sec": 120,
    "manipulation_threshold": 3.0,
    "sudden_move_threshold": 1.5,
    "notify_research": True,   # trimite Telegram dupa fiecare cercetare
    "admin_token": "admin1234",  # token pentru login interfata web admin
    "cycle_analysis": True,      # trimite analiza KB la fiecare ciclu de monitorizare
    # ── Acces Extern & Notificari ─────────────────────────────────────────────
    "external_url": "",          # URL public (Cloudflare/ngrok) ex: https://abc.trycloudflare.com
    "notification_tg_id": "",    # Chat ID Telegram pentru notificari sistem (link mobil etc.)
    # ── TradingView ───────────────────────────────────────────────────────────
    "tv_sessionid":      "",
    # ── Finviz Elite (optional) ───────────────────────────────────────────────
    "finviz_api_key": "",   # Finviz Elite API key (uuid format: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx)
    "finviz_email":    "",   # email cont Finviz (legacy, nu mai e necesar cu API key)
    "finviz_password": "",   # parola cont Finviz (legacy)      # sessionid din cookies browser (F12 → Cookies → www.tradingview.com)
    "tv_sessionid_sign": "",      # sessionid_sign (optional, creste compatibilitatea)
    # ── Servicii Enable/Disable ───────────────────────────────────────────────
    "services_enabled": {},       # ex: {"polygon": false, "deepseek": false}
    "auto_trade_threshold": 65,   # scor minim pentru auto-trade Alpaca
    "auto_watchlist_threshold": 50,# scor minim pentru auto-add watchlist
}

_cfg_cache      = None
_cfg_cache_time = 0.0

def _clean_api_key(raw: str) -> str:
    """
    Curata o cheie API de prefixe accidentale.
    Accepta formate ca:
      - 'sk-ant-api03-...'             → 'sk-ant-api03-...'  (OK)
      - 'ANTHROPIC_API_KEY=sk-ant-...' → 'sk-ant-...'        (fix)
      - 'export ANTHROPIC=sk-ant-...'  → 'sk-ant-...'        (fix)
      - 'Bearer sk-ant-...'            → 'sk-ant-...'        (fix)
    """
    import re as _re
    raw = str(raw or "").strip()
    if not raw:
        return raw
    # Elimina prefix 'export KEY_NAME=' sau 'KEY_NAME='
    raw = _re.sub(r'^export\s+[A-Z_]+\s*=\s*', '', raw, flags=_re.IGNORECASE)
    raw = _re.sub(r'^[A-Z_]{3,50}\s*=\s*', '', raw)
    # Elimina prefix 'Bearer '
    raw = _re.sub(r'^Bearer\s+', '', raw, flags=_re.IGNORECASE)
    return raw.strip().strip('"').strip("'")

def cfg():
    """Config cu cache 30s — evita citire disc la fiecare ciclu"""
    global _cfg_cache, _cfg_cache_time
    now = time.time()
    if _cfg_cache is not None and now - _cfg_cache_time < 30:
        return _cfg_cache
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE) as f:
                data = {**DEFAULT_CFG, **json.load(f)}
            av_keys = data.get("alphavantage_keys", []) or []
            if isinstance(av_keys, str):
                av_keys = [x.strip() for x in av_keys.replace("\n", ",").split(",") if x.strip()]
            if data.get("alphavantage_key"):
                av_keys = [str(data.get("alphavantage_key")).strip()] + av_keys
            # dedup + sanitizare
            seen = set()
            clean = []
            for k in av_keys:
                k = str(k).strip()
                if not k or k in seen:
                    continue
                seen.add(k)
                clean.append(k)
            data["alphavantage_keys"] = clean
            if clean and not str(data.get("alphavantage_key", "")).strip():
                data["alphavantage_key"] = clean[0]
            env_map = {
                "anthropic_key":   "ANTHROPIC_API_KEY",
                "openai_key":      "OPENAI_API_KEY",
                "deepseek_key":    "DEEPSEEK_API_KEY",
                "telegram_bot_token": "TELEGRAM_BOT_TOKEN",
                "finnhub_key":     "FINNHUB_KEY",
                "fmp_key":         "FMP_KEY",
                "alphavantage_key":"ALPHAVANTAGE_KEY",
                "twelvedata_key":  "TWELVEDATA_KEY",
                "polygon_key":     "POLYGON_KEY",
            }
            # Curata cheile din config.json (pot contine prefix accidental)
            for ck in env_map:
                if data.get(ck):
                    data[ck] = _clean_api_key(str(data[ck]))
            for ck, ev in env_map.items():
                vv = os.getenv(ev, "").strip()
                if vv:
                    data[ck] = _clean_api_key(vv)
            env_pool = os.getenv("ALPHAVANTAGE_KEYS", "").strip()
            if env_pool:
                pool = [x.strip() for x in env_pool.replace("\n", ",").split(",") if x.strip()]
                if pool:
                    data["alphavantage_keys"] = list(dict.fromkeys(pool))
                    data["alphavantage_key"] = data["alphavantage_keys"][0]
            _cfg_cache      = data
            _cfg_cache_time = now
            return data
        except Exception: pass
    _cfg_cache      = dict(DEFAULT_CFG)
    _cfg_cache_time = now
    return _cfg_cache

def save_cfg(c):
    global _cfg_cache, _cfg_cache_time
    _cfg_cache = None   # Invalideaza cache-ul
    # Curata cheile API inainte de salvare
    _api_key_fields = {
        "anthropic_key", "openai_key", "deepseek_key",
        "finnhub_key", "fmp_key",
        "twelvedata_key", "polygon_key",
    }
    for field in _api_key_fields:
        if c.get(field):
            c[field] = _clean_api_key(str(c[field]))
    with open(CONFIG_FILE, "w") as f:
        json.dump(c, f, indent=2)

# ─────────────────────────────────────────────────────────────
#  KNOWLEDGE BASE
# ─────────────────────────────────────────────────────────────
DEFAULT_KB = {
    "version": 5, "created": "", "last_updated": "",
    "total_concepts": 0,
    "markets": {}, "patterns": {}, "strategies": {},
    "indicators": {}, "correlations": [],
    "signals": [],
    "research_queue": [], "researched_topics": []
}

SHORT_RESEARCH_TOPICS = [
    # ════════════════════════════════════════════════════════════════
    # BLOC 1 — TEHNICA SHORT: Fundamente si mecanisme
    # ════════════════════════════════════════════════════════════════
    {"topic": "Short selling mechanics locate borrow margin interest overnight broker complete guide",
     "market": "ALL", "priority": 0, "category": "short_fundamentals"},
    {"topic": "Short selling rules PDT rule 25000 minimum TradeZero Interactive Brokers locate",
     "market": "ALL", "priority": 0, "category": "short_fundamentals"},
    {"topic": "Short squeeze mechanics detection avoidance high short interest float rotation",
     "market": "ALL", "priority": 0, "category": "short_risk"},
    {"topic": "Short selling CFD Europe vs US locate borrow differences overnight fees risks",
     "market": "ALL", "priority": 0, "category": "short_fundamentals"},
    {"topic": "Hard to borrow HTB stocks short availability daily list cost calculation",
     "market": "ALL", "priority": 0, "category": "short_risk"},
    # ════════════════════════════════════════════════════════════════
    # BLOC 2 — PATTERN-URI SHORT DAN TOMA + GENERALE
    # ════════════════════════════════════════════════════════════════
    {"topic": "Bounce and short pattern 30% rise from open first 2 hours entry stop target",
     "market": "ALL", "priority": 0, "category": "short_patterns"},
    {"topic": "Gap and go short 70% premarket gap then 15% push at open short entry rules",
     "market": "ALL", "priority": 0, "category": "short_patterns"},
    {"topic": "Parabolic short 500% rise 10 days entry at 50% retracement market maker reset",
     "market": "ALL", "priority": 0, "category": "short_patterns"},
    {"topic": "Double top intraday short volume confirmation market maker mechanics entry",
     "market": "ALL", "priority": 0, "category": "short_patterns"},
    {"topic": "Engulf short massive volume first 5 minutes float under 5M 8M cumulative",
     "market": "ALL", "priority": 0, "category": "short_patterns"},
    {"topic": "Midday rise short 50% from 11AM pattern Monday Friday market maker absence",
     "market": "ALL", "priority": 0, "category": "short_patterns"},
    {"topic": "Dual resistance breakdown short two 5-month consolidations 300% spike entry",
     "market": "ALL", "priority": 0, "category": "short_patterns"},
    {"topic": "1-2-3 wave short three peaks 60% each declining volume 500% total soclu target",
     "market": "ALL", "priority": 0, "category": "short_patterns"},
    {"topic": "Dead cat bounce short failed recovery after large drop statistics entry rules",
     "market": "ALL", "priority": 0, "category": "short_patterns"},
    {"topic": "Bear flag short breakdown continuation pattern volume entry confirmation",
     "market": "ALL", "priority": 0, "category": "short_patterns"},
    {"topic": "Head and shoulders short pattern neckline break volume target calculation",
     "market": "ALL", "priority": 0, "category": "short_patterns"},
    {"topic": "Descending triangle short breakdown statistics target volume confirmation",
     "market": "ALL", "priority": 0, "category": "short_patterns"},
    # ════════════════════════════════════════════════════════════════
    # BLOC 3 — SELECTIE ACTIUNI PENTRU SHORT
    # ════════════════════════════════════════════════════════════════
    {"topic": "Premarket stock selection short price 3-20 volume 7500 market cap 100-200M float 3-20M",
     "market": "ALL", "priority": 0, "category": "short_selection"},
    {"topic": "Float rotation short signal above 5x imminent drop statistics prediction",
     "market": "ALL", "priority": 0, "category": "short_selection"},
    {"topic": "Small cap short selling market cap under 500M best candidates statistics patterns",
     "market": "ALL", "priority": 0, "category": "short_selection"},
    {"topic": "Biotech stocks short FDA catalyst high volatility specific rules statistics",
     "market": "ALL", "priority": 0, "category": "short_selection"},
    {"topic": "SPAC stocks short post-merger decline patterns statistics entry timing",
     "market": "ALL", "priority": 0, "category": "short_selection"},
    {"topic": "Offering dilution short signal secondary offering discount triggers decline",
     "market": "ALL", "priority": 0, "category": "short_selection"},
    {"topic": "Reverse split stocks short avoid reasons financial distress signal",
     "market": "ALL", "priority": 0, "category": "short_selection"},
    {"topic": "Finviz scanner short candidates setup filters volume market cap float criteria",
     "market": "ALL", "priority": 0, "category": "short_selection"},
    # ════════════════════════════════════════════════════════════════
    # BLOC 4 — TIMING SI PIATA PENTRU SHORT
    # ════════════════════════════════════════════════════════════════
    {"topic": "Best time of day short selling first 2 hours opening range statistics results",
     "market": "ALL", "priority": 0, "category": "short_timing"},
    {"topic": "Monday Friday best days short selling market maker absence patterns",
     "market": "ALL", "priority": 0, "category": "short_timing"},
    {"topic": "End of month short selling market maker rebalancing window last 3 days",
     "market": "ALL", "priority": 0, "category": "short_timing"},
    {"topic": "November February high volume short season market cycles statistics",
     "market": "ALL", "priority": 0, "category": "short_timing"},
    {"topic": "Summer low volume short selling reduced position size risk adjustment",
     "market": "ALL", "priority": 0, "category": "short_timing"},
    # ════════════════════════════════════════════════════════════════
    # BLOC 5 — RISK MANAGEMENT SHORT
    # ════════════════════════════════════════════════════════════════
    {"topic": "Short position stop loss above recent high candle 1% risk per trade rule",
     "market": "ALL", "priority": 0, "category": "short_risk"},
    {"topic": "Short position sizing Kelly criterion 1% daily 5% max loss capital rules",
     "market": "ALL", "priority": 0, "category": "short_risk"},
    {"topic": "Short squeeze escape rapidly: how to exit position when squeeze starts",
     "market": "ALL", "priority": 0, "category": "short_risk"},
    {"topic": "Profit taking short trades 50% range target partial close discipline rules",
     "market": "ALL", "priority": 0, "category": "short_risk"},
    {"topic": "After big profit day inhibit trading 2 days risk management psychology",
     "market": "ALL", "priority": 0, "category": "short_risk"},
    # ════════════════════════════════════════════════════════════════
    # BLOC 6 — SHORT PE PIETE SPECIFICE
    # ════════════════════════════════════════════════════════════════
    {"topic": "Gold XAU short selling when to short overbought signals manipulation patterns",
     "market": "GOLD", "priority": 0, "category": "short_markets"},
    {"topic": "US30 Dow Jones short futures YM manipulation overbought institutional rejection",
     "market": "US30", "priority": 0, "category": "short_markets"},
    {"topic": "NASDAQ NQ futures short patterns fake breakouts stop hunts manipulation",
     "market": "NASDAQ", "priority": 0, "category": "short_markets"},
    {"topic": "Bitcoin crypto short funding rate squeeze detection entry timing patterns",
     "market": "BTCUSD", "priority": 0, "category": "short_markets"},
    {"topic": "SP500 ES futures short institutional rejection patterns manipulation",
     "market": "SP500", "priority": 0, "category": "short_markets"},
    # ════════════════════════════════════════════════════════════════
    # BLOC 7 — MANIPULARE DETECTIE (esential pentru short)
    # ════════════════════════════════════════════════════════════════
    {"topic": "Market maker short manipulation trap: how MM traps shorts then squeezes",
     "market": "ALL", "priority": 0, "category": "short_manipulation"},
    {"topic": "Fake breakout detection short volume confirmation avoid false signals",
     "market": "ALL", "priority": 0, "category": "short_manipulation"},
    {"topic": "Pump and dump short entry timing after parabolic rise statistics",
     "market": "ALL", "priority": 0, "category": "short_manipulation"},
    {"topic": "Dark pool short signals institutional selling pressure detection methods",
     "market": "ALL", "priority": 0, "category": "short_manipulation"},
    {"topic": "Options put flow short confirmation unusual activity signals entry",
     "market": "ALL", "priority": 0, "category": "short_manipulation"},
    {"topic": "SEC halt circuit breaker short opportunity trading rules after halt",
     "market": "ALL", "priority": 0, "category": "short_manipulation"},
    # ════════════════════════════════════════════════════════════════
    # BLOC 8 — PSIHOLOGIE SHORT
    # ════════════════════════════════════════════════════════════════
    {"topic": "Short selling psychology fear greed FOMO discipline consistency rules",
     "market": "ALL", "priority": 0, "category": "short_psychology"},
    {"topic": "Short seller mistakes chasing setups revenge trading avoiding common errors",
     "market": "ALL", "priority": 0, "category": "short_psychology"},
    {"topic": "Trading journal short trades tracking patterns performance improvement",
     "market": "ALL", "priority": 0, "category": "short_psychology"},
]

OTHER_MARKET_TOPICS = [
    # ── GOLD ──
    {"topic": "Gold XAU/USD long short trading strategies complete patterns", "market": "GOLD", "priority": 1},
    {"topic": "Gold manipulation pump dump DXY correlation detection", "market": "GOLD", "priority": 1},
    {"topic": "Gold technical patterns key levels support resistance", "market": "GOLD", "priority": 1},
    {"topic": "Gold futures GC=F seasonality fundamental analysis", "market": "GOLD", "priority": 2},
    # ── US30 ──
    {"topic": "US30 Dow Jones scalping swing trading complete strategies", "market": "US30", "priority": 1},
    {"topic": "US30 manipulation institutional moves market maker detection", "market": "US30", "priority": 1},
    {"topic": "US30 key levels support resistance technical patterns", "market": "US30", "priority": 1},
    {"topic": "Dow Jones economic calendar Fed rates impact trading", "market": "US30", "priority": 2},
    # ── NASDAQ ──
    {"topic": "NASDAQ NQ scalping strategies complete 1-5 min patterns", "market": "NASDAQ", "priority": 1},
    {"topic": "NASDAQ smart money order blocks fair value gaps ICT", "market": "NASDAQ", "priority": 1},
    {"topic": "NASDAQ manipulation fake breakouts stop hunts patterns", "market": "NASDAQ", "priority": 1},
    {"topic": "NASDAQ opening range ORB VWAP institutional levels", "market": "NASDAQ", "priority": 2},
    # ── SP500 ──
    {"topic": "SP500 ES futures trading strategies scalping swing", "market": "SP500", "priority": 1},
    {"topic": "SP500 OpEx week patterns market maker manipulation", "market": "SP500", "priority": 2},
    # ── FOREX ──
    {"topic": "EURUSD trading strategies manipulation liquidity sweeps", "market": "EURUSD", "priority": 1},
    {"topic": "GBPUSD scalping swing trading patterns manipulation", "market": "GBPUSD", "priority": 1},
    {"topic": "Forex smart money concepts order blocks killzones", "market": "EURUSD", "priority": 1},
    {"topic": "Forex session London New York overlap timing patterns", "market": "EURUSD", "priority": 2},
    # ── CRYPTO ──
    {"topic": "Bitcoin BTC trading strategies on-chain signals complete", "market": "BTCUSD", "priority": 1},
    {"topic": "Bitcoin manipulation pump dump detection funding rate", "market": "BTCUSD", "priority": 1},
    {"topic": "Crypto market structure BOS CHoCH manipulation", "market": "BTCUSD", "priority": 2},
    # ── CRUDE OIL ──
    {"topic": "Crude oil WTI CL=F trading strategies manipulation", "market": "CRUDE_OIL", "priority": 1},
    {"topic": "Oil OPEC supply demand fundamental trading signals", "market": "CRUDE_OIL", "priority": 2},
    # ── INDICATORI ──
    {"topic": "RSI divergence manipulation detection all markets", "market": "ALL", "priority": 1},
    {"topic": "Volume anomaly detection institutional manipulation", "market": "ALL", "priority": 1},
    {"topic": "VWAP institutional levels manipulation detection", "market": "ALL", "priority": 1},
    {"topic": "MACD crossover manipulation histogram divergence", "market": "ALL", "priority": 1},
    {"topic": "ICT order blocks fair value gaps killzones complete", "market": "ALL", "priority": 1},
    {"topic": "Risk management position sizing capital preservation", "market": "ALL", "priority": 1},
    {"topic": "Wyckoff accumulation distribution manipulation stages", "market": "ALL", "priority": 2},
    {"topic": "ATR stop loss volatility position sizing adjustment", "market": "ALL", "priority": 2},
]


def build_research_queue():
    """
    Queue cu PRIORITIZARE STRICTA:
      Priority 0 = SHORT topics  -> studiate INTAI, mereu
      Priority 1 = Piete principale -> studiate cand nu e short nerezolvat
      Priority 2 = Suplimentar   -> studiate ultimele

    Short trading = prioritatea absoluta a botului.
    Celelalte piete sunt studiate cand nu exista topic short nerezolvat.
    """
    return SHORT_RESEARCH_TOPICS + OTHER_MARKET_TOPICS
# ── Cache KB in memorie — evita citire JSON la fiecare apel ─────────────────
_kb_cache       = None
_kb_cache_mtime = 0.0
_kb_cache_lock  = threading.Lock()

def load_kb():
    global _kb_cache, _kb_cache_mtime
    with _kb_cache_lock:
        # Reincarca din fisier doar daca s-a modificat (sau prima oara)
        try:
            mtime = os.path.getmtime(KB_FILE) if os.path.exists(KB_FILE) else 0
        except Exception:
            mtime = 0
        if _kb_cache is not None and mtime == _kb_cache_mtime:
            return _kb_cache   # returneaza din cache fara I/O

    if os.path.exists(KB_FILE):
        try:
            with open(KB_FILE) as f:
                kb = json.load(f)
            # Asigura ca structurile necesare exista (fara sa le reseteze)
            if "strategies"        not in kb: kb["strategies"]        = {}
            if "patterns"          not in kb: kb["patterns"]          = {}
            if "indicators"        not in kb: kb["indicators"]        = {}
            if "correlations"      not in kb: kb["correlations"]      = []
            if "researched_topics" not in kb: kb["researched_topics"] = []
            if "markets"           not in kb: kb["markets"]           = {}
            for m in ["NASDAQ","US30","GOLD","EURUSD","GBPUSD","BTCUSD","CRUDE_OIL","SP500"]:
                if m not in kb["markets"]:
                    kb["markets"][m] = {"name": m, "concepts": [], "last_researched": None, "signals": []}
            # Reconstruieste queue DOAR daca e gol (pastreaza topicurile ramase)
            if not kb.get("research_queue"):
                done = set(kb.get("researched_topics", []))
                kb["research_queue"] = [t for t in build_research_queue()
                                        if t["topic"] not in done]
            with _kb_cache_lock:
                _kb_cache = kb
                _kb_cache_mtime = mtime
            return kb
        except Exception as e:
            print(f"[KB] Eroare la incarcare: {e} — incerc backup...")
            # Incearca ultimul backup
            backup_dir = os.path.join(BASE, "backups")
            if os.path.exists(backup_dir):
                backups = sorted([f for f in os.listdir(backup_dir)
                                  if f.startswith("kb_") and f.endswith(".json")])
                for bfile in reversed(backups):
                    bpath = os.path.join(backup_dir, bfile)
                    try:
                        with open(bpath, encoding="utf-8") as bf:
                            kb = json.load(bf)
                        print(f"[KB] Restaurat din backup: {bfile}")
                        save_kb(kb)  # rescrie fisierul principal
                        return kb
                    except: continue
            # Incearca si copia permanenta din data/
            if os.path.exists(KB_FILE2):
                try:
                    with open(KB_FILE2, encoding="utf-8") as kf2:
                        kb = json.load(kf2)
                    print("[KB] Restaurat din copia permanenta data/knowledge_base_permanent.json")
                    save_kb(kb)
                    return kb
                except Exception: pass
            print("[KB] Niciun backup disponibil — creez KB nou")

    # Fisier principal inexistent — incearca copia permanenta
    if os.path.exists(KB_FILE2):
        try:
            with open(KB_FILE2, encoding="utf-8") as kf2:
                kb = json.load(kf2)
            print("[KB] Incarcat din copia permanenta data/knowledge_base_permanent.json")
            save_kb(kb)  # rescrie fisierul principal
            return kb
        except Exception: pass

    # Nici copia nu exista — creeaza de la zero
    kb = dict(DEFAULT_KB)
    kb["created"] = datetime.now().isoformat()
    for m in ["NASDAQ","US30","GOLD","EURUSD","GBPUSD","BTCUSD","CRUDE_OIL","SP500"]:
        kb["markets"][m] = {"name": m, "concepts": [], "last_researched": None, "signals": []}
    kb["research_queue"] = build_research_queue()
    save_kb(kb)
    return kb

def save_kb(kb):
    global _kb_cache, _kb_cache_mtime
    kb["last_updated"] = datetime.now().isoformat()
    kb["total_concepts"] = (
        len(kb.get("patterns", {})) +
        len(kb.get("strategies", {})) +
        len(kb.get("indicators", {})) +
        sum(len(v.get("concepts", [])) for v in kb.get("markets", {}).values())
    )
    # Salveaza fisierul principal
    tmp = KB_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(kb, f, indent=2, ensure_ascii=False)
    # Muta atomic (nu lasa fisierul corupt daca se intrerupe curentul)
    import shutil
    shutil.move(tmp, KB_FILE)
    # Actualizeaza cache-ul in memorie
    global _kb_cache, _kb_cache_mtime
    try:
        with _kb_cache_lock:
            _kb_cache = kb
            _kb_cache_mtime = os.path.getmtime(KB_FILE)
    except Exception:
        pass
    # Salveaza si copia permanenta in data/
    try:
        import shutil as _sh
        _sh.copy2(KB_FILE, KB_FILE2)
    except Exception: pass
    # Backup zilnic in backups/kb_YYYY-MM-DD.json
    backup_name = datetime.now().strftime("kb_%Y-%m-%d.json")
    backup_path = os.path.join(BASE, "backups", backup_name)
    if not os.path.exists(backup_path):
        shutil.copy2(KB_FILE, backup_path)
        # Pastreaza TOATE backup-urile — istoricul KB e pretios
        # (daca vrei sa limitezi spatiul, sterge manual din folderul backups/)


def _merge_kb_payload(current: dict, legacy: dict) -> dict:
    """Merge non-destructiv: pastreaza ce exista si adauga ce lipseste."""
    stats = {"patterns_added": 0, "strategies_added": 0, "indicators_added": 0,
             "markets_concepts_added": 0, "signals_added": 0, "correlations_added": 0}

    for section in ("patterns", "strategies", "indicators"):
        cur = current.setdefault(section, {})
        old = legacy.get(section, {})
        if isinstance(old, dict):
            for k, v in old.items():
                if k not in cur:
                    cur[k] = v
                    stats[f"{section}_added"] = stats.get(f"{section}_added", 0) + 1

    cur_markets = current.setdefault("markets", {})
    old_markets = legacy.get("markets", {})
    if isinstance(old_markets, dict):
        for mkey, mval in old_markets.items():
            if mkey not in cur_markets:
                cur_markets[mkey] = mval
                stats["markets_concepts_added"] += len((mval or {}).get("concepts", []) or [])
                continue
            cur_concepts = cur_markets[mkey].setdefault("concepts", [])
            cur_seen = {str(c.get("topic", c)).strip().lower() for c in cur_concepts if c}
            for concept in (mval or {}).get("concepts", []) or []:
                ckey = str(concept.get("topic", concept)).strip().lower() if isinstance(concept, dict) else str(concept).strip().lower()
                if ckey and ckey not in cur_seen:
                    cur_concepts.append(concept)
                    cur_seen.add(ckey)
                    stats["markets_concepts_added"] += 1

    cur_signals = current.setdefault("signals", [])
    old_signals = legacy.get("signals", [])
    if isinstance(old_signals, list):
        seen = {json.dumps(s, sort_keys=True, ensure_ascii=False) for s in cur_signals}
        for s in old_signals:
            sig = json.dumps(s, sort_keys=True, ensure_ascii=False)
            if sig not in seen:
                cur_signals.append(s)
                seen.add(sig)
                stats["signals_added"] += 1

    cur_corr = current.setdefault("correlations", [])
    old_corr = legacy.get("correlations", [])
    if isinstance(old_corr, list):
        seen = {json.dumps(c, sort_keys=True, ensure_ascii=False) for c in cur_corr}
        for c in old_corr:
            ck = json.dumps(c, sort_keys=True, ensure_ascii=False)
            if ck not in seen:
                cur_corr.append(c)
                seen.add(ck)
                stats["correlations_added"] += 1

    cur_done = set(current.setdefault("researched_topics", []))
    old_done = legacy.get("researched_topics", [])
    if isinstance(old_done, list):
        for t in old_done:
            if t not in cur_done:
                current["researched_topics"].append(t)
                cur_done.add(t)

    # Reface queue pastrand topicurile deja cercetate eliminate
    done = set(current.get("researched_topics", []))
    rq = current.get("research_queue", []) or []
    rq_topics = {x.get("topic") for x in rq if isinstance(x, dict)}
    for item in build_research_queue():
        topic = item.get("topic")
        if topic and topic not in done and topic not in rq_topics:
            rq.append(item)
            rq_topics.add(topic)
    current["research_queue"] = rq
    return stats

# ─────────────────────────────────────────────────────────────
#  RESEARCH LOG
# ─────────────────────────────────────────────────────────────
def load_log():
    if os.path.exists(LOG_FILE):
        try:
            with open(LOG_FILE) as f: return json.load(f)
        except Exception: pass
    return {"entries": []}

def append_log(entry):
    log = load_log()
    log["entries"].insert(0, {**entry, "time": datetime.now().isoformat()})
    log["entries"] = log["entries"][:300]
    with open(LOG_FILE, "w", encoding="utf-8") as f:
        json.dump(log, f, indent=2, ensure_ascii=False)

# ─────────────────────────────────────────────────────────────
#  WATCHLIST
# ─────────────────────────────────────────────────────────────
_wl_cache       = None
_wl_cache_mtime = 0.0
_wl_cache_lock  = threading.Lock()

def load_watchlist():
    """
    Incarca watchlist-ul din data/watchlist.json.
    Daca fisierul lipseste sau e gol, incearca sa-l reconstruiasca
    din imports/watchlist.json (scris de trading.py).
    Cache 5s — previne citiri excesive disk dar preia modificarile rapid.
    """
    global _wl_cache, _wl_cache_mtime
    with _wl_cache_lock:
        try:
            mtime = os.path.getmtime(WATCHLIST_FILE) if os.path.exists(WATCHLIST_FILE) else 0
        except Exception:
            mtime = 0
        if _wl_cache is not None and mtime == _wl_cache_mtime and mtime > 0:
            return _wl_cache

    # ── Incearca data/watchlist.json ─────────────────────────────────────────
    if os.path.exists(WATCHLIST_FILE):
        try:
            with open(WATCHLIST_FILE, encoding="utf-8") as f:
                data = json.load(f)
            stocks = data.get("stocks", []) if isinstance(data, dict) else []
            if stocks:  # are date reale — returneaza
                with _wl_cache_lock:
                    _wl_cache = data
                    _wl_cache_mtime = mtime
                return data
        except Exception as e:
            add_monitor_log(f"[Watchlist] Eroare citire data/watchlist.json: {e}", "error")

    # ── Fallback: imports/watchlist.json (scris de trading.py) ───────────────
    if os.path.exists(IMPORT_WATCHLIST_FILE):
        try:
            with open(IMPORT_WATCHLIST_FILE, encoding="utf-8") as f:
                raw = json.load(f)
            if isinstance(raw, list):
                items = raw
            elif isinstance(raw, dict):
                items = raw.get("stocks", raw.get("watchlist", []))
            else:
                items = []

            if items:
                add_monitor_log(
                    f"[Watchlist] Reconstruit din imports/watchlist.json ({len(items)} tickere)",
                    "info"
                )
                stocks = []
                for item in items:
                    t = str(item.get("ticker", "")).strip().upper()
                    if not t:
                        continue
                    stocks.append({
                        "ticker":      t,
                        "type":        str(item.get("type", "WATCH")).upper(),
                        "telegram_id": str(item.get("telegram_id", "")),
                        "notes":       str(item.get("notes", "")),
                        "market_type": str(item.get("market_type", "")).lower(),
                        "tags":        str(item.get("tags", "")),
                        "entry_price": item.get("entry_price"),
                        "stop_loss":   item.get("stop_loss"),
                        "take_profit": item.get("take_profit"),
                        "float_shares":item.get("float_shares", 0),
                        "volume":      item.get("volume", 0),
                        "added":       item.get("added", datetime.now().isoformat()),
                        "last_price":  None, "last_analysis": None,
                        "last_analysis_time": 0, "alerts_sent": 0, "active": True,
                        "source": item.get("source", "trading_bot"),
                    })
                wl = {"stocks": stocks}
                save_watchlist(wl)   # salveaza in data/watchlist.json
                return wl
        except Exception as e:
            add_monitor_log(f"[Watchlist] Eroare imports/watchlist.json: {e}", "error")

    return {"stocks": []}

def save_watchlist(wl):
    global _wl_cache, _wl_cache_mtime
    with open(WATCHLIST_FILE, "w", encoding="utf-8") as f:
        json.dump(wl, f, indent=2, ensure_ascii=False)
    with _wl_cache_lock:
        _wl_cache = wl
        try:
            _wl_cache_mtime = os.path.getmtime(WATCHLIST_FILE)
        except Exception:
            _wl_cache_mtime = 0

def parse_import(content, fmt):
    stocks = []
    try:
        if fmt == "json":
            items = json.loads(content)
            for item in items:
                t = str(item.get("ticker", "")).strip().upper()
                if not t: continue
                stocks.append({
                    "ticker":      t,
                    "type":        str(item.get("type", "WATCH")).upper(),
                    "telegram_id": str(item.get("telegram_id", "")),
                    "notes":       str(item.get("notes", "")),
                    "added":       datetime.now().isoformat(),
                    "last_price":  None, "last_analysis": None,
                    "last_analysis_time": 0, "alerts_sent": 0, "active": True,
                })
        elif fmt == "csv":
            reader = csv.DictReader(io.StringIO(content))
            for row in reader:
                t = str(row.get("ticker", row.get("TICKER", ""))).strip().upper()
                if not t or t.startswith("#"): continue
                stocks.append({
                    "ticker":      t,
                    "type":        str(row.get("type", row.get("TYPE", "WATCH"))).upper(),
                    "telegram_id": str(row.get("telegram_id", row.get("TELEGRAM_ID", ""))),
                    "notes":       str(row.get("notes", row.get("NOTES", ""))),
                    "added":       datetime.now().isoformat(),
                    "last_price":  None, "last_analysis": None,
                    "last_analysis_time": 0, "alerts_sent": 0, "active": True,
                })
        elif fmt == "txt":
            for line in content.splitlines():
                line = line.strip()
                if not line or line.startswith("#"): continue
                parts = line.split()
                if not parts: continue
                ticker = parts[0].upper()
                stype  = parts[1].upper() if len(parts) > 1 else "WATCH"
                tg_id  = parts[2]         if len(parts) > 2 else ""
                notes  = " ".join(parts[3:]) if len(parts) > 3 else ""
                stocks.append({
                    "ticker": ticker, "type": stype,
                    "telegram_id": tg_id, "notes": notes,
                    "added": datetime.now().isoformat(),
                    "last_price": None, "last_analysis": None,
                    "last_analysis_time": 0, "alerts_sent": 0, "active": True,
                })
    except Exception as e:
        print(f"[PARSE ERROR] {e}")
    return stocks

# ─────────────────────────────────────────────────────────────
#  PRICE HISTORY + MANIPULARE  (foloseste SQLite)
# ─────────────────────────────────────────────────────────────
def detect_manipulation(ticker, price):
    signals = []
    pts = get_price_points(ticker, 50)
    if len(pts) < 10: return signals

    prices = [p["p"] for p in pts[-50:]]
    avg20  = sum(prices[-20:]) / len(prices[-20:]) if len(prices) >= 20 else sum(prices) / len(prices)
    curr   = prices[-1]
    spike  = abs((curr - avg20) / avg20 * 100) if avg20 else 0

    if spike > 5:
        signals.append({"type": "PUMP_DUMP_SPIKE",
            "severity": "HIGH" if spike > 10 else "MEDIUM",
            "detail": f"Pret deviat {spike:.1f}% fata de media 20 perioade",
            "score": min(100, int(spike * 8))})

    if len(pts) >= 3:
        last3 = [p["p"] for p in pts[-3:]]
        last3t = [p["t"] for p in pts[-3:]]
        tspan  = last3t[-1] - last3t[0]
        move   = abs(last3[-1] - last3[0]) / last3[0] * 100 if last3[0] else 0
        if tspan < 300 and move > 2:
            signals.append({"type": "RAPID_MOVE", "severity": "HIGH",
                "detail": f"Miscare {move:.1f}% in {int(tspan/60)} minute",
                "score": min(100, int(move * 15))})

    if len(prices) >= 10:
        mid      = prices[-5:]
        peak_idx = mid.index(max(mid))
        if 0 < peak_idx < len(mid) - 1:
            rise = (max(mid) - mid[0])  / mid[0]  * 100 if mid[0] else 0
            fall = (max(mid) - mid[-1]) / max(mid) * 100 if max(mid) else 0
            if rise > 2 and fall > 1.5:
                signals.append({"type": "V_SHAPE_MANIPULATION", "severity": "HIGH",
                    "detail": f"Pattern V: urcare {rise:.1f}% + cadere {fall:.1f}%",
                    "score": min(100, int((rise + fall) * 8))})

    if spike > 3:
        signals.append({"type": "PRE_NEWS_MOVE", "severity": "MEDIUM",
            "detail": f"Miscare neobisnuita {spike:.1f}% — posibil insider",
            "score": min(100, int(spike * 6))})

    return signals

# ─────────────────────────────────────────────────────────────
#  ALERTS  (foloseste SQLite — functiile sunt definite mai sus)
# ─────────────────────────────────────────────────────────────
# ─────────────────────────────────────────────────────────────
#  TELEGRAM
# ─────────────────────────────────────────────────────────────
def send_telegram(telegram_id, message, parse_mode="HTML"):
    c     = cfg()
    token = c.get("telegram_bot_token", "")
    if not token or not telegram_id: return False, "Token sau ID lipsa"
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": telegram_id, "text": message, "parse_mode": parse_mode},
            timeout=10)
        if r.status_code == 200: return True, "OK"
        return False, r.json().get("description", "Eroare")
    except Exception as e:
        return False, str(e)

def send_telegram_photo(telegram_id, png_bytes: bytes, caption: str = ""):
    """Trimite o imagine PNG catre un chat Telegram via Bot API."""
    c     = cfg()
    token = c.get("telegram_bot_token", "")
    if not token or not telegram_id:
        return False, "Token sau ID lipsa"
    try:
        import io as _io
        r = requests.post(
            f"https://api.telegram.org/bot{token}/sendPhoto",
            data={"chat_id": telegram_id, "caption": caption, "parse_mode": "HTML"},
            files={"photo": ("chart.png", _io.BytesIO(png_bytes), "image/png")},
            timeout=15,
        )
        if r.status_code == 200:
            return True, "OK"
        return False, r.json().get("description", "Eroare")
    except Exception as e:
        return False, str(e)


def get_all_telegram_ids():
    """Returneaza lista unica de ID-uri Telegram din watchlist"""
    wl   = load_watchlist()
    ids  = set()
    for s in wl.get("stocks", []):
        tid = s.get("telegram_id", "").strip()
        if tid: ids.add(tid)
    return list(ids)

# ─────────────────────────────────────────────────────────────
#  ZONARE MANIPULARE: VERDE / GALBEN / ROSU
# ─────────────────────────────────────────────────────────────

def classify_manipulation_zone(ticker: str, price: float) -> dict:
    """
    Clasifica riscul de manipulare pe 3 zone:
      VERDE  (score 0-35):  manipulare scazuta — trimite semnal
      GALBEN (score 36-65): manipulare medie   — trimite cu avertisment si justificare
      ROSU   (score 66+):   manipulare ridicata — NU trimite, doar invata

    Returneaza: {
        "zone":         "GREEN" | "YELLOW" | "RED",
        "score":        int 0-100,
        "signals":      list[dict],
        "justification": str,   # pentru GALBEN
        "learn_note":   str,    # pentru ROSU
    }
    """
    signals = detect_manipulation(ticker, price)
    if not signals:
        return {
            "zone": "GREEN", "score": 0, "signals": [],
            "justification": "", "learn_note": ""
        }

    # Calculeaza scor agregat (media ponderata a semnalelor)
    scores = [s.get("score", 0) for s in signals]
    agg_score = int(min(100, sum(scores) / max(len(scores), 1) * 0.6 + max(scores) * 0.4))

    # Factori suplimentari din KB (daca sunt disponibili)
    try:
        pts = get_price_points(ticker, 30)
        if len(pts) >= 10:
            prices = [p["p"] for p in pts]
            # Volatilitate anormala: std/mean
            import statistics
            vol_ratio = statistics.stdev(prices) / (statistics.mean(prices) + 1e-9) * 100
            if vol_ratio > 15:
                agg_score = min(100, agg_score + 15)
            # Corelatie cu media: prea departe = suspect
            avg = statistics.mean(prices)
            dev = abs(price - avg) / (avg + 1e-9) * 100
            if dev > 20:
                agg_score = min(100, agg_score + 10)
    except Exception:
        pass

    if agg_score <= 35:
        zone = "GREEN"
        justification = ""
        learn_note    = ""
    elif agg_score <= 65:
        zone = "YELLOW"
        # Construieste justificarea pentru zona galbena
        top_sig = sorted(signals, key=lambda x: x.get("score", 0), reverse=True)[:2]
        sig_details = "; ".join([f"{s['type']} ({s.get('severity','?')}) — {s.get('detail','')}"
                                  for s in top_sig])
        justification = (
            f"⚠️ Manipulare MEDIE detectata (score {agg_score}/100)\n"
            f"Semnal: {sig_details}\n\n"
            f"📋 Recomandat:\n"
            f"  • Foloseste pozitie mica (max 30% din plan)\n"
            f"  • SL strict — nu lasa pierderile sa creasca\n"
            f"  • Confirmare necesara pe volum real inainte de intrare\n"
            f"  • Monitorizeaza activ primele 5 minute dupa intrare"
        )
        learn_note = ""
    else:
        zone = "RED"
        justification = ""
        top_sig = sorted(signals, key=lambda x: x.get("score", 0), reverse=True)[:3]
        learn_note = (
            f"[INVATARE MANIPULARE] {ticker} @ ${price:.2f} | Score={agg_score}\n"
            + "\n".join([f"  {s['type']}: {s.get('detail','')}" for s in top_sig])
        )

    return {
        "zone":         zone,
        "score":        agg_score,
        "signals":      signals,
        "justification": justification,
        "learn_note":   learn_note,
    }


def update_ticker_notes(ticker: str, new_info: str, prefix: str = "📝") -> bool:
    """
    Actualizează câmpul `notes` din watchlist (user_commands.db) pentru un ticker.
    Adaugă informația nouă la ÎNCEPUT, păstrând notele vechi (max 500 caractere total).
    Format: "[DD.MM HH:MM prefix] info_noua | note_vechi..."

    Funcționează pe TOȚI utilizatorii care au ticker-ul în watchlist.
    """
    WL_DB = os.path.join(BASE, "user_commands.db")
    if not os.path.exists(WL_DB):
        return False

    now_str  = datetime.now().strftime("%d.%m %H:%M")
    new_note = f"[{now_str} {prefix}] {new_info.strip()}"

    try:
        with sqlite3.connect(WL_DB) as conn:
            # Verifica daca tabelul exista
            tbls = {r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()}
            if "watchlist" not in tbls:
                return False

            # Gaseste toate inregistrarile pentru acest ticker
            rows = conn.execute(
                "SELECT id, notes FROM watchlist WHERE ticker=?",
                (ticker.upper(),)
            ).fetchall()

            if not rows:
                return False

            updated = 0
            for row_id, old_notes in rows:
                old_notes = (old_notes or "").strip()

                # Evita duplicate — nu adauga daca info e deja acolo
                if new_info[:30] in old_notes:
                    continue

                # Construieste nota combinata (new_note | old_notes)
                if old_notes:
                    combined = f"{new_note} | {old_notes}"
                else:
                    combined = new_note

                # Trunchiere la 500 de caractere
                if len(combined) > 500:
                    combined = combined[:497] + "..."

                conn.execute(
                    "UPDATE watchlist SET notes=?, updated_at=CURRENT_TIMESTAMP WHERE id=?",
                    (combined, row_id)
                )
                updated += 1

            if updated > 0:
                add_monitor_log(
                    f"[NoteUpdate] {ticker}: notes actualizat ({updated} intrari) — {new_info[:60]}",
                    "info", ticker
                )

            return updated > 0

    except Exception as exc:
        add_monitor_log(f"[NoteUpdate] Eroare {ticker}: {exc}", "error")
        return False


def _learn_manipulation_pattern(ticker: str, price: float, zone_result: dict):
    """
    Salveaza in KB (SQLite) informatii despre manipulare pentru invatare.
    Folosit cand zona e ROSIE — botul nu trimite semnal dar memoreaza pattern-ul.
    """
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS manipulation_learnings (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                ticker      TEXT NOT NULL,
                price       REAL,
                score       INTEGER,
                zone        TEXT,
                signals_json TEXT,
                learn_note  TEXT,
                created_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.execute("""
            INSERT INTO manipulation_learnings (ticker, price, score, zone, signals_json, learn_note)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (
            ticker, price,
            zone_result.get("score", 0),
            zone_result.get("zone", ""),
            json.dumps(zone_result.get("signals", []), ensure_ascii=False),
            zone_result.get("learn_note", ""),
        ))
        conn.commit()
        conn.close()
        # ── Actualizeaza notes in watchlist ─────────────────────────────────
        zone  = zone_result.get("zone", "")
        score = zone_result.get("score", 0)
        top_signals = zone_result.get("signals", [])[:2]
        sig_text = "; ".join(
            s.get("type", "") for s in top_signals if s.get("type")
        )
        zone_icon = {"RED": "\U0001f534", "YELLOW": "\U0001f7e1", "GREEN": "\U0001f7e2"}.get(zone, "\u26aa")
        note_text = (
            f"Manip {zone_icon}{zone} score={score} @${price:.2f}"
            + (f" [{sig_text}]" if sig_text else "")
        )
        update_ticker_notes(ticker, note_text, prefix="\U0001f9e0")

    except Exception as e:
        add_monitor_log(f"[LearnManip] Eroare salvare: {e}", "error")


def process_broadcast_queue():
    """
    Citeste imports/broadcast_queue.json, verifica manipularea per ticker si trimite:
      VERDE:  trimite mesajul original la toti chat_ids
      GALBEN: trimite cu avertisment + justificare (daca e sansa de castig)
      ROSU:   NU trimite, apeleaza _learn_manipulation_pattern()
    Sterge din coada dupa procesare.
    """
    import os as _os
    bc_path = _os.path.join("imports", "broadcast_queue.json")
    if not _os.path.exists(bc_path):
        return

    try:
        with open(bc_path) as f:
            queue = json.load(f)
    except Exception:
        return

    if not queue:
        return

    c     = cfg()
    token = c.get("telegram_bot_token", "")
    processed = []

    for item in queue:
        ticker    = item.get("ticker", "")
        price     = item.get("price",  0.0)
        msg       = item.get("message", "")
        chat_ids  = item.get("all_chat_ids", [])
        entry     = item.get("entry")
        sl        = item.get("stop_loss")
        tp        = item.get("take_profit")
        module    = item.get("module", "")

        if not ticker or not chat_ids:
            processed.append(item)
            continue

        # ── Clasifica zona de manipulare ────────────────────────────────────
        zone_result = classify_manipulation_zone(ticker, price)
        zone        = zone_result["zone"]

        add_monitor_log(
            f"[Broadcast] {ticker} @ ${price:.2f} | Zone={zone} Score={zone_result['score']}",
            "info" if zone == "GREEN" else ("learn" if zone == "RED" else "study"),
            ticker
        )

        if zone == "RED":
            # Invata din manipulare, nu trimite nimic
            _learn_manipulation_pattern(ticker, price, zone_result)
            add_monitor_log(
                f"[Broadcast] {ticker} BLOCAT (manipulare ridicata score={zone_result['score']}) — invatare salvata",
                "learn", ticker
            )
            processed.append(item)
            continue

        if zone == "YELLOW":
            # Verifica daca exista sansa reala de castig (R:R > 1.5)
            rr_ok = False
            rr_val = 0.0
            if entry and sl and tp:
                risk   = abs(entry - sl)
                reward = abs(entry - tp)
                rr_val = reward / max(risk, 1e-9)
                rr_ok  = rr_val >= 1.5

            if not rr_ok:
                # Galben fara R:R bun — nu trimite
                add_monitor_log(
                    f"[Broadcast] {ticker} GALBEN — R:R={rr_val:.1f} < 1.5, nu trimite",
                    "learn", ticker
                )
                _learn_manipulation_pattern(ticker, price, zone_result)
                processed.append(item)
                continue

            # Galben cu R:R bun — trimite cu avertisment complet
            justification = zone_result["justification"]
            yellow_msg = (
                f"⚠️ <b>SEMNAL CU RISC MEDIU — {ticker}</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"{msg}\n\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"📊 <b>R:R={rr_val:.1f}</b> — suficient pentru intrare conditionata\n\n"
                f"{justification}\n\n"
                f"🔔 <i>Manipulare MEDIE detectata de server.py — pozitioneaza-te prudent</i>"
            )
            for cid in chat_ids:
                try:
                    send_telegram(str(cid), yellow_msg)
                    time.sleep(0.3)
                except Exception as e:
                    add_monitor_log(f"[Broadcast] Eroare send YELLOW {cid}: {e}", "error")
            add_monitor_log(
                f"[Broadcast] {ticker} GALBEN trimis la {len(chat_ids)} useri (R:R={rr_val:.1f})",
                "study", ticker
            )
            processed.append(item)
            continue

        # VERDE — trimite mesajul original tuturor
        green_msg = (
            f"✅ <b>SEMNAL VERIFICAT — {ticker}</b>\n"
            f"<i>Manipulare: scazuta (score {zone_result['score']}/100)</i>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{msg}"
        )

        # Gaseste toti utilizatorii care au acest ticker in watchlist
        wl = load_watchlist()
        wl_chat_ids = set()
        for s in wl.get("stocks", []):
            if s.get("ticker", "").upper() == ticker.upper():
                tid = s.get("telegram_id", "").strip()
                if tid:
                    wl_chat_ids.add(tid)

        # Combina: chat_ids din broadcast + telegram_ids din watchlist
        all_targets = set(str(c) for c in chat_ids) | wl_chat_ids
        sent = 0
        for target in all_targets:
            try:
                send_telegram(target, green_msg)
                sent += 1
                time.sleep(0.2)
            except Exception as e:
                add_monitor_log(f"[Broadcast] Eroare send GREEN {target}: {e}", "error")

        add_monitor_log(
            f"[Broadcast] {ticker} VERDE trimis la {sent} destinatari",
            "info", ticker
        )
        processed.append(item)

    # Goleste coada procesata
    remaining = [i for i in queue if i not in processed]
    try:
        with open(bc_path, "w") as f:
            json.dump(remaining, f, ensure_ascii=False, indent=2)
    except Exception:
        pass


# ─────────────────────────────────────────────────────────────
#  WATCHLIST MONITOR — verifica watchlist-ul cu filtrare manipulare
# ─────────────────────────────────────────────────────────────

def check_watchlist_manipulation_and_alert():
    """
    Verifica fiecare ticker din watchlist cu zona de manipulare.
    - ROSU:   nu trimite alerta, salveaza in KB pentru invatare
    - GALBEN: trimite alerta cu avertisment si justificare (daca R:R > 1.5)
    - VERDE:  trimite alerta normala
    Apelat periodic din bucla principala.
    """
    wl     = load_watchlist()
    stocks = wl.get("stocks", [])
    c      = cfg()

    for stock in stocks:
        if not stock.get("active", True):
            continue
        ticker = stock.get("ticker", "")
        tg_id  = stock.get("telegram_id", "").strip()
        if not ticker or not tg_id:
            continue

        mkey     = get_market_for_ticker(stock)
        open_now = is_market_open(mkey)
        if not open_now:
            continue

        try:
            pd_data = get_price(ticker)
            price   = pd_data["price"]
        except Exception:
            continue

        zone_result = classify_manipulation_zone(ticker, price)
        zone        = zone_result["zone"]

        if zone == "RED":
            _learn_manipulation_pattern(ticker, price, zone_result)
            add_monitor_log(
                f"[WL-Check] {ticker} ROSU score={zone_result['score']} — invatare, fara alerta",
                "learn", ticker
            )
            continue

        if zone == "YELLOW":
            entry = stock.get("entry_price")
            sl    = stock.get("stop_loss")
            tp    = stock.get("take_profit")
            rr_ok = False
            rr_val = 0.0
            if entry and sl and tp:
                risk   = abs(float(entry) - float(sl))
                reward = abs(float(entry) - float(tp))
                rr_val = reward / max(risk, 1e-9)
                rr_ok  = rr_val >= 1.5

            if not rr_ok:
                _learn_manipulation_pattern(ticker, price, zone_result)
                add_monitor_log(
                    f"[WL-Check] {ticker} GALBEN R:R={rr_val:.1f} insuf — fara alerta",
                    "learn", ticker
                )
                continue

            justification = zone_result["justification"]
            msg = (
                f"⚠️ <b>ALERTA WL RISC MEDIU — {ticker}</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"💰 Pret curent: <b>${price:.4f}</b>\n"
                f"📐 Pozitia ta: <b>{stock.get('type','')}</b>\n"
                f"📊 R:R estimat: <b>1:{rr_val:.1f}</b>\n\n"
                f"{justification}"
            )
            if can_send_alert(ticker, "MANIP_YELLOW"):
                send_telegram(tg_id, msg)
                mark_alert_sent(ticker, "MANIP_YELLOW")
            continue

        # VERDE — trimite alerta normala (se face prin mecanismul standard existent)
        add_monitor_log(
            f"[WL-Check] {ticker} VERDE score={zone_result['score']} — alerta normala permisa",
            "info", ticker
        )
        # Actualizeaza notes cu pretul curent si confirmarea VERDE
        try:
            change_pct = float(pd_data.get("change_pct", 0) or 0)
            change_str = f"{change_pct:+.1f}%" if change_pct else ""
            update_ticker_notes(
                ticker,
                f"🟢OK @${price:.2f} {change_str}",
                prefix="✅"
            )
        except Exception:
            pass


def scan_watchlist_kb_prospects(force: bool = False) -> list[dict]:
    """
    Scanare profundă a watchlist-ului cu filtrare KB semantică.
    Pași per ticker:
      1. Verifică volum minim 1.000.000
      2. Obține date tehnice (RSI, MACD, change%, volatilitate)
      3. Interogează KB GPU (embeddings semantic) pentru context relevant
      4. Calculează scor de prospectivitate SHORT (0–100)
      5. Clasifică: HOT (≥70), WARM (50–69), COOL (<50)
    Returnează lista HOT+WARM sortată descrescător după scor.
    Trimite automat pe Telegram raportul complet.
    """
    MIN_VOLUME    = 1_000_000   # volum minim zilnic obligatoriu
    HOT_THRESHOLD = 70          # scor minim pentru HOT (trimis cu prioritate)
    WARM_THRESHOLD= 50          # scor minim pentru WARM

    wl     = load_watchlist()
    stocks = wl.get("stocks", [])
    if not stocks:
        add_monitor_log("[WLScan] Watchlist gol — skip", "info")
        return []

    add_monitor_log(
        f"[WLScan] Pornire scanare KB pentru {len(stocks)} tickere "
        f"(volum minim: {MIN_VOLUME:,})", "info"
    )

    # Import KB search (GPU embeddings dacă disponibil)
    try:
        import sys as _sys, os as _os
        _base = _os.path.dirname(_os.path.abspath(__file__))
        if _base not in _sys.path:
            _sys.path.insert(0, _base)
        from kb_gpu_embedder import kb_search as _kb_search
        _KB_OK = True
    except ImportError:
        _KB_OK = False
        def _kb_search(q, ticker="", n=5):
            return ""

    results = []

    for stock in stocks:
        if not stock.get("active", True):
            continue
        ticker = stock.get("ticker", "").upper()
        tg_id  = stock.get("telegram_id", "").strip()
        if not ticker:
            continue

        # ── PASUL 1: Date de piață ─────────────────────────────────────────
        try:
            pd_data = get_price(ticker)
            price   = float(pd_data.get("price", 0) or 0)
            if price <= 0:
                continue

            # Volum — get_price returneaza str "N/A" sau string numeric
            raw_vol = pd_data.get("volume", "0")
            try:
                volume = int(str(raw_vol).replace(",", "").replace("N/A", "0"))
            except (ValueError, TypeError):
                volume = 0

        except Exception as _e:
            add_monitor_log(f"[WLScan] {ticker}: eroare pret — {_e}", "warn", ticker)
            continue

        # ── PASUL 2: Filtru volum minim ────────────────────────────────────
        if volume < MIN_VOLUME:
            add_monitor_log(
                f"[WLScan] {ticker}: volum {volume:,} < {MIN_VOLUME:,} — eliminat",
                "info", ticker
            )
            continue

        # ── PASUL 3: Indicatori tehnici rapizi via yfinance ────────────────
        rsi        = 0.0
        macd_hist  = 0.0
        change_pct = float(pd_data.get("change_pct", 0) or 0)
        rel_volume = 1.0
        bb_pct     = 0.5
        avg_volume = 0

        try:
            if _yf:
                with _srv_yf_sem:   # max 3 simultane global
                    _srv_yf_throttle()
                    t    = _yf.Ticker(ticker)
                    hist = _srv_yf_retry(lambda: t.history(period="14d", interval="1d"))
                    # 14 zile in loc de 1 luna = ~60% mai putina RAM per ticker
                if not hist.empty and len(hist) >= 14:
                    closes  = hist["Close"]
                    volumes = hist["Volume"]

                    # RSI-14
                    delta = closes.diff()
                    gain  = delta.clip(lower=0).rolling(14).mean()
                    loss  = (-delta.clip(upper=0)).rolling(14).mean()
                    rsi   = float(100 - 100 / (1 + gain.iloc[-1] / max(loss.iloc[-1], 1e-9)))

                    # MACD histogram
                    ema12     = closes.ewm(span=12).mean()
                    ema26     = closes.ewm(span=26).mean()
                    macd_line = ema12 - ema26
                    signal    = macd_line.ewm(span=9).mean()
                    macd_hist = float((macd_line - signal).iloc[-1])

                    # Bollinger Band % (pozitie relativa)
                    sma20  = closes.rolling(20).mean().iloc[-1]
                    std20  = closes.rolling(20).std().iloc[-1]
                    bb_lo  = sma20 - 2 * std20
                    bb_hi  = sma20 + 2 * std20
                    bb_pct = (price - bb_lo) / max(bb_hi - bb_lo, 1e-9)

                    # Relative volume
                    avg_volume = int(volumes.rolling(20).mean().iloc[-1])
                    rel_volume = float(volumes.iloc[-1]) / max(avg_volume, 1)
        except Exception:
            pass   # tehnic opțional — continuăm fără

        # ── PASUL 4: KB semantic search ────────────────────────────────────
        stock_type = stock.get("type", "WATCH")
        kb_query   = (
            f"{ticker} SHORT bearish RSI={rsi:.0f} "
            f"change={change_pct:+.1f}% {stock_type}"
        )
        kb_ctx  = _kb_search(kb_query, ticker=ticker, n=5) if _KB_OK else ""
        kb_score = 0   # bonus din KB

        if kb_ctx:
            kb_lower = kb_ctx.lower()
            # Bonus pentru semnale puternice din KB
            if "strong_short" in kb_lower or "consens total" in kb_lower:
                kb_score += 25
            elif "short" in kb_lower and ("profit" in kb_lower or "success" in kb_lower):
                kb_score += 15
            elif "short" in kb_lower:
                kb_score += 8
            # Penalizare dacă KB arată manipulare ridicată anterioară
            if "rosu" in kb_lower or "manipulare ridicata" in kb_lower:
                kb_score -= 20

        # ── PASUL 5: Scor prospectivitate SHORT ────────────────────────────
        score = 0

        # RSI overbought → signal SHORT
        if rsi >= 75:
            score += 25
        elif rsi >= 70:
            score += 18
        elif rsi >= 65:
            score += 10
        elif rsi <= 30:
            score -= 15   # oversold — nu e bun pentru SHORT

        # MACD bearish (histogram negativ și scăzând)
        if macd_hist < -0.05:
            score += 15
        elif macd_hist < 0:
            score += 8

        # Bollinger Band — aproape de banda superioară = overbought
        if bb_pct >= 0.90:
            score += 20
        elif bb_pct >= 0.80:
            score += 12
        elif bb_pct >= 0.70:
            score += 6

        # Relative volume — spike de volum confirmă mișcarea
        if rel_volume >= 3.0:
            score += 15
        elif rel_volume >= 2.0:
            score += 10
        elif rel_volume >= 1.5:
            score += 5

        # Change % — dacă a crescut mult azi → potențial SHORT
        if change_pct >= 20:
            score += 20
        elif change_pct >= 10:
            score += 12
        elif change_pct >= 5:
            score += 6
        elif change_pct <= -5:
            score -= 10   # deja în scădere — shorting tardiv

        # Tipul din watchlist
        if stock_type == "SHORT":
            score += 10
        elif stock_type == "WATCH":
            score += 3

        # Bonus KB
        score += kb_score

        # Bonus prioritate din watchlist
        priority = int(stock.get("priority", 1))
        score += priority * 2

        # Normalizare 0–100
        score = max(0, min(100, score))

        # ── Clasificare și zona de manipulare ─────────────────────────────
        try:
            zone_result = classify_manipulation_zone(ticker, price)
            manip_zone  = zone_result.get("zone", "GREEN")
            manip_score = zone_result.get("score", 0)
        except Exception:
            manip_zone  = "GREEN"
            manip_score = 0

        # Penalizare pentru manipulare
        if manip_zone == "RED":
            score = max(0, score - 30)
        elif manip_zone == "YELLOW":
            score = max(0, score - 10)

        category = "HOT" if score >= HOT_THRESHOLD else ("WARM" if score >= WARM_THRESHOLD else "COOL")

        result_entry = {
            "ticker":      ticker,
            "price":       price,
            "volume":      volume,
            "avg_volume":  avg_volume,
            "rel_volume":  round(rel_volume, 2),
            "rsi":         round(rsi, 1),
            "macd_hist":   round(macd_hist, 4),
            "bb_pct":      round(bb_pct, 3),
            "change_pct":  round(change_pct, 2),
            "score":       score,
            "category":    category,
            "manip_zone":  manip_zone,
            "manip_score": manip_score,
            "stock_type":  stock_type,
            "kb_score":    kb_score,
            "kb_snippet":  kb_ctx[:200] if kb_ctx else "",
            "tg_id":       tg_id,
            "entry_price": stock.get("entry_price"),
            "stop_loss":   stock.get("stop_loss"),
            "take_profit": stock.get("take_profit"),
        }

        results.append(result_entry)
        add_monitor_log(
            f"[WLScan] {ticker}: score={score} [{category}] "
            f"RSI={rsi:.0f} vol={volume:,} manip={manip_zone}",
            "info", ticker
        )

        # ── Actualizează notes în watchlist cu rezultatul scanării ─────────
        try:
            cat_icon  = "🔥" if category == "HOT" else ("🟡" if category == "WARM" else "❄️")
            manip_icon = {"GREEN": "🟢", "YELLOW": "🟡", "RED": "🔴"}.get(manip_zone, "⚪")
            note_scan = (
                f"Scan {cat_icon}{score}/100 RSI={rsi:.0f} "
                f"vol={volume/1e6:.1f}M({rel_volume:.1f}x) "
                f"{manip_icon}{manip_zone}"
            )
            if kb_score != 0:
                note_scan += f" KB{kb_score:+d}"
            update_ticker_notes(ticker, note_scan, prefix="📊")
        except Exception:
            pass

    # ── Sortare descrescătoare după scor ──────────────────────────────────
    results.sort(key=lambda x: -x["score"])

    # Filtrează COOL — trimitem doar HOT și WARM
    prospects = [r for r in results if r["category"] in ("HOT", "WARM")]

    if not prospects:
        add_monitor_log(
            f"[WLScan] Niciun ticker cu potențial ridicat din {len(results)} verificate",
            "info"
        )
        _send_wlscan_no_results(results)
        return results

    add_monitor_log(
        f"[WLScan] {len(prospects)} prospecte ({sum(1 for r in prospects if r['category']=='HOT')} HOT, "
        f"{sum(1 for r in prospects if r['category']=='WARM')} WARM) din {len(results)} verificate",
        "info"
    )

    # ── Actualizează notes pentru HOT cu indicație clară ──────────────────
    for r in prospects:
        if r["category"] == "HOT":
            try:
                update_ticker_notes(
                    r["ticker"],
                    f"🔥HOT {r['score']}/100 — prospect SHORT prioritar",
                    prefix="🎯"
                )
            except Exception:
                pass

    # Trimite raportul pe Telegram
    _send_wlscan_report(prospects, results)
    return prospects


def _send_wlscan_report(prospects: list[dict], all_results: list[dict]):
    """Trimite raportul de prospecte pe Telegram la toți utilizatorii din watchlist."""
    c = cfg()
    if not c.get("telegram_bot_token", ""):
        return

    n_hot  = sum(1 for r in prospects if r["category"] == "HOT")
    n_warm = sum(1 for r in prospects if r["category"] == "WARM")
    n_all  = len(all_results)
    now_str = datetime.now().strftime("%d.%m.%Y %H:%M")

    # Header raport
    header = (
        f"🔥 <b>WL SCAN KB — Prospecte SHORT</b>\n"
        f"<i>{now_str}</i>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📊 Scanate: <b>{n_all}</b> | "
        f"🔥 HOT: <b>{n_hot}</b> | "
        f"🟡 WARM: <b>{n_warm}</b>\n"
        f"📦 Volum minim: <b>1.000.000</b>\n\n"
    )

    # Linii per ticker
    lines = []
    for r in prospects:
        ticker    = r["ticker"]
        score     = r["score"]
        cat       = r["category"]
        price     = r["price"]
        rsi       = r["rsi"]
        change    = r["change_pct"]
        vol       = r["volume"]
        rel_vol   = r["rel_volume"]
        manip     = r["manip_zone"]
        kb_score  = r["kb_score"]

        cat_icon  = "🔥" if cat == "HOT" else "🟡"
        manip_icon = {"GREEN": "🟢", "YELLOW": "🟡", "RED": "🔴"}.get(manip, "⚪")
        change_icon = "📈" if change >= 0 else "📉"

        # Bara de scor vizuală
        filled = int(score / 10)
        bar    = "█" * filled + "░" * (10 - filled)

        line = (
            f"{cat_icon} <b>{ticker}</b>  [{bar}] <b>{score}/100</b>\n"
            f"   💰 ${price:.2f}  {change_icon} {change:+.1f}%  "
            f"📊 Vol: {vol/1e6:.1f}M ({rel_vol:.1f}x)\n"
            f"   📐 RSI: {rsi:.0f}  {manip_icon} Manip: {manip}"
        )

        # Adaugă entry/SL/TP dacă există
        if r.get("entry_price") and r.get("stop_loss") and r.get("take_profit"):
            entry = r["entry_price"]
            sl    = r["stop_loss"]
            tp    = r["take_profit"]
            risk  = abs(float(entry) - float(sl))
            rew   = abs(float(entry) - float(tp))
            rr    = rew / max(risk, 1e-9)
            line += f"\n   🎯 E:${entry:.2f} SL:${sl:.2f} TP:${tp:.2f} R:R 1:{rr:.1f}"

        # Snippet KB dacă există
        if r.get("kb_snippet") and kb_score > 0:
            snippet = r["kb_snippet"][:100].replace("\n", " ")
            line += f"\n   📚 KB: <i>{snippet}...</i>"

        lines.append(line)

    # Construiește mesajul complet
    msg = header + "\n\n".join(lines)

    # Footer
    msg += (
        f"\n\n━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"<i>Folosește /wlscan pentru re-scanare manuală.\n"
        f"Tickerele COOL ({n_all - len(prospects)}) au scor sub 50 — omise.</i>"
    )

    # Colectează toți destinatarii unici din watchlist
    wl  = load_watchlist()
    ids = {s.get("telegram_id", "").strip()
           for s in wl.get("stocks", [])
           if s.get("telegram_id", "").strip()}

    for tg_id in ids:
        try:
            send_telegram(tg_id, msg)
        except Exception as _e:
            add_monitor_log(f"[WLScan] Eroare trimitere {tg_id}: {_e}", "warn")


def _send_wlscan_no_results(all_results: list[dict]):
    """Trimite mesaj când niciun ticker nu atinge pragul de prospectivitate."""
    if not all_results:
        return
    c = cfg()
    if not c.get("telegram_bot_token", ""):
        return

    now_str = datetime.now().strftime("%d.%m.%Y %H:%M")
    best    = all_results[0] if all_results else {}
    msg = (
        f"📊 <b>WL Scan KB — {now_str}</b>\n"
        f"<i>Niciun ticker cu potențial SHORT ridicat momentan.</i>\n\n"
        f"Scanate: <b>{len(all_results)}</b> tickere cu volum ≥ 1M\n"
        f"Cel mai bun scor: <b>{best.get('ticker','?')} = {best.get('score',0)}/100</b>\n\n"
        f"<i>Re-verificare automată în 30 minute.</i>"
    )
    wl  = load_watchlist()
    ids = {s.get("telegram_id", "").strip()
           for s in wl.get("stocks", [])
           if s.get("telegram_id", "").strip()}
    for tg_id in ids:
        try:
            send_telegram(tg_id, msg)
        except Exception:
            pass


def notify_research_complete(topic, market, data):
    """Trimite notificare Telegram dupa cercetare, la toti utilizatorii relevanti"""
    c = cfg()
    if not c.get("notify_research", True): return
    if not c.get("telegram_bot_token", ""): return

    wl     = load_watchlist()
    stocks = wl.get("stocks", [])

    # Gaseste utilizatori care au actiuni in piata cercetata
    target_ids = set()
    for s in stocks:
        tid = s.get("telegram_id", "").strip()
        if not tid: continue
        s_market = s.get("type", "")
        # Piata cercetata e ALL sau se potriveste cu ticker-ul sau tipul
        if market == "ALL" or market in s.get("ticker", "") or market == s_market:
            target_ids.add(tid)

    # Daca nu e nimeni specific, trimite la TOTI utilizatorii
    if not target_ids:
        for s in stocks:
            tid = s.get("telegram_id", "").strip()
            if tid: target_ids.add(tid)

    if not target_ids: return

    summary   = data.get("summary", "")[:200]
    concepts  = data.get("key_concepts", [])[:4]
    manip     = data.get("manipulation_signs", [])[:2]
    sig       = data.get("signal_example", {})
    sig_dir   = sig.get("direction", "")
    sig_entry = sig.get("entry", "")
    sig_sl    = sig.get("stop_loss", "")
    sig_t1    = sig.get("target1", "")
    sig_rr    = sig.get("rr_ratio", "")
    now       = datetime.now().strftime("%d.%m.%Y %H:%M")

    concepts_text = "\n".join([f"  • {c}" for c in concepts]) if concepts else "  —"
    manip_text    = "\n".join([f"  ⚠️ {m}" for m in manip]) if manip else ""

    msg = f"""🧠 <b>INVATARE NOUA — {market}</b>
━━━━━━━━━━━━━━━━━━━━
📚 Topic: <b>{topic[:60]}</b>
📊 Piata: <b>{market}</b>

💡 {summary}

<b>Concepte cheie:</b>
{concepts_text}"""

    if manip_text:
        msg += f"\n\n<b>Semne manipulare:</b>\n{manip_text}"

    if sig_dir:
        dir_icon = "🟢" if sig_dir.upper() == "LONG" else "🔴"
        msg += f"""\n\n<b>Semnal exemplu:</b>
{dir_icon} {sig_dir} | Entry: {sig_entry}
🛡️ SL: {sig_sl} | 🎯 T1: {sig_t1} | R:R: {sig_rr}"""

    msg += f"\n\n🕒 {now}"

    for tid in target_ids:
        ok, err = send_telegram(tid, msg)
        if not ok:
            add_monitor_log(f"Telegram cercetare → {tid}: {err}", "error")

def format_telegram_alert(stock, alert_type, data):
    ticker = stock["ticker"]
    stype  = stock["type"]
    now    = datetime.now().strftime("%d.%m.%Y %H:%M")

    if alert_type == "SUDDEN_MOVE":
        pct       = data.get("change_pct", 0)
        price     = data.get("price", 0)
        direction = "📈 URCAT" if pct > 0 else "📉 CAZUT"
        return f"""🚨 <b>MISCARE BRUSCA — {ticker}</b>
━━━━━━━━━━━━━━━━━━━━
{direction} <b>{abs(pct):.2f}%</b> brusc!
💰 Pret curent: <b>${price:.2f}</b>
📋 Tip pozitie: <b>{stype}</b>
🕒 {now}
━━━━━━━━━━━━━━━━━━━━
{data.get('notes','')}"""

    elif alert_type == "MANIPULATION":
        sigs     = data.get("signals", [])
        sig_text = "\n".join([f"  • {s['type']}: {s['detail']} (scor: {s['score']})" for s in sigs[:3]])
        max_sc   = max([s.get("score", 0) for s in sigs], default=0)
        severity = "🔴 RIDICAT" if max_sc > 70 else "🟡 MEDIU" if max_sc > 40 else "🟢 SCAZUT"
        return f"""⚠️ <b>POSIBILA MANIPULARE — {ticker}</b>
━━━━━━━━━━━━━━━━━━━━
🎯 Risc manipulare: {severity} ({max_sc}/100)
📋 Pozitia ta: <b>{stype}</b>
💰 Pret: <b>${data.get('price',0):.2f}</b>

<b>Semnale detectate:</b>
{sig_text}
🕒 {now}
━━━━━━━━━━━━━━━━━━━━
⚠️ Verifica inainte de a tranzactiona!"""

    elif alert_type == "SIGNAL":
        d    = data.get("signal", {})
        icon = "🟢" if d.get("direction","").upper() == "LONG" else "🔴"
        return f"""⚡ <b>SEMNAL AI — {ticker}</b>
━━━━━━━━━━━━━━━━━━━━
{icon} Directie: <b>{d.get('direction','—')}</b>
🎯 Entry: <b>{d.get('entry','—')}</b>
🛡️ Stop Loss: <b>{d.get('stop_loss','—')}</b>
🎯 Target 1: <b>{d.get('target1','—')}</b>
🎯 Target 2: <b>{d.get('target2','—')}</b>
📊 R:R Ratio: <b>{d.get('rr_ratio','—')}</b>
🔍 Pattern: {d.get('pattern','—')}
💡 {d.get('rationale','')[:120]}
📋 Pozitia ta: <b>{stype}</b>
🕒 {now}"""

    elif alert_type == "AI_ANALYSIS":
        return f"""🤖 <b>ANALIZA AI — {ticker}</b>
━━━━━━━━━━━━━━━━━━━━
📋 Pozitia ta: <b>{stype}</b>
💰 Pret: <b>${data.get('price',0):.2f}</b>

{data.get('analysis','')[:400]}
🕒 {now}"""

    return f"""📢 <b>ALERT {ticker}</b>
{json.dumps(data)[:200]}
🕒 {now}"""

# ─────────────────────────────────────────────────────────────
#  AI ENGINE
# ─────────────────────────────────────────────────────────────
_providers_cache      = None
_providers_cache_time = 0.0

def get_active_providers():
    """Returneaza lista de provideri activi — cache 60 secunde"""
    global _providers_cache, _providers_cache_time
    now = time.time()
    if _providers_cache is not None and now - _providers_cache_time < 60:
        return _providers_cache

    c = cfg()
    providers = []

    # Ollama (GPU local) — verifica o data la 60s, nu la fiecare ciclu
    ollama_url = c.get("ollama_url", "").strip()
    if ollama_url:
        try:
            import requests as _r
            _r.get(f"{ollama_url}/api/tags", timeout=2)
            providers.append("ollama")
        except Exception:
            pass

    # Provideri cloud
    raw = c.get("active_ai", ["anthropic"])
    if isinstance(raw, str):
        raw = [raw]
    key_map = {"anthropic": "anthropic_key", "openai": "openai_key", "deepseek": "deepseek_key"}
    for p in raw:
        if c.get(key_map.get(p, ""), ""):
            providers.append(p)

    _providers_cache      = providers
    _providers_cache_time = now
    return providers

def call_ai(messages, system="", max_tokens=1200):
    """Apeleaza primul AI activ disponibil (pentru chat, semnale, analiza stock)"""
    providers = get_active_providers()
    if not providers:
        return None, "Niciun AI activ configurat"
    last_err = ""
    for provider in providers:
        _, reply, err = _call_single_provider(provider, messages, system, max_tokens)
        if reply:
            return reply, None
        last_err = f"{provider}: {err}"
    return None, last_err


def _call_single_provider(provider, messages, system, max_tokens):
    """Apeleaza un singur provider si returneaza (provider, reply, err)"""
    c = cfg()
    try:
        if provider == "anthropic":
            key = c.get("anthropic_key", "")
            if not key: return provider, None, "cheie lipsa"
            r = requests.post("https://api.anthropic.com/v1/messages",
                headers={"x-api-key": key, "anthropic-version": "2023-06-01",
                         "Content-Type": "application/json"},
                json={"model": "claude-sonnet-4-20250514", "max_tokens": max_tokens,
                      "system": system, "messages": messages}, timeout=40)
            if r.status_code == 200:
                return provider, r.json()["content"][0]["text"], None
            return provider, None, f"HTTP {r.status_code}"

        elif provider == "openai":
            key = c.get("openai_key", "")
            if not key: return provider, None, "cheie lipsa"
            msgs = [{"role": "system", "content": system}] + messages if system else messages
            r = requests.post("https://api.openai.com/v1/chat/completions",
                headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
                json={"model": "gpt-4o-mini", "max_tokens": max_tokens, "messages": msgs}, timeout=40)
            if r.status_code == 200:
                return provider, r.json()["choices"][0]["message"]["content"], None
            return provider, None, f"HTTP {r.status_code}"

        elif provider == "deepseek":
            key = c.get("deepseek_key", "")
            if not key: return provider, None, "cheie lipsa"
            msgs = [{"role": "system", "content": system}] + messages if system else messages
            r = requests.post("https://api.deepseek.com/chat/completions",
                headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
                json={"model": "deepseek-chat", "max_tokens": max_tokens, "messages": msgs}, timeout=40)
            if r.status_code == 200:
                return provider, r.json()["choices"][0]["message"]["content"], None
            return provider, None, f"HTTP {r.status_code}"
        elif provider == "ollama":
            url   = c.get("ollama_url", "http://localhost:11434")
            model = c.get("ollama_model", "llama3.2")
            msgs  = [{"role": "system", "content": system}] + messages if system else messages
            try:
                r = requests.post(f"{url}/api/chat",
                    json={"model": model, "messages": msgs,
                          "stream": False, "options": {"num_predict": max_tokens}},
                    timeout=120)
                if r.status_code == 200:
                    reply = r.json().get("message", {}).get("content", "")
                    return provider, reply, None
                return provider, None, f"Ollama HTTP {r.status_code}"
            except requests.exceptions.ConnectionError:
                return provider, None, "Ollama nu ruleaza. Porneste cu: ollama serve"
            except Exception as e:
                return provider, None, str(e)

    except Exception as e:
        return provider, None, str(e)
    return provider, None, "provider necunoscut"


def call_all_ai_research(topic, market):
    """
    Apeleaza TOTI AI-ii disponibili in paralel pentru cercetare.
    Fiecare AI contribuie cu ce stie, rezultatele se unifica intr-un singur JSON imbogatit.
    Returneaza (merged_data, providers_used, errors)
    """
    c = cfg()
    providers_to_try = []
    if c.get("anthropic_key"): providers_to_try.append("anthropic")
    if c.get("openai_key"):    providers_to_try.append("openai")
    if c.get("deepseek_key"):  providers_to_try.append("deepseek")
    # Ollama (GPU local) — primul in lista daca e configurat (cel mai rapid)
    if c.get("ollama_url"):    providers_to_try.insert(0, "ollama")

    if not providers_to_try:
        return None, [], "Nicio cheie AI configurata"

    system = """Esti un expert trader cu 20 ani experienta pe toate pietele financiare.
Raspunzi STRICT in format JSON:
{
  "topic": "string",
  "market": "string",
  "summary": "rezumat 2-3 fraze",
  "key_concepts": ["concept1", "concept2"],
  "entry_rules": ["regula1", "regula2"],
  "exit_rules": ["regula1"],
  "manipulation_signs": ["semn1", "semn2"],
  "indicators_used": ["indicator1"],
  "timeframes": ["1m", "5m", "1H"],
  "risk_management": "string",
  "patterns_related": ["pattern1"],
  "correlations": ["corelatie1"],
  "pro_tips": ["tip1", "tip2"],
  "signal_example": {
    "direction": "LONG sau SHORT",
    "entry": "descriere",
    "stop_loss": "descriere",
    "target1": "descriere",
    "target2": "descriere",
    "rr_ratio": "1:X"
  }
}
Raspunde DOAR cu JSON valid, fara text in afara JSON-ului. Fii detaliat si practic."""

    user_msg = [{"role": "user", "content": f"Cerceteaza si explica complet: {topic}"}]

    # Apel la TOTI providerii cu cheie (paralel) — unifica JSON-urile valide
    results = {}
    errors  = {}

    import concurrent.futures as _cf2

    def _research_one(prov):
        try:
            _, reply, err = _call_single_provider(prov, user_msg, system, 800)
            if not reply:
                return prov, None, err or "fara raspuns"
            clean = re.sub(r'```json|```', '', reply).strip()
            data  = json.loads(clean)
            return prov, data, None
        except json.JSONDecodeError as e:
            return prov, None, f"JSON invalid: {e}"
        except Exception as e:
            return prov, None, str(e)

    max_w = min(4, max(1, len(providers_to_try)))
    with _cf2.ThreadPoolExecutor(max_workers=max_w) as ex:
        futs = [ex.submit(_research_one, p) for p in providers_to_try]
        for fut in _cf2.as_completed(futs, timeout=180):
            try:
                prov, data, err = fut.result()
                if data:
                    results[prov] = data
                elif err:
                    errors[prov] = err
            except Exception as e:
                errors["_pool"] = str(e)

    if not results:
        return None, [], errors

    # ── Unifica rezultatele tuturor AI-urilor ──
    def merge_lists(*lists):
        seen, out = set(), []
        for lst in lists:
            for item in (lst or []):
                key = str(item).lower()[:80]
                if key not in seen:
                    seen.add(key); out.append(item)
        return out

    providers_used = list(results.keys())
    base = list(results.values())[0]  # primul ca baza

    merged = {
        "topic":             base.get("topic", topic),
        "market":            base.get("market", market),
        "summary":           base.get("summary", ""),
        "key_concepts":      merge_lists(*[r.get("key_concepts", []) for r in results.values()]),
        "entry_rules":       merge_lists(*[r.get("entry_rules", []) for r in results.values()]),
        "exit_rules":        merge_lists(*[r.get("exit_rules", []) for r in results.values()]),
        "manipulation_signs":merge_lists(*[r.get("manipulation_signs", []) for r in results.values()]),
        "indicators_used":   merge_lists(*[r.get("indicators_used", []) for r in results.values()]),
        "timeframes":        merge_lists(*[r.get("timeframes", []) for r in results.values()]),
        "patterns_related":  merge_lists(*[r.get("patterns_related", []) for r in results.values()]),
        "correlations":      merge_lists(*[r.get("correlations", []) for r in results.values()]),
        "pro_tips":          merge_lists(*[r.get("pro_tips", []) for r in results.values()]),
        "risk_management":   base.get("risk_management", ""),
        "signal_example":    base.get("signal_example", {}),
        "ai_sources":        providers_used,   # care AI-uri au contribuit
        "ai_summaries":      {p: r.get("summary","") for p, r in results.items()},
    }

    # Daca mai multi AI au summary, adauga perspectivele lor
    if len(results) > 1:
        summaries = [f"[{p.upper()}] {r.get('summary','')}"
                     for p, r in results.items() if r.get("summary")]
        merged["summary"] = " | ".join(summaries[:3])

    return merged, providers_used, errors

def get_kb_context(ticker="GENERAL"):
    """
    Extrage context relevant din KB.
    Foloseste sistemul fragmentat daca exista index,
    altfel fallback la knowledge_base.json clasic.
    """
    result = ""
    # ── Sistemul fragmentat (nou) ─────────────────────────────────
    try:
        frag_ctx = get_kb_context_fragmented(ticker)
        if frag_ctx:
            result += frag_ctx
    except Exception:
        pass

    # ── Fallback: KB clasic daca indexul e gol ───────────────────
    if not result and os.path.exists(KB_FILE):
        try:
            kb = load_kb()
            strategies = list(kb.get("strategies", {}).values())
            relevant = [s for s in strategies
                        if ticker.upper() in s.get("topic", "").upper()
                        or s.get("market", "") in [ticker, "ALL", "NASDAQ", "GOLD", "US30"]]
            if not relevant: relevant = strategies[-4:]
            summaries = [f"- {s['topic']}: {s.get('summary','') or (s.get('data') or {}).get('summary','')}"
                         for s in relevant[:4]]
            if summaries:
                result += "\nCUNOSTINTE DIN KB:\n" + "\n".join(summaries)
        except Exception:
            pass

    # ── Cunostinte utilizator (user_knowledge SQLite) ─────────────
    try:
        user_ctx = uk_get_context_for_kb(ticker=ticker)
        if user_ctx:
            result += user_ctx
    except Exception:
        pass
    return result

def analyze_stock_with_ai(stock, price_data, manipulation_signals):
    ticker    = stock["ticker"]
    price     = price_data.get("price", 0)
    change    = price_data.get("change_pct", 0)
    kb_ctx    = get_kb_context(ticker)
    try:
        from trade_principles import get_trade_principles_text
        _tp = get_trade_principles_text(2000)
        if _tp:
            kb_ctx = (kb_ctx or "") + "\n\nPRINCIPII ACUMULATE:\n" + _tp
    except Exception:
        pass
    manip_ctx = ""
    if manipulation_signals:
        manip_ctx = f"\nSEMNALE MANIPULARE: {json.dumps(manipulation_signals, ensure_ascii=False)}"

    system = """Expert trader AI. Returneaza JSON strict:
{"ticker":"str","direction":"LONG/SHORT/NEUTRAL","entry":"str","stop_loss":"str",
"target1":"str","target2":"str","rr_ratio":"1:X","confidence":0-100,
"pattern":"str","timeframe":"str","rationale":"str",
"manipulation_risk":0-100,"manipulation_explanation":"str",
"patterns_detected":[],"key_levels":{"support":"str","resistance":"str"},
"recommendation":"BUY/SELL/WAIT/CAUTION","urgency":"HIGH/MEDIUM/LOW"}
Raspunde DOAR JSON valid."""

    # Contextul planului traderului (daca exista)
    trader_plan = ""
    if stock.get("entry_price"):
        trader_plan += f"\n- Entry planificat: ${stock['entry_price']}"
    if stock.get("stop_loss"):
        trader_plan += f"\n- Stop Loss setat: ${stock['stop_loss']}"
    if stock.get("take_profit"):
        trader_plan += f"\n- Take Profit setat: ${stock['take_profit']}"
    if stock.get("tags"):
        trader_plan += f"\n- Tags: {stock['tags']}"

    msg = f"""Analizeaza {ticker}:
- Pret: ${price}
- Variatie: {change:+.2f}%
- Tip pozitie: {stock.get('type','')}
- Note: {stock.get('notes','')}{trader_plan}
{manip_ctx}
{kb_ctx}"""

    reply, err = call_ai([{"role": "user", "content": msg}], system=system, max_tokens=800)
    if err or not reply: return None
    try:
        clean = re.sub(r'```json|```', '', reply).strip()
        return json.loads(clean)
    except: return None


# ─────────────────────────────────────────────────────────────
#  DB CONTEXT BUILDER — extrage istoria acumulata din SQLite
# ─────────────────────────────────────────────────────────────

def build_ticker_db_context(ticker: str, price: float) -> dict:
    """
    Construieste contextul complet din bazele de date acumulate pentru un ticker.
    Returneaza un dict cu:
      - price_history:  ultimele N puncte de pret (trend real)
      - trend_pct:      variatie % pe intervale (1h, 4h, 24h, 7d)
      - trend_direction: UP / DOWN / SIDEWAYS
      - price_stats:    min, max, avg, volatilitate
      - alerts_history: alertele anterioare pentru acest ticker
      - alert_summary:  rezumat alerte (cate SHORT, LONG, MANIP)
      - kb_context:     cunostinte KB relevante (fragmented + clasic)
      - user_context:   cunostinte utilizator specifice ticker-ului
      - manip_zone:     zona manipulare curenta
      - screener_hits:  aparitii in screener (daca exista)
    """
    ctx = {
        "ticker":          ticker,
        "price_now":       price,
        "price_history":   [],
        "trend_pct":       {},
        "trend_direction": "UNKNOWN",
        "price_stats":     {},
        "alerts_history":  [],
        "alert_summary":   {},
        "kb_context":      "",
        "user_context":    "",
        "manip_zone":      "GREEN",
        "manip_score":     0,
        "screener_hits":   [],
        "db_points_count": 0,
    }

    # ── 1. Istoricul de preturi din price_history SQLite ─────────────────────
    try:
        pts = get_price_points(ticker, 500)   # max 500 puncte acumulate
        ctx["db_points_count"] = len(pts)
        if pts:
            prices   = [p["p"] for p in pts]
            ctx["price_history"] = [
                {"price": round(p["p"], 4),
                 "time":  datetime.fromtimestamp(p["t"]).strftime("%H:%M %d/%m")}
                for p in pts[-20:]   # ultimele 20 in context (nu trimitem 500 la AI)
            ]
            # Statistici
            ctx["price_stats"] = {
                "min":         round(min(prices), 4),
                "max":         round(max(prices), 4),
                "avg":         round(sum(prices) / len(prices), 4),
                "range_pct":   round((max(prices) - min(prices)) / max(min(prices), 1e-9) * 100, 2),
                "points":      len(prices),
            }

            # Trend pe intervale de timp
            now_ts = time.time()
            intervals = {
                "1h":  3600,
                "4h":  14400,
                "24h": 86400,
                "7d":  604800,
            }
            for label, secs in intervals.items():
                cutoff = now_ts - secs
                old_pts = [p["p"] for p in pts if p["t"] <= cutoff]
                if old_pts:
                    old_price = old_pts[-1]   # pretul de la acel moment
                    pct = round((price - old_price) / max(old_price, 1e-9) * 100, 2)
                    ctx["trend_pct"][label] = pct

            # Directie trend dominanta
            if ctx["trend_pct"]:
                latest = ctx["trend_pct"].get("1h") or ctx["trend_pct"].get("4h") or 0
                longer = ctx["trend_pct"].get("24h") or 0
                if latest > 1.5 and longer > 0:
                    ctx["trend_direction"] = "UP"
                elif latest < -1.5 and longer < 0:
                    ctx["trend_direction"] = "DOWN"
                elif abs(latest) > 3:
                    ctx["trend_direction"] = "VOLATILE"
                else:
                    ctx["trend_direction"] = "SIDEWAYS"
    except Exception as _e:
        add_monitor_log(f"[Predict] DB price ctx {ticker}: {_e}", "warn")

    # ── 2. Alerte anterioare pentru acest ticker ──────────────────────────────
    try:
        al = load_alerts(limit=30, ticker_filter=ticker)
        alerts = al.get("alerts", [])
        ctx["alerts_history"] = [
            {
                "type":     a.get("type", ""),
                "time":     a.get("time", "")[:16],
                "price":    a.get("price"),
                "change":   a.get("change_pct"),
                "severity": a.get("severity", ""),
            }
            for a in alerts[:10]
        ]
        # Rezumat
        by_type: dict[str, int] = {}
        for a in alerts:
            t = a.get("type", "OTHER")
            by_type[t] = by_type.get(t, 0) + 1
        ctx["alert_summary"] = by_type
    except Exception as _e:
        add_monitor_log(f"[Predict] DB alerts ctx {ticker}: {_e}", "warn")

    # ── 3. KB context (fragmented + clasic + user knowledge) ─────────────────
    try:
        ctx["kb_context"]   = get_kb_context(ticker)
    except Exception:
        pass

    # ── 3b. Principii globale (învățare continuă din tot KB-ul) ──────────────
    try:
        from trade_principles import get_trade_principles_text
        tp = get_trade_principles_text(2800)
        if tp:
            ctx["trade_principles"] = tp[:600]
            ctx["kb_context"] = (
                (ctx.get("kb_context") or "")
                + "\n\n=== PRINCIPII ACUMULATE (respectă la trade / sizing / risc) ===\n"
                + tp
            )
    except Exception as _pr:
        logger.debug(f"[Principles] context {ticker}: {_pr}")

    # ── 4. Zona manipulare ────────────────────────────────────────────────────
    try:
        zone = classify_manipulation_zone(ticker, price)
        ctx["manip_zone"]  = zone.get("zone", "GREEN")
        ctx["manip_score"] = zone.get("score", 0)
    except Exception:
        pass

    # ── 5. Rezultate screener recente (daca exista screener.db) ──────────────
    try:
        screener_db = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                   "data", "screener.db")
        if os.path.exists(screener_db):
            import sqlite3 as _s3
            with _s3.connect(screener_db) as sc:
                sc.row_factory = _s3.Row
                rows = sc.execute(
                    """SELECT scan_time, price, premarket_gain, volume_ratio,
                              pattern_name, pattern_score, ai_score
                       FROM scan_results WHERE ticker=?
                       ORDER BY scan_time DESC LIMIT 5""",
                    (ticker,)
                ).fetchall()
            ctx["screener_hits"] = [
                {
                    "time":          r["scan_time"][:16],
                    "price":         r["price"],
                    "pm_gain":       r["premarket_gain"],
                    "vol_ratio":     r["volume_ratio"],
                    "pattern":       r["pattern_name"],
                    "pattern_score": r["pattern_score"],
                    "ai_score":      r["ai_score"],
                }
                for r in rows
            ]
    except Exception:
        pass

    # ── 8. Context auto-invatare per provider ────────────────────────────────
    try:
        import ai_learning as _al_ctx
        ctx["learning_context"] = _al_ctx.get_learning_context(ticker)
    except Exception:
        ctx["learning_context"] = ""

    return ctx


def _format_db_context_for_prompt(ctx: dict) -> str:
    """
    Formateaza contextul DB intr-un bloc de text pentru promptul AI.
    Compact dar complet — datele relevante pentru predictie.
    """
    lines = []
    ticker = ctx["ticker"]
    n = ctx["db_points_count"]

    # Istoricul de preturi
    if n > 0:
        lines.append(f"\n=== DATE ACUMULATE DIN DB ({n} puncte pret) ===")
        stats = ctx.get("price_stats", {})
        if stats:
            lines.append(
                f"Interval pret: ${stats['min']} – ${stats['max']} "
                f"(avg ${stats['avg']}, range {stats['range_pct']}%)"
            )
        # Trend pe intervale
        tp = ctx.get("trend_pct", {})
        if tp:
            trend_str = " | ".join(
                f"{k}: {v:+.1f}%" for k, v in tp.items()
            )
            lines.append(f"Trend: {trend_str}")
        lines.append(f"Directie dominanta: {ctx['trend_direction']}")

        # Ultimele 10 preturi (cele mai recente)
        hist = ctx.get("price_history", [])
        if hist:
            recent = hist[-10:]
            price_seq = " → ".join(f"${p['price']}" for p in recent)
            lines.append(f"Secventa recenta: {price_seq}")

    # Alerte anterioare
    al_sum = ctx.get("alert_summary", {})
    if al_sum:
        al_str = ", ".join(f"{t}:{n}" for t, n in al_sum.items())
        lines.append(f"\nAlerte istorice ({ticker}): {al_str}")
    al_hist = ctx.get("alerts_history", [])
    if al_hist:
        for a in al_hist[:3]:
            lines.append(
                f"  [{a['time']}] {a['type']} "
                f"{'$'+str(a['price']) if a['price'] else ''}"
                f"{' '+str(a['change'])+'%' if a['change'] else ''}"
            )

    # Screener hits
    sc_hits = ctx.get("screener_hits", [])
    if sc_hits:
        lines.append(f"\nScanner detectat de {len(sc_hits)}x:")
        for h in sc_hits[:3]:
            lines.append(
                f"  [{h['time']}] Score {h['ai_score']:.0f}/100 "
                f"Pattern: {h['pattern']} "
                f"PM gain: {h['pm_gain']:+.1f}%"
                if h['pm_gain'] else
                f"  [{h['time']}] Score {h['ai_score']:.0f}/100 Pattern: {h['pattern']}"
            )

    # Manipulare
    mz = ctx.get("manip_zone", "GREEN")
    ms = ctx.get("manip_score", 0)
    if mz != "GREEN" or ms > 0:
        lines.append(f"\nZona manipulare: {mz} (scor {ms}/100)")

    # KB context
    kb = ctx.get("kb_context", "")
    if kb:
        lines.append(kb)

    # Context auto-invatare (acuratete AI + predictii anterioare)
    learn_ctx = ctx.get("learning_context", "")
    if learn_ctx:
        lines.append(learn_ctx)

    return "\n".join(lines)


# ─────────────────────────────────────────────────────────────
#  PREDICT WITH ALL AI — consensus din toti AI-ii configurati
# ─────────────────────────────────────────────────────────────

def predict_with_all_ai(stock: dict, price_data: dict,
                        manipulation_signals: list) -> dict:
    """
    Trimite TUTUROR AI-ilor configurati (Ollama + OpenAI + Anthropic + DeepSeek)
    acelasi prompt cu:
      - Date tehnice curente (pret, variatie, volum)
      - Istoricul COMPLET de preturi din SQLite (trend real)
      - Alertele anterioare din DB
      - Rezultatele scannerului Dan Toma
      - Contextul KB (strategii + cunostinte utilizator)
      - Planul traderului (entry/sl/tp din watchlist)

    Combina raspunsurile intr-un CONSENSUS cu:
      - directie majoritara (LONG/SHORT/NEUTRAL)
      - target price mediu
      - confidence mediu
      - raspunsurile individuale per AI
      - scor acord (cati AI sunt de acord)

    Returneaza dict complet cu prediction + consensus + individual_responses.
    """
    ticker  = stock["ticker"]
    price   = float(price_data.get("price", 0) or 0)
    change  = float(price_data.get("change_pct", 0) or 0)

    # ── 1. Construieste contextul complet din DB ──────────────────────────────
    db_ctx   = build_ticker_db_context(ticker, price)
    db_block = _format_db_context_for_prompt(db_ctx)

    # ── 2. Contextul planului traderului ─────────────────────────────────────
    trader_plan = ""
    if stock.get("entry_price"):
        trader_plan += f"\n- Entry planificat: ${stock['entry_price']}"
    if stock.get("stop_loss"):
        trader_plan += f"\n- Stop Loss setat: ${stock['stop_loss']}"
    if stock.get("take_profit"):
        trader_plan += f"\n- Take Profit setat: ${stock['take_profit']}"
    if stock.get("notes"):
        trader_plan += f"\n- Note trader: {stock['notes']}"
    if stock.get("tags"):
        trader_plan += f"\n- Tags: {stock['tags']}"

    # ── 3. Context manipulare ─────────────────────────────────────────────────
    manip_ctx = ""
    if manipulation_signals:
        manip_ctx = f"\nSEMNALE MANIPULARE DETECTATE: {json.dumps(manipulation_signals[:5], ensure_ascii=False)}"

    # ── 4. Prompt complet ─────────────────────────────────────────────────────
    system = """Esti un trader expert cu 20 ani experienta. Analizezi un ticker pe baza
datelor tehnice curente SI a istoricului REAL acumulat in baza de date.
IMPORTANT: Datele din DB reprezinta miscari REALE inregistrate de bot — nu simulate.

Returneaza STRICT JSON valid (fara text in afara JSON):
{
  "ticker": "str",
  "direction": "LONG" | "SHORT" | "NEUTRAL",
  "confidence": 0-100,
  "entry": "float ca string ex: 15.42",
  "stop_loss": "float ca string",
  "target1": "float ca string",
  "target2": "float ca string",
  "rr_ratio": "1:X",
  "timeframe": "1m/5m/15m/1H/4H/1D",
  "pattern": "numele pattern-ului detectat",
  "rationale": "explicatie 2-3 fraze BAZATA PE ISTORICUL DIN DB",
  "db_insight": "ce arata istoricul de pret acumulat",
  "price_prediction_1h": "float — pretul estimat dupa 1 ora",
  "price_prediction_4h": "float — pretul estimat dupa 4 ore",
  "price_prediction_24h": "float — pretul estimat dupa 24 ore",
  "manipulation_risk": 0-100,
  "recommendation": "BUY" | "SELL" | "WAIT" | "CAUTION",
  "urgency": "HIGH" | "MEDIUM" | "LOW",
  "key_levels": {"support": "float str", "resistance": "float str"},
  "patterns_detected": ["pattern1", "pattern2"]
}"""

    user_msg = f"""Analizeaza {ticker} si prezice directia:

SITUATIE CURENTA:
- Pret acum: ${price}
- Variatie sesiune: {change:+.2f}%
- Tip pozitie trader: {stock.get('type', 'WATCH')}
- Volum: {price_data.get('volume', 'N/A')}{trader_plan}{manip_ctx}

{db_block}

Pe baza ISTORICULUI REAL din DB si a datelor tehnice curente:
1. Care este directia probabila (LONG/SHORT/NEUTRAL)?
2. Unde va fi pretul dupa 1h, 4h, 24h?
3. Care sunt nivelurile cheie de support/rezistenta?
4. Ce pattern Dan Toma se aplica?"""

    messages = [{"role": "user", "content": user_msg}]

    # ── 5. Apeleaza TOTI AI-ii in paralel ────────────────────────────────────
    c = cfg()
    providers_to_call = []

    # Ollama (GPU local) — primul, cel mai rapid, gratuit
    ollama_url = (c.get("ollama_url") or "").strip()
    if ollama_url:
        try:
            import requests as _rq
            _rq.get(f"{ollama_url}/api/tags", timeout=2)
            providers_to_call.append("ollama")
        except Exception:
            pass

    # Provideri cloud — toti cei cu cheie configurata
    for p, key_field in [("openai", "openai_key"),
                          ("anthropic", "anthropic_key"),
                          ("deepseek", "deepseek_key")]:
        if c.get(key_field, ""):
            providers_to_call.append(p)

    if not providers_to_call:
        return {
            "ok": False,
            "error": "Niciun AI configurat. Adauga cel putin o cheie API sau porneste Ollama.",
            "ticker": ticker,
        }

    add_monitor_log(
        f"[Predict] {ticker} — trimit la {len(providers_to_call)} AI: "
        f"{', '.join(providers_to_call)}",
        "info", ticker
    )

    # Apeluri paralele cu ThreadPoolExecutor
    import concurrent.futures as _cf
    individual: dict[str, dict] = {}

    def _call_one(provider: str):
        _, reply, err = _call_single_provider(provider, messages, system, 1000)
        if not reply:
            return provider, {"error": err or "fara raspuns"}
        try:
            clean = re.sub(r"```json|```", "", reply).strip()
            data  = json.loads(clean)
            data["_provider"] = provider
            return provider, data
        except Exception as e:
            return provider, {"error": f"JSON invalid: {e}", "raw": reply[:200]}

    with _predict_sem:  # max 2 predict simultan — protectie RAM
        with _cf.ThreadPoolExecutor(max_workers=min(len(providers_to_call), 3)) as ex:
            futs = {ex.submit(_call_one, p): p for p in providers_to_call}
            for fut in _cf.as_completed(futs, timeout=60):
                try:
                    prov, result = fut.result()
                    individual[prov] = result
                except Exception as e:
                    individual[futs[fut]] = {"error": str(e)}

    # ── 6. Calculeaza CONSENSUS ───────────────────────────────────────────────
    valid = [v for v in individual.values() if "error" not in v]

    consensus = {
        "direction":    "NEUTRAL",
        "confidence":   0,
        "entry":        None,
        "stop_loss":    None,
        "target1":      None,
        "target2":      None,
        "rr_ratio":     "1:1",
        "timeframe":    "1H",
        "pattern":      "",
        "rationale":    "",
        "db_insight":   "",
        "price_prediction_1h":  None,
        "price_prediction_4h":  None,
        "price_prediction_24h": None,
        "manipulation_risk":    db_ctx.get("manip_score", 0),
        "recommendation":       "WAIT",
        "urgency":              "LOW",
        "key_levels":           {},
        "patterns_detected":    [],
        "agreement_score":      0,   # 0-100 cat sunt de acord AI-urile
        "providers_used":       providers_to_call,
        "providers_responded":  list(individual.keys()),
        "providers_ok":         [v["_provider"] for v in valid],
    }

    if not valid:
        consensus["error"] = "Niciun AI nu a raspuns valid"
        return {
            "ok": False,
            "ticker": ticker,
            "consensus": consensus,
            "individual": individual,
            "db_context": {
                "points":    db_ctx["db_points_count"],
                "trend":     db_ctx["trend_direction"],
                "trend_pct": db_ctx["trend_pct"],
                "manip_zone": db_ctx["manip_zone"],
                "alerts_count": len(db_ctx.get("alerts_history", [])),
                "screener_hits": len(db_ctx.get("screener_hits", [])),
            },
        }

    # Directie majoritara
    dir_votes: dict[str, int] = {}
    for v in valid:
        d = str(v.get("direction", "NEUTRAL")).upper()
        dir_votes[d] = dir_votes.get(d, 0) + 1
    winner_dir = max(dir_votes, key=dir_votes.__getitem__)
    consensus["direction"] = winner_dir

    # Scor acord (% AI-uri care sunt de acord cu directia majoritara)
    agree_count = dir_votes[winner_dir]
    consensus["agreement_score"] = round(agree_count / len(valid) * 100)

    # Media valorilor numerice
    def _avg_field(field: str) -> float | None:
        vals = []
        for v in valid:
            try:
                val = v.get(field)
                if val is not None:
                    vals.append(float(str(val).replace("$", "").replace(",", "")))
            except (ValueError, TypeError):
                pass
        return round(sum(vals) / len(vals), 4) if vals else None

    consensus["confidence"]            = round(
        sum(v.get("confidence", 50) for v in valid) / len(valid)
    )
    consensus["entry"]                  = _avg_field("entry")
    consensus["stop_loss"]              = _avg_field("stop_loss")
    consensus["target1"]                = _avg_field("target1")
    consensus["target2"]                = _avg_field("target2")
    consensus["manipulation_risk"]      = round(
        sum(v.get("manipulation_risk", 0) for v in valid) / len(valid)
    )
    consensus["price_prediction_1h"]    = _avg_field("price_prediction_1h")
    consensus["price_prediction_4h"]    = _avg_field("price_prediction_4h")
    consensus["price_prediction_24h"]   = _avg_field("price_prediction_24h")

    # R:R ratio — din primul AI care a raspuns valid
    for v in valid:
        if v.get("rr_ratio") and v["rr_ratio"] != "1:1":
            consensus["rr_ratio"] = v["rr_ratio"]
            break

    # Pattern — cel mai comun
    patterns: dict[str, int] = {}
    all_detected = []
    for v in valid:
        p = v.get("pattern", "")
        if p:
            patterns[p] = patterns.get(p, 0) + 1
        all_detected.extend(v.get("patterns_detected", []))
    if patterns:
        consensus["pattern"] = max(patterns, key=patterns.__getitem__)
    consensus["patterns_detected"] = list(dict.fromkeys(all_detected))[:8]

    # Timeframe — din primul AI valid
    for v in valid:
        if v.get("timeframe"):
            consensus["timeframe"] = v["timeframe"]
            break

    # Rationale — combinat din toti (primele 2 fraze de la fiecare)
    rationale_parts = []
    for v in valid:
        r = v.get("rationale", "")
        if r:
            # Primele 2 propozitii
            sentences = [s.strip() for s in r.replace(".", ".|").split("|") if s.strip()]
            rationale_parts.append(f"[{v.get('_provider','AI')}] " + ". ".join(sentences[:2]))
    consensus["rationale"] = " | ".join(rationale_parts)

    # DB insight — din primul AI valid
    for v in valid:
        if v.get("db_insight"):
            consensus["db_insight"] = v["db_insight"]
            break

    # Key levels — medii
    supports    = []
    resistances = []
    for v in valid:
        kl = v.get("key_levels", {})
        try:
            s = kl.get("support", "")
            if s:
                supports.append(float(str(s).replace("$", "")))
        except (ValueError, TypeError):
            pass
        try:
            r2 = kl.get("resistance", "")
            if r2:
                resistances.append(float(str(r2).replace("$", "")))
        except (ValueError, TypeError):
            pass
    if supports:
        consensus["key_levels"]["support"] = str(round(sum(supports)/len(supports), 4))
    if resistances:
        consensus["key_levels"]["resistance"] = str(round(sum(resistances)/len(resistances), 4))

    # Recommendation — din directia si urgency majoritara
    rec_votes: dict[str, int] = {}
    urg_votes: dict[str, int] = {}
    for v in valid:
        rec = v.get("recommendation", "WAIT")
        rec_votes[rec] = rec_votes.get(rec, 0) + 1
        urg = v.get("urgency", "LOW")
        urg_votes[urg] = urg_votes.get(urg, 0) + 1
    if rec_votes:
        consensus["recommendation"] = max(rec_votes, key=rec_votes.__getitem__)
    if urg_votes:
        consensus["urgency"] = max(urg_votes, key=urg_votes.__getitem__)

    # ── 7. Salveaza predictiile individuale in ai_learning (feedback loop) ─────
    try:
        import ai_learning as _al
        for _prov, _pred in individual.items():
            if "error" not in _pred:
                _al.save_prediction(ticker, _prov, price, _pred)
    except Exception as _ale:
        logger.debug(f"[AILearning] save predictions {ticker}: {_ale}")

    # ── 8. Rezultat final ─────────────────────────────────────────────────────
    return {
        "ok":       True,
        "ticker":   ticker,
        "price":    price,
        "consensus": consensus,
        "individual": individual,
        "db_context": {
            "points":       db_ctx["db_points_count"],
            "trend":        db_ctx["trend_direction"],
            "trend_pct":    db_ctx["trend_pct"],
            "price_stats":  db_ctx["price_stats"],
            "manip_zone":   db_ctx["manip_zone"],
            "manip_score":  db_ctx["manip_score"],
            "alerts_count": len(db_ctx.get("alerts_history", [])),
            "screener_hits": len(db_ctx.get("screener_hits", [])),
        },
        "generated_at": datetime.now().isoformat(),
    }


def generate_signal_for_market(market):
    """Genereaza semnal din KB pentru o piata"""
    kb         = load_kb()
    mkt_data   = kb.get("markets", {}).get(market, {})
    concepts   = mkt_data.get("concepts", [])
    strategies = {k: v for k, v in kb.get("strategies", {}).items()
                  if v.get("market") == market or v.get("market") == "ALL"}
    if not concepts and not strategies: return None

    parts = []
    for c in concepts[:5]:
        parts.append(f"- {c['topic']}: {c.get('summary','')}")
    for slug, s in list(strategies.items())[:5]:
        d = s.get("data", {})
        parts.append(f"- {s['topic']}: entry={d.get('entry_rules',[''])[0]}")

    system = """Expert trader. JSON strict:
{"market":"str","direction":"LONG/SHORT","entry":"str","stop_loss":"str",
"target1":"str","target2":"str","rr_ratio":"1:X","confidence":0-100,
"pattern":"str","rationale":"str","timeframe":"str"}"""

    reply, err = call_ai(
        [{"role": "user", "content": f"Semnal pentru {market}:\n" + "\n".join(parts)}],
        system=system, max_tokens=400)
    if err or not reply: return None
    try:
        clean = re.sub(r'```json|```', '', reply).strip()
        sig   = json.loads(clean)
        sig["generated_at"] = datetime.now().isoformat()
        sig["source"]       = "KB_AI"
        return sig
    except: return None

# ─────────────────────────────────────────────────────────────
#  PRICE FETCHER
# ─────────────────────────────────────────────────────────────
# ── Mapare ticker intern → simbol yfinance cu pret REAL ──────────────────────
# Futures = pretul real al instrumentului (nu ETF-uri care sunt fractii)
# GC=F  = Gold Futures (~$3300/oz, nu GLD ETF la $240)
# YM=F  = Dow Jones Futures (~$44000, nu DIA ETF la $430)
# NQ=F  = Nasdaq-100 Futures (~$20000, nu QQQ ETF la $480)
# ES=F  = S&P 500 Futures (~$5700, nu SPY ETF la $570)
# CL=F  = Crude Oil Futures (~$70/barrel, nu USO ETF)
# BTC-USD = Bitcoin pret real (~$84000, nu GBTC ETF la $25)
SYMBOL_MAP = {
    # Metale pretioase
    "GOLD":      "GC=F",      # Gold Futures — pret real aur $/oz
    "XAU":       "GC=F",
    "XAUUSD":    "GC=F",
    "SILVER":    "SI=F",      # Silver Futures
    "XAGUSD":    "SI=F",

    # Indici (futures = valoarea reala, nu ETF-ul fractional)
    "US30":      "YM=F",      # Dow Jones Futures
    "DJ30":      "YM=F",
    "DOW":       "YM=F",
    "NASDAQ":    "NQ=F",      # Nasdaq-100 Futures
    "NQ":        "NQ=F",
    "NQ100":     "NQ=F",
    "SP500":     "ES=F",      # S&P 500 Futures
    "SPX":       "ES=F",
    "US500":     "ES=F",
    "DAX":       "^GDAXI",    # DAX Germany
    "FTSE":      "^FTSE",     # FTSE 100

    # Crypto — pret real USD
    "BTCUSD":    "BTC-USD",   # Bitcoin real (~$84000)
    "BTC":       "BTC-USD",
    "BITCOIN":   "BTC-USD",
    "ETHUSD":    "ETH-USD",   # Ethereum
    "ETH":       "ETH-USD",
    "SOLUSD":    "SOL-USD",
    "SOL":       "SOL-USD",

    # Forex (X = exchange rate)
    "EURUSD":    "EURUSD=X",
    "EUR":       "EURUSD=X",
    "GBPUSD":    "GBPUSD=X",
    "GBP":       "GBPUSD=X",
    "USDJPY":    "JPY=X",
    "AUDUSD":    "AUDUSD=X",
    "USDCHF":    "CHF=X",
    "USDCAD":    "CAD=X",

    # Energie (futures)
    "CRUDE_OIL": "CL=F",      # Crude Oil WTI Futures
    "OIL":       "CL=F",
    "WTI":       "CL=F",
    "BRENT":     "BZ=F",      # Brent Oil Futures
    "NATGAS":    "NG=F",      # Natural Gas Futures
}
price_cache      = {}
price_cache_lock = threading.Lock()

def get_price(ticker):
    """
    Returneaza pretul real al unui ticker via yfinance (sursa primara)
    sau Alpha Vantage (sursa secundara daca e configurata).
    Cache 60s per ticker, thread-safe.
    """
    mapped = SYMBOL_MAP.get(ticker.upper(), ticker.upper())
    now    = time.time()
    with price_cache_lock:
        if mapped in price_cache and now - price_cache[mapped]["ts"] < 120:  # v14: cache 120s
            return price_cache[mapped]["data"]

    # ── Sursa 1: yfinance (gratuit, date reale) ───────────────────────────────
    if _YF_AVAILABLE:
        try:
            with _srv_yf_sem:   # v14: max 3 cereri simultane
                _srv_yf_throttle()
                t = _yf.Ticker(mapped)

                # ── Strategie 1: fast_info (cel mai rapid) ────────────────────────
                price = 0.0
                prev_close = 0.0
                volume = 0
                try:
                    info = t.fast_info
                    for attr in ("last_price", "regular_market_price",
                                 "regularMarketPrice", "lastPrice"):
                        val = getattr(info, attr, None)
                        if val and float(val) > 0:
                            price = float(val)
                            break
                    prev_close = float(
                        getattr(info, "previous_close", None) or
                        getattr(info, "regularMarketPreviousClose", None) or 0
                    )
                    volume = int(getattr(info, "three_month_average_volume", 0) or 0)
                except Exception:
                    pass

                # ── Strategie 2: history 5d/1d (robust pentru futures YM=F, GC=F) ─
                if price <= 0:
                    try:
                        hist = _srv_yf_retry(lambda: t.history(period="5d", interval="1d"))
                        if not hist.empty:
                            price      = float(hist["Close"].iloc[-1])
                            prev_close = float(hist["Close"].iloc[-2]) if len(hist) >= 2 else 0.0
                            volume     = int(hist["Volume"].iloc[-1]) if "Volume" in hist else 0
                    except Exception:
                        pass

                # ── Strategie 3: history 1d/1m — pretul din ultimul minut tranzactionat
                if price <= 0:
                    try:
                        hist1m = _srv_yf_retry(lambda: t.history(period="1d", interval="1m"))
                        if not hist1m.empty:
                            price = float(hist1m["Close"].iloc[-1])
                            if prev_close <= 0 and len(hist1m) > 0:
                                prev_close = float(hist1m["Open"].iloc[0])
                    except Exception:
                        pass

                # ── Strategie 4: t.info complet (cel mai lent dar complet) ─────────
                if price <= 0:
                    try:
                        full = _srv_yf_retry(lambda: t.info)
                        for k in ("regularMarketPrice", "currentPrice", "lastPrice",
                                  "ask", "bid", "previousClose"):
                            v = full.get(k)
                            if v and float(v) > 0:
                                price = float(v)
                                break
                        if prev_close <= 0:
                            prev_close = float(full.get("previousClose", 0) or
                                              full.get("regularMarketPreviousClose", 0) or 0)
                        if volume == 0:
                            volume = int(full.get("volume", 0) or
                                        full.get("regularMarketVolume", 0) or 0)
                    except Exception:
                        pass

            if price > 0:
                change     = round(price - prev_close, 4) if prev_close else 0.0
                change_pct = round((change / prev_close) * 100, 2) if prev_close else 0.0
                is_forex   = "=X" in mapped
                is_crypto  = "-USD" in mapped
                decimals   = 5 if is_forex else 2 if (price > 100 or is_crypto) else 4
                data = {
                    "ticker":     ticker,
                    "symbol":     mapped,
                    "price":      round(price, decimals),
                    "change":     round(change, decimals),
                    "change_pct": change_pct,
                    "volume":     str(volume) if volume else "N/A",
                    "prev_close": round(prev_close, decimals),
                    "source":     "yfinance_live",
                }
                with price_cache_lock:
                    price_cache[mapped] = {"data": data, "ts": now}
                record_price(ticker, price)
                return data
        except Exception as e:
            add_monitor_log(f"yfinance eroare {mapped}: {e}", "warn")

    # ── Sursa 2: Finnhub quote (fallback via DataProviderManager) ───────────────
    c = cfg()
    if _DP_AVAILABLE and c.get("finnhub_key"):
        try:
            pm = get_provider_manager(c)
            if pm and pm.finnhub:
                fh = pm.finnhub.get_quote(mapped)
                if fh and fh.get("price", 0) > 0:
                    data = {
                        "ticker": ticker, "symbol": mapped,
                        "price": float(fh.get("price", 0)),
                        "change": float(fh.get("change", 0) or 0),
                        "change_pct": float(fh.get("change_pct", 0) or 0),
                        "volume": fh.get("volume", "N/A"),
                        "source": "finnhub",
                    }
                    with price_cache_lock:
                        price_cache[mapped] = {"data": data, "ts": now}
                    record_price(ticker, data["price"])
                    return data
        except Exception:
            pass

    # ── Sursa 3: EROARE — date indisponibile ──────────────────────────────────
    add_monitor_log(f"[get_price] Nu pot obtine pret real pentru {mapped}", "error")
    return {
        "ticker": ticker, "symbol": mapped,
        "price": 0.0, "change": 0.0, "change_pct": 0.0,
        "volume": "N/A", "source": "unavailable",
        "error": "Pret indisponibil — instaleaza yfinance sau configureaza Alpha Vantage",
    }

# ─────────────────────────────────────────────────────────────
#  MONITOR ENGINE
# ─────────────────────────────────────────────────────────────
monitor_lock   = threading.Lock()
monitor_thread = None
premarket_thread = None
monitor_active = False

def monitor_worker():
    """
    Monitor principal — ruleaza non-stop.
    Fiecare ticker este monitorizat DOAR cat timp piata lui e deschisa.
    Starea open/close si pretul de deschidere sesiune sunt persistate in SQLite.
    """
    global monitor_active
    add_monitor_log("Monitor v6 pornit — urmarire continua cu memorie persistenta", "info")

    _last_import_sync = 0   # timestamp ultima sincronizare din imports/

    # ── Sync IMEDIAT la pornire — incarca watchlist din imports/ ─────────────
    try:
        os.makedirs(os.path.join(BASE, "imports"), exist_ok=True)
        import_stocks = load_import_watchlist()
        if import_stocks:
            added = merge_into_watchlist(import_stocks)
            add_monitor_log(
                f"[Monitor Start] Watchlist incarcat: {len(import_stocks)} tickere"
                f"{f', {added} noi' if added else ''} din imports/watchlist.json",
                "info"
            )
        else:
            # Incearca sa reconstruiasca din data/watchlist.json daca exista
            wl = load_watchlist()
            n  = len(wl.get("stocks", []))
            add_monitor_log(
                f"[Monitor Start] Watchlist curent: {n} tickere din data/watchlist.json"
                if n else
                "[Monitor Start] Watchlist gol — asteapta import din trading.py",
                "info" if n else "warn"
            )
    except Exception as _ms_e:
        add_monitor_log(f"[Monitor Start] Eroare sync initial: {_ms_e}", "error")

    while True:
        c = cfg()
        if not get_active_providers():
            time.sleep(60); continue

        # ── Sync automat din imports/watchlist.json la fiecare 10 secunde ────
        now_ts = time.time()
        if now_ts - _last_import_sync >= 10:  # Sync la 10s — preia modificarile rapid
            _last_import_sync = now_ts
            try:
                import_stocks = load_import_watchlist()
                if import_stocks:
                    # Identifica tickerele cu adevarat noi (inainte de merge)
                    wl_before  = {s["ticker"] for s in load_watchlist().get("stocks", [])}
                    added      = merge_into_watchlist(import_stocks)
                    if added > 0:
                        add_monitor_log(
                            f"[AutoSync] {added} tickere noi din imports/watchlist.json", "info")

                        # ── Porneste imediat scanarea cu filtrare manipulare ──
                        # Selecteaza DOAR tickerele cu adevarat noi
                        new_stocks = [
                            s for s in import_stocks
                            if s.get("ticker", "").upper() not in wl_before
                            and s.get("telegram_id", "").strip()
                        ]
                        if new_stocks:
                            add_monitor_log(
                                f"[AutoSync] Pornire scanare imediata cu filtrare "
                                f"manipulare pentru {len(new_stocks)} tickere noi",
                                "info"
                            )
                            # Ruleaza in thread separat — nu blocheaza monitor_worker
                            threading.Thread(
                                target=scan_and_send_filtered,
                                args=(new_stocks, "watchlist_import"),
                                daemon=True,
                                name="ScanFiltered-Import"
                            ).start()

                    # Sterge tickerele care nu mai sunt in imports (au fost remove-uite)
                    import_tickers = {s["ticker"].upper() for s in import_stocks}
                    wl_now = load_watchlist()
                    changed = False
                    for s in wl_now.get("stocks", []):
                        t   = s.get("ticker", "").upper()
                        src = s.get("source", "")
                        if src in ("premarket_import", "trading_bot") and t not in import_tickers:
                            wl_now["stocks"] = [
                                x for x in wl_now["stocks"]
                                if x.get("ticker", "").upper() != t
                            ]
                            changed = True
                            add_monitor_log(
                                f"[AutoSync] {t} scos din monitorizare "
                                f"(sters din trading bot)", "info")
                    if changed:
                        save_watchlist(wl_now)
            except Exception as _se:
                add_monitor_log(f"[AutoSync] Eroare: {_se}", "error")

        # ── Procesare coada broadcast (din trading.py → server.py) ───────────
        try:
            process_broadcast_queue()
        except Exception as _bc_err:
            add_monitor_log(f"[Broadcast] Eroare procesare coada: {_bc_err}", "error")

        # ── Verificare watchlist cu filtrare manipulare (o data la 5 min) ─────
        try:
            _wl_manip_check_interval = 300  # 5 minute
            if not hasattr(monitor_worker, "_last_wl_check"):
                monitor_worker._last_wl_check = 0
            if time.time() - monitor_worker._last_wl_check >= _wl_manip_check_interval:
                monitor_worker._last_wl_check = time.time()
                check_watchlist_manipulation_and_alert()
        except Exception as _wl_err:
            add_monitor_log(f"[WL-Check] Eroare: {_wl_err}", "error")

        # ── Scanare KB prospecte watchlist (o data la 30 min) ─────────────────
        try:
            _wl_kb_interval = 3600   # 60 minute (redus de la 30 — economie RAM)
            if not hasattr(monitor_worker, "_last_kb_scan"):
                monitor_worker._last_kb_scan = 0
            if time.time() - monitor_worker._last_kb_scan >= _wl_kb_interval:
                monitor_worker._last_kb_scan = time.time()
                threading.Thread(
                    target=scan_watchlist_kb_prospects,
                    daemon=True,
                    name="WLKBScan"
                ).start()
        except Exception as _kb_err:
            add_monitor_log(f"[WLScan] Eroare planificare: {_kb_err}", "error")

        wl     = load_watchlist()
        stocks = wl.get("stocks", [])
        if not stocks:
            time.sleep(15); continue

        now_utc = datetime.utcnow()
        with monitor_lock: monitor_active = True
        any_active = False

        for stock in stocks:
            if not stock.get("active", True): continue
            ticker   = stock["ticker"]
            tg_id    = stock.get("telegram_id", "").strip()
            mkey     = get_market_for_ticker(stock)
            open_now = is_market_open(mkey)

            # Recupereaza starea de la ultima rulare (persistent in SQLite)
            was_open, session_open_price = get_market_state(ticker)

            # ── TRANZITIE: piata tocmai s-a DESCHIS ──
            if open_now and was_open is False:
                add_monitor_log(f"DESCHIDERE PIATA: {ticker} ({mkey}) — incep monitorizarea", "study", ticker)
                try:
                    pd = get_price(ticker)
                    session_open_price = pd["price"]
                    set_market_state(ticker, True, session_open_price)
                    if tg_id:
                        now_str = now_utc.strftime("%d.%m.%Y %H:%M UTC")
                        sched   = MARKET_SCHEDULES.get(mkey, {})
                        send_telegram(tg_id,
                            f"🔔 <b>PIATA DESCHISA — {ticker}</b>\n"
                            f"━━━━━━━━━━━━━━━━━━━━\n"
                            f"📊 {sched.get('label', mkey)} | 🕒 {now_str}\n"
                            f"💰 Pret deschidere: <b>${pd['price']:.2f}</b>\n"
                            f"📋 Pozitia ta: <b>{stock.get('type','')}</b>\n"
                            f"🤖 Monitorizare activa pana la inchidere!")
                except Exception as e:
                    add_monitor_log(f"Eroare deschidere {ticker}: {e}", "error", ticker)

            # ── TRANZITIE: piata tocmai s-a INCHIS ──
            elif not open_now and was_open is True:
                add_monitor_log(f"INCHIDERE PIATA: {ticker} ({mkey}) — opresc monitorizarea", "info", ticker)
                try:
                    pd          = get_price(ticker)
                    start_px    = session_open_price or pd["price"]
                    session_chg = (pd["price"] - start_px) / start_px * 100 if start_px else 0
                    set_market_state(ticker, False, None)
                    if tg_id:
                        dir_icon = "📈" if session_chg > 0 else "📉"
                        now_str  = now_utc.strftime("%d.%m.%Y %H:%M UTC")
                        send_telegram(tg_id,
                            f"🔕 <b>PIATA INCHISA — {ticker}</b>\n"
                            f"━━━━━━━━━━━━━━━━━━━━\n"
                            f"💰 Pret inchidere: <b>${pd['price']:.2f}</b>\n"
                            f"{dir_icon} Variatie sesiune: <b>{session_chg:+.2f}%</b>\n"
                            f"📋 Pozitia ta: <b>{stock.get('type','')}</b>\n"
                            f"💤 Piata inchisa. Reluare la urmatoarea deschidere.\n"
                            f"🕒 {now_str}")
                except Exception as e:
                    add_monitor_log(f"Eroare inchidere {ticker}: {e}", "error", ticker)

            # Prima rulare (was_open=None) — seteaza starea curenta fara notificare
            elif was_open is None:
                set_market_state(ticker, open_now,
                                 get_price(ticker)["price"] if open_now else None)

            else:
                # Actualizeaza starea fara tranzitie
                set_market_state(ticker, open_now,
                                 session_open_price if open_now else None)

            # ── MONITORIZARE ACTIVA: piata deschisa ──
            if not open_now:
                continue

            any_active = True
            try:
                pd    = get_price(ticker)
                price = pd["price"]
                record_price(ticker, price)

                ch5m  = get_price_change_pct(ticker, 5)
                ch15m = get_price_change_pct(ticker, 15)
                sthr  = c.get("sudden_move_threshold", 1.5)
                mthr  = c.get("manipulation_threshold", 3.0)

                add_monitor_log(f"{ticker} @ ${price:.2f} ({ch5m:+.2f}% 5m) [{mkey}]", "info", ticker)

                # Miscare brusca (cu cooldown)
                if abs(ch5m) >= sthr and can_send_alert(ticker, "SUDDEN_MOVE"):
                    alert = {"ticker": ticker, "type": "SUDDEN_MOVE",
                             "severity": "HIGH" if abs(ch5m) > 3 else "MEDIUM",
                             "change_pct": ch5m, "price": price,
                             "notes": stock.get("notes", "")}
                    save_alert(alert)
                    if tg_id:
                        ok, err = send_telegram(tg_id, format_telegram_alert(stock, "SUDDEN_MOVE", alert))
                        add_monitor_log(f"TG miscare {ticker}: {'OK' if ok else err}", "info" if ok else "error", ticker)
                        stock["alerts_sent"] = stock.get("alerts_sent", 0) + 1
                        mark_alert_sent(ticker, "SUDDEN_MOVE")
                        # ── Inregistrare performanta ──────────────────────────
                        if _BRIDGE_AVAILABLE:
                            try:
                                _bridge.performance_tracker.record_alert(
                                    ticker, "SUDDEN_MOVE", price, tg_id,
                                    criteria_snapshot=_bridge.scan_criteria.get_all()
                                )
                            except Exception: pass

                # ── Manipulare — clasificare VERDE/GALBEN/ROSU ──────────────
                zone_result = classify_manipulation_zone(ticker, price)
                manip       = zone_result["signals"]
                zone        = zone_result["zone"]

                if zone == "RED":
                    # Rosu: invata din manipulare, nu trimite nimic
                    _learn_manipulation_pattern(ticker, price, zone_result)
                    add_monitor_log(
                        f"[Manip-RED] {ticker} score={zone_result['score']} — blocat, invatare salvata",
                        "learn", ticker
                    )
                elif zone == "YELLOW":
                    # Galben: trimite numai daca R:R e suficient
                    entry_px = stock.get("entry_price")
                    sl_px    = stock.get("stop_loss")
                    tp_px    = stock.get("take_profit")
                    rr_ok    = False
                    rr_val   = 0.0
                    if entry_px and sl_px and tp_px:
                        risk   = abs(float(entry_px) - float(sl_px))
                        reward = abs(float(entry_px) - float(tp_px))
                        rr_val = reward / max(risk, 1e-9)
                        rr_ok  = rr_val >= 1.5
                    if rr_ok and tg_id and can_send_alert(ticker, "MANIP_YELLOW"):
                        yellow_msg = (
                            f"⚠️ <b>RISC MEDIU — {ticker}</b>\n"
                            f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
                            f"💰 Pret: <b>${price:.4f}</b> | Score manip: {zone_result['score']}/100\n"
                            f"📊 R:R estimat: <b>1:{rr_val:.1f}</b> — sansa de castig\n\n"
                            f"{zone_result['justification']}"
                        )
                        ok, err = send_telegram(tg_id, yellow_msg)
                        add_monitor_log(
                            f"[Manip-YELLOW] {ticker} R:R={rr_val:.1f} — {'trimis' if ok else err}",
                            "study", ticker
                        )
                        mark_alert_sent(ticker, "MANIP_YELLOW")
                    else:
                        _learn_manipulation_pattern(ticker, price, zone_result)
                        add_monitor_log(
                            f"[Manip-YELLOW] {ticker} R:R={rr_val:.1f} insuf — invatare, fara alerta",
                            "learn", ticker
                        )
                else:
                    # Verde: procesare normala (alerte existente)
                    high = [s for s in manip if s.get("score", 0) > 50]
                    if high and can_send_alert(ticker, "MANIPULATION"):
                        alert = {"ticker": ticker, "type": "MANIPULATION",
                                 "severity": "HIGH", "price": price, "signals": high}
                        save_alert(alert)
                        if tg_id:
                            ok, err = send_telegram(tg_id, format_telegram_alert(stock, "MANIPULATION", alert))
                            add_monitor_log(f"TG manip {ticker}: {'OK' if ok else err}", "info" if ok else "error", ticker)
                            stock["alerts_sent"] = stock.get("alerts_sent", 0) + 1
                            mark_alert_sent(ticker, "MANIPULATION")
                            if _BRIDGE_AVAILABLE:
                                try:
                                    _bridge.performance_tracker.record_alert(
                                        ticker, "MANIPULATION", price, tg_id,
                                        criteria_snapshot=_bridge.scan_criteria.get_all()
                                    )
                                except Exception: pass

                # Analiza AI din KB — cu cooldown (nu la fiecare ciclu!)
                if c.get("cycle_analysis", True) and tg_id and can_send_alert(ticker, "AI_ANALYSIS"):
                    analysis = analyze_stock_with_ai(stock, pd, manip)
                    if analysis:
                        stock["last_analysis"]      = analysis
                        stock["last_analysis_time"] = time.time()
                        urgency   = analysis.get("urgency", "LOW")
                        conf      = analysis.get("confidence", 0)
                        manip_r   = analysis.get("manipulation_risk", 0)
                        direction = analysis.get("direction", "NEUTRAL")
                        rec       = analysis.get("recommendation", "WAIT")
                        add_monitor_log(f"AI {ticker}: {direction} conf={conf}% manip={manip_r}%", "learn", ticker)

                        if manip_r >= 60:
                            msg = format_telegram_alert(stock, "AI_ANALYSIS", {
                                "price": price,
                                "analysis": f"⚠️ RISC MANIPULARE {manip_r}%\n"
                                            f"{analysis.get('manipulation_explanation','')}\n"
                                            f"Pattern: {analysis.get('pattern','')}\n"
                                            f"Recomandare: {rec}"})
                        elif urgency == "HIGH" or conf >= 70:
                            msg = format_telegram_alert(stock, "SIGNAL", {"signal": analysis})
                        else:
                            dir_icon = "🟢" if direction == "LONG" else ("🔴" if direction == "SHORT" else "⚪")
                            now_str  = datetime.now().strftime("%d.%m.%Y %H:%M")
                            msg = (f"📊 <b>RAPORT CICLIC — {ticker}</b>\n"
                                   f"━━━━━━━━━━━━━━━━━━━━\n"
                                   f"💰 Pret: <b>${price:.2f}</b> ({ch5m:+.2f}% 5m)\n"
                                   f"{dir_icon} Directie: <b>{direction}</b> | Conf: <b>{conf}%</b>\n"
                                   f"🎯 Entry: {analysis.get('entry','—')} | SL: {analysis.get('stop_loss','—')}\n"
                                   f"📋 Pattern: {analysis.get('pattern','—')}\n"
                                   f"💡 {analysis.get('rationale','')[:120]}\n"
                                   f"✅ Rec: <b>{rec}</b>\n"
                                   f"🕒 {now_str} | 📈 {mkey}")
                        ok, err = send_telegram(tg_id, msg)
                        add_monitor_log(f"TG ciclu {ticker}: {'OK' if ok else err}", "info" if ok else "error", ticker)
                        stock["alerts_sent"] = stock.get("alerts_sent", 0) + 1
                        mark_alert_sent(ticker, "AI_ANALYSIS")

                stock["last_price"]     = price
                stock["last_change_5m"] = ch5m
                stock["market_open"]    = True

            except Exception as e:
                add_monitor_log(f"Eroare {ticker}: {e}", "error", ticker)
            time.sleep(2)  # 2s intre tickers — reduce presiunea pe yfinance (era 1s)

        wl["stocks"] = stocks
        save_watchlist(wl)
        with monitor_lock: monitor_active = any_active

        if any_active:
            interval = max(c.get("monitor_interval_sec", 120), 60)  # minim 60s
            add_monitor_log(f"Ciclu complet. Urmatorul in {interval}s", "info")
            time.sleep(interval)
        else:
            time.sleep(60)



# ─────────────────────────────────────────────────────────────
#  PRE-MARKET ENGINE
# ─────────────────────────────────────────────────────────────

def get_market_for_ticker(stock):
    """Detecteaza piata unui ticker din campul market_type sau type"""
    mt = stock.get("market_type", "").lower().strip()
    if mt:
        return MARKET_TYPE_MAP.get(mt, "NYSE")
    # Fallback dupa ticker
    t = stock.get("ticker", "").upper()
    if t in MARKET_SCHEDULES: return t
    if any(x in t for x in ["BTC","ETH","SOL","BNB","XRP","DOGE"]): return "CRYPTO"
    if t in ["GOLD","XAU","GLD","SLV","SILVER"]: return "GOLD"
    if t in ["EURUSD","GBPUSD","USDJPY","AUDUSD"]: return "FOREX"
    return "NYSE"   # default: actiuni SUA

def minutes_to_market_open(market_key):
    """
    Returneaza minutele pana la urmatoarea deschidere a pietei.
    Negativ = piata deja deschisa. None = nu are program fix (crypto).
    """
    sched = MARKET_SCHEDULES.get(market_key)
    if not sched: return None
    if sched["open"] == "00:00" and sched["close"] == "23:59": return None  # 24/7

    now_utc = datetime.utcnow()
    day_of_week = now_utc.weekday()

    # Parse open/close
    oh, om = map(int, sched["open"].split(":"))
    ch, cm = map(int, sched["close"].split(":"))

    open_today  = now_utc.replace(hour=oh, minute=om, second=0, microsecond=0)
    close_today = now_utc.replace(hour=ch, minute=cm, second=0, microsecond=0)

    # Daca piata e deja deschisa azi
    if day_of_week in sched["days"] and open_today <= now_utc <= close_today:
        return -1   # deja deschisa

    # Cauta urmatoarea zi de tranzactionare
    for offset in range(1, 8):
        candidate_day = datetime.utcnow() + timedelta(days=offset)
        if candidate_day.weekday() in sched["days"]:
            next_open = candidate_day.replace(hour=oh, minute=om, second=0, microsecond=0)
            diff = (next_open - now_utc).total_seconds() / 60
            return int(diff)
    return None

def is_market_open(market_key):
    """True daca piata e deschisa acum"""
    mins = minutes_to_market_open(market_key)
    if mins is None: return True   # crypto 24/7
    return mins < 0

def load_import_watchlist():
    """
    Citeste imports/watchlist.json si returneaza lista de stocks.
    Suporta doua formate:
      - Lista directa: [{ticker, type, telegram_id, ...}, ...]
      - Obiect cu cheie stocks: {"stocks": [...]}
    """
    if not os.path.exists(IMPORT_WATCHLIST_FILE):
        return []
    try:
        with open(IMPORT_WATCHLIST_FILE, encoding="utf-8") as f:
            raw = json.load(f)
        if isinstance(raw, list):
            items = raw
        elif isinstance(raw, dict):
            items = raw.get("stocks", raw.get("watchlist", []))
        else:
            return []
        stocks = []
        for item in items:
            t = str(item.get("ticker", "")).strip().upper()
            if not t: continue
            stocks.append({
                "ticker":       t,
                "type":         str(item.get("type", "WATCH")).upper(),
                "telegram_id":  str(item.get("telegram_id", "")),
                "notes":        str(item.get("notes", "")),
                "market_type":  str(item.get("market_type", "")).lower(),
                "tags":         str(item.get("tags", "")),
                "entry_price":  item.get("entry_price"),
                "stop_loss":    item.get("stop_loss"),
                "take_profit":  item.get("take_profit"),
                "float_shares": item.get("float_shares", 0),
                "volume":       item.get("volume", 0),
                "added":        datetime.now().isoformat(),
                "last_price":   None, "last_analysis": None,
                "last_analysis_time": 0, "alerts_sent": 0, "active": True,
                "source": "trading_bot",
            })
        return stocks
    except Exception as e:
        add_monitor_log(f"Eroare citire imports/watchlist.json: {e}", "error")
        return []

def merge_into_watchlist(new_stocks):
    """
    Adauga tickerele noi in watchlist si actualizeaza toate campurile
    celor existente (telegram_id, notes, type, entry_price, stop_loss etc.).
    Returneaza numarul de tickere cu adevarat noi (adaugate, nu doar actualizate).
    """
    if not new_stocks:
        return 0
    wl       = load_watchlist()
    existing = {s["ticker"]: i for i, s in enumerate(wl.get("stocks", []))}
    added    = 0

    for s in new_stocks:
        ticker = s.get("ticker", "").upper().strip()
        if not ticker:
            continue

        if ticker not in existing:
            # Ticker nou — adauga complet
            wl.setdefault("stocks", []).append({
                "ticker":      ticker,
                "type":        str(s.get("type", "WATCH")).upper(),
                "telegram_id": str(s.get("telegram_id", "")),
                "notes":       str(s.get("notes", "")),
                "market_type": str(s.get("market_type", "")).lower(),
                "tags":        str(s.get("tags", "")),
                "entry_price": s.get("entry_price"),
                "stop_loss":   s.get("stop_loss"),
                "take_profit": s.get("take_profit"),
                "float_shares":s.get("float_shares", 0),
                "volume":      s.get("volume", 0),
                "added":       s.get("added", datetime.now().isoformat()),
                "last_price":  None, "last_analysis": None,
                "last_analysis_time": 0, "alerts_sent": 0, "active": True,
                "source":      s.get("source", "trading_bot"),
            })
            existing[ticker] = len(wl["stocks"]) - 1
            added += 1
        else:
            # Ticker existent — actualizeaza campurile modificate
            idx = existing[ticker]
            ex  = wl["stocks"][idx]
            if s.get("telegram_id"): ex["telegram_id"] = str(s["telegram_id"])
            if s.get("notes"):       ex["notes"]       = str(s["notes"])
            if s.get("type"):        ex["type"]        = str(s["type"]).upper()
            if s.get("market_type"): ex["market_type"] = str(s["market_type"]).lower()
            if s.get("tags"):        ex["tags"]        = str(s["tags"])
            if s.get("entry_price") is not None: ex["entry_price"] = s["entry_price"]
            if s.get("stop_loss")   is not None: ex["stop_loss"]   = s["stop_loss"]
            if s.get("take_profit") is not None: ex["take_profit"] = s["take_profit"]
            # Asigura ca ticker-ul e activ
            ex["active"] = True

    save_watchlist(wl)
    return added

def analyze_new_ticker_on_import(stock):
    """
    Analiza completa automata la importul unui ticker nou din watchlist.json.
    Pipeline complet cu FILTRARE MANIPULARE:
      1. Preia pretul curent
      2. Clasifica zona de manipulare (VERDE/GALBEN/ROSU)
         - ROSU  (score 66+): NU trimite, doar invata din pattern
         - GALBEN (36-65): trimite cu avertisment daca R:R >= 1.5
         - VERDE  (0-35):  trimite analiza completa normala
      3. Ruleaza pipeline-ul complet (PatternDetector, DanTomaEngine,
         CustomPatterns, DeepSeek AI) doar pentru VERDE/GALBEN
      4. Trimite rezultatul filtrat pe Telegram
    """
    ticker = stock.get("ticker", "")
    tg_id  = stock.get("telegram_id", "").strip()
    if not tg_id:
        add_monitor_log(
            f"[AutoAnalyze] {ticker}: telegram_id lipsa, sar analiza", "info", ticker)
        return

    add_monitor_log(
        f"[AutoAnalyze] {ticker}: start analiza cu filtrare manipulare", "learn", ticker)

    # ── PASUL 1: Pret curent ─────────────────────────────────────────────────
    try:
        pd_data = get_price(ticker)
        price   = pd_data["price"]
    except Exception as _pe:
        add_monitor_log(
            f"[AutoAnalyze] {ticker}: nu pot obtine pretul ({_pe}), sar analiza",
            "error", ticker)
        return

    # ── PASUL 2: Filtrare manipulare ─────────────────────────────────────────
    zone_result = classify_manipulation_zone(ticker, price)
    zone        = zone_result["zone"]
    score       = zone_result["score"]

    if zone == "RED":
        # Manipulare ridicata — invata si ignora
        _learn_manipulation_pattern(ticker, price, zone_result)
        add_monitor_log(
            f"[AutoAnalyze] {ticker} BLOCAT manipulare ROSIE score={score} "
            f"— semnal ignorat, pattern salvat in KB",
            "learn", ticker
        )
        # Notifica userul ca tickerul a fost blocat
        send_telegram(
            tg_id,
            f"🔴 <b>{ticker}</b> — Semnal BLOCAT\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"⚠️ Manipulare ridicată detectată (score: <b>{score}/100</b>)\n"
            f"💰 Preț curent: <b>${price:.4f}</b>\n\n"
            f"📚 Pattern salvat pentru învățare.\n"
            f"<i>Nu s-a trimis semnal de tranzacționare.</i>"
        )
        return

    if zone == "YELLOW":
        # Verifica R:R
        entry = stock.get("entry_price")
        sl    = stock.get("stop_loss")
        tp    = stock.get("take_profit")
        rr_val = 0.0
        rr_ok  = False
        if entry and sl and tp:
            risk   = abs(float(entry) - float(sl))
            reward = abs(float(entry) - float(tp))
            rr_val = reward / max(risk, 1e-9)
            rr_ok  = rr_val >= 1.5

        if not rr_ok:
            _learn_manipulation_pattern(ticker, price, zone_result)
            add_monitor_log(
                f"[AutoAnalyze] {ticker} GALBEN R:R={rr_val:.1f} insuficient "
                f"— blocat, pattern salvat",
                "learn", ticker
            )
            send_telegram(
                tg_id,
                f"🟡 <b>{ticker}</b> — Semnal cu risc mediu\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"⚠️ Manipulare medie (score: <b>{score}/100</b>)\n"
                f"💰 Preț curent: <b>${price:.4f}</b>\n"
                f"📐 R:R calculat: <b>1:{rr_val:.1f}</b> (minim necesar: 1:1.5)\n\n"
                f"<i>Semnal netrimes — R:R insuficient. "
                f"Adaugă entry/SL/TP cu /wledit {ticker} pentru evaluare completă.</i>"
            )
            return
        # GALBEN cu R:R ok — continua cu analiza, va include avertisment
        add_monitor_log(
            f"[AutoAnalyze] {ticker} GALBEN R:R={rr_val:.1f} OK "
            f"— continua cu analiza + avertisment",
            "info", ticker
        )

    # VERDE (sau GALBEN cu R:R ok) — ruleaza pipeline-ul complet
    add_monitor_log(
        f"[AutoAnalyze] {ticker} VERDE score={score} — rulare pipeline complet",
        "learn", ticker
    )

    # ── PASUL 3: Pipeline analiza completa ───────────────────────────────────
    try:
        import trading as _trd
        result = _trd.full_analysis_for_import(stock)

        if result.get("error"):
            add_monitor_log(
                f"[AutoAnalyze] {ticker}: {result['error']}", "error", ticker)
            send_telegram(
                tg_id,
                f"⚠️ <b>AutoAnalyze {ticker}</b>\n{result['error']}"
            )
            return

        # ── PASUL 4: Construieste mesajul cu badge manipulare ─────────────────
        msg = _trd.format_full_analysis_telegram(result)

        # Adauga header manipulare la inceputul mesajului
        if zone == "GREEN":
            manip_badge = (
                f"✅ <b>Manipulare SCĂZUTĂ</b> (score: {score}/100) — semnal curat\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
            )
        else:  # YELLOW cu R:R ok
            manip_badge = (
                f"⚠️ <b>Manipulare MEDIE</b> (score: {score}/100) | R:R 1:{rr_val:.1f}\n"
                f"{zone_result['justification']}\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
            )
        msg = manip_badge + msg

        ok, err = send_telegram(tg_id, msg)
        add_monitor_log(
            f"[AutoAnalyze] {ticker} [{zone} score={score}] TG → {tg_id}: "
            f"{'OK' if ok else err}",
            "info" if ok else "error", ticker
        )

        # Inregistreaza in bridge pentru self-learning
        try:
            import bridge as _br
            direction = result.get("aggregate_score", {}).get("signal", "NEUTRAL")
            _br.performance_tracker.record_alert(
                ticker, f"AUTO_IMPORT_{direction}_{zone}",
                result.get("price", 0), tg_id,
                criteria_snapshot=_br.scan_criteria.get_all()
            )
        except Exception:
            pass

        stock["last_analysis"]         = result.get("aggregate_score", {})
        stock["last_analysis_time"]    = time.time()
        stock["last_manip_zone"]       = zone
        stock["last_manip_score"]      = score

        # ── Actualizeaza notes cu rezultatul analizei complete ────────────────
        try:
            agg      = result.get("aggregate_score", {})
            signal   = agg.get("signal", "NEUTRAL")
            conf     = agg.get("confidence", 0)
            price_r  = result.get("price", 0)
            rsi_r    = result.get("technical", {}).get("rsi", 0)
            dt_names = ", ".join(
                r.get("name", "") for r in result.get("dantoma_triggered", [])[:2]
            )
            sig_icon = {"STRONG_SELL": "📉📉", "SELL": "📉",
                        "STRONG_BUY": "📈📈", "BUY": "📈"}.get(signal, "➡️")
            note_ai  = (
                f"{sig_icon}{signal} {int(conf*100)}% @${price_r:.2f} "
                f"RSI={rsi_r:.0f}"
                + (f" [{dt_names}]" if dt_names else "")
            )
            update_ticker_notes(ticker, note_ai, prefix="🤖")
        except Exception:
            pass

    except Exception as e:
        add_monitor_log(
            f"[AutoAnalyze] {ticker} eroare pipeline: {e}", "error", ticker)


def scan_and_send_filtered(stocks: list, reason: str = "watchlist_import"):
    """
    Scanare imediata a unei liste de tickere cu filtrare manipulare.
    Folosit la importul initial din watchlist.json pentru a porni
    monitorizarea instantaneu (fara a astepta ciclul de 60s).

    Fiecare ticker primeste un thread separat, cu delay mic intre ele
    pentru a nu supraincarca yfinance si Telegram.

    Filtreaza:
      - VERDE  (0-35):  trimite analiza completa
      - GALBEN (36-65): trimite cu avertisment (daca R:R >= 1.5)
      - ROSU   (66+):   nu trimite, salveaza pattern
    """
    if not stocks:
        return

    add_monitor_log(
        f"[ScanFiltered] Pornire scanare imediata pentru {len(stocks)} tickere "
        f"(motiv: {reason})",
        "info"
    )

    for i, stock in enumerate(stocks):
        ticker = stock.get("ticker", "")
        tg_id  = stock.get("telegram_id", "").strip()
        if not ticker or not tg_id:
            continue

        # Delay progresiv intre tickere (evita rate limiting)
        delay = i * 2.5   # 2.5s intre fiecare ticker
        threading.Timer(
            delay,
            analyze_new_ticker_on_import,
            args=(dict(stock),)
        ).start()

        add_monitor_log(
            f"[ScanFiltered] {ticker} planificat la t+{delay:.0f}s",
            "info", ticker
        )


def premarket_analysis_for_stock(stock):
    """
    Analiza pre-market completa pentru un ticker:
    foloseste tot KB-ul acumulat pentru a genera un briefing complet
    si il trimite pe Telegram inainte de deschiderea pietei.
    """
    ticker  = stock["ticker"]
    tg_id   = stock.get("telegram_id", "").strip()
    market  = get_market_for_ticker(stock)
    kb_ctx  = get_kb_context(ticker)
    kb      = load_kb()

    # Colecteaza tot ce stie KB despre aceasta piata si ticker
    mkt_data   = kb.get("markets", {}).get(market, {})
    concepts   = mkt_data.get("concepts", [])[:5]
    signals    = mkt_data.get("signals", [])[:3]
    strategies = [v for v in kb.get("strategies", {}).values()
                  if market in v.get("market","") or "ALL" in v.get("market","")
                  or ticker in v.get("topic","").upper()][:5]

    kb_summary = ""
    if concepts:
        kb_summary += "\nCONCEPTE CUNOSCUTE:\n" + "\n".join(
            f"- {c['topic']}: {c.get('summary','')[:80]}" for c in concepts)
    if strategies:
        kb_summary += "\nSTRATEGII RELEVANTE:\n" + "\n".join(
            f"- {s['topic']}: {s['data'].get('summary','')[:80]}" for s in strategies if s.get('data'))
    if signals:
        kb_summary += "\nSEMNALE RECENTE KB:\n" + "\n".join(
            f"- {s.get('direction','?')} entry={s.get('entry','?')} SL={s.get('stop_loss','?')}" for s in signals)

    system = """Expert trader AI. Genereaza un briefing PRE-MARKET complet.
Raspunde STRICT in JSON:
{
  "ticker": "str",
  "market": "str",
  "session": "str (ex: NYSE Open 09:30 ET)",
  "bias": "BULLISH/BEARISH/NEUTRAL",
  "confidence": 0-100,
  "key_levels": {"support": "str", "resistance": "str", "pivot": "str"},
  "watch_for": ["semn1", "semn2"],
  "manipulation_risk": 0-100,
  "manipulation_warning": "str",
  "entry_plan": {"direction": "LONG/SHORT/WAIT", "entry": "str", "stop_loss": "str", "target1": "str", "target2": "str", "rr_ratio": "str"},
  "pre_market_notes": "str (observatii specifice pentru aceasta sesiune)",
  "kb_insights": ["insight din KB relevant pentru azi"],
  "recommendation": "str"
}
Raspunde DOAR JSON valid."""

    prompt = f"""Genereaza briefing PRE-MARKET pentru {ticker} ({market}).
Tip pozitie: {stock.get('type','')}
Note trader: {stock.get('notes','')}
{kb_summary}
Foloseste cunostintele din KB pentru a oferi insights specifice sesiunii de azi."""

    data, err = call_ai([{"role": "user", "content": prompt}], system=system, max_tokens=1000)
    if err or not data:
        add_monitor_log(f"PreMarket AI eroare {ticker}: {err}", "error", ticker)
        return None
    try:
        clean  = re.sub(r'```json|```', '', data).strip()
        result = json.loads(clean)
        return result
    except Exception:
        return None

def send_premarket_telegram(stock, analysis):
    """Trimite briefingul pre-market pe Telegram"""
    tg_id  = stock.get("telegram_id", "").strip()
    if not tg_id or not analysis: return

    ticker  = stock["ticker"]
    market  = get_market_for_ticker(stock)
    sched   = MARKET_SCHEDULES.get(market, {})
    session = sched.get("label", market)
    now_str = datetime.utcnow().strftime("%d.%m.%Y %H:%M UTC")

    bias    = analysis.get("bias", "NEUTRAL")
    conf    = analysis.get("confidence", 0)
    manip_r = analysis.get("manipulation_risk", 0)
    ep      = analysis.get("entry_plan", {})
    levels  = analysis.get("key_levels", {})
    watch   = analysis.get("watch_for", [])[:3]
    insights= analysis.get("kb_insights", [])[:3]

    bias_icon = "🟢" if bias == "BULLISH" else ("🔴" if bias == "BEARISH" else "⚪")
    manip_icon= "⚠️" if manip_r >= 50 else ""

    watch_txt   = "\n".join(f"  👁 {w}" for w in watch)   if watch   else "  —"
    insight_txt = "\n".join(f"  🧠 {i}" for i in insights) if insights else "  —"

    dir_icon = "🟢" if ep.get("direction") == "LONG" else ("🔴" if ep.get("direction") == "SHORT" else "⏸")

    msg = (
        f"🌅 <b>PRE-MARKET BRIEFING — {ticker}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"📅 Sesiune: <b>{session}</b> | 🕒 {now_str}\n"
        f"📋 Pozitia ta: <b>{stock.get('type','')}</b>\n\n"
        f"{bias_icon} Bias: <b>{bias}</b> | Conf: <b>{conf}%</b> {manip_icon}\n"
        f"📊 Support: {levels.get('support','—')} | Resist: {levels.get('resistance','—')} | Pivot: {levels.get('pivot','—')}\n\n"
        f"<b>De urmarit:</b>\n{watch_txt}\n\n"
        f"<b>Plan intrare:</b>\n"
        f"{dir_icon} {ep.get('direction','WAIT')} | Entry: {ep.get('entry','—')}\n"
        f"🛡️ SL: {ep.get('stop_loss','—')} | 🎯 T1: {ep.get('target1','—')} | T2: {ep.get('target2','—')}\n"
        f"📊 R:R: {ep.get('rr_ratio','—')}\n\n"
        f"<b>Insights din KB:</b>\n{insight_txt}\n\n"
        f"💡 {analysis.get('pre_market_notes','')[:200]}\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
    )
    if manip_r >= 50:
        msg += f"⚠️ <b>RISC MANIPULARE: {manip_r}%</b>\n{analysis.get('manipulation_warning','')}\n"

    msg += f"✅ {analysis.get('recommendation','')}\n🕒 {now_str}"

    ok, err_msg = send_telegram(tg_id, msg)
    add_monitor_log(
        f"PreMarket TG {ticker} → {tg_id}: {'OK' if ok else err_msg}",
        "info" if ok else "error", ticker)

def premarket_worker():
    """
    Thread care verifica deschiderea pietelor si trimite briefinguri pre-market.
    Sesiunile notificate sunt persistate in SQLite — nu retrimite dupa restart.
    """
    add_monitor_log("Pre-market watcher pornit (memorie persistenta)", "info")

    while True:
        try:
            now_utc = datetime.utcnow()
            today   = now_utc.strftime("%Y-%m-%d")

            seen_markets = set()
            for mkey, sched in MARKET_SCHEDULES.items():
                if mkey in seen_markets: continue
                label = sched.get("label", mkey)
                seen_markets.add(label)

                mins = minutes_to_market_open(mkey)
                if mins is None: continue
                if mins < 0:     continue
                if mins > PREMARKET_MINUTES: continue

                session_key = f"{label}_{today}"
                if is_session_notified(session_key):
                    continue  # deja notificat azi — persistent in SQLite

                add_monitor_log(
                    f"PRE-MARKET: {label} deschide in ~{mins} min — incarc watchlist...", "study")

                import_stocks = load_import_watchlist()
                if import_stocks:
                    added = merge_into_watchlist(import_stocks)
                    add_monitor_log(
                        f"PRE-MARKET: {len(import_stocks)} tickere din JSON, {added} noi adaugate", "info")
                else:
                    add_monitor_log(
                        "PRE-MARKET: imports/watchlist.json nu exista — folosesc watchlist curent", "info")

                wl     = load_watchlist()
                stocks = wl.get("stocks", [])

                relevant = []
                for s in stocks:
                    if not s.get("active", True): continue
                    s_market = get_market_for_ticker(s)
                    s_label  = MARKET_SCHEDULES.get(s_market, {}).get("label", s_market)
                    if s_label == label or s_market == mkey:
                        relevant.append(s)

                if not relevant:
                    relevant = [s for s in stocks if s.get("active", True)]

                add_monitor_log(
                    f"PRE-MARKET {label}: analizeaza {len(relevant)} tickere...", "study")

                for stock in relevant:
                    ticker = stock["ticker"]
                    tg_id  = stock.get("telegram_id", "").strip()
                    if not tg_id: continue
                    add_monitor_log(f"PRE-MARKET analiza: {ticker}", "study", ticker)
                    analysis = premarket_analysis_for_stock(stock)
                    if analysis:
                        send_premarket_telegram(stock, analysis)
                    time.sleep(2)

                mark_session_notified(session_key)  # persista in SQLite
                add_monitor_log(f"PRE-MARKET {label}: briefinguri trimise!", "learn")

        except Exception as e:
            add_monitor_log(f"PreMarket worker eroare: {e}", "error")

        time.sleep(60)

def start_premarket():
    global premarket_thread
    if premarket_thread is None or not premarket_thread.is_alive():
        premarket_thread = threading.Thread(target=premarket_worker, daemon=True)
        premarket_thread.start()

def start_monitor():
    global monitor_thread
    if monitor_thread is None or not monitor_thread.is_alive():
        monitor_thread = threading.Thread(target=monitor_worker, daemon=True)
        monitor_thread.start()

# ─────────────────────────────────────────────────────────────
#  RESEARCH ENGINE  (complet din v3 + notificare Telegram v5)
# ─────────────────────────────────────────────────────────────
research_lock   = threading.Lock()
research_thread = None
is_researching  = False

def do_research_topic(topic_obj):
    global is_researching
    topic  = topic_obj["topic"]
    market = topic_obj.get("market", "ALL")

    append_log({"type": "start", "msg": f"Incep cercetarea: {topic}", "market": market})
    add_monitor_log(f"Cercetare cu toti AI: {topic}", "study")

    # ── Semaphore: max 1 research AI simultan (protejeaza RAM + rate limit) ──
    with _research_sem:
        data, providers_used, errors = call_all_ai_research(topic, market)

    if data is None:
        err_str = str(errors)
        append_log({"type": "error", "msg": f"Toti AI-ii au esuat: {err_str}", "market": market})
        add_monitor_log(f"Eroare cercetare: {err_str[:80]}", "error")
        return False

    providers_str = "+".join([p.upper() for p in providers_used])
    add_monitor_log(f"Raspunsuri primite de la: {providers_str}", "info")
    if errors:
        for p, e in errors.items():
            add_monitor_log(f"  {p.upper()} eroare: {e}", "error")

    slug = re.sub(r'\W+', '_', topic[:50]).lower()

    # ── Salveaza in sistemul FRAGMENTAT (chunk separat + index) ──────────────
    add_to_kb_fragmented(
        slug    = slug,
        topic   = topic,
        market  = market,
        summary = data.get("summary", ""),
        data    = data,
        tags    = data.get("key_concepts", [])[:8],
        source  = "+".join([p.upper() for p in providers_used]),
    )

    # ── Actualizeaza indexul cu queue/topics si noi topicuri ─────────────────
    idx = load_kb_index()
    if topic not in idx.get("researched_topics", []):
        idx.setdefault("researched_topics", []).append(topic)
    tips = data.get("pro_tips", [])
    if tips and len(idx.get("research_queue", [])) < 50:
        for tip in tips[:2]:
            new_topic = f"Advanced: {tip[:60]}"
            if new_topic not in idx["researched_topics"]:
                idx["research_queue"].append({"topic": new_topic, "market": market, "priority": 3})
    save_kb_index(idx)

    # ── Compatibilitate backward: salveaza si in KB clasic (doar rezumat mic) ─
    kb   = load_kb()
    kb["strategies"][slug] = {
        "topic": topic, "market": market,
        "summary": data.get("summary", ""),
        "data":    {"summary":      data.get("summary", ""),
                    "key_concepts": data.get("key_concepts", [])[:5]},
        "ai_sources": providers_used,
        "learned_at": datetime.now().isoformat(),
    }
    if topic not in kb.get("researched_topics", []):
        kb["researched_topics"].append(topic)
    save_kb(kb)
    record_learning_digest(
        "research_auto",
        topic,
        (data.get("summary") or "")[:800],
        {"market": market, "ai": providers_used, "concepts": len(data.get("key_concepts", []))},
    )
    try:
        from trade_principles import refresh_trade_principles
        refresh_trade_principles()
    except Exception as _tp:
        logger.debug(f"[Principles] refresh dupa research: {_tp}")
    append_log({
        "type":       "success",
        "msg":        f"Cercetat: {topic} — {len(data.get('key_concepts',[]))} concepte [{providers_str}]",
        "market":     market,
        "concepts":   data.get("key_concepts", [])[:4],
        "ai_sources": providers_used
    })
    add_monitor_log(f"Invatat: {topic} ({len(data.get('key_concepts',[]))} concepte) via {providers_str}", "learn")

    # Notifica Telegram
    threading.Thread(
        target=notify_research_complete,
        args=(topic, market, data),
        daemon=True
    ).start()

    return True

def research_worker():
    """
    Cercetare continua non-stop — nu se opreste niciodata.
    Cand queue-ul se termina, se reconstruieste cu topicuri noi/avansate.
    Invata mai rapid cand pietele sunt inchise (nu concureaza cu monitorul).
    """
    global is_researching
    total_studied = 0
    add_monitor_log("Cercetare continua pornita — KB permanent activ", "learn")

    while True:
        c = cfg()
        if not c.get("auto_research", True):
            time.sleep(30); continue
        if not get_active_providers():
            time.sleep(60); continue

        # Foloseste index-ul mic (nu citeste intreg KB-ul)
        kb    = load_kb_index()
        queue = kb.get("research_queue", [])
        done  = set(kb.get("researched_topics", []))

        # Filtreaza topicurile deja studiate din coada
        queue = [t for t in queue if t["topic"] not in done]

        if not queue:
            # Coada goala — construieste topicuri noi (avansate + piete care nu au fost studiate recent)
            add_monitor_log(
                f"Queue gol dupa {total_studied} studii — generez topicuri avansate...", "info")
            base_queue  = build_research_queue()
            new_topics  = [t for t in base_queue if t["topic"] not in done]
            # Adauga si topicuri avansate generate din KB
            strategies  = list(kb.get("strategies", {}).values())
            for s in strategies[-10:]:  # ultimele 10 studiate
                for tip in s.get("data", {}).get("pro_tips", [])[:2]:
                    adv = f"Avansat: {tip[:70]}"
                    if adv not in done:
                        new_topics.append({"topic": adv, "market": s.get("market","ALL"), "priority": 2})
            if not new_topics:
                # Restudiaza topicuri vechi cu perspectiva noua
                old_topics = list(done)[-20:]
                new_topics = [{"topic": f"Revizuit 2025: {t}", "market": "ALL", "priority": 3}
                              for t in old_topics]
            kb["research_queue"] = new_topics
            save_kb(kb)
            add_monitor_log(f"Queue nou: {len(new_topics)} topicuri de studiat", "info")
            time.sleep(60)
            continue

        # ── Selectie topic cu prioritate STRICTA ──────────────────────────────
        # Priority 0 (SHORT) = INTOTDEAUNA PRIMUL
        # Priority 1 (piete) = doar daca nu e niciun topic short ramas
        # Priority 2 (suplimentar) = doar daca nu e nimic mai important
        short_topics   = [t for t in queue if t.get("priority", 99) == 0]
        primary_topics = [t for t in queue if t.get("priority", 99) == 1]
        other_topics   = [t for t in queue if t.get("priority", 99) >= 2]

        if short_topics:
            topic_obj = short_topics[0]
            queue.remove(topic_obj)
            add_monitor_log(
                f"[SHORT] Studiez (priority 0): {topic_obj['topic'][:60]} "
                f"| Ramas SHORT: {len(short_topics)-1} | Piete: {len(primary_topics)}",
                "learn")
        elif primary_topics:
            topic_obj = primary_topics[0]
            queue.remove(topic_obj)
            add_monitor_log(
                f"[PIATA] Studiez (priority 1): {topic_obj['topic'][:60]} "
                f"| Ramas piete: {len(primary_topics)-1}",
                "learn")
        else:
            topic_obj = other_topics[0] if other_topics else queue[0]
            if topic_obj in queue:
                queue.remove(topic_obj)

        kb["research_queue"] = queue
        save_kb_index(kb)

        if topic_obj["topic"] in done:
            continue

        category = topic_obj.get("category", "general")
        with research_lock: is_researching = True
        success = do_research_topic(topic_obj)
        with research_lock: is_researching = False

        if success:
            total_studied += 1
            short_done  = len([t for t in done if "short" in t.lower()])
            add_monitor_log(
                f"KB: {total_studied} studiate | "
                f"SHORT: {short_done} | Categorie: {category}",
                "learn")

        # ── Interval intre studii ──────────────────────────────────────────
        any_open = any(is_market_open(m) for m in ["NYSE","FOREX","GOLD","CRYPTO"])
        # Minim 15 min (nu 60) pentru a învăța mai repede
        interval = max(900, c.get("research_interval_min", 30) * 60)

        # Topic-uri SHORT → studiaza mai repede (la 5 min)
        remaining_short = len([t for t in kb.get("research_queue", [])
                                if t.get("priority", 99) == 0])
        if remaining_short > 0:
            interval = min(interval, 300)  # max 5 min intre studii SHORT
            add_monitor_log(
                f"Studiu SHORT in {interval//60} min "
                f"({remaining_short} SHORT-uri ramase)", "info")
        elif not any_open:
            interval = max(1800, interval)
            add_monitor_log(f"Piete inchise — studiu in {interval//60} min", "info")
        else:
            add_monitor_log(f"Urmatorul studiu in {interval//60} min", "info")

        time.sleep(interval)

def start_research():
    global research_thread
    if research_thread is None or not research_thread.is_alive():
        research_thread = threading.Thread(target=research_worker, daemon=True)
        research_thread.start()

# ─────────────────────────────────────────────────────────────
#  FLASK ROUTES
# ─────────────────────────────────────────────────────────────
#  ADMIN AUTH
# ─────────────────────────────────────────────────────────────
from functools import wraps

def _extract_auth_token():
    token = request.headers.get("X-Admin-Token", "").strip()
    if not token and request.is_json:
        token = (request.json or {}).get("_token", "").strip()
    auth = request.headers.get("Authorization", "")
    if auth.lower().startswith("bearer "):
        token = auth[7:].strip() or token
    return token

def is_admin_authorized() -> bool:
    """Token admin legacy SAU sesiune web valida (user+parola)."""
    return bool(get_auth_context().get("authorized"))

def require_admin(f):
    """Decorator — token admin X-Admin-Token sau sesiune Bearer dupa /api/auth/login"""
    @wraps(f)
    def decorated(*args, **kwargs):
        if not is_admin_authorized():
            return jsonify({"ok": False, "error": "Unauthorized"}), 401
        return f(*args, **kwargs)
    return decorated

@app.route("/api/auth/login", methods=["POST"])
def auth_login_password():
    """Login cu user + parola (SQLite). Returneaza session_token pentru Bearer."""
    init_web_auth_db()
    data = request.json or {}
    user = (data.get("username") or "").strip()
    pw   = (data.get("password") or "").strip()
    if not user or not pw:
        return jsonify({"ok": False, "error": "Username si parola sunt obligatorii"}), 400
    try:
        with sqlite3.connect(AUTH_DB) as c:
            row = c.execute(
                "SELECT password_hash, role, is_active FROM web_users WHERE username=?",
                (user,),
            ).fetchone()
        if not row or not check_password_hash(row[0], pw):
            return jsonify({"ok": False, "error": "Credentiale invalide"}), 401
        if int(row[2] or 0) == 0:
            return jsonify({"ok": False, "error": "Cont dezactivat"}), 403
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500
    sess = web_session_create(user)
    return jsonify({"ok": True, "session_token": sess, "username": user, "role": (row[1] or "user")})

@app.route("/api/auth/logout", methods=["POST"])
def auth_logout():
    tok = _extract_auth_token()
    if tok:
        web_session_delete(tok)
    return jsonify({"ok": True})

@app.route("/api/login", methods=["POST"])
def login():
    """Compatibilitate: token admin simplu SAU user+parola."""
    data = request.json or {}
    if data.get("username") and data.get("password"):
        return auth_login_password()
    token = data.get("token", "")
    c     = cfg()
    if token == c.get("admin_token", "admin1234"):
        return jsonify({"ok": True, "role": "admin"})
    return jsonify({"ok": False, "error": "Token incorect"}), 401


@app.route("/api/auth/telegram/challenge", methods=["POST"])
@require_admin
def auth_telegram_challenge():
    """Genereaza cod OTP si il trimite pe Telegram pentru utilizatorul logat."""
    ctx = get_auth_context()
    user = ctx.get("username")
    if not user:
        return jsonify({"ok": False, "error": "Unauthorized"}), 401
    data = request.json or {}
    tg_id = str(data.get("telegram_id", "")).strip()
    if not tg_id:
        return jsonify({"ok": False, "error": "telegram_id lipsa"}), 400
    code = secrets.token_hex(3).upper()
    exp = time.time() + 600
    init_web_auth_db()
    with sqlite3.connect(AUTH_DB) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO web_telegram_challenges(username, telegram_id, code, expires, used) VALUES (?,?,?,?,0)",
            (user, tg_id, code, exp),
        )
        conn.commit()
    ok, err = send_telegram(tg_id, f"Cod login TradeBot pentru <b>{user}</b>: <code>{code}</code>\nValabil 10 minute.")
    if not ok:
        return jsonify({"ok": False, "error": err}), 500
    return jsonify({"ok": True, "msg": "Cod trimis pe Telegram", "expires_in_sec": 600})


@app.route("/api/auth/telegram/verify", methods=["POST"])
@require_admin
def auth_telegram_verify():
    """Verifica OTP Telegram si leaga telegram_id de contul curent."""
    ctx = get_auth_context()
    user = ctx.get("username")
    data = request.json or {}
    code = str(data.get("code", "")).strip().upper()
    if not user or not code:
        return jsonify({"ok": False, "error": "Date lipsa"}), 400
    init_web_auth_db()
    with sqlite3.connect(AUTH_DB) as conn:
        row = conn.execute(
            """SELECT telegram_id, expires, used
               FROM web_telegram_challenges
               WHERE username=? AND code=?""",
            (user, code),
        ).fetchone()
        if not row:
            return jsonify({"ok": False, "error": "Cod invalid"}), 400
        if int(row[2] or 0) == 1 or time.time() > float(row[1] or 0):
            return jsonify({"ok": False, "error": "Cod expirat sau folosit"}), 400
        conn.execute("UPDATE web_telegram_challenges SET used=1 WHERE username=? AND code=?", (user, code))
        conn.execute("UPDATE web_users SET telegram_id=? WHERE username=?", (str(row[0]), user))
        conn.commit()
    return jsonify({"ok": True, "msg": "Telegram link activat"})


@app.route("/api/users", methods=["GET"])
@require_admin
def api_users_list():
    """Lista utilizatori (admin only)."""
    ctx = get_auth_context()
    if ctx.get("role") != "admin" and not ctx.get("is_legacy_admin"):
        return jsonify({"ok": False, "error": "Admin only"}), 403
    init_web_auth_db()
    with sqlite3.connect(AUTH_DB) as conn:
        rows = conn.execute(
            "SELECT username, role, telegram_id, is_active, created_at FROM web_users ORDER BY created_at DESC"
        ).fetchall()
    users = [{
        "username": r[0], "role": r[1], "telegram_id": r[2],
        "is_active": bool(r[3]), "created_at": r[4]
    } for r in rows]
    return jsonify({"ok": True, "users": users})


@app.route("/api/users", methods=["POST"])
@require_admin
def api_users_create():
    """Creeaza utilizator nou si optional trimite parola pe Telegram."""
    ctx = get_auth_context()
    if ctx.get("role") != "admin" and not ctx.get("is_legacy_admin"):
        return jsonify({"ok": False, "error": "Admin only"}), 403
    init_web_auth_db()
    data = request.json or {}
    username = str(data.get("username", "")).strip()
    password = str(data.get("password", "")).strip() or secrets.token_urlsafe(10)
    role = str(data.get("role", "user")).strip().lower()
    telegram_id = str(data.get("telegram_id", "")).strip()
    if not username:
        return jsonify({"ok": False, "error": "username lipsa"}), 400
    if role not in ("admin", "user"):
        role = "user"
    try:
        with sqlite3.connect(AUTH_DB) as conn:
            conn.execute(
                "INSERT INTO web_users(username, password_hash, role, telegram_id, is_active) VALUES(?,?,?,?,1)",
                (username, generate_password_hash(password), role, telegram_id),
            )
            conn.commit()
    except sqlite3.IntegrityError:
        return jsonify({"ok": False, "error": "Utilizator existent"}), 409
    sent = False
    if telegram_id:
        sent, _ = send_telegram(
            telegram_id,
            f"🤖 <b>Cont TradeBot creat</b>\n"
            f"👤 User: <code>{username}</code>\n"
            f"🔑 Parola: <code>{password}</code>\n"
            f"🎭 Rol: {role}"
        )
    return jsonify({"ok": True, "username": username, "role": role, "telegram_sent": sent})


@app.route("/api/users/<username>", methods=["PUT"])
@require_admin
def api_users_update(username):
    """Actualizeaza role, telegram_id, is_active pentru un utilizator."""
    ctx = get_auth_context()
    if ctx.get("role") != "admin" and not ctx.get("is_legacy_admin"):
        return jsonify({"ok": False, "error": "Admin only"}), 403
    init_web_auth_db()
    data = request.json or {}
    fields = []
    vals   = []
    if "role" in data:
        r = str(data["role"]).strip().lower()
        if r in ("admin", "user"):
            fields.append("role=?"); vals.append(r)
    if "telegram_id" in data:
        fields.append("telegram_id=?"); vals.append(str(data["telegram_id"]).strip())
    if "is_active" in data:
        fields.append("is_active=?"); vals.append(1 if data["is_active"] else 0)
    if not fields:
        return jsonify({"ok": False, "error": "Niciun camp de actualizat"}), 400
    vals.append(username)
    with sqlite3.connect(AUTH_DB) as conn:
        n = conn.execute(
            f"UPDATE web_users SET {', '.join(fields)} WHERE username=?", vals
        ).rowcount
    return jsonify({"ok": n > 0, "username": username})


@app.route("/api/users/<username>", methods=["DELETE"])
@require_admin
def api_users_delete(username):
    """Sterge utilizator (nu se poate sterge pe sine)."""
    ctx = get_auth_context()
    if ctx.get("role") != "admin" and not ctx.get("is_legacy_admin"):
        return jsonify({"ok": False, "error": "Admin only"}), 403
    if username == ctx.get("username"):
        return jsonify({"ok": False, "error": "Nu te poti sterge pe tine"}), 400
    if username == "admin":
        return jsonify({"ok": False, "error": "Utilizatorul admin nu poate fi sters"}), 400
    init_web_auth_db()
    with sqlite3.connect(AUTH_DB) as conn:
        n = conn.execute("DELETE FROM web_users WHERE username=?", (username,)).rowcount
        conn.execute("DELETE FROM web_sessions WHERE username=?", (username,))
        conn.commit()
    return jsonify({"ok": n > 0})


@app.route("/api/users/<username>/toggle", methods=["POST"])
@require_admin
def api_users_toggle(username):
    """Activ/dezactiv cont utilizator."""
    ctx = get_auth_context()
    if ctx.get("role") != "admin" and not ctx.get("is_legacy_admin"):
        return jsonify({"ok": False, "error": "Admin only"}), 403
    if username == ctx.get("username"):
        return jsonify({"ok": False, "error": "Nu poti dezactiva contul tau"}), 400
    init_web_auth_db()
    with sqlite3.connect(AUTH_DB) as conn:
        row = conn.execute("SELECT is_active FROM web_users WHERE username=?", (username,)).fetchone()
        if not row:
            return jsonify({"ok": False, "error": "User negasit"}), 404
        new_val = 0 if int(row[0] or 0) else 1
        conn.execute("UPDATE web_users SET is_active=? WHERE username=?", (new_val, username))
        if new_val == 0:
            conn.execute("DELETE FROM web_sessions WHERE username=?", (username,))
        conn.commit()
    return jsonify({"ok": True, "is_active": bool(new_val), "username": username})


@app.route("/api/users/<username>/reset_password", methods=["POST"])
@require_admin
def api_users_reset_password(username):
    """Reseteaza parola (genereaza una noua) si o trimite pe Telegram daca e legat."""
    ctx = get_auth_context()
    if ctx.get("role") != "admin" and not ctx.get("is_legacy_admin"):
        return jsonify({"ok": False, "error": "Admin only"}), 403
    data = request.json or {}
    new_pw = str(data.get("password", "")).strip() or secrets.token_urlsafe(12)
    init_web_auth_db()
    with sqlite3.connect(AUTH_DB) as conn:
        row = conn.execute("SELECT telegram_id FROM web_users WHERE username=?", (username,)).fetchone()
        if not row:
            return jsonify({"ok": False, "error": "User negasit"}), 404
        tg_id = str(row[0] or "").strip()
        conn.execute("UPDATE web_users SET password_hash=? WHERE username=?",
                     (generate_password_hash(new_pw), username))
        conn.execute("DELETE FROM web_sessions WHERE username=?", (username,))
        conn.commit()
    sent = False
    if tg_id:
        sent, _ = send_telegram(
            tg_id,
            f"🔑 <b>Parola TradeBot resetata</b>\n"
            f"👤 User: <code>{username}</code>\n"
            f"🔑 Parola noua: <code>{new_pw}</code>"
        )
    return jsonify({"ok": True, "username": username, "new_password": new_pw, "telegram_sent": sent})


@app.route("/api/users/<username>/send_telegram", methods=["POST"])
@require_admin
def api_users_send_telegram(username):
    """Trimite mesaj de test / link pe Telegram ID-ul utilizatorului."""
    ctx = get_auth_context()
    if ctx.get("role") != "admin" and not ctx.get("is_legacy_admin"):
        return jsonify({"ok": False, "error": "Admin only"}), 403
    data = request.json or {}
    override_tg = str(data.get("telegram_id", "")).strip()
    init_web_auth_db()
    with sqlite3.connect(AUTH_DB) as conn:
        row = conn.execute("SELECT telegram_id FROM web_users WHERE username=?", (username,)).fetchone()
        if not row:
            return jsonify({"ok": False, "error": "User negasit"}), 404
    tg_id = override_tg or str(row[0] or "").strip()
    if not tg_id:
        return jsonify({"ok": False, "error": "Niciun Telegram ID configurat"}), 400
    # Salveaza daca e override
    if override_tg and override_tg != str(row[0] or ""):
        with sqlite3.connect(AUTH_DB) as conn:
            conn.execute("UPDATE web_users SET telegram_id=? WHERE username=?", (override_tg, username))
            conn.commit()
    sent, err = send_telegram(
        tg_id,
        f"✅ <b>TradeBot — Test Telegram</b>\n"
        f"👤 Cont: <code>{username}</code>\n"
        f"🔗 Telegram ID confirmat: <code>{tg_id}</code>"
    )
    return jsonify({"ok": sent, "telegram_id": tg_id, "error": err if not sent else None})


@app.route("/api/users/<username>/change_password", methods=["POST"])
@require_admin
def api_users_change_password(username):
    """Utilizatorul isi schimba propria parola (verifica parola veche)."""
    ctx = get_auth_context()
    # Admin poate schimba orice parola; userul obisnuit doar pe a sa
    if ctx.get("role") != "admin" and not ctx.get("is_legacy_admin"):
        if ctx.get("username") != username:
            return jsonify({"ok": False, "error": "Acces interzis"}), 403
    data = request.json or {}
    old_pw = str(data.get("old_password", "")).strip()
    new_pw = str(data.get("new_password", "")).strip()
    if not new_pw or len(new_pw) < 6:
        return jsonify({"ok": False, "error": "Parola noua prea scurta (min 6 caractere)"}), 400
    init_web_auth_db()
    with sqlite3.connect(AUTH_DB) as conn:
        row = conn.execute("SELECT password_hash FROM web_users WHERE username=?", (username,)).fetchone()
        if not row:
            return jsonify({"ok": False, "error": "User negasit"}), 404
        # Daca nu e admin, verifica parola veche
        if ctx.get("role") != "admin" and not ctx.get("is_legacy_admin"):
            if not check_password_hash(row[0], old_pw):
                return jsonify({"ok": False, "error": "Parola veche incorecta"}), 401
        conn.execute("UPDATE web_users SET password_hash=? WHERE username=?",
                     (generate_password_hash(new_pw), username))
        conn.execute("DELETE FROM web_sessions WHERE username=? AND username!=?", (username, ctx.get("username","")))
        conn.commit()
    return jsonify({"ok": True, "username": username})

@app.route("/login")
def login_page():
    """Pagina de login — redirect daca e deja autentificat."""
    return send_from_directory("static", "login.html")

@app.route("/api/auth/me")
def api_auth_me():
    """
    Returneaza identitatea utilizatorului curent pe baza token-ului.
    Folosit de toate paginile la incarcare pentru a verifica sesiunea.
    Raspuns: {ok, username, role, telegram_id, is_admin}
    """
    ctx = get_auth_context()
    if not ctx.get("authorized"):
        return jsonify({"ok": False, "error": "Neautentificat"}), 401
    username = ctx.get("username", "")
    role     = ctx.get("role", "user")
    tg_id    = ""
    try:
        with sqlite3.connect(AUTH_DB) as conn:
            row = conn.execute(
                "SELECT telegram_id FROM web_users WHERE username=?", (username,)
            ).fetchone()
            if row:
                tg_id = str(row[0] or "")
    except Exception:
        pass
    return jsonify({
        "ok":         True,
        "username":   username,
        "role":       role,
        "telegram_id": tg_id,
        "is_admin":   role == "admin" or ctx.get("is_legacy_admin", False),
        "is_legacy":  ctx.get("is_legacy_admin", False),
    })

@app.route("/")
def index():
    return send_from_directory("static", "index.html")

@app.route("/screener")
def screener_panel_page():
    """Panou Screener + patternuri (combinat cu scanner-ul din Auto-Scanner)."""
    return send_from_directory("static", "screener_panel.html")

@app.route("/mobile")
@app.route("/m")
def mobile():
    return send_from_directory("static", "mobile.html")

@app.route("/users")
def users_page():
    return send_from_directory("static", "users.html")

# ── Mobile Dashboard — date agregate pentru pagina principală mobile ──────────
@app.route("/api/mobile/dashboard", methods=["GET"])
@require_admin
def api_mobile_dashboard():
    """
    Returnează date agregate pentru dashboard-ul mobil:
    - Statistici trading azi (P&L, win/loss, trades)
    - Distribuția tacticilor (SHORT/LONG/SCALP/SWING per tip)
    - Ultimele 5 trade-uri
    - AI accuracy per provider
    - Status SelfDeveloper
    - Intraday P&L (hourly buckets)
    """
    import sqlite3 as _sq3
    import os as _os
    _base = _os.path.dirname(_os.path.abspath(__file__))

    result = {
        "ok": True,
        "today": {},
        "tactics_distribution": {},
        "recent_trades": [],
        "ai_accuracy": {},
        "pnl_chart": [],
        "selfdev": {},
        "market_status": {},
    }

    # ── Statistici Alpaca azi ─────────────────────────────────────────────────
    alpaca_db = _os.path.join(_base, "data", "alpaca_orders.db")
    if _os.path.exists(alpaca_db):
        try:
            with _sq3.connect(alpaca_db, timeout=10) as _c:
                _c.row_factory = _sq3.Row
                today_rows = _c.execute("""
                    SELECT symbol, side, quantity, limit_price, stop_loss, take_profit,
                           status, paper_mode, source_signal, created_at, pnl
                    FROM alpaca_orders
                    WHERE DATE(created_at) = DATE('now')
                    ORDER BY created_at DESC
                """).fetchall()
        except Exception:
            today_rows = []

        total_pnl = 0.0
        wins = losses = 0
        tactics = {}
        for r in today_rows:
            pnl_val = float(r["pnl"] or 0) if hasattr(r, "keys") and "pnl" in r.keys() else 0.0
            total_pnl += pnl_val
            if pnl_val > 0: wins += 1
            elif pnl_val < 0: losses += 1
            side = (r["side"] or "unknown").upper()
            src  = (r["source_signal"] or "unknown").split(":")[0].upper()
            tactic = src if src in ("SHORT","LONG","SCALP","SWING","WATCH") else side
            tactics[tactic] = tactics.get(tactic, 0) + 1

        result["today"] = {
            "pnl":        round(total_pnl, 2),
            "trades":     len(today_rows),
            "wins":       wins,
            "losses":     losses,
            "win_rate":   round(wins / max(1, wins + losses) * 100, 1),
        }
        result["tactics_distribution"] = tactics
        result["recent_trades"] = [
            {
                "symbol": r["symbol"],
                "side":   (r["side"] or "").upper(),
                "qty":    r["quantity"],
                "status": r["status"],
                "pnl":    round(float(r["pnl"] or 0), 2) if hasattr(r, "keys") and "pnl" in r.keys() else 0,
                "ts":     str(r["created_at"])[:16],
            }
            for r in today_rows[:5]
        ]
    else:
        # Fallback: încearcă TradeLearner DB
        learner_db = _os.path.join(_base, "data", "trade_learner.db")
        if _os.path.exists(learner_db):
            try:
                with _sq3.connect(learner_db, timeout=10) as _c:
                    _c.row_factory = _sq3.Row
                    rows = _c.execute("""
                        SELECT symbol, side, pnl, outcome, signal_type, open_time
                        FROM trade_entries
                        WHERE DATE(open_time) = DATE('now') AND outcome IS NOT NULL
                        ORDER BY open_time DESC
                    """).fetchall()
                total_pnl = sum(float(r["pnl"] or 0) for r in rows)
                wins    = sum(1 for r in rows if float(r["pnl"] or 0) > 0)
                losses  = sum(1 for r in rows if float(r["pnl"] or 0) < 0)
                tactics = {}
                for r in rows:
                    t = (r["signal_type"] or r["side"] or "unknown").upper()
                    tactics[t] = tactics.get(t, 0) + 1
                result["today"] = {
                    "pnl": round(total_pnl, 2), "trades": len(rows),
                    "wins": wins, "losses": losses,
                    "win_rate": round(wins / max(1, wins + losses) * 100, 1),
                }
                result["tactics_distribution"] = tactics
                result["recent_trades"] = [
                    {"symbol": r["symbol"], "side": str(r["side"]).upper(),
                     "qty": 0, "status": r["outcome"],
                     "pnl": round(float(r["pnl"] or 0), 2), "ts": str(r["open_time"])[:16]}
                    for r in rows[:5]
                ]
            except Exception:
                pass

    # ── AI Accuracy ───────────────────────────────────────────────────────────
    ai_db = _os.path.join(_base, "data", "ai_learning.db")
    if _os.path.exists(ai_db):
        try:
            with _sq3.connect(ai_db, timeout=10) as _c:
                _c.row_factory = _sq3.Row
                acc_rows = _c.execute("""
                    SELECT provider, win_rate, total_trades, avg_pnl
                    FROM ai_accuracy ORDER BY win_rate DESC
                """).fetchall()
            result["ai_accuracy"] = {
                r["provider"]: {
                    "win_rate":     round(float(r["win_rate"] or 0), 1),
                    "total_trades": int(r["total_trades"] or 0),
                    "avg_pnl":      round(float(r["avg_pnl"] or 0), 2),
                }
                for r in acc_rows
            }
        except Exception:
            pass

    # ── Intraday P&L chart (ore 9-16) ────────────────────────────────────────
    if _os.path.exists(alpaca_db):
        try:
            with _sq3.connect(alpaca_db, timeout=10) as _c:
                hourly = _c.execute("""
                    SELECT strftime('%H', created_at) as hr, SUM(COALESCE(pnl,0)) as pnl_sum
                    FROM alpaca_orders
                    WHERE DATE(created_at) = DATE('now')
                    GROUP BY hr ORDER BY hr
                """).fetchall()
            cumulative = 0.0
            pnl_chart  = []
            for hr, pnl_sum in hourly:
                cumulative += float(pnl_sum or 0)
                pnl_chart.append({"hour": f"{hr}:00", "pnl": round(cumulative, 2)})
            result["pnl_chart"] = pnl_chart
        except Exception:
            pass

    # ── SelfDeveloper status ──────────────────────────────────────────────────
    try:
        from self_developer import get_developer as _get_dev
        dev = _get_dev()
        sd_status = dev.get_status()
        result["selfdev"] = {
            "status":       sd_status.get("status", "idle"),
            "topics_done":  sd_status.get("topics_done", 0),
            "topics_total": sd_status.get("topics_total", 0),
            "patterns":     sd_status.get("patterns_found", 0),
            "market_open":  sd_status.get("market_open", False),
        }
    except Exception:
        result["selfdev"] = {"status": "unavailable"}

    # ── Market Status ─────────────────────────────────────────────────────────
    try:
        from self_developer import is_market_open as _imo, minutes_until_market_open as _mto
        result["market_status"] = {
            "open":           _imo(),
            "minutes_to_open": _mto(),
        }
    except Exception:
        result["market_status"] = {"open": False, "minutes_to_open": 0}

    return jsonify(result)


# ── Scan Candidates endpoint (pentru trailing.html Scan tab) ──────────────────
@app.route("/api/scan/candidates", methods=["GET"])
@require_admin
def api_scan_candidates():
    """
    Returnează tickerele găsite de scanner în ultimele 24-48h din screener.db.
    Folosit de trailing.html pentru tab-ul 'Scan Candidati' cu multi-select.

    Query params:
      ?hours=24    (implicit 24h)
      ?limit=50    (implicit 50)
    """
    import sqlite3 as _sq2
    hours = min(168, max(1, int(request.args.get("hours", 24))))
    limit = min(200, max(1, int(request.args.get("limit", 50))))

    db_path = os.path.join(BASE, "data", "screener.db")
    results = []
    if os.path.exists(db_path):
        try:
            from datetime import datetime as _dt2, timedelta as _td2
            cutoff = (_dt2.now() - _td2(hours=hours)).isoformat()
            with _sq2.connect(db_path) as conn:
                # Un singur rezultat per ticker — cel cu ai_score maxim (la egalitate: cel mai recent)
                rows = conn.execute("""
                    SELECT s.ticker, s.price, s.price_change_pct, s.premarket_gain,
                           s.volume, s.volume_ratio, s.market_cap, s.float_shares,
                           s.rsi_14, s.pattern_name, s.pattern_score, s.dt_modules,
                           s.ai_score, s.source, s.scan_time
                    FROM scan_results s
                    INNER JOIN (
                        SELECT ticker,
                               MAX(ai_score)  AS best_score,
                               MAX(scan_time) AS latest_time
                        FROM scan_results
                        WHERE scan_time >= ?
                        GROUP BY ticker
                    ) best ON s.ticker = best.ticker
                           AND s.ai_score  = best.best_score
                           AND s.scan_time = best.latest_time
                    ORDER BY s.ai_score DESC, s.scan_time DESC
                    LIMIT ?
                """, (cutoff, limit)).fetchall()
            cols = ["ticker","price","price_change_pct","premarket_gain",
                    "volume","volume_ratio","market_cap","float_shares",
                    "rsi_14","pattern_name","pattern_score","dt_modules",
                    "ai_score","source","scan_time"]
            for row in rows:
                d = dict(zip(cols, row))
                try:
                    d["dt_modules"] = json.loads(d["dt_modules"] or "[]")
                except Exception:
                    d["dt_modules"] = []
                results.append(d)
        except Exception as e:
            add_monitor_log(f"[ScanCandidates] {e}", "error")

    # Fallback: citeste din imports/broadcast_queue.json (trimis de trading.py)
    bc_path = os.path.join(BASE, "imports", "broadcast_queue.json")
    if not results and os.path.exists(bc_path):
        try:
            with open(bc_path, encoding="utf-8") as f:
                bc = json.load(f)
            seen = set()
            for item in bc:
                t = str(item.get("ticker","")).upper()
                if not t or t in seen:
                    continue
                seen.add(t)
                results.append({
                    "ticker":       t,
                    "price":        float(item.get("price", 0)),
                    "price_change_pct": 0.0,
                    "premarket_gain": 0.0,
                    "volume":       0,
                    "volume_ratio": 0.0,
                    "market_cap":   0.0,
                    "float_shares": 0.0,
                    "rsi_14":       None,
                    "pattern_name": str(item.get("module", "scan")),
                    "pattern_score": 0,
                    "dt_modules":   [],
                    "ai_score":     0,
                    "source":       "broadcast",
                    "scan_time":    "",
                    "entry":        item.get("entry"),
                    "stop_loss":    item.get("stop_loss"),
                    "take_profit":  item.get("take_profit"),
                    "signal":       str(item.get("type","SHORT")),
                })
        except Exception as e:
            add_monitor_log(f"[ScanCandidates] broadcast fallback: {e}", "error")

    return jsonify({
        "ok":      True,
        "count":   len(results),
        "hours":   hours,
        "candidates": results,
    })

# ── Add scan ticker to watchlist endpoint ─────────────────────────────────────
@app.route("/api/scan/add_watchlist", methods=["POST"])
@require_admin
def api_scan_add_watchlist():
    """
    Adaugă tickere din scan direct în watchlist + notifică toți utilizatorii Telegram.
    Body: {"tickers": ["AAPL","TSLA"], "type": "SHORT", "notify": true}
    """
    data    = request.json or {}
    tickers = [t.upper().strip() for t in data.get("tickers", []) if t]
    ttype   = str(data.get("type", "SHORT")).upper()
    notify  = bool(data.get("notify", True))
    source  = str(data.get("source", "scan_web"))

    if not tickers:
        return jsonify({"ok": False, "error": "Lista tickere goala"}), 400

    wl    = load_watchlist()
    existing = {s["ticker"] for s in wl.get("stocks", [])}
    added = []
    for t in tickers:
        if t not in existing:
            wl.setdefault("stocks", []).append({
                "ticker":      t,
                "type":        ttype,
                "telegram_id": "",
                "notes":       f"Auto-adăugat din scanner ({source})",
                "added":       datetime.now().isoformat(),
                "last_price":  None, "last_analysis": None,
                "last_analysis_time": 0, "alerts_sent": 0, "active": True,
                "source": source,
            })
            existing.add(t)
            added.append(t)
    if added:
        save_watchlist(wl)

    # Notificare Telegram
    sent_count = 0
    if notify and added:
        tg_ids = get_all_telegram_ids()
        c = cfg()
        msg = (
            f"📡 <b>Scanner a găsit {len(added)} ticker{'e' if len(added)>1 else ''} noi!</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
            + "\n".join(f"  • <b>{t}</b>" for t in added) + "\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"<i>Adăugate automat în watchlist. Verifică trailing.html → Scan.</i>"
        )
        for tid in tg_ids:
            ok2, _ = send_telegram(str(tid), msg)
            if ok2:
                sent_count += 1

    return jsonify({
        "ok":         True,
        "added":      added,
        "already_in": [t for t in tickers if t not in added],
        "notified":   sent_count,
    })

# ── Price endpoint (folosit de mobile.html) ───────────────────────────────────
@app.route("/api/price/<ticker>")
@require_admin
def api_get_price(ticker):
    """GET /api/price/AAPL — pret rapid din cache sau yfinance."""
    data = get_price(ticker.upper())
    return jsonify(data)

# ── Config ──
@app.route("/api/config", methods=["GET"])
@require_admin
def get_config():
    c = cfg(); masked = {}
    for k, v in c.items():
        if k == "alphavantage_keys" and isinstance(v, list):
            masked[k] = [
                (x[:6] + "••••" + x[-4:]) if isinstance(x, str) and len(x) > 10 else x
                for x in v
            ]
        elif (k.endswith("_key") or k == "telegram_bot_token") and v and len(v) > 10:
            masked[k] = v[:6] + "••••" + v[-4:]
        else: masked[k] = v
    masked["_configured"] = {
        "anthropic":    bool(c.get("anthropic_key")),
        "openai":       bool(c.get("openai_key")),
        "deepseek":     bool(c.get("deepseek_key")),
        "finnhub_indicators": bool(c.get("finnhub_key")),
        "twelvedata":   bool(c.get("twelvedata_key")),
        "polygon":      bool(c.get("polygon_key")),
        "finnhub":      bool(c.get("finnhub_key")),
        "fmp":          bool(c.get("fmp_key")),
        "telegram":     bool(c.get("telegram_bot_token")),
        "ollama":       bool(c.get("ollama_url")),
    }
    return jsonify(masked)

@app.route("/api/config", methods=["POST"])
@require_admin
def set_config():
    data = request.json or {}; c = cfg()
    for k in DEFAULT_CFG:
        if k not in data:
            continue
        # services_enabled: merge cu existentul (nu suprascrie tot dictul)
        if k == "services_enabled" and isinstance(data.get(k), dict):
            existing = c.get("services_enabled", {})
            existing.update(data[k])
            c["services_enabled"] = existing
            continue
        if k == "alphavantage_keys":
            raw = data.get(k, [])
            if isinstance(raw, str):
                raw = [x.strip() for x in raw.replace("\n", ",").split(",") if x.strip()]
            if isinstance(raw, list):
                cleaned = []
                seen = set()
                for x in raw:
                    sx = str(x).strip()
                    if not sx or "••••" in sx or sx in seen:
                        continue
                    seen.add(sx)
                    cleaned.append(sx)
                if cleaned:
                    c["alphavantage_keys"] = cleaned
                    c["alphavantage_key"] = cleaned[0]
            continue
        if data[k] != "" and "••••" not in str(data[k]):
            # Curata cheile API de prefixe accidentale (ex: KEY_NAME=sk-...)
            _api_key_fields = {
                "anthropic_key", "openai_key", "deepseek_key",
                "finnhub_key", "fmp_key",
                "twelvedata_key", "polygon_key",
            }
            c[k] = _clean_api_key(str(data[k])) if k in _api_key_fields else data[k]
    # Compat: daca vine cheia singulara, sincronizeaza lista
    av_single = str(c.get("alphavantage_key", "")).strip()
    av_list = c.get("alphavantage_keys", []) or []
    if isinstance(av_list, str):
        av_list = [x.strip() for x in av_list.replace("\n", ",").split(",") if x.strip()]
    if av_single and av_single not in av_list:
        av_list = [av_single] + av_list
    c["alphavantage_keys"] = list(dict.fromkeys([x for x in av_list if x]))
    save_cfg(c)
    start_monitor(); start_research(); start_premarket()
    # Reinitializeaza DataProviderManager cu noile chei
    if _DP_AVAILABLE:
        reinit_provider_manager(c)
    # Reinitializeaza Alpaca executor cu noile chei
    try:
        from alpaca_routes import _apply_config_to_env, _load_alpaca_config
        _apply_config_to_env(_load_alpaca_config())
        from alpaca_executor import reinit_executor
        reinit_executor()
    except Exception:
        pass
    # Telegram polling gestionat de trading.py — nu il pornim din server.py
    return jsonify({"ok": True, "message": "Salvat! Monitor si cercetare (re)pornite."})

@app.route("/api/config/test/<provider>")
@require_admin
def test_key(provider):
    c = cfg()
    if provider == "anthropic":
        key = c.get("anthropic_key", "")
        if not key: return jsonify({"ok": False, "msg": "Cheia nu e setata"})
        # Curata automat prefixe accidentale
        key = _clean_api_key(key)
        if not key.startswith("sk-ant-"):
            return jsonify({"ok": False,
                "msg": f"❌ Format cheie invalid (trebuie să înceapă cu sk-ant-). Curent: {key[:20]}..."})
        try:
            r = requests.post("https://api.anthropic.com/v1/messages",
                headers={"x-api-key": key, "anthropic-version": "2023-06-01",
                         "Content-Type": "application/json"},
                json={"model": "claude-haiku-4-5-20251001", "max_tokens": 5,
                      "messages": [{"role": "user", "content": "Hi"}]}, timeout=10)
            if r.status_code == 200:
                return jsonify({"ok": True, "msg": "✅ Anthropic OK! (claude-haiku-4-5)"})
            # Extrage mesajul de eroare exact
            try:
                err_body = r.json()
                err_msg  = err_body.get("error", {}).get("message", r.text[:200])
            except Exception:
                err_msg  = r.text[:200]
            return jsonify({"ok": False,
                "msg": f"❌ Anthropic HTTP {r.status_code}: {err_msg}"})
        except requests.exceptions.Timeout:
            return jsonify({"ok": False, "msg": "❌ Timeout (10s) — verifica conexiunea la internet"})
        except Exception as e:
            return jsonify({"ok": False, "msg": str(e)})
    elif provider == "openai":
        key = c.get("openai_key", "")
        if not key: return jsonify({"ok": False, "msg": "Cheia nu e setata"})
        try:
            r = requests.get("https://api.openai.com/v1/models",
                headers={"Authorization": f"Bearer {key}"}, timeout=8)
            ok = r.status_code == 200
            return jsonify({"ok": ok, "msg": "✅ OpenAI OK!" if ok else f"❌ {r.status_code}"})
        except Exception as e: return jsonify({"ok": False, "msg": str(e)})
    elif provider == "deepseek":
        key = c.get("deepseek_key", "")
        if not key: return jsonify({"ok": False, "msg": "Cheia nu e setata"})
        try:
            r = requests.post("https://api.deepseek.com/chat/completions",
                headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
                json={"model": "deepseek-chat", "max_tokens": 5,
                      "messages": [{"role": "user", "content": "Hi"}]}, timeout=8)
            ok = r.status_code == 200
            return jsonify({"ok": ok, "msg": "✅ DeepSeek OK!" if ok else f"❌ {r.status_code}"})
        except Exception as e: return jsonify({"ok": False, "msg": str(e)})
    elif provider == "alphavantage":
        # Alpha Vantage inlocuit cu Finnhub /indicator — test redirectionat
        key = c.get("finnhub_key", "")
        if not key:
            return jsonify({"ok": False, "msg": "Alpha Vantage eliminat. Foloseste Finnhub (finnhub_key) pentru indicatori tehnici (60 req/min gratuit)."})
        try:
            now_ts  = int(__import__("time").time())
            from_ts = now_ts - 86400 * 30
            r = requests.get(
                "https://finnhub.io/api/v1/indicator",
                params={"symbol": "QQQ", "resolution": "D",
                        "from": from_ts, "to": now_ts,
                        "indicator": "rsi", "timeperiod": 14},
                headers={"X-Finnhub-Token": key}, timeout=8)
            j = r.json() if r.ok else {}
            if j.get("s") == "ok" and j.get("rsi"):
                rsi_val = [v for v in j["rsi"] if v is not None]
                return jsonify({"ok": True, "msg": f"✅ Finnhub /indicator OK — RSI(QQQ)={round(rsi_val[-1],1) if rsi_val else 'N/A'}"})
            return jsonify({"ok": False, "msg": f"❌ Finnhub indicator: {j.get('s','no_status')} — verifica finnhub_key"})
        except Exception as e:
            return jsonify({"ok": False, "msg": str(e)})
    elif provider == "telegram":
        token = c.get("telegram_bot_token", "")
        if not token: return jsonify({"ok": False, "msg": "Token Telegram nu e setat"})
        try:
            r = requests.get(f"https://api.telegram.org/bot{token}/getMe", timeout=8)
            d = r.json()
            if d.get("ok"):
                return jsonify({"ok": True, "msg": f"✅ Bot: @{d['result']['username']}"})
            return jsonify({"ok": False, "msg": f"❌ {d.get('description','Token invalid')}"})
        except Exception as e: return jsonify({"ok": False, "msg": str(e)})
    elif provider == "finviz":
        key = c.get("finviz_api_key","").strip()
        if not key:
            return jsonify({"ok": False, "msg": "finviz_api_key nu e setat"})
        try:
            import requests as _rq
            r = _rq.get(
                "https://elite.finviz.com/export.ashx",
                params={"v":"111","auth":key,"f":"geo_usa","o":"-change","r":1},
                headers={"User-Agent":"Mozilla/5.0","Referer":"https://finviz.com/"},
                timeout=10
            )
            if r.status_code == 200:
                lines = r.text.strip().splitlines()
                n = max(0, len(lines) - 1)
                return jsonify({"ok": True, "msg": f"✅ Finviz API OK — {n} tickere test"})
            return jsonify({"ok": False, "msg": f"❌ HTTP {r.status_code} — cheia invalida sau plan insuficient"})
        except Exception as e:
            return jsonify({"ok": False, "msg": str(e)})
    elif provider == "finnhub":
        key = c.get("finnhub_key", "")
        if not key: return jsonify({"ok": False, "msg": "Cheia Finnhub nu e setata"})
        try:
            r = requests.get(
                f"https://finnhub.io/api/v1/quote?symbol=AAPL&token={key}",
                timeout=8)
            q = r.json()
            if q and q.get("c", 0) > 0:
                return jsonify({"ok": True, "msg": f"✅ Finnhub OK! AAPL=${q['c']}"})
            return jsonify({"ok": False, "msg": "❌ Cheia invalida sau limita atinsa"})
        except Exception as e: return jsonify({"ok": False, "msg": str(e)})
    elif provider == "fmp":
        key = c.get("fmp_key", "")
        if not key: return jsonify({"ok": False, "msg": "Cheia FMP nu e setata"})
        try:
            # Endpoint principal
            r = requests.get(
                f"https://financialmodelingprep.com/api/v3/quote/AAPL?apikey={key}",
                timeout=8
            )
            if r.status_code == 401:
                return jsonify({"ok": False, "msg": "❌ FMP Unauthorized (401) — cheia este invalida sau neactivata"})
            if r.status_code == 403:
                return jsonify({"ok": False, "msg": "❌ FMP Forbidden (403) — planul API nu permite acest endpoint"})
            if r.status_code == 429:
                return jsonify({"ok": False, "msg": "❌ FMP rate limit (429) — ai atins limita de request-uri"})

            d = r.json()
            if isinstance(d, list) and d and d[0].get("price"):
                return jsonify({"ok": True, "msg": f"✅ FMP OK! AAPL=${d[0]['price']}"})

            # Fallback: unele conturi raspund mai bine pe quote-short
            r2 = requests.get(
                f"https://financialmodelingprep.com/api/v3/quote-short/AAPL?apikey={key}",
                timeout=8
            )
            if r2.status_code in (401, 403, 429):
                return jsonify({"ok": False, "msg": f"❌ FMP HTTP {r2.status_code} — verifica cheia/planul/limita"})
            d2 = r2.json()
            if isinstance(d2, list) and d2 and d2[0].get("price"):
                return jsonify({"ok": True, "msg": f"✅ FMP OK! AAPL=${d2[0]['price']}"})

            preview = (r.text or "")[:140].replace("\n", " ")
            return jsonify({"ok": False, "msg": f"❌ FMP raspuns nevalid: {preview or 'fara detalii'}"})
        except Exception as e: return jsonify({"ok": False, "msg": str(e)})
    elif provider == "twelvedata":
        key = _clean_api_key(c.get("twelvedata_key", ""))
        if not key: return jsonify({"ok": False, "msg": "Cheia Twelve Data nu e setata"})
        try:
            r = requests.get(
                f"https://api.twelvedata.com/price?symbol=AAPL&apikey={key}",
                timeout=8)
            d = r.json() if r.ok else {}
            if d.get("price"):
                return jsonify({"ok": True, "msg": f"✅ Twelve Data OK! AAPL=${d['price']}"})
            msg = str(d.get("message", d.get("code", r.status_code)))
            if "invalid" in str(msg).lower() or "401" in str(msg):
                return jsonify({"ok": False, "msg": f"❌ Cheie invalida: {msg}"})
            if "api limit" in str(msg).lower() or "429" in str(msg):
                return jsonify({"ok": False, "msg": "❌ Limita API atinsa (800 req/zi free)"})
            return jsonify({"ok": False, "msg": f"❌ {msg}"})
        except Exception as e: return jsonify({"ok": False, "msg": str(e)})
    elif provider == "polygon":
        key = _clean_api_key(c.get("polygon_key", ""))
        if not key: return jsonify({"ok": False, "msg": "Cheia Polygon.io nu e setata"})
        try:
            r = requests.get(
                f"https://api.polygon.io/v2/aggs/ticker/AAPL/prev?apiKey={key}",
                timeout=8)
            d = r.json() if r.ok else {}
            if d.get("status") == "OK" and d.get("results"):
                price = d["results"][0].get("c", 0)
                return jsonify({"ok": True, "msg": f"✅ Polygon.io OK! AAPL=${price} (delayed)"})
            if r.status_code in (401, 403):
                return jsonify({"ok": False, "msg": "❌ Cheie invalida sau plan insufficient"})
            msg = d.get("error", d.get("message", str(r.status_code)))
            return jsonify({"ok": False, "msg": f"❌ {msg}"})
        except Exception as e: return jsonify({"ok": False, "msg": str(e)})
    elif provider == "ollama":
        url   = c.get("ollama_url", "http://localhost:11434")
        model = c.get("ollama_model", "llama3.2")
        try:
            r = requests.get(f"{url}/api/tags", timeout=5)
            if r.status_code == 200:
                models = [m["name"] for m in r.json().get("models", [])]
                model_list = ", ".join(models[:5]) or "niciun model"
                return jsonify({"ok": True,
                    "msg": f"Ollama activ! Modele: {model_list}. Selectat: {model}"})
            return jsonify({"ok": False, "msg": f"Ollama HTTP {r.status_code}"})
        except requests.exceptions.ConnectionError:
            return jsonify({"ok": False,
                "msg": "Ollama nu ruleaza. Instaleaza si porneste: ollama serve"})
        except Exception as e:
            return jsonify({"ok": False, "msg": str(e)})
    return jsonify({"ok": False, "msg": "Provider necunoscut"})

# ── Watchlist ──
@app.route("/api/watchlist/import", methods=["POST"])
@require_admin
def import_watchlist():
    owner = _wl_owner_username()
    data    = request.json or {}
    content = data.get("content", "")
    fmt     = data.get("format", "csv")
    if not content: return jsonify({"ok": False, "msg": "Continut gol"}), 400
    stocks = parse_import(content, fmt)
    if not stocks: return jsonify({"ok": False, "msg": "Nicio actiune valida"}), 400
    wl      = _load_user_watchlist(owner)
    existing = {s["ticker"] for s in wl.get("stocks", [])}
    new      = [s for s in stocks if s["ticker"] not in existing]
    updated_list = wl.get("stocks", [])[:]
    for s in stocks:
        for i, e in enumerate(updated_list):
            if e["ticker"] == s["ticker"]:
                updated_list[i].update({
                    "type": s["type"], "telegram_id": s["telegram_id"], "notes": s["notes"]})
                break
    wl["stocks"] = updated_list + new
    _save_user_watchlist(owner, wl)
    if owner == "admin":
        save_watchlist(wl)
    for s in new:
        try:
            _auto_export_watchlist_to_alpaca(
                s.get("ticker", ""),
                s.get("type", "WATCH"),
                str(s.get("telegram_id", "")),
                s.get("notes", ""),
            )
        except Exception:
            pass
    return jsonify({"ok": True, "imported": len(new),
                    "updated": len(stocks) - len(new), "total": len(wl["stocks"]),
                    "stocks": stocks,
                    "msg": f"✅ {len(new)} actiuni noi, {len(stocks)-len(new)} actualizate"})

@app.route("/api/watchlist", methods=["GET"])
@require_admin
def get_watchlist():
    owner = _wl_owner_username()
    wl     = _load_user_watchlist(owner)
    stocks = wl.get("stocks", [])
    # v14: returneaza imediat din cache — nu bloca pe yfinance pentru fiecare ticker
    # Preturile sunt actualizate in background de monitor worker (la fiecare 60s)
    for s in stocks:
        mapped = s["ticker"].upper()
        with price_cache_lock:
            cached = price_cache.get(mapped)
        if cached:
            s["current_price"] = cached["data"].get("price", 0)
            s["change_5m"]     = get_price_change_pct(s["ticker"], 5)
        else:
            s["current_price"] = 0
            s["change_5m"]     = 0
    return jsonify({"stocks": stocks, "total": len(stocks)})


def _sync_to_imports_watchlist(ticker: str, trade_type: str = "WATCH",
                                telegram_id: str = "", notes: str = "",
                                action: str = "add"):
    """
    Sincronizeaza imports/watchlist.json cu o operatie add/remove.
    Fisierul e citit de trading.py pentru monitorizare Telegram.
    """
    import_path = os.path.join(BASE, "imports", "watchlist.json")
    os.makedirs(os.path.join(BASE, "imports"), exist_ok=True)
    lock_path   = import_path + ".lock"

    try:
        # Citeste fisierul existent
        records = []
        if os.path.exists(import_path):
            try:
                with open(import_path, encoding="utf-8") as f:
                    raw = json.load(f)
                    records = raw if isinstance(raw, list) else raw.get("stocks", [])
            except Exception:
                records = []

        if action == "add":
            # Upsert — actualizeaza daca exista, adauga daca nu
            found = False
            for i, r in enumerate(records):
                if r.get("ticker", "").upper() == ticker:
                    records[i].update({
                        "ticker":      ticker,
                        "type":        trade_type,
                        "telegram_id": telegram_id or r.get("telegram_id", ""),
                        "notes":       notes or r.get("notes", ""),
                        "market_type": "stock",
                    })
                    found = True
                    break
            if not found:
                records.append({
                    "ticker":      ticker,
                    "type":        trade_type,
                    "telegram_id": telegram_id,
                    "notes":       notes,
                    "market_type": "stock",
                    "added_at":    datetime.now().isoformat(),
                })
        elif action == "remove":
            records = [r for r in records if r.get("ticker", "").upper() != ticker]

        # Scriere atomica
        tmp = import_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(records, f, indent=2, ensure_ascii=False)
        os.replace(tmp, import_path)
        add_monitor_log(
            f"[Watchlist sync] {action.upper()} {ticker} → imports/watchlist.json ({len(records)} total)",
            "info"
        )
    except Exception as e:
        add_monitor_log(f"[Watchlist sync] Eroare {e}", "error")


def _alpaca_export_db_path() -> str:
    return os.path.join(BASE, "data", "alpaca_export_sync.db")


def _ensure_alpaca_export_db():
    with sqlite3.connect(_alpaca_export_db_path()) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS alpaca_watchlist_exports (
                ticker TEXT PRIMARY KEY,
                last_action TEXT,
                last_status TEXT,
                last_message TEXT,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.commit()


def _mark_alpaca_export(ticker: str, action: str, status: str, message: str = ""):
    _ensure_alpaca_export_db()
    with sqlite3.connect(_alpaca_export_db_path()) as conn:
        conn.execute("""
            INSERT INTO alpaca_watchlist_exports (ticker, last_action, last_status, last_message, updated_at)
            VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(ticker) DO UPDATE SET
                last_action=excluded.last_action,
                last_status=excluded.last_status,
                last_message=excluded.last_message,
                updated_at=CURRENT_TIMESTAMP
        """, (ticker.upper(), action, status, (message or "")[:400]))
        conn.commit()


def _auto_export_watchlist_to_alpaca(ticker: str, trade_type: str = "WATCH",
                                     telegram_id: str = "", notes: str = ""):
    tk = str(ticker or "").upper().strip()
    if not tk:
        return {"ok": False, "reason": "ticker_missing"}
    _ensure_alpaca_export_db()
    with sqlite3.connect(_alpaca_export_db_path()) as conn:
        row = conn.execute("SELECT last_status FROM alpaca_watchlist_exports WHERE ticker=?", (tk,)).fetchone()
    if row and str(row[0]).lower() in ("queued", "sent", "skip", "pending_confirm", "executed"):
        return {"ok": True, "dedup": True, "status": row[0]}
    try:
        from alpaca_executor import get_executor as _alpaca_get_executor
        exc = _alpaca_get_executor()
    except Exception as e:
        _mark_alpaca_export(tk, "add", "error", f"executor_unavailable: {e}")
        return {"ok": False, "reason": "executor_unavailable", "error": str(e)}
    if not exc:
        _mark_alpaca_export(tk, "add", "error", "executor_none")
        return {"ok": False, "reason": "executor_none"}
    signal = "STRONG_SHORT" if str(trade_type).upper() == "SHORT" else "SHORT"
    resp = exc.receive_signal(
        symbol=tk, consensus="2/3", top_signal=signal, confidence=66,
        source_data={"source": "watchlist_auto_export", "notes": notes or ""},
    )
    action = str(resp.get("action", "unknown"))
    _mark_alpaca_export(tk, "add", action, str(resp)[:380])
    notify_tg = str(telegram_id or cfg().get("notification_tg_id", "")).strip()
    if notify_tg:
        msg = (
            f"📤 <b>Watchlist → Alpaca</b>\n"
            f"Ticker: <b>{tk}</b> [{trade_type}]\n"
            f"Status: <code>{action}</code>\n"
            f"Detalii: <code>{resp.get('reason', 'n/a')}</code>"
        )
        send_telegram(notify_tg, msg)
    return {"ok": True, "status": action, "response": resp}

@app.route("/api/watchlist/add", methods=["POST"])
@require_admin
def add_to_watchlist():
    owner      = _wl_owner_username()
    data       = request.json or {}
    ticker     = data.get("ticker", "").upper()
    trade_type = data.get("type", "WATCH").upper()
    tg_id      = str(data.get("telegram_id", ""))
    notes      = data.get("notes", "")
    if not ticker:
        return jsonify({"ok": False, "msg": "Ticker lipsa"}), 400

    # Adauga in watchlist intern server.py (pentru monitorizare activa)
    # _load_user_watchlist merge DB + JSON → _save_user_watchlist scrie la ambele
    wl = _load_user_watchlist(owner)
    existing = [s for s in wl.get("stocks", []) if s["ticker"] == ticker]
    if not existing:
        wl["stocks"].append({
            "ticker": ticker, "type": trade_type,
            "telegram_id": tg_id, "notes": notes,
            "added": datetime.now().isoformat(),
            "last_price": None, "last_analysis": None,
            "last_analysis_time": 0, "alerts_sent": 0, "active": True,
        })
        _save_user_watchlist(owner, wl)  # scrie in DB + JSON sincronizat

    # Sincronizeaza in imports/watchlist.json (fisierul comun cu trading.py)
    if owner == "admin":
        _sync_to_imports_watchlist(ticker, trade_type, tg_id, notes, action="add")
    ap_res = _auto_export_watchlist_to_alpaca(ticker, trade_type, tg_id, notes)

    # ── AUTO-PIPELINE: Analiza Multi-AI + Alpaca/Telegram automat ─────────────
    pipeline_msg = ""
    try:
        import auto_pipeline as _ap
        cfg_pip = _ap.load_pipeline_config()
        if cfg_pip.get("enabled", True) and get_active_providers():
            stock_entry = {
                "ticker":      ticker,
                "type":        trade_type,
                "telegram_id": tg_id,
                "notes":       notes,
            }
            def _run_pipe():
                try:
                    from alpaca_executor import get_executor as _get_ap_exec
                    _ap_exec = _get_ap_exec()
                    result = _ap.run_pipeline_for_ticker(
                        stock     = stock_entry,
                        send_telegram = send_telegram,
                        get_price_fn  = get_price,
                        predict_fn    = predict_with_all_ai,
                        username  = owner,
                        alpaca_executor = _ap_exec,
                    )
                    logger.info(f"[Pipeline] {ticker} result: {result.get('verdict','?')} score={result.get('score',0):.1f}")
                except Exception as _e:
                    logger.error(f"[Pipeline] {ticker}: {_e}")
            threading.Thread(target=_run_pipe, daemon=True, name=f"pipe_{ticker}").start()
            pipeline_msg = " | 🤖 Pipeline AI pornit în background"
        else:
            pipeline_msg = " | ⚠️ Pipeline dezactivat sau AI neconfigurat"
    except Exception as _pe:
        logger.debug(f"[Pipeline] hook error: {_pe}")

    return jsonify({
        "ok": True,
        "msg": f"✅ {ticker} [{trade_type}] adaugat si sincronizat!{pipeline_msg}",
        "alpaca_export": ap_res,
        "pipeline_triggered": bool(pipeline_msg and "pornit" in pipeline_msg),
    })

@app.route("/api/watchlist/remove/<ticker>", methods=["DELETE"])
@require_admin
def remove_from_watchlist(ticker):
    owner = _wl_owner_username()
    ticker = ticker.upper()
    wl = _load_user_watchlist(owner)
    wl["stocks"] = [s for s in wl.get("stocks", []) if s["ticker"] != ticker]
    _save_user_watchlist(owner, wl)  # scrie in DB + JSON sincronizat
    # Sterge si din imports/watchlist.json
    if owner == "admin":
        _sync_to_imports_watchlist(ticker, action="remove")
    return jsonify({"ok": True, "msg": f"✅ {ticker} eliminat din toate listele"})

@app.route("/api/watchlist/analyze/<ticker>", methods=["POST"])
@require_admin
def force_analyze(ticker):
    ticker = ticker.upper()
    wl     = load_watchlist(); stocks = wl.get("stocks", [])
    stock  = next((s for s in stocks if s["ticker"] == ticker), None)
    if not stock: return jsonify({"ok": False, "msg": "Ticker nu e in watchlist"}), 404
    pd     = get_price(ticker)
    manip  = detect_manipulation(ticker, pd["price"])
    analysis = analyze_stock_with_ai(stock, pd, manip)
    if not analysis: return jsonify({"ok": False, "msg": "AI indisponibil"}), 500
    for i, s in enumerate(stocks):
        if s["ticker"] == ticker:
            stocks[i]["last_analysis"]      = analysis
            stocks[i]["last_price"]         = pd["price"]
            stocks[i]["last_analysis_time"] = time.time()
    wl["stocks"] = stocks; save_watchlist(wl)
    return jsonify({"ok": True, "analysis": analysis, "price": pd, "manipulation": manip})


@app.route("/api/watchlist/predict/<ticker>", methods=["POST"])
@require_admin
def predict_ticker(ticker):
    """
    POST /api/watchlist/predict/AAPL

    Analiza completa cu TOTI AI-ii configurati (Ollama + OpenAI + Anthropic + DeepSeek)
    folosind datele REALE acumulate in SQLite:
      - Istoricul complet de preturi (trend real 1h/4h/24h/7d)
      - Alerte anterioare pentru acest ticker
      - Rezultate scanner Dan Toma
      - Contextul KB (strategii + cunostinte utilizator)

    Returneaza consensus multi-AI cu predictii de pret pe 1h/4h/24h.
    """
    ticker = ticker.upper()
    wl     = load_watchlist()
    stocks = wl.get("stocks", [])
    stock  = next((s for s in stocks if s["ticker"] == ticker), None)

    # Daca nu e in watchlist, creeaza un stock temporar pentru analiza
    if not stock:
        stock = {
            "ticker":      ticker,
            "type":        "WATCH",
            "telegram_id": "",
            "notes":       "",
        }

    # Date de pret curente
    pd_data = get_price(ticker)
    manip   = detect_manipulation(ticker, pd_data.get("price", 0))

    # Predictie multi-AI cu context DB complet
    result = predict_with_all_ai(stock, pd_data, manip)

    # Salveaza predictia si in last_analysis daca e in watchlist
    if stock and any(s["ticker"] == ticker for s in stocks):
        for i, s in enumerate(stocks):
            if s["ticker"] == ticker:
                # Salveaza consensusul ca last_analysis (compatibil cu UI existent)
                consensus = result.get("consensus", {})
                stocks[i]["last_analysis"] = {
                    **consensus,
                    "prediction_mode":   True,
                    "providers_used":    consensus.get("providers_used", []),
                    "agreement_score":   consensus.get("agreement_score", 0),
                    "db_points":         result.get("db_context", {}).get("points", 0),
                    "db_trend":          result.get("db_context", {}).get("trend", ""),
                }
                stocks[i]["last_price"]         = pd_data.get("price", 0)
                stocks[i]["last_analysis_time"] = time.time()
        wl["stocks"] = stocks
        save_watchlist(wl)

    add_monitor_log(
        f"[Predict] {ticker}: consensus={result.get('consensus',{}).get('direction','?')} "
        f"conf={result.get('consensus',{}).get('confidence',0)}% "
        f"acord={result.get('consensus',{}).get('agreement_score',0)}% "
        f"AI={result.get('consensus',{}).get('providers_ok',[])}",
        "info", ticker
    )

    return jsonify(result)


@app.route("/api/watchlist/predict_all", methods=["POST"])
@require_admin
def predict_all_watchlist():
    """
    POST /api/watchlist/predict_all
    Ruleaza predictia multi-AI pentru TOATE tickerele din watchlist in background.
    Trimite rezultatele pe Telegram.
    Returneaza imediat cu job_id.
    """
    wl     = load_watchlist()
    stocks = wl.get("stocks", [])
    if not stocks:
        return jsonify({"ok": False, "msg": "Watchlist gol"}), 400

    def _run_all():
        results_summary = []
        for stock in stocks:
            ticker = stock.get("ticker", "").upper()
            if not ticker:
                continue
            try:
                pd_data = get_price(ticker)
                manip   = detect_manipulation(ticker, pd_data.get("price", 0))
                result  = predict_with_all_ai(stock, pd_data, manip)
                c       = result.get("consensus", {})
                results_summary.append({
                    "ticker":    ticker,
                    "direction": c.get("direction", "?"),
                    "confidence": c.get("confidence", 0),
                    "agreement": c.get("agreement_score", 0),
                    "entry":     c.get("entry"),
                    "target1":   c.get("target1"),
                    "stop_loss": c.get("stop_loss"),
                    "pred_1h":   c.get("price_prediction_1h"),
                    "pred_24h":  c.get("price_prediction_24h"),
                    "urgency":   c.get("urgency", "LOW"),
                    "ok":        result.get("ok", False),
                })
                # Salveaza in watchlist
                wl2 = load_watchlist()
                for i, s in enumerate(wl2.get("stocks", [])):
                    if s["ticker"] == ticker:
                        wl2["stocks"][i]["last_analysis"] = {
                            **c,
                            "prediction_mode": True,
                            "agreement_score": c.get("agreement_score", 0),
                        }
                        wl2["stocks"][i]["last_price"] = pd_data.get("price", 0)
                        wl2["stocks"][i]["last_analysis_time"] = time.time()
                save_watchlist(wl2)
                time.sleep(2)   # pauza 2s intre tickere — reduce presiunea pe API + RAM
            except Exception as _e:
                add_monitor_log(f"[PredictAll] {ticker}: {_e}", "warn")

        # Trimite sumar pe Telegram
        if not results_summary:
            return
        dir_icons = {"LONG": "🟢", "SHORT": "🔴", "NEUTRAL": "⚪"}
        urg_icons = {"HIGH": "🔥", "MEDIUM": "⚡", "LOW": "💤"}
        lines = [
            f"🤖 <b>PREDICTII MULTI-AI — {len(results_summary)} TICKERS</b>",
            f"⏰ {datetime.now().strftime('%H:%M %d/%m/%Y')}",
            "",
        ]
        for r in sorted(results_summary, key=lambda x: -x.get("confidence", 0)):
            if not r["ok"]:
                continue
            di = dir_icons.get(r["direction"], "⚪")
            ui = urg_icons.get(r["urgency"], "")
            lines.append(
                f"{di} <b>{r['ticker']}</b> {r['direction']} "
                f"conf:{r['confidence']}% acord:{r['agreement']}% {ui}"
            )
            if r.get("entry"):
                lines.append(
                    f"   Entry:${r['entry']} SL:${r.get('stop_loss','?')} "
                    f"T1:${r.get('target1','?')}"
                )
            if r.get("pred_1h"):
                lines.append(
                    f"   Pred 1h:${r['pred_1h']} | 24h:${r.get('pred_24h','?')}"
                )
        msg = "\n".join(lines)

        # Trimite la toti utilizatorii din watchlist
        c_cfg = cfg()
        tg_token = c_cfg.get("telegram_bot_token", "")
        if tg_token:
            tg_ids = get_all_telegram_ids()
            for tg_id in tg_ids:
                send_telegram(tg_id, msg)
        add_monitor_log(
            f"[PredictAll] Finalizat: {len(results_summary)} tickers analizate", "info"
        )

    threading.Thread(target=_run_all, daemon=True, name="PredictAll").start()
    return jsonify({
        "ok":  True,
        "msg": f"Predictie pornita pentru {len(stocks)} tickers. Rezultatele vin pe Telegram.",
        "tickers": [s.get("ticker") for s in stocks],
    })

@app.route("/api/watchlist/kb_scan", methods=["POST"])
@require_admin
def api_wl_kb_scan():
    """
    POST /api/watchlist/kb_scan
    Forțează o scanare KB imediată a watchlist-ului.
    Returnează lista de prospecte HOT+WARM.
    """
    threading.Thread(
        target=scan_watchlist_kb_prospects,
        kwargs={"force": True},
        daemon=True,
        name="WLKBScan-Manual"
    ).start()
    return jsonify({"ok": True, "msg": "Scanare KB pornită în fundal. Rezultatele vin pe Telegram."})

# ── Watchlist Export ──
@app.route("/api/watchlist/export", methods=["GET"])
@require_admin
def export_watchlist():
    """
    GET /api/watchlist/export?format=json|csv|txt
    Exporta watchlist-ul in formatul cerut ca fisier descarcat.
    Format JSON produce exact: [{"ticker","type","telegram_id","notes"}, ...]
    """
    import io as _io
    fmt    = request.args.get("format", "json").lower()
    wl     = load_watchlist()
    stocks = wl.get("stocks", [])

    ts = datetime.now().strftime("%Y%m%d_%H%M")

    if fmt == "json":
        # Format exact cerut: ticker, type, telegram_id, notes
        export = [
            {
                "ticker":      s.get("ticker", ""),
                "type":        s.get("type", "WATCH"),
                "telegram_id": str(s.get("telegram_id", "")),
                "notes":       s.get("notes", ""),
            }
            for s in stocks
        ]
        content  = json.dumps(export, indent=2, ensure_ascii=False)
        filename = f"watchlist_{ts}.json"
        mimetype = "application/json"

    elif fmt == "csv":
        buf = _io.StringIO()
        import csv as _csv
        w = _csv.DictWriter(buf, fieldnames=["ticker","type","telegram_id","notes"],
                            lineterminator="\n", extrasaction="ignore")
        w.writeheader()
        for s in stocks:
            w.writerow({
                "ticker":      s.get("ticker", ""),
                "type":        s.get("type", "WATCH"),
                "telegram_id": str(s.get("telegram_id", "")),
                "notes":       s.get("notes", ""),
            })
        content  = buf.getvalue()
        filename = f"watchlist_{ts}.csv"
        mimetype = "text/csv"

    else:  # txt
        lines = ["# WATCHLIST EXPORT — AI Trading Bot v14",
                 f"# Generat: {datetime.now().strftime('%Y-%m-%d %H:%M')}",
                 f"# Total: {len(stocks)} actiuni",
                 "# Format: TICKER TIP TELEGRAM_ID note",
                 ""]
        for s in stocks:
            lines.append(
                f"{s.get('ticker','')} {s.get('type','WATCH')} "
                f"{s.get('telegram_id','')} {s.get('notes','')}"
            )
        content  = "\n".join(lines)
        filename = f"watchlist_{ts}.txt"
        mimetype = "text/plain"

    from flask import Response
    return Response(
        content.encode("utf-8"),
        mimetype=mimetype,
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "Content-Length": len(content.encode("utf-8")),
        }
    )

# ── Multi-Provider Data Endpoints ──
@app.route("/api/providers/status")
@require_admin
def providers_status():
    """GET /api/providers/status — status si disponibilitate provideri."""
    pm = get_provider_manager(cfg())
    if not pm:
        return jsonify({
            "available": False,
            "msg": "data_providers.py nu este instalat",
            "providers": {"yfinance": _YF_AVAILABLE}
        })
    status = pm.get_status()
    c = cfg()
    # Adauga info rate limits
    info = {
        "yfinance":     {"active": True,              "limit": "nelimitat (unofficial)", "cost": "gratuit"},
        "finnhub":      {"active": status.get("finnhub", False),  "limit": "60 req/min",   "cost": "gratuit"},
        "fmp":          {"active": status.get("fmp", False),      "limit": "250 req/zi",    "cost": "gratuit"},
        "finnhub_indicators": {"active": status.get("finnhub_indicators", False), "limit": "60 req/min", "cost": "gratuit"},
    }
    return jsonify({"available": True, "providers": info, "dp_module": _DP_AVAILABLE})

@app.route("/api/providers/ticker/<symbol>")
@require_admin
def provider_ticker_data(symbol):
    """
    GET /api/providers/ticker/AAPL
    Returneaza date complete pentru un ticker din toti providerii disponibili.
    """
    symbol = symbol.upper()
    pm = get_provider_manager(cfg())
    if not pm:
        # Fallback la get_price existent
        return jsonify({"ticker": symbol, "price": get_price(symbol), "source": "yfinance_only"})

    data = pm.get_full_ticker_data(symbol, yf_func=get_price)
    return jsonify(data)

@app.route("/api/providers/insider/<symbol>")
@require_admin
def provider_insider(symbol):
    """GET /api/providers/insider/AAPL — date insider trading (Finnhub)."""
    symbol = symbol.upper()
    pm = get_provider_manager(cfg())
    if not pm or not pm.finnhub:
        return jsonify({"ok": False, "msg": "Finnhub neconfigurat — adauga finnhub_key in API Manager"})
    data = pm.get_insider_summary(symbol)
    return jsonify({"ok": True, "ticker": symbol, "insider": data})

@app.route("/api/providers/fundamentals/<symbol>")
@require_admin
def provider_fundamentals(symbol):
    """GET /api/providers/fundamentals/AAPL — fundamentale complete (FMP + Finnhub)."""
    symbol = symbol.upper()
    pm = get_provider_manager(cfg())
    if not pm:
        return jsonify({"ok": False, "msg": "data_providers.py neconfigurat"})
    data = pm.get_fundamentals(symbol)
    return jsonify({"ok": True, "ticker": symbol, "fundamentals": data})

@app.route("/api/providers/indicators/<symbol>")
@require_admin
def provider_indicators(symbol):
    """GET /api/providers/indicators/AAPL — indicatori tehnici server-side (AV)."""
    symbol = symbol.upper()
    pm = get_provider_manager(cfg())
    if not pm or not pm.finnhub:
        return jsonify({"ok": False, "msg": "Finnhub neconfigurat — adauga finnhub_key in config"})
    data = pm.get_indicators(symbol)
    return jsonify({"ok": True, "ticker": symbol, "indicators": data})
@app.route("/api/alerts")
@require_admin
def get_alerts():
    limit  = int(request.args.get("limit", 50))
    ticker = request.args.get("ticker", "")
    data   = load_alerts(limit=limit, ticker_filter=ticker if ticker else None)
    return jsonify({"alerts": data["alerts"], "total": len(data["alerts"])})

@app.route("/api/alerts/clear", methods=["POST"])
@require_admin
def clear_alerts():
    clear_alerts_db()
    return jsonify({"ok": True})

# ── Telegram ──
@app.route("/api/telegram/test", methods=["POST"])
@require_admin
def test_telegram():
    data  = request.json or {}
    tg_id = str(data.get("telegram_id", ""))
    if not tg_id: return jsonify({"ok": False, "msg": "ID Telegram lipsa"}), 400
    msg = ("🤖 <b>AI Trading Bot v5 — Test</b>\n\n"
           "Conexiunea Telegram functioneaza!\n"
           "Vei primi:\n"
           "• 🚨 Miscari bruste de pret\n"
           "• ⚠️ Detectie manipulare\n"
           "• 🧠 Notificari dupa fiecare invatare\n"
           "• ⚡ Semnale AI cu conf. ridicata\n\n"
           "✅ Sistem v5 activ")
    ok, err = send_telegram(tg_id, msg)
    return jsonify({"ok": ok, "msg": err if not ok else "✅ Mesaj trimis!"})

@app.route("/api/telegram/broadcast", methods=["POST"])
@require_admin
def broadcast():
    """Trimite mesaj manual la toti utilizatorii"""
    data = request.json or {}
    msg  = data.get("message", "")
    if not msg: return jsonify({"ok": False, "msg": "Mesaj gol"}), 400
    ids  = get_all_telegram_ids()
    sent = 0
    for tid in ids:
        ok, _ = send_telegram(tid, msg)
        if ok: sent += 1
    return jsonify({"ok": True, "sent": sent, "total_ids": len(ids)})

# ── User Knowledge (invatare manuala) ──
@app.route("/api/knowledge/add", methods=["POST"])
@require_admin
def knowledge_add():
    """
    Adauga o sursa noua de cunostinte.
    Accepta: { type: 'text'|'url'|'pdf', content, title, market, ticker, tags }
    Pentru PDF: content = base64 encoded text extras
    """
    data    = request.json or {}
    stype   = data.get("type", "text").lower()
    content = data.get("content", "").strip()
    title   = data.get("title", "").strip()
    market  = data.get("market", "ALL").upper()
    ticker  = data.get("ticker", "").upper()
    tags    = data.get("tags", [])

    if not content:
        return jsonify({"ok": False, "msg": "Continut gol"}), 400

    # Daca e URL, descarca continutul
    if stype == "url":
        url = content
        content, err = fetch_url_content(url)
        if err or not content:
            return jsonify({"ok": False, "msg": f"Nu pot descarca URL-ul: {err}"}), 400
        if not title:
            # Extrage titlul din URL
            title = url.split("/")[-1][:60] or url[:60]
        uk_id = uk_add("url", content, title=title, source_ref=url,
                       market=market, ticker=ticker, tags=tags, added_by="web")
    else:
        uk_id = uk_add(stype, content, title=title, source_ref="",
                       market=market, ticker=ticker, tags=tags, added_by="web")

    # Proceseaza asincron
    threading.Thread(target=process_user_knowledge, args=(uk_id,), daemon=True).start()

    return jsonify({
        "ok":    True,
        "id":    uk_id,
        "msg":   f"✅ Adaugat! Botul proceseaza cunostinta #{uk_id} — va fi in KB in ~30 secunde.",
        "status": "pending"
    })


@app.route("/api/knowledge/restore_legacy", methods=["POST"])
@require_admin
def knowledge_restore_legacy():
    """
    Restaureaza/merge cunoasterea din baze vechi (JSON/SQLite).
    """
    data = request.json or {}

    def _resolve_path(user_path: str, fallback_paths: list[str]) -> str:
        if user_path:
            p = user_path.strip()
            if not os.path.isabs(p):
                p = os.path.join(BASE, p)
            if os.path.exists(p):
                return p
        for fp in fallback_paths:
            if os.path.exists(fp):
                return fp
        return ""

    kb_path = _resolve_path(
        data.get("kb_json_path", ""),
        [os.path.join(BASE, "data", "knowledge_base_permanent.json")]
    )
    learning_path = _resolve_path(data.get("learning_db_path", ""), [])
    bridge_path = _resolve_path(data.get("bridge_db_path", ""), [])

    result = {
        "kb_path": kb_path or None,
        "learning_db_path": learning_path or None,
        "bridge_db_path": bridge_path or None,
        "kb_merge": {},
        "learning_merge": {},
        "bridge_merge": {},
    }

    # 1) Merge KB JSON
    if kb_path:
        try:
            cur = load_kb()
            if os.path.exists(KB_FILE):
                pre_restore = os.path.join(
                    BASE, "backups", f"kb_pre_restore_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
                )
                shutil.copy2(KB_FILE, pre_restore)
                result["kb_backup"] = pre_restore
            with open(kb_path, encoding="utf-8") as f:
                legacy = json.load(f)
            result["kb_merge"] = _merge_kb_payload(cur, legacy if isinstance(legacy, dict) else {})
            save_kb(cur)
        except Exception as e:
            return jsonify({"ok": False, "msg": f"Eroare restore KB: {e}"}), 500

    # 2) Merge learning.db vechi (WebLearner)
    if _BRIDGE_AVAILABLE and learning_path:
        try:
            if os.path.abspath(learning_path) != os.path.abspath(getattr(_bridge, "LEARNING_DB", learning_path)):
                result["learning_merge"] = _bridge.merge_external_learning_db(learning_path)
            else:
                result["learning_merge"] = {"skip": "same_db"}
        except Exception as e:
            result["learning_merge"] = {"error": str(e)}

    # 3) Merge bridge.db vechi (alert history/performance)
    if _BRIDGE_AVAILABLE and bridge_path:
        try:
            if os.path.abspath(bridge_path) != os.path.abspath(getattr(_bridge, "BRIDGE_DB", bridge_path)):
                result["bridge_merge"] = _bridge.merge_external_bridge_db(bridge_path)
            else:
                result["bridge_merge"] = {"skip": "same_db"}
        except Exception as e:
            result["bridge_merge"] = {"error": str(e)}

    # 4) Reactivare auto-learning
    if _BRIDGE_AVAILABLE and data.get("enable_auto_learning", True):
        try:
            _bridge.scan_criteria.set("auto_adjust_enabled", True)
            result["auto_learning_enabled"] = True
        except Exception:
            result["auto_learning_enabled"] = False

    add_monitor_log("[Knowledge] Restore legacy executat", "learn")
    return jsonify({"ok": True, "msg": "Restore legacy finalizat", "result": result})

@app.route("/api/learning/digest")
@require_admin
def api_learning_digest():
    """Ultimele evenimente «ce a invatat» sistemul (cercetare + KB manual)."""
    try:
        lim = min(200, int(request.args.get("limit", 80)))
    except ValueError:
        lim = 80
    conn = get_db()
    rows = conn.execute(
        """SELECT id, ts, kind, title, summary, meta_json FROM learning_digest
           ORDER BY id DESC LIMIT ?""",
        (lim,),
    ).fetchall()
    out = []
    for r in rows:
        try:
            meta = json.loads(r["meta_json"] or "{}")
        except Exception:
            meta = {}
        out.append({
            "id":      r["id"],
            "ts":      r["ts"],
            "kind":    r["kind"],
            "title":   r["title"],
            "summary": r["summary"],
            "meta":    meta,
        })
    return jsonify({"ok": True, "items": out, "count": len(out)})

@app.route("/api/trade/principles")
@require_admin
def api_trade_principles():
    """Lista principiilor agregate (pentru UI / debug)."""
    try:
        from trade_principles import get_trade_principles_text, refresh_trade_principles
        if request.args.get("refresh") == "1":
            r = refresh_trade_principles()
        else:
            r = {}
        text = get_trade_principles_text(8000)
        lines = [ln for ln in (text or "").split("\n") if ln.strip()]
        return jsonify({
            "ok": True,
            "lines": lines,
            "count": len(lines),
            "refresh": r,
        })
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

@app.route("/api/knowledge/list")
@require_admin
def knowledge_list():
    status_filter = request.args.get("status", None)
    limit         = int(request.args.get("limit", 50))
    items = uk_list(limit=limit, status_filter=status_filter)
    # Statistici
    conn  = get_db()
    total     = conn.execute("SELECT COUNT(*) FROM user_knowledge").fetchone()[0]
    processed = conn.execute("SELECT COUNT(*) FROM user_knowledge WHERE status='processed'").fetchone()[0]
    pending   = conn.execute("SELECT COUNT(*) FROM user_knowledge WHERE status='pending'").fetchone()[0]
    errors    = conn.execute("SELECT COUNT(*) FROM user_knowledge WHERE status='error'").fetchone()[0]
    return jsonify({
        "items": items,
        "stats": {"total": total, "processed": processed, "pending": pending, "errors": errors}
    })

@app.route("/api/knowledge/delete/<int:uk_id>", methods=["DELETE"])
@require_admin
def knowledge_delete(uk_id):
    uk_delete(uk_id)
    # Sterge si din KB daca exista
    kb   = load_kb()
    slug = next((k for k in kb.get("strategies", {}) if k.startswith(f"user_{uk_id}_")), None)
    if slug:
        del kb["strategies"][slug]
        save_kb(kb)
    return jsonify({"ok": True, "msg": f"Cunostinta #{uk_id} stearsa"})

@app.route("/api/knowledge/reprocess/<int:uk_id>", methods=["POST"])
@require_admin
def knowledge_reprocess(uk_id):
    """Reproceseza o intrare (utila dupa erori)."""
    conn = get_db()
    conn.execute("UPDATE user_knowledge SET status='pending' WHERE id=?", (uk_id,))
    conn.commit()
    threading.Thread(target=process_user_knowledge, args=(uk_id,), daemon=True).start()
    return jsonify({"ok": True, "msg": f"Reprocesare pornita pentru #{uk_id}"})

@app.route("/api/knowledge/index")
@require_admin
def kb_index_api():
    """Returneaza indexul KB fragmentat (fara date complete)."""
    idx = load_kb_index()
    return jsonify({
        "total":     idx.get("total", 0),
        "markets":   idx.get("markets", {}),
        "index":     {k: {fk: fv for fk, fv in v.items() if fk != "file"}
                      for k, v in idx.get("index", {}).items()},
        "queue_len": len(idx.get("research_queue", [])),
        "done_count":len(idx.get("researched_topics", [])),
    })

@app.route("/api/knowledge/chunk/<slug>")
@require_admin
def kb_chunk_api(slug):
    """Incarca un chunk specific dupa slug — date complete."""
    chunk = load_kb_chunk(slug)
    if not chunk:
        return jsonify({"ok": False, "msg": "Chunk negasit"}), 404
    return jsonify({"ok": True, "chunk": chunk})

@app.route("/api/knowledge/search")
@require_admin
def kb_search_api():
    """Cauta in index (rapid, fara a citi chunk-uri)."""
    q      = request.args.get("q", "")
    market = request.args.get("market", "ALL")
    limit  = int(request.args.get("limit", 10))
    hits   = search_kb_index(query=q, market=market, limit=limit)
    return jsonify({"results": hits, "count": len(hits)})

@app.route("/api/knowledge/stats")
@require_admin
def knowledge_stats():
    conn = get_db()
    kb   = load_kb()
    total     = conn.execute("SELECT COUNT(*) FROM user_knowledge").fetchone()[0]
    processed = conn.execute("SELECT COUNT(*) FROM user_knowledge WHERE status='processed'").fetchone()[0]
    # Numara strategii din KB cu sursa 'user'
    user_in_kb = sum(1 for v in kb.get("strategies", {}).values() if v.get("source") == "user")
    by_type   = {}
    for row in conn.execute("SELECT source_type, COUNT(*) as c FROM user_knowledge GROUP BY source_type"):
        by_type[row["source_type"]] = row["c"]
    by_market = {}
    for row in conn.execute("SELECT market, COUNT(*) as c FROM user_knowledge GROUP BY market"):
        by_market[row["market"]] = row["c"]
    recent = conn.execute(
        "SELECT id, source_type, title, status, created_at FROM user_knowledge ORDER BY id DESC LIMIT 5"
    ).fetchall()
    return jsonify({
        "total": total, "processed": processed, "in_kb": user_in_kb,
        "by_type": by_type, "by_market": by_market,
        "recent": [dict(r) for r in recent]
    })

# ── Telegram Webhook / Polling pentru comenzi inbound ──
telegram_polling_thread = None
telegram_polling_active = False

def handle_telegram_command(chat_id, text, username=""):
    """Proceseaza comenzi inbound de la Telegram (server.py polling)."""
    text = text.strip()
    c = cfg()

    # ── Helper: doar adminul poate folosi comenzi sensibile ──────────────────
    admin_id = str(c.get("admin_user_id", "")).strip()
    is_admin = (not admin_id) or (str(chat_id) == admin_id)

    # /learn <text> — adauga cunostinta text direct
    if text.startswith("/learn "):
        content = text[7:].strip()
        if not content:
            send_telegram(chat_id, "❌ Folosire: /learn <informatia ta de trading>")
            return
        uk_id = uk_add("text", content, title=f"Telegram @{username}",
                       added_by="telegram")
        threading.Thread(target=process_user_knowledge, args=(uk_id,), daemon=True).start()
        send_telegram(chat_id,
            f"📚 <b>Cunostinta adaugata!</b>\n"
            f"ID: #{uk_id}\n"
            f"Botul o proceseaza si o adauga in KB.\n"
            f"Primesti confirmare in ~30 secunde.")
        return

    # /learnurl <url> — invata dintr-un link
    if text.startswith("/learnurl "):
        url = text[10:].strip()
        if not url.startswith("http"):
            send_telegram(chat_id, "❌ URL invalid. Exemplu: /learnurl https://...")
            return
        send_telegram(chat_id, f"🌐 Descarc {url[:60]}...")
        content, err = fetch_url_content(url)
        if err or not content:
            send_telegram(chat_id, f"❌ Nu pot descarca URL-ul: {err}")
            return
        uk_id = uk_add("url", content, title=url[:60], source_ref=url,
                       added_by="telegram")
        threading.Thread(target=process_user_knowledge, args=(uk_id,), daemon=True).start()
        send_telegram(chat_id,
            f"🌐 <b>URL adaugat!</b>\n"
            f"ID: #{uk_id}\n"
            f"Proceseaza {len(content)} caractere...\n"
            f"Primesti confirmare in ~30 secunde.")
        return

    # /myknowledge — lista ultimelor cunostinte adaugate
    if text == "/myknowledge":
        items = uk_list(limit=10)
        if not items:
            send_telegram(chat_id, "📚 Nu ai adaugat inca nicio cunostinta.\nFoloseste /learn <text> pentru a adauga.")
            return
        msg = "📚 <b>Ultimele tale cunostinte:</b>\n━━━━━━━━━━━━━━━━━━━━\n"
        for item in items[:8]:
            icon = {"processed": "✅", "pending": "⏳", "error": "❌"}.get(item["status"], "❓")
            title = (item.get("title") or f"#{item['id']}")[:40]
            msg  += f"{icon} #{item['id']} [{item['source_type'].upper()}] {title}\n"
        msg += f"\nTotal: {len(items)} cunostinte"
        send_telegram(chat_id, msg)
        return

    # /kbstats — statistici KB
    if text == "/kbstats":
        kb    = load_kb()
        conn  = get_db()
        total = conn.execute("SELECT COUNT(*) FROM user_knowledge").fetchone()[0]
        proc  = conn.execute("SELECT COUNT(*) FROM user_knowledge WHERE status='processed'").fetchone()[0]
        user_kb = sum(1 for v in kb.get("strategies",{}).values() if v.get("source")=="user")
        idx  = load_kb_index()
        frag = len(idx.get("index", {}))
        msg = (f"🧠 <b>Statistici KB</b>\n"
               f"━━━━━━━━━━━━━━━━━━━━\n"
               f"📊 Strategii totale: <b>{len(kb.get('strategies',{}))}</b>\n"
               f"🗂 Fragmente index: <b>{frag}</b>\n"
               f"👤 Adaugate de tine: <b>{user_kb}</b>\n"
               f"🤖 Invatate automat: <b>{len(kb.get('strategies',{})) - user_kb}</b>\n"
               f"📚 Surse tale: <b>{total}</b> ({proc} procesate)\n"
               f"🔍 Concepte totale: <b>{kb.get('total_concepts',0)}</b>")
        send_telegram(chat_id, msg)
        return

    # /dbstats — statistici baza de date SQLite
    if text == "/dbstats":
        try:
            conn = get_db()
            price_n  = conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]
            alert_n  = conn.execute("SELECT COUNT(*) FROM alerts").fetchone()[0]
            tickers  = conn.execute("SELECT COUNT(DISTINCT ticker) FROM price_history").fetchone()[0]
            uk_n     = conn.execute("SELECT COUNT(*) FROM user_knowledge").fetchone()[0]
            db_size  = round(os.path.getsize(DB_FILE) / 1024, 1) if os.path.exists(DB_FILE) else 0
            # screener.db
            sc_db = os.path.join(BASE, "data", "screener.db")
            sc_n  = 0
            if os.path.exists(sc_db):
                import sqlite3 as _s3
                with _s3.connect(sc_db) as sc:
                    sc_n = sc.execute("SELECT COUNT(*) FROM scan_results").fetchone()[0]
            send_telegram(chat_id,
                f"🗄 <b>Baza de Date SQLite</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"📈 Puncte pret: <b>{price_n:,}</b> ({tickers} tickers)\n"
                f"🚨 Alerte salvate: <b>{alert_n:,}</b>\n"
                f"📚 User knowledge: <b>{uk_n}</b>\n"
                f"🔍 Scan results: <b>{sc_n:,}</b>\n"
                f"💾 Marime DB: <b>{db_size} KB</b>")
        except Exception as e:
            send_telegram(chat_id, f"❌ Eroare DB: {e}")
        return

    # /analyze <TICKER> — analiza AI rapida cu KB
    if text.startswith("/analyze "):
        ticker = text[9:].strip().upper()
        if not ticker:
            send_telegram(chat_id, "❌ Folosire: /analyze AAPL")
            return
        send_telegram(chat_id, f"🤖 Analizez <b>{ticker}</b> cu AI + KB...")
        try:
            wl     = load_watchlist()
            stock  = next((s for s in wl.get("stocks",[]) if s["ticker"]==ticker), None)
            if not stock:
                stock = {"ticker": ticker, "type": "WATCH", "notes": "analiza rapida Telegram"}
            pd_data = get_price(ticker)
            manip   = detect_manipulation(ticker, pd_data.get("price", 0))
            result  = analyze_stock_with_ai(stock, pd_data, manip)
            if not result:
                send_telegram(chat_id, f"❌ AI indisponibil sau nu a raspuns pentru {ticker}")
                return
            dir_icon = {"LONG":"🟢","SHORT":"🔴","NEUTRAL":"⚪"}.get(result.get("direction",""),"⚪")
            urg_icon = {"HIGH":"🔥","MEDIUM":"⚡","LOW":"💤"}.get(result.get("urgency","LOW"),"")
            send_telegram(chat_id,
                f"📊 <b>ANALIZA {ticker}</b> {urg_icon}\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"💰 Pret: <b>${pd_data.get('price',0):.2f}</b> ({pd_data.get('change_pct',0):+.2f}%)\n"
                f"{dir_icon} Directie: <b>{result.get('direction','?')}</b>\n"
                f"🎯 Entry: <b>{result.get('entry','?')}</b>\n"
                f"🛑 Stop Loss: <b>{result.get('stop_loss','?')}</b>\n"
                f"✅ Target 1: <b>{result.get('target1','?')}</b>\n"
                f"💰 Target 2: <b>{result.get('target2','?')}</b>\n"
                f"⚖️ R:R: <b>{result.get('rr_ratio','?')}</b>\n"
                f"📈 Confidenta: <b>{result.get('confidence',0)}%</b>\n"
                f"📊 Pattern: {result.get('pattern','N/A')}\n"
                f"⚠️ Risc manip: {result.get('manipulation_risk',0)}%\n"
                f"💡 {result.get('rationale','')[:200]}")
        except Exception as e:
            send_telegram(chat_id, f"❌ Eroare analiza {ticker}: {e}")
        return

    # /predict <TICKER> — predictie multi-AI cu date din DB
    if text.startswith("/predict "):
        ticker = text[9:].strip().upper()
        if not ticker:
            send_telegram(chat_id, "❌ Folosire: /predict AAPL")
            return
        send_telegram(chat_id,
            f"🔮 Pornesc predictie multi-AI pentru <b>{ticker}</b>...\n"
            f"Aceasta poate dura 30-60 secunde.")
        def _do_predict():
            try:
                wl    = load_watchlist()
                stock = next((s for s in wl.get("stocks",[]) if s["ticker"]==ticker), None)
                if not stock:
                    stock = {"ticker": ticker, "type": "WATCH", "notes": "predict Telegram"}
                pd_data = get_price(ticker)
                manip   = detect_manipulation(ticker, pd_data.get("price", 0))
                result  = predict_with_all_ai(stock, pd_data, manip)
                c_res   = result.get("consensus", {})
                db_ctx  = result.get("db_context", {})
                if not result.get("ok"):
                    send_telegram(chat_id,
                        f"❌ Predictie {ticker} esuat: {result.get('error','AI indisponibil')}")
                    return
                dir_icon = {"LONG":"🟢","SHORT":"🔴","NEUTRAL":"⚪"}.get(c_res.get("direction",""),"⚪")
                agree    = c_res.get("agreement_score", 0)
                agree_bar = "█" * (agree//10) + "░" * (10 - agree//10)
                prov_list = ", ".join(c_res.get("providers_ok", []))
                msg = (
                    f"🔮 <b>PREDICTIE MULTI-AI — {ticker}</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━\n"
                    f"💰 Pret curent: <b>${pd_data.get('price',0):.2f}</b>\n"
                    f"{dir_icon} Directie: <b>{c_res.get('direction','?')}</b>\n"
                    f"🎯 Entry: <b>{c_res.get('entry') or '?'}</b>\n"
                    f"🛑 Stop Loss: <b>{c_res.get('stop_loss') or '?'}</b>\n"
                    f"✅ Target 1: <b>{c_res.get('target1') or '?'}</b>\n"
                    f"⚖️ R:R: <b>{c_res.get('rr_ratio','?')}</b>\n"
                    f"📈 Confidenta: <b>{c_res.get('confidence',0)}%</b>\n"
                    f"🤝 Acord AI: <b>{agree}%</b> [{agree_bar}]\n"
                    f"🤖 AI folositi: {prov_list}\n"
                    f"━━━━━━━━━━━━━━━━━━━━\n"
                    f"⏱ Predictii pret:\n"
                )
                if c_res.get("price_prediction_1h"):
                    msg += f"  • 1H:  ${float(c_res['price_prediction_1h']):.2f}\n"
                if c_res.get("price_prediction_4h"):
                    msg += f"  • 4H:  ${float(c_res['price_prediction_4h']):.2f}\n"
                if c_res.get("price_prediction_24h"):
                    msg += f"  • 24H: ${float(c_res['price_prediction_24h']):.2f}\n"
                msg += (
                    f"━━━━━━━━━━━━━━━━━━━━\n"
                    f"🗄 DB: {db_ctx.get('points',0)} pts | Trend: {db_ctx.get('trend','?')}\n"
                    f"📊 Pattern: {c_res.get('pattern','N/A')}\n"
                )
                if c_res.get("db_insight"):
                    msg += f"💡 {c_res['db_insight'][:180]}\n"
                elif c_res.get("rationale"):
                    msg += f"💡 {c_res['rationale'][:180]}\n"
                send_telegram(chat_id, msg)
            except Exception as e:
                send_telegram(chat_id, f"❌ Eroare predictie {ticker}: {e}")
        threading.Thread(target=_do_predict, daemon=True).start()
        return

    # /watchlist
    if text == "/watchlist":
        wl = load_watchlist()
        stocks = wl.get("stocks", [])
        if not stocks:
            send_telegram(chat_id, "📋 Watchlist gol.")
            return
        type_icons = {"LONG":"🟢","SHORT":"🔴","WATCH":"🔵","SCALP":"🟡","SWING":"🟣"}
        msg = "📋 <b>Watchlist activ:</b>\n━━━━━━━━━━━━━━━━━━━━\n"
        for s in stocks[:20]:
            icon  = type_icons.get(s.get("type",""),"⚪")
            price = s.get("last_price")
            pstr  = f" — ${price:.2f}" if price else ""
            msg  += f"{icon} <b>{s['ticker']}</b>{pstr} [{s.get('type','')}]\n"
        if len(stocks) > 20:
            msg += f"...si inca {len(stocks)-20} actiuni"
        send_telegram(chat_id, msg)
        return

    # /status
    if text == "/status":
        kb = load_kb()
        wl = load_watchlist()
        providers = get_active_providers()
        conn = get_db()
        pt_n = conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]
        msg = (f"✅ <b>AI Trading Bot v16 Online</b>\n"
               f"━━━━━━━━━━━━━━━━━━━━\n"
               f"📊 Watchlist: {len(wl.get('stocks',[]))} actiuni\n"
               f"🧠 KB: {kb.get('total_concepts',0)} concepte\n"
               f"🗄 DB: {pt_n:,} puncte pret acumulate\n"
               f"🤖 Monitor: {'✅ activ' if monitor_active else '⏸ standby'}\n"
               f"🔬 Research: {'✅ activ' if is_researching else '⏸ standby'}\n"
               f"🤖 AI activi: {', '.join(providers) if providers else 'niciunul'}\n"
               f"💡 Comenzi: /help")
        send_telegram(chat_id, msg)
        return

    # /help sau /start
    if text in ["/help", "/start"]:
        send_telegram(chat_id,
            "🤖 <b>AI Trading Bot v16 — Comenzi</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "📊 <b>Analiza AI:</b>\n"
            "/analyze &lt;TICKER&gt; — analiza rapida cu KB\n"
            "/predict &lt;TICKER&gt; — predictie multi-AI cu DB history\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "📚 <b>Invatare manuala:</b>\n"
            "/learn &lt;text&gt; — adauga nota/strategie\n"
            "/learnurl &lt;url&gt; — invata dintr-un link web\n"
            "/myknowledge — ultima cunostintele adaugate\n"
            "/kbstats — statistici KB complet\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "📋 <b>Monitoring:</b>\n"
            "/status — status bot + AI activi\n"
            "/watchlist — actiunile monitorizate\n"
            "/dbstats — statistici baza de date")
        return

    # Mesaj text simplu (nu comanda) — sugereaza /learn
    if not text.startswith("/") and len(text) > 20:
        send_telegram(chat_id,
            f"💡 Vrei sa adaugi aceasta informatie in KB?\n"
            f"Trimite: <code>/learn {text[:100]}</code>")
        return

    # Comanda necunoscuta
    if text.startswith("/"):
        send_telegram(chat_id,
            f"❓ Comanda necunoscuta: <code>{text[:30]}</code>\n"
            f"Trimite /help pentru lista completa.")

def telegram_polling_worker():
    """Thread care face long-polling la Telegram pentru comenzi inbound."""
    global telegram_polling_active
    offset = 0
    add_monitor_log("Telegram polling pornit — ascult comenzi inbound", "info")

    while True:
        try:
            c     = cfg()
            token = c.get("telegram_bot_token", "")
            if not token:
                time.sleep(30)
                continue

            r = requests.get(
                f"https://api.telegram.org/bot{token}/getUpdates",
                params={"offset": offset, "timeout": 20, "allowed_updates": ["message"]},
                timeout=25)

            if r.status_code != 200:
                time.sleep(10)
                continue

            updates = r.json().get("result", [])
            for upd in updates:
                offset   = upd["update_id"] + 1
                msg      = upd.get("message", {})
                text     = msg.get("text", "")
                chat     = msg.get("chat", {})
                chat_id  = str(chat.get("id", ""))
                username = chat.get("username", chat.get("first_name", ""))

                if not text or not chat_id:
                    continue

                add_monitor_log(
                    f"Telegram msg de la @{username} ({chat_id}): {text[:50]}", "info"
                )
                # Toate mesajele (comenzi si text liber) procesate de handler
                threading.Thread(
                    target=handle_telegram_command,
                    args=(chat_id, text, username),
                    daemon=True
                ).start()

        except requests.exceptions.Timeout:
            pass  # Long-polling normal timeout — relua imediat
        except Exception as e:
            add_monitor_log(f"Telegram polling eroare: {e}", "error")
            time.sleep(15)

def start_telegram_polling():
    global telegram_polling_thread
    if telegram_polling_thread is None or not telegram_polling_thread.is_alive():
        telegram_polling_thread = threading.Thread(
            target=telegram_polling_worker, daemon=True)
        telegram_polling_thread.start()

# ── Research ──
@app.route("/api/research/status")
@require_admin
def research_status():
    kb  = load_kb()
    log = load_log()

    # Statistici despre ce AI-uri au contribuit
    strategies = kb.get("strategies", {})
    ai_contrib = {}
    for s in strategies.values():
        for prov in s.get("ai_sources", []):
            ai_contrib[prov] = ai_contrib.get(prov, 0) + 1

    c = cfg()
    ai_available = {
        "anthropic": bool(c.get("anthropic_key")),
        "openai":    bool(c.get("openai_key")),
        "deepseek":  bool(c.get("deepseek_key")),
    }

    return jsonify({
        "is_researching":    is_researching,
        "total_concepts":    kb.get("total_concepts", 0),
        "patterns_learned":  len(kb.get("patterns", {})),
        "strategies_learned":len(kb.get("strategies", {})),
        "indicators_learned":len(kb.get("indicators", {})),
        "queue_length":      len(kb.get("research_queue", [])),
        "researched_count":  len(kb.get("researched_topics", [])),
        "markets_covered":   list(kb.get("markets", {}).keys()),
        "last_updated":      kb.get("last_updated", ""),
        "recent_log":        log.get("entries", [])[:20],        "correlations":      kb.get("correlations", [])[:10],
        "ai_contributions":  ai_contrib,
        "ai_available":      ai_available,
        "kb_file_exists":    os.path.exists(KB_FILE),
        "kb_path":           KB_FILE,
        "kb_size_kb":        round(os.path.getsize(KB_FILE)/1024, 1) if os.path.exists(KB_FILE) else 0,
        "backups":           sorted([f for f in os.listdir(os.path.join(BASE,"backups"))
                                     if f.startswith("kb_") and f.endswith(".json")])[-5:]
                             if os.path.exists(os.path.join(BASE,"backups")) else [],
    })

@app.route("/api/research/trigger", methods=["POST"])
@require_admin
def trigger_research():
    data  = request.json or {}
    topic = data.get("topic", "")
    mkt   = data.get("market", "ALL")
    if not topic: return jsonify({"ok": False, "msg": "topic lipsa"}), 400
    kb = load_kb()
    kb["research_queue"].insert(0, {"topic": topic, "market": mkt, "priority": 0})
    save_kb(kb)
    append_log({"type": "manual", "msg": f"Topic manual: {topic}", "market": mkt})
    return jsonify({"ok": True, "msg": f"Topic '{topic}' adaugat in coada!"})

@app.route("/api/research/kb")
@require_admin
def get_kb_api():
    kb = load_kb()
    try:
        lim = min(80, max(12, int(request.args.get("limit", "40"))))
    except ValueError:
        lim = 40
    strat_vals = list(kb.get("strategies", {}).values())
    strategies_out = [
        {"topic": v["topic"], "market": v["market"],
         "summary": v["data"].get("summary", "") if v.get("data") else "",
         "ai_sources": v.get("ai_sources", []),
         "learned_at": v.get("learned_at", "")}
        for v in strat_vals[-lim:]
    ]
    return jsonify({
        "markets": {k: {"name": v["name"],
                        "concepts_count": len(v.get("concepts", [])),
                        "last_researched": v.get("last_researched"),
                        "signals": v.get("signals", [])[:3]}
                    for k, v in kb.get("markets", {}).items()},
        "patterns":   list(kb.get("patterns", {}).keys()),
        "strategies": strategies_out,
        "strategies_count": len(strat_vals),
        "indicators": list(kb.get("indicators", {}).keys()),
        "correlations": kb.get("correlations", []),
        "queue":      kb.get("research_queue", [])[:10],
        "total":      kb.get("total_concepts", 0),
    })

@app.route("/api/research/market/<market>")
@require_admin
def market_knowledge(market):
    kb   = load_kb()
    data = kb.get("markets", {}).get(market.upper(), {})
    strats = {k: v for k, v in kb.get("strategies", {}).items()
              if v.get("market") == market.upper() or v.get("market") == "ALL"}
    return jsonify({
        "market":    market.upper(),
        "concepts":  data.get("concepts", []),
        "signals":   data.get("signals", [])[:5],
        "strategies":[{
            "topic":        v["topic"],
            "summary":      v["data"].get("summary","") if v.get("data") else "",
            "key_concepts": v["data"].get("key_concepts",[]) if v.get("data") else [],
            "entry_rules":  v["data"].get("entry_rules",[]) if v.get("data") else [],
            "manipulation_signs": v["data"].get("manipulation_signs",[]) if v.get("data") else [],
            "pro_tips":     v["data"].get("pro_tips",[]) if v.get("data") else [],
        } for v in list(strats.values())[-8:]],
        "last_researched": data.get("last_researched"),
    })

# ── Signals ──
@app.route("/api/signal/<market>")
@require_admin
def get_signal(market):
    sig = generate_signal_for_market(market.upper())
    if not sig:
        kb       = load_kb()
        mkt_data = kb.get("markets", {}).get(market.upper(), {})
        sigs     = mkt_data.get("signals", [])
        if sigs: return jsonify(sigs[0])
        return jsonify({"error": "Nu exista date suficiente. Asteapta cercetarea."}), 404
    return jsonify(sig)

# ── Prices ──
# Nota: /api/price/<ticker> cu @require_admin este definit mai sus (linia ~4988)
# Aceasta ruta fara auth este eliminata pentru a evita conflictul Flask
# si gaura de securitate (expunere pret fara token)

# Label-uri human-readable pentru UI
TICKER_LABELS = {
    "GOLD":      "Gold (XAU/USD)",
    "XAUUSD":    "Gold (XAU/USD)",
    "US30":      "Dow Jones (US30)",
    "NASDAQ":    "Nasdaq-100 (NQ)",
    "NQ":        "Nasdaq-100 (NQ)",
    "SP500":     "S&P 500 (ES)",
    "BTCUSD":    "Bitcoin (BTC/USD)",
    "BTC":       "Bitcoin (BTC/USD)",
    "ETHUSD":    "Ethereum (ETH/USD)",
    "EURUSD":    "EUR/USD",
    "GBPUSD":    "GBP/USD",
    "CRUDE_OIL": "Crude Oil (WTI)",
    "OIL":       "Crude Oil (WTI)",
    "SILVER":    "Silver (XAG/USD)",
}

@app.route("/api/prices")
def prices():
    syms = request.args.get("s", "GOLD,US30,NASDAQ,SP500,BTCUSD,EURUSD").split(",")
    result = {}
    for s in syms:
        su = s.upper()
        data = get_price(su)
        data["label"]  = TICKER_LABELS.get(su, su)
        data["yf_sym"] = SYMBOL_MAP.get(su, su)   # simbolul real folosit la fetch
        result[su] = data
    return jsonify(result)

# ── Monitor ──
@app.route("/api/monitor/status")
@require_admin
def monitor_status():
    kb         = load_kb()
    wl         = load_watchlist()
    alerts_d   = load_alerts()
    today      = datetime.now().strftime("%Y-%m-%d")
    return jsonify({
        "monitor_active":   monitor_active,
        "stocks_count":     len(wl.get("stocks", [])),
        "alerts_today":     len([a for a in alerts_d.get("alerts", []) if today in a.get("time","")]),
        "total_alerts":     len(alerts_d.get("alerts", [])),
        "is_researching":   is_researching,
        "kb_total":         kb.get("total_concepts", 0),
        "kb_strategies":    len(kb.get("strategies", {})),
        "recent_log":       get_monitor_log(25),
    })

# ── Chat ──
@app.route("/api/chat", methods=["POST"])
@require_admin
def chat():
    data     = request.json or {}
    messages = data.get("messages", [])
    kb_ctx = get_kb_context("GENERAL")
    try:
        from trade_principles import get_trade_principles_text
        _tpc = get_trade_principles_text(2000)
        if _tpc:
            kb_ctx = (kb_ctx or "") + "\n\nPRINCIPII ACUMULATE (respecta la recomandari):\n" + _tpc
    except Exception:
        pass
    system = f"""Esti AI Trading Bot v5 — expert pe toate pietele cu auto-invatare continua.
Raspunzi MEREU in romana. Esti concis, direct si practic.
Piete: NASDAQ, US30, GOLD, Forex, Crypto, Crude Oil.
Cunosti: pattern-uri tehnice, indicatori (RSI, MACD, Bollinger, VWAP, Fibonacci, ATR, EMA, Ichimoku),
strategii (Price Action, SMC/ICT, Scalping, Swing, ORB, Wyckoff, Elliott Wave, Order Flow).
Detectezi manipulare: pump&dump, spike-uri artificiale, miscari V, pre-news moves.
Cand generezi semnale: directie, entry, SL, T1, T2, R:R, pattern, rationale.{kb_ctx}"""

    providers = get_active_providers()
    if not providers:
        return jsonify({"error": "Niciun AI activ configurat"}), 400

    reply, err = call_ai(messages[-20:], system=system, max_tokens=1500)
    if err or not reply:
        return jsonify({"error": err or "Eroare AI"}), 500
    used = providers[0]
    return jsonify({"reply": reply, "provider": used, "active_providers": providers})

@app.route("/api/premarket/status")
@require_admin
def premarket_status():
    """Status pre-market: ce piete urmeaza, cand se deschid, ce fisier e incarcat"""
    now_utc = datetime.utcnow()
    markets_info = []
    seen_labels  = set()
    for mkey, sched in MARKET_SCHEDULES.items():
        label = sched.get("label", mkey)
        if label in seen_labels: continue
        seen_labels.add(label)
        mins = minutes_to_market_open(mkey)
        is_open = is_market_open(mkey)
        markets_info.append({
            "market": label,
            "key":    mkey,
            "open_utc": sched["open"],
            "close_utc": sched["close"],
            "is_open": is_open,
            "mins_to_open": mins,
            "premarket_soon": mins is not None and 0 < mins <= PREMARKET_MINUTES,
        })
    # Verifica daca fisierul de import exista
    import_exists = os.path.exists(IMPORT_WATCHLIST_FILE)
    import_count  = 0
    if import_exists:
        try:
            with open(IMPORT_WATCHLIST_FILE) as f: raw = json.load(f)
            items = raw if isinstance(raw, list) else raw.get("stocks", raw.get("watchlist", []))
            import_count = len(items)
        except Exception: pass
    return jsonify({
        "markets": markets_info,
        "import_file": IMPORT_WATCHLIST_FILE,
        "import_exists": import_exists,
        "import_count":  import_count,
        "premarket_minutes": PREMARKET_MINUTES,
        "now_utc": now_utc.strftime("%H:%M UTC"),
        "day_of_week": ["Lun","Mar","Mie","Joi","Vin","Sam","Dum"][now_utc.weekday()],
    })

@app.route("/api/premarket/trigger", methods=["POST"])
@require_admin
def trigger_premarket():
    """Declanseaza manual analiza pre-market pentru toate tickerele active"""
    def run():
        import_stocks = load_import_watchlist()
        if import_stocks:
            added = merge_into_watchlist(import_stocks)
            add_monitor_log(f"MANUAL PreMarket: {len(import_stocks)} din JSON, {added} noi", "info")
        wl      = load_watchlist()
        stocks  = [s for s in wl.get("stocks",[]) if s.get("active",True) and s.get("telegram_id","").strip()]
        add_monitor_log(f"MANUAL PreMarket: analizeaza {len(stocks)} tickere...", "study")
        for stock in stocks:
            analysis = premarket_analysis_for_stock(stock)
            if analysis:
                send_premarket_telegram(stock, analysis)
            time.sleep(2)
        add_monitor_log("MANUAL PreMarket: gata!", "learn")
    threading.Thread(target=run, daemon=True).start()
    return jsonify({"ok": True, "msg": "Pre-market analysis pornita! Vei primi briefingurile pe Telegram."})

@app.route("/api/status")
@require_admin
def status():
    c  = cfg(); kb = load_kb(); wl = load_watchlist()
    conn = get_db()
    try:
        price_pts = conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]
        alert_cnt = conn.execute("SELECT COUNT(*) FROM alerts").fetchone()[0]
    except Exception:
        price_pts = 0; alert_cnt = 0
    return jsonify({
        "status":          "online",
        "version":         "16.0.0",
        "time":            datetime.now().isoformat(),
        "active_ai":       c.get("active_ai", ["anthropic"]),
        "active_providers": get_active_providers(),
        "providers":       {k.replace("_key",""):bool(v) for k,v in c.items() if k.endswith("_key")},
        "telegram":        bool(c.get("telegram_bot_token")),
        "notify_research": c.get("notify_research", True),
        "watchlist_count": len(wl.get("stocks", [])),
        "active_monitors": len([s for s in wl.get("stocks",[]) if s.get("active", True)]),
        "kb_total":        kb.get("total_concepts", 0),
        "kb_strategies":   len(kb.get("strategies", {})),
        "monitor_active":  monitor_active,
        "is_researching":  is_researching,
        "alert_count":     alert_cnt,
        "manipulation_count": conn.execute(
            "SELECT COUNT(*) FROM alerts WHERE type='MANIPULATION'"
        ).fetchone()[0] if True else 0,
        "markets_open":    sum(1 for s in wl.get("stocks",[])
                               if is_market_open(get_market_for_ticker(s))),
        "db_path":         DB_FILE,
        "db_exists":       os.path.exists(DB_FILE),
        "db_price_points": price_pts,
    })


@app.route("/api/mobile/bootstrap")
@require_admin
def mobile_bootstrap():
    """Payload agregat pentru mobile UI (incarcare rapida)."""
    c = cfg()
    wl = _load_user_watchlist(_wl_owner_username())
    stocks = wl.get("stocks", [])
    alerts = get_recent_alerts(limit=15)
    kb = load_kb()
    providers = {}
    if _DP_AVAILABLE:
        try:
            pm = get_provider_manager(c)
            providers = pm.get_status() if pm else {}
        except Exception:
            providers = {}
    return jsonify({
        "ok": True,
        "status": {
            "markets_open": sum(1 for s in stocks if is_market_open(get_market_for_ticker(s))),
            "alert_count": len(alerts),
            "watchlist_count": len(stocks),
            "active_monitors": len([s for s in stocks if s.get("active", True)]),
            "manipulation_count": len([a for a in alerts if (a.get("alert_type") or a.get("type")) == "MANIPULATION"]),
            "kb_total": kb.get("total_concepts", 0),
            "monitor_active": monitor_active,
        },
        "watchlist_preview": stocks[:20],
        "alerts_preview": alerts[:10],
        "providers": providers,
        "updated_at": datetime.now().isoformat(),
    })

@app.route("/api/db/stats")
@require_admin
def db_stats():
    """Statistici despre baza de date SQLite."""
    try:
        conn = get_db()
        price_count = conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]
        alerts_count = conn.execute("SELECT COUNT(*) FROM alerts").fetchone()[0]
        log_count = conn.execute("SELECT COUNT(*) FROM monitor_log").fetchone()[0]
        sessions_count = conn.execute("SELECT COUNT(*) FROM notified_sessions").fetchone()[0]
        cooldowns_count = conn.execute("SELECT COUNT(*) FROM alert_cooldowns").fetchone()[0]
        tickers_tracked = conn.execute(
            "SELECT COUNT(DISTINCT ticker) FROM price_history").fetchone()[0]
        db_size_kb = round(os.path.getsize(DB_FILE) / 1024, 1) if os.path.exists(DB_FILE) else 0
        # Cel mai vechi si cel mai nou punct de pret
        oldest = conn.execute("SELECT MIN(ts) FROM price_history").fetchone()[0]
        newest = conn.execute("SELECT MAX(ts) FROM price_history").fetchone()[0]
        return jsonify({
            "ok": True,
            "db_file": DB_FILE,
            "db_size_kb": db_size_kb,
            "tables": {
                "price_history":    {"rows": price_count, "tickers": tickers_tracked,
                                     "oldest": datetime.fromtimestamp(oldest).isoformat() if oldest else None,
                                     "newest": datetime.fromtimestamp(newest).isoformat() if newest else None},
                "alerts":           {"rows": alerts_count},
                "monitor_log":      {"rows": log_count},
                "notified_sessions":{"rows": sessions_count},
                "alert_cooldowns":  {"rows": cooldowns_count},
            }
        })
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

@app.route("/api/db/price_history/<ticker>")
@require_admin
def price_history_api(ticker):
    """Returneaza istoricul de preturi pentru un ticker (max 200 puncte)."""
    pts = get_price_points(ticker.upper(), 200)
    return jsonify({
        "ticker": ticker.upper(),
        "count":  len(pts),
        "points": pts
    })

# ─────────────────────────────────────────────────────────────
#  SYNC STATE — per-user UI state (trailing positions, scanner)
# ─────────────────────────────────────────────────────────────

@app.route("/api/user/state/<state_key>", methods=["GET"])
@require_admin
def user_state_get(state_key):
    """Citeste starea UI a utilizatorului curent (ex: scanner_criteria, active_tab)."""
    username = _wl_owner_username()
    init_web_auth_db()
    try:
        with sqlite3.connect(AUTH_DB) as conn:
            row = conn.execute(
                "SELECT state_json, updated_at FROM user_ui_state WHERE username=? AND state_key=?",
                (username, state_key)
            ).fetchone()
            if row:
                return jsonify({"ok": True, "data": json.loads(row[0]), "updated_at": row[1]})
            return jsonify({"ok": True, "data": None})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

@app.route("/api/user/state/<state_key>", methods=["POST"])
@require_admin
def user_state_set(state_key):
    """Salveaza starea UI a utilizatorului curent."""
    username = _wl_owner_username()
    init_web_auth_db()
    try:
        payload = request.get_json(force=True) or {}
        state_json = json.dumps(payload)
        with sqlite3.connect(AUTH_DB) as conn:
            conn.execute(
                """INSERT INTO user_ui_state(username, state_key, state_json, updated_at)
                   VALUES(?,?,?,?)
                   ON CONFLICT(username, state_key) DO UPDATE SET
                     state_json=excluded.state_json,
                     updated_at=excluded.updated_at""",
                (username, state_key, state_json, time.time())
            )
            conn.commit()
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

@app.route("/api/user/trailing/positions", methods=["GET"])
@require_admin
def trailing_positions_get():
    """Returneaza pozitiile trailing active ale utilizatorului curent."""
    username = _wl_owner_username()
    init_web_auth_db()
    try:
        with sqlite3.connect(AUTH_DB) as conn:
            rows = conn.execute(
                "SELECT ticker, pos_json, opened_at, updated_at FROM user_trailing_positions WHERE username=?",
                (username,)
            ).fetchall()
            positions = {}
            for r in rows:
                try:
                    pos = json.loads(r[1])
                    pos["_opened_at"] = r[2]
                    pos["_updated_at"] = r[3]
                    positions[r[0]] = pos
                except Exception:
                    pass
        return jsonify({"ok": True, "positions": positions, "count": len(positions)})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

@app.route("/api/user/trailing/positions/<ticker>", methods=["POST"])
@require_admin
def trailing_position_save(ticker):
    """Salveaza sau actualizeaza o pozitie trailing."""
    username = _wl_owner_username()
    ticker = ticker.upper()
    init_web_auth_db()
    try:
        payload = request.get_json(force=True) or {}
        # Excludem campurile non-serializabile (timere, etc.)
        safe = {k: v for k, v in payload.items()
                if k not in ("_simTimer", "_aiTimer", "priceHistory", "slHistory", "labels")
                and not callable(v)}
        # Pastram ultimele 50 puncte daca exista
        if "priceHistory" in payload:
            safe["priceHistory"] = payload["priceHistory"][-50:]
        if "slHistory" in payload:
            safe["slHistory"] = payload["slHistory"][-50:]
        if "labels" in payload:
            safe["labels"] = payload["labels"][-50:]

        pos_json = json.dumps(safe, default=str)
        now = time.time()
        with sqlite3.connect(AUTH_DB) as conn:
            conn.execute(
                """INSERT INTO user_trailing_positions(username, ticker, pos_json, opened_at, updated_at)
                   VALUES(?,?,?,?,?)
                   ON CONFLICT(username, ticker) DO UPDATE SET
                     pos_json=excluded.pos_json,
                     updated_at=excluded.updated_at""",
                (username, ticker, pos_json, now, now)
            )
            conn.commit()
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

@app.route("/api/user/trailing/positions/<ticker>", methods=["DELETE"])
@require_admin
def trailing_position_delete(ticker):
    """Sterge o pozitie trailing (dupa inchidere) si salveaza in istoric."""
    username = _wl_owner_username()
    ticker = ticker.upper()
    init_web_auth_db()
    try:
        payload = request.get_json(force=True) or {}
        with sqlite3.connect(AUTH_DB) as conn:
            # Salveaza in istoric
            conn.execute(
                """INSERT INTO user_trailing_history(username, ticker, entry, exit_price, shares, pnl, duration, reason, closed_at)
                   VALUES(?,?,?,?,?,?,?,?,?)""",
                (username, ticker,
                 payload.get("entry"), payload.get("exit_price"),
                 payload.get("shares"), payload.get("pnl"),
                 payload.get("duration"), payload.get("reason"),
                 time.time())
            )
            conn.execute(
                "DELETE FROM user_trailing_positions WHERE username=? AND ticker=?",
                (username, ticker)
            )
            conn.commit()
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

@app.route("/api/user/trailing/history", methods=["GET"])
@require_admin
def trailing_history_get():
    """Returneaza istoricul pozitiilor inchise (max 100)."""
    username = _wl_owner_username()
    init_web_auth_db()
    try:
        with sqlite3.connect(AUTH_DB) as conn:
            rows = conn.execute(
                """SELECT ticker, entry, exit_price, shares, pnl, duration, reason, closed_at
                   FROM user_trailing_history WHERE username=?
                   ORDER BY closed_at DESC LIMIT 100""",
                (username,)
            ).fetchall()
            history = [
                {"ticker": r[0], "entry": r[1], "exit": r[2], "shares": r[3],
                 "pnl": r[4], "duration": r[5], "reason": r[6], "time": r[7]}
                for r in rows
            ]
        return jsonify({"ok": True, "history": history})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

@app.route("/api/user/trailing/restore_from_tz", methods=["POST"])
@app.route("/api/user/trailing/restore_from_alpaca", methods=["POST"])
@require_admin
def trailing_restore_from_alpaca():
    """Reconstruiește pozițiile deschise din istoricul Alpaca Orders DB."""
    username = _wl_owner_username()
    init_web_auth_db()
    try:
        from alpaca_executor import get_executor as _alpaca_exec
        exc = _alpaca_exec()
        positions = exc.restore_positions_from_db() if exc else []
        # Complementar: cauta si in DB local alpaca_orders
        alpaca_db = os.path.join(BASE, "data", "alpaca_orders.db")
        open_candidates = {}
        if os.path.exists(alpaca_db):
            with sqlite3.connect(alpaca_db) as aconn:
                rows = aconn.execute(
                    """SELECT symbol, side, quantity, limit_price, filled_price,
                              stop_loss, take_profit, created_at, client_order_id
                       FROM alpaca_orders
                       WHERE status='filled' AND side='sell'
                       ORDER BY created_at DESC LIMIT 200"""
                ).fetchall()
            for r in rows:
                symbol, side, qty, lim_px, fill_px, sl, tp, ts, cid = r
                symbol = symbol.upper()
                if symbol not in open_candidates:
                    open_candidates[symbol] = {
                        "ticker":   symbol,
                        "entry":    fill_px or lim_px or 0,
                        "shares":   qty or 0,
                        "broker":   "alpaca",
                        "orderId":  cid,
                        "openTime": ts,
                        "stop_loss": sl or 0,
                        "trail":    2.0,
                        "active":   True, "paused": False,
                        "note":     f"Restaurat din Alpaca @ {ts}",
                        "_restored": True,
                    }

        restored = positions or list(open_candidates.values())
        return jsonify({"ok": True, "restored": restored, "count": len(restored)})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

# ─────────────────────────────────────────────────────────────
#  START — functie exportata pentru main.py (unified launcher)
# ─────────────────────────────────────────────────────────────
def run_server(port: int = None):
    """
    Initializeaza si porneste Flask Monitor Server.
    Apelat din main.py intr-un thread separat SAU direct ca script.
    """
    init_db()
    init_web_auth_db()
    db_migrate_from_json()
    _load_monitor_log_cache()

    c     = cfg()
    _port = port or c.get("port", 5000)
    kb    = load_kb()

    try:
        conn = get_db()
        ph_count = conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]
        al_count = conn.execute("SELECT COUNT(*) FROM alerts").fetchone()[0]
        lg_count = conn.execute("SELECT COUNT(*) FROM monitor_log").fetchone()[0]
        db_kb    = round(os.path.getsize(DB_FILE)/1024, 1) if os.path.exists(DB_FILE) else 0
    except Exception:
        ph_count = al_count = lg_count = db_kb = 0

    print("=" * 60)
    print("  Monitor Server v7 (preturi reale yfinance)")
    print("=" * 60)
    print(f"  URL:         http://localhost:{_port}")
    print(f"  DB:          {DB_FILE} ({db_kb} KB)")
    print(f"  Price pts:   {ph_count} | Alerte: {al_count} | Log: {lg_count}")
    print(f"  KB concepts: {kb.get('total_concepts', 0)}")
    print(f"  Watchlist:   {len(load_watchlist().get('stocks', []))} actiuni")
    yf_status = "✅ yfinance" if _YF_AVAILABLE else "⚠️  yfinance lipsa"
    print(f"  Preturi:     {yf_status} (date reale)")

    has_ai = bool(get_active_providers())
    has_tg = bool(c.get("telegram_bot_token"))
    if has_ai:
        start_monitor()
        start_research()
        start_premarket()

    # Principii trade: refresh la pornire + la fiecare ~45 min (agregare din KB)
    def _principles_loop():
        import time as _tp_time
        while True:
            try:
                from trade_principles import refresh_trade_principles
                r = refresh_trade_principles()
                logger.info(
                    "[Principles] actualizate: %s linii (eroare=%s)",
                    r.get("lines", 0), r.get("error"),
                )
            except Exception as _e:
                logger.debug("[Principles] loop: %s", _e)
            _tp_time.sleep(2700)  # ~45 min

    threading.Thread(target=_principles_loop, daemon=True, name="PrinciplesRefresh").start()

    # ── Notificare Telegram: link acces mobil la pornire ─────────────────────
    def _send_startup_mobile_link():
        """Trimite link-ul de acces mobil pe Telegram dupa ce serverul e gata."""
        time.sleep(5)  # asteapta serverul sa fie complet pornit
        try:
            _c = cfg()
            tg_id   = str(_c.get("notification_tg_id", "")).strip()
            ext_url = str(_c.get("external_url", "")).strip().rstrip("/")
            token   = str(_c.get("telegram_bot_token", "")).strip()
            if not tg_id or not token:
                return
            local_url  = f"http://localhost:{_port}/mobile"
            mobile_url = f"{ext_url}/mobile" if ext_url else local_url
            msg = (
                f"🚀 <b>Trading Bot Pornit</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━\n"
                f"📱 <b>Acces Mobil:</b>\n"
                f"<code>{mobile_url}</code>\n"
            )
            if ext_url:
                msg += f"🌐 <b>Interfata Web:</b>\n<code>{ext_url}</code>\n"
            msg += f"⏰ {datetime.now().strftime('%d.%m.%Y %H:%M:%S')}"
            send_telegram(tg_id, msg)
            logger.info(f"[Startup] Link mobil trimis pe Telegram → {tg_id}")
        except Exception as _e:
            logger.warning(f"[Startup] send_startup_mobile_link: {_e}")

    threading.Thread(target=_send_startup_mobile_link, daemon=True, name="StartupNotify").start()

    # IMPORTANT: Telegram polling NU se porneste din server.py in unified mode
    # Il porneste trading.py (python-telegram-bot) — a porni ambele = conflict 409
    if has_tg:
        print("  Telegram:    ✅ configurat (polling gestionat de trading.py)")

    # ── v14: aplica patch-uri + porneste Waitress ─────────────────────────────
    if _PATCH_OK:
        try:
            _scanner = _apply_server_patch(
                app,
                require_admin=require_admin if "require_admin" in globals() else None,
                send_telegram=send_telegram if "send_telegram" in globals() else None,
            )
            if _scanner:
                _scanner.start()
            print("  Patch:       ✅ error handlers + screener routes active")
        except Exception as _pe:
            print(f"  Patch:       ⚠️  {_pe}")

    print("=" * 60)
    try:
        from waitress import serve
        print(f"  Server:      ✅ Waitress WSGI (threads=8, port={_port})")
        serve(app, host="0.0.0.0", port=_port, threads=8,
              connection_limit=1000, channel_timeout=120)
    except ImportError:
        print("  Server:      ⚠️  Flask dev (instaleaza: pip install waitress)")
        app.run(host="0.0.0.0", port=_port, debug=False, threaded=True, use_reloader=False)


# ─────────────────────────────────────────────────────────────────────────────
#  API SERVICES TOGGLE — Enable/disable providers
# ─────────────────────────────────────────────────────────────────────────────

@app.route("/api/services/status")
@require_admin
def services_status():
    """Returneaza statusul si starea enabled/disabled a fiecarui serviciu."""
    c = cfg()
    enabled = c.get("services_enabled", {})
    services = {
        "finnhub":    {"key": bool(c.get("finnhub_key")),    "enabled": enabled.get("finnhub",    True),  "limit": "60 req/min",  "type": "data"},
        "fmp":        {"key": bool(c.get("fmp_key")),        "enabled": enabled.get("fmp",        True),  "limit": "250 req/zi",  "type": "data"},
        "twelvedata": {"key": bool(c.get("twelvedata_key")), "enabled": enabled.get("twelvedata", True),  "limit": "800 req/zi",  "type": "data"},
        "polygon":    {"key": bool(c.get("polygon_key")),    "enabled": enabled.get("polygon",    False), "limit": "5 req/min",   "type": "data"},
        "openai":     {"key": bool(c.get("openai_key")),     "enabled": enabled.get("openai",     True),  "limit": "token-based", "type": "ai"},
        "anthropic":  {"key": bool(c.get("anthropic_key")),  "enabled": enabled.get("anthropic",  True),  "limit": "token-based", "type": "ai"},
        "deepseek":   {"key": bool(c.get("deepseek_key")),   "enabled": enabled.get("deepseek",   True),  "limit": "token-based", "type": "ai"},
        "ollama":     {"key": bool(c.get("ollama_url")),     "enabled": enabled.get("ollama",     True),  "limit": "local",       "type": "ai"},
        "telegram":   {"key": bool(c.get("telegram_bot_token")), "enabled": enabled.get("telegram", True), "limit": "30 msg/sec", "type": "notify"},
        "tradingview":{"key": True,                          "enabled": enabled.get("tradingview", True),  "limit": "public API",  "type": "data"},
        "finviz":     {"key": bool(c.get("finviz_api_key") or c.get("finviz_email")), "enabled": enabled.get("finviz",     True),  "limit": "public+Elite","type": "data"},
    }
    return jsonify({"ok": True, "services": services})


@app.route("/api/services/toggle", methods=["POST"])
@require_admin
def services_toggle():
    """Toggle enable/disable pentru un serviciu. Body: {service, enabled}"""
    data    = request.get_json(force=True, silent=True) or {}
    service = str(data.get("service", "")).lower().strip()
    enabled = bool(data.get("enabled", True))

    valid = {"finnhub","fmp","twelvedata","polygon","openai","anthropic",
             "deepseek","ollama","telegram","tradingview"}
    if service not in valid:
        return jsonify({"ok": False, "msg": f"Serviciu necunoscut: {service}"})

    c = cfg()
    if "services_enabled" not in c:
        c["services_enabled"] = {}
    c["services_enabled"][service] = enabled

    try:
        with open(CFG_FILE, "w") as f:
            json.dump(c, f, indent=2)
        _cfg_cache.clear()
        # Reinitializeaza DataProviderManager daca serviciu de date
        if service in {"finnhub","fmp","twelvedata","polygon"}:
            reinit_provider_manager(cfg())
        status = "activat" if enabled else "dezactivat"
        logger.info(f"[Services] {service} {status}")
        return jsonify({"ok": True, "service": service, "enabled": enabled,
                        "msg": f"{service.upper()} {status}"})
    except Exception as e:
        return jsonify({"ok": False, "msg": str(e)})



# ─────────────────────────────────────────────────────────────────────────────
#  ENRICH EXTERNAL — trece tickere TV/Finviz prin pipeline DanToma
# ─────────────────────────────────────────────────────────────────────────────

@app.route("/api/scan/external", methods=["POST"])
@require_admin
def scan_external():
    """
    Primeste tickere din TV/Finviz si le trece prin pipeline complet:
    criterii utilizator + DanToma patterns + scoring.

    Body JSON:
      {
        "tickers":  ["AAPL","TSLA"] sau [{"ticker":"AAPL","price":150,...}],
        "source":   "tradingview" | "finviz" | "manual",
        "skip_criteria": false   // daca true, ignora filtrele de pret/volum
      }
    """
    data     = request.get_json(force=True, silent=True) or {}
    tickers  = data.get("tickers", [])
    source   = data.get("source", "external")
    skip_crt = bool(data.get("skip_criteria", False))

    if not tickers:
        return jsonify({"ok": False, "msg": "Lista 'tickers' e goala"})
    if len(tickers) > 200:
        return jsonify({"ok": False, "msg": "Max 200 tickere per request"})

    try:
        import screener as _sc
        criteria = _sc.DEFAULT_CRITERIA
        results  = _sc.enrich_external_tickers(
            tickers=tickers,
            criteria=criteria,
            source_tag=source,
            skip_criteria_filter=skip_crt,
        )
        return jsonify({
            "ok":       True,
            "results":  results,
            "count":    len(results),
            "total_in": len(tickers),
            "source":   source,
        })
    except Exception as e:
        logger.error(f"[scan/external] {e}")
        return jsonify({"ok": False, "msg": str(e)})


@app.route("/api/scan/tv_enriched")
@require_admin
def scan_tv_enriched():
    """
    Shortcut: preia tickere din TV Scanner + trece prin pipeline DanToma.
    ?type=oversold|momentum|short  &limit=30  &skip_criteria=0
    """
    scan_type   = request.args.get("type", "momentum")
    limit       = min(int(request.args.get("limit", 30)), 100)
    skip_crt    = request.args.get("skip_criteria", "0") == "1"

    try:
        from tradingview import tv_scan_oversold, tv_scan_momentum, tv_scan_short_candidates, tv_scan
        scan_map = {
            "oversold":  tv_scan_oversold,
            "momentum":  tv_scan_momentum,
            "short":     tv_scan_short_candidates,
        }
        fn       = scan_map.get(scan_type, tv_scan_momentum)
        tv_data  = fn(limit=limit)
        if not tv_data:
            return jsonify({"ok": True, "results": [], "count": 0, "msg": "TV Scanner gol"})

        import screener as _sc
        results = _sc.enrich_external_tickers(
            tickers=tv_data,
            source_tag=f"tv_{scan_type}",
            skip_criteria_filter=skip_crt,
        )
        return jsonify({
            "ok": True, "results": results,
            "count": len(results), "tv_total": len(tv_data),
            "type": scan_type,
        })
    except Exception as e:
        logger.error(f"[scan/tv_enriched] {e}")
        return jsonify({"ok": False, "msg": str(e)})


@app.route("/api/scan/fv_enriched")
@require_admin
def scan_fv_enriched():
    """
    Shortcut: preia tickere din Finviz + trece prin pipeline DanToma.
    ?type=oversold|momentum|short|gainers  &limit=30  &skip_criteria=0
    """
    scan_type = request.args.get("type", "momentum")
    limit     = min(int(request.args.get("limit", 30)), 100)
    skip_crt  = request.args.get("skip_criteria", "0") == "1"

    try:
        from finviz_scraper import (get_api_client as _fv_cli,
                                     fv_scan_oversold, fv_scan_momentum,
                                     fv_scan_short_squeeze, fv_scan_small_cap_gainers,
                                     fv_scan_overbought, fv_scan_earnings)
        import json as _j, os as _o
        _cp = _o.path.join(_o.path.dirname(_o.path.abspath(__file__)),
                           "data", "scanner_criteria.json")
        _crit = _j.load(open(_cp)) if _o.path.exists(_cp) else {}

        scan_map = {
            "oversold":   lambda: fv_scan_oversold(limit=limit,  criteria=_crit),
            "momentum":   lambda: fv_scan_momentum(limit=limit,  criteria=_crit),
            "short":      lambda: fv_scan_short_squeeze(limit=limit, criteria=_crit),
            "gainers":    lambda: fv_scan_small_cap_gainers(limit=limit, criteria=_crit),
            "overbought": lambda: fv_scan_overbought(limit=limit, criteria=_crit),
            "earnings":   lambda: fv_scan_earnings(limit=limit,  criteria=_crit),
        }
        fn      = scan_map.get(scan_type, scan_map["momentum"])
        fv_data = fn()
        if not fv_data:
            return jsonify({"ok": True, "results": [], "count": 0, "msg": "Finviz Scanner gol"})

        import screener as _sc
        results = _sc.enrich_external_tickers(
            tickers=fv_data,
            source_tag=f"fv_{scan_type}",
            skip_criteria_filter=skip_crt,
        )
        return jsonify({
            "ok": True, "results": results,
            "count": len(results), "fv_total": len(fv_data),
            "type": scan_type,
        })
    except Exception as e:
        logger.error(f"[scan/fv_enriched] {e}")
        return jsonify({"ok": False, "msg": str(e)})


@app.route("/api/trailing/add", methods=["POST"])
@require_admin
def trailing_add_from_pipeline():
    """
    Adauga un ticker in trailing din pipeline automat.
    Body: {ticker, type, price, notes, source, score}
    Apelat de screener_custom.trigger_trailing_for_ticker()
    """
    data   = request.get_json(force=True, silent=True) or {}
    ticker = str(data.get("ticker","")).upper().strip()
    if not ticker:
        return jsonify({"ok": False, "msg": "ticker lipsa"})

    score  = float(data.get("score", 0))
    price  = float(data.get("price", 0))
    t_type = str(data.get("type","SHORT")).upper()
    notes  = str(data.get("notes",""))
    source = str(data.get("source","pipeline"))

    # Adauga in watchlist cu flag trailing
    try:
        wl = load_watchlist()   # load_watchlist definita in server.py
        existing = {s.get("ticker","").upper() for s in wl.get("stocks",[])}
        if ticker not in existing:
            wl.setdefault("stocks",[]).append({
                "ticker":   ticker,
                "type":     t_type,
                "shares":   10,
                "entry":    price,
                "notes":    f"[Pipeline score={score:.0f}] {notes}",
                "added_at": datetime.now().isoformat(),
                "added":    datetime.now().isoformat(),
                "source":   source,
                "trailing": True,
                "active":   True,
                "last_price": None,
                "last_analysis": None,
                "last_analysis_time": 0,
                "alerts_sent": 0,
            })
            save_watchlist(wl)  # save_watchlist definita in server.py
            logger.info(f"[trailing/add] {ticker} adaugat (score={score:.0f})")

        # Daca scor >= 65 si Alpaca configurat → trimite direct la Alpaca
        c   = cfg()
        threshold = float(c.get("auto_trade_threshold", 65))
        if score >= threshold:
            try:
                from alpaca_executor import get_executor as _alpaca_exec
                alp = _alpaca_exec()
                if alp and alp.is_configured():
                    result = alp.receive_signal(
                        symbol=ticker, consensus="2/3",
                        top_signal="STRONG_SHORT" if score >= 85 else "SHORT",
                        confidence=int(score), entry=price,
                    )
                    logger.info(f"[trailing/add] Alpaca order: {result.get('action')}")
            except Exception as alp_e:
                logger.warning(f"[trailing/add] Alpaca: {alp_e}")

        return jsonify({"ok": True, "ticker": ticker, "score": score})
    except Exception as e:
        return jsonify({"ok": False, "msg": str(e)})


@app.route("/api/pipeline/status")
@require_admin
def pipeline_status():
    """Status complet pipeline: scan sources, watchlist, trailing, AP."""
    c = cfg()
    try:
        import screener as _sc
        scan_src = _sc.get_scan_sources_status()
        recent   = _sc.get_recent_results(hours=24, limit=10)
    except Exception:
        scan_src, recent = {}, []

    try:
        from alpaca_executor import get_executor as _gex
        alp    = _gex()
        tz_ok  = alp.is_configured() if alp else False
        tz_mode = "PAPER" if (alp and alp.paper_mode) else "LIVE"
    except Exception:
        tz_ok, tz_mode = False, "—"

    try:
        import screener_custom as _scc
        pipe_cfg = _scc._get_cfg
        wl_thr   = float(pipe_cfg("min_score_watchlist","50"))
        tr_thr   = float(pipe_cfg("min_score_trailing","70"))
        tr_en    = pipe_cfg("auto_trailing_enabled","false").lower()=="true"
        trade_en = pipe_cfg("auto_trade_enabled","false").lower()=="true"
        trade_thr= float(pipe_cfg("min_score_trade","80"))
    except Exception:
        wl_thr=50; tr_thr=70; tr_en=False; trade_en=False; trade_thr=80

    return jsonify({
        "ok": True,
        "scan_sources": scan_src,
        "recent_count": len(recent),
        "recent_top5":  recent[:5],
        "thresholds": {
            "watchlist":  wl_thr,
            "trailing":   tr_thr,
            "trade":      trade_thr,
        },
        "auto": {
            "trailing_enabled": tr_en,
            "trade_enabled":    trade_en,
        },
        "alpaca": {
            "configured": tz_ok,
            "mode":       tz_mode,
        },
        "finviz_api": bool(c.get("finviz_api_key")),
    })


@app.route("/api/pipeline/run_now", methods=["POST"])
@require_admin
def pipeline_run_now():
    """Declanseaza un scan complet TV+Finviz → DanToma → Watchlist → AP acum."""
    import threading
    def _run():
        try:
            import screener as _sc
            import screener_custom as _scc
            results = _sc.run_full_scan()
            if results:
                tg_id = cfg().get("notification_tg_id","")
                send_fn = (lambda tid, msg, **kw: send_telegram(tid, msg, **kw)) if tg_id else None
                _scc.run_pipeline(results, send_telegram=send_fn)
        except Exception as e:
            logger.error(f"[pipeline/run_now] {e}")
    threading.Thread(target=_run, daemon=True, name="ManualPipeline").start()
    return jsonify({"ok": True, "msg": "Pipeline pornit in background"})


@app.route("/api/pipeline/positions")
@require_admin
def pipeline_positions_endpoint():
    """Pozitii active din auto_pipeline (pipeline_positions DB)."""
    try:
        import auto_pipeline as _ap2
        positions = _ap2._get_active_positions() or []
        return jsonify({"ok": True, "positions": positions, "count": len(positions)})
    except Exception as e:
        return jsonify({"ok": False, "positions": [], "error": str(e)})


@app.route("/api/pipeline/config", methods=["GET","POST"])
@require_admin
def pipeline_config_endpoint():
    """GET/POST configuratia pipeline (threshold-uri, enable/disable)."""
    if request.method == "GET":
        try:
            import screener_custom as _scc
            return jsonify({"ok": True, "config": _scc.load_pipeline_cfg()})
        except Exception as e:
            return jsonify({"ok": False, "msg": str(e)})
    # POST: salveaza
    data = request.get_json(force=True, silent=True) or {}
    try:
        import screener_custom as _scc
        _scc.save_pipeline_cfg(data)
        return jsonify({"ok": True, "msg": "Config pipeline salvat"})
    except Exception as e:
        return jsonify({"ok": False, "msg": str(e)})


@app.route("/api/pipeline/auto_short", methods=["GET", "POST"])
@require_admin
def pipeline_auto_short_endpoint():
    """GET: status SHORT automat. POST: {"enabled": true/false, "threshold": 70}"""
    import screener_custom as _scc
    if request.method == "GET":
        cfg_now = _scc._get_pipeline_config()
        return jsonify({
            "ok":        True,
            "enabled":   str(cfg_now.get("auto_trade_enabled", "false")).lower() == "true",
            "threshold": float(cfg_now.get("min_score_trade", 70)),
            "trade_type": cfg_now.get("trade_type", "SHORT"),
            "max_per_day": int(cfg_now.get("max_auto_trades_day", 5)),
        })
    data    = request.get_json(force=True, silent=True) or {}
    updates = {}
    if "enabled" in data:
        updates["auto_trade_enabled"] = "true" if data["enabled"] else "false"
    if "threshold" in data:
        updates["min_score_trade"] = str(float(data["threshold"]))
    if "max_per_day" in data:
        updates["max_auto_trades_day"] = str(int(data["max_per_day"]))
    _scc._set_pipeline_config(updates)
    enabled = str(_scc._get_pipeline_config().get("auto_trade_enabled", "false")).lower() == "true"
    return jsonify({"ok": True, "enabled": enabled, "msg": "Salvat"})


# ─────────────────────────────────────────────────────────────────────────────
#  TRADINGVIEW ROUTES (module level — inregistrate la import)
# ─────────────────────────────────────────────────────────────────────────────
try:
    from tradingview import register_tv_routes as _register_tv
    _register_tv(app, cfg, require_admin)
    logger.info("[TV] Routes registered at module level")
except Exception as _tv_import_err:
    logger.warning(f"[TV] tradingview.py nu a putut fi incarcat: {_tv_import_err}")

try:
    from finviz_scraper import register_fv_routes as _register_fv
    _register_fv(app, cfg, require_admin)
    logger.info("[Finviz] Routes registered at module level")
except Exception as _fv_import_err:
    logger.warning(f"[Finviz] finviz_scraper.py nu a putut fi incarcat: {_fv_import_err}")

try:
    from self_developer import register_selfdev_routes as _register_selfdev
    _register_selfdev(app, require_admin)
    logger.info("[SelfDev] Routes registered at module level")
except Exception as _sd_import_err:
    logger.warning(f"[SelfDev] self_developer.py nu a putut fi incarcat: {_sd_import_err}")

try:
    from knowledge_ingestor import register_ingestor_routes as _register_ingestor
    _register_ingestor(app, require_admin)
    logger.info("[Ingestor] Routes registered at module level")
except Exception as _ki_import_err:
    logger.warning(f"[Ingestor] knowledge_ingestor.py nu a putut fi incarcat: {_ki_import_err}")

try:
    from hybrid_trader import register_hybrid_routes as _register_hybrid
    _register_hybrid(app, require_admin)
    logger.info("[HybridTrader] Routes registered at module level")
except Exception as _ht_import_err:
    logger.warning(f"[HybridTrader] hybrid_trader.py nu a putut fi incarcat: {_ht_import_err}")

try:
    from hybrid_auto_scanner import register_auto_scan_routes as _register_auto_scan
    _register_auto_scan(app, require_admin)
    logger.info("[AutoScan] Routes registered at module level")
except Exception as _as_import_err:
    logger.warning(f"[AutoScan] hybrid_auto_scanner.py nu a putut fi incarcat: {_as_import_err}")


if __name__ == "__main__":
    # ── 1. Initializeaza SQLite ──
    init_db()
    init_web_auth_db()
    db_migrate_from_json()      # migrare one-time din JSON vechi (safe daca nu exista)
    _load_monitor_log_cache()   # incarca log-ul din DB in cache memorie
    # Migreaza KB clasic la sistemul fragmentat (o singura data)
    threading.Thread(target=migrate_kb_to_fragmented, daemon=True).start()

    # ── Auto-fix chei API (elimina prefixe accidentale din config.json) ───────
    try:
        _c_raw = cfg()
        _api_key_fields_startup = {
            "anthropic_key", "openai_key", "deepseek_key",
            "finnhub_key", "fmp_key",
        }
        _changed = False
        for _field in _api_key_fields_startup:
            _raw_val = str(_c_raw.get(_field) or "")
            _clean_val = _clean_api_key(_raw_val)
            if _raw_val and _clean_val != _raw_val:
                print(f"  [AutoFix] {_field}: prefix eliminat ({_raw_val[:20]}... → {_clean_val[:20]}...)")
                _c_raw[_field] = _clean_val
                _changed = True
        if _changed:
            save_cfg(_c_raw)
            print("  [AutoFix] config.json actualizat cu chei curate ✅")
    except Exception as _fix_e:
        print(f"  [AutoFix] eroare: {_fix_e}")

    c    = cfg()
    port = c.get("port", 5000)
    kb   = load_kb()

    # Statistici DB
    try:
        conn = get_db()
        ph_count = conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]
        al_count = conn.execute("SELECT COUNT(*) FROM alerts").fetchone()[0]
        lg_count = conn.execute("SELECT COUNT(*) FROM monitor_log").fetchone()[0]
        db_kb    = round(os.path.getsize(DB_FILE)/1024, 1) if os.path.exists(DB_FILE) else 0
    except Exception:
        ph_count = al_count = lg_count = db_kb = 0

    print("=" * 60)
    print("  AI Trading Bot v6 — Memorie Persistenta SQLite")
    print("=" * 60)
    print(f"  URL:         http://localhost:{port}")
    print(f"  DB:          {DB_FILE} ({db_kb} KB)")
    print(f"  Price pts:   {ph_count} inregistrari istorice")
    print(f"  Alerte:      {al_count} in DB")
    print(f"  Log:         {lg_count} intrari persistente")
    print(f"  KB concepts: {kb.get('total_concepts', 0)}")
    print(f"  Queue:       {len(kb.get('research_queue', []))} topicuri")
    print(f"  Watchlist:   {len(load_watchlist().get('stocks', []))} actiuni")
    has_ai = bool(get_active_providers())
    has_tg = bool(c.get("telegram_bot_token"))
    print(f"  AI:          {'✅ configurat' if has_ai else '⚠️  lipseste cheia AI'}")
    print(f"  Telegram:    {'✅ configurat' if has_tg else '⚠️  lipseste token'}")
    if has_ai:
        print("  → Pornesc monitorizare si cercetare autonoma...")
        start_monitor()
        start_research()
        start_premarket()
    if has_tg:
        # NOTA: Cand rulezi standalone (python server.py), polling e OK.
        # Cand rulezi din main.py (unified), trading.py face polling — NU porni din server!
        import sys as _sys
        if "__main__" in _sys.argv[0] or "server" in _sys.argv[0]:
            print("  → Pornesc Telegram polling (comenzi inbound)...")
            start_telegram_polling()
        else:
            print("  → Telegram polling gestionat de trading.py")
    if not has_ai:
        print("  → Pune cheia AI in interfata → ⚙ API Manager")

    # ── v14: aplica patch-uri + porneste Waitress ─────────────────────────────
    if _PATCH_OK:
        try:
            _scanner = _apply_server_patch(
                app,
                require_admin=require_admin if "require_admin" in globals() else None,
                send_telegram=send_telegram if "send_telegram" in globals() else None,
            )
            if _scanner:
                _scanner.start()
            print("  Patch:       ✅ error handlers + screener routes active")
        except Exception as _pe:
            print(f"  Patch:       ⚠️  {_pe}")

    # ── Auto-Pipeline: Watchlist → Multi-AI → Alpaca/Telegram ────────────────
    try:
        import auto_pipeline as _ap

        _ap.register_pipeline_routes(
            app,
            require_admin=require_admin if "require_admin" in globals() else None,
            send_telegram=send_telegram if "send_telegram" in globals() else None,
            get_price_fn=get_price,
            predict_fn=predict_with_all_ai,
        )

        # ── Conectare AlpacaExecutor la PipelineMonitor ───────────────────────
        _ap_exec_inst = None
        try:
            from alpaca_executor import get_executor as _get_ap_exec
            _ap_exec_inst = _get_ap_exec()
        except Exception as _apx:
            logger.debug("[Server] AlpacaExecutor for monitor: %s", _apx)

        _send_tg_srv = send_telegram if "send_telegram" in globals() else (lambda *a, **k: (False, ""))

        _ap.get_monitor().start(
            send_telegram=_send_tg_srv,
            get_price_fn=get_price,
            predict_fn=predict_with_all_ai,
            alpaca_executor=_ap_exec_inst,          # ← conectat acum
        )
        print("  Pipeline:    ✅ Auto-Pipeline activ (Watchlist→Multi-AI→Alpaca/TG)")

        # ── TradeLearner: injectare callbacks Telegram ────────────────────────
        try:
            from trade_learner import get_learner as _get_tl
            _tl = _get_tl()
            _tl.setup(
                notify_fn=_send_tg_srv,
                admin_ids=[os.getenv("ADMIN_USER_ID", "")],
            )
            # Injectează și în AlpacaExecutor
            if _ap_exec_inst:
                _ap_exec_inst.setup(
                    send_fn=_send_tg_srv,
                    admin_ids=[os.getenv("ADMIN_USER_ID", "")],
                    send_photo_fn=send_telegram_photo,
                )
            print("  Learner:     ✅ TradeLearner conectat (rapoarte Telegram active)")
        except Exception as _tle:
            print(f"  Learner:     ⚠️  {_tle}")

        # ── AutoScan: Watchlist → Pipeline complet (background) ───────────────
        # La fiecare AUTO_SCAN_MIN minute citește watchlist-ul și rulează
        # predict_with_all_ai + Alpaca pentru fiecare ticker fără poziție activă.
        _scan_interval_sec = max(5, int(os.getenv("AUTO_SCAN_MIN", "15"))) * 60
        _BASE_DIR_AS = os.path.dirname(os.path.abspath(__file__))

        def _auto_scan_pipeline_loop():
            import time as _t, json as _js, sqlite3 as _sq3, threading as _thr

            _t.sleep(90)  # Așteptare la startup — serverul trebuie să fie gata

            # TTL cache: previne re-analiza aceluiași ticker în < DEDUP_TTL secunde
            _DEDUP_TTL = int(os.getenv("AUTOSCAN_DEDUP_MIN", "30")) * 60
            _recently_scanned: dict = {}  # ticker → timestamp ultima scanare

            while True:
                try:
                    _cfg = _ap.load_pipeline_config()
                    if not _cfg.get("enabled", True):
                        _t.sleep(_scan_interval_sec)
                        continue

                    # Curata TTL cache de intrari expirate
                    _now_ts = _t.time()
                    _recently_scanned = {
                        tk: ts for tk, ts in _recently_scanned.items()
                        if _now_ts - ts < _DEDUP_TTL
                    }

                    # ── Citire watchlist ──────────────────────────────────────
                    watchlist = []
                    for _wp in [
                        os.path.join(_BASE_DIR_AS, "imports", "watchlist.json"),
                        os.path.join(_BASE_DIR_AS, "data",    "watchlist.json"),
                    ]:
                        if os.path.exists(_wp):
                            try:
                                with open(_wp, encoding="utf-8") as _wf:
                                    _wd = _js.load(_wf)
                                watchlist = _wd if isinstance(_wd, list) else _wd.get("watchlist", [])
                                if watchlist:
                                    break
                            except Exception:
                                pass

                    # Fallback: DB user_commands.db (watchlist tabel)
                    if not watchlist:
                        for _dbp in [
                            os.path.join(_BASE_DIR_AS, "user_commands.db"),
                            os.path.join(_BASE_DIR_AS, "data", "trading.db"),
                        ]:
                            if os.path.exists(_dbp):
                                try:
                                    with _sq3.connect(_dbp) as _c:
                                        _rows = _c.execute(
                                            "SELECT ticker, type, telegram_id "
                                            "FROM watchlist LIMIT 100"
                                        ).fetchall()
                                    watchlist = [
                                        {"ticker": r[0], "type": r[1] or "SHORT",
                                         "telegram_id": r[2] or ""}
                                        for r in _rows if r[0]
                                    ]
                                    if watchlist:
                                        break
                                except Exception:
                                    pass

                    if not watchlist:
                        _t.sleep(_scan_interval_sec)
                        continue

                    # ── Tickere cu poziție deja deschisă → skip ───────────────
                    active_tickers = {
                        p["ticker"] for p in (_ap._get_active_positions() or [])
                    }

                    dispatched = 0
                    for _item in watchlist:
                        _ticker = str(_item.get("ticker") or "").upper().strip()
                        if not _ticker:
                            continue
                        # Skip: pozitie activa deja deschisa
                        if _ticker in active_tickers:
                            continue
                        # Skip: ticker scanat recent (dedup TTL)
                        if _ticker in _recently_scanned:
                            continue
                        # Limitare: max 5 analize simultane per ciclu
                        if dispatched >= 5:
                            break

                        # Marcheaza in cache inainte de dispatch
                        _recently_scanned[_ticker] = _t.time()

                        def _run_pipe(_i=_item, _tk=_ticker):
                            try:
                                # Daca tipul e WATCH/nedefinit, lasam AI-ul sa decida
                                # directia (LONG/SHORT) prin predict_with_all_ai
                                _item_with_dir = dict(_i)
                                _item_type = str(_item_with_dir.get("type") or "").upper()
                                if _item_type in ("WATCH", "", "AUTO"):
                                    _item_with_dir["type"] = "AUTO"  # pipeline decide directia

                                _res = _ap.run_pipeline_for_ticker(
                                    stock           = _item_with_dir,
                                    send_telegram   = _send_tg_srv,
                                    get_price_fn    = get_price,
                                    predict_fn      = predict_with_all_ai,
                                    alpaca_executor = _ap_exec_inst,
                                )
                                logger.info(
                                    "[AutoScan] %s → %s scor=%.1f dir=%s",
                                    _tk,
                                    _res.get("verdict", "?"),
                                    _res.get("score", 0),
                                    _res.get("direction", "?"),
                                )
                            except Exception as _re:
                                logger.debug("[AutoScan] %s: %s", _tk, _re)

                        _thr.Thread(
                            target=_run_pipe, daemon=True,
                            name=f"autoscan_{_ticker}"
                        ).start()
                        dispatched += 1
                        _t.sleep(4)  # Pauza între tickere — evită rate limiting AI

                    if dispatched:
                        logger.info("[AutoScan] %d tickere trimise în pipeline", dispatched)

                except Exception as _se:
                    logger.warning("[AutoScan] loop error: %s", _se)

                _t.sleep(_scan_interval_sec)

        threading.Thread(
            target=_auto_scan_pipeline_loop,
            daemon=True,
            name="AutoScanPipeline",
        ).start()
        print(f"  AutoScan:    ✅ Watchlist→Pipeline la fiecare {_scan_interval_sec // 60} min (AUTO_SCAN_MIN)")

    except Exception as _pipe_e:
        print(f"  Pipeline:    ⚠️  {_pipe_e}")

    print("=" * 60)
    try:
        from waitress import serve
        print(f"  Server:      ✅ Waitress WSGI (threads=8, port={port})")
        serve(app, host="0.0.0.0", port=port, threads=8,
              connection_limit=1000, channel_timeout=120)
    except ImportError:
        print("  Server:      ⚠️  Flask dev (instaleaza: pip install waitress)")
        app.run(host="0.0.0.0", port=port, debug=False, threaded=True, use_reloader=False)


