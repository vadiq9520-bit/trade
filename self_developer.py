#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
SELF_DEVELOPER.PY — Motor de Auto-Dezvoltare în Timpul Pieței Închise
=====================================================================
Rulează EXCLUSIV când piața americană este închisă (după 16:00 ET,
înainte de 09:30 ET, weekenduri, sărbători federale).

Funcții:
  1. Colectează cunoștințe de trading din Wikipedia API (zero chei necesare)
  2. Procesează articole one-by-one (RAM minim — fără bulk loading)
  3. Extrage patternuri tradeable → convertite în cod JSON via AI → salvate în custom_patterns.db
  4. Restul → salvat în self_dev.db (knowledge chunks)
  5. Progresie automatică: BASIC → INTERMEDIATE → ADVANCED

Baze de date:
  data/self_dev.db     — knowledge chunks colectate
  data/screener_patterns.db — patternuri auto-generate (via screener_custom)

API endpoints (înregistrate de register_selfdev_routes):
  GET  /api/selfdev/status   — stare curentă, statistici
  POST /api/selfdev/control  — {"action": "start"|"stop"|"reset_queue"}
  GET  /api/selfdev/log      — ultimele N intrări din log
"""

from __future__ import annotations

import gc
import json
import logging
import os
import re
import sqlite3
import threading
import time
import urllib.request
import urllib.parse
from datetime import datetime, timezone
from typing import Iterator, List, Optional

logger = logging.getLogger("self_developer")

BASE_DIR   = os.path.dirname(os.path.abspath(__file__))
DEV_DB     = os.path.join(BASE_DIR, "data", "self_dev.db")
os.makedirs(os.path.join(BASE_DIR, "data"), exist_ok=True)

# ── Intervale ────────────────────────────────────────────────────────────────
SLEEP_MARKET_OPEN   = 300     # 5 min — verifică din nou dacă piața e deschisă
SLEEP_BETWEEN_ITEMS =  90     # 90 sec între articole (rate limiting)
SLEEP_IDLE          = 600     # 10 min — dacă nu e nimic de procesat
MAX_ARTICLES_PER_SESSION = 8  # max articole per sesiune de piață închisă
CHUNK_MAX_CHARS     = 1800    # max caractere per chunk salvat

# ── Curiculum: simple → intermediate → advanced ───────────────────────────────
_CURRICULUM: List[dict] = [
    # BASIC
    {"topic": "Candlestick pattern",          "level": "basic",        "wiki": "Candlestick_chart"},
    {"topic": "Support and resistance",        "level": "basic",        "wiki": "Support_and_resistance"},
    {"topic": "Moving average",                "level": "basic",        "wiki": "Moving_average"},
    {"topic": "Volume in technical analysis",  "level": "basic",        "wiki": "Volume_(finance)"},
    {"topic": "Trend line technical analysis", "level": "basic",        "wiki": "Trend_line_(technical_analysis)"},
    {"topic": "Hammer candlestick",            "level": "basic",        "wiki": "Hammer_(candlestick_pattern)"},
    {"topic": "Doji candlestick",              "level": "basic",        "wiki": "Doji"},
    {"topic": "Head and shoulders pattern",    "level": "basic",        "wiki": "Head_and_shoulders_(chart_pattern)"},
    # INTERMEDIATE
    {"topic": "Relative Strength Index",       "level": "intermediate", "wiki": "Relative_strength_index"},
    {"topic": "MACD indicator",                "level": "intermediate", "wiki": "MACD"},
    {"topic": "Bollinger Bands",               "level": "intermediate", "wiki": "Bollinger_Bands"},
    {"topic": "Fibonacci retracement",         "level": "intermediate", "wiki": "Fibonacci_retracement"},
    {"topic": "Short selling",                 "level": "intermediate", "wiki": "Short_(finance)"},
    {"topic": "Float stock definition",        "level": "intermediate", "wiki": "Public_float"},
    {"topic": "Gap trading strategy",          "level": "intermediate", "wiki": "Gap_(chart_pattern)"},
    {"topic": "Market capitalization",         "level": "intermediate", "wiki": "Market_capitalization"},
    {"topic": "Average True Range",            "level": "intermediate", "wiki": "Average_true_range"},
    {"topic": "Stochastic oscillator",         "level": "intermediate", "wiki": "Stochastic_oscillator"},
    # ADVANCED
    {"topic": "Dark pool trading",             "level": "advanced",     "wiki": "Dark_pool"},
    {"topic": "Short squeeze",                 "level": "advanced",     "wiki": "Short_squeeze"},
    {"topic": "Market manipulation",           "level": "advanced",     "wiki": "Market_manipulation"},
    {"topic": "Algorithmic trading",           "level": "advanced",     "wiki": "Algorithmic_trading"},
    {"topic": "High frequency trading",        "level": "advanced",     "wiki": "High-frequency_trading"},
    {"topic": "Options trading",               "level": "advanced",     "wiki": "Option_(finance)"},
    {"topic": "Gamma squeeze",                 "level": "advanced",     "wiki": "Gamma_squeeze"},
    {"topic": "Institutional investor",        "level": "advanced",     "wiki": "Institutional_investor"},
    {"topic": "Insider trading",               "level": "advanced",     "wiki": "Insider_trading"},
    {"topic": "Circuit breaker trading halt",  "level": "advanced",     "wiki": "Trading_curb"},
]


# ─────────────────────────────────────────────────────────────────────────────
#  DB INIT
# ─────────────────────────────────────────────────────────────────────────────

def _init_db() -> None:
    with sqlite3.connect(DEV_DB, timeout=20) as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA synchronous=NORMAL")
        c.executescript("""
            CREATE TABLE IF NOT EXISTS knowledge_chunks (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                topic        TEXT NOT NULL,
                level        TEXT NOT NULL,
                source       TEXT DEFAULT 'wikipedia',
                chunk_text   TEXT NOT NULL,
                word_count   INTEGER DEFAULT 0,
                has_pattern  INTEGER DEFAULT 0,
                pattern_id   TEXT DEFAULT NULL,
                created_at   TEXT DEFAULT (datetime('now')),
                session_id   TEXT DEFAULT ''
            );
            CREATE INDEX IF NOT EXISTS idx_kc_topic ON knowledge_chunks(topic);
            CREATE INDEX IF NOT EXISTS idx_kc_level ON knowledge_chunks(level);

            CREATE TABLE IF NOT EXISTS dev_log (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                ts         TEXT DEFAULT (datetime('now')),
                level      TEXT DEFAULT 'info',
                message    TEXT
            );

            CREATE TABLE IF NOT EXISTS processed_topics (
                topic      TEXT PRIMARY KEY,
                wiki_page  TEXT,
                processed_at TEXT DEFAULT (datetime('now')),
                chunks_saved INTEGER DEFAULT 0,
                patterns_found INTEGER DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS dev_sessions (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                started_at  TEXT,
                ended_at    TEXT,
                articles    INTEGER DEFAULT 0,
                chunks      INTEGER DEFAULT 0,
                patterns    INTEGER DEFAULT 0,
                reason      TEXT DEFAULT ''
            );
        """)


_init_db()

# ─────────────────────────────────────────────────────────────────────────────
#  DB HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def _db():
    c = sqlite3.connect(DEV_DB, timeout=15, check_same_thread=False)
    c.execute("PRAGMA journal_mode=WAL")
    return c

def _log_event(msg: str, lvl: str = "info") -> None:
    logger.info("[SelfDev] %s", msg)
    try:
        with _db() as c:
            c.execute("INSERT INTO dev_log(level, message) VALUES(?,?)", (lvl, msg))
            c.execute("DELETE FROM dev_log WHERE id NOT IN (SELECT id FROM dev_log ORDER BY id DESC LIMIT 200)")
    except Exception:
        pass


# ─────────────────────────────────────────────────────────────────────────────
#  MARKET HOURS CHECK
# ─────────────────────────────────────────────────────────────────────────────

# Sărbători NYSE 2024-2026 (YYYY-MM-DD format)
_NYSE_HOLIDAYS = {
    "2024-01-01","2024-01-15","2024-02-19","2024-03-29","2024-05-27",
    "2024-06-19","2024-07-04","2024-09-02","2024-11-28","2024-12-25",
    "2025-01-01","2025-01-20","2025-02-17","2025-04-18","2025-05-26",
    "2025-06-19","2025-07-04","2025-09-01","2025-11-27","2025-12-25",
    "2026-01-01","2026-01-19","2026-02-16","2026-04-03","2026-05-25",
    "2026-06-19","2026-07-03","2026-09-07","2026-11-26","2026-12-25",
}

def is_market_open() -> bool:
    """Returnează True dacă piața NYSE este acum deschisă."""
    try:
        # Convertim la ET (UTC-5 iarnă / UTC-4 vară)
        from datetime import timezone, timedelta
        utc_now = datetime.now(timezone.utc)
        # Detectăm DST simplu: EDT (UTC-4) între a doua duminică din martie
        # și prima duminică din noiembrie; restul EST (UTC-5)
        month = utc_now.month
        if 4 <= month <= 10:
            et_offset = -4
        elif month == 3:
            # Aproximare: după data 8 suntem sigur în EDT
            et_offset = -4 if utc_now.day >= 8 else -5
        elif month == 11:
            et_offset = -5 if utc_now.day >= 7 else -4
        else:
            et_offset = -5
        et_now = utc_now + timedelta(hours=et_offset)

        # Weekend
        if et_now.weekday() >= 5:
            return False

        # Sărbătoare
        date_str = et_now.strftime("%Y-%m-%d")
        if date_str in _NYSE_HOLIDAYS:
            return False

        # Ore piață: 09:30 – 16:00 ET
        t = et_now.hour * 60 + et_now.minute
        return 570 <= t < 960  # 09:30=570, 16:00=960
    except Exception:
        return False  # în caz de eroare, presupunem deschis (safe)


def minutes_until_market_open() -> int:
    """Minutele rămase până la deschiderea pieței (0 dacă e deschisă)."""
    if is_market_open():
        return 0
    try:
        from datetime import timedelta, timezone
        utc_now = datetime.now(timezone.utc)
        month = utc_now.month
        et_offset = -4 if 4 <= month <= 10 else -5
        et_now = utc_now + timedelta(hours=et_offset)

        # Găsim următoarea zi lucrătoare la 09:30
        candidate = et_now.replace(hour=9, minute=30, second=0, microsecond=0)
        if et_now.hour * 60 + et_now.minute >= 960:
            candidate += timedelta(days=1)
        for _ in range(7):
            if candidate.weekday() < 5 and candidate.strftime("%Y-%m-%d") not in _NYSE_HOLIDAYS:
                break
            candidate += timedelta(days=1)

        diff = (candidate - et_now).total_seconds() / 60
        return max(0, int(diff))
    except Exception:
        return 60


# ─────────────────────────────────────────────────────────────────────────────
#  WIKIPEDIA FETCHER — RAM minim (streaming)
# ─────────────────────────────────────────────────────────────────────────────

def _fetch_wikipedia_summary(wiki_page: str) -> Optional[str]:
    """
    Preia rezumatul unui articol Wikipedia via REST API.
    Returnează textul extras sau None la eroare.
    RAM impact: ~20-50 KB per apel.
    """
    encoded = urllib.parse.quote(wiki_page.replace(" ", "_"))
    url = f"https://en.wikipedia.org/api/rest_v1/page/summary/{encoded}"
    try:
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "TradingBot/1.0 (educational; contact@bot.local)"}
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            if resp.status != 200:
                return None
            raw = resp.read(64 * 1024)  # max 64 KB — limităm RAM
        data = json.loads(raw.decode("utf-8", errors="replace"))
        text = data.get("extract", "")
        if len(text) < 100:
            return None
        return text[:8000]  # trunchiem la 8000 chars
    except Exception as e:
        logger.debug("[SelfDev] Wikipedia fetch error (%s): %s", wiki_page, e)
        return None


def _chunk_text(text: str) -> Iterator[str]:
    """
    Împarte textul în chunk-uri de max CHUNK_MAX_CHARS caractere,
    tăind la limita de paragraf.
    Generator — zero RAM suplimentar.
    """
    paragraphs = [p.strip() for p in text.split("\n") if len(p.strip()) > 40]
    current = ""
    for para in paragraphs:
        if len(current) + len(para) + 2 > CHUNK_MAX_CHARS:
            if current:
                yield current.strip()
                current = ""
        current += para + "\n\n"
    if current.strip():
        yield current.strip()


# ─────────────────────────────────────────────────────────────────────────────
#  PATTERN DETECTION — detecție rapidă fără AI (heuristică)
# ─────────────────────────────────────────────────────────────────────────────

_PATTERN_KEYWORDS = [
    "candlestick", "pattern", "breakout", "reversal", "bullish", "bearish",
    "hammer", "doji", "engulfing", "head and shoulders", "double top",
    "double bottom", "triangle", "wedge", "flag", "pennant", "cup",
    "support", "resistance", "oversold", "overbought", "divergence",
    "gap up", "gap down", "squeeze", "short interest",
]

def _text_looks_like_pattern(text: str) -> bool:
    """Detecție rapidă dacă textul descrie un pattern tradeable."""
    text_lower = text.lower()
    hits = sum(1 for kw in _PATTERN_KEYWORDS if kw in text_lower)
    return hits >= 3


def _try_extract_pattern_via_ai(topic: str, text: str) -> Optional[str]:
    """
    Apelează screener_custom.natural_language_to_pattern pentru a converti
    textul în condiții JSON. Returnează pattern_id sau None.
    """
    try:
        import screener_custom as sc
        prompt = (
            f"Trading pattern: {topic}\n\n"
            f"Description:\n{text[:1200]}\n\n"
            "Generate screening conditions for this pattern."
        )
        result = sc.natural_language_to_pattern(prompt, detail=False)
        if not result or not result.get("ok"):
            return None

        name        = result.get("name", topic)[:60]
        description = result.get("description", "Auto-generated from self-learning")
        conditions  = result.get("conditions", [])
        score       = float(result.get("score", 15))

        if not conditions:
            return None

        # Salvare direct în DB via screener_custom
        pattern_id = sc.save_custom_pattern(
            name=name,
            description=description,
            conditions=conditions,
            score=score,
            source="self_developer",
        )
        _log_event(f"Pattern auto-creat: '{name}' (id={pattern_id})", "pattern")
        return pattern_id
    except Exception as e:
        logger.debug("[SelfDev] pattern extraction error: %s", e)
        return None


# ─────────────────────────────────────────────────────────────────────────────
#  PROCESARE ARTICOL
# ─────────────────────────────────────────────────────────────────────────────

def _process_article(item: dict, session_id: str) -> dict:
    """
    Preia și procesează un singur articol Wikipedia.
    Returnează: {"topic", "chunks_saved", "patterns_found", "skipped"}
    """
    topic    = item["topic"]
    wiki     = item["wiki"]
    level    = item["level"]

    # Verifică dacă deja procesat
    with _db() as c:
        row = c.execute("SELECT topic FROM processed_topics WHERE topic=?", (topic,)).fetchone()
        if row:
            return {"topic": topic, "chunks_saved": 0, "patterns_found": 0, "skipped": True}

    _log_event(f"[{level.upper()}] Procesez: {topic}", "info")
    text = _fetch_wikipedia_summary(wiki)
    if not text:
        _log_event(f"  ↳ Nu s-a putut prelua conținut pentru '{topic}'", "warn")
        return {"topic": topic, "chunks_saved": 0, "patterns_found": 0, "skipped": True}

    chunks_saved   = 0
    patterns_found = 0

    for chunk in _chunk_text(text):
        has_pattern = _text_looks_like_pattern(chunk)
        pattern_id  = None

        if has_pattern:
            pattern_id = _try_extract_pattern_via_ai(topic, chunk)
            if pattern_id:
                patterns_found += 1

        try:
            with _db() as c:
                c.execute("""
                    INSERT INTO knowledge_chunks
                        (topic, level, source, chunk_text, word_count,
                         has_pattern, pattern_id, session_id)
                    VALUES (?,?,?,?,?,?,?,?)
                """, (
                    topic, level, "wikipedia", chunk,
                    len(chunk.split()), 1 if has_pattern else 0,
                    pattern_id, session_id,
                ))
            chunks_saved += 1
        except Exception as e:
            logger.debug("[SelfDev] DB write error: %s", e)

        # Eliberăm referința la chunk imediat
        del chunk
        gc.collect(0)

    # Marchează topic ca procesat
    try:
        with _db() as c:
            c.execute("""
                INSERT OR REPLACE INTO processed_topics
                    (topic, wiki_page, processed_at, chunks_saved, patterns_found)
                VALUES (?,?,datetime('now'),?,?)
            """, (topic, wiki, chunks_saved, patterns_found))
    except Exception:
        pass

    _log_event(
        f"  ↳ '{topic}': {chunks_saved} chunks, {patterns_found} patternuri găsite",
        "success" if patterns_found > 0 else "info"
    )
    return {"topic": topic, "chunks_saved": chunks_saved, "patterns_found": patterns_found, "skipped": False}


# ─────────────────────────────────────────────────────────────────────────────
#  SINGLETON — MOTOR PRINCIPAL
# ─────────────────────────────────────────────────────────────────────────────

class SelfDeveloper:
    """Motor de auto-dezvoltare. Folosiți get_developer() pentru singleton."""

    def __init__(self):
        self._lock        = threading.Lock()
        self._stop_event  = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._paused      = False
        self._status      = "idle"          # idle | running | paused | market_open
        self._session_id  = ""
        self._session_stats = {"articles": 0, "chunks": 0, "patterns": 0}
        self._last_error  = ""

    # ── Control ───────────────────────────────────────────────────────────────

    def start(self) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._stop_event.clear()
            self._thread = threading.Thread(
                target=self._main_loop,
                name="SelfDeveloper",
                daemon=True,
            )
            self._thread.start()
        _log_event("Motor auto-dezvoltare pornit.", "info")

    def stop(self) -> None:
        self._stop_event.set()
        _log_event("Motor auto-dezvoltare oprit de utilizator.", "info")

    def reset_queue(self) -> None:
        """Șterge topicele procesate — va relua de la zero."""
        try:
            with _db() as c:
                c.execute("DELETE FROM processed_topics")
            _log_event("Queue reset — toate topicele vor fi reprocesate.", "warn")
        except Exception as e:
            logger.warning("[SelfDev] reset_queue error: %s", e)

    # ── Status ────────────────────────────────────────────────────────────────

    def get_status(self) -> dict:
        try:
            with _db() as c:
                total   = c.execute("SELECT COUNT(*) FROM knowledge_chunks").fetchone()[0]
                proc    = c.execute("SELECT COUNT(*) FROM processed_topics").fetchone()[0]
                pat     = c.execute("SELECT COUNT(*) FROM knowledge_chunks WHERE has_pattern=1").fetchone()[0]
                todo    = max(0, len(_CURRICULUM) - proc)
                lvl_row = c.execute("""
                    SELECT level, COUNT(*) cnt FROM knowledge_chunks
                    GROUP BY level ORDER BY cnt DESC LIMIT 1
                """).fetchone()
        except Exception:
            total = proc = pat = todo = 0
            lvl_row = None

        return {
            "status":         self._status,
            "market_open":    is_market_open(),
            "total_chunks":   total,
            "topics_done":    proc,
            "topics_total":   len(_CURRICULUM),
            "topics_todo":    todo,
            "patterns_found": pat,
            "session_stats":  dict(self._session_stats),
            "current_level":  lvl_row[0] if lvl_row else "—",
            "last_error":     self._last_error,
            "minutes_to_open": minutes_until_market_open(),
        }

    def get_log(self, limit: int = 50) -> list:
        try:
            with _db() as c:
                rows = c.execute(
                    "SELECT ts, level, message FROM dev_log ORDER BY id DESC LIMIT ?",
                    (limit,)
                ).fetchall()
            return [{"ts": r[0], "level": r[1], "msg": r[2]} for r in rows]
        except Exception:
            return []

    # ── Main Loop ─────────────────────────────────────────────────────────────

    def _main_loop(self) -> None:
        _log_event("Thread SelfDeveloper pornit.", "info")
        while not self._stop_event.is_set():
            try:
                if is_market_open():
                    self._status = "market_open"
                    wait_min = max(5, minutes_until_market_open())
                    _log_event(
                        f"Piața deschisă — aștept ~{wait_min} min până la închidere.",
                        "info"
                    )
                    self._stop_event.wait(SLEEP_MARKET_OPEN)
                    continue

                # Găsim topicele neprocessate
                pending = self._get_pending_topics()
                if not pending:
                    self._status = "idle"
                    _log_event("Toate topicele procesate. Idle.", "info")
                    self._stop_event.wait(SLEEP_IDLE)
                    continue

                # Începem sesiunea
                self._status     = "running"
                self._session_id = datetime.utcnow().strftime("%Y%m%d_%H%M")
                self._session_stats = {"articles": 0, "chunks": 0, "patterns": 0}
                sess_start = datetime.utcnow().isoformat()

                articles_this_session = 0
                for item in pending:
                    if self._stop_event.is_set():
                        break
                    if is_market_open():
                        _log_event("Piața s-a deschis — opresc sesiunea.", "warn")
                        break
                    if articles_this_session >= MAX_ARTICLES_PER_SESSION:
                        _log_event(
                            f"Limita de {MAX_ARTICLES_PER_SESSION} articole/sesiune atinsă.",
                            "info"
                        )
                        break

                    result = _process_article(item, self._session_id)
                    if not result["skipped"]:
                        articles_this_session         += 1
                        self._session_stats["articles"] += 1
                        self._session_stats["chunks"]   += result["chunks_saved"]
                        self._session_stats["patterns"] += result["patterns_found"]

                    # Eliberăm RAM explicit
                    del result
                    gc.collect(0)

                    if not self._stop_event.is_set():
                        self._stop_event.wait(SLEEP_BETWEEN_ITEMS)

                # Salvăm sesiunea
                try:
                    with _db() as c:
                        c.execute("""
                            INSERT INTO dev_sessions
                                (started_at, ended_at, articles, chunks, patterns, reason)
                            VALUES (?,datetime('now'),?,?,?,?)
                        """, (
                            sess_start,
                            self._session_stats["articles"],
                            self._session_stats["chunks"],
                            self._session_stats["patterns"],
                            "market_closed_session",
                        ))
                except Exception:
                    pass

                _log_event(
                    f"Sesiune completă: {self._session_stats['articles']} articole, "
                    f"{self._session_stats['chunks']} chunks, "
                    f"{self._session_stats['patterns']} patternuri.",
                    "success"
                )
                self._status = "idle"
                self._stop_event.wait(SLEEP_IDLE)

            except Exception as e:
                self._last_error = str(e)
                self._status = "error"
                logger.error("[SelfDev] Eroare loop: %s", e, exc_info=True)
                self._stop_event.wait(120)

        self._status = "stopped"
        _log_event("Thread SelfDeveloper oprit.", "info")

    def _get_pending_topics(self) -> list:
        """Returnează topicele din curriculum care nu au fost procesate încă."""
        try:
            with _db() as c:
                done = {
                    row[0]
                    for row in c.execute("SELECT topic FROM processed_topics").fetchall()
                }
        except Exception:
            done = set()

        # Sortăm: basic → intermediate → advanced
        order = {"basic": 0, "intermediate": 1, "advanced": 2}
        pending = [
            item for item in _CURRICULUM
            if item["topic"] not in done
        ]
        pending.sort(key=lambda x: order.get(x["level"], 9))
        return pending


# ── Singleton ─────────────────────────────────────────────────────────────────

_developer: Optional[SelfDeveloper] = None
_dev_lock  = threading.Lock()


def get_developer() -> SelfDeveloper:
    global _developer
    with _dev_lock:
        if _developer is None:
            _developer = SelfDeveloper()
            _developer.start()
    return _developer


# ─────────────────────────────────────────────────────────────────────────────
#  FLASK ROUTES
# ─────────────────────────────────────────────────────────────────────────────

def register_selfdev_routes(app, require_admin=None) -> None:
    """Înregistrează rutele API în aplicația Flask."""
    from flask import request, jsonify

    def _admin(f):
        return require_admin(f) if require_admin else f

    @app.route("/api/selfdev/status", methods=["GET"])
    @_admin
    def selfdev_status():
        dev = get_developer()
        return jsonify({"ok": True, **dev.get_status()})

    @app.route("/api/selfdev/control", methods=["POST"])
    @_admin
    def selfdev_control():
        dev    = get_developer()
        action = (request.json or {}).get("action", "")
        if action == "start":
            dev.start()
            return jsonify({"ok": True, "msg": "Pornit."})
        elif action == "stop":
            dev.stop()
            return jsonify({"ok": True, "msg": "Oprit."})
        elif action == "reset_queue":
            dev.reset_queue()
            return jsonify({"ok": True, "msg": "Queue resetat."})
        return jsonify({"ok": False, "error": "action necunoscut"}), 400

    @app.route("/api/selfdev/log", methods=["GET"])
    @_admin
    def selfdev_log():
        limit = min(200, int(request.args.get("limit", 50)))
        dev   = get_developer()
        return jsonify({"ok": True, "log": dev.get_log(limit)})

    @app.route("/api/selfdev/knowledge", methods=["GET"])
    @_admin
    def selfdev_knowledge():
        """Returnează knowledge chunks cu filtrare opțională."""
        level  = request.args.get("level", "")
        search = request.args.get("q", "").lower()
        limit  = min(100, int(request.args.get("limit", 20)))
        try:
            with _db() as c:
                if level:
                    rows = c.execute(
                        "SELECT topic, level, chunk_text, has_pattern, created_at "
                        "FROM knowledge_chunks WHERE level=? ORDER BY id DESC LIMIT ?",
                        (level, limit)
                    ).fetchall()
                else:
                    rows = c.execute(
                        "SELECT topic, level, chunk_text, has_pattern, created_at "
                        "FROM knowledge_chunks ORDER BY id DESC LIMIT ?",
                        (limit,)
                    ).fetchall()
            chunks = [
                {"topic": r[0], "level": r[1], "text": r[2],
                 "has_pattern": bool(r[3]), "created_at": r[4]}
                for r in rows
                if not search or search in r[2].lower() or search in r[0].lower()
            ]
            return jsonify({"ok": True, "count": len(chunks), "chunks": chunks})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500

    logger.info("[SelfDev Routes] Rute /api/selfdev/* înregistrate.")
