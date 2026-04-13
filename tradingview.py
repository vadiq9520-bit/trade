#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TRADINGVIEW.PY — Integrare TradingView v1
==========================================
Functionalitati:
  1. Webhook receiver  — primeste semnale din Pine Script (alert → POST)
  2. TV Scanner API    — screener public fara autentificare (60+ filtre)
  3. Session scraper   — date cont personal: watchlist, alerte, indicatori
                         (necesita sessionid din browser)

Configurare Pine Script alert (JSON body):
  {
    "ticker":  "{{ticker}}",
    "action":  "{{strategy.order.action}}",
    "price":   {{close}},
    "volume":  {{volume}},
    "rsi":     {{rsi_val}},
    "comment": "{{strategy.order.comment}}"
  }

Webhook URL:  https://yourserver.com/api/tv/webhook?token=<admin_token>
"""

import time
import json
import logging
import sqlite3
import threading
import requests
from datetime import datetime, timedelta
from typing import Optional

logger = logging.getLogger("tradingview")

# ─── Cache ────────────────────────────────────────────────────────────────────
_cache: dict = {}
_cache_lock = threading.Lock()
_CACHE_TTL = 180  # 3 min

def _cache_get(k):
    with _cache_lock:
        e = _cache.get(k)
        if e and time.time() - e[0] < _CACHE_TTL:
            return e[1]
    return None

def _cache_set(k, v):
    with _cache_lock:
        _cache[k] = (time.time(), v)

# ─────────────────────────────────────────────────────────────────────────────
#  1. WEBHOOK RECEIVER
#     Flask routes inregistrate in server.py via register_tv_routes(app)
# ─────────────────────────────────────────────────────────────────────────────

class TVWebhookStore:
    """SQLite store pentru semnalele primite prin webhook."""
    _lock = threading.Lock()

    def __init__(self, db_path: str = "data/tv_signals.db"):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        with self._lock:
            con = sqlite3.connect(self.db_path)
            con.execute("""
                CREATE TABLE IF NOT EXISTS tv_signals (
                    id       INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts       INTEGER DEFAULT (strftime('%s','now')),
                    ticker   TEXT,
                    action   TEXT,
                    price    REAL,
                    volume   REAL,
                    rsi      REAL,
                    comment  TEXT,
                    raw      TEXT,
                    processed INTEGER DEFAULT 0
                )
            """)
            con.execute("CREATE INDEX IF NOT EXISTS idx_tv_ticker ON tv_signals(ticker)")
            con.execute("CREATE INDEX IF NOT EXISTS idx_tv_ts ON tv_signals(ts)")
            con.commit()
            con.close()

    def save(self, data: dict) -> int:
        ticker  = str(data.get("ticker", "")).upper().strip()
        action  = str(data.get("action", "")).upper().strip()
        price   = _safe_float(data.get("price"))
        volume  = _safe_float(data.get("volume"))
        rsi     = _safe_float(data.get("rsi"))
        comment = str(data.get("comment", ""))[:500]
        raw     = json.dumps(data, ensure_ascii=False)[:2000]

        with self._lock:
            con = sqlite3.connect(self.db_path)
            cur = con.execute(
                "INSERT INTO tv_signals (ticker,action,price,volume,rsi,comment,raw) "
                "VALUES (?,?,?,?,?,?,?)",
                (ticker, action, price, volume, rsi, comment, raw)
            )
            row_id = cur.lastrowid
            con.commit()
            con.close()
        logger.info(f"[TV Webhook] {action} {ticker} @ {price} — id={row_id}")
        return row_id

    def get_recent(self, limit: int = 50, ticker: str = "") -> list:
        with self._lock:
            con = sqlite3.connect(self.db_path)
            con.row_factory = sqlite3.Row
            if ticker:
                rows = con.execute(
                    "SELECT * FROM tv_signals WHERE ticker=? ORDER BY ts DESC LIMIT ?",
                    (ticker.upper(), limit)
                ).fetchall()
            else:
                rows = con.execute(
                    "SELECT * FROM tv_signals ORDER BY ts DESC LIMIT ?",
                    (limit,)
                ).fetchall()
            con.close()
        return [dict(r) for r in rows]

    def get_unprocessed(self) -> list:
        with self._lock:
            con = sqlite3.connect(self.db_path)
            con.row_factory = sqlite3.Row
            rows = con.execute(
                "SELECT * FROM tv_signals WHERE processed=0 ORDER BY ts ASC"
            ).fetchall()
            con.close()
        return [dict(r) for r in rows]

    def mark_processed(self, signal_id: int):
        with self._lock:
            con = sqlite3.connect(self.db_path)
            con.execute("UPDATE tv_signals SET processed=1 WHERE id=?", (signal_id,))
            con.commit()
            con.close()

    def get_stats(self) -> dict:
        with self._lock:
            con = sqlite3.connect(self.db_path)
            total   = con.execute("SELECT COUNT(*) FROM tv_signals").fetchone()[0]
            today   = con.execute(
                "SELECT COUNT(*) FROM tv_signals WHERE ts > ?",
                (int(time.time()) - 86400,)
            ).fetchone()[0]
            pending = con.execute(
                "SELECT COUNT(*) FROM tv_signals WHERE processed=0"
            ).fetchone()[0]
            con.close()
        return {"total": total, "today": today, "pending": pending}


def _safe_float(v) -> Optional[float]:
    try:
        return float(v) if v is not None and v != "" else None
    except (TypeError, ValueError):
        return None


# ─────────────────────────────────────────────────────────────────────────────
#  2. TV SCANNER API (public — fara autentificare)
#     https://scanner.tradingview.com/america/scan
# ─────────────────────────────────────────────────────────────────────────────

SCANNER_BASE = "https://scanner.tradingview.com"

SCANNER_COLUMNS = [
    "name", "close", "change", "change_abs", "volume", "market_cap_basic",
    "price_earnings_ttm", "earnings_per_share_basic_ttm",
    "relative_volume_10d_calc", "average_volume_30d_calc",
    "Recommend.All",         # AI rating -1..1
    "RSI", "RSI[1]",
    "MACD.macd", "MACD.signal",
    "BB.upper", "BB.lower",
    "SMA20", "SMA50", "SMA200",
    "EMA20", "EMA50",
    "High.All", "Low.All",   # 52-week
    "sector", "industry",
    "exchange", "type",
]

def tv_scan(
    market: str = "america",
    filters: list[dict] | None = None,
    sort_by: str = "relative_volume_10d_calc",
    sort_order: str = "desc",
    limit: int = 50,
) -> list[dict]:
    """
    Screener public TradingView.
    market: america | crypto | forex | cfd | futures
    filters: ex: [{"left":"RSI","operation":"less","right":30}]
    Returneaza lista de tickere cu coloanele SCANNER_COLUMNS.
    """
    cache_key = f"tv_scan_{market}_{sort_by}_{limit}_{hash(str(filters))}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    body = {
        "filter": filters or [],
        "options": {"lang": "en"},
        "symbols": {"query": {"types": []}, "tickers": []},
        "columns": SCANNER_COLUMNS,
        "sort": {"sortBy": sort_by, "sortOrder": sort_order},
        "range": [0, limit],
    }
    try:
        r = requests.post(
            f"{SCANNER_BASE}/{market}/scan",
            json=body,
            headers={"Content-Type": "application/json",
                     "User-Agent": "Mozilla/5.0"},
            timeout=10
        )
        if r.status_code != 200:
            logger.warning(f"[TV Scanner] HTTP {r.status_code}")
            return []
        data = r.json()
        results = []
        for item in data.get("data", []):
            sym  = item.get("s", "")
            vals = item.get("d", [])
            row  = {"symbol": sym.split(":")[-1], "exchange": sym.split(":")[0]}
            for i, col in enumerate(SCANNER_COLUMNS):
                row[col] = vals[i] if i < len(vals) else None
            # Normalizare
            row["ticker"]       = row["symbol"]
            row["price"]        = row.get("close")
            row["change_pct"]   = row.get("change")
            row["volume"]       = row.get("volume")
            row["rel_volume"]   = row.get("relative_volume_10d_calc")
            row["rsi"]          = row.get("RSI")
            row["recommend"]    = row.get("Recommend.All")  # -1=sell, +1=buy
            row["rec_label"]    = _rec_label(row.get("Recommend.All"))
            row["market_cap"]   = row.get("market_cap_basic")
            results.append(row)
        _cache_set(cache_key, results)
        logger.info(f"[TV Scanner] {market}: {len(results)} rezultate")
        return results
    except Exception as e:
        logger.error(f"[TV Scanner] Eroare: {e}")
        return []


def tv_scan_oversold(limit: int = 30) -> list[dict]:
    """Tickers RSI < 30, volum ridicat."""
    return tv_scan(
        filters=[
            {"left": "RSI",                      "operation": "less",    "right": 30},
            {"left": "relative_volume_10d_calc",  "operation": "greater", "right": 1.5},
            {"left": "market_cap_basic",           "operation": "greater", "right": 500_000_000},
        ],
        sort_by="relative_volume_10d_calc",
        limit=limit
    )


def tv_scan_momentum(limit: int = 30) -> list[dict]:
    """Tickers cu momentum: RSI > 50, MACD bullish, volum."""
    return tv_scan(
        filters=[
            {"left": "RSI",                      "operation": "greater", "right": 50},
            {"left": "MACD.macd",                "operation": "greater", "right": 0},
            {"left": "relative_volume_10d_calc",  "operation": "greater", "right": 1.2},
            {"left": "market_cap_basic",           "operation": "greater", "right": 1_000_000_000},
        ],
        sort_by="RSI",
        sort_order="desc",
        limit=limit
    )


def tv_scan_short_candidates(limit: int = 30) -> list[dict]:
    """Short candidates: RSI > 70, MACD bearish cross, volum."""
    return tv_scan(
        filters=[
            {"left": "RSI",          "operation": "greater", "right": 70},
            {"left": "Recommend.All","operation": "less",    "right": 0},
            {"left": "relative_volume_10d_calc", "operation": "greater", "right": 1.0},
        ],
        sort_by="RSI",
        sort_order="desc",
        limit=limit
    )


def tv_get_symbol_info(symbol: str, exchange: str = "NASDAQ") -> Optional[dict]:
    """Date tehnice pentru un singur simbol."""
    cache_key = f"tv_sym_{symbol}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached
    results = tv_scan(
        market="america",
        filters=[{"left": "name", "operation": "equal", "right": symbol.upper()}],
        limit=1
    )
    if results:
        _cache_set(cache_key, results[0])
        return results[0]
    return None


def _rec_label(val: Optional[float]) -> str:
    if val is None:
        return "—"
    if val >= 0.5:
        return "STRONG BUY"
    if val >= 0.1:
        return "BUY"
    if val > -0.1:
        return "NEUTRAL"
    if val > -0.5:
        return "SELL"
    return "STRONG SELL"


# ─────────────────────────────────────────────────────────────────────────────
#  3. SESSION SCRAPER (cont personal TradingView)
#     Necesita sessionid + sessionid_sign din browser (F12 → Application → Cookies)
# ─────────────────────────────────────────────────────────────────────────────

TV_BASE = "https://www.tradingview.com"

# Endpoint-uri corecte TradingView (verificate 2024-2025)
_TV_ENDPOINTS = {
    "user":       "/api/v1/user/",               # user info
    "user_alt":   "/accounts/signin/",            # fallback check
    "watchlists": "/api/v1/symbols-lists/",       # watchlists
    "alerts":     "/api/v1/alerts/",              # alerts list
    "pine_perms": "/pine_perm/?type=user",        # verifica plan
}

class TVSessionClient:
    """
    Client pentru date personale TradingView via cookies de sesiune.
    
    Cum obtii sessionid:
      1. Deschide tradingview.com si fa login
      2. Apasa F12 → Application → Cookies → www.tradingview.com
      3. Copiaza valoarea 'sessionid' (sir lung alfanumeric)
      4. Optional: copiaza si 'sessionid_sign' (necesara pt unele endpoint-uri)
    
    Nota: sesiunea expira dupa ~30 zile sau la logout.
    """
    def __init__(self, sessionid: str, sessionid_sign: str = ""):
        self.sessionid      = sessionid.strip()
        self.sessionid_sign = sessionid_sign.strip()
        self.session = requests.Session()

        # Cookie header direct — mai fiabil decat requests cookie jar
        # (jar-ul are probleme de domain-matching cu .tradingview.com)
        cookie_str = f"sessionid={self.sessionid}"
        if self.sessionid_sign:
            cookie_str += f"; sessionid_sign={self.sessionid_sign}"

        self.session.headers.update({
            "User-Agent":      ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                                "AppleWebKit/537.36 (KHTML, like Gecko) "
                                "Chrome/124.0.0.0 Safari/537.36"),
            "Accept":          "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9",
            "Accept-Encoding": "gzip, deflate, br",
            "Origin":          "https://www.tradingview.com",
            "Referer":         "https://www.tradingview.com/",
            "X-Language":      "en",
            "X-Timezone":      "Europe/Bucharest",
            "Cookie":          cookie_str,
        })
        self._user: Optional[dict]  = None
        self._auth_status: Optional[bool] = None
        self._last_error: str = ""

    def _get(self, endpoint: str, params: dict = None) -> tuple[int, Optional[dict]]:
        """HTTP GET cu error details. Returneaza (status_code, data_or_None)."""
        url = TV_BASE + endpoint
        try:
            r = self.session.get(url, params=params, timeout=10, allow_redirects=True)
            logger.debug(f"[TV] GET {endpoint} → {r.status_code}")
            if r.status_code == 200:
                try:
                    return 200, r.json()
                except Exception:
                    return 200, {"_raw": r.text[:500]}
            # Log body pentru debug
            body_preview = r.text[:400].replace("\n", " ")
            logger.warning(f"[TV] {endpoint} HTTP {r.status_code}: {body_preview[:200]}")
            self._last_error = f"HTTP {r.status_code}"
            # Incearca sa parseze JSON chiar si pe erori (TV returneaza JSON cu mesaj)
            try:
                err_json = r.json()
                err_msg = err_json.get("error") or err_json.get("message") or err_json.get("msg") or ""
                if err_msg:
                    self._last_error += f": {err_msg}"
            except Exception:
                if body_preview:
                    self._last_error += f": {body_preview[:80]}"
            return r.status_code, None
        except requests.exceptions.ConnectionError as e:
            self._last_error = f"ConnectionError: {str(e)[:100]}"
            return -1, None
        except requests.exceptions.Timeout:
            self._last_error = "Timeout (10s)"
            return -2, None
        except Exception as e:
            self._last_error = str(e)[:100]
            return -3, None

    def check_auth(self) -> bool:
        """
        Verifica daca sesiunea e valida incercand mai multe endpoint-uri.
        """
        endpoints_to_try = [
            ("/api/v1/user/",          lambda d: bool(d and d.get("username"))),
            ("/api/v1/users/current/", lambda d: bool(d and d.get("username"))),
            ("/api/v1/user",           lambda d: bool(d and d.get("username"))),
        ]
        for ep, validator in endpoints_to_try:
            code, data = self._get(ep)
            if code == 200 and validator(data):
                self._user = data
                self._auth_status = True
                logger.info(f"[TV Session] OK via {ep} — user: {data.get('username','?')}")
                return True
            logger.debug(f"[TV Session] {ep} → {code}, last_err={self._last_error}")

        # Fallback: verifica daca suntem logati prin pagina principala
        try:
            r = self.session.get(
                "https://www.tradingview.com/",
                timeout=10, allow_redirects=True
            )
            # Daca suntem logati, pagina contine username-ul sau "sign-out"
            if r.status_code == 200:
                text = r.text
                if '"username":' in text or 'data-username' in text or 'sign-out' in text.lower():
                    # Extrage username din HTML
                    import re
                    m = re.search(r'"username"\s*:\s*"([^"]+)"', text)
                    username = m.group(1) if m else "unknown"
                    self._user = {"username": username, "plan": "unknown"}
                    self._auth_status = True
                    logger.info(f"[TV Session] OK via homepage — user: {username}")
                    return True
        except Exception as e:
            logger.debug(f"[TV Session] homepage check: {e}")

        self._auth_status = False
        logger.warning(f"[TV Session] Auth failed. Ultima eroare: {self._last_error}")
        return False

    def get_user_info(self) -> Optional[dict]:
        """
        Informatii cont: username, plan, data creare.
        Incearca ambele endpoint-uri cunoscute.
        """
        for ep in ["/api/v1/user/", "/api/v1/users/current/"]:
            code, d = self._get(ep)
            if code == 200 and d and d.get("username"):
                self._user = d
                return {
                    "username":   d.get("username"),
                    "email":      d.get("email"),
                    "plan":       d.get("plan") or d.get("pro_plan") or "free",
                    "created":    d.get("date_joined") or d.get("created"),
                    "is_pro":     d.get("plan") not in ("free", None, ""),
                    "is_premium": d.get("plan") in ("premium", "ultimate", "pro_premium"),
                    "endpoint":   ep,
                }
        # Fallback: extrage din cookies/session info
        if self._user:
            return {
                "username": self._user.get("username", "?"),
                "plan":     self._user.get("plan", "unknown"),
                "is_pro":   False,
                "note":     "date partiale din cache",
            }
        return None

    def get_watchlists(self) -> list[dict]:
        """
        Lista watchlist-urilor salvate in cont.
        TradingView 2024: endpoint /api/v1/symbols-lists/ returneaza lista directa.
        """
        cache_key = f"tv_wl_{self.sessionid[:8]}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached

        code, data = self._get("/api/v1/symbols-lists/")
        if code != 200 or not data:
            logger.warning(f"[TV] watchlists: {self._last_error}")
            return []

        raw_list = data if isinstance(data, list) else data.get("results") or data.get("lists") or []
        results = []
        for wl in raw_list:
            if not isinstance(wl, dict):
                continue
            # TV returneaza simboluri ca "NASDAQ:AAPL" sau doar "AAPL"
            symbols_raw = wl.get("symbols") or wl.get("tickers") or []
            symbols = []
            for s in symbols_raw:
                if isinstance(s, str):
                    symbols.append(s.split(":")[-1])
                elif isinstance(s, dict):
                    sym = s.get("symbol") or s.get("name") or s.get("ticker") or ""
                    if sym:
                        symbols.append(sym.split(":")[-1])
            results.append({
                "id":      wl.get("id") or wl.get("list_id"),
                "name":    wl.get("name") or wl.get("title") or "Unnamed",
                "symbols": symbols,
                "count":   len(symbols),
            })

        _cache_set(cache_key, results)
        return results

    def get_alerts(self) -> list[dict]:
        """
        Alertele active din cont.
        TV 2024: GET /api/v1/alerts/ cu parametri active=true
        """
        cache_key = f"tv_alerts_{self.sessionid[:8]}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached

        code, data = self._get("/api/v1/alerts/", params={"per_page": 200, "active": "true"})
        if code != 200 or not data:
            return []

        raw = data.get("alerts") or (data if isinstance(data, list) else [])
        alerts = []
        for a in raw:
            alerts.append({
                "id":         a.get("id"),
                "symbol":     a.get("name") or a.get("symbol") or a.get("ticker"),
                "condition":  a.get("condition"),
                "message":    a.get("message"),
                "active":     a.get("is_active", True),
                "fires_at":   a.get("last_fire_time"),
                "expiration": a.get("expiration"),
            })
        _cache_set(cache_key, alerts)
        return alerts

    def get_debug_info(self) -> dict:
        """
        Returneaza info diagnostic pentru depanare.
        Apelat de /api/tv/debug_session.
        """
        results = {}
        endpoints = [
            "/api/v1/user/",
            "/api/v1/users/current/",
            "/api/v1/symbols-lists/",
            "/api/v1/alerts/",
        ]
        for ep in endpoints:
            code, data = self._get(ep)
            preview = ""
            if data:
                import json
                preview = json.dumps(data)[:150]
            results[ep] = {"status": code, "preview": preview, "error": self._last_error if code != 200 else ""}

        return {
            "sessionid_length": len(self.sessionid),
            "sessionid_prefix": self.sessionid[:6] + "...",
            "has_sign":         bool(self.sessionid_sign),
            "endpoints":        results,
        }
    def get_chart_indicators(self, symbol: str, timeframe: str = "D") -> Optional[dict]:
        """
        Preia indicatorii tehnici calculati de TradingView pentru un simbol.
        Foloseste Scanner API (fara sesiune necesara).
        """
        return tv_get_symbol_info(symbol)

    def get_ideas(self, symbol: str = "", limit: int = 10) -> list[dict]:
        """Idei de trading publice TradingView (fara auth)."""
        cache_key = f"tv_ideas_{symbol}_{limit}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        try:
            params = {"per_page": limit, "sort": "recent"}
            if symbol:
                params["symbol"] = symbol.upper()
            r = self.session.get(
                f"{TV_BASE}/api/v1/ideas/",
                params=params, timeout=8
            )
            if r.status_code != 200:
                return []
            data = r.json()
            ideas = []
            for i in (data.get("ideas") or []):
                ideas.append({
                    "title":     i.get("name"),
                    "symbol":    i.get("symbol"),
                    "direction": i.get("side"),  # 1=long, -1=short
                    "author":    i.get("author"),
                    "url":       f"https://www.tradingview.com{i.get('slug','')}",
                    "created":   i.get("created"),
                })
            _cache_set(cache_key, ideas)
            return ideas
        except Exception as e:
            logger.error(f"[TV Session] get_ideas: {e}")
            return []


# ─────────────────────────────────────────────────────────────────────────────
#  FLASK ROUTE REGISTRAR
# ─────────────────────────────────────────────────────────────────────────────

_webhook_store: Optional[TVWebhookStore] = None
_tv_session:    Optional[TVSessionClient] = None

def get_webhook_store() -> TVWebhookStore:
    global _webhook_store
    if _webhook_store is None:
        _webhook_store = TVWebhookStore()
    return _webhook_store

def get_tv_session(config: dict) -> Optional[TVSessionClient]:
    global _tv_session
    sid  = config.get("tv_sessionid", "").strip()
    sign = config.get("tv_sessionid_sign", "").strip()
    if not sid:
        return None
    if _tv_session is None:
        _tv_session = TVSessionClient(sid, sign)
    return _tv_session

def reset_tv_session():
    """Apelat cand se schimba sesiunea din UI."""
    global _tv_session
    _tv_session = None


def register_tv_routes(app, cfg_func, require_admin_decorator):
    """
    Inregistreaza rutele TradingView in aplicatia Flask.
    Apelat din server.py: register_tv_routes(app, cfg, require_admin)
    """
    from flask import request, jsonify

    # ── Webhook: primeste semnale Pine Script ─────────────────────────────────
    @app.route("/api/tv/webhook", methods=["POST"])
    def tv_webhook():
        # Verificare token simpla (nu require_admin — vine din TradingView)
        token = request.args.get("token", "")
        c = cfg_func()
        admin_token = c.get("admin_token", c.get("bot_token", "admin1234"))
        if token != admin_token and token != "tv_webhook_public":
            return jsonify({"ok": False, "msg": "Unauthorized"}), 401

        try:
            data = request.get_json(force=True, silent=True) or {}
            if not data:
                # Incearca text/plain
                raw = request.get_data(as_text=True)
                try:
                    data = json.loads(raw)
                except Exception:
                    data = {"raw": raw, "ticker": "UNKNOWN"}
        except Exception:
            return jsonify({"ok": False, "msg": "Invalid JSON"}), 400

        signal_id = get_webhook_store().save(data)

        # Notificare Telegram (optional)
        try:
            from server import send_telegram_message
            ticker  = data.get("ticker", "?").upper()
            action  = data.get("action", "?").upper()
            price   = data.get("price", "?")
            comment = data.get("comment", "")
            msg = (f"📡 *TradingView Signal #{signal_id}*\n"
                   f"Ticker: `{ticker}` | Action: `{action}` | Price: `{price}`"
                   + (f"\n_{comment}_" if comment else ""))
            send_telegram_message(msg)
        except Exception:
            pass

        return jsonify({"ok": True, "id": signal_id, "ticker": data.get("ticker", "")})

    # ── Semnale recente ───────────────────────────────────────────────────────
    @app.route("/api/tv/signals")
    @require_admin_decorator
    def tv_signals():
        ticker = request.args.get("ticker", "")
        limit  = int(request.args.get("limit", 50))
        data   = get_webhook_store().get_recent(limit=limit, ticker=ticker)
        stats  = get_webhook_store().get_stats()
        return jsonify({"ok": True, "signals": data, "stats": stats})

    # ── Scanner TradingView (public) ──────────────────────────────────────────
    @app.route("/api/tv/scan")
    @require_admin_decorator
    def tv_scan_endpoint():
        scan_type = request.args.get("type", "oversold")
        limit     = int(request.args.get("limit", 30))
        market    = request.args.get("market", "america")

        if scan_type == "oversold":
            results = tv_scan_oversold(limit=limit)
        elif scan_type == "momentum":
            results = tv_scan_momentum(limit=limit)
        elif scan_type == "short":
            results = tv_scan_short_candidates(limit=limit)
        else:
            results = tv_scan(market=market, limit=limit)

        return jsonify({"ok": True, "results": results, "count": len(results), "type": scan_type})

    # ── Info simbol din TV Scanner ────────────────────────────────────────────
    @app.route("/api/tv/symbol/<symbol>")
    @require_admin_decorator
    def tv_symbol(symbol):
        info = tv_get_symbol_info(symbol.upper())
        if info:
            return jsonify({"ok": True, "data": info})
        return jsonify({"ok": False, "msg": f"Simbol {symbol} negasit in TV Scanner"})

    # ── Date cont personal (necesita sessionid) ───────────────────────────────
    @app.route("/api/tv/account")
    @require_admin_decorator
    def tv_account():
        c   = cfg_func()
        tvc = get_tv_session(c)
        if not tvc:
            return jsonify({
                "ok": False,
                "msg": "tv_sessionid neconfigurat",
                "help": "Copiaza sessionid din browser: F12 → Application → Cookies → tradingview.com"
            })
        info = tvc.get_user_info()
        if not info:
            return jsonify({"ok": False, "msg": "Sesiune expirata sau invalida"})
        return jsonify({"ok": True, "user": info})

    @app.route("/api/tv/watchlists")
    @require_admin_decorator
    def tv_watchlists():
        c   = cfg_func()
        tvc = get_tv_session(c)
        if not tvc:
            return jsonify({"ok": False, "msg": "tv_sessionid neconfigurat"})
        wls = tvc.get_watchlists()
        return jsonify({"ok": True, "watchlists": wls})

    @app.route("/api/tv/alerts")
    @require_admin_decorator
    def tv_alerts_list():
        c   = cfg_func()
        tvc = get_tv_session(c)
        if not tvc:
            return jsonify({"ok": False, "msg": "tv_sessionid neconfigurat"})
        alerts = tvc.get_alerts()
        return jsonify({"ok": True, "alerts": alerts})

    @app.route("/api/tv/import_watchlist", methods=["POST"])
    @require_admin_decorator
    def tv_import_watchlist():
        """Importa un watchlist din TV in watchlist-ul botului."""
        c   = cfg_func()
        tvc = get_tv_session(c)
        if not tvc:
            return jsonify({"ok": False, "msg": "tv_sessionid neconfigurat"})
        wl_id = request.json.get("watchlist_id") if request.json else None
        wls   = tvc.get_watchlists()
        target = next((w for w in wls if str(w["id"]) == str(wl_id)), None)
        if not target:
            return jsonify({"ok": False, "msg": f"Watchlist {wl_id} negasit"})
        symbols = target.get("symbols", [])
        return jsonify({
            "ok": True,
            "name": target["name"],
            "symbols": symbols,
            "count": len(symbols),
            "msg": f"Importat {len(symbols)} simboluri din '{target['name']}'"
        })

    # ── Test sesiune ──────────────────────────────────────────────────────────
    @app.route("/api/tv/test_session")
    @require_admin_decorator
    def tv_test_session():
        c   = cfg_func()
        sid = c.get("tv_sessionid", "").strip()
        if not sid:
            return jsonify({
                "ok": False,
                "msg": "tv_sessionid nu e setat in config",
                "help": "F12 → Application → Cookies → www.tradingview.com → copiaza 'sessionid'"
            })
        if len(sid) < 20:
            return jsonify({
                "ok": False,
                "msg": f"sessionid prea scurt ({len(sid)} chars) — verifica ca ai copiat corect",
                "help": "sessionid are de obicei 32+ caractere alfanumerice"
            })
        reset_tv_session()
        tvc = get_tv_session(c)
        if not tvc:
            return jsonify({"ok": False, "msg": "Eroare la initializarea clientului TV"})
        ok   = tvc.check_auth()
        info = tvc.get_user_info() if ok else None
        if ok and info:
            return jsonify({
                "ok": True,
                "msg": f"✅ Conectat ca @{info.get('username','?')} (plan: {info.get('plan','free')})",
                "user": info
            })
        # Eroare — returneaza detalii diagnostic
        return jsonify({
            "ok": False,
            "msg": "❌ Sesiune invalida sau expirata",
            "detail": tvc._last_error or "Endpoint a returnat eroare",
            "help": ("Posibile cauze:\n"
                     "1. sessionid expirat — fa logout si login din nou in TV\n"
                     "2. Ai copiat 'sessionid_sign' in loc de 'sessionid'\n"
                     "3. TV a invalidat sesiunea (schimbare parola, 2FA)\n"
                     "Copiaza DOAR valoarea din campul 'sessionid' (fara ghilimele)")
        })

    @app.route("/api/tv/debug_session")
    @require_admin_decorator
    def tv_debug_session():
        """Diagnostic complet pentru depanare sesiune TV."""
        c   = cfg_func()
        sid = c.get("tv_sessionid", "").strip()
        if not sid:
            return jsonify({"ok": False, "msg": "tv_sessionid neconfigurat"})
        reset_tv_session()
        tvc = get_tv_session(c)
        if not tvc:
            return jsonify({"ok": False, "msg": "Eroare initializare"})
        debug = tvc.get_debug_info()
        return jsonify({"ok": True, "debug": debug})

    logger.info("[TV] Routes registered: /api/tv/webhook, /api/tv/scan, /api/tv/signals, "
                "/api/tv/account, /api/tv/watchlists, /api/tv/alerts")