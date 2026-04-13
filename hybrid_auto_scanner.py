#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
HYBRID_AUTO_SCANNER.PY — Scanare Automată cu Hybrid AI
=======================================================
Rulează periodic și analizează automat tickerele candidate cu cei 3 agenți AI.

Flux:
  1. Citește candidați din scan_results (screener.db) sortați după ai_score
  2. Citește candidați din watchlist (user_commands.db)
  3. Generează SHORT candidați noi (overbought: RSI>70, gap up, volum ridicat)
  4. Sortează: SHORT first (raport 3:1 față de LONG)
  5. Rulează Hybrid AI pe fiecare ticker (paralel, max 3 simultan)
  6. Trimite rezultatele grupate pe Telegram (SHORT group → LONG group)
  7. Auto-execută dacă conf >= threshold și auto_execute = true

Config (data/hybrid_auto_scan.json):
  enabled          - pornit/oprit
  interval_min     - interval între scanări (default 30 min)
  max_short        - max tickere SHORT per scanare (default 6)
  max_long         - max tickere LONG per scanare (default 2)
  min_ai_score     - scor minim din scan_results pentru includere (default 55)
  min_hybrid_conf  - confidence minim pentru notificare (default 60)
  auto_execute     - execuție automată via Alpaca (default false)
  dedupe_hours     - nu re-analiza un ticker din ultimele N ore (default 3)
  scan_age_hours   - folosește scan_results din ultimele N ore (default 6)
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from typing import List, Optional, Tuple

logger = logging.getLogger("hybrid_auto_scanner")

BASE_DIR    = os.path.dirname(os.path.abspath(__file__))
CONFIG_FILE = os.path.join(BASE_DIR, "data", "hybrid_auto_scan.json")
SCAN_DB     = os.path.join(BASE_DIR, "data", "screener.db")
CUSTOM_DB   = os.path.join(BASE_DIR, "data", "screener_patterns.db")
CMD_DB      = os.path.join(BASE_DIR, "user_commands.db")
HYBRID_DB   = os.path.join(BASE_DIR, "data", "hybrid_decisions.db")

os.makedirs(os.path.join(BASE_DIR, "data"), exist_ok=True)

# Importuri opționale (folosite în _find_short_candidates_yfinance)
try:
    import yfinance as _yf
    import pandas as _pd
    _YF_OK = True
except ImportError:
    _YF_OK = False

# Import hibrid bot — lazy la primul apel
try:
    from hybrid_trader import get_hybrid_bot as _get_hybrid_bot
except ImportError:
    _get_hybrid_bot = None

# ─── Sort key reutilizabil: SHORT first, confidence descendent ────────────────
_RESULT_SORT_KEY = lambda r: (
    0 if r.get("direction") in ("BEARISH", "SHORT") else 1,
    -r.get("confidence", 0),
)

# ─── Universe predefinit pentru candidați SHORT ───────────────────────────────
_SHORT_UNIVERSE = [
    "AAPL","MSFT","NVDA","AMZN","GOOGL","META","TSLA","AMD","AVGO","ORCL",
    "QCOM","MU","LRCX","KLAC","AMAT","MRVL","SMCI","ARM","INTC","TXN",
    "CRM","ADBE","SNOW","PLTR","PANW","CRWD","ZS","NET","DDOG","MDB",
    "COST","WMT","TGT","HD","LOW","NKE","SBUX","MCD","CMG",
    "JPM","BAC","GS","MS","V","MA","PYPL","SQ","COIN",
    "XOM","CVX","OXY","DVN","FCX","NEM","CLF",
]

_DEFAULT_CONFIG = {
    "enabled":           False,
    "interval_min":      30,
    "max_short":         6,
    "max_long":          2,
    "min_ai_score":      55,
    "min_hybrid_conf":   60,
    "auto_execute":      False,
    "auto_watchlist":    True,
    "dedupe_hours":      3,
    "scan_age_hours":    6,
    "notify_all":        True,
    "notify_short_only": False,
}


# ───────────────────────────────────────────────────────────────────��─────────
#  CONFIG
# ─────────────────────────────────────────────────────────────────────────────

def _load_cfg() -> dict:
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, encoding="utf-8") as f:
                saved = json.load(f)
            return {**_DEFAULT_CONFIG, **saved}
        except Exception:
            pass
    return dict(_DEFAULT_CONFIG)


def _save_cfg(cfg: dict) -> None:
    try:
        os.makedirs(os.path.dirname(CONFIG_FILE), exist_ok=True)
        with open(CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump(cfg, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.warning(f"[AutoScan] save_cfg: {e}")


# ─────────────────────────────────────────────────────────────────────────────
#  FETCH CANDIDAȚI DIN BAZE DE DATE
# ────────────────────────────────────────────────��────────────────────────────

def _recently_analyzed(tickers: List[str], hours: float) -> set:
    """Returnează subsetul din `tickers` deja analizat în ultimele `hours` ore."""
    if not tickers or not os.path.exists(HYBRID_DB):
        return set()
    cutoff = (datetime.utcnow() - timedelta(hours=hours)).strftime("%Y-%m-%d %H:%M:%S")
    placeholders = ",".join("?" * len(tickers))
    try:
        with sqlite3.connect(HYBRID_DB, timeout=5) as c:
            rows = c.execute(
                f"SELECT DISTINCT symbol FROM hybrid_decisions "
                f"WHERE ts >= ? AND symbol IN ({placeholders})",
                [cutoff, *tickers],
            ).fetchall()
        return {r[0] for r in rows}
    except Exception:
        return set()


def _fetch_from_scan_results(
    max_short: int, max_long: int, min_score: float, age_hours: float
) -> Tuple[List[str], List[str]]:
    """
    Citește tickerele cu ai_score >= min_score din scan_results (screener.db).
    Heuristic SHORT: RSI>65, sau creștere de preț >3%, sau gap premarket >4%.
    """
    short_list, long_list = [], []
    if not os.path.exists(SCAN_DB):
        return short_list, long_list
    cutoff = (datetime.utcnow() - timedelta(hours=age_hours)).strftime("%Y-%m-%d %H:%M:%S")
    try:
        with sqlite3.connect(SCAN_DB, timeout=5) as c:
            rows = c.execute("""
                SELECT ticker, rsi_14, price_change_pct, premarket_gain
                FROM scan_results
                WHERE scan_time >= ? AND ai_score >= ?
                  AND id IN (SELECT MAX(id) FROM scan_results GROUP BY ticker)
                ORDER BY ai_score DESC
                LIMIT 50
            """, (cutoff, min_score)).fetchall()
        for ticker, rsi14, pct_chg, pgain in rows:
            if not ticker:
                continue
            ticker  = ticker.upper().strip()
            rsi14   = float(rsi14   or 50)
            pct_chg = float(pct_chg or 0)
            pgain   = float(pgain   or 0)
            if (rsi14 > 65 or pct_chg > 3 or pgain > 4) and len(short_list) < max_short:
                short_list.append(ticker)
            elif len(long_list) < max_long:
                long_list.append(ticker)
    except Exception as e:
        logger.debug(f"[AutoScan] _fetch_from_scan_results: {e}")
    return short_list, long_list


def _fetch_from_watchlist(
    max_short: int, max_long: int,
    existing_short: List[str], existing_long: List[str],
) -> Tuple[List[str], List[str]]:
    """
    Citește tickerele din watchlist cu tip SHORT/LONG.
    Prioritizează tipul explicit față de heuristic.
    """
    s_set = set(existing_short)
    l_set = set(existing_long)
    short_extra, long_extra = [], []
    if not os.path.exists(CMD_DB):
        return short_extra, long_extra
    try:
        with sqlite3.connect(CMD_DB, timeout=5) as c:
            rows = c.execute(
                "SELECT ticker, type FROM watchlist ORDER BY priority DESC, added_at DESC LIMIT 100"
            ).fetchall()
        for ticker, wl_type in rows:
            ticker  = ticker.upper().strip()
            wl_type = (wl_type or "WATCH").upper()
            if wl_type in ("SHORT", "STRONG_SHORT"):
                if ticker not in s_set and len(existing_short) + len(short_extra) < max_short:
                    short_extra.append(ticker)
                    s_set.add(ticker)
            elif wl_type in ("LONG", "STRONG_LONG"):
                if ticker not in l_set and len(existing_long) + len(long_extra) < max_long:
                    long_extra.append(ticker)
                    l_set.add(ticker)
    except Exception as e:
        logger.debug(f"[AutoScan] _fetch_from_watchlist: {e}")
    return short_extra, long_extra


def _fetch_from_custom_scan(limit: int, existing: set) -> List[str]:
    """Citește tickerele din scan_results_custom cu scor ridicat."""
    if limit <= 0 or not os.path.exists(CUSTOM_DB):
        return []
    result = []
    try:
        ex_ph  = ",".join("?" * len(existing)) if existing else "'__none__'"
        params = list(existing) if existing else []
        with sqlite3.connect(CUSTOM_DB, timeout=5) as c:
            rows = c.execute(f"""
                SELECT ticker FROM scan_results_custom
                WHERE ticker NOT IN ({ex_ph})
                  AND id IN (SELECT MAX(id) FROM scan_results_custom GROUP BY ticker)
                ORDER BY score DESC LIMIT ?
            """, [*params, limit]).fetchall()
        result = [row[0].upper().strip() for row in rows if row[0]]
    except Exception as e:
        logger.debug(f"[AutoScan] _fetch_from_custom_scan: {e}")
    return result


def _find_short_candidates_yfinance(limit: int, existing: set) -> List[str]:
    """
    Caută candidați SHORT din universul predefinit.
    Criterii: RSI>70, creștere >2% azi, sau volum >2x medie.
    Necesită yfinance + pandas (opționale).
    """
    if limit <= 0 or not _YF_OK:
        return []

    universe = [s for s in _SHORT_UNIVERSE if s not in existing]
    candidates: List[Tuple[str, float]] = []

    def _check(sym: str) -> Optional[Tuple[str, float]]:
        try:
            hist = _yf.Ticker(sym).history(period="5d", interval="1d", auto_adjust=True)
            if hist is None or len(hist) < 2:
                return None
            closes  = hist["Close"].values
            volumes = hist["Volume"].values
            last, prev = float(closes[-1]), float(closes[-2])
            pct_chg = (last - prev) / prev * 100 if prev > 0 else 0

            s     = _pd.Series(closes)
            delta = s.diff()
            gain  = delta.clip(lower=0).rolling(14, min_periods=1).mean()
            loss  = (-delta.clip(upper=0)).rolling(14, min_periods=1).mean()
            rsi   = float((100 - 100 / (1 + gain / (loss + 1e-9))).iloc[-1])

            avg_vol   = float(volumes[:-1].mean()) if len(volumes) > 1 else 1
            vol_ratio = float(volumes[-1]) / (avg_vol + 1)

            score = 0.0
            if rsi     > 70: score += (rsi - 70) * 1.5
            if pct_chg > 2:  score += pct_chg * 2
            if vol_ratio > 2: score += vol_ratio * 3
            return (sym, score) if score >= 5 else None
        except Exception:
            return None

    with ThreadPoolExecutor(max_workers=6, thread_name_prefix="ShortFinder") as ex:
        futs = {ex.submit(_check, sym): sym for sym in universe[:30]}
        for fut in as_completed(futs, timeout=25):
            try:
                res = fut.result(timeout=5)
                if res:
                    candidates.append(res)
            except Exception:
                pass

    candidates.sort(key=lambda x: x[1], reverse=True)
    return [c[0] for c in candidates[:limit]]


# ─────────────────────────────────────────────────────────────────────────────
#  NOTIFICARE TELEGRAM
# ─────────────────────────────────────────────────────────────────────────────

def _format_group(results: List[dict], icons: Tuple[str, str, str]) -> List[str]:
    """Formatează un grup de rezultate (SHORT sau LONG) ca linii de text Telegram."""
    hi, mid, lo = icons
    lines = []
    for r in results:
        conf     = r.get("confidence", 0)
        sym      = r.get("symbol", "?")
        action   = r.get("action", "PASS")
        regime   = r.get("regime", "?")
        entry    = r.get("entry_price", 0)
        sl       = r.get("stop_loss", 0)
        tp       = r.get("take_profit", 0)
        icon     = hi if conf >= 80 else mid if conf >= 70 else lo
        exec_tag = " ✅<i>executat</i>" if r.get("executed") else ""
        lines.append(f"{icon} <b>{sym}</b>  {action}  conf={conf:.0f}%  regime={regime}")
        if entry > 0:
            lines.append(f"   Entry ${entry:.2f} | SL ${sl:.2f} | TP ${tp:.2f}{exec_tag}")
    return lines


def _send_scan_summary(results: List[dict], cfg: dict, send_fn) -> None:
    """Trimite mesaj Telegram grupat: SHORT first, LONG după."""
    if not results:
        return

    min_conf   = cfg.get("min_hybrid_conf", 60)
    short_only = cfg.get("notify_short_only", False)

    # Clasificare și filtrare după confidence
    short_syms = {r.get("symbol") for r in results if r.get("direction") in ("BEARISH", "SHORT")}
    long_syms  = {r.get("symbol") for r in results if r.get("direction") in ("BULLISH", "LONG")}

    short_res = [r for r in results if r.get("symbol") in short_syms and r.get("confidence", 0) >= min_conf]
    long_res  = [] if short_only else [
        r for r in results if r.get("symbol") in long_syms and r.get("confidence", 0) >= min_conf
    ]
    pass_res  = [r for r in results if r.get("symbol") not in short_syms and r.get("symbol") not in long_syms]

    if not short_res and not long_res:
        return

    lines = ["🧬 <b>HYBRID AI — Scanare Automată</b>", ""]
    if short_res:
        lines.append("📉 <b>CANDIDAȚI SHORT</b>")
        lines.extend(_format_group(short_res, ("🔴", "🟠", "🟡")))
        lines.append("")
    if long_res:
        lines.append("📈 <b>CANDIDAȚI LONG</b>")
        lines.extend(_format_group(long_res, ("🟢", "🔵", "⚪")))
        lines.append("")
    if pass_res and not short_only:
        pass_syms = [r.get("symbol", "?") for r in pass_res[:5]]
        lines.append(f"⏭ PASS (conf scăzută): {', '.join(pass_syms)}")

    msg = "\n".join(lines)

    # Trimitere via callback injectat din server.py (acoperă toți adminii)
    if send_fn:
        try:
            send_fn(None, msg)
        except Exception as e:
            logger.debug(f"[AutoScan] send_fn: {e}")

    # Fallback direct via Telegram Bot API (când send_fn nu e disponibil)
    if not send_fn:
        try:
            import requests as _rq
            token     = os.getenv("TELEGRAM_TOKEN", "")
            admin_raw = os.getenv("ADMIN_USER_ID", "")
            if token and admin_raw:
                for aid in (int(x) for x in admin_raw.split(",") if x.strip().isdigit()):
                    try:
                        _rq.post(
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            json={"chat_id": aid, "text": msg, "parse_mode": "HTML"},
                            timeout=10,
                        )
                    except Exception:
                        pass
        except Exception as e:
            logger.debug(f"[AutoScan] telegram fallback: {e}")


# ─────────────────────────────────────────────────────────────────────────────
#  CLASA PRINCIPALĂ
# ─────────────────────────────────────────────────────────────────────────────

class HybridAutoScanner:
    """
    Scanner automat care rulează periodic și analizează candidați cu Hybrid AI.
    Prioritizează SHORT față de LONG (raport implicit 3:1).
    """

    def __init__(self):
        self._thread: Optional[threading.Thread] = None
        self._stop_evt = threading.Event()
        self._running  = False
        self._last_run: Optional[datetime] = None
        self._last_results: List[dict] = []
        self._stats = {
            "total_scans":       0,
            "total_analyzed":    0,
            "total_short_found": 0,
            "total_long_found":  0,
            "total_executed":    0,
            "last_scan_ts":      None,
            "last_scan_count":   0,
        }
        self._lock    = threading.Lock()
        self._send_fn = None

    def set_send_fn(self, fn) -> None:
        self._send_fn = fn

    def start(self) -> None:
        cfg = _load_cfg()
        if not cfg.get("enabled", False):
            logger.info("[AutoScan] Dezactivat în config — nu pornesc")
            return
        if self._running:
            return
        self._stop_evt.clear()
        self._running = True
        self._thread  = threading.Thread(
            target=self._loop, name="HybridAutoScanLoop", daemon=True
        )
        self._thread.start()
        logger.info("[AutoScan] Thread pornit")

    def stop(self) -> None:
        self._stop_evt.set()
        self._running = False
        logger.info("[AutoScan] Oprit")

    def restart(self) -> None:
        self.stop()
        time.sleep(1)
        self.start()

    def is_running(self) -> bool:
        return self._running and (self._thread is not None and self._thread.is_alive())

    def run_now(self) -> dict:
        return self._do_scan()

    # ─── Loop background ──────────────────────────────────���────────────────────

    def _loop(self) -> None:
        logger.info("[AutoScan] Loop pornit")
        self._stop_evt.wait(120)  # prima scanare la 2 minute după pornire
        while not self._stop_evt.is_set():
            cfg = _load_cfg()
            if not cfg.get("enabled", False):
                logger.info("[AutoScan] Dezactivat — ies din loop")
                self._running = False
                return
            try:
                self._do_scan()
            except Exception as e:
                logger.error(f"[AutoScan] _loop eroare: {e}", exc_info=True)
            interval_sec = max(300, int(cfg.get("interval_min", 30)) * 60)
            logger.info(f"[AutoScan] Următoarea scanare în {interval_sec // 60} minute")
            self._stop_evt.wait(interval_sec)
        self._running = False
        logger.info("[AutoScan] Loop terminat")

    # ─── Scanare principală ────────────────────────────────────────────────────

    def _do_scan(self) -> dict:
        cfg          = _load_cfg()
        max_short    = int(cfg.get("max_short",        6))
        max_long     = int(cfg.get("max_long",         2))
        min_ai_score = float(cfg.get("min_ai_score",   55))
        dedupe_h     = float(cfg.get("dedupe_hours",   3))
        age_h        = float(cfg.get("scan_age_hours", 6))
        auto_exec    = bool(cfg.get("auto_execute",    False))
        auto_wl      = bool(cfg.get("auto_watchlist",  True))
        min_conf     = float(cfg.get("min_hybrid_conf",60))

        logger.info(f"[AutoScan] Scanare nouă — max_short={max_short} max_long={max_long}")

        # 1. Candidați din scan_results
        short_c, long_c = _fetch_from_scan_results(max_short, max_long, min_ai_score, age_h)

        # 2. Candidați din watchlist
        wl_short, wl_long = _fetch_from_watchlist(max_short, max_long, short_c, long_c)
        short_c = (short_c + wl_short)[:max_short]
        long_c  = (long_c  + wl_long )[:max_long]

        # 3. Candidați din custom scan
        all_existing = set(short_c + long_c)
        custom_extra = _fetch_from_custom_scan(max_short - len(short_c), all_existing)
        short_c = (short_c + custom_extra)[:max_short]
        all_existing.update(custom_extra)

        # 4. SHORT noi via yfinance (dacă mai sunt sloturi)
        slots_short = max_short - len(short_c)
        if slots_short > 0:
            yf_short = _find_short_candidates_yfinance(slots_short, all_existing)
            short_c  = (short_c + yf_short)[:max_short]
            logger.info(f"[AutoScan] yfinance SHORT noi: {yf_short}")

        # 5. Deduplicare
        already_done = _recently_analyzed(short_c + long_c, dedupe_h)
        short_c = [s for s in short_c if s not in already_done]
        long_c  = [s for s in long_c  if s not in already_done]

        if not short_c and not long_c:
            logger.info("[AutoScan] Toți candidații au fost analizați recent — skip")
            with self._lock:
                now = datetime.utcnow()
                self._stats["last_scan_ts"]    = now.isoformat()
                self._stats["last_scan_count"] = 0
            return {"ok": True, "analyzed": 0, "skipped": "all_deduped"}

        logger.info(f"[AutoScan] Final: {len(short_c)} SHORT={short_c}, {len(long_c)} LONG={long_c}")

        # 6. Analiză Hybrid AI — SHORT first, max 3 în paralel
        all_tickers: List[Tuple[str, str]] = (
            [(s, "SHORT") for s in short_c] +
            [(l, "LONG")  for l in long_c]
        )
        results: List[dict] = []
        with ThreadPoolExecutor(max_workers=3, thread_name_prefix="HybridScan") as ex:
            futs = {
                ex.submit(self._analyze_one, sym, direction, auto_exec, auto_wl): (sym, direction)
                for sym, direction in all_tickers
            }
            for fut in as_completed(futs, timeout=90):
                sym, _ = futs[fut]
                try:
                    res = fut.result(timeout=10)
                    if res:
                        results.append(res)
                except Exception as e:
                    logger.warning(f"[AutoScan] {sym}: {e}")

        results.sort(key=_RESULT_SORT_KEY)

        # 7. Notificare Telegram
        if results and (any(r.get("action") in ("BUY", "SELL_SHORT") for r in results)
                        or cfg.get("notify_all", True)):
            _send_scan_summary(results, cfg, self._send_fn)

        # 8. Stats
        n_short = sum(1 for r in results if r.get("direction") in ("BEARISH", "SHORT"))
        n_long  = sum(1 for r in results if r.get("direction") in ("BULLISH", "LONG"))
        n_exec  = sum(1 for r in results if r.get("executed"))
        now     = datetime.utcnow()
        with self._lock:
            self._stats["total_scans"]       += 1
            self._stats["total_analyzed"]    += len(results)
            self._stats["total_short_found"] += n_short
            self._stats["total_long_found"]  += n_long
            self._stats["total_executed"]    += n_exec
            self._stats["last_scan_ts"]       = now.isoformat()
            self._stats["last_scan_count"]    = len(results)
            self._last_results                = results
            self._last_run                    = now

        logger.info(
            f"[AutoScan] Finalizat: {len(results)} analizate "
            f"({n_short} SHORT, {n_long} LONG, {n_exec} executate)"
        )
        return {"ok": True, "analyzed": len(results), "short": n_short,
                "long": n_long, "executed": n_exec}

    def _analyze_one(self, symbol: str, preferred_dir: str, auto_exec: bool, auto_wl: bool = True) -> Optional[dict]:
        """Analizează un singur ticker și returnează un dict cu rezultatul."""
        try:
            bot      = _get_hybrid_bot()
            decision = bot.analyze_ticker(
                symbol, auto_execute=auto_exec, add_watchlist=auto_wl, timeout_sec=50.0
            )
            d = decision.to_dict() if hasattr(decision, "to_dict") else {}
            d["preferred_dir"] = preferred_dir
            d["executed"]      = auto_exec and decision.action in ("BUY", "SELL_SHORT")
            return d
        except Exception as e:
            logger.warning(f"[AutoScan] _analyze_one {symbol}: {e}")
            return {"symbol": symbol, "action": "ERROR", "confidence": 0,
                    "direction": "NEUTRAL", "executed": False, "error": str(e)}

    def get_status(self) -> dict:
        cfg = _load_cfg()
        with self._lock:
            stats  = dict(self._stats)
            last_r = list(self._last_results)
        return {
            "ok":           True,
            "running":      self.is_running(),
            "config":       cfg,
            "stats":        stats,
            "last_results": last_r[:10],
        }

    def get_last_results(self) -> List[dict]:
        with self._lock:
            return list(self._last_results)


# ─── Singleton ────────────────────────────────────────────────────────────────
_scanner_instance: Optional[HybridAutoScanner] = None


def get_auto_scanner() -> HybridAutoScanner:
    global _scanner_instance
    if _scanner_instance is None:
        _scanner_instance = HybridAutoScanner()
    return _scanner_instance


# ──────────────────────────────────────────────────────────────────���──────────
#  FLASK ROUTES
# ────────────────────────────────────────���────────────────────────────��───────

def _toggle_scanner(enabled: bool) -> None:
    """Actualizează config și pornește/oprește scannerul."""
    cfg = _load_cfg()
    cfg["enabled"] = enabled
    _save_cfg(cfg)
    sc = get_auto_scanner()
    if enabled:
        sc.start()
    else:
        sc.stop()


def register_auto_scan_routes(app, require_admin=None) -> None:
    from flask import request, jsonify

    def _admin(f):
        return require_admin(f) if require_admin else f

    @app.route("/api/hybrid/auto_scan/config", methods=["GET", "POST"])
    @_admin
    def hybrid_auto_scan_config():
        if request.method == "POST":
            data = request.get_json(force=True, silent=True) or {}
            cfg  = _load_cfg()
            cfg.update({k: v for k, v in data.items() if k in _DEFAULT_CONFIG})
            _save_cfg(cfg)
            sc = get_auto_scanner()
            if cfg.get("enabled") and not sc.is_running():
                sc.start()
            elif not cfg.get("enabled") and sc.is_running():
                sc.stop()
            return jsonify({"ok": True, "config": cfg})
        return jsonify({"ok": True, "config": _load_cfg()})

    @app.route("/api/hybrid/auto_scan/start", methods=["POST"])
    @_admin
    def hybrid_auto_scan_start():
        _toggle_scanner(True)
        return jsonify({"ok": True, "msg": "Auto-scan pornit"})

    @app.route("/api/hybrid/auto_scan/stop", methods=["POST"])
    @_admin
    def hybrid_auto_scan_stop():
        _toggle_scanner(False)
        return jsonify({"ok": True, "msg": "Auto-scan oprit"})

    @app.route("/api/hybrid/auto_scan/run_now", methods=["POST"])
    @_admin
    def hybrid_auto_scan_run_now():
        def _bg():
            try:
                get_auto_scanner().run_now()
            except Exception as e:
                logger.error(f"[AutoScan] run_now: {e}")
        threading.Thread(target=_bg, daemon=True, name="AutoScanNow").start()
        return jsonify({"ok": True, "msg": "Scanare pornita în background"})

    @app.route("/api/hybrid/auto_scan/status", methods=["GET"])
    @_admin
    def hybrid_auto_scan_status():
        return jsonify(get_auto_scanner().get_status())

    @app.route("/api/hybrid/auto_scan/results", methods=["GET"])
    @_admin
    def hybrid_auto_scan_results():
        results = get_auto_scanner().get_last_results()
        results.sort(key=_RESULT_SORT_KEY)
        return jsonify({"ok": True, "results": results})

    logger.info("[AutoScan] Rute Flask înregistrate: /api/hybrid/auto_scan/*")
