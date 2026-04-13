#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
AUTO_PIPELINE.PY — Pipeline Automat Watchlist → Multi-AI → Alpaca / Telegram
==============================================================================
Flux complet:
  1. Ticker adaugat in watchlist  (trigger: hook in /api/watchlist/add)
  2. Analiza Multi-AI imediata    (predict_with_all_ai + screener KB)
  3. Calcul scor pozitivitate     (confidence × agreement × direction_bonus)
  4a. Scor ≥ threshold (def 65%)  → open SHORT automat via Alpaca Trailing Stop
  4b. Scor < threshold            → alert Telegram cu decizie manuala

  Monitorizare continua (loop 60s):
  - Actualizeaza pretul fiecare minut
  - Recalculeaza AI la interval configurabil
  - Ajusteaza trailing stop progresiv (pierderi mici)
  - Alert la target → inchide pozitia (castiguri mari)

Config in data/pipeline_config.json:
  {
    "enabled": true,
    "score_threshold": 65,       # % pozitivitate pentru auto-execute
    "re_analyze_min": 30,        # re-analiza AI la N minute
    "trailing_default_pct": 2.5, # trailing stop default %
    "max_auto_positions": 5,     # max pozitii deschise simultan
    "monitor_interval_sec": 60,  # interval loop monitorizare
    "notify_tg_all": true,       # notifica TG la fiecare actiune
    "auto_close_on_target": true,# inchide automat la target1
    "score_components": {
      "confidence_weight": 0.5,
      "agreement_weight": 0.3,
      "direction_bonus_weight": 0.2
    }
  }
"""

import os
import json
import time
import logging
import sqlite3
import threading
from datetime import datetime
from typing import Optional, Callable

try:
    import yfinance as _yf
    _YF_AVAILABLE = True
except ImportError:
    _YF_AVAILABLE = False

logger = logging.getLogger("auto_pipeline")

BASE_DIR    = os.path.dirname(os.path.abspath(__file__))
PIPELINE_DB = os.path.join(BASE_DIR, "data", "pipeline.db")
CONFIG_FILE = os.path.join(BASE_DIR, "data", "pipeline_config.json")

os.makedirs(os.path.join(BASE_DIR, "data"), exist_ok=True)

# ─────────────────────────────────────────────────────────────────────────────
#  CONFIG
# ─────────────────────────────────────────────────────────────────────────────

_DEFAULT_CONFIG = {
    "enabled":               True,
    "score_threshold":       70,
    "re_analyze_min":        30,
    "trailing_default_pct":  2.5,
    "max_auto_positions":    5,
    "monitor_interval_sec":  60,
    "notify_tg_all":         True,
    "auto_close_on_target":  True,
    "score_components": {
        "confidence_weight":      0.5,
        "agreement_weight":       0.3,
        "direction_bonus_weight": 0.2,
    },
}

def load_pipeline_config() -> dict:
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, encoding="utf-8") as f:
                saved = json.load(f)
            merged = {**_DEFAULT_CONFIG, **saved}
            if "score_components" in saved:
                merged["score_components"] = {**_DEFAULT_CONFIG["score_components"], **saved["score_components"]}
            return merged
        except Exception:
            pass
    return dict(_DEFAULT_CONFIG)

def save_pipeline_config(cfg: dict):
    try:
        os.makedirs(os.path.dirname(CONFIG_FILE), exist_ok=True)
        with open(CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump(cfg, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.warning(f"[Pipeline] save_config: {e}")

# ─────────────────────────────────────────────────────────────────────────────
#  DATABASE
# ─────────────────────────────────────────────────────────────────────────────

def _init_db():
    with sqlite3.connect(PIPELINE_DB) as conn:
        conn.executescript("""
            PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;

            CREATE TABLE IF NOT EXISTS pipeline_events (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                ts            TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                ticker        TEXT NOT NULL,
                event_type    TEXT NOT NULL,  -- 'added','analyzed','auto_trade','tg_alert','closed','monitor'
                score         REAL,
                direction     TEXT,
                confidence    REAL,
                agreement     REAL,
                price         REAL,
                entry         REAL,
                stop_loss     REAL,
                target1       REAL,
                action        TEXT,           -- 'executed','alerted','skipped','closed'
                reason        TEXT,
                tg_sent       INTEGER DEFAULT 0,
                ap_order_id   TEXT,
                details       TEXT            -- JSON extra
            );

            CREATE TABLE IF NOT EXISTS pipeline_positions (
                ticker        TEXT PRIMARY KEY,
                username      TEXT NOT NULL DEFAULT 'admin',
                opened_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                entry_price   REAL NOT NULL,
                current_price REAL,
                stop_loss     REAL NOT NULL,
                target1       REAL,
                target2       REAL,
                trailing_pct  REAL DEFAULT 2.5,
                min_price     REAL,           -- cel mai mic pret atins (SHORT)
                locked_profit REAL DEFAULT 0,
                shares        INTEGER DEFAULT 100,
                direction     TEXT DEFAULT 'SHORT',
                score         REAL,
                ap_order_id   TEXT,
                last_checked  TIMESTAMP,
                active        INTEGER DEFAULT 1,
                closed_at     TIMESTAMP,
                close_reason  TEXT,
                pnl           REAL
            );

            CREATE INDEX IF NOT EXISTS idx_pe_ticker ON pipeline_events(ticker);
            CREATE INDEX IF NOT EXISTS idx_pe_ts     ON pipeline_events(ts);

            -- Predictii de trajectorie per AI provider (din re-analiza pozitii active)
            CREATE TABLE IF NOT EXISTS ai_trajectory_predictions (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                ts            TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                ticker        TEXT NOT NULL,
                provider      TEXT NOT NULL,
                current_price REAL,
                direction     TEXT DEFAULT 'NEUTRAL',
                confidence    INTEGER DEFAULT 50,
                price_1h      REAL,
                price_4h      REAL,
                price_24h     REAL,
                support       REAL,
                resistance    REAL,
                pattern       TEXT DEFAULT '',
                entry         REAL,
                stop_loss     REAL,
                target1       REAL,
                urgency       TEXT DEFAULT 'LOW',
                recommendation TEXT DEFAULT 'WAIT'
            );
            CREATE INDEX IF NOT EXISTS idx_atraj_ticker ON ai_trajectory_predictions(ticker, ts DESC);
            CREATE INDEX IF NOT EXISTS idx_atraj_prov   ON ai_trajectory_predictions(provider, ts DESC);
        """)

_init_db()


def _log_event(ticker: str, event_type: str, **kwargs):
    try:
        with sqlite3.connect(PIPELINE_DB) as conn:
            conn.execute("""
                INSERT INTO pipeline_events
                  (ticker,event_type,score,direction,confidence,agreement,
                   price,entry,stop_loss,target1,action,reason,tg_sent,ap_order_id,details)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (
                ticker, event_type,
                kwargs.get("score"),      kwargs.get("direction"),
                kwargs.get("confidence"), kwargs.get("agreement"),
                kwargs.get("price"),      kwargs.get("entry"),
                kwargs.get("stop_loss"),  kwargs.get("target1"),
                kwargs.get("action"),     kwargs.get("reason"),
                1 if kwargs.get("tg_sent") else 0,
                kwargs.get("ap_order_id"),
                json.dumps(kwargs.get("details") or {}, ensure_ascii=False),
            ))
    except Exception as e:
        logger.debug(f"[Pipeline] _log_event: {e}")


# ─────────────────────────────────────────────────────────────────────────────
#  SCORE CALCULATION
# ─────────────────────────────────────────────────────────────────────────────

def calc_pipeline_score(consensus: dict, stock_type: str = "SHORT") -> dict:
    """
    Calculeaza scorul de pozitivitate 0-100 al analizei multi-AI.

    Componente:
      - confidence:  media confidence tuturor AI-urilor (0-100)
      - agreement:   % AI-uri care sunt de acord cu directia (0-100)
      - direction_bonus: bonus daca directia AI corespunde tipului din watchlist

    Returneaza: { score, confidence, agreement, direction, verdict, components }
    """
    cfg_pc = load_pipeline_config()["score_components"]
    w_conf = cfg_pc.get("confidence_weight", 0.5)
    w_agr  = cfg_pc.get("agreement_weight", 0.3)
    w_dir  = cfg_pc.get("direction_bonus_weight", 0.2)

    confidence = float(consensus.get("confidence") or 0)
    agreement  = float(consensus.get("agreement_score") or 0)
    direction  = str(consensus.get("direction") or "NEUTRAL").upper()

    # Direction bonus: 100 daca directia AI = tipul pozitiei, 0 altfel
    # Daca tipul e AUTO, AI decide directia → bonus complet indiferent de directie
    wl_dir = stock_type.upper()
    if wl_dir == "AUTO":
        direction_match = direction in ("LONG", "SHORT")
        direction_bonus = 100 if direction_match else 50
    else:
        direction_match = (
            (direction == "SHORT" and wl_dir in ("SHORT", "STRONG_SHORT")) or
            (direction == "LONG"  and wl_dir in ("LONG",  "WATCH"))
        )
        direction_bonus = 100 if direction_match else (50 if direction == "NEUTRAL" else 0)

    score = round(
        confidence * w_conf +
        agreement  * w_agr  +
        direction_bonus * w_dir,
        1
    )
    score = max(0.0, min(100.0, score))

    threshold = load_pipeline_config().get("score_threshold", 65)
    verdict = "AUTO_TRADE" if score >= threshold else "ALERT_ONLY"

    return {
        "score":           score,
        "confidence":      confidence,
        "agreement":       agreement,
        "direction":       direction,
        "direction_match": direction_match,
        "direction_bonus": direction_bonus,
        "verdict":         verdict,
        "threshold":       threshold,
        "components": {
            "confidence_contrib": round(confidence * w_conf, 1),
            "agreement_contrib":  round(agreement  * w_agr,  1),
            "direction_contrib":  round(direction_bonus * w_dir, 1),
        },
    }


# ─────────────────────────────────────────────────────────────────────────────
#  TELEGRAM FORMATTER
# ─────────────────────────────────────────────────────────────────────────────

def _fmt_score_bar(score: float) -> str:
    """Bara vizuala 0-100."""
    filled = int(score / 10)
    empty  = 10 - filled
    return "█" * filled + "░" * empty

def _fmt_analysis_tg(ticker: str, price: float, score_data: dict,
                     consensus: dict, auto_traded: bool = False,
                     ap_result: dict = None) -> str:
    score     = score_data["score"]
    conf      = score_data["confidence"]
    agr       = score_data["agreement"]
    direction = score_data["direction"]
    verdict   = score_data["verdict"]
    threshold = score_data["threshold"]

    dir_icon = "📉" if direction == "SHORT" else ("📈" if direction == "LONG" else "↔️")
    score_icon = "🔥" if score >= 80 else ("✅" if score >= threshold else "⚠️")

    entry   = consensus.get("entry")     or price
    sl      = consensus.get("stop_loss") or 0
    t1      = consensus.get("target1")   or 0
    t2      = consensus.get("target2")   or 0
    rr      = consensus.get("rr_ratio")  or "—"
    pattern = consensus.get("pattern")   or "—"
    rationale = (consensus.get("rationale") or "")[:300]
    providers = consensus.get("providers_ok") or []

    bar = _fmt_score_bar(score)

    if auto_traded:
        header = f"🤖 <b>AUTO-TRADE EXECUTAT</b>"
        ap_info = ""
        if ap_result:
            ap_act = ap_result.get("action", "?")
            ap_ord = ap_result.get("order_id") or ap_result.get("ap_order_id") or ""
            ap_info = f"\n📋 AP: <code>{ap_act}</code>{(' #' + str(ap_ord)) if ap_ord else ''}"
    else:
        header = f"📊 <b>ANALIZA MULTI-AI — {ticker}</b>"
        ap_info = ""

    provs_str = " · ".join(f"<code>{p}</code>" for p in providers) if providers else "—"

    lines = [
        header,
        f"━━━━━━━━━━━━━━━━━━━━━━",
        f"{dir_icon} Ticker: <b>{ticker}</b>  💲 ${price:.2f}",
        f"",
        f"{score_icon} <b>Scor Pozitivitate: {score:.1f}/100</b>",
        f"<code>[{bar}]</code>",
        f"📊 Confidence: <b>{conf:.0f}%</b>  |  Acord AI: <b>{agr:.0f}%</b>",
        f"",
        f"{'🚀 AUTO-TRADE activat!' if auto_traded else f'⚠️ Scor sub {threshold}% — decizie manuală'}",
        f"",
        f"<b>Niveluri:</b>",
        f"  Entry:     <code>${float(entry):.2f}</code>",
        f"  Stop Loss: <code>${float(sl):.2f}</code>" if sl else "",
        f"  Target 1:  <code>${float(t1):.2f}</code>" if t1 else "",
        f"  Target 2:  <code>${float(t2):.2f}</code>" if t2 else "",
        f"  R:R Ratio: <b>{rr}</b>",
        f"",
        f"📌 Pattern: <i>{pattern}</i>",
        f"🧠 AI: {provs_str}",
    ]
    if ap_info:
        lines.append(ap_info)
    if rationale:
        lines.append(f"")
        lines.append(f"💬 <i>{rationale}</i>")
    if not auto_traded:
        lines += [
            f"",
            f"<b>Ce faci?</b>",
            f"➡️ Deschide <a href='https://alpaca.markets'>Alpaca</a> și plasează manual",
            f"📱 Sau folosește secțiunea <b>Trailing Stop</b> din bot",
        ]

    return "\n".join(l for l in lines if l != "")


def _fmt_alert_tg_brief(ticker: str, price: float, score: float,
                         direction: str, threshold: float) -> str:
    """Mesaj scurt de avizare (sub threshold)."""
    dir_icon = "📉" if direction == "SHORT" else "📈"
    return (
        f"👁️ <b>TICKER PROSPECTIV: {ticker}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"{dir_icon} Direcție AI: <b>{direction}</b>\n"
        f"💲 Preț: <b>${price:.2f}</b>\n"
        f"📊 Scor: <b>{score:.1f}%</b> "
        f"<i>(sub pragul {threshold}% pentru auto-trade)</i>\n\n"
        f"⚡ <b>Analiza completă via /analiza {ticker}</b>\n"
        f"🎯 Ia decizia în <b>Trailing Stop</b> dacă confirmă semnalul."
    )


# ─────────────────────────────────────────────────────────────────────────────
#  CORE PIPELINE — trigger la adaugare in watchlist
# ─────────────────────────────────────────────────────────────────────────────

def run_pipeline_for_ticker(
    stock:        dict,
    send_telegram: Callable,
    get_price_fn:  Callable,
    predict_fn:    Callable,
    alpaca_executor    = None,
    username:      str = "admin",
) -> dict:
    """
    Ruleaza pipeline-ul complet pentru un ticker:
      1. Preia pretul curent
      2. Ruleaza predict_with_all_ai
      3. Calculeaza scor pozitivitate
      4a. Score >= threshold → executa SHORT via Alpaca + inregistreaza pozitie
      4b. Score < threshold  → trimite alert Telegram + logheaza
    """
    cfg      = load_pipeline_config()
    if not cfg.get("enabled", True):
        return {"ok": True, "skipped": True, "reason": "pipeline_disabled"}

    ticker   = str(stock.get("ticker") or "").upper().strip()
    tg_ids   = _resolve_tg_ids(stock, cfg)
    wl_type  = str(stock.get("type") or "SHORT").upper()

    if not ticker:
        return {"ok": False, "error": "ticker_missing"}

    logger.info(f"[Pipeline] 🚀 {ticker} — start pipeline pentru {username}")
    _log_event(ticker, "added", details={"username": username, "type": wl_type})

    # ── PASUL 1: Pret curent ─────────────────────────────────────────────────
    try:
        pd_data = get_price_fn(ticker)
        price   = float(pd_data.get("price") or 0)
        if price <= 0:
            raise ValueError("pret 0")
    except Exception as e:
        logger.warning(f"[Pipeline] {ticker}: nu pot obtine pretul: {e}")
        _log_event(ticker, "analyzed", action="error", reason=f"price_error: {e}")
        return {"ok": False, "error": f"pret indisponibil: {e}"}

    # ── PASUL 2: Multi-AI analysis ───────────────────────────────────────────
    logger.info(f"[Pipeline] {ticker} @ ${price:.2f} — trimit la Multi-AI...")
    try:
        result = predict_fn(
            stock,
            pd_data,
            []  # manipulation_signals — le calculeaza intern
        )
    except Exception as e:
        logger.error(f"[Pipeline] {ticker} predict error: {e}")
        _log_event(ticker, "analyzed", price=price, action="error", reason=str(e))
        return {"ok": False, "error": f"analiza AI esuata: {e}"}

    if not result or not result.get("ok"):
        err = result.get("error", "AI fara raspuns") if result else "AI fara raspuns"
        logger.warning(f"[Pipeline] {ticker}: analiza nereusita: {err}")
        _log_event(ticker, "analyzed", price=price, action="error", reason=err)
        return {"ok": False, "error": err}

    consensus = result.get("consensus") or {}

    # ── PASUL 3: Scor pozitivitate ───────────────────────────────────────────
    score_data = calc_pipeline_score(consensus, wl_type)
    score      = score_data["score"]
    verdict    = score_data["verdict"]
    threshold  = score_data["threshold"]
    direction  = score_data["direction"]

    logger.info(
        f"[Pipeline] {ticker}: scor={score:.1f}% verdict={verdict} "
        f"(conf={score_data['confidence']:.0f}% agr={score_data['agreement']:.0f}%)"
    )

    _log_event(
        ticker, "analyzed",
        score=score, direction=direction,
        confidence=score_data["confidence"],
        agreement=score_data["agreement"],
        price=price,
        entry=float(consensus.get("entry") or price),
        stop_loss=float(consensus.get("stop_loss") or 0),
        target1=float(consensus.get("target1") or 0),
        details={"score_components": score_data["components"]},
    )

    # ── PASUL 4a: AUTO TRADE (scor >= threshold) ──────────────────────────────
    if verdict == "AUTO_TRADE":
        return _pipeline_auto_trade(
            ticker, price, score_data, consensus, stock,
            tg_ids, send_telegram, alpaca_executor, cfg, username
        )

    # ── PASUL 4b: TELEGRAM ALERT (scor < threshold) ───────────────────────────
    else:
        return _pipeline_tg_alert(
            ticker, price, score_data, consensus,
            tg_ids, send_telegram, cfg
        )


# ─────────────────────────────────────────────────────────────────────────────
#  AUTO TRADE
# ─────────────────────────────────────────────────────────────────────────────

_regime_cache: dict = {}   # {"SPY": (timestamp, is_bearish)}

def _is_market_bearish(min_bearish: int = 1) -> bool:
    """Returneaza True daca piata e in regim bearish (SPY sau QQQ sub SMA200).

    min_bearish=1 → oricare sub SMA200 = bearish
    min_bearish=2 → ambele sub SMA200 = bearish
    Rezultat e cached 30 min.
    """
    if not _YF_AVAILABLE:
        return False
    now = time.time()
    results = []
    for sym in ("SPY", "QQQ"):
        cached = _regime_cache.get(sym)
        if cached and now - cached[0] < 1800:
            results.append(cached[1])
            continue
        try:
            df = _yf.download(sym, period="250d", interval="1d",
                              auto_adjust=True, progress=False)
            if df is None or len(df) < 200:
                results.append(False)
                continue
            sma200 = df["Close"].values[-200:].mean()
            last   = float(df["Close"].values[-1])
            bearish = last < sma200
            _regime_cache[sym] = (now, bearish)
            results.append(bearish)
        except Exception:
            results.append(False)
    return sum(results) >= min_bearish


def _pipeline_auto_trade(
    ticker, price, score_data, consensus, stock,
    tg_ids, send_telegram, alpaca_executor=None, cfg=None, username="admin",
) -> dict:
    """Executa SHORT automat via Alpaca si inregistreaza in pipeline_positions."""
    if cfg is None:
        cfg = load_pipeline_config()

    # Verificare numar pozitii deschise
    open_pos = _count_open_positions(username)
    max_pos  = cfg.get("max_auto_positions", 5)
    if open_pos >= max_pos:
        msg = (
            f"⛔ <b>{ticker}</b> — Auto-trade BLOCAT\n"
            f"Limita {max_pos} pozitii simultane atinsa ({open_pos} deschise).\n"
            f"Scor: <b>{score_data['score']:.1f}%</b> — INCHIDE o pozitie pentru a continua."
        )
        for tg in tg_ids:
            send_telegram(tg, msg)
        _log_event(ticker, "auto_trade", score=score_data["score"],
                   action="blocked", reason=f"max_positions_{max_pos}_reached")
        return {"ok": True, "verdict": "AUTO_TRADE", "blocked": True,
                "reason": "max_positions_reached"}

    entry    = float(consensus.get("entry")     or price)
    sl_raw   = float(consensus.get("stop_loss") or 0)
    target1  = float(consensus.get("target1")   or 0)
    target2  = float(consensus.get("target2")   or 0)
    trail_pct = cfg.get("trailing_default_pct", 2.5)
    shares    = int(stock.get("shares") or cfg.get("default_shares", 100))

    direction = str(score_data.get("direction", "SHORT")).upper()

    # Calculeaza stop-loss implicit daca AI nu l-a dat
    if sl_raw <= 0:
        if direction == "LONG":
            sl_raw = round(entry * (1 - trail_pct / 100), 4)  # LONG: SL sub entry
        else:
            sl_raw = round(entry * (1 + trail_pct / 100), 4)  # SHORT: SL deasupra entry

    ap_result = {"action": "skip", "reason": "alpaca_unavailable"}
    ap_order_id = None

    # ── Market Regime Filter (numai pentru SHORT) ─────────────────────────────
    if direction != "LONG" and cfg.get("regime_filter_enabled", True):
        score_threshold_for_short = float(cfg.get("score_threshold", 70))
        if _is_market_bearish():
            # Piata bearish (SPY/QQQ sub SMA200) — SHORT e ok, scade threshold cu 10%
            score_threshold_for_short = max(50, score_threshold_for_short - 10)
        else:
            # Piata bullish — SHORT risc crescut, creste threshold cu 15%
            score_threshold_for_short = min(95, score_threshold_for_short + 15)
        if score_data["score"] < score_threshold_for_short:
            msg = (
                f"⚠️ <b>{ticker}</b> SHORT BLOCAT — Regim Piata\n"
                f"SPY/QQQ bullish → threshold ajustat la <b>{score_threshold_for_short:.0f}%</b>\n"
                f"Scor actual: <b>{score_data['score']:.1f}%</b>"
            )
            for tg in tg_ids:
                send_telegram(tg, msg)
            _log_event(ticker, "auto_trade", score=score_data["score"],
                       action="blocked", reason="regime_filter_bullish_market")
            return {"ok": True, "verdict": "AUTO_TRADE", "blocked": True,
                    "reason": "regime_filter"}

    # ── Trimite la Alpaca ─────────────────────────────────────────────────────
    if alpaca_executor and hasattr(alpaca_executor, "receive_signal"):
        try:
            # Mapping scor → consensus string si tip semnal (LONG/SHORT)
            score = score_data["score"]
            if direction == "LONG":
                if score >= 85:
                    consensus_str = "3/3"
                    signal_type   = "STRONG_LONG"
                elif score >= 70:
                    consensus_str = "2/3"
                    signal_type   = "LONG"
                else:
                    consensus_str = "1/3"
                    signal_type   = "LONG"
            else:
                if score >= 85:
                    consensus_str = "3/3"
                    signal_type   = "STRONG_SHORT"
                elif score >= 70:
                    consensus_str = "2/3"
                    signal_type   = "SHORT"
                else:
                    consensus_str = "1/3"
                    signal_type   = "SHORT"

            ap_result = alpaca_executor.receive_signal(
                symbol=ticker,
                consensus=consensus_str,
                top_signal=signal_type,
                confidence=int(score_data["confidence"]),
                entry=entry,
                stop_loss=sl_raw,
                take_profit=target1 or None,
                source_data={
                    "source":         "auto_pipeline",
                    "score":          score,
                    "agreement":      score_data["agreement"],
                    "ai_direction":   score_data["direction"],
                    "pipeline_score": score,
                },
            )
            ap_order_id = ap_result.get("order_id") or ap_result.get("ap_order_id")
            logger.info(f"[Pipeline] {ticker} Alpaca result: {ap_result.get('action')}")
        except Exception as e:
            logger.error(f"[Pipeline] {ticker} AP error: {e}")
            ap_result = {"action": "error", "reason": str(e)}
    else:
        logger.warning(f"[Pipeline] {ticker}: Alpaca executor indisponibil")

    # ── Inregistreaza pozitia in DB ───────────────────────────────────────────
    _save_pipeline_position(
        ticker=ticker,
        username=username,
        entry_price=entry,
        current_price=price,
        stop_loss=sl_raw,
        target1=target1,
        target2=target2,
        trailing_pct=trail_pct,
        shares=shares,
        direction=score_data["direction"],
        score=score_data["score"],
        ap_order_id=ap_order_id,
    )

    # ── Trimite notificare TG ─────────────────────────────────────────────────
    tg_sent = 0
    msg = _fmt_analysis_tg(ticker, price, score_data, consensus,
                            auto_traded=True, ap_result=ap_result)
    for tg in tg_ids:
        ok, _ = send_telegram(tg, msg)
        if ok:
            tg_sent += 1

    _log_event(ticker, "auto_trade",
               score=score_data["score"],
               direction=score_data["direction"],
               confidence=score_data["confidence"],
               agreement=score_data["agreement"],
               price=price,
               entry=entry,
               stop_loss=sl_raw,
               target1=target1,
               action=ap_result.get("action", "unknown"),
               reason=ap_result.get("reason", ""),
               tg_sent=tg_sent > 0,
               ap_order_id=ap_order_id,
               details={"ap_result": ap_result, "score_data": score_data})

    logger.info(
        f"[Pipeline] ✅ {ticker} AUTO-TRADE: score={score_data['score']:.1f}% "
        f"AP={ap_result.get('action')} TG={tg_sent}"
    )
    return {
        "ok":         True,
        "verdict":    "AUTO_TRADE",
        "score":      score_data["score"],
        "direction":  score_data["direction"],
        "ap_action":  ap_result.get("action"),
        "ap_result":  ap_result,
        "tg_sent":    tg_sent,
        "entry":      entry,
        "stop_loss":  sl_raw,
        "target1":    target1,
    }


# ─────────────────────────────────────────────────────────────────────────────
#  TELEGRAM ALERT (sub threshold)
# ─────────────────────────────────────────────────────────────────────────────

def _pipeline_tg_alert(ticker, price, score_data, consensus,
                        tg_ids, send_telegram, cfg) -> dict:
    """Trimite alert TG pentru ticker prospectiv sub threshold."""
    score     = score_data["score"]
    threshold = score_data["threshold"]
    direction = score_data["direction"]
    tg_sent   = 0

    if cfg.get("notify_tg_all", True):
        # Mesaj complet
        msg = _fmt_analysis_tg(ticker, price, score_data, consensus,
                                auto_traded=False)
    else:
        # Mesaj scurt
        msg = _fmt_alert_tg_brief(ticker, price, score, direction, threshold)

    for tg in tg_ids:
        ok, _ = send_telegram(tg, msg)
        if ok:
            tg_sent += 1

    _log_event(ticker, "tg_alert",
               score=score, direction=direction,
               confidence=score_data["confidence"],
               agreement=score_data["agreement"],
               price=price,
               action="alerted",
               reason=f"score_{score:.1f}_below_threshold_{threshold}",
               tg_sent=tg_sent > 0,
               details={"score_data": score_data})

    logger.info(
        f"[Pipeline] 📱 {ticker} ALERT TG: score={score:.1f}% "
        f"(sub {threshold}%) TG={tg_sent}"
    )
    return {
        "ok":        True,
        "verdict":   "ALERT_ONLY",
        "score":     score,
        "direction": direction,
        "tg_sent":   tg_sent,
    }


# ─────────────────────────────────────────────────────────────────────────────
#  MONITORIZARE CONTINUA
# ─────────────────────────────────────────────────────────────────────────────

class PipelineMonitor:
    """
    Loop de monitorizare continua pentru pozitiile din pipeline.
    - Actualizeaza pretul la fiecare N secunde
    - Recalculeaza trailing stop progresiv
    - Alert la target / stop loss atins
    - Re-analiza AI la interval configurabil
    """

    def __init__(self):
        self._thread:  Optional[threading.Thread] = None
        self._running: bool = False
        self._lock     = threading.Lock()
        self._send_tg: Optional[Callable] = None
        self._get_price: Optional[Callable] = None
        self._predict:   Optional[Callable] = None
        self._alpaca_exec = None

    def start(self, send_telegram, get_price_fn, predict_fn,
              alpaca_executor=None):
        if self._running:
            return
        self._send_tg     = send_telegram
        self._get_price   = get_price_fn
        self._predict     = predict_fn
        self._alpaca_exec = alpaca_executor
        self._running    = True
        self._thread     = threading.Thread(
            target=self._loop, daemon=True, name="PipelineMonitor"
        )
        self._thread.start()
        logger.info("[PipelineMonitor] ✅ Pornit")

    def stop(self):
        self._running = False

    def _loop(self):
        while self._running:
            try:
                cfg = load_pipeline_config()
                if cfg.get("enabled", True):
                    self._monitor_all_positions(cfg)
            except Exception as e:
                logger.error(f"[PipelineMonitor] loop error: {e}")
            interval = load_pipeline_config().get("monitor_interval_sec", 60)
            time.sleep(max(30, interval))

    def _monitor_all_positions(self, cfg: dict):
        """Monitorizeaza toate pozitiile active."""
        positions = _get_active_positions()
        if not positions:
            return

        for pos in positions:
            try:
                self._check_position(pos, cfg)
            except Exception as e:
                logger.debug(f"[Monitor] {pos['ticker']}: {e}")

    def _check_position(self, pos: dict, cfg: dict):
        ticker    = pos["ticker"]
        entry     = float(pos["entry_price"])
        sl        = float(pos["stop_loss"])
        trail_pct = float(pos["trailing_pct"] or 2.5)
        target1   = float(pos["target1"] or 0)
        target2   = float(pos["target2"] or 0)
        direction = str(pos["direction"] or "SHORT").upper()
        min_price = float(pos["min_price"] or entry)
        shares    = int(pos["shares"] or 100)
        username  = pos["username"]

        # Pret curent
        try:
            pd_data = self._get_price(ticker)
            price   = float(pd_data.get("price") or 0)
            if price <= 0:
                return
        except Exception:
            return

        # Calculeaza PnL pentru SHORT (castig cand pretul scade)
        pnl = (entry - price) * shares

        # ── Trailing Stop Update (SHORT) ──────────────────────────────────────
        if direction == "SHORT":
            if price < min_price:
                # Pret a scazut → actualizeaza min si coboara SL (trail)
                new_min = price
                new_sl  = round(new_min * (1 + trail_pct / 100), 4)
                locked  = round((entry - new_min) * shares, 2)

                if new_sl < sl:  # SL se misca doar in jos (favorabil)
                    _update_position(ticker, current_price=price, stop_loss=new_sl,
                                    min_price=new_min, locked_profit=locked, pnl=pnl)
                    logger.info(
                        f"[Monitor] {ticker} trail update: "
                        f"pret=${price:.2f} nou SL=${new_sl:.2f} "
                        f"profit blocat=${locked:.2f}"
                    )
                    _log_event(ticker, "monitor",
                               price=price, stop_loss=new_sl,
                               action="trail_updated",
                               details={"pnl": pnl, "locked": locked})
                    # ── Sync SL in timp real catre Alpaca ─────────────────────
                    if self._alpaca_exec and hasattr(self._alpaca_exec, "modify_stop_loss"):
                        try:
                            self._alpaca_exec.modify_stop_loss(ticker, new_sl)
                        except Exception as _ae:
                            logger.debug(f"[Monitor] Alpaca SL sync {ticker}: {_ae}")
                else:
                    _update_position(ticker, current_price=price, pnl=pnl)
            else:
                _update_position(ticker, current_price=price, pnl=pnl)

            # ── Stop Loss atins (pret a urcat peste SL) ───────────────────────
            if price >= sl:
                self._close_position(ticker, price, sl, pnl, shares,
                                     "stop_loss_hit", username, cfg)
                return

            # ── Target 1 atins ────────────────────────────────────────────────
            if target1 > 0 and price <= target1 and cfg.get("auto_close_on_target"):
                self._close_position(ticker, price, target1, pnl, shares,
                                     "target1_hit", username, cfg)
                return

        elif direction == "LONG":
            # LONG: profit cand pretul creste
            pnl = (price - entry) * shares
            # Refolosim campul min_price ca tracker pentru maximul pretului
            max_price_seen = float(pos.get("min_price") or entry)

            if price > max_price_seen:
                # Pret a crescut → actualizeaza maximul si urca SL (trail)
                new_max = price
                new_sl  = round(new_max * (1 - trail_pct / 100), 4)
                locked  = round((new_max - entry) * shares, 2)

                if new_sl > sl:  # SL se misca doar in sus (favorabil pentru LONG)
                    _update_position(ticker, current_price=price, stop_loss=new_sl,
                                    min_price=new_max, locked_profit=locked, pnl=pnl)
                    logger.info(
                        f"[Monitor] {ticker} LONG trail update: "
                        f"pret=${price:.2f} nou SL=${new_sl:.2f} "
                        f"profit blocat=${locked:.2f}"
                    )
                    _log_event(ticker, "monitor",
                               price=price, stop_loss=new_sl,
                               action="trail_updated_long",
                               details={"pnl": pnl, "locked": locked})
                    # ── Sync SL in timp real catre Alpaca ─────────────────────
                    if self._alpaca_exec and hasattr(self._alpaca_exec, "modify_stop_loss"):
                        try:
                            self._alpaca_exec.modify_stop_loss(ticker, new_sl)
                        except Exception as _ae:
                            logger.debug(f"[Monitor] Alpaca SL sync LONG {ticker}: {_ae}")
                else:
                    _update_position(ticker, current_price=price, pnl=pnl)
            else:
                _update_position(ticker, current_price=price, pnl=pnl)

            # ── Stop Loss atins (pretul a scazut sub SL) ──────────────────────
            if price <= sl:
                self._close_position(ticker, price, sl, pnl, shares,
                                     "stop_loss_hit", username, cfg)
                return

            # ── Target 1 atins (pretul a urcat peste target) ──────────────────
            if target1 > 0 and price >= target1 and cfg.get("auto_close_on_target"):
                self._close_position(ticker, price, target1, pnl, shares,
                                     "target1_hit", username, cfg)
                return

        # ── Re-analiza AI la interval ─────────────────────────────────────────
        last_analyzed = pos.get("last_checked")
        re_min = cfg.get("re_analyze_min", 30)
        if last_analyzed:
            try:
                last_ts = datetime.fromisoformat(str(last_analyzed))
                elapsed = (datetime.now() - last_ts).total_seconds() / 60
                if elapsed >= re_min and self._predict:
                    self._re_analyze(pos, price, cfg)
            except Exception:
                pass

    def _close_position(self, ticker, price, trigger_price, pnl,
                         shares, reason, username, cfg):
        """Inchide pozitia (SL sau target atins)."""
        logger.info(f"[Monitor] {ticker} INCHIDE: {reason} @ ${price:.2f} PnL=${pnl:.2f}")

        # ── Inregistreaza rezultatul in ai_learning pentru feedback loop ─────
        try:
            import ai_learning as _al
            # Obtine datele pozitiei pentru context complet
            with sqlite3.connect(PIPELINE_DB) as _c:
                row = _c.execute(
                    "SELECT entry_price, direction FROM pipeline_positions WHERE ticker=? AND active=1",
                    (ticker.upper(),)
                ).fetchone()
            entry_p = float(row[0]) if row else price
            direction = str(row[1]) if row else "SHORT"
            _al.record_outcome(
                ticker=ticker, direction=direction,
                entry_price=entry_p, exit_price=price,
                pnl=float(pnl or 0), reason=reason,
                providers=_get_last_providers_for_ticker(ticker),
                prediction_ts=None,
            )
        except Exception as _ale:
            logger.debug(f"[Monitor] ai_learning record_outcome {ticker}: {_ale}")

        # Inchide in DB
        _close_pipeline_position(ticker, price, pnl, reason)
        _log_event(ticker, "closed",
                   price=price, action="closed",
                   reason=reason,
                   details={"pnl": pnl, "shares": shares})

        # Notificare TG
        if self._send_tg:
            icon   = "🎯" if "target" in reason else "🛑"
            emoji  = "💚" if pnl > 0 else "🔴"
            reason_text = {
                "stop_loss_hit": "Stop Loss atins",
                "target1_hit":   "Target 1 atins — profit realizat",
                "target2_hit":   "Target 2 atins — profit maxim",
                "manual":        "Inchis manual",
            }.get(reason, reason)
            msg = (
                f"{icon} <b>POZITIE INCHISA: {ticker}</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━\n"
                f"📌 Motiv: <b>{reason_text}</b>\n"
                f"💲 Pret inchidere: <code>${price:.2f}</code>\n"
                f"{emoji} P&L: <b>${pnl:+.2f}</b> ({shares} actiuni)\n"
                f"⏰ {datetime.now().strftime('%H:%M %d/%m/%Y')}"
            )
            tg_ids = _get_tg_ids_for_user(username)
            for tg in tg_ids:
                self._send_tg(tg, msg)

        # Inchide si in Alpaca daca disponibil
        if self._alpaca_exec and hasattr(self._alpaca_exec, "close_position"):
            try:
                self._alpaca_exec.close_position(ticker)
            except Exception as e:
                logger.debug(f"[Monitor] Alpaca close {ticker}: {e}")

    def _re_analyze(self, pos: dict, price: float, cfg: dict):
        """Re-analiza AI pentru o pozitie activa — toate 3 AI-uri, toate trajectories."""
        ticker = pos["ticker"]
        logger.info(f"[Monitor] {ticker} re-analiza AI (toate trajectories)...")
        stock  = {
            "ticker":      ticker,
            "type":        pos.get("direction", "SHORT"),
            "entry_price": pos.get("entry_price"),
        }
        try:
            result = self._predict(stock, {"price": price, "change_pct": 0}, [])
            if result and result.get("ok"):
                consensus   = result.get("consensus") or {}
                individual  = result.get("individual") or {}
                score_data  = calc_pipeline_score(consensus, pos.get("direction", "SHORT"))
                _update_position(ticker, last_checked=datetime.now().isoformat())

                logger.info(
                    f"[Monitor] {ticker} re-analiza: scor={score_data['score']:.1f}% "
                    f"dir={score_data['direction']} "
                    f"providers={list(individual.keys())}"
                )

                # ── Salveaza trajectories per provider ───────────────────────
                _save_trajectory_predictions(ticker, price, individual)

                # ── Notifica Telegram cu rezumatul tuturor AI-urilor ─────────
                if self._send_tg and individual:
                    _maybe_send_trajectory_alert(
                        ticker, price, pos, individual, consensus,
                        score_data, self._send_tg
                    )

                # ── Daca AI schimba recomandarea → alert urgent ───────────────
                if score_data["direction"] != str(pos.get("direction", "SHORT")).upper():
                    if self._send_tg:
                        agree_count = sum(
                            1 for v in individual.values()
                            if "error" not in v and
                               str(v.get("direction","")).upper() == score_data["direction"]
                        )
                        msg = (
                            f"⚠️ <b>SCHIMBARE DIRECTIE AI: {ticker}</b>\n"
                            f"AI sugereaza acum: <b>{score_data['direction']}</b> "
                            f"({agree_count}/{len(individual)} AI-uri)\n"
                            f"Pozitia curenta: {pos.get('direction','SHORT')}\n"
                            f"Scor nou: <b>{score_data['score']:.1f}%</b>\n"
                            f"💲 Pret: ${price:.2f}\n"
                            f"<i>Revizuieste pozitia!</i>"
                        )
                        for tg in _get_tg_ids_for_user(pos.get("username", "admin")):
                            self._send_tg(tg, msg)
        except Exception as e:
            logger.debug(f"[Monitor] re-analyze {ticker}: {e}")


# ─────────────────────────────────────────────────────────────────────────────
#  DB HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def _save_pipeline_position(**kwargs):
    ticker = str(kwargs.get("ticker","")).upper()
    if not ticker:
        return
    try:
        with sqlite3.connect(PIPELINE_DB) as conn:
            conn.execute("""
                INSERT INTO pipeline_positions
                  (ticker,username,entry_price,current_price,stop_loss,
                   target1,target2,trailing_pct,min_price,shares,direction,
                   score,ap_order_id,last_checked,active)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,1)
                ON CONFLICT(ticker) DO UPDATE SET
                  active=1, entry_price=excluded.entry_price,
                  current_price=excluded.current_price, stop_loss=excluded.stop_loss,
                  target1=excluded.target1, target2=excluded.target2,
                  trailing_pct=excluded.trailing_pct, min_price=excluded.min_price,
                  shares=excluded.shares, score=excluded.score,
                  ap_order_id=excluded.ap_order_id, last_checked=excluded.last_checked,
                  opened_at=CURRENT_TIMESTAMP, closed_at=NULL, close_reason=NULL
            """, (
                ticker,
                kwargs.get("username","admin"),
                kwargs.get("entry_price",0),
                kwargs.get("current_price",0),
                kwargs.get("stop_loss",0),
                kwargs.get("target1",0),
                kwargs.get("target2",0),
                kwargs.get("trailing_pct",2.5),
                kwargs.get("entry_price",0),  # min_price starts at entry for SHORT
                kwargs.get("shares",100),
                kwargs.get("direction","SHORT"),
                kwargs.get("score",0),
                kwargs.get("ap_order_id"),
                datetime.now().isoformat(),
            ))
    except Exception as e:
        logger.debug(f"[Pipeline] _save_pos {ticker}: {e}")


def _update_position(ticker: str, **kwargs):
    if not kwargs:
        return
    sets  = []
    vals  = []
    field_map = {
        "current_price": "current_price",
        "stop_loss":     "stop_loss",
        "min_price":     "min_price",
        "locked_profit": "locked_profit",
        "pnl":           "pnl",
        "last_checked":  "last_checked",
    }
    for k, col in field_map.items():
        if k in kwargs:
            sets.append(f"{col}=?")
            vals.append(kwargs[k])
    if not sets:
        return
    vals.append(ticker.upper())
    try:
        with sqlite3.connect(PIPELINE_DB) as conn:
            conn.execute(
                f"UPDATE pipeline_positions SET {', '.join(sets)} WHERE ticker=? AND active=1",
                vals
            )
    except Exception as e:
        logger.debug(f"[Pipeline] _update_pos {ticker}: {e}")


def _close_pipeline_position(ticker: str, price: float, pnl: float, reason: str):
    try:
        with sqlite3.connect(PIPELINE_DB) as conn:
            conn.execute("""
                UPDATE pipeline_positions
                SET active=0, closed_at=CURRENT_TIMESTAMP,
                    close_reason=?, pnl=?, current_price=?
                WHERE ticker=? AND active=1
            """, (reason, round(pnl, 2), round(price, 4), ticker.upper()))
    except Exception as e:
        logger.debug(f"[Pipeline] _close_pos {ticker}: {e}")


def _get_active_positions() -> list:
    try:
        cols = ["ticker","username","entry_price","current_price","stop_loss",
                "target1","target2","trailing_pct","min_price","locked_profit",
                "shares","direction","score","ap_order_id","last_checked","pnl"]
        with sqlite3.connect(PIPELINE_DB) as conn:
            rows = conn.execute(
                f"SELECT {','.join(cols)} FROM pipeline_positions WHERE active=1"
            ).fetchall()
        return [dict(zip(cols, r)) for r in rows]
    except Exception as e:
        logger.debug(f"[Pipeline] _get_active_pos: {e}")
        return []


def _count_open_positions(username: str = None) -> int:
    try:
        with sqlite3.connect(PIPELINE_DB) as conn:
            if username:
                n = conn.execute(
                    "SELECT COUNT(*) FROM pipeline_positions WHERE active=1 AND username=?",
                    (username,)
                ).fetchone()[0]
            else:
                n = conn.execute(
                    "SELECT COUNT(*) FROM pipeline_positions WHERE active=1"
                ).fetchone()[0]
        return int(n or 0)
    except Exception:
        return 0


def _resolve_tg_ids(stock: dict, cfg: dict) -> list:
    """Extrage toate TG ID-urile relevante."""
    ids = set()
    if stock.get("telegram_id"):
        ids.add(str(stock["telegram_id"]).strip())
    notify = str(cfg.get("notify_tg_id") or "").strip()
    if notify:
        ids.add(notify)
    return [i for i in ids if i]


def _get_tg_ids_for_user(username: str) -> list:
    """Returneaza TG ID-ul userului din web_auth DB."""
    try:
        auth_db = os.path.join(BASE_DIR, "data", "web_auth.db")
        if not os.path.exists(auth_db):
            return []
        with sqlite3.connect(auth_db) as conn:
            rows = conn.execute(
                "SELECT telegram_id FROM web_users WHERE username=? AND telegram_id!=''",
                (username,)
            ).fetchall()
        return [r[0] for r in rows if r[0]]
    except Exception:
        return []


# ─────────────────────────────────────────────────────────────────────────────
#  PUBLIC API — get status / positions
# ─────────────────────────────────────────────────────────────────────────────

def get_pipeline_status() -> dict:
    """Status complet pipeline pentru API."""
    cfg       = load_pipeline_config()
    positions = _get_active_positions()
    try:
        with sqlite3.connect(PIPELINE_DB) as conn:
            recent = conn.execute("""
                SELECT ticker,event_type,score,action,ts
                FROM pipeline_events
                ORDER BY ts DESC LIMIT 20
            """).fetchall()
            events = [{"ticker":r[0],"event":r[1],"score":r[2],"action":r[3],"ts":r[4]}
                      for r in recent]
    except Exception:
        events = []

    return {
        "enabled":          cfg.get("enabled", True),
        "score_threshold":  cfg.get("score_threshold", 65),
        "re_analyze_min":   cfg.get("re_analyze_min", 30),
        "trailing_pct":     cfg.get("trailing_default_pct", 2.5),
        "max_positions":    cfg.get("max_auto_positions", 5),
        "open_positions":   len(positions),
        "positions":        positions,
        "recent_events":    events,
        "monitor_running":  _monitor.is_alive() if _monitor._thread else False,
    }


def close_position_manual(ticker: str, price: float = 0, username: str = "admin") -> dict:
    """Inchide manual o pozitie pipeline."""
    ticker = ticker.upper()
    positions = _get_active_positions()
    pos = next((p for p in positions if p["ticker"] == ticker), None)
    if not pos:
        return {"ok": False, "error": "Pozitie negasita sau deja inchisa"}
    if price <= 0:
        try:
            pass  # pretul va fi 0 daca nu e dat
        except Exception:
            pass
    pnl = (float(pos["entry_price"]) - price) * int(pos["shares"]) if price > 0 else 0
    _close_pipeline_position(ticker, price, pnl, "manual")
    _log_event(ticker, "closed", price=price, action="manual_close",
               details={"pnl": pnl, "username": username})
    return {"ok": True, "ticker": ticker, "pnl": pnl}


# ─────────────────────────────────────────────────────────────────────────────
#  TRAJECTORY HELPERS — Multi-AI analysis per pozitie activa
# ─────────────────────────────────────────────────────────────────────────────

def _save_trajectory_predictions(ticker: str, current_price: float,
                                  individual: dict) -> None:
    """
    Salveaza predictia de trajectorie a fiecarui provider in:
    1. pipeline.db:ai_trajectory_predictions (pentru dashboard TZ)
    2. ai_learning.db:ai_predictions (pentru feedback loop invatare)
    """
    if not individual:
        return

    def _f(pred, k):
        v = pred.get(k)
        if v is None:
            return None
        try:
            return float(str(v).replace("$", "").replace(",", ""))
        except (ValueError, TypeError):
            return None

    # 1. Salveaza in pipeline.db
    rows = []
    for provider, pred in individual.items():
        if "error" in pred:
            continue
        kl = pred.get("key_levels") or {}
        try:
            sup = float(str(kl.get("support",    "0") or 0).replace("$", "")) or None
            res = float(str(kl.get("resistance", "0") or 0).replace("$", "")) or None
        except (ValueError, TypeError):
            sup = res = None

        rows.append((
            ticker.upper(), str(provider).lower(), float(current_price or 0),
            str(pred.get("direction", "NEUTRAL")).upper(),
            int(pred.get("confidence", 50) or 50),
            _f(pred, "price_prediction_1h"),
            _f(pred, "price_prediction_4h"),
            _f(pred, "price_prediction_24h"),
            sup, res,
            str(pred.get("pattern", "") or "")[:120],
            _f(pred, "entry"), _f(pred, "stop_loss"), _f(pred, "target1"),
            str(pred.get("urgency", "LOW") or "LOW"),
            str(pred.get("recommendation", "WAIT") or "WAIT"),
        ))

    if rows:
        try:
            with sqlite3.connect(PIPELINE_DB) as conn:
                conn.executemany("""
                    INSERT INTO ai_trajectory_predictions
                      (ticker, provider, current_price, direction, confidence,
                       price_1h, price_4h, price_24h,
                       support, resistance, pattern,
                       entry, stop_loss, target1, urgency, recommendation)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, rows)
        except Exception as e:
            logger.debug(f"[Pipeline] _save_trajectory_preds {ticker}: {e}")

    # 2. Salveaza in ai_learning.db (feedback loop)
    try:
        import ai_learning as _al
        for provider, pred in individual.items():
            if "error" not in pred:
                _al.save_prediction(ticker, provider, current_price, pred)
    except Exception as e:
        logger.debug(f"[Pipeline] ai_learning save {ticker}: {e}")


def _maybe_send_trajectory_alert(ticker: str, price: float, pos: dict,
                                  individual: dict, consensus: dict,
                                  score_data: dict, send_tg) -> None:
    """
    Trimite alert Telegram compact cu trajectories de la toti AI-ii.
    Se trimite doar la re-analiza (nu la fiecare tick).
    """
    valid = {p: v for p, v in individual.items() if "error" not in v}
    if not valid:
        return

    entry   = float(pos.get("entry_price") or price)
    sl      = float(pos.get("stop_loss") or 0)
    locked  = float(pos.get("locked_profit") or 0)
    pnl     = float(pos.get("pnl") or 0)
    direction = str(pos.get("direction", "SHORT")).upper()

    # Header
    icon = "📈" if direction == "LONG" else "📉"
    pnl_str = f"{'🟢' if pnl >= 0 else '🔴'} ${pnl:+.2f}"
    lines = [
        f"🔬 <b>RE-ANALIZA {ticker}</b> ({direction}) {icon}",
        f"Pret: <code>${price:.2f}</code> | Entry: <code>${entry:.2f}</code>",
        f"P&L curent: <b>{pnl_str}</b> | Blocat: ${locked:.2f}",
        f"SL: <code>${sl:.2f}</code>",
        f"━━━━━━━━━━━━━━━━━━━━━━",
        f"🤖 Trajectories AI ({len(valid)} providers):",
    ]

    for prov, pred in valid.items():
        dir_icon = "📈" if str(pred.get("direction","")).upper() == "LONG" else "📉"
        p1h  = pred.get("price_prediction_1h")
        p4h  = pred.get("price_prediction_4h")
        p24h = pred.get("price_prediction_24h")
        traj = ""
        if p1h:
            try:
                traj += f"1h=${float(p1h):.2f} "
            except (ValueError, TypeError):
                pass
        if p4h:
            try:
                traj += f"4h=${float(p4h):.2f} "
            except (ValueError, TypeError):
                pass
        if p24h:
            try:
                traj += f"24h=${float(p24h):.2f}"
            except (ValueError, TypeError):
                pass
        conf = pred.get("confidence", 50)
        lines.append(
            f"  • <b>{prov}</b>: {dir_icon} {pred.get('direction','?')} "
            f"{conf}% | {traj}"
        )

    # Consensus
    lines.append(f"━━━━━━━━━━━━━━━━━━━━━━")
    lines.append(
        f"📊 Consensus: <b>{score_data['direction']}</b> "
        f"scor={score_data['score']:.0f}% | "
        f"acord={consensus.get('agreement_score', 0)}%"
    )

    msg = "\n".join(lines)
    tg_ids = _get_tg_ids_for_user(pos.get("username", "admin"))
    for tg_id in tg_ids:
        try:
            send_tg(tg_id, msg)
        except Exception:
            pass


def _get_last_providers_for_ticker(ticker: str) -> list:
    """Returneaza lista provider-elor care au facut ultima predictie pentru ticker."""
    try:
        with sqlite3.connect(PIPELINE_DB) as conn:
            rows = conn.execute("""
                SELECT DISTINCT provider FROM ai_trajectory_predictions
                WHERE ticker=? AND ts >= datetime('now', '-24 hours')
            """, (ticker.upper(),)).fetchall()
        return [r[0] for r in rows] if rows else []
    except Exception:
        return []


def get_position_trajectories(ticker: str, limit_per_provider: int = 5) -> dict:
    """
    Returneaza ultimele predictii de trajectorie per provider pentru un ticker.
    Format compatibil cu API-ul mobil /api/tz/trajectory/<symbol>.
    """
    ticker = ticker.upper()
    try:
        with sqlite3.connect(PIPELINE_DB) as conn:
            rows = conn.execute("""
                SELECT provider, ts, direction, confidence,
                       price_1h, price_4h, price_24h,
                       support, resistance, pattern,
                       entry, stop_loss, target1,
                       current_price, urgency, recommendation
                  FROM ai_trajectory_predictions
                 WHERE ticker = ?
                 ORDER BY ts DESC
                 LIMIT ?
            """, (ticker, limit_per_provider * 6)).fetchall()
    except Exception as e:
        logger.debug(f"[Pipeline] get_position_trajectories {ticker}: {e}")
        return {"ticker": ticker, "predictions": [], "consensus": {}}

    cols = ["provider", "ts", "direction", "confidence",
            "price_1h", "price_4h", "price_24h",
            "support", "resistance", "pattern",
            "entry", "stop_loss", "target1",
            "current_price", "urgency", "recommendation"]

    predictions = [dict(zip(cols, r)) for r in rows]

    # Calculeaza consensus din ultima runda (ultimele N provider-e unice)
    seen_providers: set = set()
    latest: list = []
    for p in predictions:
        if p["provider"] not in seen_providers:
            seen_providers.add(p["provider"])
            latest.append(p)

    consensus: dict = {}
    if latest:
        dir_votes: dict = {}
        for p in latest:
            d = str(p.get("direction") or "NEUTRAL").upper()
            dir_votes[d] = dir_votes.get(d, 0) + 1
        best_dir   = max(dir_votes, key=dir_votes.__getitem__)
        agree_pct  = round(dir_votes[best_dir] / len(latest) * 100)
        p1h_vals   = [p["price_1h"]  for p in latest if p.get("price_1h")]
        p4h_vals   = [p["price_4h"]  for p in latest if p.get("price_4h")]
        p24h_vals  = [p["price_24h"] for p in latest if p.get("price_24h")]
        consensus  = {
            "direction":    best_dir,
            "agreement":    agree_pct,
            "providers":    len(latest),
            "price_1h":     round(sum(p1h_vals)  / len(p1h_vals),  2) if p1h_vals  else None,
            "price_4h":     round(sum(p4h_vals)  / len(p4h_vals),  2) if p4h_vals  else None,
            "price_24h":    round(sum(p24h_vals) / len(p24h_vals), 2) if p24h_vals else None,
        }

    return {
        "ticker":      ticker,
        "predictions": predictions[:limit_per_provider * len(seen_providers)],
        "latest":      latest,
        "consensus":   consensus,
        "updated_at":  predictions[0]["ts"] if predictions else None,
    }


# ─────────────────────────────────────────────────────────────────────────────
#  SINGLETON MONITOR
# ─────────────────────────────────────────────────────────────────────────────

_monitor = PipelineMonitor()


def get_monitor() -> PipelineMonitor:
    return _monitor


# ─────────────────────────────────────────────────────────────────────────────
#  FLASK ROUTES REGISTRATION
# ─────────────────────────────────────────────────────────────────────────────

def register_pipeline_routes(app, require_admin=None, send_telegram=None,
                              get_price_fn=None, predict_fn=None, alpaca_executor=None):
    """
    Inregistreaza rutele Flask pentru pipeline.

    GET  /api/pipeline/status      — status + pozitii active + events recente
    GET  /api/pipeline/config      — citeste configuratia
    POST /api/pipeline/config      — salveaza configuratia
    POST /api/pipeline/analyze     — forteaza analiza pentru un ticker
    POST /api/pipeline/close/<tk>  — inchide manual o pozitie
    GET  /api/pipeline/history     — istoricul evenimentelor
    POST /api/pipeline/start       — porneste monitorizarea
    POST /api/pipeline/stop        — opreste monitorizarea
    """
    from flask import request, jsonify
    admin = require_admin if require_admin else (lambda f: f)

    @app.route("/api/pipeline/status")
    @admin
    def pipeline_status():
        return jsonify({"ok": True, **get_pipeline_status()})

    @app.route("/api/pipeline/config", methods=["GET"])
    @admin
    def pipeline_config_get():
        return jsonify({"ok": True, "config": load_pipeline_config()})

    @app.route("/api/pipeline/config", methods=["POST"])
    @admin
    def pipeline_config_set():
        body = request.get_json(silent=True) or {}
        cfg  = load_pipeline_config()
        cfg.update({k: v for k, v in body.items() if k in _DEFAULT_CONFIG})
        save_pipeline_config(cfg)
        return jsonify({"ok": True, "config": cfg})

    @app.route("/api/pipeline/analyze", methods=["POST"])
    @admin
    def pipeline_force_analyze():
        """Forteaza analiza pipeline pentru un ticker din watchlist."""
        body    = request.get_json(silent=True) or {}
        ticker  = str(body.get("ticker","")).upper().strip()
        if not ticker:
            return jsonify({"ok": False, "error": "ticker lipsa"}), 400
        if not predict_fn or not get_price_fn:
            return jsonify({"ok": False, "error": "AI sau price provider indisponibil"}), 503

        from server import _wl_owner_username, _load_user_watchlist
        owner  = _wl_owner_username()
        wl     = _load_user_watchlist(owner)
        stock  = next((s for s in wl.get("stocks",[]) if s["ticker"]==ticker), None)
        if not stock:
            stock = {"ticker": ticker, "type": "SHORT", "telegram_id": ""}

        def _bg():
            result = run_pipeline_for_ticker(
                stock, send_telegram or (lambda *a,**k: (False,"")),
                get_price_fn, predict_fn, alpaca_executor, owner
            )
            logger.info(f"[Pipeline] Force analyze {ticker}: {result}")

        threading.Thread(target=_bg, daemon=True, name=f"pipeline_{ticker}").start()
        return jsonify({"ok": True, "msg": f"Analiza pipeline pornita pentru {ticker}"})

    @app.route("/api/pipeline/close/<ticker>", methods=["POST"])
    @admin
    def pipeline_close(ticker: str):
        body  = request.get_json(silent=True) or {}
        price = float(body.get("price", 0))
        from server import _wl_owner_username
        result = close_position_manual(ticker, price, _wl_owner_username())
        return jsonify(result)

    @app.route("/api/pipeline/history")
    @admin
    def pipeline_history():
        limit = int(request.args.get("limit", 100))
        try:
            cols = ["id","ts","ticker","event_type","score","direction",
                    "confidence","agreement","price","entry","stop_loss",
                    "target1","action","reason","tg_sent","ap_order_id"]
            with sqlite3.connect(PIPELINE_DB) as conn:
                rows = conn.execute(
                    f"SELECT {','.join(cols)} FROM pipeline_events "
                    f"ORDER BY ts DESC LIMIT ?", (limit,)
                ).fetchall()
            return jsonify({"ok": True, "events": [dict(zip(cols,r)) for r in rows]})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500

    @app.route("/api/pipeline/start", methods=["POST"])
    @admin
    def pipeline_start():
        if not get_price_fn or not predict_fn:
            return jsonify({"ok": False, "error": "Functii price/predict nedisponibile"}), 503
        _monitor.start(
            send_telegram=send_telegram or (lambda *a,**k: (False,"")),
            get_price_fn=get_price_fn,
            predict_fn=predict_fn,
            alpaca_executor=alpaca_executor,
        )
        return jsonify({"ok": True, "msg": "Pipeline monitor pornit ✅"})

    @app.route("/api/pipeline/stop", methods=["POST"])
    @admin
    def pipeline_stop():
        _monitor.stop()
        return jsonify({"ok": True, "msg": "Pipeline monitor oprit"})

    logger.info("[Pipeline] ✅ Rute pipeline inregistrate")
