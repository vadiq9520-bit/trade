#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
HYBRID_TRADER.PY — Orchestrator: HybridTradingBot
===================================================
Clasa principală care coordonează cei 3 agenți AI:

  Agent 1 (AgentLLM)          → Analiză fundamentală + sentiment + dezbatere Bull/Bear
  Agent 2 (AgentRLEnsemble)   → Analiză tehnică + SVM/RF ensemble + RL optional
  Agent 3 (AgentRiskManager)  → VAE regime + risk management + decizie finală

Flux:
  1. analyze_ticker(symbol)
     ├─ Agent1.analyze(symbol)  ┐ paralel
     ├─ Agent2.analyze(symbol)  ┘
     └─ Agent3.decide(signal1, signal2) → HybridDecision

  2. execute(decision)
     └─ AlpacaExecutor.receive_signal(...)  ← integrare cu sistemul existent

API REST (Flask routes înregistrate în server.py):
  POST /api/hybrid/analyze        → analizează un ticker
  GET  /api/hybrid/status         → statusul sistemului
  GET  /api/hybrid/history        → istoricul deciziilor
  POST /api/hybrid/train/<symbol> → pornește antrenarea modelelor
  POST /api/hybrid/execute        → execută direct o decizie

Telegram:
  /hybrid <TICKER>  → analizează și execută dacă signal e strong
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError as FutureTimeout
from datetime import datetime
from typing import Dict, List, Optional

logger = logging.getLogger("hybrid_trader")

BASE_DIR   = os.path.dirname(os.path.abspath(__file__))
HYBRID_DB  = os.path.join(BASE_DIR, "data", "hybrid_decisions.db")
CMD_DB     = os.path.join(BASE_DIR, "user_commands.db")
IMPORTS_WL = os.path.join(BASE_DIR, "imports", "watchlist.json")
os.makedirs(os.path.join(BASE_DIR, "data"),    exist_ok=True)
os.makedirs(os.path.join(BASE_DIR, "imports"), exist_ok=True)


# ─────────────────────────────────────────────────────────────────────────────
#  WATCHLIST INTEGRATION
# ─────────────────────────────────────────────────────────────────────────────

def _direction_to_wl_type(direction: str) -> str:
    """Convertește direcția Hybrid AI în tipul watchlist."""
    d = direction.upper()
    if d in ("SHORT", "BEARISH"):   return "SHORT"
    if d in ("LONG",  "BULLISH"):   return "LONG"
    return "WATCH"


def add_ticker_to_watchlist(
    symbol: str,
    trade_type: str,
    notes: str = "",
    entry: float = 0.0,
    stop_loss: float = 0.0,
    take_profit: float = 0.0,
) -> bool:
    """
    Adaugă sau actualizează un ticker în ambele surse de watchlist:
      1. user_commands.db  → folosit de trading.py / Telegram
      2. imports/watchlist.json → monitorizare continuă server

    Returnează True dacă ticker-ul a fost adăugat/actualizat cu succes.
    """
    ticker = symbol.upper().strip()
    wl_type = trade_type.upper()
    ts = datetime.now().isoformat()

    # ── 1. user_commands.db ──────────────────────────────────────────────────
    try:
        admin_id = int(os.getenv("ADMIN_USER_ID", "0") or 0)
        with sqlite3.connect(CMD_DB, timeout=10) as c:
            c.execute("PRAGMA journal_mode=WAL")
            # Asigură că tabela există (cu toate coloanele necesare)
            c.execute("""
                CREATE TABLE IF NOT EXISTS watchlist (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id     INTEGER NOT NULL DEFAULT 0,
                    ticker      TEXT    NOT NULL,
                    type        TEXT    NOT NULL DEFAULT 'WATCH',
                    telegram_id TEXT    NOT NULL DEFAULT '',
                    notes       TEXT    NOT NULL DEFAULT '',
                    entry_price REAL,
                    stop_loss   REAL,
                    take_profit REAL,
                    tags        TEXT    NOT NULL DEFAULT '',
                    priority    INTEGER NOT NULL DEFAULT 1,
                    added_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(user_id, ticker)
                )
            """)
            c.execute("""
                INSERT INTO watchlist (user_id, ticker, type, notes, entry_price, stop_loss, take_profit,
                                       tags, priority, added_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(user_id, ticker) DO UPDATE SET
                    type        = excluded.type,
                    notes       = excluded.notes,
                    entry_price = excluded.entry_price,
                    stop_loss   = excluded.stop_loss,
                    take_profit = excluded.take_profit,
                    updated_at  = excluded.updated_at
            """, (
                admin_id, ticker, wl_type,
                notes or f"Hybrid AI — {wl_type}",
                entry or None, stop_loss or None, take_profit or None,
                "hybrid_ai", 2, ts, ts,
            ))
            c.commit()
    except Exception as e:
        logger.warning(f"[WL] user_commands.db {ticker}: {e}")

    # ── 2. imports/watchlist.json ────────────────────────────────────────────
    try:
        records: list = []
        if os.path.exists(IMPORTS_WL):
            try:
                with open(IMPORTS_WL, encoding="utf-8") as f:
                    raw = json.load(f)
                records = raw if isinstance(raw, list) else raw.get("stocks", [])
            except Exception:
                records = []

        # Upsert
        found = False
        for i, r in enumerate(records):
            if r.get("ticker", "").upper() == ticker:
                records[i].update({
                    "type": wl_type, "notes": notes or records[i].get("notes", ""),
                    "entry_price": entry or r.get("entry_price"),
                    "stop_loss":   stop_loss or r.get("stop_loss"),
                    "take_profit": take_profit or r.get("take_profit"),
                    "updated_at":  ts,
                })
                found = True
                break
        if not found:
            records.append({
                "ticker":      ticker,
                "type":        wl_type,
                "notes":       notes or f"Hybrid AI — {wl_type}",
                "entry_price": entry or None,
                "stop_loss":   stop_loss or None,
                "take_profit": take_profit or None,
                "telegram_id": "",
                "market_type": "stock",
                "source":      "hybrid_ai",
                "added_at":    ts,
            })

        tmp = IMPORTS_WL + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(records, f, indent=2, ensure_ascii=False)
        os.replace(tmp, IMPORTS_WL)
        logger.info(f"[WL] {ticker} ({wl_type}) adăugat în watchlist")
        return True
    except Exception as e:
        logger.warning(f"[WL] imports/watchlist.json {ticker}: {e}")
        return False

# ─────────────────────────────────────────────────────────────────────────────
#  DB INIT
# ─────────────────────────────────────────────────────────────────────────────

def _init_db() -> None:
    with sqlite3.connect(HYBRID_DB, timeout=20) as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("""
            CREATE TABLE IF NOT EXISTS hybrid_decisions (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                ts           TEXT    DEFAULT (datetime('now')),
                symbol       TEXT    NOT NULL,
                action       TEXT    DEFAULT 'PASS',
                direction    TEXT    DEFAULT 'NEUTRAL',
                confidence   REAL    DEFAULT 50,
                position_size INTEGER DEFAULT 0,
                entry_price  REAL    DEFAULT 0,
                stop_loss    REAL    DEFAULT 0,
                take_profit  REAL    DEFAULT 0,
                regime       TEXT    DEFAULT 'KNOWN',
                regime_score REAL    DEFAULT 0,
                conservative INTEGER DEFAULT 0,
                final_score  REAL    DEFAULT 50,
                signal_llm   TEXT    DEFAULT 'NEUTRAL',
                signal_rl    TEXT    DEFAULT 'NEUTRAL',
                llm_conf     REAL    DEFAULT 50,
                rl_conf      REAL    DEFAULT 50,
                blocking_reason TEXT DEFAULT '',
                executed     INTEGER DEFAULT 0,
                exec_result  TEXT    DEFAULT ''
            )
        """)
        c.execute("CREATE INDEX IF NOT EXISTS idx_hd_ts ON hybrid_decisions(ts DESC)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_hd_sym ON hybrid_decisions(symbol)")
        c.commit()

_init_db()


def _save_decision(decision) -> int:
    """Salvează o decizie în SQLite. Returnează id-ul rândului."""
    try:
        with sqlite3.connect(HYBRID_DB, timeout=15) as c:
            cursor = c.execute("""
                INSERT INTO hybrid_decisions
                (symbol, action, direction, confidence, position_size,
                 entry_price, stop_loss, take_profit, regime, regime_score,
                 conservative, final_score, signal_llm, signal_rl,
                 llm_conf, rl_conf, blocking_reason)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (
                decision.symbol, decision.action, decision.direction,
                decision.confidence, decision.position_size,
                decision.entry_price, decision.stop_loss, decision.take_profit,
                decision.regime, decision.regime_score,
                1 if decision.conservative_mode else 0,
                decision.final_score,
                decision.signal_llm_dir, decision.signal_rl_dir,
                decision.llm_confidence, decision.rl_confidence,
                decision.blocking_reason,
            ))
            c.commit()
            return cursor.lastrowid
    except Exception as e:
        logger.debug(f"[HybridTrader] _save_decision: {e}")
        return -1


def _update_exec_result(row_id: int, result: str, executed: bool = True) -> None:
    """Actualizează rezultatul execuției în DB."""
    try:
        with sqlite3.connect(HYBRID_DB, timeout=15) as c:
            c.execute(
                "UPDATE hybrid_decisions SET executed=?, exec_result=? WHERE id=?",
                (1 if executed else 0, result[:500], row_id)
            )
            c.commit()
    except Exception as e:
        logger.debug(f"[HybridTrader] _update_exec_result: {e}")


def get_hybrid_history(limit: int = 20) -> List[dict]:
    """Returnează istoricul deciziilor hybrid."""
    try:
        with sqlite3.connect(HYBRID_DB, timeout=10) as c:
            c.row_factory = sqlite3.Row
            rows = c.execute(
                "SELECT * FROM hybrid_decisions ORDER BY ts DESC LIMIT ?", (limit,)
            ).fetchall()
        return [dict(r) for r in rows]
    except Exception as e:
        logger.debug(f"[HybridTrader] get_hybrid_history: {e}")
        return []


# ─────────────────────────────────────────────────────────────────────────────
#  HYBRID TRADING BOT
# ─────────────────────────────────────────────────────────────────────────────

class HybridTradingBot:
    """
    Orchestrator principal al sistemului hybrid cu 3 agenți AI.

    Utilizare:
        bot = HybridTradingBot()
        bot.startup_train(["AAPL", "NVDA"])   # antrenare în background
        decision = bot.analyze_ticker("AAPL")
        print(decision.to_telegram_message())
        result = bot.execute(decision)
    """

    def __init__(self):
        from agent_llm          import get_agent_llm
        from agent_rl_ensemble  import get_agent_rl
        from agent_risk_manager import get_risk_manager

        self.agent_llm  = get_agent_llm()
        self.agent_rl   = get_agent_rl()
        self.agent_risk = get_risk_manager()
        self._analysis_lock = threading.Lock()

    def startup_train(self, symbols: List[str]) -> None:
        """
        Pornește antrenarea modelelor în background pentru lista de simboluri.
        Apelată din main.py la startup.
        """
        for sym in symbols:
            try:
                logger.info(f"[HybridTrader] Pornesc antrenare background: {sym}")
                self.agent_rl.train(sym, async_mode=True)
                self.agent_risk.train_vae(sym, async_mode=True)
            except Exception as e:
                logger.debug(f"[HybridTrader] startup_train {sym}: {e}")

    def analyze_ticker(
        self,
        symbol: str,
        auto_execute: bool = False,
        add_watchlist: bool = False,
        timeout_sec: float = 60.0,
    ) -> "HybridDecision":
        """
        Analizează un ticker cu cei 3 agenți și returnează decizia finală.

        Args:
            symbol:        Simbol stock/crypto (ex: AAPL, NVDA, BTC-USD)
            auto_execute:  Execută automat via Alpaca când decizia e BUY/SELL_SHORT
            add_watchlist: Adaugă ticker-ul în watchlist cu tipul din decizie
            timeout_sec:   Timeout pentru Agent1 + Agent2 (default 60s)
        """
        from agent_risk_manager import HybridDecision

        sym = symbol.upper().strip()
        logger.info(f"[HybridTrader] Analizez {sym} (auto_execute={auto_execute})")
        t0  = time.time()

        # ── Rulează Agent1 și Agent2 în PARALEL ──────────────────────────────
        llm_signal = None
        rl_signal  = None

        with ThreadPoolExecutor(max_workers=2, thread_name_prefix="HybridAgent") as ex:
            fut_llm = ex.submit(self.agent_llm.analyze,  sym)
            fut_rl  = ex.submit(self.agent_rl.analyze,   sym)

            try:
                llm_signal = fut_llm.result(timeout=timeout_sec)
            except (FutureTimeout, Exception) as e:
                logger.warning(f"[HybridTrader] Agent1 (LLM) timeout/err: {e}")
                # Semnal neutru fallback
                from agent_llm import LLMSignal
                llm_signal = LLMSignal(symbol=sym, direction="NEUTRAL", confidence=50.0)

            try:
                rl_signal = fut_rl.result(timeout=timeout_sec)
            except (FutureTimeout, Exception) as e:
                logger.warning(f"[HybridTrader] Agent2 (RL) timeout/err: {e}")
                from agent_rl_ensemble import RLSignal
                rl_signal = RLSignal()
                rl_signal.symbol = sym
                rl_signal.direction = "NEUTRAL"
                rl_signal.confidence = 50.0

        # ── Agent3: Risk management + decizie finală ──────────────────────────
        decision = self.agent_risk.decide(sym, llm_signal, rl_signal)

        # Salvare în DB
        row_id = _save_decision(decision)

        elapsed = round(time.time() - t0, 2)
        logger.info(
            f"[HybridTrader] {sym}: {decision.action} conf={decision.confidence:.1f}% "
            f"regime={decision.regime} în {elapsed:.1f}s"
        )

        # Auto-execuție
        if auto_execute and decision.action in ("BUY", "SELL_SHORT"):
            exec_result = self.execute(decision)
            _update_exec_result(row_id, json.dumps(exec_result), bool(exec_result.get("ok")))

        # Adaugă în watchlist dacă cerut (sau întotdeauna când decizia e BUY/SELL_SHORT)
        if add_watchlist or decision.action in ("BUY", "SELL_SHORT"):
            wl_type = _direction_to_wl_type(decision.direction)
            notes = (
                f"Hybrid AI {decision.action} | conf={decision.confidence:.0f}% | "
                f"regime={decision.regime} | LLM={decision.signal_llm_dir} RL={decision.signal_rl_dir}"
            )
            add_ticker_to_watchlist(
                symbol     = sym,
                trade_type = wl_type,
                notes      = notes,
                entry      = decision.entry_price,
                stop_loss  = decision.stop_loss,
                take_profit= decision.take_profit,
            )

        return decision

    def execute(self, decision) -> dict:
        """
        Execută decizia via AlpacaExecutor.receive_signal().
        Integrare directă cu sistemul existent fără modificări.
        """
        if decision.action not in ("BUY", "SELL_SHORT"):
            return {"ok": False, "reason": "PASS decision — nu se execută"}

        try:
            from alpaca_executor import get_executor
            exc = get_executor()
            if not exc or not exc.is_configured():
                return {"ok": False, "reason": "AlpacaExecutor neconfigurat"}

            # Mapare la tipurile de semnal existente
            if decision.action == "BUY":
                signal_type = "STRONG_LONG" if decision.confidence >= 85 else "LONG"
            else:
                signal_type = "STRONG_SHORT" if decision.confidence >= 85 else "SHORT"

            consensus = "3/3" if decision.confidence >= 85 else "2/3"

            result = exc.receive_signal(
                symbol      = decision.symbol,
                consensus   = consensus,
                top_signal  = signal_type,
                confidence  = int(decision.confidence),
                entry       = decision.entry_price,
                stop_loss   = decision.stop_loss,
                take_profit = decision.take_profit,
                source_data = {
                    "source":    "hybrid_trader",
                    "regime":    decision.regime,
                    "final_score": decision.final_score,
                    "llm_dir":   decision.signal_llm_dir,
                    "rl_dir":    decision.signal_rl_dir,
                },
            )
            result["ok"] = result.get("action") not in ("error", "skip")
            return result

        except Exception as e:
            logger.error(f"[HybridTrader] execute {decision.symbol}: {e}")
            return {"ok": False, "error": str(e)}

    def get_status(self) -> dict:
        """Returnează statusul complet al sistemului pentru API/Telegram."""
        trained_symbols = list(self.agent_rl._classifiers.keys())
        vae_trained     = [
            sym for sym, trained in self.agent_risk._vae_trained.items() if trained
        ]
        training_status = {
            sym: self.agent_rl.get_training_status(sym)
            for sym in set(list(self.agent_rl._training_status.keys()) + trained_symbols)
        }
        return {
            "ok":             True,
            "agents": {
                "agent1_llm":     "ready",
                "agent2_rl":      f"{len(trained_symbols)} simboluri antrenate",
                "agent3_risk":    f"VAE antrenat: {vae_trained}",
            },
            "models_trained": trained_symbols,
            "vae_trained":    vae_trained,
            "training_status": training_status,
            "risk_config":    self.agent_risk.cfg,
            "daily_pnl_pct":  round(self.agent_risk._daily_pnl, 2),
            "open_positions": self.agent_risk._open_positions,
        }


# Instanță singleton
_hybrid_bot_instance: Optional[HybridTradingBot] = None

def get_hybrid_bot() -> HybridTradingBot:
    """Returnează instanța singleton HybridTradingBot."""
    global _hybrid_bot_instance
    if _hybrid_bot_instance is None:
        _hybrid_bot_instance = HybridTradingBot()
    return _hybrid_bot_instance


# ─────────────────────────────────────────────────────────────────────────────
#  FLASK ROUTES
# ─────────────────────────────────────────────────────────────────────────────

def register_hybrid_routes(app, require_admin=None) -> None:
    """Înregistrează rutele Flask pentru sistemul hybrid."""
    from flask import request, jsonify

    def _admin(f):
        return require_admin(f) if require_admin else f

    @app.route("/api/hybrid/analyze", methods=["POST"])
    @_admin
    def hybrid_analyze():
        """
        POST /api/hybrid/analyze
        Body: {"symbol": "AAPL", "auto_execute": false, "add_watchlist": true}
        """
        data        = request.get_json(force=True, silent=True) or {}
        symbol      = str(data.get("symbol", "")).upper().strip()
        auto_exec   = bool(data.get("auto_execute", False))
        add_wl      = bool(data.get("add_watchlist", True))

        if not symbol:
            return jsonify({"ok": False, "error": "symbol lipsă"}), 400

        try:
            bot      = get_hybrid_bot()
            decision = bot.analyze_ticker(
                symbol, auto_execute=auto_exec,
                add_watchlist=add_wl, timeout_sec=55.0,
            )
            return jsonify({"ok": True, "decision": decision.to_dict()})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500

    @app.route("/api/hybrid/status", methods=["GET"])
    @_admin
    def hybrid_status():
        """GET /api/hybrid/status — statusul sistemului hybrid."""
        try:
            bot = get_hybrid_bot()
            return jsonify(bot.get_status())
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)})

    @app.route("/api/hybrid/history", methods=["GET"])
    @_admin
    def hybrid_history():
        """GET /api/hybrid/history?limit=20 — istoricul deciziilor."""
        limit = min(100, max(1, int(request.args.get("limit", 20))))
        return jsonify({"ok": True, "history": get_hybrid_history(limit)})

    @app.route("/api/hybrid/train/<symbol>", methods=["POST"])
    @_admin
    def hybrid_train(symbol: str):
        """POST /api/hybrid/train/AAPL — pornește antrenarea modelelor."""
        sym = symbol.upper().strip()
        try:
            bot = get_hybrid_bot()
            bot.agent_rl.train(sym, async_mode=True)
            bot.agent_risk.train_vae(sym, async_mode=True)
            return jsonify({"ok": True, "msg": f"Antrenare pornită pentru {sym}"})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)})

    logger.info("[HybridTrader] Rute Flask înregistrate: /api/hybrid/*")
