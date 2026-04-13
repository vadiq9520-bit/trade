#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TRADE_LEARNER.PY — Auto-învățare și auto-dezvoltare din fiecare trade
=====================================================================
Captează contextul complet la deschiderea unui trade și rezultatul la
închidere (SL / TP / manual), apoi analizează periodic performanța pentru:

  1. Ajustare automată score_threshold în data/pipeline_config.json
     - Win rate < 50%  → threshold mai strict  (pierde mai puțin)
     - Win rate > 50%  → threshold mai relaxat (prinde mai multe oportunități)

  2. Statistici per semnal (STRONG_SHORT / SHORT / STRONG_LONG / LONG)
     și per sesiune (premarket / market_hours / afterhours)

  3. Scriere principii auto-învățate în bot_memory.db → trade_principles
     (source='auto_learner', priority=10 — suprascrierte la fiecare ciclu)

  4. Raport Telegram la fiecare ciclu de analiză cu:
     - Win rate global + per bucket confidence
     - Win rate per consens (2/3 vs 3/3)
     - Modificări aplicate automat

Integrare:
  alpaca_executor._execute_short_auto  → record_entry(side='short')
  alpaca_executor._execute_long_auto   → record_entry(side='long')
  alpaca_executor._sync_orders_and_pnl → record_outcome(outcome='sl'/'tp')
  alpaca_executor._on_position_closed  → record_outcome(outcome='manual')
  main.py                              → get_learner()  (inițializare + start thread)

Config env:
  LEARNER_INTERVAL_MIN = 60   # interval analiză periodică (minute)
  LEARNER_MIN_TRADES   = 10   # min. trade-uri pentru ajustare threshold
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
from datetime import datetime
from typing import Optional

logger = logging.getLogger("trade_learner")

BASE_DIR   = os.path.dirname(os.path.abspath(__file__))
LEARNER_DB = os.path.join(BASE_DIR, "data", "trade_learner.db")
BOT_MEM_DB = os.path.join(BASE_DIR, "data", "bot_memory.db")
CFG_FILE   = os.path.join(BASE_DIR, "data", "pipeline_config.json")

ANALYSIS_INTERVAL_MIN = int(os.getenv("LEARNER_INTERVAL_MIN", "60"))
MIN_TRADES            = int(os.getenv("LEARNER_MIN_TRADES",   "10"))
THRESHOLD_MIN         = 45.0
THRESHOLD_MAX         = 90.0


# ─────────────────────────────────────────────────────────────────────────────
#  SINGLETON
# ─────────────────────────────────────────────────────────────────────────────

class TradeLearner:
    """
    Singleton thread-safe.
    Se inițializează o singură dată per proces și pornește imediat
    thread-ul de analiză periodică.
    """

    _instance: Optional["TradeLearner"] = None
    _cls_lock = threading.Lock()

    def __new__(cls) -> "TradeLearner":
        with cls._cls_lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance._initialized = False
            return cls._instance

    def __init__(self) -> None:
        if self._initialized:
            return
        self._initialized = True

        # Callback Telegram (setat opțional din afară)
        self._notify_fn   = None
        self._admin_ids: list = []

        os.makedirs(os.path.dirname(LEARNER_DB), exist_ok=True)
        self._init_db()

        self._stop_event = threading.Event()
        threading.Thread(
            target=self._analysis_loop,
            daemon=True,
            name="TradeLearner",
        ).start()
        logger.info(
            "[TradeLearner] Inițializat. Interval analiză: %d min, "
            "min trade-uri: %d",
            ANALYSIS_INTERVAL_MIN, MIN_TRADES,
        )

    # ── DB ────────────────────────────────────────────────────────────────────

    def _init_db(self) -> None:
        with sqlite3.connect(LEARNER_DB) as conn:
            conn.executescript("""
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=NORMAL;

                CREATE TABLE IF NOT EXISTS trade_entries (
                    id               INTEGER PRIMARY KEY AUTOINCREMENT,
                    client_order_id  TEXT UNIQUE NOT NULL,
                    symbol           TEXT NOT NULL,
                    side             TEXT NOT NULL,        -- 'short' | 'long'
                    entry_price      REAL NOT NULL DEFAULT 0,
                    stop_loss        REAL NOT NULL DEFAULT 0,
                    take_profit      REAL NOT NULL DEFAULT 0,
                    confidence       INTEGER DEFAULT 0,
                    consensus        TEXT    DEFAULT '',   -- '3/3', '2/3'
                    top_signal       TEXT    DEFAULT '',   -- STRONG_SHORT etc.
                    time_of_day      TEXT    DEFAULT '',   -- premarket / market_hours / afterhours
                    paper_mode       INTEGER DEFAULT 1,
                    entry_ts         TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    outcome          TEXT    DEFAULT NULL, -- 'sl'|'tp'|'manual'|NULL
                    exit_price       REAL    DEFAULT NULL,
                    pnl              REAL    DEFAULT NULL,
                    exit_ts          TIMESTAMP DEFAULT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_le_symbol  ON trade_entries(symbol);
                CREATE INDEX IF NOT EXISTS idx_le_outcome ON trade_entries(outcome);
                CREATE INDEX IF NOT EXISTS idx_le_ts      ON trade_entries(entry_ts DESC);

                CREATE TABLE IF NOT EXISTS learner_stats (
                    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
                    computed_at         TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    signal_type         TEXT,
                    direction           TEXT,
                    total_trades        INTEGER DEFAULT 0,
                    wins                INTEGER DEFAULT 0,
                    losses              INTEGER DEFAULT 0,
                    win_rate            REAL    DEFAULT 0.0,
                    avg_pnl             REAL    DEFAULT 0.0,
                    suggested_threshold REAL    DEFAULT NULL,
                    notes               TEXT    DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS param_history (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    param_name  TEXT NOT NULL,
                    old_value   TEXT,
                    new_value   TEXT,
                    reason      TEXT,
                    changed_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

    # ── Setup extern ──────────────────────────────────────────────────────────

    def setup(self, notify_fn, admin_ids: list) -> None:
        """Injectează callback-ul Telegram (apelat din alpaca_executor.setup)."""
        self._notify_fn  = notify_fn
        self._admin_ids  = [str(a) for a in (admin_ids or []) if a]

    # ── Înregistrare intrare trade ────────────────────────────────────────────

    def record_entry(
        self,
        client_order_id: str,
        symbol: str,
        side: str,
        entry_price: float,
        stop_loss: float,
        take_profit: float,
        confidence: int   = 0,
        consensus: str    = "",
        top_signal: str   = "",
        paper_mode: bool  = True,
    ) -> None:
        """Salvează contextul complet la deschiderea unui trade."""
        now = datetime.utcnow()
        h   = now.hour
        if (h == 12) or (h == 13 and now.minute < 30):
            tod = "premarket"
        elif 13 <= h < 21:
            tod = "market_hours"
        else:
            tod = "afterhours"

        try:
            with sqlite3.connect(LEARNER_DB) as conn:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO trade_entries
                        (client_order_id, symbol, side,
                         entry_price, stop_loss, take_profit,
                         confidence, consensus, top_signal,
                         time_of_day, paper_mode)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?)
                    """,
                    (
                        client_order_id, symbol.upper(), side.lower(),
                        float(entry_price or 0),
                        float(stop_loss   or 0),
                        float(take_profit or 0),
                        int(confidence or 0),
                        str(consensus  or ""),
                        str(top_signal or ""),
                        tod,
                        1 if paper_mode else 0,
                    ),
                )
            logger.debug(
                "[TradeLearner] Entry înregistrată: %s %s @ %.4f (conf=%d%% %s)",
                side.upper(), symbol.upper(), entry_price, confidence, consensus,
            )
        except Exception as exc:
            logger.debug("[TradeLearner] record_entry %s: %s", client_order_id, exc)

    # ── Înregistrare rezultat trade ───────────────────────────────────────────

    def record_outcome(
        self,
        symbol: str,
        outcome: str,
        exit_price: float,
        pnl: Optional[float],
        client_order_id: Optional[str] = None,
    ) -> None:
        """
        Salvează rezultatul unui trade (sl / tp / manual).
        Idempotent — nu suprascrie un outcome deja înregistrat.
        """
        try:
            with sqlite3.connect(LEARNER_DB) as conn:
                if client_order_id:
                    conn.execute(
                        """
                        UPDATE trade_entries
                           SET outcome=?, exit_price=?, pnl=?,
                               exit_ts=CURRENT_TIMESTAMP
                         WHERE client_order_id=? AND outcome IS NULL
                        """,
                        (outcome, float(exit_price or 0), pnl, client_order_id),
                    )
                else:
                    # Fallback: ultima intrare deschisă pentru simbolul dat
                    conn.execute(
                        """
                        UPDATE trade_entries
                           SET outcome=?, exit_price=?, pnl=?,
                               exit_ts=CURRENT_TIMESTAMP
                         WHERE id = (
                             SELECT id FROM trade_entries
                              WHERE symbol=? AND outcome IS NULL
                              ORDER BY entry_ts DESC LIMIT 1
                         )
                        """,
                        (outcome, float(exit_price or 0), pnl, symbol.upper()),
                    )
            logger.debug(
                "[TradeLearner] Outcome %s: %s @ %.4f P&L=%s",
                outcome.upper(), symbol.upper(), exit_price or 0,
                f"${pnl:+.2f}" if pnl is not None else "N/A",
            )
        except Exception as exc:
            logger.debug("[TradeLearner] record_outcome %s: %s", symbol, exc)

    # ── Loop periodic ─────────────────────────────────────────────────────────

    def _analysis_loop(self) -> None:
        """Thread daemon — rulează analiza la fiecare ANALYSIS_INTERVAL_MIN minute."""
        # Primul ciclu după 5 minute (după ce sistemul se stabilizează)
        self._stop_event.wait(300)
        while not self._stop_event.is_set():
            try:
                self._run_analysis()
            except Exception as exc:
                logger.warning("[TradeLearner] _run_analysis eroare: %s", exc)
            self._stop_event.wait(ANALYSIS_INTERVAL_MIN * 60)

    # ── Analiză și adaptare ───────────────────────────────────────────────────

    def _run_analysis(self) -> None:
        """
        Analizează performanța ultimelor 30 de zile și ajustează parametrii.

        Ajustare threshold:
          new = clamp(current + (0.5 - win_rate) * 10, 45, 90)
          Exemplu: win_rate=30% → +2 puncte (mai strict)
                   win_rate=70% → -2 puncte (mai relaxat)
        """
        # ── Citire statistici din DB ──────────────────────────────────────────
        try:
            with sqlite3.connect(LEARNER_DB) as conn:
                rows = conn.execute(
                    """
                    SELECT top_signal, side,
                           COUNT(*)  AS total,
                           SUM(CASE WHEN outcome='tp'   THEN 1 ELSE 0 END) AS wins,
                           SUM(CASE WHEN outcome='sl'   THEN 1 ELSE 0 END) AS losses,
                           AVG(COALESCE(pnl, 0))                           AS avg_pnl
                      FROM trade_entries
                     WHERE outcome IS NOT NULL
                       AND entry_ts >= datetime('now', '-30 days')
                     GROUP BY top_signal, side
                     HAVING total >= ?
                    """,
                    (max(3, MIN_TRADES // 2),),
                ).fetchall()

                # Statistici globale (toate semnalele)
                gstats = conn.execute(
                    """
                    SELECT COUNT(*),
                           SUM(CASE WHEN outcome='tp'   THEN 1 ELSE 0 END),
                           SUM(CASE WHEN outcome='sl'   THEN 1 ELSE 0 END),
                           AVG(COALESCE(pnl, 0)),
                           AVG(confidence)
                      FROM trade_entries
                     WHERE outcome IS NOT NULL
                       AND entry_ts >= datetime('now', '-30 days')
                    """
                ).fetchone()

                # Per bucket confidence
                conf_rows = conn.execute(
                    """
                    SELECT (confidence / 10) * 10 AS bucket,
                           COUNT(*),
                           SUM(CASE WHEN outcome='tp' THEN 1 ELSE 0 END)
                      FROM trade_entries
                     WHERE outcome IS NOT NULL
                       AND entry_ts >= datetime('now', '-30 days')
                     GROUP BY bucket
                    """
                ).fetchall()

                # Per sesiune
                sess_rows = conn.execute(
                    """
                    SELECT time_of_day,
                           COUNT(*),
                           SUM(CASE WHEN outcome='tp' THEN 1 ELSE 0 END)
                      FROM trade_entries
                     WHERE outcome IS NOT NULL
                       AND entry_ts >= datetime('now', '-30 days')
                     GROUP BY time_of_day
                    """
                ).fetchall()

        except Exception as exc:
            logger.warning("[TradeLearner] citire DB: %s", exc)
            return

        total_global = int(gstats[0] or 0)
        if total_global < MIN_TRADES:
            logger.debug(
                "[TradeLearner] Prea puține trade-uri (%d < %d) — skip",
                total_global, MIN_TRADES,
            )
            return

        wins_global  = int(gstats[1]  or 0)
        losses_global = int(gstats[2] or 0)
        avg_pnl      = float(gstats[3] or 0)
        global_wr    = wins_global / total_global if total_global > 0 else 0.0

        now_str = datetime.now().isoformat()

        # ── Salvare statistici per semnal ─────────────────────────────────────
        for top_signal, side, total, wins, losses, apnl in rows:
            wr  = (wins or 0) / total if total > 0 else 0.0
            sug = round(
                max(THRESHOLD_MIN, min(THRESHOLD_MAX,
                    self._current_threshold() + (0.5 - wr) * 10)), 1
            )
            try:
                with sqlite3.connect(LEARNER_DB) as conn:
                    conn.execute(
                        """
                        INSERT INTO learner_stats
                            (computed_at, signal_type, direction,
                             total_trades, wins, losses, win_rate,
                             avg_pnl, suggested_threshold)
                        VALUES (?,?,?,?,?,?,?,?,?)
                        """,
                        (now_str, top_signal, side,
                         total, wins, losses, round(wr, 4),
                         round(float(apnl or 0), 4), sug),
                    )
            except Exception:
                pass

        # ── Ajustare automată score_threshold ─────────────────────────────────
        threshold_changed = False
        old_thr = self._current_threshold()
        new_thr = round(
            max(THRESHOLD_MIN, min(THRESHOLD_MAX,
                old_thr + (0.5 - global_wr) * 10)), 1
        )
        if abs(new_thr - old_thr) >= 1.0:
            self._set_threshold(new_thr)
            reason = (
                f"Win rate {global_wr*100:.1f}% pe {total_global} trade-uri → "
                f"threshold {'crescut' if new_thr > old_thr else 'scăzut'} "
                f"{old_thr} → {new_thr}"
            )
            self._log_param_change("score_threshold", old_thr, new_thr, reason)
            threshold_changed = True
            logger.info("[TradeLearner] score_threshold: %.1f → %.1f", old_thr, new_thr)

        # ── Principii auto-învățate în bot_memory.db ──────────────────────────
        self._write_principles(
            global_wr, total_global, wins_global, losses_global,
            avg_pnl, new_thr, conf_rows, sess_rows,
        )

        # ── Raport Telegram ───────────────────────────────────────────────────
        self._send_report(
            total_global, wins_global, losses_global, global_wr,
            avg_pnl, conf_rows, sess_rows, rows,
            old_thr, new_thr if threshold_changed else None,
        )

    # ── Helpers analiză ───────────────────────────────────────────────────────

    def _current_threshold(self) -> float:
        try:
            if os.path.exists(CFG_FILE):
                with open(CFG_FILE, encoding="utf-8") as f:
                    return float(json.load(f).get("score_threshold", 65))
        except Exception:
            pass
        return 65.0

    def _set_threshold(self, value: float) -> None:
        try:
            cfg = {}
            if os.path.exists(CFG_FILE):
                with open(CFG_FILE, encoding="utf-8") as f:
                    cfg = json.load(f)
            cfg["score_threshold"] = value
            os.makedirs(os.path.dirname(CFG_FILE), exist_ok=True)
            with open(CFG_FILE, "w", encoding="utf-8") as f:
                json.dump(cfg, f, indent=2, ensure_ascii=False)
        except Exception as exc:
            logger.warning("[TradeLearner] _set_threshold: %s", exc)

    def _log_param_change(self, param, old, new, reason) -> None:
        try:
            with sqlite3.connect(LEARNER_DB) as conn:
                conn.execute(
                    "INSERT INTO param_history (param_name,old_value,new_value,reason) "
                    "VALUES (?,?,?,?)",
                    (param, str(old), str(new), reason),
                )
        except Exception:
            pass

    def _write_principles(
        self,
        global_wr, total, wins, losses, avg_pnl, threshold,
        conf_rows, sess_rows,
    ) -> None:
        """Scrie/actualizează principiile auto-învățate în bot_memory.db."""
        if not os.path.exists(BOT_MEM_DB):
            return

        lines = []

        lines.append(
            f"[AutoLearner] Win rate global: {global_wr*100:.1f}% "
            f"({wins}W/{losses}L din {total} tranzacții). "
            f"Score threshold curent: {threshold}%."
        )

        for bucket, cnt, w in conf_rows:
            if cnt and cnt >= 3:
                wr = (w or 0) / cnt
                if wr >= 0.65:
                    lines.append(
                        f"[AutoLearner] Confidence {bucket}-{bucket+9}%: "
                        f"win rate excelent {wr*100:.0f}% ({w}/{cnt}) — prioritizați."
                    )
                elif wr <= 0.35:
                    lines.append(
                        f"[AutoLearner] Confidence {bucket}-{bucket+9}%: "
                        f"win rate slab {wr*100:.0f}% ({w}/{cnt}) — evitați."
                    )

        for tod, cnt, w in sess_rows:
            if cnt and cnt >= 3:
                wr = (w or 0) / cnt
                if wr >= 0.60:
                    lines.append(
                        f"[AutoLearner] Sesiunea {tod}: "
                        f"win rate {wr*100:.0f}% ({w}/{cnt}) — sesiune profitabilă."
                    )
                elif wr <= 0.35:
                    lines.append(
                        f"[AutoLearner] Sesiunea {tod}: "
                        f"win rate {wr*100:.0f}% ({w}/{cnt}) — sesiune slabă, fiți precauți."
                    )

        now = datetime.now().isoformat()
        try:
            with sqlite3.connect(BOT_MEM_DB) as conn:
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS trade_principles (
                        id       INTEGER PRIMARY KEY AUTOINCREMENT,
                        line     TEXT    NOT NULL,
                        source   TEXT,
                        priority INTEGER DEFAULT 0,
                        created  TEXT
                    )
                """)
                try:
                    conn.execute(
                        "CREATE UNIQUE INDEX IF NOT EXISTS idx_tp_line "
                        "ON trade_principles(line)"
                    )
                except Exception:
                    pass
                # Ștergem principiile auto-learn vechi și scriem pe cele noi
                conn.execute(
                    "DELETE FROM trade_principles WHERE source='auto_learner'"
                )
                for line in lines:
                    try:
                        conn.execute(
                            "INSERT OR IGNORE INTO trade_principles "
                            "(line, source, priority, created) VALUES (?,?,?,?)",
                            (line, "auto_learner", 10, now),
                        )
                    except Exception:
                        pass
        except Exception as exc:
            logger.debug("[TradeLearner] write_principles: %s", exc)

    # ── Raport Telegram ───────────────────────────────────────────────────────

    def _send_report(
        self,
        total, wins, losses, global_wr,
        avg_pnl, conf_rows, sess_rows, signal_rows,
        old_thr, new_thr,
    ) -> None:
        if not self._notify_fn or not self._admin_ids:
            return

        wr_icon = "🟢" if global_wr > 0.55 else ("🔴" if global_wr < 0.40 else "🟡")

        parts = [
            "🧠 <b>RAPORT AUTO-ÎNVĂȚARE</b>",
            "━━━━━━━━━━━━━━━━━━━━━━━━",
            f"📊 Trade-uri analizate: <b>{total}</b> (30 zile)",
            f"{wr_icon} Win rate global: <b>{global_wr*100:.1f}%</b> "
            f"({wins}W / {losses}L)",
            f"💰 Avg P&L per trade: <b>${avg_pnl:+.2f}</b>",
            "",
        ]

        # Confidence buckets
        if conf_rows:
            parts.append("<b>Win rate per confidence:</b>")
            for bucket, cnt, w in sorted(conf_rows, key=lambda r: r[0]):
                if cnt and cnt >= 2:
                    wr = (w or 0) / cnt
                    bar = "█" * int(wr * 10) + "░" * (10 - int(wr * 10))
                    parts.append(
                        f"  {bucket:2d}-{bucket+9}%: "
                        f"<code>{wr*100:4.0f}%</code> [{bar}] ({w}/{cnt})"
                    )
            parts.append("")

        # Sesiuni
        if sess_rows:
            parts.append("<b>Win rate per sesiune:</b>")
            for tod, cnt, w in sess_rows:
                if cnt and cnt >= 2:
                    wr = (w or 0) / cnt
                    icon = "🟢" if wr > 0.6 else ("🔴" if wr < 0.4 else "🟡")
                    parts.append(
                        f"  {icon} {tod}: <b>{wr*100:.0f}%</b> ({w}/{cnt})"
                    )
            parts.append("")

        # Modificări auto
        if new_thr is not None:
            direction = "↑ crescut" if new_thr > old_thr else "↓ scăzut"
            parts.append(
                f"⚙️ <b>Auto-ajustat:</b> score_threshold "
                f"{old_thr} {direction} → <b>{new_thr}</b>"
            )
        else:
            parts.append(f"⚙️ score_threshold neschimbat: <b>{old_thr}</b>")

        msg = "\n".join(parts)
        for tid in self._admin_ids:
            try:
                self._notify_fn(tid, msg)
            except Exception:
                pass

    # ── API public ────────────────────────────────────────────────────────────

    def get_stats(self) -> dict:
        """Returnează statisticile curente (pentru API/dashboard)."""
        try:
            with sqlite3.connect(LEARNER_DB) as conn:
                g = conn.execute(
                    """
                    SELECT COUNT(*),
                           SUM(CASE WHEN outcome='tp'   THEN 1 ELSE 0 END),
                           SUM(CASE WHEN outcome='sl'   THEN 1 ELSE 0 END),
                           SUM(CASE WHEN outcome='manual' THEN 1 ELSE 0 END),
                           AVG(COALESCE(pnl, 0)),
                           SUM(COALESCE(pnl, 0)),
                           AVG(confidence)
                      FROM trade_entries WHERE outcome IS NOT NULL
                    """
                ).fetchone()

                recent = conn.execute(
                    """
                    SELECT symbol, side, outcome, pnl, confidence, entry_ts
                      FROM trade_entries
                     WHERE outcome IS NOT NULL
                     ORDER BY entry_ts DESC LIMIT 10
                    """
                ).fetchall()

                changes = conn.execute(
                    """
                    SELECT param_name, old_value, new_value, reason, changed_at
                      FROM param_history
                     ORDER BY id DESC LIMIT 5
                    """
                ).fetchall()

            total  = int(g[0] or 0)
            wins   = int(g[1] or 0)
            losses = int(g[2] or 0)
            return {
                "total_trades":  total,
                "wins":          wins,
                "losses":        losses,
                "manual_closes": int(g[3] or 0),
                "win_rate":      round(wins / total * 100, 1) if total > 0 else 0,
                "avg_pnl":       round(float(g[4] or 0), 2),
                "total_pnl":     round(float(g[5] or 0), 2),
                "avg_confidence": round(float(g[6] or 0), 1),
                "current_threshold": self._current_threshold(),
                "recent_trades": [
                    {
                        "symbol":     r[0], "side":      r[1],
                        "outcome":    r[2], "pnl":       r[3],
                        "confidence": r[4], "entry_ts":  r[5],
                    }
                    for r in recent
                ],
                "param_changes": [
                    {
                        "param":  r[0], "old":     r[1],
                        "new":    r[2], "reason":  r[3],
                        "at":     r[4],
                    }
                    for r in changes
                ],
            }
        except Exception as exc:
            logger.debug("[TradeLearner] get_stats: %s", exc)
            return {}

    def force_analysis(self) -> dict:
        """Declanșează manual un ciclu de analiză (pentru /api/learner/analyze)."""
        try:
            self._run_analysis()
            return {"ok": True, "stats": self.get_stats()}
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    def stop(self) -> None:
        self._stop_event.set()


# ─────────────────────────────────────────────────────────────────────────────
#  Accessor global (singleton)
# ─────────────────────────────────────────────────────────────────────────────

def get_learner() -> TradeLearner:
    """Returnează (și inițializează dacă e prima apelare) singleton-ul TradeLearner."""
    return TradeLearner()
