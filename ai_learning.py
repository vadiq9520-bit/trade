#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
AI_LEARNING.PY — Baza de date auto-invatare per AI provider
============================================================
Inregistreaza fiecare predictie AI individuala (Anthropic, OpenAI, DeepSeek, Ollama),
compara cu rezultatul real la inchiderea pozitiei, calculeaza acuratetea per provider.

Contextul de invatare este reintrodis in prompt-urile viitoare → feedback loop real.

Tabele:
  ai_predictions  — fiecare predictie individuala (provider + ticker + directie + niveluri)
  ai_outcomes     — rezultatul real dupa inchiderea pozitiei
  ai_accuracy     — statistici cumulate per provider (win rate, avg pnl, total trades)
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
from datetime import datetime
from typing import Optional

logger = logging.getLogger("ai_learning")

BASE_DIR    = os.path.dirname(os.path.abspath(__file__))
LEARNING_DB = os.path.join(BASE_DIR, "data", "ai_learning.db")

os.makedirs(os.path.join(BASE_DIR, "data"), exist_ok=True)

_db_lock = threading.Lock()


# ─────────────────────────────────────────────────────────────────────────────
#  DB CONNECTION + INIT
# ─────────────────────────────────────────────────────────────────────────────

def _conn() -> sqlite3.Connection:
    c = sqlite3.connect(LEARNING_DB, timeout=20, check_same_thread=False)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=NORMAL")
    c.execute("PRAGMA busy_timeout=10000")
    return c


def _init_db() -> None:
    with _conn() as c:
        c.executescript("""
            CREATE TABLE IF NOT EXISTS ai_predictions (
                id                INTEGER PRIMARY KEY AUTOINCREMENT,
                ts                TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                ticker            TEXT NOT NULL,
                provider          TEXT NOT NULL,
                current_price     REAL,
                direction         TEXT,
                confidence        INTEGER DEFAULT 50,
                entry             REAL,
                stop_loss         REAL,
                target1           REAL,
                target2           REAL,
                price_1h          REAL,
                price_4h          REAL,
                price_24h         REAL,
                support           REAL,
                resistance        REAL,
                pattern           TEXT DEFAULT '',
                manipulation_risk INTEGER DEFAULT 0,
                urgency           TEXT DEFAULT 'LOW',
                recommendation    TEXT DEFAULT 'WAIT',
                outcome_id        INTEGER DEFAULT NULL,
                was_correct       INTEGER DEFAULT NULL,
                full_json         TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_aip_ticker   ON ai_predictions(ticker, ts DESC);
            CREATE INDEX IF NOT EXISTS idx_aip_provider ON ai_predictions(provider, ts DESC);
            CREATE INDEX IF NOT EXISTS idx_aip_outcome  ON ai_predictions(outcome_id);

            CREATE TABLE IF NOT EXISTS ai_outcomes (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                ticker          TEXT NOT NULL,
                direction       TEXT,
                entry_price     REAL,
                exit_price      REAL,
                pnl             REAL DEFAULT 0,
                was_correct     INTEGER DEFAULT 0,
                reason          TEXT DEFAULT '',
                providers       TEXT DEFAULT '[]',
                prediction_ts   TIMESTAMP,
                outcome_ts      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS idx_aio_ticker ON ai_outcomes(ticker, outcome_ts DESC);

            CREATE TABLE IF NOT EXISTS ai_accuracy (
                provider      TEXT PRIMARY KEY,
                total         INTEGER DEFAULT 0,
                correct       INTEGER DEFAULT 0,
                total_pnl     REAL    DEFAULT 0.0,
                avg_pnl       REAL    DEFAULT 0.0,
                win_rate      REAL    DEFAULT 0.0,
                last_updated  TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)


_init_db()


# ─────────────────────────────────────────────────────────────────────────────
#  PUBLIC API
# ─────────────────────────────────────────────────────────────────────────────

def save_prediction(ticker: str, provider: str, current_price: float,
                    pred: dict) -> Optional[int]:
    """
    Salveaza predictia unui singur provider.
    Returneaza id-ul randului inserat, sau None la eroare.
    """
    if not ticker or not provider or not pred or "error" in pred:
        return None

    def _f(k) -> Optional[float]:
        v = pred.get(k)
        if v is None:
            return None
        try:
            return float(str(v).replace("$", "").replace(",", ""))
        except (ValueError, TypeError):
            return None

    kl         = pred.get("key_levels") or {}
    support    = _f("support") or (_f("key_levels.support") if "." in str(kl) else None)
    resistance = _f("resistance")
    if not support and kl:
        try:
            support    = float(str(kl.get("support",    "0")).replace("$", "") or 0) or None
            resistance = float(str(kl.get("resistance", "0")).replace("$", "") or 0) or None
        except (ValueError, TypeError):
            pass

    try:
        with _conn() as c:
            cur = c.execute("""
                INSERT INTO ai_predictions
                  (ticker, provider, current_price, direction, confidence,
                   entry, stop_loss, target1, target2,
                   price_1h, price_4h, price_24h,
                   support, resistance, pattern,
                   manipulation_risk, urgency, recommendation, full_json)
                VALUES (?,?,?,?,?, ?,?,?,?, ?,?,?, ?,?,?, ?,?,?,?)
            """, (
                ticker.upper(), provider.lower(), float(current_price or 0),
                str(pred.get("direction", "NEUTRAL")).upper(),
                int(pred.get("confidence", 50) or 50),
                _f("entry"), _f("stop_loss"), _f("target1"), _f("target2"),
                _f("price_prediction_1h"), _f("price_prediction_4h"), _f("price_prediction_24h"),
                support, resistance,
                str(pred.get("pattern", "") or "")[:120],
                int(pred.get("manipulation_risk", 0) or 0),
                str(pred.get("urgency", "LOW") or "LOW"),
                str(pred.get("recommendation", "WAIT") or "WAIT"),
                json.dumps(pred, ensure_ascii=False)[:5000],
            ))
            return cur.lastrowid
    except Exception as e:
        logger.debug(f"[AILearning] save_prediction {ticker}/{provider}: {e}")
        return None


def record_outcome(ticker: str, direction: str, entry_price: float,
                   exit_price: float, pnl: float, reason: str,
                   providers: list, prediction_ts: str = None) -> None:
    """
    Inregistreaza rezultatul real dupa inchiderea pozitiei.
    Actualizeaza was_correct pe predictiile recente si actualizeaza ai_accuracy.
    """
    was_correct = 1 if (pnl or 0) > 0 else 0

    try:
        with _conn() as c:
            # Insereaza outcome
            cur = c.execute("""
                INSERT INTO ai_outcomes
                  (ticker, direction, entry_price, exit_price, pnl,
                   was_correct, reason, providers, prediction_ts)
                VALUES (?,?,?,?,?,?,?,?,?)
            """, (
                ticker.upper(), str(direction).upper(),
                float(entry_price or 0), float(exit_price or 0),
                round(float(pnl or 0), 2),
                was_correct, str(reason),
                json.dumps(providers or []),
                prediction_ts or datetime.now().isoformat(),
            ))
            outcome_id = cur.lastrowid

            # Marcheaza predictiile recente ca avand outcome
            c.execute("""
                UPDATE ai_predictions
                   SET outcome_id = ?, was_correct = ?
                 WHERE ticker = ? AND outcome_id IS NULL
                   AND ts >= datetime('now', '-48 hours')
            """, (outcome_id, was_correct, ticker.upper()))

            # Actualizeaza statistici per provider
            for provider in (providers or []):
                c.execute("""
                    INSERT INTO ai_accuracy (provider, total, correct, total_pnl)
                    VALUES (?, 1, ?, ?)
                    ON CONFLICT(provider) DO UPDATE SET
                      total      = total + 1,
                      correct    = correct + ?,
                      total_pnl  = total_pnl + ?,
                      avg_pnl    = (total_pnl + ?) / (total + 1),
                      win_rate   = CAST(correct + ? AS REAL) / (total + 1) * 100,
                      last_updated = CURRENT_TIMESTAMP
                """, (
                    str(provider).lower(), was_correct, round(float(pnl or 0), 2),
                    was_correct, round(float(pnl or 0), 2),
                    round(float(pnl or 0), 2), was_correct,
                ))
    except Exception as e:
        logger.debug(f"[AILearning] record_outcome {ticker}: {e}")


def get_provider_stats() -> list:
    """Returneaza statisticile de acuratete per provider sortate dupa win_rate."""
    try:
        with _conn() as c:
            rows = c.execute("""
                SELECT provider, total, correct, win_rate,
                       avg_pnl, total_pnl, last_updated
                  FROM ai_accuracy ORDER BY win_rate DESC
            """).fetchall()
        cols = ["provider", "total", "correct", "win_rate",
                "avg_pnl", "total_pnl", "last_updated"]
        return [dict(zip(cols, r)) for r in rows]
    except Exception as e:
        logger.debug(f"[AILearning] get_provider_stats: {e}")
        return []


def get_ticker_predictions(ticker: str, limit: int = 10) -> list:
    """Ultimele N predictii per ticker (toate provider-ele, ordonate desc)."""
    try:
        with _conn() as c:
            rows = c.execute("""
                SELECT provider, ts, direction, confidence,
                       price_1h, price_4h, price_24h,
                       support, resistance, pattern, urgency,
                       recommendation, was_correct, current_price,
                       entry, stop_loss, target1
                  FROM ai_predictions
                 WHERE ticker = ?
                 ORDER BY ts DESC LIMIT ?
            """, (ticker.upper(), limit)).fetchall()
        cols = ["provider", "ts", "direction", "confidence",
                "price_1h", "price_4h", "price_24h",
                "support", "resistance", "pattern", "urgency",
                "recommendation", "was_correct", "current_price",
                "entry", "stop_loss", "target1"]
        return [dict(zip(cols, r)) for r in rows]
    except Exception as e:
        logger.debug(f"[AILearning] get_ticker_predictions {ticker}: {e}")
        return []


def get_latest_per_provider(ticker: str) -> dict:
    """
    Returneaza cea mai recenta predictie per provider pentru un ticker.
    Util pentru a afisa ce crede fiecare AI acum.
    """
    try:
        with _conn() as c:
            rows = c.execute("""
                SELECT provider, ts, direction, confidence,
                       price_1h, price_4h, price_24h,
                       support, resistance, pattern, urgency,
                       recommendation, was_correct, current_price,
                       entry, stop_loss, target1
                  FROM ai_predictions
                 WHERE (provider, ts) IN (
                     SELECT provider, MAX(ts) FROM ai_predictions
                      WHERE ticker = ? GROUP BY provider
                 ) AND ticker = ?
            """, (ticker.upper(), ticker.upper())).fetchall()
        cols = ["provider", "ts", "direction", "confidence",
                "price_1h", "price_4h", "price_24h",
                "support", "resistance", "pattern", "urgency",
                "recommendation", "was_correct", "current_price",
                "entry", "stop_loss", "target1"]
        return {r[0]: dict(zip(cols, r)) for r in rows}
    except Exception as e:
        logger.debug(f"[AILearning] get_latest_per_provider {ticker}: {e}")
        return {}


def get_learning_context(ticker: str) -> str:
    """
    Genereaza textul de context auto-invatare pentru a fi inclus in promptul AI.
    Include acuratete per provider si ultimele predictii pentru ticker-ul respectiv.
    """
    try:
        preds = get_ticker_predictions(ticker, limit=5)
        stats = get_provider_stats()
        if not preds and not stats:
            return ""

        lines = ["\n\n📚 CONTEXT AUTO-INVATARE:"]

        if stats:
            lines.append("Performanta istorica AI providers:")
            for s in stats[:4]:
                if s["total"] > 0:
                    lines.append(
                        f"  • {s['provider']}: {s['win_rate']:.0f}% acuratete "
                        f"({s['correct']}/{s['total']} trades, "
                        f"avg PnL ${s['avg_pnl']:.2f})"
                    )

        if preds:
            lines.append(f"\nPredictii anterioare pentru {ticker}:")
            for p in preds[:4]:
                cor_str = (" ✅" if p["was_correct"] == 1
                           else (" ❌" if p["was_correct"] == 0 else " (deschis)"))
                p1h = f" 1h=${p['price_1h']:.2f}" if p.get("price_1h") else ""
                p4h = f" 4h=${p['price_4h']:.2f}" if p.get("price_4h") else ""
                lines.append(
                    f"  • [{p['provider']}] {str(p['ts'])[:16]}: "
                    f"{p['direction']} {p['confidence']}%{cor_str}{p1h}{p4h}"
                )

        return "\n".join(lines)
    except Exception as e:
        logger.debug(f"[AILearning] get_learning_context {ticker}: {e}")
        return ""


def get_trajectory_summary(ticker: str) -> dict:
    """
    Returneaza rezumatul de trajectorie per ticker:
    - predictia fiecarui provider (ultima)
    - consensus calculat
    - acuratetea fiecarui provider
    """
    latest = get_latest_per_provider(ticker)
    stats_list = get_provider_stats()
    stats = {s["provider"]: s for s in stats_list}

    providers_data = []
    for prov, pred in latest.items():
        acc = stats.get(prov, {})
        providers_data.append({
            "provider":     prov,
            "ts":           pred.get("ts", ""),
            "direction":    pred.get("direction", "NEUTRAL"),
            "confidence":   pred.get("confidence", 50),
            "price_1h":     pred.get("price_1h"),
            "price_4h":     pred.get("price_4h"),
            "price_24h":    pred.get("price_24h"),
            "support":      pred.get("support"),
            "resistance":   pred.get("resistance"),
            "pattern":      pred.get("pattern", ""),
            "urgency":      pred.get("urgency", "LOW"),
            "recommendation": pred.get("recommendation", "WAIT"),
            "entry":        pred.get("entry"),
            "stop_loss":    pred.get("stop_loss"),
            "target1":      pred.get("target1"),
            "win_rate":     acc.get("win_rate", 0),
            "total_trades": acc.get("total", 0),
        })

    # Calculeaza consensus simplu
    if providers_data:
        dir_votes: dict = {}
        for p in providers_data:
            d = p.get("direction", "NEUTRAL")
            dir_votes[d] = dir_votes.get(d, 0) + 1
        consensus_dir = max(dir_votes, key=dir_votes.__getitem__)
        agree_count   = dir_votes[consensus_dir]
        agree_pct     = round(agree_count / len(providers_data) * 100)

        price_1h_vals  = [p["price_1h"]  for p in providers_data if p.get("price_1h")]
        price_4h_vals  = [p["price_4h"]  for p in providers_data if p.get("price_4h")]
        price_24h_vals = [p["price_24h"] for p in providers_data if p.get("price_24h")]

        consensus = {
            "direction":   consensus_dir,
            "agreement":   agree_pct,
            "providers":   len(providers_data),
            "price_1h":    round(sum(price_1h_vals)  / len(price_1h_vals),  2) if price_1h_vals  else None,
            "price_4h":    round(sum(price_4h_vals)  / len(price_4h_vals),  2) if price_4h_vals  else None,
            "price_24h":   round(sum(price_24h_vals) / len(price_24h_vals), 2) if price_24h_vals else None,
        }
    else:
        consensus = {"direction": "NEUTRAL", "agreement": 0, "providers": 0}

    return {
        "ticker":      ticker.upper(),
        "predictions": providers_data,
        "consensus":   consensus,
        "stats":       list(stats.values()),
    }
