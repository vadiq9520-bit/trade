#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TRADE_PRINCIPLES — principii agregate din KB pentru decizii de trade
====================================================================
- refresh_trade_principles(): extrage reguli din knowledge_base.json, index KB,
  user_knowledge (SQLite) și le salvează în bot_memory.db → tabel trade_principles
- get_trade_principles_text(max_chars): text compact pentru prompturi AI

Apelat automat după cercetare / KB manual + periodic din server.
"""

from __future__ import annotations

import json
import logging
import os
import re
import sqlite3
from datetime import datetime
from typing import Set, Tuple

logger = logging.getLogger("trade_principles")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
DB_FILE = os.path.join(DATA_DIR, "bot_memory.db")
KB_FILE = os.path.join(BASE_DIR, "knowledge_base.json")
KB_INDEX_FILE = os.path.join(BASE_DIR, "knowledge_base_index.json")


def _ensure_table(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS trade_principles (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            line TEXT NOT NULL,
            source TEXT,
            priority INTEGER DEFAULT 0,
            created TEXT
        );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_tp_line ON trade_principles(line);
        """
    )
    conn.commit()


def _add_line(
    seen: Set[str],
    out: list[Tuple[str, str, int]],
    text: str,
    source: str,
    priority: int,
) -> None:
    t = re.sub(r"\s+", " ", (text or "").strip())
    if len(t) < 14 or len(t) > 600:
        return
    key = t.lower()[:240]
    if key in seen:
        return
    seen.add(key)
    out.append((t, source, priority))


def refresh_trade_principles() -> dict:
    """
    Reconstruiește principiile (păstrează liniile cu source='manual').
    Returnează statistici simple.
    """
    os.makedirs(DATA_DIR, exist_ok=True)
    stats = {"lines": 0, "sources": {}, "error": None}
    if not os.path.exists(DB_FILE):
        stats["error"] = "bot_memory.db lipsă"
        return stats

    seen: Set[str] = set()
    rows: list[Tuple[str, str, int]] = []

    # ── knowledge_base.json — strategii cercetare + user ────────────────────
    if os.path.exists(KB_FILE):
        try:
            with open(KB_FILE, encoding="utf-8") as f:
                kb = json.load(f)
            for v in kb.get("strategies", {}).values():
                if not isinstance(v, dict):
                    continue
                d = v.get("data") or {}
                for key in ("entry_rules", "exit_rules", "pro_tips", "manipulation_signs"):
                    for item in (d.get(key) or [])[:8]:
                        if isinstance(item, str):
                            _add_line(
                                seen, rows, item, f"kb_{key}", 8
                            )
                for kc in (d.get("key_concepts") or [])[:8]:
                    if isinstance(kc, str):
                        _add_line(seen, rows, kc, "kb_key_concepts", 7)
                summ = (v.get("summary") or d.get("summary") or "").strip()
                if len(summ) > 50:
                    _add_line(seen, rows, summ[:500], "kb_summary", 6)
        except Exception as exc:
            logger.debug("[Principles] KB file: %s", exc)

    # ── index fragmentat (rezumate scurte) ───────────────────────────────────
    if os.path.exists(KB_INDEX_FILE):
        try:
            with open(KB_INDEX_FILE, encoding="utf-8") as f:
                idx = json.load(f)
            for ent in (idx.get("index") or {}).values():
                if not isinstance(ent, dict):
                    continue
                s = (ent.get("summary") or "").strip()
                if len(s) > 30:
                    _add_line(seen, rows, s[:400], "kb_fragment_index", 5)
                topic = (ent.get("topic") or "").strip()
                if len(topic) > 10:
                    _add_line(seen, rows, topic[:200], "kb_fragment_topic", 4)
        except Exception as exc:
            logger.debug("[Principles] index: %s", exc)

    # ── user_knowledge procesat (din același DB) ─────────────────────────────
    try:
        conn = sqlite3.connect(DB_FILE)
        conn.row_factory = sqlite3.Row
        _ensure_table(conn)
        cur = conn.execute(
            """SELECT processed FROM user_knowledge
               WHERE status='processed' AND processed IS NOT NULL
               ORDER BY id DESC LIMIT 40"""
        )
        for r in cur.fetchall():
            try:
                data = json.loads(r["processed"] or "{}")
            except Exception:
                continue
            summ = (data.get("summary") or "").strip()
            if len(summ) > 40:
                _add_line(seen, rows, summ[:450], "user_kb", 9)
            for key in ("entry_rules", "exit_rules", "pro_tips"):
                for item in (data.get(key) or [])[:5]:
                    if isinstance(item, str):
                        _add_line(seen, rows, item, "user_" + key, 9)
        conn.close()
    except Exception as exc:
        logger.debug("[Principles] user_knowledge: %s", exc)

    # ── scriere DB ──────────────────────────────────────────────────────────
    try:
        conn = sqlite3.connect(DB_FILE)
        _ensure_table(conn)
        conn.execute("DELETE FROM trade_principles WHERE IFNULL(source,'') != 'manual'")
        now = datetime.now().isoformat()
        for line, src, pri in rows[:250]:
            try:
                conn.execute(
                    """INSERT OR IGNORE INTO trade_principles(line, source, priority, created)
                       VALUES(?,?,?,?)""",
                    (line, src, pri, now),
                )
            except Exception:
                pass
        conn.commit()
        stats["lines"] = conn.execute(
            "SELECT COUNT(*) FROM trade_principles WHERE IFNULL(source,'') != 'manual'"
        ).fetchone()[0]
        conn.close()
    except Exception as exc:
        stats["error"] = str(exc)
        logger.warning("[Principles] salvare: %s", exc)

    return stats


def get_trade_principles_text(max_chars: int = 3000) -> str:
    """Text pentru prompturi — cele mai prioritare linii."""
    if not os.path.exists(DB_FILE):
        return ""
    try:
        conn = sqlite3.connect(DB_FILE)
        _ensure_table(conn)
        cur = conn.execute(
            """SELECT line, source FROM trade_principles
               ORDER BY priority DESC, id DESC LIMIT 100"""
        )
        parts = []
        total = 0
        for line, src in cur.fetchall():
            chunk = f"• [{src}] {line}"
            if total + len(chunk) > max_chars:
                break
            parts.append(chunk)
            total += len(chunk) + 1
        conn.close()
        return "\n".join(parts)
    except Exception as exc:
        logger.debug("[Principles] citire: %s", exc)
        return ""
