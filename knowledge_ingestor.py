#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
KNOWLEDGE_INGESTOR.PY — Analiză Informații Manuale cu 3 AI + Auto-Codare
=========================================================================
Când utilizatorul introduce text manual (strategie, articol, regulă de trading,
notițe de piață), acest modul:

  1. Trimite textul simultan la toate 3 AI disponibile (Anthropic, OpenAI, DeepSeek)
  2. Fiecare AI face 2 analize în paralel:
       a) Extracție pattern screener (condiții JSON)
       b) Clasificare cunoștință (categorie, taguri, rezumat)
  3. Consens pattern: dacă ≥ 2 AI confirmă un pattern → salvat automat în custom_patterns.db
  4. Cunoștința extrasă → salvată în knowledge_base cu categorii/taguri
  5. Returnează raport complet cu ce s-a găsit și ce s-a salvat

API endpoint (înregistrat de register_ingestor_routes):
  POST /api/knowledge/ingest
       Body: {"text": "...", "title": "optional", "source": "manual|article|rule"}
       Response: {
         "ok": true,
         "pattern_saved": bool,
         "pattern_id": "...",
         "pattern_name": "...",
         "knowledge_saved": bool,
         "analysis": {
           "anthropic": {...},
           "openai":    {...},
           "deepseek":  {...},
         },
         "consensus": {...},
         "tags": [...],
         "category": "...",
       }

  GET /api/knowledge/ingest_history?limit=20
       Istoricul ultimelor ingestii.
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
from typing import Any, Dict, List, Optional

logger = logging.getLogger("knowledge_ingestor")

BASE_DIR    = os.path.dirname(os.path.abspath(__file__))
INGEST_DB   = os.path.join(BASE_DIR, "data", "knowledge_ingest.db")
KB_FILE     = os.path.join(BASE_DIR, "data", "knowledge_base.json")
os.makedirs(os.path.join(BASE_DIR, "data"), exist_ok=True)


# ─────────────────────────────────────────────────────────────────────────────
#  DB INIT
# ─────────────────────────────────────────────────────────────────────────────

def _init_db() -> None:
    with sqlite3.connect(INGEST_DB, timeout=20) as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.executescript("""
            CREATE TABLE IF NOT EXISTS ingest_history (
                id             INTEGER PRIMARY KEY AUTOINCREMENT,
                ts             TEXT DEFAULT (datetime('now')),
                title          TEXT DEFAULT '',
                source         TEXT DEFAULT 'manual',
                text_preview   TEXT DEFAULT '',
                ai_anthropic   TEXT DEFAULT '{}',
                ai_openai      TEXT DEFAULT '{}',
                ai_deepseek    TEXT DEFAULT '{}',
                consensus      TEXT DEFAULT '{}',
                pattern_saved  INTEGER DEFAULT 0,
                pattern_id     TEXT DEFAULT '',
                pattern_name   TEXT DEFAULT '',
                knowledge_saved INTEGER DEFAULT 0,
                tags           TEXT DEFAULT '[]',
                category       TEXT DEFAULT ''
            );
            CREATE INDEX IF NOT EXISTS idx_ih_ts ON ingest_history(ts DESC);
        """)

_init_db()


def _db():
    c = sqlite3.connect(INGEST_DB, timeout=15, check_same_thread=False)
    c.execute("PRAGMA journal_mode=WAL")
    return c


# ─────────────────────────────────────────────────────────────────────────────
#  SYSTEM PROMPTS
# ─────────────────────────────────────────────────────────────────────────────

_PATTERN_SYSTEM = """You are an expert in US stock screening and technical analysis.
Analyze the provided text and determine if it describes a tradeable pattern
that can be expressed as stock screening conditions.

If YES — respond with JSON only (no markdown, no extra text):
{
  "has_pattern": true,
  "name": "Short pattern name (max 50 chars)",
  "description": "Clear 1-2 sentence description",
  "score": <1-100 — significance/reliability>,
  "conditions": [
    {"field": "<field>", "op": "<op>", "value": <value>},
    ...
  ],
  "confidence": <50-100>
}

If NO — respond with JSON only:
{"has_pattern": false, "reason": "brief explanation"}

Available fields: price, price_change_pct, premarket_gain, volume, avg_volume,
volume_ratio, market_cap, float_shares, rsi_14, ai_score, pattern_score, pattern_name
Operators: >=, <=, >, <, ==, !=, contains, not_contains
Rules: min 2 conditions, max 8, numeric values must be numbers not strings.
"""

_KNOWLEDGE_SYSTEM = """You are a trading knowledge classifier and summarizer.
Analyze the provided text and extract structured knowledge.

Respond with JSON only (no markdown, no extra text):
{
  "category": "<one of: candlestick|indicator|strategy|risk_management|market_structure|psychology|fundamental|other>",
  "tags": ["tag1", "tag2", ...],
  "summary": "Concise 2-3 sentence summary of the key trading insight",
  "key_concepts": ["concept1", "concept2", ...],
  "applicability": "<one of: day_trading|swing_trading|both|other>",
  "complexity": "<one of: basic|intermediate|advanced>",
  "actionable": true/false
}
"""


# ─────────────────────────────────────────────────────────────────────────────
#  AI CALLERS
# ─────────────────────────────────────────────────────────────────────────────

def _parse_json_safe(raw: str, provider: str) -> Optional[dict]:
    raw = raw.strip()
    # Curăță markdown code blocks dacă există
    for marker in ("```json", "```"):
        if raw.startswith(marker):
            raw = raw[len(marker):]
    if raw.endswith("```"):
        raw = raw[:-3]
    try:
        return json.loads(raw.strip())
    except Exception:
        # Încearcă să extragă primul obiect JSON
        import re
        m = re.search(r'\{[\s\S]*\}', raw)
        if m:
            try:
                return json.loads(m.group(0))
            except Exception:
                pass
        logger.debug("[Ingestor] %s: nu s-a putut parsa JSON din: %s...", provider, raw[:200])
        return None


def _call_anthropic_dual(text: str) -> dict:
    """Apelează Anthropic pentru ambele analize (pattern + knowledge)."""
    api_key = os.getenv("ANTHROPIC_API_KEY", "")
    if not api_key:
        return {"pattern": None, "knowledge": None, "available": False}
    result = {"pattern": None, "knowledge": None, "available": True}
    try:
        import anthropic
        client = anthropic.Anthropic(api_key=api_key)

        def _call(system_prompt: str) -> Optional[dict]:
            msg = client.messages.create(
                model="claude-haiku-4-5-20251001",   # Haiku pentru viteză/cost
                max_tokens=800,
                system=system_prompt,
                messages=[{"role": "user", "content": text[:3000]}],
            )
            raw = msg.content[0].text.strip()
            return _parse_json_safe(raw, "anthropic")

        result["pattern"]   = _call(_PATTERN_SYSTEM)
        result["knowledge"] = _call(_KNOWLEDGE_SYSTEM)
    except Exception as e:
        logger.debug("[Ingestor] Anthropic error: %s", e)
        result["error"] = str(e)
    return result


def _call_openai_dual(text: str) -> dict:
    """Apelează OpenAI pentru ambele analize."""
    api_key = os.getenv("OPENAI_API_KEY", "")
    if not api_key:
        return {"pattern": None, "knowledge": None, "available": False}
    result = {"pattern": None, "knowledge": None, "available": True}
    try:
        import openai
        client = openai.OpenAI(api_key=api_key)

        def _call(system_prompt: str) -> Optional[dict]:
            resp = client.chat.completions.create(
                model="gpt-4o-mini",
                max_tokens=800,
                messages=[
                    {"role": "system", "content": system_prompt},
                    {"role": "user",   "content": text[:3000]},
                ],
            )
            raw = resp.choices[0].message.content.strip()
            return _parse_json_safe(raw, "openai")

        result["pattern"]   = _call(_PATTERN_SYSTEM)
        result["knowledge"] = _call(_KNOWLEDGE_SYSTEM)
    except Exception as e:
        logger.debug("[Ingestor] OpenAI error: %s", e)
        result["error"] = str(e)
    return result


def _call_deepseek_dual(text: str) -> dict:
    """Apelează DeepSeek pentru ambele analize."""
    api_key = os.getenv("DEEPSEEK_API_KEY", "")
    if not api_key:
        return {"pattern": None, "knowledge": None, "available": False}
    result = {"pattern": None, "knowledge": None, "available": True}
    try:
        import urllib.request
        import urllib.error

        def _call(system_prompt: str) -> Optional[dict]:
            payload = json.dumps({
                "model":       "deepseek-chat",
                "max_tokens":  800,
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user",   "content": text[:3000]},
                ],
            }).encode("utf-8")
            req = urllib.request.Request(
                "https://api.deepseek.com/v1/chat/completions",
                data=payload,
                headers={
                    "Content-Type":  "application/json",
                    "Authorization": f"Bearer {api_key}",
                },
            )
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            raw = data["choices"][0]["message"]["content"].strip()
            return _parse_json_safe(raw, "deepseek")

        result["pattern"]   = _call(_PATTERN_SYSTEM)
        result["knowledge"] = _call(_KNOWLEDGE_SYSTEM)
    except Exception as e:
        logger.debug("[Ingestor] DeepSeek error: %s", e)
        result["error"] = str(e)
    return result


# ─────────────────────────────────────────────────────────────────────────────
#  CONSENSUS ENGINE
# ─────────────────────────────────────────────────────────────────────────────

def _build_consensus(ai_results: dict) -> dict:
    """
    Analizează rezultatele celor 3 AI și construiește consensul.
    Pattern confirmat dacă ≥ 2 AI zic has_pattern=True.
    """
    providers = list(ai_results.keys())
    pattern_votes = []
    knowledge_votes = []

    for prov, res in ai_results.items():
        pat = res.get("pattern") or {}
        kno = res.get("knowledge") or {}
        if isinstance(pat, dict) and pat.get("has_pattern"):
            pattern_votes.append((prov, pat))
        if isinstance(kno, dict) and kno.get("category"):
            knowledge_votes.append((prov, kno))

    consensus = {
        "pattern_votes":    len(pattern_votes),
        "knowledge_votes":  len(knowledge_votes),
        "providers_active": sum(1 for r in ai_results.values() if r.get("available")),
        "pattern_confirmed": len(pattern_votes) >= 2,
        "best_pattern":     None,
        "merged_knowledge": None,
    }

    # Alege cel mai bun pattern (cel cu score maxim)
    if pattern_votes:
        best_prov, best_pat = max(pattern_votes, key=lambda x: x[1].get("score", 0))
        consensus["best_pattern"] = {**best_pat, "from_provider": best_prov}

    # Merge knowledge din toate AI-urile
    if knowledge_votes:
        # Categoria cu cele mai multe voturi
        cat_count: Dict[str, int] = {}
        all_tags:  List[str]      = []
        all_kc:    List[str]      = []
        summaries: List[str]      = []

        for _, kno in knowledge_votes:
            cat = kno.get("category", "other")
            cat_count[cat] = cat_count.get(cat, 0) + 1
            all_tags.extend(kno.get("tags", []))
            all_kc.extend(kno.get("key_concepts", []))
            s = kno.get("summary", "")
            if s:
                summaries.append(s)

        best_cat = max(cat_count, key=lambda k: cat_count[k]) if cat_count else "other"
        unique_tags = list(dict.fromkeys(all_tags))[:12]
        unique_kc   = list(dict.fromkeys(all_kc))[:8]

        consensus["merged_knowledge"] = {
            "category":     best_cat,
            "tags":         unique_tags,
            "key_concepts": unique_kc,
            "summary":      summaries[0] if summaries else "",
            "applicability": knowledge_votes[0][1].get("applicability", "both"),
            "complexity":   knowledge_votes[0][1].get("complexity", "intermediate"),
            "actionable":   any(k[1].get("actionable") for k in knowledge_votes),
        }

    return consensus


# ─────────────────────────────────────────────────────────────────────────────
#  KNOWLEDGE BASE WRITER
# ─────────────────────────────────────────────────────────────────────────────

def _save_to_knowledge_base(
    title: str,
    text: str,
    knowledge_meta: dict,
    source: str = "manual",
) -> bool:
    """Adaugă o intrare în knowledge_base.json."""
    try:
        kb: dict = {}
        if os.path.exists(KB_FILE):
            try:
                with open(KB_FILE, "r", encoding="utf-8") as f:
                    kb = json.load(f)
            except Exception:
                kb = {}

        category = knowledge_meta.get("category", "other")
        if category not in kb:
            kb[category] = []

        entry = {
            "title":        title or "Manual Entry",
            "text":         text[:2000],
            "tags":         knowledge_meta.get("tags", []),
            "key_concepts": knowledge_meta.get("key_concepts", []),
            "summary":      knowledge_meta.get("summary", ""),
            "applicability":knowledge_meta.get("applicability", "both"),
            "complexity":   knowledge_meta.get("complexity", "intermediate"),
            "actionable":   knowledge_meta.get("actionable", False),
            "source":       source,
            "added_at":     datetime.utcnow().isoformat(),
        }

        # Evităm duplicate (după primele 200 chars)
        text_key = text[:200].strip()
        for existing in kb[category]:
            if existing.get("text", "")[:200].strip() == text_key:
                return False  # deja există

        kb[category].append(entry)

        with open(KB_FILE, "w", encoding="utf-8") as f:
            json.dump(kb, f, ensure_ascii=False, indent=2)

        return True
    except Exception as e:
        logger.warning("[Ingestor] KB write error: %s", e)
        return False


# ─────────────────────────────────────────────────────────────────────────────
#  MAIN INGEST FUNCTION
# ─────────────────────────────────────────────────────────────────────────────

def ingest_text(
    text: str,
    title: str = "",
    source: str = "manual",
) -> dict:
    """
    Procesează textul cu toate 3 AI în paralel.
    Returnează raportul complet.
    """
    if not text or len(text.strip()) < 20:
        return {"ok": False, "error": "Text prea scurt (min 20 caractere)."}

    text = text.strip()

    # ── 1. Rulăm toate 3 AI în paralel ────────────────────────────────────────
    ai_results: Dict[str, dict] = {}
    callers = {
        "anthropic": _call_anthropic_dual,
        "openai":    _call_openai_dual,
        "deepseek":  _call_deepseek_dual,
    }

    with ThreadPoolExecutor(max_workers=3, thread_name_prefix="Ingest") as ex:
        futures = {ex.submit(fn, text): name for name, fn in callers.items()}
        for future in as_completed(futures, timeout=35):
            name = futures[future]
            try:
                ai_results[name] = future.result(timeout=35)
            except Exception as e:
                ai_results[name] = {"pattern": None, "knowledge": None, "available": False, "error": str(e)}

    # ── 2. Consens ─────────────────────────────────────────────────────────────
    consensus = _build_consensus(ai_results)

    # ── 3. Salvare pattern (dacă confirmat) ────────────────────────────────────
    pattern_saved = False
    pattern_id    = ""
    pattern_name  = ""

    if consensus["pattern_confirmed"] and consensus["best_pattern"]:
        bp = consensus["best_pattern"]
        try:
            import screener_custom as sc
            pattern_id = sc.save_custom_pattern(
                name        = bp.get("name", title or "Auto Pattern")[:60],
                description = bp.get("description", "Auto-ingest din informație manuală"),
                conditions  = bp.get("conditions", []),
                score       = float(bp.get("score", 20)),
                source      = f"ingest_{source}",
            )
            pattern_saved = bool(pattern_id)
            pattern_name  = bp.get("name", "")
            logger.info("[Ingestor] Pattern salvat: %s (%s)", pattern_id, pattern_name)
        except Exception as e:
            logger.warning("[Ingestor] Pattern save error: %s", e)

    # ── 4. Salvare knowledge ────────────────────────────────────────────────────
    knowledge_saved = False
    mk = consensus.get("merged_knowledge")
    if mk:
        knowledge_saved = _save_to_knowledge_base(title, text, mk, source)

    # ── 5. Salvare în istoricul ingestiei ─────────────────────────────────────
    tags     = mk.get("tags", []) if mk else []
    category = mk.get("category", "") if mk else ""
    try:
        with _db() as c:
            c.execute("""
                INSERT INTO ingest_history
                    (title, source, text_preview, ai_anthropic, ai_openai, ai_deepseek,
                     consensus, pattern_saved, pattern_id, pattern_name,
                     knowledge_saved, tags, category)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (
                title or "—",
                source,
                text[:300],
                json.dumps(ai_results.get("anthropic", {})),
                json.dumps(ai_results.get("openai",    {})),
                json.dumps(ai_results.get("deepseek",  {})),
                json.dumps(consensus),
                1 if pattern_saved else 0,
                pattern_id,
                pattern_name,
                1 if knowledge_saved else 0,
                json.dumps(tags),
                category,
            ))
    except Exception as e:
        logger.debug("[Ingestor] history save error: %s", e)

    return {
        "ok":              True,
        "pattern_saved":   pattern_saved,
        "pattern_id":      pattern_id,
        "pattern_name":    pattern_name,
        "pattern_votes":   consensus["pattern_votes"],
        "knowledge_saved": knowledge_saved,
        "category":        category,
        "tags":            tags,
        "summary":         mk.get("summary", "") if mk else "",
        "providers_active":consensus["providers_active"],
        "analysis": {
            prov: {
                "pattern":   res.get("pattern"),
                "knowledge": res.get("knowledge"),
                "available": res.get("available", False),
            }
            for prov, res in ai_results.items()
        },
        "consensus": consensus,
    }


# ─────────────────────────────────────────────────────────────────────────────
#  FLASK ROUTES
# ─────────────────────────────────────────────────────────────────────────────

def register_ingestor_routes(app, require_admin=None) -> None:
    from flask import request, jsonify

    def _admin(f):
        return require_admin(f) if require_admin else f

    @app.route("/api/knowledge/ingest", methods=["POST"])
    @_admin
    def knowledge_ingest():
        body   = request.json or {}
        text   = (body.get("text") or "").strip()
        title  = (body.get("title") or "").strip()
        source = (body.get("source") or "manual").strip()

        if not text:
            return jsonify({"ok": False, "error": "Campo 'text' este obligatoriu."}), 400
        if len(text) < 20:
            return jsonify({"ok": False, "error": "Textul este prea scurt."}), 400

        result = ingest_text(text, title=title, source=source)
        return jsonify(result)

    @app.route("/api/knowledge/ingest_history", methods=["GET"])
    @_admin
    def knowledge_ingest_history():
        limit = min(100, int(request.args.get("limit", 20)))
        try:
            with _db() as c:
                rows = c.execute("""
                    SELECT ts, title, source, text_preview, pattern_saved,
                           pattern_name, knowledge_saved, tags, category
                    FROM ingest_history ORDER BY id DESC LIMIT ?
                """, (limit,)).fetchall()
            items = [
                {
                    "ts":             r[0],
                    "title":          r[1],
                    "source":         r[2],
                    "text_preview":   r[3],
                    "pattern_saved":  bool(r[4]),
                    "pattern_name":   r[5],
                    "knowledge_saved":bool(r[6]),
                    "tags":           json.loads(r[7] or "[]"),
                    "category":       r[8],
                }
                for r in rows
            ]
            return jsonify({"ok": True, "count": len(items), "history": items})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500

    logger.info("[Ingestor Routes] Rute /api/knowledge/ingest* înregistrate.")
