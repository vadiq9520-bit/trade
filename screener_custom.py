#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
SCREENER_CUSTOM.PY — Patternuri Custom + Text-to-Pattern cu 3 AI
=================================================================
Permite utilizatorilor să descrie în limbaj natural un pattern de
screening și să îl transforme automat în condiții JSON executabile.

Funcții principale:
  natural_language_to_pattern(text, detail=False)
      → Apelează Anthropic + OpenAI + DeepSeek în paralel
      → Fiecare AI generează condiții JSON
      → Rezultatele sunt fuzionate prin vot/union
      → Returnează dict: {ok, name, description, conditions, score,
                          implementation_notes, ai_votes}

  register_custom_routes(app, require_admin, send_telegram)
      → /api/screener/text_to_pattern  (POST)
      → /api/screener/custom_patterns  (GET, POST)
      → /api/screener/custom_patterns/<id>  (GET, PUT, DELETE)
      → /api/screener/custom_patterns/<id>/toggle  (POST)
      → /api/screener/results  (GET)
      → /api/screener/add_to_watchlist  (POST)
      → /api/screener/startup_scan  (POST)
      → /api/screener/pipeline_config  (GET, POST)

  attach_pipeline(scanner, send_telegram, app)
      → Conectează rezultatele scanerului la auto-pipeline

  run_startup_scan(send_telegram, app)
      → Rulează scan la pornire în background
"""

import os
import json
import logging
import sqlite3
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

logger = logging.getLogger("screener_custom")

BASE_DIR   = os.path.dirname(os.path.abspath(__file__))
CUSTOM_DB  = os.path.join(BASE_DIR, "data", "screener_patterns.db")
os.makedirs(os.path.join(BASE_DIR, "data"), exist_ok=True)

# ── Câmpuri valide pentru condiții ────────────────────────────────────────────
VALID_FIELDS = {
    "price", "price_change_pct", "premarket_gain",
    "volume", "avg_volume", "volume_ratio",
    "market_cap", "float_shares", "rsi_14",
    "ai_score", "pattern_score", "pattern_name",
}
VALID_OPS = {">=", "<=", ">", "<", "==", "!=", "contains", "not_contains"}

# ─────────────────────────────────────────────────────────────────────────────
#  BAZA DE DATE — Patternuri custom
# ─────────────────────────────────────────────────────────────────────────────

def _get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(CUSTOM_DB, check_same_thread=False, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def _init_db():
    with _get_db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS custom_patterns (
                id          TEXT PRIMARY KEY,
                name        TEXT NOT NULL,
                description TEXT DEFAULT '',
                conditions  TEXT NOT NULL,
                score       REAL DEFAULT 20,
                enabled     INTEGER DEFAULT 1,
                hit_count   INTEGER DEFAULT 0,
                created_at  TEXT,
                updated_at  TEXT,
                source      TEXT DEFAULT 'manual'
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS pipeline_config (
                key   TEXT PRIMARY KEY,
                value TEXT
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS pattern_backtests (
                pattern_id   TEXT PRIMARY KEY,
                status       TEXT DEFAULT 'pending',
                win_rate     REAL DEFAULT 0,
                trades_total INTEGER DEFAULT 0,
                trades_win   INTEGER DEFAULT 0,
                avg_return   REAL DEFAULT 0,
                ran_at       TEXT,
                detail       TEXT DEFAULT ''
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS scan_results_custom (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                scan_time   TEXT,
                ticker      TEXT,
                price       REAL,
                price_change_pct REAL,
                volume_ratio REAL,
                pattern_name TEXT,
                pattern_score REAL,
                ai_score    REAL,
                matched_patterns TEXT,
                added_to_wl INTEGER DEFAULT 0
            )
        """)
        conn.commit()
    logger.info("[screener_custom] DB inițializat: %s", CUSTOM_DB)


_init_db()

# ─────────────────────────────────────────────────────────────────────────────
#  PROMPT SISTEM pentru fiecare AI
# ─────────────────────────────────────────────────────────────────────────────

_SYSTEM_PROMPT = """Ești un expert în screening de acțiuni la bursă (US stocks).
Sarcina ta: transformă descrierea utilizatorului în condiții JSON de screening.

Răspunde EXCLUSIV cu un obiect JSON valid, fără text extra, fără markdown blocks.
Format exact:
{
  "name": "Nume scurt al pattern-ului (max 40 chars)",
  "description": "Descriere clară pe 1-2 propoziții",
  "score": <număr 1-100 — cât de semnificativ e pattern-ul>,
  "conditions": [
    {"field": "<camp>", "op": "<operator>", "value": <valoare>},
    ...
  ],
  "implementation_notes": "Notițe opționale despre cum funcționează pattern-ul"
}

Câmpuri disponibile (field):
  price             — prețul curent ($)
  price_change_pct  — variație % față de închiderea precedentă
  premarket_gain    — câștig pre-market (%)
  volume            — volum curent (acțiuni)
  avg_volume        — volum mediu zilnic
  volume_ratio      — volum curent / volum mediu (ex: 3.0 = 3x mediu)
  market_cap        — capitalizare bursieră ($)
  float_shares      — free float (nr. acțiuni)
  rsi_14            — RSI pe 14 perioade (0-100)
  ai_score          — scor AI agregat (0-100)
  pattern_score     — scor pattern tehnic (0-100)
  pattern_name      — numele pattern-ului tehnic (string)

Operatori (op): >=, <=, >, <, ==, !=, contains, not_contains

Reguli:
- Minim 2 condiții, maxim 10
- Valorile numerice trebuie să fie numere, nu string-uri
- Pattern-ul trebuie să fie practic și să poată fi folosit pentru trading real
- Dacă nu e clar, alege valorile conservative (pentru siguranță)
"""


# ─────────────────────────────────────────────────────────────────────────────
#  APELURI AI INDIVIDUALE
# ─────────────────────────────────────────────────────────────────────────────

def _call_anthropic(text: str, detail: bool) -> Optional[Dict]:
    """Apelează Anthropic Claude pentru generare pattern."""
    api_key = os.getenv("ANTHROPIC_API_KEY", "")
    if not api_key:
        return None
    try:
        import anthropic
        client = anthropic.Anthropic(api_key=api_key)
        user_msg = text
        if detail:
            user_msg += "\n\nFurnizează condiții detaliate cu praguri exacte și implementare_notes comprehensive."
        msg = client.messages.create(
            model="claude-opus-4-6",
            max_tokens=1024,
            system=_SYSTEM_PROMPT,
            messages=[{"role": "user", "content": user_msg}],
        )
        raw = msg.content[0].text.strip()
        return _parse_ai_json(raw, "anthropic")
    except Exception as e:
        logger.warning("[screener_custom] Anthropic: %s", e)
        return None


def _call_openai(text: str, detail: bool) -> Optional[Dict]:
    """Apelează OpenAI GPT pentru generare pattern."""
    api_key = os.getenv("OPENAI_API_KEY", "")
    if not api_key:
        return None
    try:
        import openai
        client = openai.OpenAI(api_key=api_key)
        user_msg = text
        if detail:
            user_msg += "\n\nFurnizează condiții detaliate cu praguri exacte și implementation_notes comprehensive."
        resp = client.chat.completions.create(
            model="gpt-4o-mini",
            max_tokens=1024,
            response_format={"type": "json_object"},
            messages=[
                {"role": "system", "content": _SYSTEM_PROMPT},
                {"role": "user",   "content": user_msg},
            ],
        )
        raw = resp.choices[0].message.content.strip()
        return _parse_ai_json(raw, "openai")
    except Exception as e:
        logger.warning("[screener_custom] OpenAI: %s", e)
        return None


def _call_deepseek(text: str, detail: bool) -> Optional[Dict]:
    """Apelează DeepSeek pentru generare pattern."""
    api_key = os.getenv("DEEPSEEK_API_KEY", "")
    if not api_key:
        return None
    try:
        import requests
        user_msg = text
        if detail:
            user_msg += "\n\nFurnizează condiții detaliate cu praguri exacte și implementation_notes comprehensive."
        payload = {
            "model": "deepseek-chat",
            "max_tokens": 1024,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": _SYSTEM_PROMPT},
                {"role": "user",   "content": user_msg},
            ],
        }
        r = requests.post(
            "https://api.deepseek.com/v1/chat/completions",
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
            },
            json=payload,
            timeout=30,
        )
        r.raise_for_status()
        raw = r.json()["choices"][0]["message"]["content"].strip()
        return _parse_ai_json(raw, "deepseek")
    except Exception as e:
        logger.warning("[screener_custom] DeepSeek: %s", e)
        return None


def _parse_ai_json(raw: str, source: str) -> Optional[Dict]:
    """Parsează și validează JSON-ul returnat de AI."""
    # Elimină eventual markdown code blocks
    if "```" in raw:
        lines = raw.split("\n")
        filtered = [l for l in lines if not l.strip().startswith("```")]
        raw = "\n".join(filtered)
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        # Încearcă extragere JSON din text
        import re
        m = re.search(r'\{.*\}', raw, re.DOTALL)
        if not m:
            logger.warning("[screener_custom] %s: nu pot parsa JSON", source)
            return None
        try:
            data = json.loads(m.group(0))
        except Exception:
            return None

    # Validare condiții
    conditions = data.get("conditions", [])
    valid_conds = []
    for c in conditions:
        field = c.get("field", "")
        op    = c.get("op", "")
        value = c.get("value")
        if field in VALID_FIELDS and op in VALID_OPS and value is not None:
            valid_conds.append({"field": field, "op": op, "value": value})

    if not valid_conds:
        logger.warning("[screener_custom] %s: nicio condiție validă", source)
        return None

    return {
        "source":               source,
        "name":                 str(data.get("name", "Pattern AI"))[:60],
        "description":          str(data.get("description", ""))[:200],
        "score":                float(data.get("score", 20)),
        "conditions":           valid_conds,
        "implementation_notes": str(data.get("implementation_notes", "")),
    }


# ─────────────────────────────────────────────────────────────────────────────
#  FUZIONARE REZULTATE AI
# ─────────────────────────────────────────────────────────────────────────────

def _merge_ai_results(results: List[Dict]) -> Dict:
    """
    Fuzionează rezultatele de la mai mulți AI.
    Strategia: union condiții + agregare scoruri + vot pentru name/description.
    """
    if not results:
        return {}

    # Cel mai bun candidat: primul disponibil (preferat Anthropic)
    best = next((r for r in results if r.get("source") == "anthropic"), results[0])

    # Colectare toate condițiile unice
    all_conds: List[Dict] = []
    cond_votes: Dict[str, int] = {}

    for res in results:
        for cond in res.get("conditions", []):
            key = f"{cond['field']}|{cond['op']}|{cond['value']}"
            cond_votes[key] = cond_votes.get(key, 0) + 1
            if not any(
                c["field"] == cond["field"]
                and c["op"] == cond["op"]
                and c["value"] == cond["value"]
                for c in all_conds
            ):
                all_conds.append(cond)

    # Sortare: mai întâi condițiile cu vot mai mare (acord între AI)
    all_conds.sort(
        key=lambda c: -cond_votes.get(f"{c['field']}|{c['op']}|{c['value']}", 0)
    )

    # Scor mediu
    scores = [r.get("score", 20) for r in results]
    avg_score = round(sum(scores) / len(scores), 1)

    # Implementation notes combinate
    notes_parts = []
    for res in results:
        notes = res.get("implementation_notes", "").strip()
        if notes:
            notes_parts.append(f"[{res['source'].upper()}] {notes}")
    combined_notes = " | ".join(notes_parts) if notes_parts else ""

    # Statistici AI
    ai_votes = {
        r["source"]: len(r.get("conditions", []))
        for r in results
    }

    return {
        "name":                 best.get("name", "Pattern Fuzionat"),
        "description":          best.get("description", ""),
        "score":                avg_score,
        "conditions":           all_conds[:10],  # max 10 condiții
        "implementation_notes": combined_notes,
        "ai_votes":             ai_votes,
        "ai_count":             len(results),
    }


# ─────────────────────────────────────────────────────────────────────────────
#  FUNCȚIA PRINCIPALĂ: TEXT → PATTERN
# ─────────────────────────────────────────────────────────────────────────────

def natural_language_to_pattern(text: str, detail: bool = False) -> Dict:
    """
    Transformă o descriere în limbaj natural într-un pattern de screening.

    Apelează Anthropic, OpenAI și DeepSeek în paralel.
    Fuzionează rezultatele prin vot și union.

    Args:
        text:   Descrierea în limbaj natural a pattern-ului dorit.
        detail: Dacă True, cere AI-urilor să furnizeze detalii suplimentare.

    Returns:
        dict cu: ok, name, description, conditions, score,
                 implementation_notes, ai_votes, ai_count
    """
    if not text or not text.strip():
        return {"ok": False, "error": "Textul nu poate fi gol"}

    text = text.strip()
    if len(text) > 2000:
        text = text[:2000]

    logger.info("[screener_custom] Generare pattern din text (%d chars, detail=%s)", len(text), detail)

    # Apeluri paralele la cei 3 AI
    callers = [
        ("anthropic", _call_anthropic),
        ("openai",    _call_openai),
        ("deepseek",  _call_deepseek),
    ]

    results = []
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = {
            pool.submit(fn, text, detail): name
            for name, fn in callers
        }
        for future in as_completed(futures, timeout=45):
            name = futures[future]
            try:
                res = future.result()
                if res:
                    results.append(res)
                    logger.info("[screener_custom] %s: ✅ %d condiții", name, len(res.get("conditions", [])))
                else:
                    logger.warning("[screener_custom] %s: ❌ fără rezultat", name)
            except Exception as e:
                logger.warning("[screener_custom] %s: eroare %s", name, e)

    if not results:
        return {
            "ok":    False,
            "error": "Niciun AI nu a putut genera pattern-ul. Verifică cheile API."
        }

    merged = _merge_ai_results(results)
    merged["ok"] = True
    logger.info(
        "[screener_custom] Pattern generat: '%s' (%d condiții, %d AI)",
        merged.get("name"), len(merged.get("conditions", [])), len(results)
    )
    return merged


# ─────────────────────────────────────────────────────────────────────────────
#  EVALUARE TIKER FAȚĂ DE CONDIȚII
# ─────────────────────────────────────────────────────────────────────────────

def _eval_condition(ticker_data: Dict, cond: Dict) -> bool:
    """Evaluează o singură condiție față de datele unui tiker."""
    field = cond.get("field", "")
    op    = cond.get("op", "")
    value = cond.get("value")

    raw = ticker_data.get(field)
    if raw is None:
        return False

    try:
        if op in ("contains", "not_contains"):
            s    = str(raw).lower()
            sval = str(value).lower()
            return (sval in s) if op == "contains" else (sval not in s)
        fv = float(raw)
        tv = float(value)
        if op == ">=":  return fv >= tv
        if op == "<=":  return fv <= tv
        if op == ">":   return fv >  tv
        if op == "<":   return fv <  tv
        if op == "==":  return fv == tv
        if op == "!=":  return fv != tv
    except (ValueError, TypeError):
        pass
    return False


def apply_custom_patterns(ticker_data: Dict) -> Dict:
    """
    Aplică toate pattern-urile active la datele unui tiker.

    Returns:
        dict: {matched: [...], pattern_score: float, best_pattern: str}
    """
    try:
        with _get_db() as conn:
            rows = conn.execute(
                "SELECT id, name, conditions, score FROM custom_patterns WHERE enabled=1"
            ).fetchall()
    except Exception as e:
        logger.warning("[screener_custom] apply_custom_patterns: %s", e)
        return {"matched": [], "pattern_score": 0.0, "best_pattern": ""}

    matched      = []
    total_score  = 0.0
    best_pattern = ""
    best_score   = 0.0

    for row in rows:
        try:
            conditions = json.loads(row["conditions"])
        except Exception:
            continue

        if not conditions:
            continue

        hits = sum(1 for c in conditions if _eval_condition(ticker_data, c))
        match_ratio = hits / len(conditions)

        if match_ratio >= 0.6:  # cel puțin 60% din condiții îndeplinite
            weighted = row["score"] * match_ratio
            total_score += weighted
            matched.append({
                "id":          row["id"],
                "name":        row["name"],
                "score":       row["score"],
                "match_ratio": round(match_ratio, 2),
                "weighted":    round(weighted, 1),
            })
            if weighted > best_score:
                best_score   = weighted
                best_pattern = row["name"]

    return {
        "matched":       matched,
        "pattern_score": round(total_score, 1),
        "best_pattern":  best_pattern,
    }


# ─────────────────────────────────────────────────────────────────────────────
#  CRUD PATTERNURI
# ─────────────────────────────────────────────────────────────────────────────

def _list_patterns() -> List[Dict]:
    with _get_db() as conn:
        rows = conn.execute(
            "SELECT * FROM custom_patterns ORDER BY created_at DESC"
        ).fetchall()
    return [dict(r) for r in rows]


def _get_pattern(pid: str) -> Optional[Dict]:
    with _get_db() as conn:
        row = conn.execute(
            "SELECT * FROM custom_patterns WHERE id=?", (pid,)
        ).fetchone()
    return dict(row) if row else None


def _create_pattern(data: Dict) -> Dict:
    pid  = str(uuid.uuid4())[:8].upper()
    now  = datetime.now().isoformat()
    cond = json.dumps(data.get("conditions", []))
    with _get_db() as conn:
        conn.execute("""
            INSERT INTO custom_patterns
            (id, name, description, conditions, score, enabled, hit_count, created_at, updated_at, source)
            VALUES (?,?,?,?,?,?,0,?,?,'manual')
        """, (
            pid,
            data.get("name", "Pattern Nou"),
            data.get("description", ""),
            cond,
            float(data.get("score", 20)),
            1 if data.get("enabled", True) else 0,
            now, now,
        ))
        conn.commit()
    logger.info("[screener_custom] Pattern creat: %s (%s)", pid, data.get("name"))
    return _get_pattern(pid) or {}


_BACKTEST_TICKERS = [
    "AAPL", "NVDA", "AMD", "TSLA", "META", "AMZN", "MSFT", "GOOGL",
    "NFLX", "COIN", "MARA", "RIOT", "SOFI", "PLTR", "HOOD", "RBLX",
]
_BACKTEST_WIN_THRESHOLD = 0.52   # 52% win rate pentru activare automata


def _run_backtest_for_pattern(pid: str, conditions: list, direction: str = "SHORT") -> None:
    """Ruleaza backtest simplu pe datele istorice (6 luni) pentru un pattern.

    Logica:
    - Descarca 6 luni date zilnice pentru fiecare ticker din _BACKTEST_TICKERS
    - Pe fiecare zi, verifica daca conditiile price_change_pct / volume_ratio
      ar fi triggerate (folosind datele din ziua respectiva)
    - Simuleaza trade: entry = close, exit = close dupa 3 zile
    - SHORT: win daca close[+3] < entry; LONG: win daca close[+3] > entry
    - Activara automata daca win_rate >= _BACKTEST_WIN_THRESHOLD
    """
    try:
        import yfinance as yf
    except ImportError:
        logger.warning("[backtest] yfinance indisponibil — skip backtest %s", pid)
        _update_backtest_status(pid, "skipped", 0, 0, 0, 0)
        return

    # Extrage parametri relevanti din conditions
    min_change_pct = None
    min_vol_ratio  = None
    for c in conditions:
        field = c.get("field", "")
        op    = c.get("op", ">=")
        val   = c.get("value")
        try:
            val = float(val)
        except (TypeError, ValueError):
            continue
        if field == "price_change_pct" and op in (">=", ">"):
            min_change_pct = val
        elif field == "volume_ratio" and op in (">=", ">"):
            min_vol_ratio = val

    trades_total = 0
    trades_win   = 0
    returns      = []

    for sym in _BACKTEST_TICKERS:
        try:
            df = yf.download(sym, period="6mo", interval="1d",
                             auto_adjust=True, progress=False)
            if df is None or len(df) < 10:
                continue
            opens  = df["Open"].values
            closes = df["Close"].values
            vols   = df["Volume"].values
            avg_vol = vols[:20].mean() if len(vols) >= 20 else vols.mean()

            for i in range(5, len(closes) - 3):
                if avg_vol <= 0:
                    continue
                day_change  = (closes[i] - opens[i]) / opens[i] * 100
                day_vol_ratio = vols[i] / avg_vol if avg_vol > 0 else 0

                triggered = True
                if min_change_pct is not None and day_change < min_change_pct:
                    triggered = False
                if min_vol_ratio is not None and day_vol_ratio < min_vol_ratio:
                    triggered = False

                if not triggered:
                    continue

                entry = closes[i]
                exit_ = closes[i + 3]
                if entry <= 0:
                    continue
                ret = (exit_ - entry) / entry * 100
                if direction.upper() == "SHORT":
                    win = exit_ < entry
                    ret = -ret   # SHORT profita din scadere
                else:
                    win = exit_ > entry

                trades_total += 1
                if win:
                    trades_win += 1
                returns.append(ret)
        except Exception as e:
            logger.debug("[backtest] %s error: %s", sym, e)

    win_rate  = trades_win / trades_total if trades_total > 0 else 0
    avg_ret   = sum(returns) / len(returns) if returns else 0

    _update_backtest_status(pid, "done", win_rate, trades_total, trades_win, avg_ret)

    # Activare automata daca win_rate satisfacator
    if trades_total >= 10 and win_rate >= _BACKTEST_WIN_THRESHOLD:
        with _get_db() as conn:
            conn.execute("UPDATE custom_patterns SET enabled=1 WHERE id=?", (pid,))
            conn.commit()
        logger.info("[backtest] %s ACTIVAT automat win_rate=%.1f%% (%d/%d trades)",
                    pid, win_rate * 100, trades_win, trades_total)
    else:
        logger.info("[backtest] %s win_rate=%.1f%% (%d/%d) — sub threshold, ramine disabled",
                    pid, win_rate * 100, trades_win, trades_total)


def _update_backtest_status(
    pid: str, status: str, win_rate: float,
    total: int, wins: int, avg_ret: float
) -> None:
    now = datetime.now().isoformat()
    try:
        with _get_db() as conn:
            conn.execute("""
                INSERT OR REPLACE INTO pattern_backtests
                (pattern_id, status, win_rate, trades_total, trades_win, avg_return, ran_at)
                VALUES (?,?,?,?,?,?,?)
            """, (pid, status, win_rate, total, wins, avg_ret, now))
            conn.commit()
    except Exception as e:
        logger.debug("[backtest] _update_backtest_status error: %s", e)


def get_backtest_result(pid: str) -> dict:
    """Returneaza rezultatul backtestului pentru un pattern."""
    try:
        with _get_db() as conn:
            row = conn.execute(
                "SELECT status,win_rate,trades_total,trades_win,avg_return,ran_at "
                "FROM pattern_backtests WHERE pattern_id=?", (pid,)
            ).fetchone()
        if row:
            return {"status": row[0], "win_rate": row[1], "trades_total": row[2],
                    "trades_win": row[3], "avg_return": row[4], "ran_at": row[5]}
    except Exception:
        pass
    return {"status": "not_run"}


def save_custom_pattern(
    name: str,
    description: str,
    conditions: list,
    score: float = 20.0,
    source: str = "manual",
    direction: str = "SHORT",
    run_backtest: bool = True,
) -> str:
    """
    API public pentru salvarea unui pattern custom.
    Patternul se salveaza cu enabled=0 si trece prin backtest async.
    Daca win_rate >= threshold, se activeaza automat.
    Returnează pattern_id (str) sau '' la eroare.
    """
    try:
        pid = str(uuid.uuid4())[:8].upper()
        now = datetime.now().isoformat()
        # Patternuri noi: disabled pana la validare prin backtest
        initial_enabled = 0 if run_backtest else 1
        with _get_db() as conn:
            conn.execute("""
                INSERT INTO custom_patterns
                (id, name, description, conditions, score, enabled, hit_count, created_at, updated_at, source)
                VALUES (?,?,?,?,?,?,0,?,?,?)
            """, (pid, name, description, json.dumps(conditions), float(score),
                  initial_enabled, now, now, source))
            conn.commit()
        logger.info("[screener_custom] save_custom_pattern: %s (%s) enabled=%d",
                    pid, name, initial_enabled)
        if run_backtest:
            _update_backtest_status(pid, "pending", 0, 0, 0, 0)
            t = threading.Thread(
                target=_run_backtest_for_pattern,
                args=(pid, conditions, direction),
                daemon=True, name=f"backtest-{pid}"
            )
            t.start()
        return pid
    except Exception as e:
        logger.warning("[screener_custom] save_custom_pattern error: %s", e)
        return ""


def _update_pattern(pid: str, data: Dict) -> Dict:
    now  = datetime.now().isoformat()
    cond = json.dumps(data.get("conditions", []))
    with _get_db() as conn:
        conn.execute("""
            UPDATE custom_patterns
            SET name=?, description=?, conditions=?, score=?, enabled=?, updated_at=?
            WHERE id=?
        """, (
            data.get("name", ""),
            data.get("description", ""),
            cond,
            float(data.get("score", 20)),
            1 if data.get("enabled", True) else 0,
            now, pid,
        ))
        conn.commit()
    return _get_pattern(pid) or {}


def _delete_pattern(pid: str) -> bool:
    with _get_db() as conn:
        conn.execute("DELETE FROM custom_patterns WHERE id=?", (pid,))
        conn.commit()
    return True


def _toggle_pattern(pid: str) -> Optional[Dict]:
    row = _get_pattern(pid)
    if not row:
        return None
    new_state = 0 if row["enabled"] else 1
    with _get_db() as conn:
        conn.execute(
            "UPDATE custom_patterns SET enabled=?, updated_at=? WHERE id=?",
            (new_state, datetime.now().isoformat(), pid)
        )
        conn.commit()
    row["enabled"] = new_state
    return row


def _increment_hit(pid: str):
    with _get_db() as conn:
        conn.execute(
            "UPDATE custom_patterns SET hit_count=hit_count+1 WHERE id=?", (pid,)
        )
        conn.commit()


# ─────────────────────────────────────────────────────────────────────────────
#  PIPELINE CONFIG
# ─────────────────────────────────────────────────────────────────────────────

_PIPELINE_DEFAULTS = {
    # watchlist
    "auto_add_watchlist":       True,
    "min_score_watchlist":      "50",
    "watchlist_type":           "SHORT",
    # trailing
    "auto_trailing_enabled":    "false",
    "min_score_trailing":       "70",
    # auto-trade SHORT direct catre Alpaca
    "auto_trade_enabled":       "true",
    "min_score_trade":          "70",
    "trade_type":               "SHORT",
    "trade_shares":             "20",
    "max_auto_trades_day":      "5",
    # notifications
    "notify_telegram":          True,
    "min_score_notify":         "20",
    # startup scan
    "startup_scan_enabled":     "true",
}


def _get_pipeline_config() -> Dict:
    """Returnează configurația pipeline ca dict."""
    try:
        with _get_db() as conn:
            rows = conn.execute("SELECT key, value FROM pipeline_config").fetchall()
        saved = {r["key"]: json.loads(r["value"]) for r in rows}
        return {**_PIPELINE_DEFAULTS, **saved}
    except Exception:
        return dict(_PIPELINE_DEFAULTS)


def _set_pipeline_config(updates: Dict):
    """Salvează valorile date în tabelul pipeline_config."""
    with _get_db() as conn:
        for k, v in updates.items():
            conn.execute(
                "INSERT OR REPLACE INTO pipeline_config (key, value) VALUES (?,?)",
                (k, json.dumps(v))
            )
        conn.commit()


# ── Aliasuri publice pentru server.py ────────────────────────────────────────

def load_pipeline_cfg() -> Dict:
    """Alias public: returnează config pipeline (apelat de server.py)."""
    return _get_pipeline_config()


def save_pipeline_cfg(data: Dict):
    """Alias public: salvează config pipeline (apelat de server.py)."""
    _set_pipeline_config(data)


def _get_cfg(key: str, default: str = "") -> str:
    """
    Helper function-style pentru server.py:
        pipe_cfg = screener_custom._get_cfg
        pipe_cfg("min_score_watchlist", "50")
    """
    cfg = _get_pipeline_config()
    return str(cfg.get(key, default))


# ─────────────────────────────────────────────────────────────────────────────
#  SAVE / GET SCAN RESULTS
# ─────────────────────────────────────────────────────────────────────────────

WATCHLIST_FILE        = os.path.join(BASE_DIR, "data", "watchlist.json")
IMPORT_WATCHLIST_FILE = os.path.join(BASE_DIR, "imports", "watchlist.json")
os.makedirs(os.path.join(BASE_DIR, "imports"), exist_ok=True)

_wl_lock = threading.Lock()


def _read_watchlist() -> Dict:
    """Citește watchlist-ul din data/watchlist.json."""
    if os.path.exists(WATCHLIST_FILE):
        try:
            with open(WATCHLIST_FILE, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {"stocks": []}


def _write_watchlist(wl: Dict):
    """Scrie watchlist-ul în data/watchlist.json."""
    with _wl_lock:
        with open(WATCHLIST_FILE, "w", encoding="utf-8") as f:
            json.dump(wl, f, indent=2, ensure_ascii=False)


_AUTH_DB = os.path.join(BASE_DIR, "data", "web_auth.db")


def _add_ticker_to_watchlist(ticker: str, trade_type: str = "WATCH",
                              price: float = 0.0, notes: str = "",
                              score: float = 0.0) -> bool:
    """
    Adaugă un ticker în data/watchlist.json ȘI în web_auth.db:web_watchlist
    (sursa de adevăr pentru /api/watchlist).
    Returnează True dacă a fost adăugat, False dacă exista deja.
    """
    import sqlite3 as _sq3
    ticker = ticker.upper().strip()

    # ── Verifica in AMBELE surse ──────────────────────────────────────────────
    wl = _read_watchlist()
    existing_json = {s.get("ticker", "").upper() for s in wl.get("stocks", [])}

    existing_db: set = set()
    try:
        with _sq3.connect(_AUTH_DB) as _c:
            _c.execute("""CREATE TABLE IF NOT EXISTS web_watchlist
                (username TEXT, ticker TEXT, type TEXT, telegram_id TEXT,
                 notes TEXT, added REAL,
                 PRIMARY KEY (username, ticker))""")
            _rows = _c.execute(
                "SELECT ticker FROM web_watchlist WHERE username='admin'"
            ).fetchall()
        existing_db = {r[0].upper() for r in _rows}
    except Exception as _e:
        logger.debug("[screener_custom] db check: %s", _e)

    if ticker in existing_json and ticker in existing_db:
        return False  # exista in ambele — skip complet

    note_str = f"[custom_pattern score={score:.0f}] {notes}".strip()
    now_ts   = datetime.now()

    # ── Scrie in data/watchlist.json ──────────────────────────────────────────
    if ticker not in existing_json:
        wl.setdefault("stocks", []).append({
            "ticker":      ticker,
            "type":        trade_type.upper(),
            "entry_price": price,
            "notes":       note_str,
            "added":       now_ts.isoformat(),
            "last_price":  None,
            "last_analysis": None,
            "last_analysis_time": 0,
            "alerts_sent": 0,
            "active":      True,
            "source":      "screener_custom",
            "trailing":    True,
        })
        _write_watchlist(wl)

    # ── Scrie in web_auth.db:web_watchlist (sursa pt /api/watchlist) ──────────
    if ticker not in existing_db:
        try:
            with _sq3.connect(_AUTH_DB) as _c:
                _c.execute("""CREATE TABLE IF NOT EXISTS web_watchlist
                    (username TEXT, ticker TEXT, type TEXT, telegram_id TEXT,
                     notes TEXT, added REAL,
                     PRIMARY KEY (username, ticker))""")
                _c.execute(
                    """INSERT OR IGNORE INTO web_watchlist
                       (username, ticker, type, telegram_id, notes, added)
                       VALUES ('admin',?,?,?,?,?)""",
                    (ticker, trade_type.upper(), "", note_str, now_ts.timestamp()),
                )
                _c.commit()
        except Exception as _e:
            logger.warning("[screener_custom] db insert: %s", _e)

    # ── Sincronizare și în imports/watchlist.json (citit de trading.py) ───────
    try:
        imp_wl = {"stocks": wl["stocks"]}
        with open(IMPORT_WATCHLIST_FILE, "w", encoding="utf-8") as f:
            json.dump(imp_wl, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.warning("[screener_custom] sync imports/watchlist: %s", e)

    logger.info("[screener_custom] %s adăugat în watchlist (type=%s, score=%.0f)",
                ticker, trade_type, score)
    return True


def _trigger_trailing_via_api(ticker: str, price: float, score: float,
                               trade_type: str = "SHORT", notes: str = ""):
    """
    Apelează /api/trailing/add intern prin requests (localhost) pentru a
    declanșa trailing + auto-execute Alpaca dacă scorul e suficient.
    """
    try:
        import requests as _req
        port = int(os.getenv("PORT", 5000))
        api_key = os.getenv("ADMIN_API_KEY", "")
        headers = {"Content-Type": "application/json"}
        if api_key:
            headers["X-API-Key"] = api_key
        payload = {
            "ticker": ticker,
            "type":   trade_type,
            "price":  price,
            "score":  score,
            "notes":  notes,
            "source": "screener_custom",
        }
        r = _req.post(
            f"http://127.0.0.1:{port}/api/trailing/add",
            json=payload, headers=headers, timeout=5
        )
        result = r.json() if r.ok else {"ok": False}
        logger.info("[screener_custom] trailing/add %s: %s", ticker, result)
        return result.get("ok", False)
    except Exception as e:
        logger.warning("[screener_custom] _trigger_trailing_via_api %s: %s", ticker, e)
        return False


def run_pipeline(results: List[Dict], send_telegram: Optional[Callable] = None):
    """
    Procesează o listă de tickere (rezultate scan) prin pipeline-ul custom:
    - Aplică pattern-urile active
    - Adaugă la watchlist dacă scorul e suficient
    - Declanșează trailing/auto-trade
    - Trimite notificări Telegram

    Apelat de server.py: screener_custom.run_pipeline(results, send_telegram=fn)
    """
    if not results:
        return

    cfg = _get_pipeline_config()
    min_wl     = float(cfg.get("min_score_watchlist", "50"))
    min_trail  = float(cfg.get("min_score_trailing",  "70"))
    trail_en   = str(cfg.get("auto_trailing_enabled", "false")).lower() == "true"
    trade_en   = str(cfg.get("auto_trade_enabled",    "false")).lower() == "true"
    min_trade  = float(cfg.get("min_score_trade",     "80"))
    notify     = cfg.get("notify_telegram", True)
    min_notify = float(cfg.get("min_score_notify", "20"))
    wl_type    = str(cfg.get("watchlist_type", "WATCH")).upper()
    trade_type = str(cfg.get("trade_type", "SHORT")).upper()

    hits = []
    for td in results:
        ticker = str(td.get("ticker", "")).upper().strip()
        if not ticker:
            continue

        match_result = apply_custom_patterns(td)
        matched      = match_result.get("matched", [])
        if not matched:
            continue

        custom_score = match_result.get("pattern_score", 0.0)
        best_pattern = match_result.get("best_pattern", "")
        price        = float(td.get("price", 0))

        # Incrementare hitcount
        for m in matched:
            _increment_hit(m["id"])

        # Salvare în DB
        _save_result(ticker, td, matched)

        hits.append({
            "ticker":      ticker,
            "price":       price,
            "score":       custom_score,
            "pattern":     best_pattern,
            "change_pct":  td.get("price_change_pct", 0),
        })

        notes = f"Pattern: {best_pattern}"

        # Watchlist
        if custom_score >= min_wl:
            _add_ticker_to_watchlist(ticker, wl_type, price, notes, custom_score)

        # Trailing
        if trail_en and custom_score >= min_trail:
            _trigger_trailing_via_api(ticker, price, custom_score, trade_type, notes)

        # Direct Alpaca execute
        if trade_en and custom_score >= min_trade:
            try:
                from alpaca_executor import get_executor as _get_exc
                exc = _get_exc()
                if exc and exc.is_configured():
                    exc.receive_signal(
                        symbol=ticker,
                        consensus="2/3",
                        top_signal="STRONG_SHORT" if custom_score >= 85 else "SHORT",
                        confidence=int(custom_score),
                        entry=price,
                    )
                    logger.info("[screener_custom] run_pipeline: auto-execute %s (%.0f)", ticker, custom_score)
            except Exception as e:
                logger.warning("[screener_custom] auto_execute %s: %s", ticker, e)

        # Notificare Telegram
        if notify and send_telegram and custom_score >= min_notify:
            chg = td.get("price_change_pct", 0)
            try:
                send_telegram(
                    f"🎯 *Custom Pattern*: `{ticker}` ${price:.2f} "
                    f"Δ{chg:+.1f}% — {best_pattern} (scor {custom_score:.0f})"
                )
            except Exception as e:
                logger.warning("[screener_custom] notify %s: %s", ticker, e)

    if hits:
        logger.info("[screener_custom] run_pipeline: %d tickere cu pattern", len(hits))


def _save_result(ticker: str, data: Dict, matched_patterns: List[Dict]):
    now = datetime.now().isoformat()
    pnames = json.dumps([m["name"] for m in matched_patterns])
    with _get_db() as conn:
        conn.execute("""
            INSERT INTO scan_results_custom
            (scan_time, ticker, price, price_change_pct, volume_ratio,
             pattern_name, pattern_score, ai_score, matched_patterns, added_to_wl)
            VALUES (?,?,?,?,?,?,?,?,?,0)
        """, (
            now,
            ticker,
            data.get("price", 0),
            data.get("price_change_pct", 0),
            data.get("volume_ratio", 0),
            data.get("pattern_name", ""),
            data.get("pattern_score", 0),
            data.get("ai_score", 0),
            pnames,
        ))
        conn.commit()


def _get_recent_results(limit: int = 100) -> List[Dict]:
    """Returneaza cel mai recent rezultat per ticker (fara duplicate)."""
    with _get_db() as conn:
        rows = conn.execute("""
            SELECT * FROM scan_results_custom
            WHERE id IN (
                SELECT MAX(id) FROM scan_results_custom GROUP BY ticker
            )
            ORDER BY scan_time DESC LIMIT ?
        """, (limit,)).fetchall()
    return [dict(r) for r in rows]


# ─────────────────────────────────────────────────────────────────────────────
#  ÎNREGISTRARE RUTE FLASK
# ─────────────────────────────────────────────────────────────────────────────

def register_custom_routes(
    app,
    require_admin: Optional[Callable] = None,
    send_telegram: Optional[Callable] = None,
):
    """
    Înregistrează rutele Flask pentru patternuri custom.
    """
    from flask import request, jsonify

    def _admin(f):
        """Decorator opțional pentru autentificare admin."""
        if require_admin:
            return require_admin(f)
        return f

    # ── POST /api/screener/text_to_pattern ────────────────────────────────────
    @app.route("/api/screener/text_to_pattern", methods=["POST"])
    @_admin
    def api_text_to_pattern():
        body   = request.get_json(silent=True) or {}
        text   = str(body.get("text", "")).strip()
        detail = bool(body.get("detail", False))
        if not text:
            return jsonify({"ok": False, "error": "Câmpul 'text' este obligatoriu"}), 400
        result = natural_language_to_pattern(text, detail=detail)
        return jsonify(result)

    # ── GET /api/screener/custom_patterns ─────────────────────────────────────
    @app.route("/api/screener/custom_patterns", methods=["GET"])
    @_admin
    def api_list_patterns():
        patterns = _list_patterns()
        # Deserializăm conditions din JSON string
        for p in patterns:
            try:
                p["conditions"] = json.loads(p["conditions"])
            except Exception:
                p["conditions"] = []
        return jsonify({"ok": True, "patterns": patterns, "total": len(patterns)})

    # ── POST /api/screener/custom_patterns ────────────────────────────────────
    @app.route("/api/screener/custom_patterns", methods=["POST"])
    @_admin
    def api_create_pattern():
        body = request.get_json(silent=True) or {}
        if not body.get("name"):
            return jsonify({"ok": False, "error": "Câmpul 'name' este obligatoriu"}), 400
        created = _create_pattern(body)
        if created:
            try:
                created["conditions"] = json.loads(created.get("conditions", "[]"))
            except Exception:
                created["conditions"] = []
        return jsonify({"ok": True, "pattern": created})

    # ── GET /api/screener/custom_patterns/<id> ────────────────────────────────
    @app.route("/api/screener/custom_patterns/<pid>", methods=["GET"])
    @_admin
    def api_get_pattern(pid):
        p = _get_pattern(pid)
        if not p:
            return jsonify({"ok": False, "error": "Pattern negăsit"}), 404
        try:
            p["conditions"] = json.loads(p.get("conditions", "[]"))
        except Exception:
            p["conditions"] = []
        return jsonify({"ok": True, "pattern": p})

    # ── PUT /api/screener/custom_patterns/<id> ────────────────────────────────
    @app.route("/api/screener/custom_patterns/<pid>", methods=["PUT"])
    @_admin
    def api_update_pattern(pid):
        body = request.get_json(silent=True) or {}
        updated = _update_pattern(pid, body)
        if not updated:
            return jsonify({"ok": False, "error": "Pattern negăsit"}), 404
        try:
            updated["conditions"] = json.loads(updated.get("conditions", "[]"))
        except Exception:
            updated["conditions"] = []
        return jsonify({"ok": True, "pattern": updated})

    # ── DELETE /api/screener/custom_patterns/<id> ─────────────────────────────
    @app.route("/api/screener/custom_patterns/<pid>", methods=["DELETE"])
    @_admin
    def api_delete_pattern(pid):
        _delete_pattern(pid)
        return jsonify({"ok": True})

    # ── POST /api/screener/custom_patterns/<id>/toggle ────────────────────────
    @app.route("/api/screener/custom_patterns/<pid>/toggle", methods=["POST"])
    @_admin
    def api_toggle_pattern(pid):
        row = _toggle_pattern(pid)
        if not row:
            return jsonify({"ok": False, "error": "Pattern negăsit"}), 404
        return jsonify({"ok": True, "enabled": bool(row["enabled"]), "id": pid})

    # ── GET /api/screener/results ─────────────────────────────────────────────
    @app.route("/api/screener/results", methods=["GET"])
    @_admin
    def api_screener_results():
        limit   = int(request.args.get("limit", 100))
        results = _get_recent_results(limit=min(limit, 500))
        for r in results:
            try:
                r["matched_patterns"] = json.loads(r.get("matched_patterns", "[]"))
            except Exception:
                r["matched_patterns"] = []
        return jsonify({"ok": True, "results": results, "total": len(results)})

    # ── POST /api/screener/add_to_watchlist ───────────────────────────────────
    @app.route("/api/screener/add_to_watchlist", methods=["POST"])
    @_admin
    def api_add_to_watchlist():
        body       = request.get_json(silent=True) or {}
        ticker     = str(body.get("ticker", "")).upper().strip()
        score      = float(body.get("score", 0))
        price      = float(body.get("price", 0))
        trade_type = str(body.get("type", "WATCH")).upper()
        if not ticker:
            return jsonify({"ok": False, "error": "Ticker lipsă"}), 400

        added = _add_ticker_to_watchlist(ticker, trade_type, price,
                                         notes="Manual din screener", score=score)
        with _get_db() as conn:
            conn.execute(
                "UPDATE scan_results_custom SET added_to_wl=1 WHERE ticker=?", (ticker,)
            )
            conn.commit()
        return jsonify({"ok": True, "ticker": ticker, "added": added})

    # ── POST /api/screener/startup_scan ───────────────────────────────────────
    @app.route("/api/screener/startup_scan", methods=["POST"])
    @_admin
    def api_startup_scan():
        threading.Thread(
            target=run_startup_scan,
            kwargs={"send_telegram": send_telegram, "app": app},
            daemon=True,
        ).start()
        return jsonify({"ok": True, "message": "Scan pornit în background"})

    # ── GET /api/screener/pipeline_config ─────────────────────────────────────
    @app.route("/api/screener/pipeline_config", methods=["GET"])
    @_admin
    def api_get_pipeline_config():
        return jsonify({"ok": True, "config": _get_pipeline_config()})

    # ── POST /api/screener/pipeline_config ────────────────────────────────────
    @app.route("/api/screener/pipeline_config", methods=["POST"])
    @_admin
    def api_set_pipeline_config():
        body = request.get_json(silent=True) or {}
        _set_pipeline_config(body)
        return jsonify({"ok": True, "config": _get_pipeline_config()})

    logger.info("[screener_custom] ✅ Rute înregistrate: text_to_pattern + CRUD + pipeline")


# ─────────────────────────────────────────────────────────────────────────────
#  PIPELINE ATTACHMENT
# ─────────────────────────────────────────────────────────────────────────────

def attach_pipeline(scanner, send_telegram: Optional[Callable] = None, app=None):
    """
    Atașează pipeline-ul custom la AutoScanner.
    La fiecare scan, aplică pattern-urile active și trimite notificări/ordine.
    """
    if scanner is None:
        logger.warning("[screener_custom] attach_pipeline: scanner is None — skip")
        return

    original_on_result = getattr(scanner, "_on_result", None)

    def _patched_on_result(ticker_data: Dict):
        """Hook apelat de scanner pentru fiecare tiker găsit."""
        if original_on_result:
            original_on_result(ticker_data)

        ticker = ticker_data.get("ticker", "")
        if not ticker:
            return

        # Aplică pattern-urile custom
        match_result = apply_custom_patterns(ticker_data)
        matched      = match_result.get("matched", [])
        if not matched:
            return

        custom_score = match_result.get("pattern_score", 0)
        best_pattern = match_result.get("best_pattern", "")

        # Incrementare hit counters
        for m in matched:
            _increment_hit(m["id"])

        # Salvare în DB
        _save_result(ticker, ticker_data, matched)

        # Configurare pipeline
        config = _get_pipeline_config()
        price  = ticker_data.get("price", 0)
        chg    = ticker_data.get("price_change_pct", 0)

        # Notificare Telegram
        if config.get("notify_telegram") and send_telegram:
            min_score = float(config.get("min_score_notify", 20))
            if custom_score >= min_score:
                msg_parts = [
                    f"🔍 *Pattern Custom Detectat*",
                    f"Ticker: `{ticker}` | Preț: ${price:.2f} | Δ {chg:+.1f}%",
                    f"Pattern: *{best_pattern}* (scor {custom_score:.0f})",
                ]
                if len(matched) > 1:
                    msg_parts.append(f"Și alte {len(matched)-1} pattern-uri active")
                try:
                    send_telegram("\n".join(msg_parts))
                except Exception as e:
                    logger.warning("[screener_custom] send_telegram: %s", e)

        # Auto-add watchlist
        if config.get("auto_add_watchlist"):
            min_wl = float(str(config.get("min_score_watchlist", "30")))
            if custom_score >= min_wl:
                wl_type = str(config.get("watchlist_type", "WATCH")).upper()
                _add_ticker_to_watchlist(
                    ticker, wl_type,
                    price=ticker_data.get("price", 0),
                    notes=f"Pattern: {best_pattern}",
                    score=custom_score,
                )
                with _get_db() as conn:
                    conn.execute(
                        "UPDATE scan_results_custom SET added_to_wl=1 WHERE ticker=? AND added_to_wl=0",
                        (ticker,)
                    )
                    conn.commit()

        # Auto-trailing
        trail_en  = str(config.get("auto_trailing_enabled", "false")).lower() == "true"
        min_trail = float(str(config.get("min_score_trailing", "70")))
        if trail_en and custom_score >= min_trail:
            _trigger_trailing_via_api(
                ticker, ticker_data.get("price", 0), custom_score,
                trade_type=str(config.get("trade_type", "SHORT")).upper(),
                notes=f"Pattern: {best_pattern}",
            )

        # Auto-execute direct Alpaca
        trade_en  = str(config.get("auto_trade_enabled", "false")).lower() == "true"
        min_trade = float(str(config.get("min_score_trade", "80")))
        if trade_en and custom_score >= min_trade:
            try:
                from alpaca_executor import get_executor
                exc = get_executor()
                if exc and exc.is_configured():
                    exc.receive_signal(
                        symbol=ticker,
                        consensus="2/3",
                        top_signal="STRONG_SHORT" if custom_score >= 85 else "SHORT",
                        confidence=int(custom_score),
                        entry=ticker_data.get("price", 0),
                    )
                    logger.info("[screener_custom] Auto-execute SHORT %s (scor %.0f)", ticker, custom_score)
            except Exception as e:
                logger.warning("[screener_custom] auto_execute %s: %s", ticker, e)

    # Atașare hook
    try:
        scanner._on_result = _patched_on_result
        logger.info("[screener_custom] ✅ Pipeline atașat la scanner")
    except Exception as e:
        logger.warning("[screener_custom] attach_pipeline failed: %s", e)


# ─────────────────────────────────────────────────────────────────────────────
#  STARTUP SCAN
# ─────────────────────────────────────────────────────────────────────────────

def run_startup_scan(
    send_telegram: Optional[Callable] = None,
    app=None,
    delay_seconds: int = 15,
):
    """
    Rulează un scan cu pattern-urile active la pornirea serverului.
    Execuția are loc în background după un delay configurabil.
    """
    def _do_scan():
        time.sleep(delay_seconds)
        try:
            patterns = [p for p in _list_patterns() if p.get("enabled")]
            if not patterns:
                logger.info("[screener_custom] startup_scan: niciun pattern activ")
                return

            logger.info("[screener_custom] startup_scan: %d pattern-uri active", len(patterns))

            from screener import scan_http_universe, DEFAULT_CRITERIA
            criteria = dict(DEFAULT_CRITERIA)
            # Relaxăm criteriile pentru scan complet
            criteria["require_pattern"] = False
            criteria["max_results"]     = 100

            tickers = scan_http_universe(criteria)
            if not tickers:
                logger.info("[screener_custom] startup_scan: niciun ticker găsit")
                return

            logger.info("[screener_custom] startup_scan: evaluez %d tickere", len(tickers))

            hits = []
            for td in tickers:
                match_result = apply_custom_patterns(td)
                matched      = match_result.get("matched", [])
                if matched:
                    td["custom_score"]   = match_result["pattern_score"]
                    td["custom_matches"] = matched
                    hits.append(td)
                    _save_result(td["ticker"], td, matched)
                    for m in matched:
                        _increment_hit(m["id"])

            if hits and send_telegram:
                hits.sort(key=lambda x: -x.get("custom_score", 0))
                top = hits[:5]
                lines = ["🚀 *Scan Startup — Pattern-uri Custom*"]
                for h in top:
                    lines.append(
                        f"• `{h['ticker']}` ${h.get('price',0):.2f} "
                        f"Δ{h.get('price_change_pct',0):+.1f}% "
                        f"[{h.get('custom_matches',[])[0]['name'] if h.get('custom_matches') else '?'}]"
                    )
                try:
                    send_telegram("\n".join(lines))
                except Exception as e:
                    logger.warning("[screener_custom] startup_scan telegram: %s", e)

            logger.info("[screener_custom] startup_scan: %d tickere cu pattern custom", len(hits))

        except Exception as e:
            logger.error("[screener_custom] startup_scan eroare: %s", e, exc_info=True)

    t = threading.Thread(target=_do_scan, daemon=True, name="custom-startup-scan")
    t.start()
    logger.info("[screener_custom] Startup scan programat (delay=%ds)", delay_seconds)
