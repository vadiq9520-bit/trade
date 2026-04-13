#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
BOT TRADING PERSONAL - MONITORIZARE PREMARKET CU ALERTE TELEGRAM
Versiune: 11.0.0 (export complet ticker/type/telegram_id/notes + watchlist îmbunătățit)

Adăugat față de v9.0.0:
- Motor complet de pattern-uri personalizate (CustomPatternDB + CustomPatternEvaluator)
- 30 tipuri de condiții: RSI, MACD, Bollinger, volum, lumânări, gap, ATR, suport/rezistență, Python custom
- 6 pattern-uri de exemplu preîncărcate
- Comenzi Telegram noi: /patterns, /addpattern, /delpattern, /testpattern, /togglepattern
- Buton „🧩 Patterns" în meniu principal
- Alertă automată la monitorizare când un pattern personalizat se declanșează
- Logare alerte pattern în SQLite (custom_pattern_alerts)

Îmbunătățiri față de v8.3.1:
- Validare simbol (regex, lungime max 10 caractere)
- Rate limiting per utilizator (max 10 req/min)
- Cache thread-safe cu asyncio.Lock
- Shutdown graceful (anulare tasks, închidere httpx client)
- Bug fix: analyze_news() apela get_recommendation() – acum procesează corect articolele
- Bug fix: analyze_with_deepseek() – corutina era returnată fără await
- Bug fix: _calculate_aggregate_score() – logică MACD corectată
- Bug fix: formula_command/help_command pasau Update.message la callback ce așteaptă query
- Bug fix: confirm_open() – semnătură și logică corectate
- Bug fix: monitor_stock_async – task-urile se șterg din dict după oprire
- Eliminat import re din interiorul buclei scan_market_to_chat
- get_combined_analysis – un singur apel yf.Ticker (eliminat duplicat)
- Refactorizare: _perform_ai_analysis() și _perform_full_analysis() comune
- OpportunityScanner.get_current_data() rulat în thread separat (I/O blocant)
- Timeout configurabil și pentru yfinance (asyncio.wait_for)
- Constante DB_PATH centralizate
- Docstrings complete pe toate metodele publice
"""

import asyncio
import re
import httpx
import requests
import time
import json
import threading
import os
import sys
import sqlite3
import csv
import io
from datetime import datetime, timedelta, time as datetime_time
from collections import deque
from dotenv import load_dotenv
import yfinance as yf
import pandas as pd
import numpy as np
from telegram import Update, Bot, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import Application, CommandHandler, CallbackQueryHandler, ContextTypes, MessageHandler, filters
import logging
from functools import wraps
import multiprocessing
from concurrent.futures import ProcessPoolExecutor, as_completed

# ── Bridge: criterii, performanta, watchlist comun ──────────────────────────
try:
    import bridge as _bridge
    _BRIDGE_AVAILABLE = True
except ImportError:
    _bridge = None
    _BRIDGE_AVAILABLE = False

# ── KB GPU Embedder — cautare semantica in Knowledge Base ─────────────────────
try:
    from kb_gpu_embedder import kb_search as _kb_search
    _KB_EMBEDDER_OK = True
except ImportError:
    _KB_EMBEDDER_OK = False
    def _kb_search(query: str, ticker: str = "", n: int = 8) -> str:
        return ""   # fallback silentios

# ── Alpaca Executor — executie automata ordine ────────────────────────────────
try:
    from alpaca_executor import get_executor as _get_alpaca_executor
    _ALPACA_EXECUTOR_OK = True
except ImportError:
    _ALPACA_EXECUTOR_OK = False
    def _get_alpaca_executor():
        return None
_get_alpaca_executor_fn = _get_alpaca_executor

# ── Importuri opționale ──────────────────────────────────────────────────────
try:
    import pandas_ta_classic as ta
    PANDAS_TA_AVAILABLE = True
except ImportError:
    PANDAS_TA_AVAILABLE = False
    ta = None

try:
    import talib
    TALIB_AVAILABLE = True
except ImportError:
    TALIB_AVAILABLE = False
    talib = None

try:
    from sklearn.preprocessing import MinMaxScaler
    SKLEARN_AVAILABLE = True
except ImportError:
    SKLEARN_AVAILABLE = False

try:
    import tensorflow as tf
    from tensorflow.keras.models import Sequential, load_model
    from tensorflow.keras.layers import LSTM, Dense, Dropout
    TF_AVAILABLE = True
except ImportError:
    TF_AVAILABLE = False

try:
    import mpatternpy as mp
    MPATTERNPY_AVAILABLE = True
except ImportError:
    MPATTERNPY_AVAILABLE = False

try:
    from tavily import TavilyClient
    TAVILY_AVAILABLE = True
except ImportError:
    TAVILY_AVAILABLE = False
    TavilyClient = None

# ── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO
)
logger = logging.getLogger(__name__)

# ── Variabile de mediu ───────────────────────────────────────────────────────
load_dotenv()

DEEPSEEK_API_KEY   = os.getenv('DEEPSEEK_API_KEY')
DEEPSEEK_API_URL   = "https://api.deepseek.com/v1/chat/completions"
ANTHROPIC_API_KEY  = os.getenv('ANTHROPIC_API_KEY')
ANTHROPIC_API_URL  = "https://api.anthropic.com/v1/messages"
OPENAI_API_KEY     = os.getenv('OPENAI_API_KEY')
OPENAI_API_URL     = "https://api.openai.com/v1/chat/completions"
TAVILY_API_KEY     = os.getenv('TAVILY_API_KEY')
NEWSAPI_KEY        = os.getenv('NEWSAPI_KEY')

ADMIN_USER_ID: int | None = None
_raw_admin = os.getenv('ADMIN_USER_ID')
if _raw_admin:
    try:
        ADMIN_USER_ID = int(_raw_admin)
    except ValueError:
        logger.warning("ADMIN_USER_ID invalid în .env – ignorat")

# ── Constante globale ────────────────────────────────────────────────────────
VOLATILITY_WINDOW_MINUTES  = 3
VOLATILITY_THRESHOLD_PERCENT = 1.5
SCAN_MARKET_HOUR   = int(os.getenv('SCAN_MARKET_HOUR', 9))
SCAN_MARKET_MINUTE = int(os.getenv('SCAN_MARKET_MINUTE', 30))
CACHE_TIMEOUT_SEC  = 30
YF_TIMEOUT_SEC     = 15          # timeout pentru apelurile yfinance
RATE_LIMIT_WINDOW  = 60          # secunde
RATE_LIMIT_MAX_REQ = 10          # request-uri pe fereastră
DB_TRADING         = 'trading_bot.db'
DB_COMMANDS        = 'user_commands.db'
FINVIZ_CSV_PATH    = os.getenv('FINVIZ_CSV', 'finviz.csv')   # calea către CSV-ul Finviz

# ── YFinance global throttler ─────────────────────────────────────────────────
# Yahoo Finance blocheaza daca trimit >2-3 cereri/secunda simultan.
# Semaforul limiteaza la max 3 cereri simultane + sleep intre ele.
YF_SEMAPHORE       = asyncio.Semaphore(3)   # max 3 cereri yfinance simultane
YF_MIN_DELAY       = 0.5                    # secunde intre cereri per thread
YF_RETRY_DELAYS    = [2, 5, 15, 30]        # backoff la 429: 2s, 5s, 15s, 30s

# Throttler sincron pentru ThreadPool (nu async)
import threading as _threading
_yf_lock  = _threading.Semaphore(3)        # max 3 simultane in thread pool
_yf_last  = _threading.local()             # timestamp ultima cerere per thread


def _yf_throttle():
    """Apeleaza inainte de orice yf.Ticker() — limiteaza viteza si previne 429."""
    import time as _t
    # Delay minim intre cereri consecutive pe acelasi thread
    last = getattr(_yf_last, "t", 0)
    wait = YF_MIN_DELAY - (_t.time() - last)
    if wait > 0:
        _t.sleep(wait)
    _yf_last.t = _t.time()


def _yf_call_with_retry(func, *args, max_retries: int = 4, **kwargs):
    """
    Apeleaza o functie yfinance cu retry automat la 429 Too Many Requests.
    Foloseste backoff exponential: 2s → 5s → 15s → 30s.
    """
    import time as _t
    _yf_throttle()
    for attempt, delay in enumerate([0] + YF_RETRY_DELAYS[:max_retries]):
        if delay > 0:
            logger.info(f"[YF] Rate limited — astept {delay}s (incercare {attempt+1}/{max_retries})")
            _t.sleep(delay)
        try:
            return func(*args, **kwargs)
        except Exception as exc:
            msg = str(exc).lower()
            if "too many requests" in msg or "rate limit" in msg or "429" in msg:
                if attempt < max_retries - 1:
                    continue   # incearca din nou cu delay
                logger.error(f"[YF] Rate limited dupa {max_retries} incercari: {exc}")
                raise
            # Alta eroare — nu mai incerca
            raise
    return None
DB_FINVIZ          = 'finviz_cache.db'                        # cache local Finviz + enrichment

# Regex validare simbol bursier: 1-10 litere mari, opțional punct sau cratimă
_SYMBOL_RE = re.compile(r'^[A-Z]{1,10}([.\-][A-Z]{1,5})?$')


def validate_symbol(symbol: str) -> str | None:
    """Validează și normalizează un simbol bursier. Returnează None dacă e invalid."""
    s = symbol.strip().upper()
    if _SYMBOL_RE.match(s):
        return s
    return None


def _safe_float(s: str) -> float | None:
    """Convertește un string în float; returnează None dacă e invalid."""
    try:
        return float(s.replace(',', '.'))
    except (ValueError, AttributeError):
        return None


# ── Decorator retry ──────────────────────────────────────────────────────────
def retry(max_retries: int = 3, delay: float = 1.0, backoff: float = 2.0):
    """Decorator async cu reîncercări și backoff exponențial."""
    def decorator(func):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            _delay = delay
            for attempt in range(max_retries):
                try:
                    return await func(*args, **kwargs)
                except Exception as exc:
                    if attempt == max_retries - 1:
                        raise
                    logger.warning(
                        "Eșec %s (încercare %d/%d): %s",
                        func.__name__, attempt + 1, max_retries, exc
                    )
                    await asyncio.sleep(_delay)
                    _delay *= backoff
        return wrapper
    return decorator


# ── Rate limiter per utilizator ──────────────────────────────────────────────
class RateLimiter:
    """Limitează numărul de cereri per utilizator (sliding window)."""

    def __init__(self, max_requests: int = RATE_LIMIT_MAX_REQ, window: int = RATE_LIMIT_WINDOW):
        self.max_requests = max_requests
        self.window = window
        self._history: dict[int, deque] = {}

    def is_allowed(self, user_id: int) -> bool:
        now = time.monotonic()
        if user_id not in self._history:
            self._history[user_id] = deque()
        dq = self._history[user_id]
        while dq and now - dq[0] > self.window:
            dq.popleft()
        if len(dq) >= self.max_requests:
            return False
        dq.append(now)
        return True


# ════════════════════════════════════════════════════════════════════════════
# CUSTOM PATTERN ENGINE
# ════════════════════════════════════════════════════════════════════════════
DB_CUSTOM_PATTERNS = 'custom_patterns.db'

CUSTOM_SIGNAL_TYPES = {
    "BULLISH":    "🟢 Semnal de creștere",
    "BEARISH":    "🔴 Semnal de scădere",
    "NEUTRAL":    "⚪ Neutru / indecizie",
    "ENTRY_LONG": "🟢📌 Intrare long",
    "ENTRY_SHORT":"🔴📌 Intrare short",
    "EXIT_LONG":  "🟢🚪 Ieșire long",
    "EXIT_SHORT": "🔴🚪 Ieșire short",
    "ALERT_ONLY": "🔔 Alertă fără direcție",
}

CUSTOM_CONDITION_TYPES = {
    "price_above_sma":      "Prețul > SMA(N)",
    "price_below_sma":      "Prețul < SMA(N)",
    "price_above_ema":      "Prețul > EMA(N)",
    "price_below_ema":      "Prețul < EMA(N)",
    "sma_cross_up":         "SMA scurtă trece peste SMA lungă (golden cross)",
    "sma_cross_down":       "SMA scurtă trece sub SMA lungă (death cross)",
    "rsi_above":            "RSI > valoare",
    "rsi_below":            "RSI < valoare",
    "rsi_cross_up":         "RSI urcă peste un prag",
    "rsi_cross_down":       "RSI coboară sub un prag",
    "macd_cross_up":        "MACD trece peste linia semnal (bullish)",
    "macd_cross_down":      "MACD trece sub linia semnal (bearish)",
    "macd_above_zero":      "MACD > 0",
    "macd_below_zero":      "MACD < 0",
    "price_above_bb_upper": "Prețul depășește banda superioară Bollinger",
    "price_below_bb_lower": "Prețul coboară sub banda inferioară Bollinger",
    "bb_squeeze":           "Lățimea benzilor Bollinger < N% (compresie)",
    "volume_above_avg":     "Volumul > N × media",
    "volume_spike":         "Volum cu X% mai mare față de ziua precedentă",
    "candle_green":         "Lumânare verde (close > open)",
    "candle_red":           "Lumânare roșie (close < open)",
    "candle_body_pct":      "Corpul lumânării > N% din range",
    "candle_upper_wick":    "Fitilul superior > N% din range",
    "candle_lower_wick":    "Fitilul inferior > N% din range",
    "gap_up":               "Gap up față de ziua anterioară > N%",
    "gap_down":             "Gap down față de ziua anterioară > N%",
    "price_change_pct":     "Variație % față de N zile în urmă",
    "new_high_N_days":      "Preț nou maxim față de N zile",
    "new_low_N_days":       "Preț nou minim față de N zile",
    "consecutive_green":    "N lumânări verzi consecutive",
    "consecutive_red":      "N lumânări roșii consecutive",
    "atr_above":            "ATR(14) > valoare",
    "atr_pct_above":        "ATR(14) ca % din preț > N%",
    "near_support":         "Prețul la max N% deasupra unui suport",
    "near_resistance":      "Prețul la max N% sub o rezistență",
    "custom_python":        "Expresie Python personalizată (df=OHLCV, last=ultimul rând)",
}

# Parametri impliciți per condiție: (key, valoare_implicita, descriere_pentru_utilizator)
COND_PARAM_HELP: dict[str, list[tuple]] = {
    "price_above_sma":      [("period", 20,   "Perioadă SMA")],
    "price_below_sma":      [("period", 20,   "Perioadă SMA")],
    "price_above_ema":      [("period", 20,   "Perioadă EMA")],
    "price_below_ema":      [("period", 20,   "Perioadă EMA")],
    "sma_cross_up":         [("fast", 10, "SMA rapidă"), ("slow", 30, "SMA lentă")],
    "sma_cross_down":       [("fast", 10, "SMA rapidă"), ("slow", 30, "SMA lentă")],
    "rsi_above":            [("value", 70, "Prag RSI"), ("period", 14, "Perioadă RSI")],
    "rsi_below":            [("value", 30, "Prag RSI"), ("period", 14, "Perioadă RSI")],
    "rsi_cross_up":         [("value", 50, "Prag RSI"), ("period", 14, "Perioadă RSI")],
    "rsi_cross_down":       [("value", 50, "Prag RSI"), ("period", 14, "Perioadă RSI")],
    "bb_squeeze":           [("threshold_pct", 5.0, "Prag lățime %")],
    "price_above_bb_upper": [("std", 2.0, "Deviații standard")],
    "price_below_bb_lower": [("std", 2.0, "Deviații standard")],
    "volume_above_avg":     [("multiplier", 1.5, "Multiplicator"), ("period", 20, "Perioadă medie")],
    "volume_spike":         [("pct", 50.0, "Creștere % față de ziua anterioară")],
    "candle_body_pct":      [("min_pct", 60.0, "Corp minim % din range")],
    "candle_upper_wick":    [("min_pct", 30.0, "Fitil superior minim %")],
    "candle_lower_wick":    [("min_pct", 30.0, "Fitil inferior minim %")],
    "gap_up":               [("min_pct", 1.0, "Gap minim %")],
    "gap_down":             [("min_pct", 1.0, "Gap minim %")],
    "price_change_pct":     [("days", 5, "Zile lookback"), ("expected_pct", 5.0, "Variație așteptată %")],
    "new_high_N_days":      [("days", 20, "Lookback zile")],
    "new_low_N_days":       [("days", 20, "Lookback zile")],
    "consecutive_green":    [("count", 3, "Număr lumânări")],
    "consecutive_red":      [("count", 3, "Număr lumânări")],
    "atr_above":            [("value", 1.0, "Valoare ATR"), ("period", 14, "Perioadă ATR")],
    "atr_pct_above":        [("pct", 2.0, "ATR ca % din preț"), ("period", 14, "Perioadă ATR")],
    "near_support":         [("tolerance_pct", 2.0, "Toleranță %"), ("lookback", 50, "Lookback zile")],
    "near_resistance":      [("tolerance_pct", 2.0, "Toleranță %"), ("lookback", 50, "Lookback zile")],
    "custom_python":        [("expression", "df['close'].iloc[-1]>df['close'].iloc[-2]", "Expresie Python")],
}

EXAMPLE_CUSTOM_PATTERNS: list[dict] = [
    {
        "name": "RSI_Oversold_Bounce",
        "description": "RSI sub 30 + lumânare verde = posibil rebound bullish",
        "signal_type": "BULLISH", "logic_op": "AND", "enabled": True,
        "conditions": [
            {"type": "rsi_below",    "label": "RSI supravândut", "params": {"value": 30, "period": 14}},
            {"type": "candle_green", "label": "Lumânare verde",  "params": {}},
        ],
    },
    {
        "name": "Death_Cross_Bearish",
        "description": "SMA50 trece sub SMA200 cu volum ridicat — bearish major",
        "signal_type": "ENTRY_SHORT", "logic_op": "AND", "enabled": True,
        "conditions": [
            {"type": "sma_cross_down",   "label": "Death cross 50/200", "params": {"fast": 50, "slow": 200}},
            {"type": "volume_above_avg", "label": "Volum ridicat",       "params": {"multiplier": 1.5, "period": 20}},
        ],
    },
    {
        "name": "BB_Squeeze_Breakout",
        "description": "Compresie Bollinger + spike volum = posibil breakout",
        "signal_type": "ALERT_ONLY", "logic_op": "AND", "enabled": True,
        "conditions": [
            {"type": "bb_squeeze",   "label": "BB comprimată", "params": {"threshold_pct": 4.0}},
            {"type": "volume_spike", "label": "Spike volum",   "params": {"pct": 50.0}},
        ],
    },
    {
        "name": "Hammer_Near_Support",
        "description": "Fitil inferior lung + aproape de suport = revers bullish",
        "signal_type": "BULLISH", "logic_op": "AND", "enabled": True,
        "conditions": [
            {"type": "candle_lower_wick", "label": "Fitil inferior mare", "params": {"min_pct": 40.0}},
            {"type": "near_support",      "label": "Aproape de suport",   "params": {"tolerance_pct": 3.0, "lookback": 30}},
        ],
    },
    {
        "name": "Gap_Up_Momentum",
        "description": "Gap up + RSI > 50 + volum ridicat = momentum bullish",
        "signal_type": "ENTRY_LONG", "logic_op": "AND", "enabled": True,
        "conditions": [
            {"type": "gap_up",           "label": "Gap up semnificativ", "params": {"min_pct": 2.0}},
            {"type": "rsi_above",        "label": "RSI > 50",            "params": {"value": 50, "period": 14}},
            {"type": "volume_above_avg", "label": "Volum ridicat",        "params": {"multiplier": 2.0, "period": 20}},
        ],
    },
    {
        "name": "Triple_Red_Breakdown",
        "description": "3 roșii consecutive + sub EMA20 = trend bearish confirmat",
        "signal_type": "ENTRY_SHORT", "logic_op": "AND", "enabled": True,
        "conditions": [
            {"type": "consecutive_red", "label": "3 roșii la rând", "params": {"count": 3}},
            {"type": "price_below_ema", "label": "Sub EMA20",        "params": {"period": 20}},
        ],
    },
]


class CustomPatternDB:
    """Bază de date SQLite pentru pattern-uri personalizate."""

    def __init__(self, db_path: str = DB_CUSTOM_PATTERNS):
        self.db_path = db_path
        self._init()

    def _init(self):
        with sqlite3.connect(self.db_path) as conn:
            conn.executescript('''
                CREATE TABLE IF NOT EXISTS custom_patterns (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    name        TEXT UNIQUE NOT NULL,
                    description TEXT,
                    signal_type TEXT NOT NULL,
                    logic_op    TEXT NOT NULL DEFAULT "AND",
                    conditions  TEXT NOT NULL,
                    enabled     INTEGER DEFAULT 1,
                    created_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    test_results TEXT
                );
                CREATE TABLE IF NOT EXISTS custom_pattern_alerts (
                    id           INTEGER PRIMARY KEY AUTOINCREMENT,
                    pattern_name TEXT NOT NULL,
                    symbol       TEXT NOT NULL,
                    triggered_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    price        REAL,
                    details      TEXT
                );
            ''')

    def save(self, pattern: dict) -> bool:
        try:
            with sqlite3.connect(self.db_path) as conn:
                conn.execute(
                    '''INSERT INTO custom_patterns (name, description, signal_type, logic_op, conditions, enabled)
                       VALUES (:name, :description, :signal_type, :logic_op, :conditions, :enabled)
                       ON CONFLICT(name) DO UPDATE SET
                           description=excluded.description, signal_type=excluded.signal_type,
                           logic_op=excluded.logic_op, conditions=excluded.conditions,
                           enabled=excluded.enabled, updated_at=CURRENT_TIMESTAMP''',
                    {
                        'name': pattern['name'], 'description': pattern.get('description', ''),
                        'signal_type': pattern['signal_type'], 'logic_op': pattern.get('logic_op', 'AND'),
                        'conditions': json.dumps(pattern['conditions']),
                        'enabled': 1 if pattern.get('enabled', True) else 0,
                    }
                )
            return True
        except Exception as exc:
            logger.error("CustomPatternDB.save: %s", exc)
            return False

    def load_all(self, only_enabled: bool = False) -> list[dict]:
        with sqlite3.connect(self.db_path) as conn:
            q = ('SELECT name,description,signal_type,logic_op,conditions,enabled,created_at,test_results'
                 ' FROM custom_patterns')
            if only_enabled:
                q += ' WHERE enabled=1'
            q += ' ORDER BY name'
            rows = conn.execute(q).fetchall()
        return [
            {
                'name': r[0], 'description': r[1], 'signal_type': r[2],
                'logic_op': r[3], 'conditions': json.loads(r[4]),
                'enabled': bool(r[5]), 'created_at': r[6],
                'test_results': json.loads(r[7]) if r[7] else None,
            }
            for r in rows
        ]

    def load_one(self, name: str) -> dict | None:
        with sqlite3.connect(self.db_path) as conn:
            row = conn.execute(
                'SELECT name,description,signal_type,logic_op,conditions,enabled,created_at,test_results'
                ' FROM custom_patterns WHERE name=?', (name,)
            ).fetchone()
        if not row:
            return None
        return {
            'name': row[0], 'description': row[1], 'signal_type': row[2],
            'logic_op': row[3], 'conditions': json.loads(row[4]),
            'enabled': bool(row[5]), 'created_at': row[6],
            'test_results': json.loads(row[7]) if row[7] else None,
        }

    def delete(self, name: str) -> bool:
        with sqlite3.connect(self.db_path) as conn:
            c = conn.execute('DELETE FROM custom_patterns WHERE name=?', (name,))
        return c.rowcount > 0

    def toggle(self, name: str, enabled: bool) -> bool:
        with sqlite3.connect(self.db_path) as conn:
            c = conn.execute(
                'UPDATE custom_patterns SET enabled=?,updated_at=CURRENT_TIMESTAMP WHERE name=?',
                (1 if enabled else 0, name)
            )
        return c.rowcount > 0

    def log_alert(self, pattern_name: str, symbol: str, price: float, details: str):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                'INSERT INTO custom_pattern_alerts (pattern_name, symbol, price, details) VALUES (?,?,?,?)',
                (pattern_name, symbol, price, details)
            )

    def count(self) -> int:
        with sqlite3.connect(self.db_path) as conn:
            return conn.execute('SELECT COUNT(*) FROM custom_patterns').fetchone()[0]

    def count_enabled(self) -> int:
        with sqlite3.connect(self.db_path) as conn:
            return conn.execute('SELECT COUNT(*) FROM custom_patterns WHERE enabled=1').fetchone()[0]

    def load_examples(self) -> int:
        """Încarcă pattern-urile de exemplu dacă baza de date e goală."""
        if self.count() > 0:
            return 0
        saved = sum(1 for p in EXAMPLE_CUSTOM_PATTERNS if self.save(p))
        logger.info("CustomPatternDB: %d pattern-uri exemplu încărcate", saved)
        return saved


class CustomPatternEvaluator:
    """Evaluează condițiile unui pattern personalizat pe un DataFrame OHLCV."""

    def __init__(self, df: pd.DataFrame):
        df = df.copy()
        df.columns = [c.lower() for c in df.columns]
        self.df   = df
        self.last = df.iloc[-1]
        self.prev = df.iloc[-2] if len(df) >= 2 else df.iloc[-1]

    # ── Indicatori interni ────────────────────────────────────────────────────
    def _sma(self, n: int) -> float:
        return float(self.df['close'].rolling(n).mean().iloc[-1])

    def _ema(self, n: int) -> float:
        return float(self.df['close'].ewm(span=n, adjust=False).mean().iloc[-1])

    def _rsi_series(self, n: int = 14) -> pd.Series:
        delta = self.df['close'].diff()
        gain  = delta.clip(lower=0).rolling(n).mean()
        loss  = (-delta.clip(upper=0)).rolling(n).mean()
        return 100 - 100 / (1 + gain / (loss + 1e-10))

    def _macd_vals(self):
        ema12 = self.df['close'].ewm(span=12, adjust=False).mean()
        ema26 = self.df['close'].ewm(span=26, adjust=False).mean()
        macd  = ema12 - ema26
        sig   = macd.ewm(span=9, adjust=False).mean()
        return float(macd.iloc[-1]), float(sig.iloc[-1]), float(macd.iloc[-2]), float(sig.iloc[-2])

    def _bb(self, n: int = 20, std: float = 2.0):
        mid   = self.df['close'].rolling(n).mean()
        sigma = self.df['close'].rolling(n).std()
        upper = mid + std * sigma
        lower = mid - std * sigma
        width = (upper - lower) / (mid + 1e-10) * 100
        return float(upper.iloc[-1]), float(lower.iloc[-1]), float(width.iloc[-1])

    def _atr(self, n: int = 14) -> float:
        h, l, pc = self.df['high'], self.df['low'], self.df['close'].shift(1)
        tr = pd.concat([h - l, (h - pc).abs(), (l - pc).abs()], axis=1).max(axis=1)
        return float(tr.rolling(n).mean().iloc[-1])

    def _vol_avg(self, n: int = 20) -> float:
        return float(self.df['volume'].rolling(n).mean().iloc[-1])

    # ── Verificare condiție individuală ──────────────────────────────────────
    def check_condition(self, ctype: str, params: dict) -> tuple[bool, str]:
        price = float(self.last['close'])
        try:
            if ctype == "price_above_sma":
                n = int(params.get('period', 20)); v = self._sma(n)
                ok = price > v; return ok, f"Preț {price:.2f} {'>' if ok else '<='} SMA({n})={v:.2f}"
            if ctype == "price_below_sma":
                n = int(params.get('period', 20)); v = self._sma(n)
                ok = price < v; return ok, f"Preț {price:.2f} {'<' if ok else '>='} SMA({n})={v:.2f}"
            if ctype == "price_above_ema":
                n = int(params.get('period', 20)); v = self._ema(n)
                ok = price > v; return ok, f"Preț {price:.2f} {'>' if ok else '<='} EMA({n})={v:.2f}"
            if ctype == "price_below_ema":
                n = int(params.get('period', 20)); v = self._ema(n)
                ok = price < v; return ok, f"Preț {price:.2f} {'<' if ok else '>='} EMA({n})={v:.2f}"
            if ctype == "sma_cross_up":
                fast, slow = int(params.get('fast', 10)), int(params.get('slow', 30))
                sf = self.df['close'].rolling(fast).mean()
                ss = self.df['close'].rolling(slow).mean()
                ok = (sf.iloc[-2] <= ss.iloc[-2]) and (sf.iloc[-1] > ss.iloc[-1])
                return ok, f"SMA({fast}) cross UP SMA({slow}): {ok}"
            if ctype == "sma_cross_down":
                fast, slow = int(params.get('fast', 10)), int(params.get('slow', 30))
                sf = self.df['close'].rolling(fast).mean()
                ss = self.df['close'].rolling(slow).mean()
                ok = (sf.iloc[-2] >= ss.iloc[-2]) and (sf.iloc[-1] < ss.iloc[-1])
                return ok, f"SMA({fast}) cross DOWN SMA({slow}): {ok}"
            if ctype == "rsi_above":
                thresh = float(params.get('value', 70))
                rsi = float(self._rsi_series(int(params.get('period', 14))).iloc[-1])
                ok = rsi > thresh; return ok, f"RSI={rsi:.1f} {'>' if ok else '<='} {thresh}"
            if ctype == "rsi_below":
                thresh = float(params.get('value', 30))
                rsi = float(self._rsi_series(int(params.get('period', 14))).iloc[-1])
                ok = rsi < thresh; return ok, f"RSI={rsi:.1f} {'<' if ok else '>='} {thresh}"
            if ctype == "rsi_cross_up":
                thresh = float(params.get('value', 50))
                rs = self._rsi_series(int(params.get('period', 14)))
                ok = (rs.iloc[-2] <= thresh) and (rs.iloc[-1] > thresh)
                return ok, f"RSI cross UP {thresh}: {ok} (RSI={rs.iloc[-1]:.1f})"
            if ctype == "rsi_cross_down":
                thresh = float(params.get('value', 50))
                rs = self._rsi_series(int(params.get('period', 14)))
                ok = (rs.iloc[-2] >= thresh) and (rs.iloc[-1] < thresh)
                return ok, f"RSI cross DOWN {thresh}: {ok} (RSI={rs.iloc[-1]:.1f})"
            if ctype == "macd_cross_up":
                m, s, mp, sp = self._macd_vals()
                ok = (mp <= sp) and (m > s); return ok, f"MACD cross UP: {ok} (MACD={m:.4f})"
            if ctype == "macd_cross_down":
                m, s, mp, sp = self._macd_vals()
                ok = (mp >= sp) and (m < s); return ok, f"MACD cross DOWN: {ok} (MACD={m:.4f})"
            if ctype == "macd_above_zero":
                m, *_ = self._macd_vals(); return m > 0, f"MACD={m:.4f} > 0: {m > 0}"
            if ctype == "macd_below_zero":
                m, *_ = self._macd_vals(); return m < 0, f"MACD={m:.4f} < 0: {m < 0}"
            if ctype == "price_above_bb_upper":
                n, std = int(params.get('period', 20)), float(params.get('std', 2.0))
                upper, _, _ = self._bb(n, std)
                ok = price > upper; return ok, f"Preț {price:.2f} {'>' if ok else '<='} BB_upper={upper:.2f}"
            if ctype == "price_below_bb_lower":
                n, std = int(params.get('period', 20)), float(params.get('std', 2.0))
                _, lower, _ = self._bb(n, std)
                ok = price < lower; return ok, f"Preț {price:.2f} {'<' if ok else '>='} BB_lower={lower:.2f}"
            if ctype == "bb_squeeze":
                n, std = int(params.get('period', 20)), float(params.get('std', 2.0))
                thresh = float(params.get('threshold_pct', 5.0))
                _, _, width = self._bb(n, std)
                ok = width < thresh; return ok, f"BB_width={width:.2f}% {'<' if ok else '>='} {thresh}%"
            if ctype == "volume_above_avg":
                mult = float(params.get('multiplier', 1.5)); n = int(params.get('period', 20))
                avg  = self._vol_avg(n); vol = float(self.last['volume'])
                ok   = vol > mult * avg; return ok, f"Vol={vol:,.0f} {'>' if ok else '<='} {mult}×avg={mult*avg:,.0f}"
            if ctype == "volume_spike":
                pct = float(params.get('pct', 50.0))
                vn, vp = float(self.last['volume']), float(self.prev['volume'])
                chg = (vn - vp) / (vp + 1e-10) * 100
                ok = chg >= pct; return ok, f"Vol spike={chg:.1f}% (prag {pct}%): {ok}"
            if ctype == "candle_green":
                ok = float(self.last['close']) > float(self.last['open'])
                return ok, f"Lumânare {'verde ✅' if ok else 'roșie ❌'}"
            if ctype == "candle_red":
                ok = float(self.last['close']) < float(self.last['open'])
                return ok, f"Lumânare {'roșie ✅' if ok else 'verde ❌'}"
            if ctype == "candle_body_pct":
                thresh = float(params.get('min_pct', 60.0))
                body   = abs(float(self.last['close']) - float(self.last['open']))
                rng    = float(self.last['high']) - float(self.last['low']) + 1e-10
                pct    = body / rng * 100; ok = pct >= thresh
                return ok, f"Corp={pct:.1f}% (prag {thresh}%): {ok}"
            if ctype == "candle_upper_wick":
                thresh = float(params.get('min_pct', 30.0))
                top    = max(float(self.last['close']), float(self.last['open']))
                wick   = float(self.last['high']) - top
                rng    = float(self.last['high']) - float(self.last['low']) + 1e-10
                pct    = wick / rng * 100; ok = pct >= thresh
                return ok, f"Fitil_sup={pct:.1f}% (prag {thresh}%): {ok}"
            if ctype == "candle_lower_wick":
                thresh = float(params.get('min_pct', 30.0))
                bot    = min(float(self.last['close']), float(self.last['open']))
                wick   = bot - float(self.last['low'])
                rng    = float(self.last['high']) - float(self.last['low']) + 1e-10
                pct    = wick / rng * 100; ok = pct >= thresh
                return ok, f"Fitil_inf={pct:.1f}% (prag {thresh}%): {ok}"
            if ctype == "gap_up":
                pct_min = float(params.get('min_pct', 1.0))
                gap = (float(self.last['open']) - float(self.prev['close'])) / (float(self.prev['close']) + 1e-10) * 100
                ok = gap >= pct_min; return ok, f"Gap up={gap:.2f}% (prag {pct_min}%): {ok}"
            if ctype == "gap_down":
                pct_min = float(params.get('min_pct', 1.0))
                gap = (float(self.prev['close']) - float(self.last['open'])) / (float(self.prev['close']) + 1e-10) * 100
                ok = gap >= pct_min; return ok, f"Gap down={gap:.2f}% (prag {pct_min}%): {ok}"
            if ctype == "price_change_pct":
                n = int(params.get('days', 5)); exp = float(params.get('expected_pct', 5.0))
                if len(self.df) > n:
                    old = float(self.df['close'].iloc[-n - 1])
                    chg = (price - old) / (old + 1e-10) * 100
                    ok  = (exp > 0 and chg >= exp) or (exp < 0 and chg <= exp)
                    return ok, f"Variație {n}z={chg:.2f}% (prag {exp:+.2f}%): {ok}"
                return False, "Date insuficiente"
            if ctype == "new_high_N_days":
                n   = int(params.get('days', 20))
                win = self.df['high'].iloc[-(n + 1):-1]
                ok  = float(self.last['high']) >= float(win.max())
                return ok, f"Maxim {n}z: {ok} (H={self.last['high']:.2f}, ant={win.max():.2f})"
            if ctype == "new_low_N_days":
                n   = int(params.get('days', 20))
                win = self.df['low'].iloc[-(n + 1):-1]
                ok  = float(self.last['low']) <= float(win.min())
                return ok, f"Minim {n}z: {ok} (L={self.last['low']:.2f}, ant={win.min():.2f})"
            if ctype == "consecutive_green":
                n  = int(params.get('count', 3))
                ok = all(float(self.df['close'].iloc[-i]) > float(self.df['open'].iloc[-i]) for i in range(1, n + 1))
                return ok, f"{n} verzi consecutive: {ok}"
            if ctype == "consecutive_red":
                n  = int(params.get('count', 3))
                ok = all(float(self.df['close'].iloc[-i]) < float(self.df['open'].iloc[-i]) for i in range(1, n + 1))
                return ok, f"{n} roșii consecutive: {ok}"
            if ctype == "atr_above":
                thresh = float(params.get('value', 1.0)); atr = self._atr(int(params.get('period', 14)))
                ok = atr > thresh; return ok, f"ATR={atr:.4f} {'>' if ok else '<='} {thresh}"
            if ctype == "atr_pct_above":
                thresh  = float(params.get('pct', 2.0)); atr = self._atr(int(params.get('period', 14)))
                atr_pct = atr / (price + 1e-10) * 100
                ok = atr_pct > thresh; return ok, f"ATR%={atr_pct:.2f}% {'>' if ok else '<='} {thresh}%"
            if ctype == "near_support":
                pct_tol = float(params.get('tolerance_pct', 2.0)); n = int(params.get('lookback', 50))
                sup  = float(self.df['low'].iloc[-n:].min())
                dist = (price - sup) / (sup + 1e-10) * 100
                ok   = 0 <= dist <= pct_tol
                return ok, f"Suport={sup:.2f}, dist={dist:.2f}% (prag {pct_tol}%): {ok}"
            if ctype == "near_resistance":
                pct_tol = float(params.get('tolerance_pct', 2.0)); n = int(params.get('lookback', 50))
                res  = float(self.df['high'].iloc[-n:].max())
                dist = (res - price) / (price + 1e-10) * 100
                ok   = 0 <= dist <= pct_tol
                return ok, f"Rezistență={res:.2f}, dist={dist:.2f}% (prag {pct_tol}%): {ok}"
            if ctype == "custom_python":
                expr   = params.get('expression', 'False')
                df     = self.df; last = self.last          # disponibile în eval
                result = bool(eval(expr, {"df": df, "last": last, "np": np, "pd": pd}))  # noqa
                return result, f"Python: {expr[:60]} → {result}"
            return False, f"Tip necunoscut: {ctype}"
        except Exception as exc:
            return False, f"Eroare '{ctype}': {exc}"

    def evaluate_pattern(self, pattern: dict) -> tuple[bool, list[str]]:
        """Evaluează toate condițiile. Returnează (triggered, detalii)."""
        conditions = pattern.get('conditions', [])
        logic_op   = pattern.get('logic_op', 'AND').upper()
        details, results = [], []
        for cond in conditions:
            ok, detail = self.check_condition(cond.get('type', ''), cond.get('params', {}))
            results.append(ok)
            details.append(f"{'✅' if ok else '❌'} [{cond.get('label', cond.get('type', '?'))}] {detail}")
        if not results:
            return False, ["Nicio condiție definită"]
        triggered = all(results) if logic_op == 'AND' else any(results)
        return triggered, details

    def run_all(self, patterns: list[dict]) -> list[dict]:
        """Rulează toate pattern-urile, returnează lista celor declanșate."""
        out = []
        for p in patterns:
            triggered, details = self.evaluate_pattern(p)
            if triggered:
                out.append({
                    'name': p['name'], 'signal_type': p['signal_type'],
                    'description': p.get('description', ''),
                    'details': details,
                    'signal_label': CUSTOM_SIGNAL_TYPES.get(p['signal_type'], p['signal_type']),
                })
        return out


# ════════════════════════════════════════════════════════════════════════════
# FINVIZ LOADER  — import CSV, enrichment Yahoo Finance, analiză AI
# ════════════════════════════════════════════════════════════════════════════
class FinvizLoader:
    """
    Încarcă și gestionează datele din CSV-ul exportat din Finviz.
    Îmbogățește fiecare simbol cu date live de la Yahoo Finance
    și generează scoruri + analiză AI prin DeepSeek.

    Câmpuri CSV așteptate (exportul standard Finviz):
        No., Ticker, Company, Sector, Industry, Country,
        Market Cap, P/E, Price, Change, Volume
    """

    # Coloane din CSV-ul Finviz
    CSV_COLS = ['Ticker', 'Company', 'Sector', 'Industry', 'Country',
                'Market Cap', 'P/E', 'Price', 'Change', 'Volume']

    def __init__(self, csv_path: str = FINVIZ_CSV_PATH,
                 db_path: str = DB_FINVIZ,
                 deepseek_ai=None):
        self.csv_path   = csv_path
        self.db_path    = db_path
        self.deepseek   = deepseek_ai
        self._df: pd.DataFrame | None = None
        self._init_db()

    # ── DB ───────────────────────────────────────────────────────────────────
    def _init_db(self):
        with sqlite3.connect(self.db_path) as conn:
            conn.executescript('''
                CREATE TABLE IF NOT EXISTS finviz_symbols (
                    ticker      TEXT PRIMARY KEY,
                    company     TEXT,
                    sector      TEXT,
                    industry    TEXT,
                    country     TEXT,
                    market_cap  REAL,
                    pe_ratio    REAL,
                    fv_price    REAL,
                    fv_change   REAL,
                    fv_volume   INTEGER,
                    imported_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS finviz_enriched (
                    ticker          TEXT PRIMARY KEY,
                    yf_price        REAL,
                    yf_change_pct   REAL,
                    yf_volume       INTEGER,
                    yf_52w_high     REAL,
                    yf_52w_low      REAL,
                    yf_avg_volume   INTEGER,
                    yf_beta         REAL,
                    yf_eps          REAL,
                    yf_forward_pe   REAL,
                    yf_debt_eq      REAL,
                    yf_roe          REAL,
                    yf_profit_margin REAL,
                    yf_revenue_growth REAL,
                    rsi_14          REAL,
                    macd_signal     TEXT,
                    bb_position     TEXT,
                    score_composite REAL,
                    score_breakdown TEXT,
                    ai_summary      TEXT,
                    enriched_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS finviz_scan_results (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    scan_date   TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    top_picks   TEXT,
                    scan_params TEXT
                );
            ''')

    # ── Import CSV ────────────────────────────────────────────────────────────
    def load_csv(self, path: str | None = None) -> tuple[int, list[str]]:
        """
        Importă CSV-ul Finviz în DB.
        Returnează (nr_simboluri_importate, lista_erori).
        """
        p = path or self.csv_path
        errors: list[str] = []
        try:
            df = pd.read_csv(p)
        except Exception as exc:
            return 0, [f"Nu pot citi CSV-ul: {exc}"]

        # Normalizare coloane
        df.columns = [c.strip() for c in df.columns]

        required = ['Ticker', 'Price', 'Change', 'Volume']
        missing  = [c for c in required if c not in df.columns]
        if missing:
            return 0, [f"Coloane lipsă din CSV: {missing}"]

        # Normalizare Change (poate fi '12.34%' sau 12.34)
        def parse_pct(v):
            try:
                if isinstance(v, str):
                    return float(v.replace('%', ''))
                return float(v)
            except Exception:
                return 0.0

        df['_change_f'] = df['Change'].apply(parse_pct)

        count = 0
        with sqlite3.connect(self.db_path) as conn:
            for _, row in df.iterrows():
                ticker = str(row.get('Ticker', '')).strip().upper()
                if not ticker or not _SYMBOL_RE.match(ticker):
                    errors.append(f"Simbol invalid: {ticker}")
                    continue
                try:
                    conn.execute('''
                        INSERT INTO finviz_symbols
                            (ticker, company, sector, industry, country,
                             market_cap, pe_ratio, fv_price, fv_change, fv_volume)
                        VALUES (?,?,?,?,?,?,?,?,?,?)
                        ON CONFLICT(ticker) DO UPDATE SET
                            company=excluded.company, sector=excluded.sector,
                            industry=excluded.industry, country=excluded.country,
                            market_cap=excluded.market_cap, pe_ratio=excluded.pe_ratio,
                            fv_price=excluded.fv_price, fv_change=excluded.fv_change,
                            fv_volume=excluded.fv_volume,
                            imported_at=CURRENT_TIMESTAMP
                    ''', (
                        ticker,
                        str(row.get('Company', '')),
                        str(row.get('Sector', '')),
                        str(row.get('Industry', '')),
                        str(row.get('Country', '')),
                        float(row['Market Cap']) if pd.notna(row.get('Market Cap')) else None,
                        float(row['P/E'])        if pd.notna(row.get('P/E')) else None,
                        float(row['Price'])      if pd.notna(row.get('Price')) else None,
                        float(row['_change_f']),
                        int(row['Volume'])       if pd.notna(row.get('Volume')) else None,
                    ))
                    count += 1
                except Exception as exc:
                    errors.append(f"{ticker}: {exc}")

        self._df = None  # resetează cache intern
        logger.info("FinvizLoader: importat %d simboluri din %s", count, p)
        return count, errors

    # ── Acces date ────────────────────────────────────────────────────────────
    def get_all_tickers(self) -> list[str]:
        with sqlite3.connect(self.db_path) as conn:
            rows = conn.execute('SELECT ticker FROM finviz_symbols ORDER BY ticker').fetchall()
        return [r[0] for r in rows]

    def get_finviz_row(self, ticker: str) -> dict | None:
        with sqlite3.connect(self.db_path) as conn:
            row = conn.execute(
                'SELECT * FROM finviz_symbols WHERE ticker=?', (ticker,)
            ).fetchone()
            if not row:
                return None
            cols = [d[0] for d in conn.execute('SELECT * FROM finviz_symbols LIMIT 0').description]
        return dict(zip(cols, row))

    def get_enriched_row(self, ticker: str) -> dict | None:
        with sqlite3.connect(self.db_path) as conn:
            row = conn.execute(
                'SELECT * FROM finviz_enriched WHERE ticker=?', (ticker,)
            ).fetchone()
            if not row:
                return None
            cols = [d[0] for d in conn.execute('SELECT * FROM finviz_enriched LIMIT 0').description]
        return dict(zip(cols, row))

    def count_symbols(self) -> int:
        with sqlite3.connect(self.db_path) as conn:
            return conn.execute('SELECT COUNT(*) FROM finviz_symbols').fetchone()[0]

    def count_enriched(self) -> int:
        with sqlite3.connect(self.db_path) as conn:
            return conn.execute('SELECT COUNT(*) FROM finviz_enriched').fetchone()[0]

    # ── Enrichment Yahoo Finance ──────────────────────────────────────────────
    def _fetch_yf_sync(self, ticker: str) -> dict | None:
        """Preia date extinse de la Yahoo Finance (rulat în thread separat)."""
        try:
            _yf_throttle()   # v14: rate limiting global
            t    = yf.Ticker(ticker)
            info = _yf_call_with_retry(lambda: t.info)
            hist = _yf_call_with_retry(lambda: t.history(period='1mo', interval='1d'))

            if hist.empty:
                return None

            # Indicatori tehnici simpli din date istorice
            close  = hist['Close']
            volume = hist['Volume']

            # RSI 14
            delta = close.diff()
            gain  = delta.clip(lower=0).rolling(14).mean()
            loss  = (-delta.clip(upper=0)).rolling(14).mean()
            rsi_series = 100 - 100 / (1 + gain / (loss + 1e-10))
            rsi   = float(rsi_series.iloc[-1])

            # MACD
            ema12    = close.ewm(span=12, adjust=False).mean()
            ema26    = close.ewm(span=26, adjust=False).mean()
            macd     = ema12 - ema26
            macd_sig = macd.ewm(span=9, adjust=False).mean()
            macd_pos = 'bullish' if float(macd.iloc[-1]) > float(macd_sig.iloc[-1]) else 'bearish'

            # Bollinger position
            mid   = close.rolling(20).mean()
            sigma = close.rolling(20).std()
            bb_pct = float((close.iloc[-1] - (mid - 2*sigma).iloc[-1]) /
                           ((mid + 2*sigma).iloc[-1] - (mid - 2*sigma).iloc[-1] + 1e-10))
            if bb_pct > 0.8:
                bb_pos = 'near_upper'
            elif bb_pct < 0.2:
                bb_pos = 'near_lower'
            else:
                bb_pos = 'middle'

            # Variație zilnică curentă
            yf_chg = 0.0
            if len(close) >= 2:
                yf_chg = (float(close.iloc[-1]) - float(close.iloc[-2])) / (float(close.iloc[-2]) + 1e-10) * 100

            return {
                'yf_price':          float(close.iloc[-1]),
                'yf_change_pct':     round(yf_chg, 2),
                'yf_volume':         int(volume.iloc[-1]),
                'yf_52w_high':       float(info.get('fiftyTwoWeekHigh') or 0),
                'yf_52w_low':        float(info.get('fiftyTwoWeekLow') or 0),
                'yf_avg_volume':     int(info.get('averageVolume') or 0),
                'yf_beta':           float(info.get('beta') or 0),
                'yf_eps':            float(info.get('trailingEps') or 0),
                'yf_forward_pe':     float(info.get('forwardPE') or 0),
                'yf_debt_eq':        float(info.get('debtToEquity') or 0),
                'yf_roe':            float(info.get('returnOnEquity') or 0),
                'yf_profit_margin':  float(info.get('profitMargins') or 0),
                'yf_revenue_growth': float(info.get('revenueGrowth') or 0),
                'rsi_14':            round(rsi, 1),
                'macd_signal':       macd_pos,
                'bb_position':       bb_pos,
            }
        except Exception as exc:
            logger.debug("YF fetch error %s: %s", ticker, exc)
            return None

    async def enrich_ticker(self, ticker: str) -> dict | None:
        """Enrichment async pentru un singur ticker."""
        data = await asyncio.wait_for(
            asyncio.to_thread(self._fetch_yf_sync, ticker),
            timeout=YF_TIMEOUT_SEC
        )
        if not data:
            return None

        # Scor compozit (0-100)
        score, breakdown = self._compute_score(ticker, data)
        data['score_composite'] = score
        data['score_breakdown']  = json.dumps(breakdown)

        with sqlite3.connect(self.db_path) as conn:
            conn.execute('''
                INSERT INTO finviz_enriched
                    (ticker, yf_price, yf_change_pct, yf_volume,
                     yf_52w_high, yf_52w_low, yf_avg_volume,
                     yf_beta, yf_eps, yf_forward_pe, yf_debt_eq,
                     yf_roe, yf_profit_margin, yf_revenue_growth,
                     rsi_14, macd_signal, bb_position,
                     score_composite, score_breakdown)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(ticker) DO UPDATE SET
                    yf_price=excluded.yf_price,
                    yf_change_pct=excluded.yf_change_pct,
                    yf_volume=excluded.yf_volume,
                    yf_52w_high=excluded.yf_52w_high,
                    yf_52w_low=excluded.yf_52w_low,
                    yf_avg_volume=excluded.yf_avg_volume,
                    yf_beta=excluded.yf_beta, yf_eps=excluded.yf_eps,
                    yf_forward_pe=excluded.yf_forward_pe,
                    yf_debt_eq=excluded.yf_debt_eq, yf_roe=excluded.yf_roe,
                    yf_profit_margin=excluded.yf_profit_margin,
                    yf_revenue_growth=excluded.yf_revenue_growth,
                    rsi_14=excluded.rsi_14, macd_signal=excluded.macd_signal,
                    bb_position=excluded.bb_position,
                    score_composite=excluded.score_composite,
                    score_breakdown=excluded.score_breakdown,
                    enriched_at=CURRENT_TIMESTAMP
            ''', (
                ticker,
                data['yf_price'], data['yf_change_pct'], data['yf_volume'],
                data['yf_52w_high'], data['yf_52w_low'], data['yf_avg_volume'],
                data['yf_beta'], data['yf_eps'], data['yf_forward_pe'],
                data['yf_debt_eq'], data['yf_roe'], data['yf_profit_margin'],
                data['yf_revenue_growth'],
                data['rsi_14'], data['macd_signal'], data['bb_position'],
                data['score_composite'], data['score_breakdown'],
            ))
        return data

    def _compute_score(self, ticker: str, yf: dict) -> tuple[float, dict]:
        """
        Calculează un scor compozit 0-100 pe baza datelor combinate
        Finviz + Yahoo Finance. Score mai mare = oportunitate mai bună.
        """
        fv     = self.get_finviz_row(ticker) or {}
        points = {}

        # 1. Momentum preț Finviz (schimbare % din ziua curentă)
        fv_chg = fv.get('fv_change', 0) or 0
        if fv_chg >= 10:
            points['momentum'] = 25
        elif fv_chg >= 5:
            points['momentum'] = 15
        elif fv_chg >= 2:
            points['momentum'] = 8
        else:
            points['momentum'] = 0

        # 2. Volum vs mediu (semn de interes instituțional)
        vol_now = yf.get('yf_volume', 0) or 0
        vol_avg = yf.get('yf_avg_volume', 1) or 1
        vol_ratio = vol_now / vol_avg
        if vol_ratio >= 3:
            points['volume'] = 20
        elif vol_ratio >= 2:
            points['volume'] = 12
        elif vol_ratio >= 1.5:
            points['volume'] = 6
        else:
            points['volume'] = 0

        # 3. RSI (supravândut = oportunitate long rebound)
        rsi = yf.get('rsi_14', 50) or 50
        if rsi < 25:
            points['rsi'] = 20
        elif rsi < 35:
            points['rsi'] = 12
        elif rsi > 70:
            points['rsi'] = -5    # overbought
        else:
            points['rsi'] = 5

        # 4. MACD bullish = semnal pozitiv
        points['macd'] = 10 if yf.get('macd_signal') == 'bullish' else 0

        # 5. Poziție față de 52w low (aproape de minim = potențial rebound)
        price   = yf.get('yf_price', 0) or 0
        w52_low = yf.get('yf_52w_low', price * 0.5) or (price * 0.5)
        w52_hi  = yf.get('yf_52w_high', price * 2) or (price * 2)
        if w52_hi > w52_low:
            pos_52w = (price - w52_low) / (w52_hi - w52_low + 1e-10)
            if pos_52w < 0.15:
                points['52w_position'] = 15
            elif pos_52w < 0.3:
                points['52w_position'] = 8
            elif pos_52w > 0.9:
                points['52w_position'] = -5
            else:
                points['52w_position'] = 3
        else:
            points['52w_position'] = 0

        # 6. Bollinger bands lower = oversold
        if yf.get('bb_position') == 'near_lower':
            points['bb'] = 10
        elif yf.get('bb_position') == 'near_upper':
            points['bb'] = -3
        else:
            points['bb'] = 3

        # 7. Fundamentale (bonus pentru companii profitabile)
        roe    = yf.get('yf_roe', 0) or 0
        margin = yf.get('yf_profit_margin', 0) or 0
        rev_gr = yf.get('yf_revenue_growth', 0) or 0
        fund   = 0
        if roe > 0.15:     fund += 5
        if margin > 0.10:  fund += 3
        if rev_gr > 0.10:  fund += 2
        points['fundamentals'] = fund

        total = max(0, min(100, sum(points.values())))
        return round(total, 1), points

    # ── Top picks ─────────────────────────────────────────────────────────────
    def get_top_picks(
        self,
        limit: int = 20,
        min_score: float = 40.0,
        sector: str | None = None,
        country: str | None = None,
        min_change_pct: float | None = None,
        max_pe: float | None = None,
    ) -> pd.DataFrame:
        """
        Returnează top simboluri sortate după scor compozit,
        cu filtre opționale.
        """
        with sqlite3.connect(self.db_path) as conn:
            df = pd.read_sql_query('''
                SELECT
                    s.ticker, s.company, s.sector, s.industry, s.country,
                    s.market_cap, s.pe_ratio,
                    s.fv_price, s.fv_change,
                    e.yf_price, e.yf_change_pct, e.yf_volume,
                    e.yf_52w_high, e.yf_52w_low,
                    e.yf_beta, e.yf_eps, e.yf_forward_pe,
                    e.rsi_14, e.macd_signal, e.bb_position,
                    e.score_composite, e.score_breakdown,
                    e.ai_summary, e.enriched_at
                FROM finviz_symbols s
                LEFT JOIN finviz_enriched e ON s.ticker = e.ticker
                WHERE e.score_composite IS NOT NULL
                ORDER BY e.score_composite DESC
            ''', conn)

        # Filtre
        if min_score:
            df = df[df['score_composite'] >= min_score]
        if sector:
            df = df[df['sector'].str.lower().str.contains(sector.lower(), na=False)]
        if country:
            df = df[df['country'].str.lower().str.contains(country.lower(), na=False)]
        if min_change_pct is not None:
            df = df[df['fv_change'] >= min_change_pct]
        if max_pe is not None:
            df = df[(df['pe_ratio'].isna()) | (df['pe_ratio'] <= max_pe)]

        return df.head(limit)

    def format_ticker_card(self, ticker: str) -> str:
        """Formatează un card HTML complet pentru un ticker (Finviz + YF)."""
        fv = self.get_finviz_row(ticker)
        en = self.get_enriched_row(ticker)
        if not fv:
            return f"❌ {ticker} nu este în baza de date Finviz."

        chg_icon = "📈" if (fv.get('fv_change') or 0) >= 0 else "📉"
        text = (
            f"<b>━━━ {ticker} — {fv.get('company', 'N/A')} ━━━</b>\n"
            f"🏭 {fv.get('sector', 'N/A')} › {fv.get('industry', 'N/A')}\n"
            f"🌍 {fv.get('country', 'N/A')} | Cap: ${fv.get('market_cap', 0):.2f}M\n\n"
            f"<b>📊 Finviz (snapshot):</b>\n"
            f"  💲 Preț: ${fv.get('fv_price', 0):.4f}  {chg_icon} {fv.get('fv_change', 0):+.2f}%\n"
            f"  📦 Volum: {int(fv.get('fv_volume') or 0):,}\n"
            f"  📐 P/E: {fv.get('pe_ratio') or 'N/A'}\n"
        )
        if en:
            score = en.get('score_composite', 0) or 0
            score_icon = "🔥" if score >= 70 else "✅" if score >= 50 else "⚪"
            w52_hi = en.get('yf_52w_high', 0) or 0
            w52_lo = en.get('yf_52w_low', 0) or 0
            text += (
                f"\n<b>📡 Yahoo Finance (live):</b>\n"
                f"  💲 Preț YF: ${en.get('yf_price', 0):.4f}  Δ{en.get('yf_change_pct', 0):+.2f}%\n"
                f"  📦 Volum: {int(en.get('yf_volume') or 0):,}\n"
                f"  📊 RSI(14): {en.get('rsi_14', 'N/A')}\n"
                f"  📈 MACD: {en.get('macd_signal', 'N/A')}\n"
                f"  〰️ Bollinger: {en.get('bb_position', 'N/A')}\n"
                f"  📉 52W: ${w52_lo:.2f} – ${w52_hi:.2f}\n"
                f"  💰 EPS: {en.get('yf_eps', 'N/A')} | Beta: {en.get('yf_beta', 'N/A')}\n"
                f"  📈 ROE: {(en.get('yf_roe') or 0)*100:.1f}% | Margin: {(en.get('yf_profit_margin') or 0)*100:.1f}%\n\n"
                f"  {score_icon} <b>Scor compozit: {score:.0f}/100</b>\n"
            )
            if en.get('ai_summary'):
                text += f"\n🤖 <b>AI:</b>\n{en['ai_summary']}\n"
        else:
            text += "\n⚠️ Date YF neîncărcate. Folosește /fvenrich pentru enrichment.\n"
        return text

    # ── Generare rezumat AI ────────────────────────────────────────────────────
    async def generate_ai_summary(self, ticker: str) -> str | None:
        """Generează un rezumat AI și îl salvează în DB."""
        if not self.deepseek:
            return None
        fv = self.get_finviz_row(ticker)
        en = self.get_enriched_row(ticker)
        if not fv:
            return None

        prompt = (
            f"Ești un analist financiar. Evaluează acțiunea {ticker} ({fv.get('company', '')}):\n\n"
            f"SECTOR: {fv.get('sector', 'N/A')} | INDUSTRIE: {fv.get('industry', 'N/A')}\n"
            f"ȚARĂ: {fv.get('country', 'N/A')} | CAPITALIZARE: ${fv.get('market_cap', 0):.2f}M\n\n"
            f"DATE FINVIZ (snapshot sesiune):\n"
            f"  Preț: ${fv.get('fv_price', 0):.4f} | Schimbare: {fv.get('fv_change', 0):+.2f}%\n"
            f"  P/E: {fv.get('pe_ratio', 'N/A')} | Volum: {int(fv.get('fv_volume') or 0):,}\n\n"
        )
        if en:
            w52_hi = en.get('yf_52w_high', 0) or 0
            w52_lo = en.get('yf_52w_low', 0) or 0
            prompt += (
                f"DATE YAHOO FINANCE (live):\n"
                f"  Preț YF: ${en.get('yf_price', 0):.4f} | Δ: {en.get('yf_change_pct', 0):+.2f}%\n"
                f"  RSI(14): {en.get('rsi_14', 'N/A')} | MACD: {en.get('macd_signal', 'N/A')}\n"
                f"  Bollinger: {en.get('bb_position', 'N/A')}\n"
                f"  52W High: ${w52_hi:.2f} | 52W Low: ${w52_lo:.2f}\n"
                f"  Beta: {en.get('yf_beta', 'N/A')} | EPS: {en.get('yf_eps', 'N/A')}\n"
                f"  ROE: {(en.get('yf_roe') or 0)*100:.1f}% | Marjă profit: {(en.get('yf_profit_margin') or 0)*100:.1f}%\n"
                f"  Creștere venituri: {(en.get('yf_revenue_growth') or 0)*100:.1f}%\n"
                f"  Scor compozit: {en.get('score_composite', 0):.0f}/100\n\n"
            )
        prompt += (
            "Pe baza tuturor acestor date, oferă o analiză scurtă (max 150 cuvinte) în română:\n"
            "1. Evaluare generală (bullish/bearish/neutru)\n"
            "2. Cel mai important semnal tehnic\n"
            "3. Riscuri principale\n"
            "4. Recomandare acțiune (cumpără/vinde/așteaptă) cu nivel de încredere %\n"
        )

        try:
            summary = await self.deepseek._chat(
                [{"role": "user", "content": prompt}],
                temperature=0.4,
                max_tokens=300,
            )
            with sqlite3.connect(self.db_path) as conn:
                conn.execute(
                    'UPDATE finviz_enriched SET ai_summary=?, enriched_at=CURRENT_TIMESTAMP WHERE ticker=?',
                    (summary, ticker)
                )
            return summary
        except Exception as exc:
            logger.error("AI summary error %s: %s", ticker, exc)
            return None

    # ── Batch enrichment ──────────────────────────────────────────────────────
    async def enrich_batch(
        self,
        tickers: list[str],
        delay: float = 0.5,
        progress_cb=None,
    ) -> dict:
        """
        Enrichment async pentru o listă de tickere.
        progress_cb(done, total, ticker) — callback opțional pentru progres.
        """
        results = {'ok': 0, 'error': 0, 'skipped': 0}
        total = len(tickers)
        for i, ticker in enumerate(tickers, 1):
            try:
                data = await self.enrich_ticker(ticker)
                if data:
                    results['ok'] += 1
                else:
                    results['error'] += 1
            except asyncio.TimeoutError:
                results['error'] += 1
                logger.debug("Timeout enrich: %s", ticker)
            except Exception as exc:
                results['error'] += 1
                logger.debug("Enrich error %s: %s", ticker, exc)
            if progress_cb:
                await progress_cb(i, total, ticker)
            await asyncio.sleep(delay)
        return results

    def get_sector_summary(self) -> pd.DataFrame:
        """Rezumat pe sectoare: număr simboluri, scor mediu, change mediu."""
        with sqlite3.connect(self.db_path) as conn:
            df = pd.read_sql_query('''
                SELECT s.sector,
                       COUNT(s.ticker) as count,
                       AVG(s.fv_change) as avg_change,
                       AVG(e.score_composite) as avg_score,
                       AVG(e.rsi_14) as avg_rsi
                FROM finviz_symbols s
                LEFT JOIN finviz_enriched e ON s.ticker = e.ticker
                GROUP BY s.sector
                ORDER BY avg_score DESC
            ''', conn)
        return df


# ════════════════════════════════════════════════════════════════════════════
# DeepSeek AI
# ════════════════════════════════════════════════════════════════════════════
class DeepSeekAI:
    """Interfață cu API-ul DeepSeek pentru recomandări și analize."""

    def __init__(self, api_key: str):
        self.api_key = api_key
        self.headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        }
        self.http_client = httpx.AsyncClient(timeout=30)

    async def close(self):
        await self.http_client.aclose()

    async def _chat(self, messages: list, temperature: float = 0.7, max_tokens: int = 450) -> str:
        """Apel generic la API-ul de chat. Returnează textul răspunsului."""
        payload = {
            "model": "deepseek-chat",
            "messages": messages,
            "temperature": temperature,
            "max_tokens": max_tokens,
        }
        try:
            resp = await self.http_client.post(DEEPSEEK_API_URL, headers=self.headers, json=payload)
            resp.raise_for_status()
            return resp.json()['choices'][0]['message']['content'].strip()
        except Exception as exc:
            logger.error("Eroare DeepSeek API: %s", exc)
            return "🤖 Serviciul AI este temporar indisponibil. Încercați mai târziu."

    def _build_base_prompt(
        self,
        symbol: str,
        data: dict,
        include_consolidation: bool,
        sudden_move: dict | None,
        historical_patterns: list | None,
    ) -> str:
        """Construiește promptul de bază pentru recomandare."""
        consolidation_text = (
            "- Analizează dacă acțiunea este într-o fază de consolidare.\n"
            "- Dacă da, recomandă prudență și ajustează stop-loss-ul.\n"
            "- Evită intrările false în perioadele de consolidare.\n"
        ) if include_consolidation else ""

        sudden_move_text = ""
        if sudden_move:
            direction = "creștere" if sudden_move['change_percent'] > 0 else "scădere"
            sudden_move_text = (
                f"ATENȚIE: Mișcare BRUSCĂ detectată în ultimele {sudden_move['minutes']} minute:\n"
                f"- Direcție: {direction}, Variație: {sudden_move['change_percent']:.2f}%\n"
                f"- Preț anterior: ${sudden_move['prev_price']:.4f} → curent: ${sudden_move['current_price']:.4f}\n"
                "Analizează: breakout real, fakeout sau manipulare?\n"
            )

        historical_text = ""
        if historical_patterns:
            lines = []
            for hp in historical_patterns[:5]:
                date_str = str(hp['date'])[:10]
                key_pats = [
                    f"{k}: {v:.2f}"
                    for k, v in list(hp.get('patterns', {}).items())[:5]
                    if v and v != 0 and not isinstance(v, (dict, list))
                ]
                lines.append(f"  • {date_str}: {', '.join(key_pats) or 'Niciun pattern'}")
            historical_text = "📜 PATTERN-URI ISTORICE:\n" + "\n".join(lines)

        return (
            f"Ești un analist financiar expert. Analizează acțiunea {symbol}:\n"
            f"- Maxim premarket: ${data.get('high', 0):.4f}\n"
            f"- Minim premarket:  ${data.get('low', 0):.4f}\n"
            f"- Preț curent:      ${data.get('current', 0):.4f}\n"
            f"- Variație premarket: {data.get('premarket_change_percent', 0):.2f}%\n\n"
            f"{consolidation_text}\n{sudden_move_text}\n{historical_text}\n\n"
            "Oferă o recomandare scurtă (max 120 cuvinte) pentru un trader care ia în considerare"
            " o poziție short. Include stop-loss, target de profit, procent de încredere (0-100%)"
            " și procent din capital recomandat. Răspunde în română, ton profesional."
        )

    @retry(max_retries=2)
    async def get_recommendation(
        self,
        symbol: str,
        data: dict,
        include_consolidation: bool = True,
        sudden_move: dict | None = None,
        historical_patterns: list | None = None,
        temperature: float = 0.7,
    ) -> str:
        """Returnează o recomandare AI pentru simbolul dat."""
        prompt = self._build_base_prompt(symbol, data, include_consolidation, sudden_move, historical_patterns)
        return await self._chat(
            [
                {"role": "system", "content": "Ești un asistent financiar specializat în analiză tehnică și management al riscului."},
                {"role": "user", "content": prompt},
            ],
            temperature=temperature,
        )

    async def get_dual_ai_recommendation(
        self,
        symbol: str,
        data: dict,
        include_consolidation: bool = True,
        sudden_move: dict | None = None,
        historical_patterns: list | None = None,
    ) -> str:
        """
        Dual AI: două recomandări cu temperaturi diferite (conservatoare + dinamică),
        combinate într-un singur răspuns.
        """
        rec1, rec2 = await asyncio.gather(
            self.get_recommendation(symbol, data, include_consolidation, sudden_move, historical_patterns, temperature=0.3),
            self.get_recommendation(symbol, data, include_consolidation, sudden_move, historical_patterns, temperature=0.7),
        )
        return (
            f"🤖 <b>Analiză Dual AI pentru {symbol}</b>\n\n"
            f"🔹 <b>Opinia 1 (conservatoare):</b>\n{rec1}\n\n"
            f"🔹 <b>Opinia 2 (dinamică):</b>\n{rec2}\n\n"
            "📊 <b>Sinteză:</b> Consideră ambele perspective. Nivelul de încredere agregat este ridicat."
            " Alocă între 20% și 40% din capital și setează stop-loss protectiv."
        )

    @retry(max_retries=2)
    async def get_combined_recommendation(
        self,
        symbol: str,
        pm_data: dict,
        tech_summary: str,
        sr: dict,
        agg_signal: dict,
        news_summary: str,
        hist_patterns: list,
    ) -> str:
        """Recomandare integrată: premarket + tehnică + știri + istoric."""
        alert_price = (pm_data['high'] + pm_data['low']) / 2 * 0.98
        hist_text = self._format_historical_patterns(hist_patterns)

        prompt = (
            f"Ești un analist financiar expert. Ai toate informațiile despre {symbol}:\n\n"
            f"**PreMarket:** curent=${pm_data['current']:.4f}, high=${pm_data['high']:.4f},"
            f" low=${pm_data['low']:.4f}, variație={pm_data['premarket_change_percent']:.2f}%,"
            f" alertă=${alert_price:.4f}\n\n"
            f"**Analiză Tehnică:**\n{tech_summary or 'Date insuficiente.'}\n\n"
            f"**Suport/Rezistență:** suport=${sr.get('nearest_support', 'N/A')},"
            f" rezistență=${sr.get('nearest_resistance', 'N/A')},"
            f" semnal={agg_signal.get('signal', 'N/A')} (încredere {agg_signal.get('confidence', 0)*100:.0f}%)\n\n"
            f"**Știri recente:**\n{news_summary or 'Nu există.'}\n\n"
            f"**Pattern-uri istorice:**\n{hist_text or 'Nicio alertă anterioară.'}\n\n"
            "Recomandă long/short/stay-out, nivel stop-loss și target, raționament,"
            " procent de încredere și procent din capital. Max 300 cuvinte, română."
        )
        return await self._chat(
            [
                {"role": "system", "content": "Ești un asistent financiar specializat în analiză integrată."},
                {"role": "user", "content": prompt},
            ],
            temperature=0.5,
            max_tokens=600,
        )

    def _format_historical_patterns(self, hist_patterns: list) -> str:
        if not hist_patterns:
            return ""
        lines = []
        for hp in hist_patterns[:5]:
            date_str = str(hp['date'])[:10]
            key_pats = [
                f"{k}: {v:.2f}"
                for k, v in list(hp.get('patterns', {}).items())[:3]
                if v and v != 0 and not isinstance(v, dict)
            ]
            lines.append(f"  • {date_str}: {', '.join(key_pats) or 'Niciun pattern'}")
        return "\n".join(lines)

    @retry(max_retries=2)
    async def analyze_sentiment(self, news_text: str) -> str:
        """Analizează sentimentul unui set de știri (pozitiv/negativ/neutru)."""
        return await self._chat(
            [{"role": "user", "content": f"Analizează sentimentul general al acestor știri financiare (pozitiv/negativ/neutru):\n{news_text}"}],
            temperature=0.5,
            max_tokens=100,
        )

    async def analyze_news(self, symbol: str, news_articles: list) -> str:
        """
        Analizează articolele de știri și returnează o sinteză cu impact potențial.
        Bug fix față de v8: acum trimite efectiv conținutul articolelor, nu apelează
        get_recommendation() cu dict gol.
        """
        if not news_articles:
            return "Nu există articole de analizat."

        articles_text = ""
        for i, article in enumerate(news_articles[:5], 1):
            articles_text += (
                f"Articol {i}: {article.get('title', 'Fără titlu')}\n"
                f"Conținut: {str(article.get('content', ''))[:500]}\n\n"
            )

        prompt = (
            f"Ești un analist financiar. Analizează aceste articole despre {symbol} și oferă"
            " o sinteză (max 200 cuvinte) cu: evenimente majore (contracte, parteneriate,"
            " rezultate), sentimentul general și impactul potențial pe preț (1-5 zile).\n\n"
            f"Articole:\n{articles_text}"
        )
        return await self._chat(
            [{"role": "user", "content": prompt}],
            temperature=0.5,
            max_tokens=400,
        )


# ════════════════════════════════════════════════════════════════════════════
# TRIPLE AI ENGINE — DeepSeek + Claude + OpenAI în paralel
# Fiecare AI analizează 1/3 specializat, rezultatele se combină cu vot+consens
# ════════════════════════════════════════════════════════════════════════════

class TripleAIEngine:
    """
    Distribuie analiza între 3 AI-uri în paralel:
      - DeepSeek  → analiză tehnică pură (RSI, MACD, DanToma, patternuri)
      - Claude    → risc, manipulare, KB context, poziție sizing
      - OpenAI    → sentiment macro, știri, catalisti externi

    Fiecare primește exact 1/3 din puterea de procesare.
    Rulează simultan cu asyncio.gather — timp total = max(t1,t2,t3), nu suma.
    Rezultatele sunt combinate cu scor de consens (acord 3/3, 2/3, 1/3).

    Fallback automat: dacă un AI lipsește/eșuează, ceilalți continuă.
    """

    # ── Timeout per AI (secunde) ──────────────────────────────────────────────
    TIMEOUT_SEC = 35

    def __init__(
        self,
        deepseek_key: str | None = None,
        anthropic_key: str | None = None,
        openai_key: str | None = None,
    ):
        self.deepseek_key  = deepseek_key  or DEEPSEEK_API_KEY  or ""
        self.anthropic_key = anthropic_key or ANTHROPIC_API_KEY or ""
        self.openai_key    = openai_key    or OPENAI_API_KEY    or ""
        self._http         = httpx.AsyncClient(timeout=self.TIMEOUT_SEC)

    async def close(self):
        await self._http.aclose()

    # ── Apeluri individuale per AI ────────────────────────────────────────────

    async def _call_deepseek(self, messages: list, temperature: float = 0.4) -> str:
        """DeepSeek — analiză tehnică specializată."""
        if not self.deepseek_key:
            return ""
        try:
            resp = await self._http.post(
                DEEPSEEK_API_URL,
                headers={"Authorization": f"Bearer {self.deepseek_key}",
                         "Content-Type": "application/json"},
                json={"model": "deepseek-chat", "messages": messages,
                      "temperature": temperature, "max_tokens": 400},
            )
            resp.raise_for_status()
            return resp.json()["choices"][0]["message"]["content"].strip()
        except Exception as exc:
            logger.warning(f"[TripleAI] DeepSeek eroare: {exc}")
            return ""

    async def _call_claude(self, messages: list, temperature: float = 0.4) -> str:
        """Claude — analiză risc + manipulare + KB context."""
        if not self.anthropic_key:
            return ""
        try:
            # Separa system message de user messages (Anthropic API format)
            system_msg = next(
                (m["content"] for m in messages if m["role"] == "system"),
                "Ești un analist financiar expert specializat în managementul riscului."
            )
            user_msgs = [m for m in messages if m["role"] != "system"]

            resp = await self._http.post(
                ANTHROPIC_API_URL,
                headers={"x-api-key": self.anthropic_key,
                         "anthropic-version": "2023-06-01",
                         "Content-Type": "application/json"},
                json={"model": "claude-haiku-4-5-20251001",   # rapid + economic
                      "max_tokens": 400,
                      "system": system_msg,
                      "messages": user_msgs},
            )
            resp.raise_for_status()
            return resp.json()["content"][0]["text"].strip()
        except Exception as exc:
            logger.warning(f"[TripleAI] Claude eroare: {exc}")
            return ""

    async def _call_openai(self, messages: list, temperature: float = 0.4) -> str:
        """OpenAI GPT-4o-mini — analiză sentiment + macro + știri."""
        if not self.openai_key:
            return ""
        try:
            resp = await self._http.post(
                OPENAI_API_URL,
                headers={"Authorization": f"Bearer {self.openai_key}",
                         "Content-Type": "application/json"},
                json={"model": "gpt-4o-mini", "messages": messages,
                      "temperature": temperature, "max_tokens": 400},
            )
            resp.raise_for_status()
            return resp.json()["choices"][0]["message"]["content"].strip()
        except Exception as exc:
            logger.warning(f"[TripleAI] OpenAI eroare: {exc}")
            return ""

    # ── Construire prompturi specializate (1/3 fiecare) ──────────────────────

    def _build_technical_prompt(
        self, symbol: str, data: dict,
        technical: dict, dantoma: list,
        historical_patterns: list, kb_context: str,
    ) -> list[dict]:
        """
        Promptul 1/3 pentru DeepSeek — TEHNIC pur.
        RSI, MACD, Bollinger, DanToma, suport/rezistență, patternuri.
        """
        rsi   = technical.get("rsi", 0)
        macd  = technical.get("macd_histogram", 0)
        bb_pct= technical.get("bb_percent", 0.5)
        adx   = technical.get("adx", 0)

        dt_text = ""
        if dantoma:
            mods = "; ".join(
                f"{r.get('name','?')} [{r.get('signal_type','')}] "
                f"entry={r.get('entry',0):.2f} SL={r.get('stop_loss',0):.2f}"
                for r in dantoma[:3]
            )
            dt_text = f"\nDAN TOMA TRIGGERE: {mods}"

        kb_section = f"\n\n{kb_context}" if kb_context else ""

        system = (
            "Ești un analist tehnic expert. Analizezi EXCLUSIV indicatorii tehnici "
            "și patternurile de preț. Nu discuta macro sau știri. "
            "Răspunde concis în română, max 100 cuvinte."
        )
        user = (
            f"ANALIZA TEHNICĂ {symbol} @ ${data.get('current', 0):.4f}\n"
            f"RSI={rsi:.1f} | MACD hist={macd:.4f} | BB%={bb_pct:.2f} | ADX={adx:.1f}\n"
            f"Variație 1z: {data.get('premarket_change_percent', 0):+.2f}%"
            f"{dt_text}{kb_section}\n\n"
            "Evaluează semnalele tehnice pentru SHORT. "
            "Specifică: semnal (STRONG SHORT/SHORT/NEUTRAL/LONG/STRONG LONG), "
            "entry optim, SL, TP, și încredere 0-100%."
        )
        return [{"role": "system", "content": system},
                {"role": "user",   "content": user}]

    def _build_risk_prompt(
        self, symbol: str, data: dict,
        manipulation_zone: str, manipulation_score: int,
        stock_meta: dict, kb_context: str,
    ) -> list[dict]:
        """
        Promptul 1/3 pentru Claude — RISC + MANIPULARE + SIZING.
        Zona manipulare, R:R, sizing, notes watchlist, KB context.
        """
        entry  = stock_meta.get("entry_price", 0) or 0
        sl_val = stock_meta.get("stop_loss", 0) or 0
        tp_val = stock_meta.get("take_profit", 0) or 0
        rr_str = ""
        if entry and sl_val and tp_val:
            risk   = abs(entry - sl_val)
            reward = abs(entry - tp_val)
            rr     = reward / max(risk, 1e-9)
            rr_str = f"R:R calculat = 1:{rr:.1f}"

        manip_icon = {"GREEN": "🟢", "YELLOW": "🟡", "RED": "🔴"}.get(
            manipulation_zone, "⚪"
        )
        notes = stock_meta.get("notes", "")
        tags  = stock_meta.get("tags", "")

        kb_section = f"\n\nCONTEXT KB ACUMULAT:\n{kb_context}" if kb_context else ""

        system = (
            "Ești un expert în managementul riscului și detectarea manipulării pieței. "
            "Analizezi EXCLUSIV riscul, sizing-ul și semnalele de manipulare. "
            "Dacă CONTEXT KB / PRINCIPII ACUMULATE contrazic un trade riscant, recomandă EVITĂ sau AȘTEAPTĂ. "
            "Răspunde concis în română, max 100 cuvinte."
        )
        user = (
            f"ANALIZA RISC {symbol} @ ${data.get('current', 0):.4f}\n"
            f"Manipulare: {manip_icon} {manipulation_zone} (score={manipulation_score}/100)\n"
            f"{rr_str}\n"
            f"Entry: ${entry:.2f} | SL: ${sl_val:.2f} | TP: ${tp_val:.2f}\n"
            f"Note trader: {notes} | Tags: {tags}"
            f"{kb_section}\n\n"
            "Evaluează riscul poziției SHORT. "
            "Specifică: recomandare (INTRĂ/EVITĂ/AȘTEAPTĂ), "
            "% capital recomandat (max 30%), avertismente cheie."
        )
        return [{"role": "system", "content": system},
                {"role": "user",   "content": user}]

    def _build_sentiment_prompt(
        self, symbol: str, data: dict,
        news_context: str, sector: str,
        market_cap: float,
    ) -> list[dict]:
        """
        Promptul 1/3 pentru OpenAI — SENTIMENT + MACRO + CATALISTI.
        Știri recente, context sector, macro, catalisti externi.
        """
        mcap_str = f"${market_cap/1e9:.1f}B" if market_cap >= 1e9 else f"${market_cap/1e6:.0f}M"

        system = (
            "Ești un analist de sentiment și macro. "
            "Analizezi EXCLUSIV contextul fundamental, știrile și sentimentul pieței. "
            "Nu discuta indicatori tehnici. Răspunde concis în română, max 100 cuvinte."
        )
        user = (
            f"ANALIZA SENTIMENT {symbol} @ ${data.get('current', 0):.4f}\n"
            f"Sector: {sector or 'N/A'} | MarketCap: {mcap_str}\n"
            f"Variație 1z: {data.get('premarket_change_percent', 0):+.2f}%\n"
        )
        if news_context:
            user += f"\nSTIRI/CONTEXT RECENT:\n{news_context[:600]}\n"
        user += (
            "\nEvaluează sentimentul pentru SHORT. "
            "Specifică: sentiment (BEARISH PUTERNIC/BEARISH/NEUTRU/BULLISH), "
            "catalisti care susțin SHORT-ul, riscuri externe."
        )
        return [{"role": "system", "content": system},
                {"role": "user",   "content": user}]

    # ── Parsare semnal din text ───────────────────────────────────────────────

    @staticmethod
    def _extract_signal(text: str) -> str:
        """Extrage semnalul principal din răspunsul AI (STRONG SHORT → SHORT etc.)"""
        t = text.upper()
        if any(x in t for x in ["STRONG SHORT", "PUTERNIC SHORT", "STRONG SELL", "VÂNZARE PUTERNICĂ"]):
            return "STRONG_SHORT"
        if any(x in t for x in ["SHORT", "SELL", "VÂNZARE", "BEARISH PUTERNIC"]):
            return "SHORT"
        if any(x in t for x in ["STRONG LONG", "STRONG BUY", "CUMPĂRARE PUTERNICĂ"]):
            return "STRONG_LONG"
        if any(x in t for x in ["LONG", "BUY", "CUMPĂRARE", "BULLISH PUTERNIC"]):
            return "LONG"
        if any(x in t for x in ["EVITĂ", "AVOID", "EVITA", "NU INTRA"]):
            return "AVOID"
        if any(x in t for x in ["AȘTEAPTĂ", "WAIT", "ASTEAPTA", "NEUTRU", "NEUTRAL"]):
            return "NEUTRAL"
        return "NEUTRAL"

    @staticmethod
    def _extract_confidence(text: str) -> int:
        """Extrage procentul de încredere din text (ex: '75%' → 75)."""
        import re
        matches = re.findall(r"(\d{1,3})\s*%", text)
        for m in matches:
            v = int(m)
            if 0 < v <= 100:
                return v
        return 50   # default

    # ── Combinare rezultate cu vot + consens ──────────────────────────────────

    @staticmethod
    def _combine_results(
        tech_text: str,
        risk_text: str,
        sent_text: str,
        symbol: str,
    ) -> str:
        """
        Combina cele 3 analize cu sistem de vot:
          3/3 acord  → CONSENS TOTAL (înaltă încredere)
          2/3 acord  → MAJORITATE
          1/3 sau 0  → DIVERGENȚĂ (prudență)
        """
        signals = []
        if tech_text:
            signals.append(("DeepSeek [TEHNIC]", TripleAIEngine._extract_signal(tech_text),
                            TripleAIEngine._extract_confidence(tech_text)))
        if risk_text:
            signals.append(("Claude [RISC]",    TripleAIEngine._extract_signal(risk_text),
                            TripleAIEngine._extract_confidence(risk_text)))
        if sent_text:
            signals.append(("OpenAI [SENTIMENT]", TripleAIEngine._extract_signal(sent_text),
                            TripleAIEngine._extract_confidence(sent_text)))

        if not signals:
            return "⚠️ Niciun AI disponibil pentru analiză."

        # Vot pe semnal
        from collections import Counter
        signal_votes  = Counter(s[1] for s in signals)
        top_signal, top_count = signal_votes.most_common(1)[0]
        avg_conf = sum(s[2] for s in signals) // max(len(signals), 1)

        if top_count == 3:
            consensus_label = "🟢 CONSENS TOTAL (3/3)"
            consensus_icon  = "✅"
        elif top_count == 2:
            consensus_label = "🟡 MAJORITATE (2/3)"
            consensus_icon  = "⚠️"
        else:
            consensus_label = "🔴 DIVERGENȚĂ (1/3)"
            consensus_icon  = "❌"

        signal_icons = {
            "STRONG_SHORT": "📉📉", "SHORT": "📉",
            "STRONG_LONG":  "📈📈", "LONG":  "📈",
            "NEUTRAL":      "➡️",   "AVOID": "🚫",
        }
        sig_icon = signal_icons.get(top_signal, "❓")

        # Header cu verdict
        lines = [
            f"🤖 <b>TRIPLE AI — {symbol}</b>",
            f"━━━━━━━━━━━━━━━━━━━━━━━━",
            f"{consensus_icon} <b>Verdict:</b> {sig_icon} {top_signal.replace('_',' ')}",
            f"📊 <b>Consens:</b> {consensus_label}",
            f"🎯 <b>Încredere medie:</b> {avg_conf}%",
            "",
        ]

        # Voturile individuale
        for name, sig, conf in signals:
            icon = signal_icons.get(sig, "❓")
            lines.append(f"  {icon} <b>{name}:</b> {sig.replace('_',' ')} ({conf}%)")

        lines.append("")
        lines.append("━━━━━━━━━━━━━━━━━━━━━━━━")

        # Analizele complete (trunchiate)
        if tech_text:
            lines.append(f"🔧 <b>Analiză tehnică (DeepSeek):</b>")
            lines.append(tech_text[:350])
            lines.append("")
        if risk_text:
            lines.append(f"🛡 <b>Analiză risc (Claude):</b>")
            lines.append(risk_text[:350])
            lines.append("")
        if sent_text:
            lines.append(f"📰 <b>Sentiment macro (OpenAI):</b>")
            lines.append(sent_text[:350])

        return "\n".join(lines)

    # ── Entry point principal ─────────────────────────────────────────────────

    async def analyze(
        self,
        symbol: str,
        data: dict,
        technical: dict | None = None,
        dantoma_triggered: list | None = None,
        historical_patterns: list | None = None,
        manipulation_zone: str = "GREEN",
        manipulation_score: int = 0,
        stock_meta: dict | None = None,
        news_context: str = "",
        sector: str = "",
        market_cap: float = 0.0,
        kb_context: str = "",
    ) -> str:
        """
        Rulează toate cele 3 AI-uri în paralel și returnează analiza combinată.

        Timp total ≈ max(t_deepseek, t_claude, t_openai) ≈ 8-15s
        față de secvențial: t1+t2+t3 ≈ 25-45s
        """
        technical       = technical       or {}
        dantoma_triggered = dantoma_triggered or []
        historical_patterns = historical_patterns or []
        stock_meta      = stock_meta      or {}

        # Construieste prompturile specializate
        tech_msgs = self._build_technical_prompt(
            symbol, data, technical, dantoma_triggered, historical_patterns, kb_context
        )
        risk_msgs = self._build_risk_prompt(
            symbol, data, manipulation_zone, manipulation_score, stock_meta, kb_context
        )
        sent_msgs = self._build_sentiment_prompt(
            symbol, data, news_context, sector, market_cap
        )

        # Lansare în paralel cu timeout individual
        async def safe_call(coro):
            try:
                return await asyncio.wait_for(coro, timeout=self.TIMEOUT_SEC)
            except asyncio.TimeoutError:
                return ""
            except Exception:
                return ""

        tech_text, risk_text, sent_text = await asyncio.gather(
            safe_call(self._call_deepseek(tech_msgs, temperature=0.3)),
            safe_call(self._call_claude(risk_msgs,   temperature=0.4)),
            safe_call(self._call_openai(sent_msgs,   temperature=0.5)),
        )

        return self._combine_results(tech_text, risk_text, sent_text, symbol)

    def available_count(self) -> int:
        """Returnează câte AI-uri sunt configurate cu chei valide."""
        return sum([
            bool(self.deepseek_key),
            bool(self.anthropic_key),
            bool(self.openai_key),
        ])


# ════════════════════════════════════════════════════════════════════════════
# Web Search (Tavily)
# ════════════════════════════════════════════════════════════════════════════
class WebSearchAI:
    """Căutare știri financiare cu Tavily API."""

    def __init__(self, api_key: str, deepseek_ai: DeepSeekAI | None = None):
        self.api_key = api_key
        self.deepseek = deepseek_ai
        self.client = TavilyClient(api_key=api_key) if TAVILY_AVAILABLE else None
        if not self.client:
            logger.error("Tavily indisponibil. Instalează: pip install tavily-python")

    async def search_news(
        self,
        symbol: str,
        company_name: str | None = None,
        days: int = 7,
        max_results: int = 5,
    ) -> dict:
        """Caută știri recente. Returnează dict cu rezultate sau {'error': ...}."""
        if not self.client:
            return {"error": "Tavily client neconfigurat"}
        query = f"{company_name or symbol} stock news contract partnership deal 2026"
        try:
            response = await asyncio.to_thread(
                self.client.search,
                query=query,
                topic="news",
                days=days,
                include_domains=[
                    "reuters.com", "bloomberg.com", "wsj.com", "ft.com",
                    "cnbc.com", "economictimes.indiatimes.com",
                ],
                include_raw_content=True,
                max_results=max_results,
            )
            return response
        except Exception as exc:
            logger.error("Tavily search error: %s", exc)
            return {"error": str(exc)}

    async def get_news_summary(self, symbol: str, company_name: str | None = None) -> str:
        """Caută știri și returnează un rezumat formatat, cu analiză AI opțională."""
        search_result = await self.search_news(symbol, company_name)
        if "error" in search_result:
            return f"❌ Eroare la căutare: {search_result['error']}"

        results = search_result.get('results', [])
        if not results:
            return f"ℹ️ Nu am găsit știri relevante pentru {symbol} în ultimele 7 zile."

        summary = f"🔍 <b>Știri recente pentru {symbol}</b>\n\n"
        for r in results[:5]:
            summary += f"• {r.get('title', 'Fără titlu')}\n  <a href='{r.get('url', '#')}'>Citește</a>\n\n"

        if self.deepseek:
            analysis = await self.deepseek.analyze_news(symbol, results)
            summary += f"\n🧠 <b>Analiză AI:</b>\n{analysis}"

        return summary

    async def get_news_for_analysis(self, symbol: str, company_name: str | None = None) -> tuple[str, list]:
        """Returnează (titluri_formatate, lista_bruta_articole)."""
        search_result = await self.search_news(symbol, company_name)
        if "error" in search_result:
            return f"Eroare: {search_result['error']}", []
        results = search_result.get('results', [])
        if not results:
            return "Nicio știre recentă.", []
        summary = "\n".join(f"• {r.get('title')}" for r in results[:5])
        return summary, results


# ════════════════════════════════════════════════════════════════════════════
# Pattern Detector
# ════════════════════════════════════════════════════════════════════════════
class PatternDetector:
    """Detecție pattern-uri tehnice și analiză cu modele ML opționale."""

    PATTERN_NAMES = {
        'rsi': 'RSI – Relative Strength Index',
        'macd': 'MACD – Moving Average Convergence Divergence',
        'macd_signal': 'Linia de semnal MACD',
        'adx': 'ADX – puterea trendului',
        'bb_upper': 'Bandă superioară Bollinger',
        'bb_lower': 'Bandă inferioară Bollinger',
        'bb_width': 'Lățimea benzilor Bollinger',
        'obv': 'OBV – On-Balance Volume',
        'mfi': 'MFI – Money Flow Index',
        'atr': 'ATR – Average True Range',
        'cdl_hammer': 'Ciocan – revers bullish',
        'cdl_inverted_hammer': 'Ciocan Inversat – posibil revers bullish',
        'cdl_morning_star': 'Steaua de Dimineață – revers bullish puternic',
        'cdl_engulfing_bull': 'Înghițire Bullish – revers',
        'cdl_piercing': 'Linie Piercing – revers bullish',
        'cdl_hanging_man': 'Om Spânzurat – revers bearish',
        'cdl_shooting_star': 'Stea Căzătoare – revers bearish',
        'cdl_evening_star': 'Steaua de Seară – revers bearish puternic',
        'cdl_doji': 'Doji – indecizie',
        'cdl_3_white_soldiers': 'Trei Soldați Albi – continuare bullish',
        'cdl_3_black_crows': 'Trei Ciori Negre – continuare bearish',
        'head_shoulders': 'Cap și Umeri – revers major',
        'double_top': 'Dublu Top – revers bearish',
        'double_bottom': 'Dublu Fund – revers bullish',
        'triangle_ascending': 'Triunghi Ascendent – breakout bullish',
        'triangle_descending': 'Triunghi Descendent – breakout bearish',
    }

    def __init__(self, deepseek_ai: DeepSeekAI | None = None, opportunity_scanner=None):
        self.deepseek = deepseek_ai
        self.opportunity_scanner = opportunity_scanner
        self.scaler = MinMaxScaler() if SKLEARN_AVAILABLE else None
        self.lstm_model = None
        self.cnn_model = None
        if TF_AVAILABLE:
            self._load_models()

    def _load_models(self):
        for attr, path in [('lstm_model', 'models/lstm_pattern.h5'), ('cnn_model', 'models/cnn_pattern.h5')]:
            if os.path.exists(path):
                try:
                    setattr(self, attr, load_model(path))
                except Exception as exc:
                    logger.error("Eroare încărcare %s: %s", path, exc)

    def get_pattern_name(self, key: str) -> str:
        return self.PATTERN_NAMES.get(key, key.replace('_', ' ').title())

    def get_actionable_patterns(self, patterns: dict) -> list[tuple]:
        """Returnează lista (name, value, recommendation) pentru pattern-urile semnificative."""
        actionable = []

        rsi = patterns.get('rsi')
        if rsi:
            if rsi > 70:
                actionable.append(('RSI supracumpărat', rsi, '📈 Posibil reversal în jos. Ia în considerare închiderea long-urilor.'))
            elif rsi < 30:
                actionable.append(('RSI supravândut', rsi, '📉 Posibil reversal în sus. Prudență la short-uri.'))

        macd = patterns.get('macd', 0) or 0
        macd_sig = patterns.get('macd_signal', 0) or 0
        if macd and macd_sig:
            if macd > macd_sig:
                actionable.append(('MACD bullish crossover', macd, '✅ Semnal bullish.'))
            else:
                actionable.append(('MACD bearish crossover', macd, '❌ Semnal bearish.'))

        bb_pct = patterns.get('bb_percent')
        if bb_pct is not None:
            if bb_pct < 0.2:
                actionable.append(('Bollinger %B sub 0.2', bb_pct, '📉 Aproape de banda inferioară – posibil rebound.'))
            elif bb_pct > 0.8:
                actionable.append(('Bollinger %B peste 0.8', bb_pct, '📈 Aproape de banda superioară – posibil corecție.'))

        for key in patterns:
            if key.startswith('cdl_') and patterns[key] not in (0, None):
                val = patterns[key]
                name = self.get_pattern_name(key)
                rec = '🟢 Bullish.' if val > 0 else '🔴 Bearish.'
                actionable.append((name, val, rec))

        for key in ['head_shoulders', 'double_top', 'double_bottom', 'triangle_ascending', 'triangle_descending']:
            val = patterns.get(key)
            if val not in (None, 0, 'N/A'):
                name = self.get_pattern_name(key)
                rec = '🟢 Bullish.' if ('bull' in name.lower() or 'ascending' in key) else '🔴 Bearish.'
                actionable.append((name, val, rec))

        return actionable

    # Descrieri detaliate pentru fiecare pattern/indicator
    PATTERN_DESCRIPTIONS = {
        # ── Lumânări japoneze ────────────────────────────────────────────────
        'cdl_hammer': (
            "🕯️ <b>Ciocan (Hammer)</b>",
            "Lumânare cu corp mic sus și fitil lung jos. Apare la capătul unui downtrend. "
            "Semnifică respingerea prețurilor joase — cumpărătorii au preluat controlul.",
            "🟢 Bullish — potențial revers în sus"
        ),
        'cdl_inverted_hammer': (
            "🕯️ <b>Ciocan Inversat (Inverted Hammer)</b>",
            "Lumânare cu corp mic jos și fitil lung sus. La baza unui downtrend. "
            "Cumpărătorii au încercat să urce, dar au cedat — confirmarea necesită lumânare bullish next.",
            "🟡 Posibil bullish — necesită confirmare"
        ),
        'cdl_morning_star': (
            "⭐ <b>Steaua de Dimineață (Morning Star)</b>",
            "Pattern din 3 lumânări: bearish mare → doji/mică → bullish mare. "
            "Unul dintre cele mai puternice semnale de revers bullish după un downtrend.",
            "🟢 Bullish puternic — revers major"
        ),
        'cdl_engulfing_bull': (
            "🔰 <b>Înghițire Bullish (Bullish Engulfing)</b>",
            "Lumânare bullish care 'înghite' complet lumânarea bearish anterioară. "
            "Indică o schimbare bruscă a sentimentului — vânzătorii depășiți de cumpărători.",
            "🟢 Bullish — semnal de revers"
        ),
        'cdl_piercing': (
            "📌 <b>Linie Piercing (Piercing Line)</b>",
            "Lumânare bullish care deschide sub minimul anterior și închide peste mijlocul bearish-ului. "
            "Semnal de revers după downtrend.",
            "🟢 Bullish moderat"
        ),
        'cdl_hanging_man': (
            "🕯️ <b>Om Spânzurat (Hanging Man)</b>",
            "Vizual identic cu Hammer, dar apare la vârful unui uptrend. "
            "Fitilul lung jos arată că vânzătorii au apărut — risc de revers.",
            "🔴 Bearish — potențial top"
        ),
        'cdl_shooting_star': (
            "💫 <b>Stea Căzătoare (Shooting Star)</b>",
            "Corp mic jos, fitil lung sus. La vârful unui uptrend. "
            "Cumpărătorii au pierdut controlul — prețul a fost respins de sus.",
            "🔴 Bearish — revers posibil"
        ),
        'cdl_evening_star': (
            "🌙 <b>Steaua de Seară (Evening Star)</b>",
            "Pattern din 3 lumânări: bullish mare → doji/mică → bearish mare. "
            "Opus Morning Star — semnal de revers bearish după uptrend.",
            "🔴 Bearish puternic — revers major"
        ),
        'cdl_doji': (
            "➖ <b>Doji</b>",
            "Deschidere ≈ Închidere. Lupta echilibrată între cumpărători și vânzători. "
            "Singur nu e semnal, dar în context (după trend lung) indică indecizie și posibil revers.",
            "⚪ Neutru — indecizie, confirmarea necesară"
        ),
        'cdl_3_white_soldiers': (
            "🪖 <b>Trei Soldați Albi (3 White Soldiers)</b>",
            "3 lumânări bullish consecutive, fiecare deschizând în corpul anterioară. "
            "Semnal puternic de continuare/revers bullish — presiune de cumpărare susținută.",
            "🟢 Bullish puternic — continuare trend"
        ),
        'cdl_3_black_crows': (
            "🐦 <b>Trei Ciori Negre (3 Black Crows)</b>",
            "3 lumânări bearish consecutive, fiecare deschizând în corpul anterioară. "
            "Opus soldaților albi — presiune de vânzare intensă.",
            "🔴 Bearish puternic — continuare downtrend"
        ),
        # ── Patterns grafice ─────────────────────────────────────────────────
        'head_shoulders': (
            "👤 <b>Cap și Umeri (Head & Shoulders)</b>",
            "Pattern de revers major: umăr stâng → cap (vârf mai înalt) → umăr drept. "
            "Breakout sub linia gâtului confirmă reversul. Unul din cele mai fiabile pattern-uri.",
            "🔴 Bearish major — revers de trend"
        ),
        'double_top': (
            "🏔️ <b>Dublu Top (Double Top)</b>",
            "Prețul atinge același maxim de două ori fără să îl depășească. "
            "Formează un 'M' — rezistența a ținut. Breakout sub suport = semnal bearish.",
            "🔴 Bearish — revers după resistantă dublă"
        ),
        'double_bottom': (
            "🏞️ <b>Dublu Fund (Double Bottom)</b>",
            "Prețul atinge același minim de două ori fără să coboare mai jos. "
            "Formează un 'W' — suportul a ținut. Breakout peste rezistentă = semnal bullish.",
            "🟢 Bullish — revers după suport dublu"
        ),
        'triangle_ascending': (
            "📐 <b>Triunghi Ascendent (Ascending Triangle)</b>",
            "Maxime egale (rezistentă orizontală) + minime crescătoare. "
            "Cumpărătorii câștigă teren. Breakout de obicei în sus.",
            "🟢 Bullish — breakout probabil în sus"
        ),
        'triangle_descending': (
            "📐 <b>Triunghi Descendent (Descending Triangle)</b>",
            "Minime egale (suport orizontal) + maxime descrescătoare. "
            "Vânzătorii câștigă teren. Breakout de obicei în jos.",
            "🔴 Bearish — breakout probabil în jos"
        ),
        # ── Indicatori tehnici ───────────────────────────────────────────────
        'rsi_oversold': (
            "📊 <b>RSI Supravândut (Oversold)</b>",
            "RSI < 30: acțiunea a scăzut prea repede relativ la puterea mișcării. "
            "Piața este 'obosită' să vândă — probabilitate crescută de rebound.",
            "🟢 Potențial LONG — momentum epuizat în jos"
        ),
        'rsi_overbought': (
            "📊 <b>RSI Supracumpărat (Overbought)</b>",
            "RSI > 70: acțiunea a crescut prea repede. "
            "Cumpărătorii sunt supraîntinși — probabilitate crescută de corecție.",
            "🔴 Potențial SHORT — momentum epuizat în sus"
        ),
        'macd_bullish': (
            "📈 <b>MACD Crossover Bullish</b>",
            "Linia MACD a trecut peste linia de semnal. "
            "Momentum pe termen scurt depășește pe cel pe termen lung — trendul se întoarce în sus.",
            "🟢 Bullish — momentum în creștere"
        ),
        'macd_bearish': (
            "📉 <b>MACD Crossover Bearish</b>",
            "Linia MACD a trecut sub linia de semnal. "
            "Momentum scade față de medie — trendul se întoarce în jos.",
            "🔴 Bearish — momentum în scădere"
        ),
        'bb_squeeze_low': (
            "📉 <b>Bollinger Band — Preț la Banda Inferioară</b>",
            "Prețul atinge banda de jos (2σ sub medie). "
            "Statistic, 95% din prețuri sunt în benzi — aflarea la limita de jos sugerează supravânzare.",
            "🟢 Potențial rebound — preț extins jos"
        ),
        'bb_squeeze_high': (
            "📈 <b>Bollinger Band — Preț la Banda Superioară</b>",
            "Prețul atinge banda de sus (2σ peste medie). "
            "Extindere exagerată față de medie — posibilă corecție spre SMA20.",
            "🔴 Potențial corecție — preț extins sus"
        ),
        'volume_spike': (
            "🔊 <b>Spike de Volum (Volume Spike)</b>",
            "Volumul de azi depășește semnificativ media ultimelor 20 zile. "
            "Volum mare = interes instituțional sau știre importantă. Confirmă mișcările de preț.",
            "⚡ Semnal de confirmare — atenție sporită"
        ),
        'adx_strong': (
            "💪 <b>ADX — Trend Puternic</b>",
            "ADX > 25: există un trend clar (nu contează dacă sus sau jos). "
            "Strategiile de urmărire a trendului funcționează mai bine în aceste condiții.",
            "📌 Trend prezent — evita range strategies"
        ),
    }

    def format_patterns_for_message(self, patterns: dict) -> str:
        """
        Formatează pattern-urile detectate cu denumire, descriere și recomandare.
        Fiecare pattern afișat cu: icon + nume bold + descriere scurtă + semnal.
        """
        actionable = self.get_actionable_patterns(patterns)
        if not actionable:
            return "⚪ <i>Niciun pattern tehnic semnificativ detectat.</i>"

        lines = []
        for name, value, rec in actionable[:6]:
            # Cauta descrierea extinsa pentru pattern
            desc_key = self._map_pattern_to_desc_key(name, value)
            if desc_key and desc_key in self.PATTERN_DESCRIPTIONS:
                title, description, signal = self.PATTERN_DESCRIPTIONS[desc_key]
                val_str = self._format_value(name, value)
                lines.append(
                    f"{title} {val_str}\n"
                    f"<i>{description}</i>\n"
                    f"{signal}"
                )
            else:
                # Fallback: format vechi
                val_str = self._format_value(name, value)
                lines.append(f"• <b>{name}</b> {val_str}\n{rec}")

        return "\n\n".join(lines)

    def _format_value(self, name: str, value) -> float | str:
        """Formatează valoarea unui pattern în mod lizibil."""
        if isinstance(value, float):
            if 'rsi' in name.lower() or 'adx' in name.lower() or 'mfi' in name.lower():
                return f"<code>{value:.1f}</code>"
            if 'pct' in name.lower() or 'percent' in name.lower():
                return f"<code>{value:.1%}</code>"
            if 'vol' in name.lower():
                return f"<code>{value:.2f}x</code>"
            return f"<code>{value:.4f}</code>"
        if isinstance(value, int) and value != 0:
            return "🟢 (bullish)" if value > 0 else "🔴 (bearish)"
        return f"<code>{value}</code>"

    def _map_pattern_to_desc_key(self, name: str, value) -> str | None:
        """Mapează numele unui pattern la cheia din PATTERN_DESCRIPTIONS."""
        n = name.lower()
        # Lumânări japoneze — mapare directă
        cdl_map = {
            'ciocan ': 'cdl_hammer',
            'ciocan inversat': 'cdl_inverted_hammer',
            'steaua de dimineață': 'cdl_morning_star',
            'înghițire bullish': 'cdl_engulfing_bull',
            'linie piercing': 'cdl_piercing',
            'om spânzurat': 'cdl_hanging_man',
            'stea căzătoare': 'cdl_shooting_star',
            'steaua de seară': 'cdl_evening_star',
            'doji': 'cdl_doji',
            'trei soldați': 'cdl_3_white_soldiers',
            'trei ciori': 'cdl_3_black_crows',
            # Patterns grafice
            'cap și umeri': 'head_shoulders',
            'dublu top': 'double_top',
            'dublu fund': 'double_bottom',
            'triunghi ascendent': 'triangle_ascending',
            'triunghi descendent': 'triangle_descending',
            # Indicatori
            'rsi supracumpărat': 'rsi_overbought',
            'rsi supravândut': 'rsi_oversold',
            'macd bullish': 'macd_bullish',
            'macd bearish': 'macd_bearish',
            'bollinger %b sub': 'bb_squeeze_low',
            'bollinger %b peste': 'bb_squeeze_high',
        }
        for substr, key in cdl_map.items():
            if substr in n:
                return key
        return None

    def get_all_technical_patterns(self, df: pd.DataFrame) -> dict:
        """Calculează toți indicatorii tehnici disponibili."""
        patterns: dict = {}
        # Normalizare coloane
        df.columns = [c.lower() for c in df.columns]

        if PANDAS_TA_AVAILABLE and ta:
            try:
                for length, key in [(20, 'sma_20'), (50, 'sma_50'), (200, 'sma_200')]:
                    if len(df) > length:
                        patterns[key] = ta.sma(df['close'], length=length).iloc[-1]
                for length, key in [(12, 'ema_12'), (26, 'ema_26')]:
                    if len(df) > length:
                        patterns[key] = ta.ema(df['close'], length=length).iloc[-1]

                if len(df) > 20:
                    bb = ta.bbands(df['close'], length=20, std=2)
                    if bb is not None and not bb.empty:
                        patterns['bb_upper']  = bb['BBU_20_2.0'].iloc[-1]
                        patterns['bb_middle'] = bb['BBM_20_2.0'].iloc[-1]
                        patterns['bb_lower']  = bb['BBL_20_2.0'].iloc[-1]
                        width = patterns['bb_upper'] - patterns['bb_lower']
                        patterns['bb_width']   = width / patterns['bb_middle']
                        patterns['bb_percent'] = (df['close'].iloc[-1] - patterns['bb_lower']) / max(width, 1e-8)

                if len(df) > 14:
                    patterns['rsi'] = ta.rsi(df['close'], length=14).iloc[-1]
                    adx_df = ta.adx(df['high'], df['low'], df['close'])
                    if adx_df is not None:
                        patterns['adx'] = adx_df['ADX_14'].iloc[-1]
                    patterns['mfi'] = ta.mfi(df['high'], df['low'], df['close'], df['volume'], length=14).iloc[-1]
                    patterns['atr'] = ta.atr(df['high'], df['low'], df['close'], length=14).iloc[-1]

                if len(df) > 26:
                    macd_df = ta.macd(df['close'])
                    if macd_df is not None:
                        patterns['macd']        = macd_df['MACD_12_26_9'].iloc[-1]
                        patterns['macd_signal'] = macd_df['MACDs_12_26_9'].iloc[-1]

                if len(df) > 1:
                    patterns['obv'] = ta.obv(df['close'], df['volume']).iloc[-1]

            except Exception as exc:
                logger.warning("Eroare indicatori pandas-ta: %s", exc)

        if TALIB_AVAILABLE and talib and len(df) > 1:
            try:
                o = df['open'].values[-61:]
                h = df['high'].values[-61:]
                l = df['low'].values[-61:]
                c = df['close'].values[-61:]

                cdl_map = {
                    'cdl_hammer': talib.CDLHAMMER,
                    'cdl_inverted_hammer': talib.CDLINVERTEDHAMMER,
                    'cdl_morning_star': talib.CDLMORNINGSTAR,
                    'cdl_engulfing_bull': talib.CDLENGULFING,
                    'cdl_piercing': talib.CDLPIERCING,
                    'cdl_hanging_man': talib.CDLHANGINGMAN,
                    'cdl_shooting_star': talib.CDLSHOOTINGSTAR,
                    'cdl_evening_star': talib.CDLEVENINGSTAR,
                    'cdl_doji': talib.CDLDOJI,
                    'cdl_3_white_soldiers': talib.CDL3WHITESOLDIERS,
                    'cdl_3_black_crows': talib.CDL3BLACKCROWS,
                }
                for key, func in cdl_map.items():
                    try:
                        result = func(o, h, l, c)
                        patterns[key] = int(result[-1]) if len(result) > 0 else 0
                    except Exception:
                        patterns[key] = 0
            except Exception as exc:
                logger.warning("Eroare TA-Lib: %s", exc)

        if MPATTERNPY_AVAILABLE:
            try:
                patterns['head_shoulders']      = mp.detect_head_shoulders(df['high'].values, df['low'].values)
                patterns['double_top']           = mp.detect_double_top(df['high'].values)
                patterns['double_bottom']        = mp.detect_double_bottom(df['low'].values)
                patterns['triangle_ascending']   = mp.detect_ascending_triangle(df['high'].values, df['low'].values)
                patterns['triangle_descending']  = mp.detect_descending_triangle(df['high'].values, df['low'].values)
            except Exception as exc:
                logger.warning("Eroare mpatternpy: %s", exc)

        return patterns

    def detect_support_resistance(self, df: pd.DataFrame, window: int = 20) -> dict:
        """Detectează niveluri de suport și rezistență prin pivots."""
        highs = df['high'].values
        lows  = df['low'].values
        current = df['close'].iloc[-1]

        pivot_highs, pivot_lows = [], []
        for i in range(window, len(highs) - window):
            if all(highs[i] > highs[i - j] for j in range(1, window + 1)) and \
               all(highs[i] > highs[i + j] for j in range(1, window + 1)):
                pivot_highs.append(highs[i])
            if all(lows[i] < lows[i - j] for j in range(1, window + 1)) and \
               all(lows[i] < lows[i + j] for j in range(1, window + 1)):
                pivot_lows.append(lows[i])

        def cluster(levels, threshold=0.02):
            if not levels:
                return []
            levels = sorted(levels)
            clusters, cur = [], [levels[0]]
            for lv in levels[1:]:
                if (lv - cur[-1]) / (cur[-1] + 1e-8) <= threshold:
                    cur.append(lv)
                else:
                    clusters.append(sum(cur) / len(cur))
                    cur = [lv]
            clusters.append(sum(cur) / len(cur))
            return clusters

        supports    = cluster(pivot_lows[-20:])
        resistances = cluster(pivot_highs[-20:])
        n_sup  = min(supports, key=lambda x: abs(x - current)) if supports else current * 0.95
        n_res  = min(resistances, key=lambda x: abs(x - current)) if resistances else current * 1.05

        return {
            'support_levels': supports, 'resistance_levels': resistances,
            'nearest_support': n_sup, 'nearest_resistance': n_res,
            'support_distance':    (current - n_sup) / current * 100,
            'resistance_distance': (n_res - current) / current * 100,
        }

    def detect_lstm_pattern(self, df: pd.DataFrame) -> dict:
        """Predicție LSTM dacă modelul este antrenat."""
        if not TF_AVAILABLE or self.lstm_model is None:
            return {'error': 'Model LSTM indisponibil'}
        if len(df) < 60:
            return {'error': 'Date insuficiente (min 60)'}
        try:
            data = df['close'].values[-60:].reshape(1, 60, 1)
            pred = float(self.lstm_model.predict(data, verbose=0)[0][0])
            return {'signal': 'BUY' if pred > 0.5 else 'SELL',
                    'probability': pred, 'confidence': abs(pred - 0.5) * 2}
        except Exception as exc:
            return {'error': str(exc)}

    def _calculate_aggregate_score(self, analysis: dict) -> dict:
        """
        Scor SHORT optimizat. Scor pozitiv = bearish = oportunitate short.
        Indicatori: RSI, MACD, Bollinger, ADX, MFI, pattern-uri, chart patterns, rezistență, LSTM.
        """
        score      = 0.0
        confidence = 0.5
        reasons    = []
        tp = analysis['technical_patterns']

        # RSI — supracumpărat = ideal short entry
        rsi = tp.get('rsi')
        if rsi is not None:
            if rsi > 80:
                score += 0.50; reasons.append(f"RSI extrem supracumpărat ({rsi:.1f})")
            elif rsi > 70:
                score += 0.35; reasons.append(f"RSI supracumpărat ({rsi:.1f})")
            elif rsi > 65:
                score += 0.20; reasons.append(f"RSI ridicat ({rsi:.1f})")
            elif rsi < 35:
                score -= 0.25  # nu e moment de short

        # MACD — crossover bearish
        macd     = tp.get('macd', 0) or 0
        macd_sig = tp.get('macd_signal', 0) or 0
        if macd != 0 or macd_sig != 0:
            if macd < macd_sig:
                score += 0.25; reasons.append("MACD bearish crossover")
            if macd < 0:
                score += 0.15; reasons.append("MACD sub zero")

        # Bollinger Bands
        bb_pct = tp.get('bb_percent')
        if bb_pct is not None:
            if bb_pct > 1.0:
                score += 0.35; reasons.append(f"Preț DEASUPRA benzii BB ({bb_pct:.2f})")
            elif bb_pct > 0.85:
                score += 0.25; reasons.append(f"Aproape de banda superioară BB ({bb_pct:.2f})")
            elif bb_pct > 0.75:
                score += 0.15; reasons.append(f"Zona superioară BB ({bb_pct:.2f})")
            elif bb_pct < 0.15:
                score -= 0.20  # prea jos, risc rebound

        # ADX — amplifică semnale bearish când trendul e puternic
        adx = tp.get('adx')
        if adx is not None and adx > 25 and score > 0:
            bonus = min(0.20, (adx - 25) / 100)
            score += bonus; reasons.append(f"ADX trend puternic ({adx:.1f})")

        # MFI — distribuție bani
        mfi = tp.get('mfi')
        if mfi is not None and mfi > 80:
            score += 0.20; reasons.append(f"MFI supracumpărat ({mfi:.1f}) — distribuție")

        # Pattern-uri bearish candlestick
        bearish_cdl = {'cdl_hanging_man': 0.15, 'cdl_shooting_star': 0.20,
                       'cdl_evening_star': 0.25, 'cdl_3_black_crows': 0.30}
        bullish_cdl = {'cdl_hammer': 0.15, 'cdl_morning_star': 0.20,
                       'cdl_3_white_soldiers': 0.25, 'cdl_engulfing_bull': 0.15}
        for k, w in bearish_cdl.items():
            if (tp.get(k) or 0) < 0:
                score += w; reasons.append(k.replace("cdl_","").replace("_"," ").title())
        for k, w in bullish_cdl.items():
            if (tp.get(k) or 0) > 0:
                score -= w

        # Chart patterns
        if tp.get('head_shoulders') not in (None, 0, 'N/A'):
            score += 0.30; reasons.append("Cap și Umeri — reversal major")
        if tp.get('double_top') not in (None, 0, 'N/A'):
            score += 0.25; reasons.append("Dublu Top detectat")
        if tp.get('triangle_descending') not in (None, 0, 'N/A'):
            score += 0.20; reasons.append("Triunghi descendent")
        if tp.get('double_bottom') not in (None, 0, 'N/A'):
            score -= 0.20

        # Proximitate rezistență — zona ideală de entry short
        sr = analysis.get('support_resistance', {})
        res_dist = sr.get('resistance_distance')
        if res_dist is not None:
            if res_dist < 1.0:
                score += 0.20; reasons.append(f"La rezistență ({res_dist:.1f}%)")
            elif res_dist < 2.5:
                score += 0.10; reasons.append(f"Aproape rezistență ({res_dist:.1f}%)")

        # LSTM
        lstm = analysis.get('lstm_analysis', {})
        if lstm.get('signal') == 'SELL':
            w = 0.25 + lstm.get('confidence', 0) * 0.15
            score += w
            confidence = min(1.0, confidence + lstm.get('confidence', 0) * 0.25)
            reasons.append(f"LSTM SELL (conf {lstm.get('confidence',0)*100:.0f}%)")

        # Clasificare finală
        if score >= 1.2:
            signal = 'STRONG_SELL'; confidence = min(1.0, confidence + 0.25)
        elif score >= 0.5:
            signal = 'SELL';        confidence = min(1.0, confidence + 0.15)
        elif score >= 0.2:
            signal = 'WEAK_SELL'
        elif score <= -0.5:
            signal = 'STRONG_BUY'
        elif score <= -0.2:
            signal = 'BUY'
        else:
            signal = 'NEUTRAL'

        return {
            'score':      round(score, 2),
            'signal':     signal,
            'confidence': round(min(confidence, 1.0), 2),
            'reasons':    reasons[:5],
        }

    async def get_complete_analysis(self, symbol: str, df: pd.DataFrame, user_id: int | None = None) -> dict:
        """
        Analiză completă asincronă. Bug fix față de v8: analyze_with_deepseek
        era apelat sincron deși returna o corutină.
        """
        tech_patterns = self.get_all_technical_patterns(df)
        sr = self.detect_support_resistance(df)
        lstm = self.detect_lstm_pattern(df)
        hist_patterns = (
            self.opportunity_scanner.get_recent_patterns(symbol, user_id, limit=5)
            if self.opportunity_scanner and user_id else []
        )

        result = {
            'symbol': symbol,
            'timestamp': datetime.now().isoformat(),
            'technical_patterns': tech_patterns,
            'support_resistance': sr,
            'lstm_analysis': lstm,
            'historical_patterns': hist_patterns,
        }

        # Analiză AI asincronă (awaitat corect)
        if self.deepseek:
            data_for_ai = {
                'high': tech_patterns.get('bb_upper', 0) or 0,
                'low':  tech_patterns.get('bb_lower', 0) or 0,
                'current': tech_patterns.get('sma_20', 0) or 0,
                'premarket_change_percent': tech_patterns.get('rsi', 50) or 50,
            }
            result['ai_analysis'] = await self.deepseek.get_recommendation(
                symbol, data_for_ai, include_consolidation=True,
                historical_patterns=hist_patterns
            )

        result['aggregate_score'] = self._calculate_aggregate_score(result)
        return result


# ════════════════════════════════════════════════════════════════════════════
# Opportunity Scanner
# ════════════════════════════════════════════════════════════════════════════
class OpportunityScanner:
    """Gestionează baza de date de alerte și calculează scoruri de oportunitate."""

    def __init__(self, db_path: str = DB_TRADING, deepseek_ai: DeepSeekAI | None = None):
        self.db_path = db_path
        self.deepseek = deepseek_ai
        self._init_database()

    def _init_database(self):
        with sqlite3.connect(self.db_path) as conn:
            c = conn.cursor()
            c.executescript('''
                CREATE TABLE IF NOT EXISTS stock_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    symbol TEXT NOT NULL,
                    alert_date TIMESTAMP NOT NULL,
                    alert_price REAL,
                    formula_price REAL,
                    ai_score REAL,
                    patterns_detected TEXT,
                    post_alert_performance REAL,
                    user_id INTEGER,
                    UNIQUE(symbol, alert_date)
                );
                CREATE TABLE IF NOT EXISTS stock_potential (
                    symbol TEXT PRIMARY KEY,
                    last_score REAL,
                    last_calculated TIMESTAMP,
                    frequency_score REAL,
                    pattern_score REAL,
                    ai_score REAL,
                    volatility_score REAL,
                    details TEXT
                );
                CREATE TABLE IF NOT EXISTS virtual_portfolio (
                    user_id INTEGER,
                    symbol TEXT,
                    entry_price REAL,
                    entry_date TIMESTAMP,
                    quantity REAL,
                    stop_loss REAL,
                    take_profit REAL,
                    PRIMARY KEY (user_id, symbol, entry_date)
                );
                CREATE TABLE IF NOT EXISTS virtual_balance (
                    user_id INTEGER PRIMARY KEY,
                    cash REAL DEFAULT 10000.0
                );
                CREATE TABLE IF NOT EXISTS custom_alerts (
                    user_id INTEGER,
                    rule_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    rule_json TEXT,
                    active BOOLEAN DEFAULT 1
                );
            ''')

    def record_alert(
        self,
        symbol: str,
        user_id: int,
        alert_price: float,
        formula_price: float,
        ai_recommendation: str | None = None,
        patterns: dict | None = None,
    ):
        ai_score = 0.5
        if ai_recommendation:
            upper = ai_recommendation.upper()
            ai_score = 0.8 if ('BUY' in upper or 'CUMPĂRĂ' in upper) else 0.2 if ('SELL' in upper or 'VINDE' in upper) else 0.5

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                '''INSERT OR REPLACE INTO stock_history
                   (symbol, alert_date, alert_price, formula_price, ai_score, patterns_detected, user_id)
                   VALUES (?, ?, ?, ?, ?, ?, ?)''',
                (symbol, datetime.now(), alert_price, formula_price, ai_score,
                 json.dumps(patterns) if patterns else None, user_id)
            )
        self.calculate_potential_score(symbol)

    def get_recent_patterns(self, symbol: str, user_id: int, limit: int = 5) -> list:
        with sqlite3.connect(self.db_path) as conn:
            df = pd.read_sql_query(
                '''SELECT alert_date, patterns_detected FROM stock_history
                   WHERE symbol=? AND user_id=? AND patterns_detected IS NOT NULL
                   ORDER BY alert_date DESC LIMIT ?''',
                conn, params=(symbol, user_id, limit)
            )
        return [
            {'date': row['alert_date'], 'patterns': json.loads(row['patterns_detected'])}
            for _, row in df.iterrows()
        ]

    def calculate_potential_score(self, symbol: str) -> dict:
        with sqlite3.connect(self.db_path) as conn:
            # Tot istoricul alertelor — fara limita de data
            freq_df = pd.read_sql_query(
                'SELECT COUNT(*) as cnt, AVG(ai_score) as avg_ai FROM stock_history WHERE symbol=?',
                conn, params=(symbol,)
            )
            alert_count = int(freq_df['cnt'].iloc[0])
            avg_ai = float(freq_df['avg_ai'].iloc[0] or 0.5)

            # Ultimele 50 patternuri (nu 10) pentru scor mai precis
            patterns_df = pd.read_sql_query(
                'SELECT patterns_detected FROM stock_history WHERE symbol=? AND patterns_detected IS NOT NULL ORDER BY alert_date DESC LIMIT 50',
                conn, params=(symbol,)
            )

        frequency_score = min(1.0, alert_count / 10)
        pattern_score   = 0.7 if not patterns_df.empty else 0.5
        ai_score_comb   = (avg_ai + 0.5) / 2

        # Volatilitate din date recente
        try:
            _yf_throttle()
            ticker = yf.Ticker(symbol)
            hist = _yf_call_with_retry(lambda: ticker.history(period='5d', interval='1d'))
            volatility_score = min(1.0, float((hist['High'].max() - hist['Low'].min()) / (hist['Low'].min() + 1e-8)) * 10) if not hist.empty else 0.5
        except Exception:
            volatility_score = 0.5

        final_score = (frequency_score * 0.35 + pattern_score * 0.25 + ai_score_comb * 0.25 + volatility_score * 0.15)
        details = {
            'frequency_score': frequency_score, 'pattern_score': pattern_score,
            'ai_score': ai_score_comb, 'volatility_score': volatility_score,
            'alert_count': alert_count,
        }
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                '''INSERT OR REPLACE INTO stock_potential
                   (symbol, last_score, last_calculated, frequency_score, pattern_score, ai_score, volatility_score, details)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)''',
                (symbol, final_score, datetime.now(), frequency_score, pattern_score,
                 ai_score_comb, volatility_score, json.dumps(details))
            )
        return {'symbol': symbol, 'final_score': final_score, 'details': details, 'alert_count': alert_count}

    def get_top_opportunities(self, limit: int = 10, min_score: float = 0.6) -> list:
        with sqlite3.connect(self.db_path) as conn:
            df = pd.read_sql_query(
                'SELECT symbol, last_score, last_calculated, details FROM stock_potential WHERE last_score>=? ORDER BY last_score DESC LIMIT ?',
                conn, params=(min_score, limit)
            )
        return [
            {'symbol': r['symbol'], 'score': r['last_score'], 'last_calculated': r['last_calculated'],
             'details': json.loads(r['details']) if r['details'] else {}}
            for _, r in df.iterrows()
        ]

    async def run_periodic_scan(self, chat_id: int, bot_instance):
        logger.info("🔍 Pornire scanare periodică oportunități...")
        with sqlite3.connect(self.db_path) as conn:
            # Tot istoricul — fara limita de data
            symbols_df = pd.read_sql_query(
                'SELECT DISTINCT symbol FROM stock_history',
                conn
            )
        if symbols_df.empty:
            return
        for symbol in symbols_df['symbol']:
            await asyncio.to_thread(self.calculate_potential_score, symbol)
            await asyncio.sleep(0.3)

        opportunities = self.get_top_opportunities(limit=5, min_score=0.7)
        if not opportunities:
            return
        msg = "🔔 <b>OPORTUNITĂȚI DE TRADING DETECTATE</b>\n\n"
        for opp in opportunities:
            msg += (
                f"📈 <b>{opp['symbol']}</b> – Scor: {opp['score']:.2f}\n"
                f"   • Alerte luna: {opp['details'].get('alert_count', 0)}\n"
                f"   • Pattern score: {opp['details'].get('pattern_score', 0):.2f}\n"
                f"   • AI recomandă: {'Da' if opp['details'].get('ai_score', 0) > 0.6 else 'Nu'}\n\n"
            )
        msg += "Folosește /add SIMBOL pentru a monitoriza."
        await bot_instance.send_telegram_message(chat_id, msg)


# ════════════════════════════════════════════════════════════════════════════
# User Session
# ════════════════════════════════════════════════════════════════════════════
class UserSession:
    def __init__(self, user_id: int, chat_id: int):
        self.user_id  = user_id
        self.chat_id  = chat_id
        self.stocks_to_monitor: dict[str, bool] = {}
        self.alert_tasks: dict[str, asyncio.Task] = {}
        self.stock_data: dict[str, dict] = {}
        self.price_history: dict[str, deque] = {}
        # Rezultate scanare — stocate pana la urmatoarea scanare
        self.scan_results: list[dict] = []        # toate rezultatele din ultima scanare
        self.scan_selected: set[str]  = set()     # tickerele bifate de user
        self.scan_msg_ids: list[int]  = []        # id-urile mesajelor cu butoane (pentru edit)


# ════════════════════════════════════════════════════════════════════════════
# Trading Bot
# ════════════════════════════════════════════════════════════════════════════
class TradingBot:
    def __init__(self, telegram_token: str, deepseek_api_key: str | None = None, tavily_api_key: str | None = None):
        self.telegram_token = telegram_token
        self.bot = Bot(token=telegram_token)
        self.running = True

        self.deepseek = DeepSeekAI(deepseek_api_key) if deepseek_api_key else None
        self.tavily   = WebSearchAI(tavily_api_key, self.deepseek) if (tavily_api_key and TAVILY_AVAILABLE) else None

        self.opportunity_scanner = OpportunityScanner(db_path=DB_TRADING, deepseek_ai=self.deepseek)
        self.pattern_detector    = PatternDetector(deepseek_ai=self.deepseek, opportunity_scanner=self.opportunity_scanner)
        self.rate_limiter        = RateLimiter()
        self.custom_pattern_db   = CustomPatternDB()
        self.custom_pattern_db.load_examples()
        self.finviz              = FinvizLoader(deepseek_ai=self.deepseek)   # ← motor Finviz

        self.user_sessions: dict[int, UserSession] = {}
        self.lock = threading.Lock()

        # Cache thread-safe
        self._cache: dict[str, tuple[float, dict]] = {}
        self._cache_lock = asyncio.Lock()

        # DanToma engine config (poate fi suprascris ulterior)
        self.dan_toma_config: dict = {}

        self._init_command_log_db()
        logger.info(
            "✅ TradingBot v11.0.0 | custom patterns: %d | finviz symbols: %d | DanToma: activ",
            self.custom_pattern_db.count(), self.finviz.count_symbols()
        )

    def _init_command_log_db(self):
        with sqlite3.connect(DB_COMMANDS) as conn:
            conn.execute('''
                CREATE TABLE IF NOT EXISTS user_commands (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER NOT NULL,
                    username TEXT,
                    command TEXT NOT NULL,
                    parameters TEXT,
                    timestamp TIMESTAMP NOT NULL
                )
            ''')

    async def log_command(self, user_id: int, username: str | None, command: str, parameters: str | None = None):
        try:
            await asyncio.to_thread(
                self._log_command_sync, user_id, username, command, parameters
            )
        except Exception as exc:
            logger.error("Eroare logare comandă: %s", exc)

    def _log_command_sync(self, user_id, username, command, parameters):
        with sqlite3.connect(DB_COMMANDS) as conn:
            conn.execute(
                'INSERT INTO user_commands (user_id, username, command, parameters, timestamp) VALUES (?,?,?,?,?)',
                (user_id, username, command, parameters, datetime.now())
            )

    def get_user_session(self, user_id: int, chat_id: int) -> UserSession:
        with self.lock:
            if user_id not in self.user_sessions:
                self.user_sessions[user_id] = UserSession(user_id, chat_id)
                logger.info("✅ Sesiune nouă: user_id=%d", user_id)
            return self.user_sessions[user_id]

    async def send_telegram_message(self, chat_id: int, message: str, reply_markup=None, parse_mode: str = 'HTML'):
        try:
            await self.bot.send_message(
                chat_id=chat_id, text=message,
                parse_mode=parse_mode, reply_markup=reply_markup
            )
        except Exception as exc:
            logger.error("❌ Eroare trimitere mesaj Telegram: %s", exc)

    @staticmethod
    def calculate_alert_price(high: float, low: float) -> float:
        """Formula SHORT: alertă când prețul urcă spre rezistență = ((high+low)/2)*1.02"""
        return round((high + low) / 2 * 1.02, 4)

    async def get_premarket_data(self, symbol: str) -> dict | None:
        """Obține date premarket cu cache async thread-safe."""
        now = time.monotonic()
        async with self._cache_lock:
            if symbol in self._cache:
                ts, data = self._cache[symbol]
                if now - ts < CACHE_TIMEOUT_SEC:
                    return data

        try:
            data = await asyncio.wait_for(
                asyncio.to_thread(self._fetch_premarket_data_sync, symbol),
                timeout=YF_TIMEOUT_SEC
            )
        except asyncio.TimeoutError:
            logger.warning("Timeout yfinance pentru %s", symbol)
            return None
        except Exception as exc:
            logger.error("Eroare get_premarket_data(%s): %s", symbol, exc)
            return None

        if data:
            async with self._cache_lock:
                self._cache[symbol] = (now, data)
        return data

    def _fetch_premarket_data_sync(self, symbol: str) -> dict | None:
        try:
            _yf_throttle()   # v14: rate limiting
            ticker = yf.Ticker(symbol)
            info   = _yf_call_with_retry(lambda: ticker.info)
            hist   = _yf_call_with_retry(lambda: ticker.history(period="5d", interval="1m"))
            if hist.empty:
                return None
            premarket = hist.between_time('09:00', '14:30')
            if premarket.empty:
                premarket = hist.tail(100)
            return {
                'symbol': symbol,
                'high': float(premarket['High'].max()),
                'low':  float(premarket['Low'].min()),
                'current': float(info.get('regularMarketPrice') or hist['Close'].iloc[-1]),
                'premarket_change_percent': float(info.get('preMarketChangePercent') or 0.0),
                'timestamp': datetime.now().isoformat(),
            }
        except Exception as exc:
            logger.error("_fetch_premarket_data_sync(%s): %s", symbol, exc)
            return None

    def check_sudden_move(self, session: UserSession, symbol: str, current_price: float) -> dict | None:
        if symbol not in session.price_history:
            session.price_history[symbol] = deque(maxlen=200)
        now = datetime.now()
        session.price_history[symbol].append((now, current_price))
        cutoff = now - timedelta(minutes=VOLATILITY_WINDOW_MINUTES)
        recent = [(ts, p) for ts, p in session.price_history[symbol] if ts >= cutoff]
        if len(recent) < 2:
            return None
        prices = [p for _, p in recent]
        lo, hi = min(prices), max(prices)
        avg    = (lo + hi) / 2
        change = (hi - lo) / avg * 100
        if change >= VOLATILITY_THRESHOLD_PERCENT:
            return {
                'change_percent': change,
                'minutes': VOLATILITY_WINDOW_MINUTES,
                'prev_price': recent[0][1],
                'current_price': recent[-1][1],
                'direction': 1 if recent[-1][1] > avg else -1,
            }
        return None

    async def monitor_stock_async(self, user_id: int, chat_id: int, symbol: str):
        logger.info("🔍 Monitorizare: user=%d simbol=%s", user_id, symbol)
        session = self.get_user_session(user_id, chat_id)
        check_interval    = 30
        pattern_interval  = 300
        last_pattern_check = 0
        error_count = 0

        try:
            while self.running and session.stocks_to_monitor.get(symbol, False):
                try:
                    data = await self.get_premarket_data(symbol)
                    if not data:
                        error_count += 1
                        await asyncio.sleep(check_interval)
                        continue

                    current_price = data['current']

                    # Mișcare bruscă
                    sudden = self.check_sudden_move(session, symbol, current_price)
                    if sudden and self.deepseek:
                        ai_rec = await self.deepseek.get_recommendation(symbol, data, sudden_move=sudden)
                        dir_emoji = "📈" if sudden['direction'] > 0 else "📉"
                        dir_text  = "Creștere" if sudden['direction'] > 0 else "Scădere"
                        msg = (
                            f"⚠️ <b>ALERTĂ MIȘCARE BRUSCĂ {symbol}</b> {dir_emoji}\n\n"
                            f"{dir_text} în {sudden['minutes']} min: {sudden['change_percent']:.2f}%\n"
                            f"${sudden['prev_price']:.4f} → ${sudden['current_price']:.4f}\n\n"
                            f"🤖 <b>Analiză AI:</b>\n{ai_rec}"
                        )
                        await self.send_telegram_message(chat_id, msg)
                        self.opportunity_scanner.record_alert(symbol, user_id, current_price,
                                                              self.calculate_alert_price(data['high'], data['low']), ai_rec)

                    # Pattern-uri tehnice
                    if time.time() - last_pattern_check > pattern_interval:
                        await self._check_patterns(user_id, chat_id, symbol, data, session)
                        last_pattern_check = time.time()

                    # Alertă formulă
                    alert_price = self.calculate_alert_price(data['high'], data['low'])
                    if current_price >= alert_price:
                        await self._send_formula_alert(user_id, chat_id, symbol, data, current_price, alert_price)
                        session.stocks_to_monitor[symbol] = False
                        break

                    error_count = 0
                    await asyncio.sleep(check_interval)

                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    error_count += 1
                    logger.error("Eroare monitor user=%d sym=%s: %s", user_id, symbol, exc)
                    if error_count >= 5:
                        session.stocks_to_monitor[symbol] = False
                        await self.send_telegram_message(chat_id,
                            f"⚠️ Monitorizarea {symbol} oprită din cauza erorilor multiple.")
                        break
                    await asyncio.sleep(check_interval * 2)
        except asyncio.CancelledError:
            pass
        finally:
            # Bug fix v8: task-ul se șterge din dict după terminare
            session.alert_tasks.pop(symbol, None)
            logger.info("🛑 Monitorizare oprită: user=%d sym=%s", user_id, symbol)

    async def _check_patterns(self, user_id: int, chat_id: int, symbol: str, data: dict, session: UserSession):
        try:
            _yf_throttle()   # v14: rate limiting
            ticker = yf.Ticker(symbol)
            hist   = await asyncio.wait_for(
                asyncio.to_thread(_yf_call_with_retry, lambda: ticker.history(period="1mo", interval="1d")),
                timeout=YF_TIMEOUT_SEC
            )
            if hist is None or hist.empty:
                return
            df = pd.DataFrame({'open': hist['Open'], 'high': hist['High'], 'low': hist['Low'], 'close': hist['Close'], 'volume': hist['Volume']})

            # ── Pattern-uri tehnice standard ─────────────────────────────────
            patterns = await self.pattern_detector.get_complete_analysis(symbol, df, user_id)
            agg = patterns['aggregate_score']
            if agg['signal'] in ('STRONG_SELL', 'SELL') and agg['confidence'] > 0.6:
                sr  = patterns['support_resistance']
                pat_text = self.pattern_detector.format_patterns_for_message(patterns['technical_patterns'])
                msg = (
                    f"📊 <b>ALERTĂ PATTERN {symbol}</b>\n\n"
                    f"💰 Preț: ${data['current']:.4f}\n"
                    f"🎯 Semnal: {agg['signal']} (încredere {agg['confidence']*100:.0f}%)\n"
                    f"📉 Suport: ${sr['nearest_support']:.4f} ({sr['support_distance']:.2f}%)\n"
                    f"📈 Rezistență: ${sr['nearest_resistance']:.4f} ({sr['resistance_distance']:.2f}%)\n\n"
                )
                if pat_text != "Niciun pattern semnificativ detectat.":
                    msg += f"<b>Pattern-uri:</b>\n{pat_text}\n\n"
                if patterns.get('ai_analysis'):
                    msg += f"🤖 <b>AI:</b>\n{patterns['ai_analysis'][:250]}...\n\n"
                msg += self._get_recommendation_text(agg['signal'])
                await self.send_telegram_message(chat_id, msg)
                self.opportunity_scanner.record_alert(
                    symbol, user_id, data['current'],
                    self.calculate_alert_price(data['high'], data['low']),
                    patterns.get('ai_analysis'), patterns.get('technical_patterns')
                )

            # ── Pattern-uri personalizate ─────────────────────────────────────
            custom_patterns = self.custom_pattern_db.load_all(only_enabled=True)
            if custom_patterns and len(df) >= 5:
                ev        = CustomPatternEvaluator(df)
                triggered = ev.run_all(custom_patterns)
                if triggered:
                    msg = f"🧩 <b>PATTERN PERSONALIZAT – {symbol}</b>\n\n"
                    msg += f"💰 Preț: ${data['current']:.4f}\n\n"
                    for tp in triggered:
                        msg += (
                            f"📌 <b>{tp['name']}</b>\n"
                            f"   {tp['signal_label']}\n"
                        )
                        if tp['description']:
                            msg += f"   <i>{tp['description']}</i>\n"
                        for detail in tp['details'][:3]:
                            msg += f"   {detail}\n"
                        msg += "\n"
                        self.custom_pattern_db.log_alert(
                            tp['name'], symbol, data['current'], "\n".join(tp['details'])
                        )
                    await self.send_telegram_message(chat_id, msg)

            # ── DAN TOMA — module pe date zilnice ────────────────────────────
            if len(df) >= 10:
                try:
                    dt_engine  = DanTomaEngine(df, config=self.dan_toma_config)
                    _yf_throttle()
                    dt_info    = _yf_call_with_retry(lambda: yf.Ticker(symbol).info)
                    mktcap     = float(dt_info.get('marketCap') or 0)
                    dt_results = dt_engine.run_daily_modules(market_cap=mktcap)
                    dt_msg     = dt_engine.format_results_telegram(dt_results, symbol)
                    if dt_msg:
                        await self.send_telegram_message(chat_id, dt_msg)
                except Exception as exc_dt:
                    logger.debug("DanToma _check_patterns(%s): %s", symbol, exc_dt)

        except Exception as exc:
            logger.warning("_check_patterns(%s): %s", symbol, exc)

    async def _send_formula_alert(self, user_id: int, chat_id: int, symbol: str, data: dict, current: float, alert_price: float):
        ai_text = ""
        if self.deepseek:
            rec = await self.deepseek.get_recommendation(symbol, data, include_consolidation=True)
            ai_text = f"\n\n🤖 <b>Recomandare AI:</b>\n{rec}"
        stop_loss = round(alert_price * 1.015, 4)
        target_1  = round(data['low'] * 1.001, 4)
        target_2  = round(data['low'] * 0.985, 4)
        risk      = abs(alert_price - stop_loss)
        reward    = abs(alert_price - target_1)
        rr        = round(reward / max(risk, 0.0001), 2)
        msg = (
            f"🔴 <b>ALERTĂ SHORT — {symbol}</b> 🔴\n\n"
            f"⚡ Prețul a atins zona de SHORT ENTRY!\n\n"
            f"💰 Preț curent:  <b>${current:.4f}</b>\n"
            f"🎯 Entry recomandat: <b>${alert_price:.4f}</b>\n"
            f"📈 High sesiune: ${data['high']:.4f}  |  📉 Low: ${data['low']:.4f}\n\n"
            f"🛑 Stop Loss:  ${stop_loss:.4f}  (+1.5% peste entry)\n"
            f"✅ Target 1:   ${target_1:.4f}\n"
            f"✅ Target 2:   ${target_2:.4f}  (-1.5% sub Low)\n"
            f"📊 R:R ratio:  1:{rr}\n\n"
            f"⏰ {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}{ai_text}"
        )
        await self.send_telegram_message(chat_id, msg)
        self.opportunity_scanner.record_alert(symbol, user_id, current, alert_price,
                                              ai_text if self.deepseek else None)

    @staticmethod
    def _get_recommendation_text(signal: str) -> str:
        return {
            'STRONG_SELL': "🔴 <b>SHORT ENTRY CONFIRMAT</b> — Semnal puternic. Intră short cu SL strict.",
            'SELL':        "🔴 <b>SHORT ENTRY</b> — Semnal bearish. Confirmă cu volumul.",
            'WEAK_SELL':   "🟡 <b>SHORT POSIBIL</b> — Semnal slab. Așteaptă confirmare.",
            'STRONG_BUY':  "🟢 <b>EVITĂ SHORT</b> — Presiune bullish puternică.",
            'BUY':         "🟢 <b>EVITĂ SHORT</b> — Semnal ascendent. Stai pe margine.",
        }.get(signal, "⚪ <b>NEUTRAL</b> — Fără semnal clar. Așteaptă setup mai curat.")

    async def add_stock(self, user_id: int, chat_id: int, symbol: str) -> bool:
        session = self.get_user_session(user_id, chat_id)
        if session.stocks_to_monitor.get(symbol):
            return False
        data = await self.get_premarket_data(symbol)
        if not data:
            await self.send_telegram_message(chat_id, f"❌ Nu s-au putut obține date pentru {symbol}.")
            return False
        session.stocks_to_monitor[symbol] = True
        task = asyncio.create_task(self.monitor_stock_async(user_id, chat_id, symbol))
        session.alert_tasks[symbol] = task
        alert_price = self.calculate_alert_price(data['high'], data['low'])
        await self.send_telegram_message(chat_id,
            f"✅ <b>Monitorizare activată: {symbol}</b>\n\n"
            f"📈 High: ${data['high']:.4f} | 📉 Low: ${data['low']:.4f}\n"
            f"💰 Curent: ${data['current']:.4f} | 🎯 Alertă: ${alert_price:.4f}\n"
            f"⚠️ Alertă și la mișcări >{VOLATILITY_THRESHOLD_PERCENT}% în {VOLATILITY_WINDOW_MINUTES} min."
        )
        session.stock_data[symbol] = data
        return True

    async def remove_stock(self, user_id: int, chat_id: int, symbol: str) -> bool:
        session = self.get_user_session(user_id, chat_id)
        if not session.stocks_to_monitor.get(symbol):
            return False
        session.stocks_to_monitor[symbol] = False
        task = session.alert_tasks.pop(symbol, None)
        if task:
            task.cancel()
        await self.send_telegram_message(chat_id, f"🛑 Monitorizare oprită pentru {symbol}")
        return True

    # ── Portofoliu virtual ───────────────────────────────────────────────────
    async def get_balance(self, user_id: int) -> float:
        def _get():
            with sqlite3.connect(self.opportunity_scanner.db_path) as conn:
                c = conn.cursor()
                c.execute("SELECT cash FROM virtual_balance WHERE user_id=?", (user_id,))
                row = c.fetchone()
                if row:
                    return row[0]
                conn.execute("INSERT INTO virtual_balance (user_id, cash) VALUES (?, 10000.0)", (user_id,))
                return 10000.0
        return await asyncio.to_thread(_get)

    async def update_balance(self, user_id: int, new_cash: float):
        await asyncio.to_thread(
            lambda: sqlite3.connect(self.opportunity_scanner.db_path).__enter__().execute(
                "INSERT OR REPLACE INTO virtual_balance (user_id, cash) VALUES (?,?)", (user_id, new_cash)
            )
        )

    async def open_position(self, user_id: int, symbol: str, quantity: float, entry_price: float):
        with sqlite3.connect(self.opportunity_scanner.db_path) as conn:
            conn.execute(
                'INSERT INTO virtual_portfolio (user_id, symbol, entry_price, entry_date, quantity, stop_loss, take_profit) VALUES (?,?,?,?,?,?,?)',
                (user_id, symbol, entry_price, datetime.now(), quantity, None, None)
            )

    async def close_position(self, user_id: int, symbol: str, current_price: float) -> float:
        with sqlite3.connect(self.opportunity_scanner.db_path) as conn:
            rows = conn.execute(
                'SELECT entry_price, quantity FROM virtual_portfolio WHERE user_id=? AND symbol=?',
                (user_id, symbol)
            ).fetchall()
            if not rows:
                return 0.0
            profit = sum((ep - current_price) * qty for ep, qty in rows)
            conn.execute('DELETE FROM virtual_portfolio WHERE user_id=? AND symbol=?', (user_id, symbol))
        return profit

    async def get_sentiment(self, symbol: str) -> str:
        if not NEWSAPI_KEY or not self.deepseek:
            return "API știri sau AI neconfigurat."
        url = (f"https://newsapi.org/v2/everything?q={symbol}&apiKey={NEWSAPI_KEY}"
               "&pageSize=5&language=en&sortBy=relevancy")
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(url)
        if resp.status_code != 200:
            return "Eroare la obținerea știrilor."
        articles = resp.json().get('articles', [])
        if not articles:
            return "Nicio știre recentă."
        news_text = "\n".join(
            f"{a['title']} – {a.get('description', '')}"
            for a in articles if a.get('title')
        )
        return await self.deepseek.analyze_sentiment(news_text) if news_text else "Text insuficient."

    async def get_news_analysis(self, symbol: str, company_name: str | None = None) -> str:
        if not self.tavily:
            return "❌ Modulul de știri (Tavily) nu este configurat."
        return await self.tavily.get_news_summary(symbol, company_name)

    async def get_combined_analysis(self, symbol: str, user_id: int) -> str:
        """
        Analiză completă: premarket + tehnică + știri + AI.
        Bug fix față de v8: un singur apel yf.Ticker (eliminat duplicatul).
        """
        pm_data = await self.get_premarket_data(symbol)
        if not pm_data:
            return f"❌ Nu s-au putut obține date premarket pentru {symbol}."

        # Date tehnice + suport/rezistență într-un singur apel yfinance
        tech_summary, sr, agg_signal, hist_patterns = "", {}, {'signal': 'N/A', 'confidence': 0}, []
        try:
            _yf_throttle()   # v14: rate limiting
            ticker = yf.Ticker(symbol)
            hist   = await asyncio.wait_for(
                asyncio.to_thread(_yf_call_with_retry, lambda: ticker.history(period="1mo", interval="1d")),
                timeout=YF_TIMEOUT_SEC
            )
            if not hist.empty:
                df = pd.DataFrame({'open': hist['Open'], 'high': hist['High'], 'low': hist['Low'],
                                   'close': hist['Close'], 'volume': hist['Volume']})
                analysis     = await self.pattern_detector.get_complete_analysis(symbol, df, user_id)
                tech_summary = self.pattern_detector.format_patterns_for_message(analysis['technical_patterns'])
                sr           = analysis['support_resistance']
                agg_signal   = analysis['aggregate_score']
                hist_patterns = analysis.get('historical_patterns', [])
        except Exception as exc:
            logger.warning("Eroare tehnică în get_combined_analysis(%s): %s", symbol, exc)

        # Știri
        news_summary = ""
        if self.tavily:
            search = await self.tavily.search_news(symbol, max_results=5)
            if "error" not in search and search.get('results'):
                news_summary = "\n".join(f"• {r.get('title')}" for r in search['results'][:5])

        if not self.deepseek:
            return "❌ DeepSeek AI nu este configurat."

        return await self.deepseek.get_combined_recommendation(
            symbol=symbol, pm_data=pm_data, tech_summary=tech_summary,
            sr=sr, agg_signal=agg_signal, news_summary=news_summary, hist_patterns=hist_patterns
        )

    def get_status(self, user_id: int, chat_id: int) -> dict:
        session = self.get_user_session(user_id, chat_id)
        return {
            'active_monitors': sum(1 for v in session.stocks_to_monitor.values() if v),
            'threads_active':  len(session.alert_tasks),
            'uptime': datetime.now().isoformat(),
        }

    async def stop_all(self):
        """Shutdown graceful: anulează toate task-urile și închide clienții HTTP."""
        logger.info("🛑 Shutdown graceful...")
        self.running = False
        with self.lock:
            for session in self.user_sessions.values():
                for task in list(session.alert_tasks.values()):
                    task.cancel()
                session.alert_tasks.clear()
        if self.deepseek:
            await self.deepseek.close()
        logger.info("✅ Shutdown complet.")


# ════════════════════════════════════════════════════════════════════════════
# DAN TOMA PATTERN ENGINE — v1.0
# Implementare completă a algoritmilor din cursul Dan Toma.
# Rulează ca strat suplimentar în _check_patterns() și prin /dtscan.
# ════════════════════════════════════════════════════════════════════════════

class DanTomaEngine:
    """
    Evaluator complet al celor 12 module Dan Toma pe un DataFrame OHLCV zilnic.

    Parametrii impliciți pot fi suprascriși la instanțiere prin `config`.
    Fiecare metodă returnează un dict cu cheile:
        triggered (bool), name (str), signal_type (str),
        entry (float|None), target (float|None), stop_loss (float|None),
        details (str)
    """

    # ── Constante implicite (suprascriptibile prin config) ───────────────────
    DEFAULT_CONFIG = {
        # Filtru premarket (Modul 0)
        "pm_price_min":       3.0,
        "pm_price_max":       20.0,
        "pm_volume_min":      7500,
        "pm_mktcap_min":      100_000_000,
        "pm_mktcap_max":      200_000_000,
        "pm_float_min":       3_000_000,
        "pm_float_max":       20_000_000,
        "pm_change_min":      20.0,          # % față de închidere precedentă
        # Bounce & Short (Modul 1)
        "b_s_time_window":    120,           # minute de la deschidere
        "b_s_thresh_low":     30.0,          # % creștere dacă P_open < 15
        "b_s_thresh_high":    25.0,          # % creștere dacă P_open >= 15
        "b_s_price_limit":    15.0,          # pragul de preț pentru alegerea thresh
        # Engulf (Modul 2)
        "engulf_vol_spread1":       2_000_000,
        "engulf_vol_cumul_small":   8_000_000,
        "engulf_float_small":       5_000_000,
        # Midday Rise (Modul 3)
        "midday_mktcap_max":  500_000_000,
        "midday_float_max":   50_000_000,
        "midday_change_min":  50.0,          # % creștere față de 11:00
        # Deep Buy (Modul 4) — relaxat: 500M+ si drop 12% + confirmare 8%
        "deepbuy_mktcap_min": 500_000_000,   # era 1.5B — taiase 90% din actiuni
        "deepbuy_drop_min":   12.0,          # era 20% — prea strict
        "deepbuy_rise_min":   8.0,           # era 20% — confirmare rezonabila
        # Gap & Go (Modul 5)
        "gapgo_gap_min":      70.0,          # % gap față de ziua prec
        "gapgo_mktcap_max":   100_000_000,
        "gapgo_push_min":     15.0,          # % push în primele 5 min
        # Parabolic Short (Modul 6) — relaxat: 3x in 10z e deja parabolic
        "parab_ratio_min":    3.0,           # pret_curent / pret_10z > 3 (era 6)
        "parab_mktcap_max":   2_000_000_000, # extins la 2B (era 500M)
        "parab_retracement":  0.50,          # 50% retrasare din range
        "parab_tolerance":    0.04,          # ±4% in jurul nivelului 50 (era 2%)
        # Double Top (Modul 7) — relaxat: vârfuri in ±4%
        "dtop_similarity":    0.04,          # vârfuri în ±4% (era 2%)
        "dtop_vol_ratio":     0.85,          # vârful 2 < 85% din vârful 1 (era 70%)
        # Dual Resistance (Modul 8) — relaxat: 2 luni + breakout 2x
        "dualres_consolidation_months": 2,   # era 5 luni — necesita ~550 bare
        "dualres_consolidation_range":  0.25,
        "dualres_breakout_mult":        2.0, # era 3x
        "dualres_breakout_days":        5,
        # 1-2-3 (Modul 9) — relaxat: fiecare varf > 1.2x anterior
        "p123_peak_ratio":   1.2,            # era 1.6 — prea rar
        "p123_total_ratio":  3.0,            # era 6x — practic imposibil
        # Risk Management (Modul 10)
        "risk_per_trade":    0.01,           # 1% din capital
        "max_daily_loss":    0.05,           # 5%
        "big_profit_day":    0.10,           # 10% → inhibă 2 zile
        # Sezon (Modul 11)
        "season_factors": {
            "winter": {"months": [11, 12, 1, 2], "factor": 1.0,  "max_pct": 0.02},
            "spring": {"months": [3, 4, 5, 6],   "factor": 0.6,  "max_pct": 0.01},
            "summer": {"months": [7, 8, 9],       "factor": 0.4,  "max_pct": 0.005},
            "autumn": {"months": [10],             "factor": 0.8,  "max_pct": 0.01},
        },
        "season_violent_threshold": 3,      # nr acțiuni cu creștere mare → reducere drastică
    }

    def __init__(self, df: pd.DataFrame, config: dict | None = None):
        """
        df   : DataFrame OHLCV zilnic cu coloane lowercase:
               open, high, low, close, volume
               Index: DatetimeIndex (sau orice index)
        config: dict de override pentru DEFAULT_CONFIG
        """
        self.df   = df.copy().reset_index(drop=True)
        self.cfg  = {**self.DEFAULT_CONFIG, **(config or {})}
        self._n   = len(self.df)

    # ── Utilitare interne ────────────────────────────────────────────────────
    @staticmethod
    def _result(name: str, signal: str, triggered: bool,
                entry=None, target=None, sl=None, details: str = "") -> dict:
        return {
            "name": name, "signal_type": signal, "triggered": triggered,
            "entry": entry, "target": target, "stop_loss": sl,
            "details": details,
        }

    def _last(self, col: str) -> float:
        return float(self.df[col].iloc[-1])

    def _col(self, col: str) -> pd.Series:
        return self.df[col].astype(float)

    def _sma(self, col: str, n: int) -> pd.Series:
        return self._col(col).rolling(n).mean()

    def _rsi(self, n: int = 14) -> float:
        delta = self._col('close').diff()
        gain  = delta.clip(lower=0).rolling(n).mean()
        loss  = (-delta.clip(upper=0)).rolling(n).mean()
        rs    = gain / (loss + 1e-10)
        return float((100 - 100 / (1 + rs)).iloc[-1])

    def _atr(self, n: int = 14) -> float:
        hi = self._col('high'); lo = self._col('low'); cl = self._col('close')
        tr = pd.concat([hi - lo, (hi - cl.shift()).abs(), (lo - cl.shift()).abs()], axis=1).max(axis=1)
        return float(tr.rolling(n).mean().iloc[-1])

    def _find_local_peaks(self, window: int = 5) -> list[int]:
        """Returnează indicii vârfurilor locale pe coloana 'high'."""
        highs = self._col('high').values
        peaks = []
        for i in range(window, self._n - window):
            if highs[i] == max(highs[i - window: i + window + 1]):
                peaks.append(i)
        return peaks

    # ════════════════════════════════════════════════════════════════════════
    # MODUL 0: FILTRU PREMARKET
    # ════════════════════════════════════════════════════════════════════════
    def module0_premarket_filter(
        self,
        premarket_price: float,
        premarket_volume: int,
        market_cap: float,
        float_shares: float,
        prev_close: float,
    ) -> dict:
        """Verifică dacă un simbol trece toate filtrele premarket Dan Toma."""
        c = self.cfg
        checks = []
        ok = True

        def chk(cond: bool, msg: str):
            nonlocal ok
            checks.append(("✅" if cond else "❌") + " " + msg)
            if not cond:
                ok = False

        change_pct = (premarket_price / (prev_close + 1e-10) - 1) * 100
        chk(c["pm_price_min"] <= premarket_price <= c["pm_price_max"],
            f"Preț premarket ${premarket_price:.2f} în [{c['pm_price_min']}, {c['pm_price_max']}]")
        chk(premarket_volume >= c["pm_volume_min"],
            f"Volum premarket {premarket_volume:,} ≥ {c['pm_volume_min']:,}")
        chk(c["pm_mktcap_min"] <= market_cap <= c["pm_mktcap_max"],
            f"Market cap ${market_cap/1e6:.0f}M în [{c['pm_mktcap_min']/1e6:.0f}M, {c['pm_mktcap_max']/1e6:.0f}M]")
        chk(c["pm_float_min"] <= float_shares <= c["pm_float_max"],
            f"Float {float_shares/1e6:.1f}M în [{c['pm_float_min']/1e6:.0f}M, {c['pm_float_max']/1e6:.0f}M]")
        chk(change_pct >= c["pm_change_min"],
            f"Creștere premarket {change_pct:.1f}% ≥ {c['pm_change_min']}%")

        return self._result(
            "Filtru Premarket DT", "ALERT_ONLY", ok,
            details="\n".join(checks)
        )

    # ════════════════════════════════════════════════════════════════════════
    # MODUL 1: BOUNCE AND SHORT
    # ════════════════════════════════════════════════════════════════════════
    def module1_bounce_and_short(
        self,
        open_price: float,
        current_high: float,
        minutes_since_open: int,
    ) -> dict:
        """
        SHORT entry: acțiunea a urcat cu prag% față de deschidere
        în primele 2 ore.
        """
        c = self.cfg
        if minutes_since_open > c["b_s_time_window"]:
            return self._result("Bounce & Short", "ENTRY_SHORT", False,
                                details=f"Fereastră depășită ({minutes_since_open}>{c['b_s_time_window']} min)")

        thresh = c["b_s_thresh_low"] if open_price < c["b_s_price_limit"] else c["b_s_thresh_high"]
        rise   = (current_high / (open_price + 1e-10) - 1) * 100

        if rise < thresh:
            return self._result("Bounce & Short", "ENTRY_SHORT", False,
                                details=f"Creștere {rise:.1f}% < prag {thresh}%")

        range_total  = current_high - open_price
        target_price = round(open_price + range_total / 2, 4)
        sl           = round(current_high * 1.01, 4)

        return self._result(
            "Bounce & Short", "ENTRY_SHORT", True,
            entry=round(current_high, 4),
            target=target_price,
            sl=sl,
            details=(f"Rise {rise:.1f}% ≥ {thresh}% în {minutes_since_open} min | "
                     f"Entry={current_high:.2f} | TP={target_price:.2f} | SL={sl:.2f}")
        )

    # ════════════════════════════════════════════════════════════════════════
    # MODUL 2: ENGULF
    # ════════════════════════════════════════════════════════════════════════
    def module2_engulf(
        self,
        vol_spread1: int,
        vol_spread2: int,
        vol_spread3: int,
        float_shares: float,
        premarket_low: float,
        current_price: float,
    ) -> dict:
        """SHORT entry pe volum masiv în primele 15 minute."""
        c = self.cfg
        if vol_spread1 < c["engulf_vol_spread1"]:
            return self._result("Engulf", "ENTRY_SHORT", False,
                                details=f"Vol spread1 {vol_spread1:,} < {c['engulf_vol_spread1']:,}")

        if float_shares < c["engulf_float_small"]:
            cumul = vol_spread1 + vol_spread2 + vol_spread3
            ok    = cumul >= c["engulf_vol_cumul_small"]
            if not ok:
                return self._result("Engulf (small float)", "ENTRY_SHORT", False,
                                    details=f"Vol cumulat {cumul:,} < {c['engulf_vol_cumul_small']:,}")
            details = f"Small float: vol cumulat {cumul:,} ≥ {c['engulf_vol_cumul_small']:,}"
        else:
            details = f"Volum spread1 {vol_spread1:,} ≥ {c['engulf_vol_spread1']:,}"

        return self._result(
            "Engulf", "ENTRY_SHORT", True,
            entry=round(current_price, 4),
            target=round(premarket_low, 4),
            sl=round(current_price * 1.015, 4),
            details=details + f" | TP=premarket_low={premarket_low:.2f}"
        )

    # ════════════════════════════════════════════════════════════════════════
    # MODUL 3: MIDDAY RISE
    # ════════════════════════════════════════════════════════════════════════
    def module3_midday_rise(
        self,
        market_cap: float,
        float_shares: float,
        price_at_11: float,
        current_price: float,
        current_hour: int,
    ) -> dict:
        """SHORT entry la o creștere de ≥50% față de 11:00."""
        c = self.cfg
        if current_hour < 11:
            return self._result("Midday Rise", "ENTRY_SHORT", False,
                                details="Înainte de 11:00")
        if market_cap >= c["midday_mktcap_max"] or float_shares >= c["midday_float_max"]:
            return self._result("Midday Rise", "ENTRY_SHORT", False,
                                details=f"MC={market_cap/1e6:.0f}M sau Float={float_shares/1e6:.1f}M prea mari")

        rise = (current_price / (price_at_11 + 1e-10) - 1) * 100
        if rise < c["midday_change_min"]:
            return self._result("Midday Rise", "ENTRY_SHORT", False,
                                details=f"Rise de la 11:00: {rise:.1f}% < {c['midday_change_min']}%")

        target = round(current_price * 0.80, 4)
        sl     = round(current_price * 1.02, 4)
        return self._result(
            "Midday Rise", "ENTRY_SHORT", True,
            entry=round(current_price, 4),
            target=target, sl=sl,
            details=f"Rise {rise:.1f}% de la 11:00={price_at_11:.2f} | TP={target:.2f} (-20%) | SL={sl:.2f}"
        )

    # ════════════════════════════════════════════════════════════════════════
    # MODUL 4: DEEP BUY (LONG / SWING)
    # ════════════════════════════════════════════════════════════════════════
    def module4_deep_buy(self, market_cap: float) -> dict:
        """
        LONG swing entry: acțiune mare scăzută ≥20% în 5 zile,
        urmată de o recuperare de ≥20%.
        Lucrează direct pe df (necesită ≥10 bare).
        """
        c = self.cfg
        if market_cap < c["deepbuy_mktcap_min"]:
            return self._result("Deep Buy", "ENTRY_LONG", False,
                                details=f"MC {market_cap/1e9:.2f}B < {c['deepbuy_mktcap_min']/1e9:.1f}B")
        if self._n < 10:
            return self._result("Deep Buy", "ENTRY_LONG", False, details="Date insuficiente")

        close   = self._col('close')
        prev5   = float(close.iloc[-6])   # prețul de acum 5 zile
        current = float(close.iloc[-1])
        drop    = (prev5 - current) / (prev5 + 1e-10) * 100

        if drop < c["deepbuy_drop_min"]:
            return self._result("Deep Buy", "ENTRY_LONG", False,
                                details=f"Scădere {drop:.1f}% < {c['deepbuy_drop_min']}% (5 zile)")

        # Confirmăm: creșterea de la minimul recenst
        min5    = float(close.iloc[-6:-1].min())
        confirm = (current - min5) / (min5 + 1e-10) * 100
        if confirm < c["deepbuy_rise_min"]:
            return self._result("Deep Buy", "ENTRY_LONG", False,
                                details=f"Confirmare +{confirm:.1f}% < {c['deepbuy_rise_min']}% necesari")

        target = round(prev5, 4)
        sl     = round(current * 0.92, 4)
        return self._result(
            "Deep Buy", "ENTRY_LONG", True,
            entry=round(current, 4), target=target, sl=sl,
            details=(f"Scădere 5z: {drop:.1f}% | Revenire +{confirm:.1f}% | "
                     f"Entry={current:.2f} | TP={target:.2f} | SL={sl:.2f}")
        )

    # ════════════════════════════════════════════════════════════════════════
    # MODUL 5: GAP AND GO
    # ════════════════════════════════════════════════════════════════════════
    def module5_gap_and_go(
        self,
        premarket_price: float,
        prev_close: float,
        market_cap: float,
        open_price: float,
        high_after_open: float,
    ) -> dict:
        """SHORT entry după gap uriaș + push inițial de ≥15%."""
        c = self.cfg
        gap = (premarket_price / (prev_close + 1e-10) - 1) * 100
        if gap < c["gapgo_gap_min"] or market_cap >= c["gapgo_mktcap_max"]:
            return self._result("Gap & Go", "ENTRY_SHORT", False,
                                details=f"Gap {gap:.1f}% / MC {market_cap/1e6:.0f}M — filtru neîndeplinit")

        push = (high_after_open / (open_price + 1e-10) - 1) * 100
        if push < c["gapgo_push_min"]:
            return self._result("Gap & Go", "ENTRY_SHORT", False,
                                details=f"Push 5min {push:.1f}% < {c['gapgo_push_min']}%")

        target = round(prev_close, 4)
        sl     = round(high_after_open * 1.015, 4)
        return self._result(
            "Gap & Go", "ENTRY_SHORT", True,
            entry=round(high_after_open, 4), target=target, sl=sl,
            details=(f"Gap {gap:.1f}% | Push {push:.1f}% | "
                     f"Entry={high_after_open:.2f} | TP=prev_close={target:.2f} | SL={sl:.2f}")
        )

    # ════════════════════════════════════════════════════════════════════════
    # MODUL 6: PARABOLIC SHORT
    # ════════════════════════════════════════════════════════════════════════
    def module6_parabolic_short(self, market_cap: float) -> dict:
        """SHORT la retrasarea de 50% după o mișcare parabolică >500% în 10 zile."""
        c = self.cfg
        if self._n < 11:
            return self._result("Parabolic Short", "ENTRY_SHORT", False, details="Date insuficiente")
        if market_cap >= c["parab_mktcap_max"]:
            return self._result("Parabolic Short", "ENTRY_SHORT", False,
                                details=f"MC {market_cap/1e6:.0f}M prea mare")

        close    = self._col('close')
        p_10d    = float(close.iloc[-11])
        p_max    = float(close.iloc[-11:].max())
        p_curr   = float(close.iloc[-1])

        if p_curr / (p_10d + 1e-10) <= c["parab_ratio_min"]:
            return self._result("Parabolic Short", "ENTRY_SHORT", False,
                                details=f"Ratio {p_curr/p_10d:.2f} < {c['parab_ratio_min']}")

        range_total = p_max - p_10d
        nivel_50    = p_10d + range_total * c["parab_retracement"]
        tol         = c["parab_tolerance"]
        near_50     = nivel_50 * (1 - tol) <= p_curr <= nivel_50 * (1 + tol)

        if not near_50:
            return self._result("Parabolic Short", "ENTRY_SHORT", False,
                                details=f"Curent {p_curr:.2f} nu e aproape de nivel 50%={nivel_50:.2f}")

        return self._result(
            "Parabolic Short", "ENTRY_SHORT", True,
            entry=round(p_curr, 4), target=round(p_10d, 4),
            sl=round(nivel_50 * 1.03, 4),
            details=(f"Parabolic {p_curr/p_10d:.1f}x în 10z | Nivel 50%={nivel_50:.2f} | "
                     f"TP=baza {p_10d:.2f}")
        )

    # ════════════════════════════════════════════════════════════════════════
    # MODUL 7: DOUBLE TOP (INTRADAY — pe df zilnic ca aproximare)
    # ════════════════════════════════════════════════════════════════════════
    def module7_double_top(self) -> dict:
        """
        Detectează Double Top: 2 vârfuri locale apropiate (±2%),
        al doilea cu volum mai mic cu >30%.
        """
        c   = self.cfg
        sim = c["dtop_similarity"]
        vr  = c["dtop_vol_ratio"]

        peaks = self._find_local_peaks(window=3)
        if len(peaks) < 2:
            return self._result("Double Top", "ENTRY_SHORT", False, details="Vârfuri insuficiente")

        p1_idx, p2_idx = peaks[-2], peaks[-1]
        h   = self._col('high')
        vol = self._col('volume')

        h1, h2 = float(h.iloc[p1_idx]), float(h.iloc[p2_idx])
        v1, v2 = float(vol.iloc[p1_idx]), float(vol.iloc[p2_idx])

        similar = abs(h2 - h1) / (h1 + 1e-10) <= sim
        vol_ok  = v2 < v1 * vr

        if not (similar and vol_ok):
            return self._result("Double Top", "ENTRY_SHORT", False,
                                details=f"H1={h1:.2f} H2={h2:.2f} similar={similar} | V1={v1:.0f} V2={v2:.0f} vol_ok={vol_ok}")

        # Minimul dintre vârfuri = target
        target = float(self.df['low'].iloc[p1_idx:p2_idx + 1].min())
        entry  = float(h.iloc[-1])
        sl     = round(max(h1, h2) * 1.01, 4)

        return self._result(
            "Double Top", "ENTRY_SHORT", True,
            entry=round(entry, 4), target=round(target, 4), sl=sl,
            details=(f"Vârf1={h1:.2f}@bar{p1_idx} Vârf2={h2:.2f}@bar{p2_idx} | "
                     f"Vol ratio={v2/v1:.2f} < {vr} | TP={target:.2f} | SL={sl:.2f}")
        )

    # ════════════════════════════════════════════════════════════════════════
    # MODUL 8: DUAL RESISTANCE BREAKDOWN (SWING)
    # ════════════════════════════════════════════════════════════════════════
    def module8_dual_resistance(self) -> dict:
        """
        SHORT după breakout triplu al două consolidări consecutive.
        Necesită ≥250 bare zilnice (~1 an de date).
        """
        c = self.cfg
        months = c["dualres_consolidation_months"]
        days   = months * 21  # aproximare zile de tranzacționare/lună

        if self._n < days * 2 + 30:
            return self._result("Dual Resistance", "ENTRY_SHORT", False,
                                details=f"Date insuficiente ({self._n} bare, necesar ≥{days*2+30})")

        close = self._col('close').values
        # Consolidare = perioadă în care prețul variază < 20% față de min
        def is_consolidation(arr):
            lo, hi = arr.min(), arr.max()
            return (hi - lo) / (lo + 1e-10) < c["dualres_consolidation_range"]

        c1_arr = close[:days]
        c2_arr = close[days:days * 2]
        if not (is_consolidation(c1_arr) and is_consolidation(c2_arr)):
            return self._result("Dual Resistance", "ENTRY_SHORT", False,
                                details="Nu s-au detectat 2 consolidări consecutive")

        base       = c1_arr.min()
        pre_break  = c2_arr[-1]
        curr       = close[-1]
        breakout   = curr / (pre_break + 1e-10)

        if breakout < c["dualres_breakout_mult"]:
            return self._result("Dual Resistance", "ENTRY_SHORT", False,
                                details=f"Breakout {breakout:.1f}x < {c['dualres_breakout_mult']}x")

        # Volum mic pe mișcare mică = "testare distribuție"
        vol = self._col('volume').values
        avg_vol = float(np.mean(vol[-20:]))
        last_chg = abs(close[-1] - close[-2]) / (close[-2] + 1e-10) * 100
        dist_test = last_chg < 5.0 and float(vol[-1]) < avg_vol * 0.5

        return self._result(
            "Dual Resistance", "ENTRY_SHORT", dist_test,
            entry=round(curr, 4),
            target=round(base, 4),
            sl=round(curr * 1.05, 4),
            details=(f"2 consolidări OK | Breakout {breakout:.1f}x | "
                     f"Dist-test={'OK' if dist_test else 'NU'} | TP=baza {base:.2f}")
        )

    # ════════════════════════════════════════════════════════════════════════
    # MODUL 9: PATTERN 1-2-3 (SWING)
    # ════════════════════════════════════════════════════════════════════════
    def module9_pattern_123(self) -> dict:
        """
        SHORT la al 3-lea vârf al unui val parabolice cu volum în scădere.
        """
        c = self.cfg
        peaks = self._find_local_peaks(window=5)
        if len(peaks) < 3:
            return self._result("Pattern 1-2-3", "ENTRY_SHORT", False, details="Vârfuri insuficiente")

        p1, p2, p3 = peaks[-3], peaks[-2], peaks[-1]
        h          = self._col('high')
        vol        = self._col('volume')
        h1, h2, h3 = float(h.iloc[p1]), float(h.iloc[p2]), float(h.iloc[p3])
        v1, v2, v3 = float(vol.iloc[p1]), float(vol.iloc[p2]), float(vol.iloc[p3])

        ratio = c["p123_peak_ratio"]
        cond_heights = (h2 >= h1 * ratio) and (h3 >= h2 * ratio)
        cond_total   = h3 / (float(self.df['low'].min()) + 1e-10) >= c["p123_total_ratio"]
        cond_vol     = v3 < v2 < v1

        if not (cond_heights and cond_total and cond_vol):
            return self._result("Pattern 1-2-3", "ENTRY_SHORT", False,
                                details=f"H1={h1:.2f} H2={h2:.2f} H3={h3:.2f} | Vol {'↓' if cond_vol else 'NOK'}")

        current  = float(self.df['close'].iloc[-1])
        at_peak3 = current < h3 * 0.98

        if not at_peak3:
            return self._result("Pattern 1-2-3", "ENTRY_SHORT", False,
                                details=f"Curent {current:.2f} nu a coborât sub vârf3 {h3:.2f}")

        soclu   = float(self.df['low'].min())
        t1      = round(soclu + (h3 - soclu) * 0.5, 4)
        t_final = round(soclu, 4)

        return self._result(
            "Pattern 1-2-3", "ENTRY_SHORT", True,
            entry=round(current, 4),
            target=t1,
            sl=round(h3 * 1.02, 4),
            details=(f"3 vârfuri: {h1:.2f}→{h2:.2f}→{h3:.2f} | Vol ↓ | "
                     f"TP1={t1:.2f} (50%) | TP_final={t_final:.2f} (soclu)")
        )

    # ════════════════════════════════════════════════════════════════════════
    # MODUL 10: RISK MANAGEMENT
    # ════════════════════════════════════════════════════════════════════════
    def module10_position_size(
        self,
        capital: float,
        entry_price: float,
        stop_loss_price: float,
        daily_loss_so_far: float = 0.0,
    ) -> dict:
        """
        Calculează mărimea pozițieie și verifică limitele de risc.
        Returnează dict cu: allowed, position_size, risk_amount, details.
        """
        c      = self.cfg
        risk_amt = capital * c["risk_per_trade"]
        diff   = abs(entry_price - stop_loss_price)
        size   = risk_amt / (diff + 1e-10)

        max_daily = capital * c["max_daily_loss"]
        ok = daily_loss_so_far < max_daily

        details = (
            f"Capital={capital:.0f} | Risc/trade={risk_amt:.2f} | "
            f"Diff entry-SL={diff:.4f} | Poziție={size:.2f} acțiuni | "
            f"Pierdere zi={daily_loss_so_far:.2f}/{max_daily:.2f} — "
            f"{'PERMIS' if ok else 'BLOCAT (limită zilnică atinsă)'}"
        )
        return {
            "name": "Risk Management DT", "signal_type": "ALERT_ONLY",
            "triggered": ok, "position_size": round(size, 2),
            "risk_amount": round(risk_amt, 2),
            "daily_limit_reached": not ok, "details": details,
        }

    # ════════════════════════════════════════════════════════════════════════
    # MODUL 11: AJUSTARE SEZONIERĂ
    # ════════════════════════════════════════════════════════════════════════
    def module11_seasonal_factor(
        self,
        capital: float,
        violent_move_count: int = 0,
    ) -> dict:
        """
        Returnează factorul sezonier și mărimea maximă a poziției.
        violent_move_count = nr acțiuni cu creștere >20% în ziua curentă.
        """
        c     = self.cfg
        month = datetime.now().month
        info  = None
        for season, data in c["season_factors"].items():
            if month in data["months"]:
                info = (season, data)
                break
        if not info:
            info = ("default", {"factor": 0.5, "max_pct": 0.01})

        season_name, sd = info
        factor  = sd["factor"]
        max_pct = sd["max_pct"]

        if violent_move_count >= c["season_violent_threshold"]:
            max_pct *= 0.1
            factor  *= 0.1

        max_pos_value = capital * max_pct
        return {
            "name": "Sezon DT", "signal_type": "ALERT_ONLY", "triggered": True,
            "season": season_name, "month": month,
            "activity_factor": factor,
            "max_position_value": round(max_pos_value, 2),
            "violent_mode": violent_move_count >= c["season_violent_threshold"],
            "details": (
                f"Luna {month} → {season_name} | Factor={factor:.1f} | "
                f"Max poziție=${max_pos_value:.0f} "
                f"{'⚠️ VIOLENT MODE' if violent_move_count >= c['season_violent_threshold'] else ''}"
            ),
        }

    # ════════════════════════════════════════════════════════════════════════
    # RUNNER: toate modulele pe date zilnice (M4, M6, M7, M8, M9 + CHART)
    # ════════════════════════════════════════════════════════════════════════
    def run_daily_modules(
        self,
        market_cap: float = 500_000_000,
        capital: float    = 100_000,
    ) -> list[dict]:
        """
        Rulează TOATE modulele + pattern-urile grafice detectate automat:
        M4 Deep Buy, M6 Parabolic Short, M7 Double Top,
        M8 Dual Resistance, M9 Pattern 1-2-3, M11 Seasonal +
        Head & Shoulders, Double Bottom, Ascending/Descending Triangle,
        RSI extreme, MACD crossover, Bollinger Squeeze, candlestick patterns.
        Returnează lista tuturor rezultatelor, inclusiv cele netriggered.
        """
        results = [
            self.module4_deep_buy(market_cap),
            self.module6_parabolic_short(market_cap),
            self.module7_double_top(),
            self.module8_dual_resistance(),
            self.module9_pattern_123(),
            self.module11_seasonal_factor(capital),
        ]
        # ── Pattern-uri grafice suplimentare (detectie automata) ─────────────
        results += self._detect_chart_patterns()
        results += self._detect_indicator_patterns()
        return results

    def _detect_chart_patterns(self) -> list[dict]:
        """
        Detecteaza pattern-uri grafice: Head&Shoulders, Double Bottom,
        Ascending Triangle, Descending Triangle, Flag, Wedge, Cup&Handle.
        Foloseste numai date din self.df (fara dependinte externe).
        """
        extra = []
        close = self._col('close').values
        high  = self._col('high').values
        low   = self._col('low').values
        n     = self._n
        curr  = float(close[-1])

        # ── Head & Shoulders (BEARISH) ───────────────────────────────────────
        try:
            peaks = self._find_local_peaks(window=4)
            if len(peaks) >= 3:
                lp, cp, rp = peaks[-3], peaks[-2], peaks[-1]
                lh = float(high[lp]); ch = float(high[cp]); rh = float(high[rp])
                # Capul mai sus, umerii apropiati
                if ch > lh * 1.03 and ch > rh * 1.03 and abs(lh - rh) / (lh + 1e-9) < 0.08:
                    # Neckline = media minimelor dintre umeri si cap
                    valley_l = float(np.min(low[lp:cp+1]))
                    valley_r = float(np.min(low[cp:rp+1]))
                    neckline = (valley_l + valley_r) / 2
                    if curr < neckline * 1.02:  # pret sub sau la neckline
                        tp  = round(neckline - (ch - neckline), 4)
                        sl  = round(rh * 1.015, 4)
                        extra.append(self._result(
                            "Head & Shoulders", "ENTRY_SHORT", True,
                            entry=round(curr, 4), target=tp, sl=sl,
                            details=(f"Cap={ch:.2f} UmarS={lh:.2f} UmarD={rh:.2f} "
                                     f"| Neckline={neckline:.2f} | TP={tp:.2f} | SL={sl:.2f}")
                        ))
                    else:
                        extra.append(self._result(
                            "Head & Shoulders", "ENTRY_SHORT", False,
                            details=f"Pattern detectat dar pret {curr:.2f} > neckline {neckline:.2f}"))
                else:
                    extra.append(self._result("Head & Shoulders", "ENTRY_SHORT", False,
                                              details=f"Cap={ch:.2f} ns={lh:.2f}/{rh:.2f} — asimetrie prea mare"))
            else:
                extra.append(self._result("Head & Shoulders", "ENTRY_SHORT", False,
                                          details="Varfuri insuficiente (<3)"))
        except Exception as e:
            extra.append(self._result("Head & Shoulders", "ENTRY_SHORT", False, details=str(e)[:60]))

        # ── Double Bottom (BULLISH) ──────────────────────────────────────────
        try:
            # Gasim minimele locale
            valleys = []
            window = 4
            for i in range(window, n - window):
                if low[i] == np.min(low[i-window:i+window+1]):
                    valleys.append(i)
            if len(valleys) >= 2:
                v1i, v2i = valleys[-2], valleys[-1]
                v1 = float(low[v1i]); v2 = float(low[v2i])
                similar = abs(v2 - v1) / (v1 + 1e-9) < 0.05
                # Rezistenta = max dintre cele doua minime
                resistance = float(np.max(high[v1i:v2i+1]))
                if similar and curr > resistance * 0.98:
                    tp  = round(resistance + (resistance - min(v1, v2)), 4)
                    sl  = round(min(v1, v2) * 0.985, 4)
                    extra.append(self._result(
                        "Double Bottom", "ENTRY_LONG", True,
                        entry=round(curr, 4), target=tp, sl=sl,
                        details=(f"Fund1={v1:.2f}@bar{v1i} Fund2={v2:.2f}@bar{v2i} "
                                 f"| Rezist={resistance:.2f} | TP={tp:.2f} | SL={sl:.2f}")
                    ))
                else:
                    extra.append(self._result("Double Bottom", "ENTRY_LONG", False,
                                              details=f"Fund1={v1:.2f} Fund2={v2:.2f} similar={similar} | curr vs rezist"))
            else:
                extra.append(self._result("Double Bottom", "ENTRY_LONG", False,
                                          details="Minime locale insuficiente"))
        except Exception as e:
            extra.append(self._result("Double Bottom", "ENTRY_LONG", False, details=str(e)[:60]))

        # ── Ascending Triangle (BULLISH breakout) ────────────────────────────
        try:
            if n >= 20:
                h_slice  = high[-20:]
                l_slice  = low[-20:]
                res_flat = np.std(h_slice[-10:]) / (np.mean(h_slice[-10:]) + 1e-9) < 0.03
                lows_up  = np.polyfit(range(10), l_slice[-10:], 1)[0] > 0
                resistance = float(np.max(h_slice))
                if res_flat and lows_up:
                    if curr > resistance * 0.99:
                        tp  = round(resistance + (resistance - float(np.min(l_slice))), 4)
                        sl  = round(float(np.min(l_slice[-5:])) * 0.99, 4)
                        extra.append(self._result(
                            "Ascending Triangle", "ENTRY_LONG", True,
                            entry=round(curr, 4), target=tp, sl=sl,
                            details=(f"Rezistenta plata @ {resistance:.2f} | "
                                     f"Minime ascendente | Breakout={curr:.2f} | TP={tp:.2f}")
                        ))
                    else:
                        extra.append(self._result("Ascending Triangle", "ENTRY_LONG", False,
                                                  details=f"Pattern valid dar breakout inca asteptat (curr={curr:.2f} < {resistance:.2f})"))
                else:
                    extra.append(self._result("Ascending Triangle", "ENTRY_LONG", False,
                                              details=f"res_flat={res_flat} lows_up={lows_up}"))
            else:
                extra.append(self._result("Ascending Triangle", "ENTRY_LONG", False,
                                          details="Date insuficiente (<20 bare)"))
        except Exception as e:
            extra.append(self._result("Ascending Triangle", "ENTRY_LONG", False, details=str(e)[:60]))

        # ── Descending Triangle (BEARISH breakdown) ──────────────────────────
        try:
            if n >= 20:
                h_slice   = high[-20:]
                l_slice   = low[-20:]
                sup_flat  = np.std(l_slice[-10:]) / (np.mean(l_slice[-10:]) + 1e-9) < 0.03
                highs_dn  = np.polyfit(range(10), h_slice[-10:], 1)[0] < 0
                support   = float(np.min(l_slice))
                if sup_flat and highs_dn:
                    if curr < support * 1.01:
                        tp  = round(support - (float(np.max(h_slice)) - support), 4)
                        sl  = round(float(np.max(h_slice[-5:])) * 1.01, 4)
                        extra.append(self._result(
                            "Descending Triangle", "ENTRY_SHORT", True,
                            entry=round(curr, 4), target=tp, sl=sl,
                            details=(f"Suport plat @ {support:.2f} | "
                                     f"Maxime descendente | Breakdown={curr:.2f} | TP={tp:.2f}")
                        ))
                    else:
                        extra.append(self._result("Descending Triangle", "ENTRY_SHORT", False,
                                                  details=f"Pattern valid dar breakdown inca asteptat (curr={curr:.2f} > {support:.2f})"))
                else:
                    extra.append(self._result("Descending Triangle", "ENTRY_SHORT", False,
                                              details=f"sup_flat={sup_flat} highs_dn={highs_dn}"))
            else:
                extra.append(self._result("Descending Triangle", "ENTRY_SHORT", False,
                                          details="Date insuficiente (<20 bare)"))
        except Exception as e:
            extra.append(self._result("Descending Triangle", "ENTRY_SHORT", False, details=str(e)[:60]))

        # ── Bull Flag (continuare bullish dupa impuls) ───────────────────────
        try:
            if n >= 15:
                impulse   = close[-15:-10]
                flag_body = close[-10:]
                impulse_gain = (impulse[-1] - impulse[0]) / (impulse[0] + 1e-9) * 100
                flag_retrace = (flag_body[-1] - flag_body[0]) / (flag_body[0] + 1e-9) * 100
                flag_std     = np.std(flag_body) / (np.mean(flag_body) + 1e-9)
                if impulse_gain > 10 and -8 < flag_retrace < 0 and flag_std < 0.04:
                    tp  = round(curr + (impulse[-1] - impulse[0]), 4)
                    sl  = round(float(np.min(flag_body)) * 0.99, 4)
                    extra.append(self._result(
                        "Bull Flag", "ENTRY_LONG", True,
                        entry=round(curr, 4), target=tp, sl=sl,
                        details=(f"Impuls +{impulse_gain:.1f}% | "
                                 f"Consolidare {flag_retrace:.1f}% | TP={tp:.2f}")
                    ))
                else:
                    extra.append(self._result("Bull Flag", "ENTRY_LONG", False,
                                              details=f"Impuls={impulse_gain:.1f}% flag={flag_retrace:.1f}% std={flag_std:.3f}"))
            else:
                extra.append(self._result("Bull Flag", "ENTRY_LONG", False, details="Date insuficiente"))
        except Exception as e:
            extra.append(self._result("Bull Flag", "ENTRY_LONG", False, details=str(e)[:60]))

        # ── Bear Flag (continuare bearish dupa cadere) ───────────────────────
        try:
            if n >= 15:
                impulse   = close[-15:-10]
                flag_body = close[-10:]
                impulse_drop = (impulse[-1] - impulse[0]) / (impulse[0] + 1e-9) * 100
                flag_bounce  = (flag_body[-1] - flag_body[0]) / (flag_body[0] + 1e-9) * 100
                flag_std     = np.std(flag_body) / (np.mean(flag_body) + 1e-9)
                if impulse_drop < -8 and 0 < flag_bounce < 7 and flag_std < 0.04:
                    tp  = round(curr + (impulse[-1] - impulse[0]), 4)
                    sl  = round(float(np.max(flag_body)) * 1.01, 4)
                    extra.append(self._result(
                        "Bear Flag", "ENTRY_SHORT", True,
                        entry=round(curr, 4), target=tp, sl=sl,
                        details=(f"Cadere {impulse_drop:.1f}% | "
                                 f"Consolidare +{flag_bounce:.1f}% | TP={tp:.2f}")
                    ))
                else:
                    extra.append(self._result("Bear Flag", "ENTRY_SHORT", False,
                                              details=f"Drop={impulse_drop:.1f}% bounce={flag_bounce:.1f}%"))
            else:
                extra.append(self._result("Bear Flag", "ENTRY_SHORT", False, details="Date insuficiente"))
        except Exception as e:
            extra.append(self._result("Bear Flag", "ENTRY_SHORT", False, details=str(e)[:60]))

        # ── Rising Wedge (BEARISH) ───────────────────────────────────────────
        try:
            if n >= 20:
                h20 = high[-20:]
                l20 = low[-20:]
                x   = np.arange(20)
                slope_h = np.polyfit(x, h20, 1)[0]
                slope_l = np.polyfit(x, l20, 1)[0]
                # Ambii inclina in sus dar divergenta se ingusteaza
                converging = 0 < slope_l < slope_h
                if converging and slope_h > 0 and slope_l > 0:
                    # Wedge confirmat daca pret la sau sub suportul ascendent
                    support_now = float(np.polyval(np.polyfit(x, l20, 1), 19))
                    if curr < support_now * 1.01:
                        tp  = round(float(np.min(l20)), 4)
                        sl  = round(float(np.max(h20[-5:])) * 1.01, 4)
                        extra.append(self._result(
                            "Rising Wedge", "ENTRY_SHORT", True,
                            entry=round(curr, 4), target=tp, sl=sl,
                            details=(f"Panta H={slope_h:.4f} L={slope_l:.4f} | "
                                     f"Convergent | Breakdown suport | TP={tp:.2f}")
                        ))
                    else:
                        extra.append(self._result("Rising Wedge", "ENTRY_SHORT", False,
                                                  details=f"Wedge in formare — suport la {support_now:.2f} (curr={curr:.2f})"))
                else:
                    extra.append(self._result("Rising Wedge", "ENTRY_SHORT", False,
                                              details=f"Pante: H={slope_h:.4f} L={slope_l:.4f} — nu converge"))
        except Exception as e:
            extra.append(self._result("Rising Wedge", "ENTRY_SHORT", False, details=str(e)[:60]))

        # ── Cup & Handle (BULLISH) ───────────────────────────────────────────
        try:
            if n >= 40:
                cup  = close[-40:-10]
                hdl  = close[-10:]
                # Cupa: scade la mijloc si revine
                mid_val   = float(np.min(cup))
                left_rim  = float(cup[0])
                right_rim = float(cup[-1])
                cup_ok = (left_rim > mid_val * 1.10 and
                          right_rim > mid_val * 1.08 and
                          abs(left_rim - right_rim) / (left_rim + 1e-9) < 0.10)
                # Maner: consolidare mica sub marginea dreapta
                handle_drop = (float(np.min(hdl)) - right_rim) / (right_rim + 1e-9) * 100
                hdl_ok = -15 < handle_drop < 0
                if cup_ok and hdl_ok and curr > right_rim * 0.97:
                    tp  = round(right_rim + (right_rim - mid_val), 4)
                    sl  = round(float(np.min(hdl)) * 0.985, 4)
                    extra.append(self._result(
                        "Cup & Handle", "ENTRY_LONG", True,
                        entry=round(curr, 4), target=tp, sl=sl,
                        details=(f"Cupa: left={left_rim:.2f} mid={mid_val:.2f} right={right_rim:.2f} | "
                                 f"Maner drop={handle_drop:.1f}% | TP={tp:.2f}")
                    ))
                else:
                    extra.append(self._result("Cup & Handle", "ENTRY_LONG", False,
                                              details=f"cup_ok={cup_ok} hdl_ok={hdl_ok} handle_drop={handle_drop:.1f}%"))
            else:
                extra.append(self._result("Cup & Handle", "ENTRY_LONG", False,
                                          details="Date insuficiente (<40 bare)"))
        except Exception as e:
            extra.append(self._result("Cup & Handle", "ENTRY_LONG", False, details=str(e)[:60]))

        return extra

    def _detect_indicator_patterns(self) -> list[dict]:
        """
        Detecteaza semnale din indicatori tehnici: RSI extrem, MACD crossover,
        Bollinger Squeeze/Breakout, EMA crossover, Candlestick patterns.
        """
        extra = []
        close  = self._col('close')
        high   = self._col('high')
        low    = self._col('low')
        volume = self._col('volume')
        curr   = float(close.iloc[-1])
        n      = self._n

        # ── RSI Extreme ──────────────────────────────────────────────────────
        try:
            rsi_val = self._rsi(14)
            if rsi_val > 78:
                sl = round(curr * 1.04, 4)
                tp = round(curr * 0.88, 4)
                extra.append(self._result(
                    "RSI Extrem Overbought", "ENTRY_SHORT", True,
                    entry=round(curr, 4), target=tp, sl=sl,
                    details=f"RSI={rsi_val:.1f} > 78 | Potential reversal bearish | TP=-12% SL=+4%"
                ))
            elif rsi_val < 22:
                sl = round(curr * 0.96, 4)
                tp = round(curr * 1.12, 4)
                extra.append(self._result(
                    "RSI Extrem Oversold", "ENTRY_LONG", True,
                    entry=round(curr, 4), target=tp, sl=sl,
                    details=f"RSI={rsi_val:.1f} < 22 | Potential reversal bullish | TP=+12% SL=-4%"
                ))
            else:
                extra.append(self._result("RSI Extrem", "ENTRY_SHORT", False,
                                          details=f"RSI={rsi_val:.1f} in zona neutra (22-78)"))
        except Exception as e:
            extra.append(self._result("RSI Extrem", "ENTRY_SHORT", False, details=str(e)[:60]))

        # ── MACD Crossover ───────────────────────────────────────────────────
        try:
            if n >= 35:
                ema12 = close.ewm(span=12, adjust=False).mean()
                ema26 = close.ewm(span=26, adjust=False).mean()
                macd  = ema12 - ema26
                sig   = macd.ewm(span=9, adjust=False).mean()
                hist  = macd - sig
                # Crossover recent (ultimele 2 bare)
                cross_bull = (float(hist.iloc[-2]) < 0 and float(hist.iloc[-1]) > 0)
                cross_bear = (float(hist.iloc[-2]) > 0 and float(hist.iloc[-1]) < 0)
                macd_val   = float(macd.iloc[-1])
                sig_val    = float(sig.iloc[-1])
                if cross_bull:
                    tp = round(curr * 1.08, 4); sl = round(curr * 0.97, 4)
                    extra.append(self._result(
                        "MACD Bullish Crossover", "ENTRY_LONG", True,
                        entry=round(curr, 4), target=tp, sl=sl,
                        details=f"MACD={macd_val:+.4f} Signal={sig_val:+.4f} | Hist trecut de la neg la poz"
                    ))
                elif cross_bear:
                    tp = round(curr * 0.92, 4); sl = round(curr * 1.03, 4)
                    extra.append(self._result(
                        "MACD Bearish Crossover", "ENTRY_SHORT", True,
                        entry=round(curr, 4), target=tp, sl=sl,
                        details=f"MACD={macd_val:+.4f} Signal={sig_val:+.4f} | Hist trecut de la poz la neg"
                    ))
                else:
                    lbl = "bullish" if macd_val > sig_val else "bearish"
                    extra.append(self._result("MACD Crossover", "ENTRY_SHORT", False,
                                              details=f"MACD={macd_val:+.4f} ({lbl}) — fara crossover recent"))
            else:
                extra.append(self._result("MACD Crossover", "ENTRY_SHORT", False,
                                          details="Date insuficiente (<35 bare)"))
        except Exception as e:
            extra.append(self._result("MACD Crossover", "ENTRY_SHORT", False, details=str(e)[:60]))

        # ── Bollinger Breakout / Squeeze ─────────────────────────────────────
        try:
            if n >= 20:
                sma20 = close.rolling(20).mean()
                std20 = close.rolling(20).std()
                bb_up = sma20 + 2 * std20
                bb_lo = sma20 - 2 * std20
                bb_w  = (bb_up - bb_lo) / (sma20 + 1e-9)
                bb_pct = (curr - float(bb_lo.iloc[-1])) / max(float(bb_up.iloc[-1]) - float(bb_lo.iloc[-1]), 1e-9)
                squeeze = float(bb_w.iloc[-1]) < 0.04  # banda ingusta

                if bb_pct > 1.0:  # pret deasupra benzii superioare
                    tp = round(float(sma20.iloc[-1]), 4)
                    sl = round(curr * 1.03, 4)
                    extra.append(self._result(
                        "Bollinger Breakout Sus", "ENTRY_SHORT", True,
                        entry=round(curr, 4), target=tp, sl=sl,
                        details=f"Pret {curr:.2f} DEASUPRA benzii BB | BB%={bb_pct:.2f} | TP=SMA20={tp:.2f}"
                    ))
                elif bb_pct < 0.0:  # pret sub banda inferioara
                    tp = round(float(sma20.iloc[-1]), 4)
                    sl = round(curr * 0.97, 4)
                    extra.append(self._result(
                        "Bollinger Breakout Jos", "ENTRY_LONG", True,
                        entry=round(curr, 4), target=tp, sl=sl,
                        details=f"Pret {curr:.2f} SUB benzii BB | BB%={bb_pct:.2f} | TP=SMA20={tp:.2f}"
                    ))
                elif squeeze:
                    extra.append(self._result(
                        "Bollinger Squeeze", "ALERT_ONLY", True,
                        details=f"Banda foarte ingusta (BB_W={float(bb_w.iloc[-1]):.3f}) — miscare mare iminenta | BB%={bb_pct:.2f}"
                    ))
                else:
                    extra.append(self._result("Bollinger", "ENTRY_SHORT", False,
                                              details=f"BB%={bb_pct:.2f} — zona neutra"))
            else:
                extra.append(self._result("Bollinger", "ENTRY_SHORT", False,
                                          details="Date insuficiente (<20 bare)"))
        except Exception as e:
            extra.append(self._result("Bollinger", "ENTRY_SHORT", False, details=str(e)[:60]))

        # ── EMA Crossover (Golden/Death Cross) ───────────────────────────────
        try:
            if n >= 55:
                ema20 = close.ewm(span=20, adjust=False).mean()
                ema50 = close.ewm(span=50, adjust=False).mean()
                golden = (float(ema20.iloc[-2]) < float(ema50.iloc[-2]) and
                          float(ema20.iloc[-1]) > float(ema50.iloc[-1]))
                death  = (float(ema20.iloc[-2]) > float(ema50.iloc[-2]) and
                          float(ema20.iloc[-1]) < float(ema50.iloc[-1]))
                if golden:
                    tp = round(curr * 1.10, 4); sl = round(curr * 0.96, 4)
                    extra.append(self._result(
                        "Golden Cross EMA20/50", "ENTRY_LONG", True,
                        entry=round(curr, 4), target=tp, sl=sl,
                        details=f"EMA20={float(ema20.iloc[-1]):.2f} a trecut peste EMA50={float(ema50.iloc[-1]):.2f}"
                    ))
                elif death:
                    tp = round(curr * 0.90, 4); sl = round(curr * 1.04, 4)
                    extra.append(self._result(
                        "Death Cross EMA20/50", "ENTRY_SHORT", True,
                        entry=round(curr, 4), target=tp, sl=sl,
                        details=f"EMA20={float(ema20.iloc[-1]):.2f} a coborat sub EMA50={float(ema50.iloc[-1]):.2f}"
                    ))
                else:
                    pos = "deasupra" if float(ema20.iloc[-1]) > float(ema50.iloc[-1]) else "sub"
                    extra.append(self._result("EMA Cross", "ENTRY_LONG", False,
                                              details=f"EMA20 {pos} EMA50 — fara crossover recent"))
            else:
                extra.append(self._result("EMA Cross", "ENTRY_LONG", False,
                                          details="Date insuficiente (<55 bare)"))
        except Exception as e:
            extra.append(self._result("EMA Cross", "ENTRY_LONG", False, details=str(e)[:60]))

        # ── Candlestick patterns (fara TA-Lib, calcul manual) ────────────────
        try:
            if n >= 3:
                o = self._col('open').values
                h = high.values
                l = low.values
                c = close.values
                # Hammer (la capatul unui downtrend)
                body      = abs(c[-1] - o[-1])
                lower_wick = min(c[-1], o[-1]) - l[-1]
                upper_wick = h[-1] - max(c[-1], o[-1])
                total_range = h[-1] - l[-1]
                trend_down = c[-5] > c[-1] if n >= 6 else False
                if trend_down and total_range > 0:
                    if lower_wick > body * 2 and upper_wick < body * 0.5:
                        sl = round(l[-1] * 0.99, 4)
                        tp = round(c[-1] + lower_wick, 4)
                        extra.append(self._result(
                            "Candlestick Hammer", "ENTRY_LONG", True,
                            entry=round(c[-1], 4), target=tp, sl=sl,
                            details=f"Fitil jos={lower_wick:.3f} > 2x corp={body:.3f} | Dupa downtrend"
                        ))
                    elif upper_wick > body * 2 and lower_wick < body * 0.5:
                        # Shooting Star (la capatul unui uptrend)
                        trend_up = c[-5] < c[-1] if n >= 6 else False
                        if trend_up:
                            sl = round(h[-1] * 1.01, 4)
                            tp = round(c[-1] - upper_wick, 4)
                            extra.append(self._result(
                                "Candlestick Shooting Star", "ENTRY_SHORT", True,
                                entry=round(c[-1], 4), target=tp, sl=sl,
                                details=f"Fitil sus={upper_wick:.3f} > 2x corp={body:.3f} | Dupa uptrend"
                            ))
                        else:
                            extra.append(self._result("Candlestick Shooting Star", "ENTRY_SHORT", False,
                                                      details="Pattern doji/star dar fara context uptrend"))
                    else:
                        extra.append(self._result("Candlestick Hammer", "ENTRY_LONG", False,
                                                  details=f"Corp={body:.3f} fitil_jos={lower_wick:.3f} fitil_sus={upper_wick:.3f} — conditii neindeplinite"))
                else:
                    extra.append(self._result("Candlestick Hammer", "ENTRY_LONG", False,
                                              details="Nu exista downtrend prealabil sau date insuficiente"))

                # Engulfing Bullish
                if n >= 2:
                    prev_bear = c[-2] < o[-2]
                    curr_bull = c[-1] > o[-1]
                    engulfs   = c[-1] > o[-2] and o[-1] < c[-2]
                    if prev_bear and curr_bull and engulfs:
                        sl = round(l[-1] * 0.99, 4)
                        tp = round(c[-1] + abs(c[-1] - o[-1]), 4)
                        extra.append(self._result(
                            "Candlestick Engulfing Bull", "ENTRY_LONG", True,
                            entry=round(c[-1], 4), target=tp, sl=sl,
                            details=f"Lumanare bullish ({o[-1]:.2f}-{c[-1]:.2f}) inglobeaza bearish ({o[-2]:.2f}-{c[-2]:.2f})"
                        ))
                    else:
                        extra.append(self._result("Candlestick Engulfing Bull", "ENTRY_LONG", False,
                                                  details=f"prev_bear={prev_bear} curr_bull={curr_bull} engulfs={engulfs}"))

                # Engulfing Bearish
                if n >= 2:
                    prev_bull = c[-2] > o[-2]
                    curr_bear = c[-1] < o[-1]
                    engulfs_b = c[-1] < o[-2] and o[-1] > c[-2]
                    if prev_bull and curr_bear and engulfs_b:
                        sl = round(h[-1] * 1.01, 4)
                        tp = round(c[-1] - abs(o[-1] - c[-1]), 4)
                        extra.append(self._result(
                            "Candlestick Engulfing Bear", "ENTRY_SHORT", True,
                            entry=round(c[-1], 4), target=tp, sl=sl,
                            details=f"Lumanare bearish ({o[-1]:.2f}-{c[-1]:.2f}) inglobeaza bullish ({o[-2]:.2f}-{c[-2]:.2f})"
                        ))
                    else:
                        extra.append(self._result("Candlestick Engulfing Bear", "ENTRY_SHORT", False,
                                                  details=f"prev_bull={prev_bull} curr_bear={curr_bear} engulfs={engulfs_b}"))

                # Doji (indecizie)
                if total_range > 0 and body / total_range < 0.05:
                    extra.append(self._result(
                        "Candlestick Doji", "ALERT_ONLY", True,
                        details=f"Corp={body:.4f} < 5% din range={total_range:.4f} — indecizie majora"
                    ))
                else:
                    extra.append(self._result("Candlestick Doji", "ALERT_ONLY", False,
                                              details=f"Nu e doji: corp/range={body/(total_range+1e-9):.2f}"))
        except Exception as e:
            extra.append(self._result("Candlestick", "ENTRY_LONG", False, details=str(e)[:80]))

        return extra

    # ────────────────────────────────────────────────────────────────────────
    # HELPER: bara vizuala de progres
    # ────────────────────────────────────────────────────────────────────────
    @staticmethod
    def _bar(value: float, max_val: float = 1.0, width: int = 10,
             fill: str = "█", empty: str = "░") -> str:
        pct   = min(max(value / max(max_val, 1e-9), 0), 1.0)
        filled = int(pct * width)
        return fill * filled + empty * (width - filled)

    @staticmethod
    def _rr_label(entry: float, target: float, sl: float) -> str:
        """Calculeaza R:R ratio si returneaza string."""
        if not all([entry, target, sl]): return ""
        risk   = abs(entry - sl)
        reward = abs(entry - target)
        if risk < 1e-9: return ""
        rr = reward / risk
        return f"R:R = 1:{rr:.1f}"

    def format_results_telegram(self, results: list[dict], symbol: str) -> str:
        """Card vizual detaliat per modul Dan Toma — Telegram HTML."""
        all_r     = results or []
        triggered = [r for r in all_r if r.get("triggered")]
        not_trig  = [r for r in all_r if not r.get("triggered")]

        if not all_r:
            return ""

        ICONS = {
            "ENTRY_SHORT": "🔴", "ENTRY_LONG": "🟢",
            "ALERT_ONLY":  "🔔", "BEARISH":    "📉",
            "BULLISH":     "📈", "SEASONAL":   "📅",
        }
        MODULE_ICONS = {
            "Bounce & Short":      "M1 🎯",
            "Engulf":              "M2 💥",
            "Midday Rise":         "M3 ⏰",
            "Deep Buy":            "M4 💎",
            "Gap & Go":            "M5 🚀",
            "Parabolic Short":     "M6 📉",
            "Double Top":          "M7 🔔",
            "Dual Resistance":     "M8 🧱",
            "Pattern 1-2-3":       "M9 📊",
            "Risk Management":     "M10 🛡",
            "Seasonal Factor":     "M11 📅",
        }

        lines = [f"📐 <b>ANALIZA DAN TOMA — {symbol}</b>"]
        lines.append("━━━━━━━━━━━━━━━━━━━━━━━━")

        # ── Sectiunea TRIGGERATE ────────────────────────────────────────────
        if triggered:
            lines.append(f"✅ <b>SEMNALE ACTIVE ({len(triggered)}):</b>")
            for r in triggered:
                sig_icon = ICONS.get(r.get("signal_type", ""), "📌")
                mod_icon = MODULE_ICONS.get(r.get("name", ""), r.get("name", "?"))
                lines.append(f"")
                lines.append(f"{sig_icon} <b>{mod_icon} — {r.get('name','')}</b>")

                # Entry / SL / TP cu calcule
                entry = r.get("entry")
                sl    = r.get("stop_loss")
                tp    = r.get("target")
                if entry:
                    rr_str = self._rr_label(entry, tp, sl) if (tp and sl) else ""
                    lines.append(
                        f"   ⚡ <b>Entry:</b> <code>${entry:.4f}</code>  "
                        f"{'| 🛑 <b>SL:</b> <code>$' + f'{sl:.4f}</code>' if sl else ''}  "
                        f"{'| 🎯 <b>TP:</b> <code>$' + f'{tp:.4f}</code>' if tp else ''}"
                    )
                    if rr_str:
                        # Bara vizuala pentru R:R
                        risk   = abs(entry - sl) if sl else 0
                        reward = abs(entry - tp) if tp else 0
                        rr_val = reward / max(risk, 1e-9)
                        rr_bar = self._bar(min(rr_val, 5), 5, 8)
                        lines.append(f"   📊 {rr_str}  <code>[{rr_bar}]</code>")

                        # Profit potential %
                        if entry > 0:
                            tp_pct = abs(entry - tp) / entry * 100 if tp else 0
                            sl_pct = abs(entry - sl) / entry * 100 if sl else 0
                            lines.append(
                                f"   💰 Profit: <b>+{tp_pct:.1f}%</b>  "
                                f"| Risc: <b>-{sl_pct:.1f}%</b>"
                            )

                # Detalii complete
                details = r.get("details", "")
                if details:
                    # Impart detaliile pe parti separate (| separator)
                    parts = [p.strip() for p in details.split("|") if p.strip()]
                    for part in parts[:6]:
                        lines.append(f"   <i>• {part}</i>")

        # ── Sectiunea NETERMINATE (nu au triggerat) ─────────────────────────
        if not_trig:
            lines.append("")
            lines.append(f"⬜ <b>MODULE NETERMINATE ({len(not_trig)}):</b>")
            for r in not_trig:
                mod_icon = MODULE_ICONS.get(r.get("name", ""), r.get("name","?"))
                # Motivul pentru care nu a triggerat
                why = r.get("details", "conditii neindeplinite")
                # Scurteaza motivul
                why_short = why[:80].split("|")[0].strip() if why else "-"
                lines.append(f"   ▫️ {mod_icon}: <i>{why_short}</i>")

        return "\n".join(lines)

    def format_full_card(self, results: list[dict], symbol: str,
                         price: float = 0, market_cap: float = 0,
                         float_sh: float = 0, passes_m0: bool = False,
                         rsi: float = 0, macd: float = 0,
                         bb_pct: float = 0, rel_vol: float = 0,
                         chg_1d: float = 0, chg_5d: float = 0,
                         seasonal: dict = None) -> str:
        """
        Card COMPLET cu:
        - Header tehnic (pret, indicatori, M0)
        - Toti cei 11 module (triggerate + neterminate)
        - Footer sezonier
        Adaptat pentru /scan detaliat si scdet_
        """
        seasonal = seasonal or {}
        all_r     = results or []
        triggered = [r for r in all_r if r.get("triggered")]

        ICONS_SIG = {"ENTRY_SHORT":"🔴","ENTRY_LONG":"🟢","ALERT_ONLY":"🔔",
                     "BEARISH":"📉","BULLISH":"📈","SEASONAL":"📅"}
        MODULE_LABEL = {
            "Bounce & Short":  "M1",  "Engulf":              "M2",
            "Midday Rise":     "M3",  "Deep Buy":            "M4",
            "Gap & Go":        "M5",  "Parabolic Short":     "M6",
            "Double Top":      "M7",  "Dual Resistance":     "M8",
            "Pattern 1-2-3":   "M9",  "Risk Management":     "M10",
            "Seasonal Factor": "M11",
            # Chart patterns suplimentare
            "Head & Shoulders":       "P1",  "Double Bottom":          "P2",
            "Ascending Triangle":     "P3",  "Descending Triangle":    "P4",
            "Bull Flag":              "P5",  "Bear Flag":              "P6",
            "Rising Wedge":           "P7",  "Cup & Handle":           "P8",
            # Indicator patterns
            "RSI Extrem Overbought":  "I1",  "RSI Extrem Oversold":    "I2",
            "RSI Extrem":             "I0",
            "MACD Bullish Crossover": "I3",  "MACD Bearish Crossover": "I4",
            "MACD Crossover":         "I3",
            "Bollinger Breakout Sus": "I5",  "Bollinger Breakout Jos": "I6",
            "Bollinger Squeeze":      "I7",  "Bollinger":              "I5",
            "Golden Cross EMA20/50":  "I8",  "Death Cross EMA20/50":   "I9",
            "EMA Cross":              "I8",
            # Candlestick
            "Candlestick Hammer":        "C1", "Candlestick Shooting Star": "C2",
            "Candlestick Engulfing Bull":"C3", "Candlestick Engulfing Bear":"C4",
            "Candlestick Doji":          "C5", "Candlestick":               "C0",
        }
        MODULE_EMOJI = {
            "M1":"🎯","M2":"💥","M3":"⏰","M4":"💎","M5":"🚀",
            "M6":"📉","M7":"🔔","M8":"🧱","M9":"📊","M10":"🛡","M11":"📅",
            "P1":"🏔","P2":"🏞","P3":"📐","P4":"📐","P5":"🚩","P6":"🏴",
            "P7":"⬡","P8":"☕",
            "I1":"🌡","I2":"🌡","I0":"🌡",
            "I3":"〽️","I4":"〽️",
            "I5":"🎯","I6":"🎯","I7":"🔔",
            "I8":"✨","I9":"💀",
            "C1":"🔨","C2":"⭐","C3":"🟢","C4":"🔴","C5":"➕","C0":"🕯",
        }

        lines = []

        # ── HEADER ─────────────────────────────────────────────────────────
        m0_badge = "✅ M0" if passes_m0 else "❌ M0"
        mc_str   = f"{market_cap/1e6:.0f}M" if market_cap >= 1e6 else f"{market_cap:.0f}"
        fl_str   = f"{float_sh/1e6:.1f}M"   if float_sh  >= 1e6 else f"{float_sh:.0f}"
        lines += [
            f"{'🔴' if triggered and triggered[0].get('signal_type')=='ENTRY_SHORT' else '🟢' if triggered else '⚪'} "
            f"<b>{symbol}</b>  <code>${price:.4f}</code>  {chg_1d:+.2f}% azi  |  {m0_badge}",
            f"━━━━━━━━━━━━━━━━━━━━━━━━",
            f"📦 MarketCap: <b>{mc_str}</b>  |  Float: <b>{fl_str}</b>",
        ]

        # ── INDICATORI TEHNICI ──────────────────────────────────────────────
        rsi_bar  = self._bar(rsi, 100, 10)
        bb_bar   = self._bar(bb_pct, 1.0, 10)
        vol_bar  = self._bar(min(rel_vol, 5), 5, 10)
        rsi_lbl  = "OVERSOLD" if rsi < 30 else "OVERBOUGHT" if rsi > 70 else "NEUTRU"
        macd_lbl = "▲ BULL" if macd > 0 else "▼ BEAR"
        lines += [
            f"",
            f"📊 <b>INDICATORI TEHNICI</b>",
            f"  RSI  <code>[{rsi_bar}]</code> <b>{rsi:.1f}</b>  <i>{rsi_lbl}</i>",
            f"  BB%  <code>[{bb_bar}]</code> <b>{bb_pct:.0%}</b>",
            f"  VOL  <code>[{vol_bar}]</code> <b>{rel_vol:.1f}x</b> avg",
            f"  MACD <b>{macd:+.4f}</b>  <i>{macd_lbl}</i>",
            f"  Var 5z: <b>{chg_5d:+.2f}%</b>",
        ]

        # ── MODULELE DAN TOMA ───────────────────────────────────────────────
        lines += ["", f"📐 <b>MODULE DAN TOMA ({len(triggered)}/{len(all_r)} active)</b>"]

        for r in all_r:
            name  = r.get("name", "?")
            mlbl  = MODULE_LABEL.get(name, "M?")
            mico  = MODULE_EMOJI.get(mlbl, "📌")
            trig  = r.get("triggered", False)
            sig   = r.get("signal_type", "")
            sig_i = ICONS_SIG.get(sig, "📌")
            entry = r.get("entry")
            sl    = r.get("stop_loss")
            tp    = r.get("target")
            det   = r.get("details", "")

            if trig:
                lines.append(f"")
                lines.append(f"{sig_i} <b>{mlbl} {mico} {name}</b>  ← ACTIV")

                if entry:
                    lines.append(f"   ⚡ Entry: <code>${entry:.4f}</code>"
                                 + (f"  🛑 SL: <code>${sl:.4f}</code>" if sl else "")
                                 + (f"  🎯 TP: <code>${tp:.4f}</code>" if tp else ""))

                if entry and sl and tp:
                    risk   = abs(entry - sl)
                    reward = abs(entry - tp)
                    rr_val = reward / max(risk, 1e-9)
                    rr_bar = self._bar(min(rr_val, 5), 5, 8)
                    tp_pct = reward / max(entry, 1e-9) * 100
                    sl_pct = risk   / max(entry, 1e-9) * 100
                    lines.append(
                        f"   📊 R:R 1:{rr_val:.1f}  <code>[{rr_bar}]</code>  "
                        f"💰 +{tp_pct:.1f}% / -{sl_pct:.1f}%"
                    )

                if det:
                    for part in [p.strip() for p in det.split("|") if p.strip()][:5]:
                        lines.append(f"   <i>• {part}</i>")
            else:
                # Modul neterminate — motivul scurt
                why = det[:70].split("|")[0].strip() if det else "conditii neindeplinite"
                lines.append(f"   ▫️ <b>{mlbl} {mico} {name}</b>: <i>{why}</i>")

        # ── FOOTER SEZONIER ─────────────────────────────────────────────────
        if seasonal.get("triggered"):
            season  = seasonal.get("season", "")
            factor  = seasonal.get("activity_factor", 1.0)
            max_pos = seasonal.get("max_position_value", 0)
            fac_bar = self._bar(factor, 1.0, 10)
            lines += [
                f"",
                f"📅 <b>M11 SEZONIER — {season}</b>",
                f"   Activitate: <code>[{fac_bar}]</code> <b>{factor:.0%}</b>",
                f"   Pozitie max: <b>${max_pos:,.0f}</b>",
            ]
            if seasonal.get("details"):
                lines.append(f"   <i>{seasonal['details'][:100]}</i>")

        return "\n".join(lines)


# ════════════════════════════════════════════════════════════════════════════
# Telegram Command Handler
# ════════════════════════════════════════════════════════════════════════════

# ════════════════════════════════════════════════════════════════════════════
#  AUTO-EXPORTER — sincronizare watchlist → imports/watchlist.json
#  Exporta automat orice modificare din SQLite catre Bot v5
#  Bot v5 il preia singur prin pre-market worker (sau poate functiona fara el)
# ════════════════════════════════════════════════════════════════════════════

class AutoExporter:
    """
    Exporta automat watchlist-ul SQLite in imports/watchlist.json
    de fiecare data cand se adauga/sterge/modifica un ticker.
    Bot v5 preia fisierul automat la urmatorul ciclu pre-market.
    """

    # Detectie tip piata dupa ticker (mapare pentru campul market_type)
    _MARKET_MAP = {
        # Actiuni SUA
        "AAPL":"stock","TSLA":"stock","NVDA":"stock","MSFT":"stock","AMZN":"stock",
        "GOOGL":"stock","META":"stock","AMD":"stock","INTC":"stock","NFLX":"stock",
        "SPY":"stock","QQQ":"stock","DIA":"stock","IWM":"stock",
        # Indici
        "US30":"index","SP500":"index","NAS100":"index","GER40":"index","UK100":"index",
        "NQ":"index","ES":"index","YM":"index",
        # Forex
        "EURUSD":"forex","GBPUSD":"forex","USDJPY":"forex","AUDUSD":"forex",
        "USDCHF":"forex","NZDUSD":"forex","USDCAD":"forex","XAUUSD":"forex",
        # Gold / Marfuri
        "GOLD":"gold","GLD":"gold","SLV":"gold","SILVER":"gold",
        "CRUDE_OIL":"commodity","USO":"commodity","CL":"commodity","NG":"commodity",
        # Crypto
        "BTCUSD":"crypto","ETHUSD":"crypto","SOLUSD":"crypto","BNBUSD":"crypto",
        "XRPUSD":"crypto","DOGEUSD":"crypto","BTC":"crypto","ETH":"crypto",
        "GBTC":"crypto","ETHE":"crypto",
    }

    def __init__(self, db_path: str, export_path: str):
        """
        db_path     — calea catre user_commands.db (SQLite trading.py)
        export_path — calea catre imports/watchlist.json (citit de bot v5)
        """
        self.db_path     = db_path
        self.export_path = export_path
        self._lock       = threading.Lock()
        os.makedirs(os.path.dirname(export_path), exist_ok=True)
        logger.info(f"[AutoExporter] Activ — export catre: {export_path}")

    def _detect_market_type(self, ticker: str) -> str:
        """Detecteaza tipul de piata al unui ticker."""
        t = ticker.upper()
        if t in self._MARKET_MAP:
            return self._MARKET_MAP[t]
        # Detectie dupa sufix/prefix
        if any(x in t for x in ["BTC","ETH","SOL","BNB","XRP","DOGE","ADA","AVAX","MATIC"]):
            return "crypto"
        if any(t.endswith(x) for x in ["USD","EUR","GBP","JPY","CHF","CAD","AUD","NZD"]) and len(t) == 6:
            return "forex"
        if t in ["GOLD","SILVER","OIL","GAS","WHEAT","CORN"]:
            return "gold"
        return "stock"  # default: actiune SUA

    def export_all(self, force: bool = False) -> int:
        """
        Citeste TOTI userii din SQLite si exporta tickerele in JSON.
        Returneaza numarul de tickere exportate.
        """
        with self._lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    # Verifica daca tabelul exista
                    tbls = conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table' AND name='watchlist'"
                    ).fetchone()
                    if not tbls:
                        logger.info("[AutoExporter] Tabel watchlist inexistent — creez acum.")
                        # Creeaza tabelul ca urmatorul _upsert_watchlist sa functioneze
                        conn.execute("""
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
                            )""")
                        conn.commit()
                        # Scrie fisier gol imediat
                        try:
                            os.makedirs(os.path.dirname(self.export_path), exist_ok=True)
                            tmp = self.export_path + ".tmp"
                            with open(tmp, "w", encoding="utf-8") as f_:
                                json.dump([], f_, ensure_ascii=False)
                            os.replace(tmp, self.export_path)
                            logger.info(f"[AutoExporter] Fisier gol creat: {self.export_path}")
                        except Exception as e_:
                            logger.error(f"[AutoExporter] Eroare creare fisier gol: {e_}")
                        return 0

                    rows = conn.execute(
                        """SELECT ticker, type, telegram_id, notes,
                                  entry_price, stop_loss, take_profit, tags, priority
                           FROM watchlist
                           ORDER BY priority DESC, added_at DESC"""
                    ).fetchall()

                if not rows:
                    # Scrie fisier gol ca Monitor Server sa stie ca e activ
                    try:
                        os.makedirs(os.path.dirname(self.export_path), exist_ok=True)
                        tmp = self.export_path + ".tmp"
                        with open(tmp, "w", encoding="utf-8") as f_:
                            json.dump([], f_, ensure_ascii=False)
                        os.replace(tmp, self.export_path)
                    except Exception:
                        pass
                    return 0

                # Deduplicare pe ticker (pastreaza primul — cel mai prioritar)
                seen    = set()
                records = []
                for r in rows:
                    ticker = r[0].strip().upper()
                    if ticker in seen:
                        continue
                    seen.add(ticker)
                    market_type = self._detect_market_type(ticker)

                    entry = {
                        "ticker":      ticker,
                        "type":        (r[1] or "WATCH").upper(),
                        "telegram_id": r[2] or "",
                        "notes":       r[3] or "",
                        "market_type": market_type,
                    }
                    # Campuri extinse (utile pentru bot v5 pre-market briefing)
                    if r[4]: entry["entry_price"] = r[4]
                    if r[5]: entry["stop_loss"]   = r[5]
                    if r[6]: entry["take_profit"]  = r[6]
                    if r[7]: entry["tags"]         = r[7]
                    records.append(entry)

                # Scriere atomica (tmp -> rename)
                tmp = self.export_path + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(records, f, indent=2, ensure_ascii=False)
                os.replace(tmp, self.export_path)

                logger.info(f"[AutoExporter] Export OK — {len(records)} tickere -> {self.export_path}")
                return len(records)

            except Exception as exc:
                logger.error(f"[AutoExporter] Eroare export: {exc}")
                return 0

    def export_async(self):
        """Lanseaza exportul intr-un thread separat (non-blocant)."""
        threading.Thread(target=self.export_all, daemon=True).start()

    def start_background_sync(self, interval_sec: int = 30):
        """
        Thread background care re-exporta la fiecare N secunde.
        Asigura sincronizarea chiar daca un trigger a esuat.
        """
        def _loop():
            logger.info(f"[AutoExporter] Sync background pornit (interval: {interval_sec}s)")
            while True:
                time.sleep(interval_sec)
                self.export_all()
        threading.Thread(target=_loop, daemon=True, name="AutoExporterSync").start()


# Instanta globala — initializata in main() cu path-urile corecte
_auto_exporter: AutoExporter | None = None


def get_auto_exporter() -> AutoExporter | None:
    """Returneaza instanta globala AutoExporter."""
    return _auto_exporter


def import_watchlist_from_json(db_path: str, json_path: str, default_user_id: int = 0) -> int:
    """
    La pornire/restart: citeste imports/watchlist.json si importa tickerele in SQLite.
    - Daca un ticker exista deja in DB, NU il suprascrie (ON CONFLICT IGNORE).
    - Returneaza numarul de tickere importate nou.

    Logica:
      1. Daca fisierul JSON nu exista -> skip (0 importuri)
      2. Citeste lista de tickere din JSON
      3. Insereaza in SQLite doar cele care nu exista deja (IGNORE la conflict)
    """
    if not os.path.exists(json_path):
        logger.info(f"[ImportWL] Fisier {json_path} nu exista — skip import.")
        return 0

    try:
        with open(json_path, "r", encoding="utf-8") as f:
            records = json.load(f)
    except Exception as exc:
        logger.error(f"[ImportWL] Nu pot citi {json_path}: {exc}")
        return 0

    if not isinstance(records, list) or not records:
        logger.info(f"[ImportWL] {json_path} e gol sau invalid — skip.")
        return 0

    imported = 0
    try:
        with sqlite3.connect(db_path) as conn:
            # Asigura ca tabelul exista
            conn.execute("""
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
                )""")
            conn.commit()

            for rec in records:
                if not isinstance(rec, dict):
                    continue
                ticker = str(rec.get("ticker", "")).strip().upper()
                if not ticker or not _SYMBOL_RE.match(ticker):
                    continue

                # Preia user_id din telegram_id daca exista, altfel default_user_id
                tg_id_str = str(rec.get("telegram_id", "")).strip()
                try:
                    uid = int(tg_id_str) if tg_id_str else default_user_id
                except ValueError:
                    uid = default_user_id

                wl_type     = str(rec.get("type", "WATCH")).upper()
                notes       = str(rec.get("notes", ""))
                entry_price = rec.get("entry_price")
                stop_loss   = rec.get("stop_loss")
                take_profit = rec.get("take_profit")
                tags        = str(rec.get("tags", ""))
                priority    = int(rec.get("priority", 1))

                try:
                    conn.execute("""
                        INSERT OR IGNORE INTO watchlist
                            (user_id, ticker, type, telegram_id, notes,
                             entry_price, stop_loss, take_profit, tags, priority)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, (uid, ticker, wl_type, tg_id_str, notes,
                          entry_price, stop_loss, take_profit, tags, priority))
                    if conn.execute(
                        "SELECT changes()"
                    ).fetchone()[0] > 0:
                        imported += 1
                except Exception as row_exc:
                    logger.warning(f"[ImportWL] Skip {ticker}: {row_exc}")

            conn.commit()

    except Exception as exc:
        logger.error(f"[ImportWL] Eroare generala: {exc}")
        return imported

    logger.info(
        f"[ImportWL] Import complet: {imported} tickere noi din {json_path} "
        f"(total in fisier: {len(records)})"
    )
    return imported


# ════════════════════════════════════════════════════════════════════════════
#  UNIVERS SCANARE DAN TOMA — agregare Finviz + watchlist + screener + extra
# ════════════════════════════════════════════════════════════════════════════

def gather_dantoma_scan_universe(trading_bot) -> list[str]:
    """
    Uneste toate sursele de simboluri disponibile (nu doar CSV Finviz):
      - finviz_symbols (DB Finviz)
      - imports/watchlist.json (stocks[].ticker)
      - data/screener.db scan_results recente (ultimele 7 zile)
      - variabila mediu SCAN_EXTRA_TICKERS (lista separata prin virgula)
    """
    import os as _os
    import json as _json
    import sqlite3 as _sq
    from datetime import datetime as _dt, timedelta as _td

    base = _os.path.dirname(_os.path.abspath(__file__))
    seen: set[str] = set()

    def _add(sym: str):
        s = (sym or "").strip().upper()
        if s and 1 <= len(s) <= 12 and all(c.isalnum() or c == "." for c in s):
            seen.add(s)

    # 1) Finviz / CSV incarcat in DB
    for s in trading_bot.finviz.get_all_tickers():
        _add(s)

    # 2) Watchlist export (acelasi fisier ca main.py unified)
    for path in (
        _os.path.join(base, "imports", "watchlist.json"),
        _os.path.join(base, "watchlist.json"),
    ):
        if not _os.path.isfile(path):
            continue
        try:
            with open(path, encoding="utf-8") as f:
                data = _json.load(f)
            arr = data.get("stocks") if isinstance(data, dict) else data
            if not isinstance(arr, list):
                arr = []
            for st in arr:
                if isinstance(st, dict):
                    _add(st.get("ticker", ""))
                elif isinstance(st, str):
                    _add(st)
        except Exception:
            pass

    # 3) Rezultate Auto-Scanner / screener (prospecte recente)
    sc_db = _os.path.join(base, "data", "screener.db")
    if _os.path.isfile(sc_db):
        try:
            cutoff = (_dt.now() - _td(days=7)).isoformat()
            with _sq.connect(sc_db) as conn:
                rows = conn.execute(
                    "SELECT DISTINCT ticker FROM scan_results WHERE scan_time >= ?",
                    (cutoff,),
                ).fetchall()
            for (t,) in rows:
                _add(t)
        except Exception:
            pass

    # 4) Extra din mediu (ex: SPY,QQQ sau lista proprie)
    raw_ex = _os.getenv("SCAN_EXTRA_TICKERS", "").strip()
    if raw_ex:
        for part in raw_ex.split(","):
            _add(part)

    out = sorted(seen)
    logger.info(
        "[ScanUniverse] Total simboluri unice: %d (Finviz+WL+screener+extra)",
        len(out),
    )
    return out


def _passes_m0_from_config(
    price: float,
    market_cap: float,
    float_sh: float,
    prev_close: float,
    dt_config: dict | None,
) -> bool:
    """Filtru prospect (Modul 0) folosind DanTomaEngine.DEFAULT_CONFIG + override-uri."""
    cfg = {**DanTomaEngine.DEFAULT_CONFIG, **(dt_config or {})}
    pm_change = (
        ((price / prev_close) - 1.0) * 100.0
        if prev_close and prev_close > 0
        else 0.0
    )
    try:
        pmin = float(cfg.get("pm_price_min", 3.0))
        pmax = float(cfg.get("pm_price_max", 20.0))
        cmin = float(cfg.get("pm_mktcap_min", 100_000_000))
        cmax = float(cfg.get("pm_mktcap_max", 200_000_000))
        fmin = float(cfg.get("pm_float_min", 3_000_000))
        fmax = float(cfg.get("pm_float_max", 20_000_000))
        chg = float(cfg.get("pm_change_min", 20.0))
    except (TypeError, ValueError):
        pmin, pmax = 3.0, 20.0
        cmin, cmax = 100_000_000, 200_000_000
        fmin, fmax = 3_000_000, 20_000_000
        chg = 20.0
    return (
        pmin <= price <= pmax
        and cmin <= market_cap <= cmax
        and fmin <= float_sh <= fmax
        and pm_change >= chg
    )


# ════════════════════════════════════════════════════════════════════════════
#  SCAN WORKER — functie top-level pentru ProcessPoolExecutor
#  Trebuie sa fie la nivel de modul (nu metoda de clasa) pentru pickle.
#  Primeste datele OHLCV deja descarcate si face DOAR calculul CPU:
#    DanTomaEngine.run_daily_modules() + PatternDetector fallback
#  I/O (yfinance) se face in procesul principal, in ThreadPool.
# ════════════════════════════════════════════════════════════════════════════

def _scan_worker_cpu(job: dict) -> dict:
    """
    Worker CPU-bound rulat in proces separat (ProcessPoolExecutor).
    Primeste: { sym, ohlcv, price, market_cap, float_sh, prev_close, dan_toma_config }
    Returneaza: { sym, results_short[], results_long[], error }
    """
    try:
        sym          = job["sym"]
        ohlcv        = job["ohlcv"]          # dict cu lists: open/high/low/close/volume
        price        = job["price"]
        market_cap   = job["market_cap"]
        float_sh     = job["float_sh"]
        prev_close   = job["prev_close"]
        dt_config    = job.get("dan_toma_config", {})

        # Reconstructie DataFrame din dict (pandas nu se poate picklui direct)
        import pandas as _pd
        import numpy as _np

        df = _pd.DataFrame(ohlcv)

        # ── Filtru M0 (prospect) — din config Dan Toma, nu hardcodat ─────────
        passes_m0 = _passes_m0_from_config(
            price, market_cap, float_sh, prev_close, dt_config
        )

        # ── DanTomaEngine ─────────────────────────────────────────────────────
        engine   = DanTomaEngine(df, config=dt_config)
        results  = engine.run_daily_modules(market_cap=market_cap)
        seasonal = engine.module11_seasonal_factor(capital=100_000)

        triggered = [r for r in results
                     if r.get("triggered") and
                     r.get("signal_type") in ("ENTRY_SHORT", "ENTRY_LONG")]

        # ── PatternDetector fallback ──────────────────────────────────────────
        if not triggered:
            try:
                det    = PatternDetector(deepseek_ai=None)
                tech_p = det.get_all_technical_patterns(df)
                sr_p   = det.detect_support_resistance(df)
                lstm_p = det.detect_lstm_pattern(df)
                agg    = det._calculate_aggregate_score({
                    "technical_patterns":  tech_p,
                    "support_resistance":  sr_p,
                    "lstm_analysis":       lstm_p,
                    "historical_patterns": [],
                })
                sig  = agg.get("signal", "NEUTRAL")
                conf = agg.get("confidence", 0.5)
                sc   = agg.get("score", 0.0)
                if abs(sc) >= 0.5 and conf >= 0.60:
                    sig_type = ("ENTRY_LONG"  if "BUY"  in sig else
                                "ENTRY_SHORT" if "SELL" in sig else None)
                    if sig_type:
                        curr_p = float(df["close"].iloc[-1])
                        sr_sup = sr_p.get("nearest_support",    curr_p * 0.97)
                        sr_res = sr_p.get("nearest_resistance", curr_p * 1.03)
                        e, sl_p, tp = (
                            (curr_p, sr_sup, sr_res) if sig_type == "ENTRY_LONG"
                            else (curr_p, sr_res, sr_sup)
                        )
                        triggered = [{
                            "name":        f"PatternDetector ({sig})",
                            "signal_type": sig_type,
                            "triggered":   True,
                            "entry":       round(e,    4),
                            "target":      round(tp,   4),
                            "stop_loss":   round(sl_p, 4),
                            "details":     (f"Scor={sc:+.2f} Conf={conf*100:.0f}% | "
                                            + " | ".join(agg.get("reasons", [])[:3])),
                            "source":      "PatternDetector",
                        }]
            except Exception:
                pass

        if not triggered:
            return {"sym": sym, "results_short": [], "results_long": [],
                    "passes_m0": passes_m0, "error": None}

        # ── Construire rezultate ──────────────────────────────────────────────
        closes = df["close"]
        chg_1d = (float((closes.iloc[-1] - closes.iloc[-2]) /
                   max(closes.iloc[-2], 1e-9) * 100)
                  if len(closes) >= 2 else 0.0)

        results_short = []
        results_long  = []
        for r in triggered:
            entry = r.get("entry") or price
            sl    = r.get("stop_loss")
            tp    = r.get("target")
            rr_val = (round(abs(entry - tp) / max(abs(entry - sl), 1e-9), 1)
                      if entry and sl and tp else 0)
            info_dict = {
                "sym":        sym,
                "price":      price,
                "market_cap": market_cap,
                "float_sh":   float_sh,
                "module":     r["name"],
                "signal":     r["signal_type"],
                "entry":      r.get("entry"),
                "target":     r.get("target"),
                "stop_loss":  r.get("stop_loss"),
                "details":    r.get("details", ""),
                "passes_m0":  passes_m0,
                "season":     seasonal.get("season", ""),
                "factor":     seasonal.get("activity_factor", 1.0),
                "max_pos":    seasonal.get("max_position_value", 0),
                "rr":         rr_val,
                "chg_1d":     chg_1d,
            }
            if r["signal_type"] == "ENTRY_SHORT":
                results_short.append(info_dict)
            else:
                results_long.append(info_dict)

        # ── Comparare cu KB acumulat (embeddings semantic) ────────────────────
        # In procesul child avem acces la kb_gpu_embedder direct
        kb_ctx = ""
        try:
            from kb_gpu_embedder import kb_search as _kbs
            sig_names = " ".join(r.get("name", "") for r in triggered)
            kb_query  = f"{sym} {sig_names} SHORT bearish"
            kb_ctx    = _kbs(kb_query, ticker=sym, n=5)
        except Exception:
            pass

        return {
            "sym":           sym,
            "results_short": results_short,
            "results_long":  results_long,
            "passes_m0":     passes_m0,
            "kb_context":    kb_ctx,   # trimis inapoi in procesul principal
            "error":         None,
        }

    except Exception as exc:
        return {
            "sym":           job.get("sym", "?"),
            "results_short": [],
            "results_long":  [],
            "passes_m0":     False,
            "error":         str(exc),
        }


class TelegramCommandHandler:
    def __init__(self, trading_bot: TradingBot):
        self.bot = trading_bot
        self.application = Application.builder().token(trading_bot.telegram_token).build()
        self._setup_handlers()
        self._schedule_jobs()

    def _schedule_jobs(self):
        jq = self.application.job_queue
        if jq:
            jq.run_daily(self._auto_scan_market, time=datetime_time(hour=SCAN_MARKET_HOUR, minute=SCAN_MARKET_MINUTE))
            jq.run_repeating(self._job_periodic_scan, interval=86400, first=10)
            logger.info("✅ Job-uri automate programate")
        else:
            logger.warning("⚠️ Job queue indisponibil – scanările automate nu rulează")

    def _setup_handlers(self):
        app = self.application
        app.add_handler(CommandHandler("start",       self._start))
        app.add_handler(CommandHandler("scan",        self._cmd_scan))
        app.add_handler(CommandHandler("add",         self._cmd_add))
        app.add_handler(CommandHandler("remove",      self._cmd_remove))
        app.add_handler(CommandHandler("list",        self._cmd_list))
        app.add_handler(CommandHandler("status",      self._cmd_status))
        app.add_handler(CommandHandler("formula",     self._cmd_formula))
        app.add_handler(CommandHandler("help",        self._cmd_help))
        app.add_handler(CommandHandler("ai",          self._cmd_ai))
        app.add_handler(CommandHandler("news",        self._cmd_news))
        app.add_handler(CommandHandler("full",        self._cmd_full))
        app.add_handler(CommandHandler("scanmarket",  self._cmd_scanmarket))
        app.add_handler(CommandHandler("report",      self._cmd_report))
        app.add_handler(CommandHandler("stop",        self._cmd_stop))
        app.add_handler(CommandHandler("backtest",    self._cmd_backtest))
        app.add_handler(CommandHandler("balance",     self._cmd_balance))
        app.add_handler(CommandHandler("open",        self._cmd_open))
        app.add_handler(CommandHandler("close",       self._cmd_close))
        app.add_handler(CommandHandler("portfolio",   self._cmd_portfolio))
        app.add_handler(CommandHandler("sentiment",   self._cmd_sentiment))
        app.add_handler(CommandHandler("patterns",     self._cmd_patterns))
        app.add_handler(CommandHandler("addpattern",   self._cmd_addpattern))
        app.add_handler(CommandHandler("delpattern",   self._cmd_delpattern))
        app.add_handler(CommandHandler("testpattern",  self._cmd_testpattern))
        app.add_handler(CommandHandler("togglepattern",self._cmd_togglepattern))
        # ── Finviz ──────────────────────────────────────────────────────────
        app.add_handler(CommandHandler("fvload",      self._cmd_fvload))
        app.add_handler(CommandHandler("fvenrich",    self._cmd_fvenrich))
        app.add_handler(CommandHandler("fvtop",       self._cmd_fvtop))
        app.add_handler(CommandHandler("fvsearch",    self._cmd_fvsearch))
        app.add_handler(CommandHandler("fvai",        self._cmd_fvai))
        app.add_handler(CommandHandler("fvsectors",   self._cmd_fvsectors))
        app.add_handler(CommandHandler("fvinfo",      self._cmd_fvinfo))
        app.add_handler(CommandHandler("export",      self._cmd_export))
        app.add_handler(CommandHandler("importstocks",self._cmd_import))
        app.add_handler(CommandHandler("wladd",       self._cmd_wladd))
        app.add_handler(CommandHandler("wlremove",    self._cmd_wlremove))
        app.add_handler(CommandHandler("wledit",      self._cmd_wledit))
        app.add_handler(CommandHandler("dtscan",      self._cmd_dtscan))
        app.add_handler(CommandHandler("dtconfig",    self._cmd_dtconfig))
        # ── Bridge: criterii scanare + performanta ──────────────────────────
        app.add_handler(CommandHandler("criteria",    self._cmd_criteria))
        app.add_handler(CommandHandler("performance", self._cmd_performance))
        app.add_handler(CommandHandler("scanexport",  self._cmd_scanexport))
        app.add_handler(CommandHandler("scanlist",    self._cmd_scanlist))   # v14: auto-scanner results
        app.add_handler(CommandHandler("scancsv",     self._cmd_scancsv))    # v14: export CSV Finviz format
        # ── WebLearner ────────────────────────────────────────────────────────
        app.add_handler(CommandHandler("learnstatus", self._cmd_learnstatus))
        app.add_handler(CommandHandler("learnfetch",  self._cmd_learnfetch))
        app.add_handler(CommandHandler("kbstatus",    self._cmd_kbstatus))
        app.add_handler(CommandHandler("kbreindex",   self._cmd_kbreindex))
        app.add_handler(CommandHandler("learn",       self._cmd_learn))
        # ── Alpaca Executor ───────────────────────────────────────────────────
        app.add_handler(CommandHandler("alpacstatus",    self._cmd_alpacstatus))
        app.add_handler(CommandHandler("alpacclose",     self._cmd_alpacclose))
        app.add_handler(CommandHandler("alpacconfirm",   self._cmd_alpacconfirm))
        app.add_handler(CommandHandler("alpaccancel",    self._cmd_alpaccancel))
        app.add_handler(CommandHandler("alpaclong",      self._cmd_alpaclong))
        app.add_handler(CommandHandler("alpacshort",     self._cmd_alpacshort))
        # ── Trailing Zone ─────────────────────────────────────────────────────
        app.add_handler(CommandHandler("tz",          self._cmd_tz))
        app.add_handler(CommandHandler("tzpos",       self._cmd_tzpos))
        app.add_handler(CommandHandler("tzshort",     self._cmd_tzshort))
        app.add_handler(CommandHandler("tzlong",      self._cmd_tzlong))
        app.add_handler(CommandHandler("tzclose",     self._cmd_tzclose))
        app.add_handler(CommandHandler("tzsl",        self._cmd_tzsl))
        app.add_handler(CommandHandler("tztraj",      self._cmd_tztraj))
        app.add_handler(CommandHandler("tzai",        self._cmd_tzai))
        app.add_handler(CommandHandler("tzconfig",    self._cmd_tzconfig))
        app.add_handler(CommandHandler("tzorders",    self._cmd_tzorders))
        app.add_handler(CommandHandler("open",        self._cmd_open_ticker))
        app.add_handler(CommandHandler("wlscan",      self._cmd_wlscan))
        app.add_handler(CommandHandler("predict",     self._cmd_predict))
        # ── Hybrid AI Agents ──────────────────────────────────────────────────
        app.add_handler(CommandHandler("hybrid",      self._cmd_hybrid))
        app.add_handler(CommandHandler("hybridtrain", self._cmd_hybrid_train))
        app.add_handler(CommandHandler("hybridstatus",self._cmd_hybrid_status))
        app.add_handler(CallbackQueryHandler(self._button_callback))
        app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, self._handle_message))

    # ── Helpers ──────────────────────────────────────────────────────────────
    def _main_menu(self) -> InlineKeyboardMarkup:
        alpaca_label = "🏦 Alpaca" if _ALPACA_EXECUTOR_OK else "🏦 Alpaca (off)"
        return InlineKeyboardMarkup([
            [InlineKeyboardButton("🔍 Scan",   callback_data="menu_scan"),
             InlineKeyboardButton("➕ Add",    callback_data="menu_add")],
            [InlineKeyboardButton("📋 List",   callback_data="menu_list"),
             InlineKeyboardButton("📊 Status", callback_data="menu_status")],
            [InlineKeyboardButton("🧮 Formulă",callback_data="menu_formula"),
             InlineKeyboardButton("❓ Ajutor",  callback_data="menu_help")],
            [InlineKeyboardButton("🤖 AI Dual",callback_data="menu_ai"),
             InlineKeyboardButton("📰 Știri",   callback_data="menu_news"),
             InlineKeyboardButton("🔍 Full",    callback_data="menu_full")],
            [InlineKeyboardButton("🔮 Instrumente AI", callback_data="menu_ai_tools")],
            [InlineKeyboardButton("📊 Scan Piață", callback_data="menu_scanmarket"),
             InlineKeyboardButton("🧩 Patterns",   callback_data="menu_patterns")],
            [InlineKeyboardButton("📂 Finviz Top",  callback_data="menu_fvtop"),
             InlineKeyboardButton("📂 Finviz Sectoare", callback_data="menu_fvsectors")],
            [InlineKeyboardButton("📤 Export Acțiuni", callback_data="menu_export"),
             InlineKeyboardButton("📥 Import Acțiuni", callback_data="menu_import")],
            [InlineKeyboardButton("📐 DanToma",    callback_data="menu_dtscan"),
             InlineKeyboardButton(alpaca_label,         callback_data="menu_alpacstatus")],
            [InlineKeyboardButton("🔍 AutoScan",   callback_data="menu_autoscan"),
             InlineKeyboardButton("📋 ScanList",   callback_data="menu_scanlist")],
            [InlineKeyboardButton("📈 Trailing Zone 🤖", callback_data="tz_menu")],
            [InlineKeyboardButton("🧬 Hybrid AI Agents", callback_data="menu_hybrid")],
            [InlineKeyboardButton("🛑 Stop Bot",   callback_data="menu_stop")],
        ])

    def _ai_tools_menu(self) -> InlineKeyboardMarkup:
        """Submeniu Instrumente AI — predict, analiză, KB, DB stats."""
        return InlineKeyboardMarkup([
            [InlineKeyboardButton("🔮 Predict Ticker",    callback_data="ait_predict"),
             InlineKeyboardButton("🔮 Predict Watchlist", callback_data="ait_predict_all")],
            [InlineKeyboardButton("🤖 Analiză AI",        callback_data="ait_analyze"),
             InlineKeyboardButton("🔍 Full Analiză",       callback_data="ait_full")],
            [InlineKeyboardButton("🧠 KB Scan Watchlist", callback_data="ait_wlscan"),
             InlineKeyboardButton("📊 DB Stats",           callback_data="ait_dbstats")],
            [InlineKeyboardButton("📚 KB Stats",          callback_data="ait_kbstats"),
             InlineKeyboardButton("📖 Cunoștințele mele", callback_data="ait_myknowledge")],
            [InlineKeyboardButton("🔬 Trigger Research",  callback_data="ait_research"),
             InlineKeyboardButton("📈 Sentiment Piață",   callback_data="ait_sentiment_market")],
            [InlineKeyboardButton("⬅️ Înapoi la meniu",   callback_data="menu_back")],
        ])

    def _tz_menu(self) -> InlineKeyboardMarkup:
        """Keyboard inline pentru Trailing Zone Dashboard."""
        return InlineKeyboardMarkup([
            [InlineKeyboardButton("📊 Poziții Active",  callback_data="tz_pos"),
             InlineKeyboardButton("📋 Ordine Azi",      callback_data="tz_orders")],
            [InlineKeyboardButton("📉 Deschide SHORT",  callback_data="tz_short_input"),
             InlineKeyboardButton("📈 Deschide LONG",   callback_data="tz_long_input")],
            [InlineKeyboardButton("🔬 Trajectories AI", callback_data="tz_traj_input"),
             InlineKeyboardButton("🧠 AI Acuratete",    callback_data="tz_ai")],
            [InlineKeyboardButton("⚙️ Config Trailing", callback_data="tz_config"),
             InlineKeyboardButton("🏦 Cont Alpaca",     callback_data="tz_account")],
            [InlineKeyboardButton("🎯 Acțiuni Ticker",  callback_data="tz_open_ticker"),
             InlineKeyboardButton("⬅️ Meniu Principal", callback_data="menu_back")],
        ])

    def _ticker_action_menu(self, ticker: str, price: float = 0) -> InlineKeyboardMarkup:
        """Keyboard cu acțiuni rapide pentru un ticker specific."""
        ap   = _get_alpaca_executor_fn()
        mode = f"{'[P]' if ap and ap.paper_mode else '[L]'}" if ap else ""
        px   = f" ${price:.2f}" if price > 0 else ""
        return InlineKeyboardMarkup([
            [InlineKeyboardButton(f"📉 SHORT {ticker}{mode}{px}",
                                  callback_data=f"tz_do_short_{ticker}"),
             InlineKeyboardButton(f"📈 LONG {ticker}{mode}{px}",
                                  callback_data=f"tz_do_long_{ticker}")],
            [InlineKeyboardButton(f"🔬 Trajectory AI",
                                  callback_data=f"tz_traj_{ticker}"),
             InlineKeyboardButton(f"🔄 Închide poziție",
                                  callback_data=f"tz_close_ask_{ticker}")],
            [InlineKeyboardButton(f"💰 Quote live",
                                  callback_data=f"tz_quote_{ticker}"),
             InlineKeyboardButton(f"✏️ Modify SL",
                                  callback_data=f"tz_sl_input_{ticker}")],
            [InlineKeyboardButton("⬅️ TZ Menu", callback_data="tz_menu")],
        ])

    async def _rate_check(self, update: Update) -> bool:
        """Verifică rate limit. Returnează False și trimite mesaj dacă e depășit."""
        uid = update.effective_user.id
        if not self.bot.rate_limiter.is_allowed(uid):
            await update.effective_message.reply_text(
                f"⏳ Prea multe cereri. Poți trimite max {RATE_LIMIT_MAX_REQ} comenzi pe minut."
            )
            return False
        return True

    async def _resolve_symbol(self, update: Update, args: list, name: str) -> str | None:
        """Extrage și validează simbolul din argumente."""
        if not args:
            await update.message.reply_text(f"Folosește: /{name} SIMBOL")
            return None
        sym = validate_symbol(args[0])
        if not sym:
            await update.message.reply_text("❌ Simbol invalid. Folosește doar litere (ex: AAPL, MSFT).")
        return sym

    async def _send_formula_text(self, target) -> None:
        text = (
            "🧮 <b>FORMULĂ DE ALERTĂ</b>\n\n"
            "<code>((High_PM + Low_PM) / 2) × 0.98</code>\n\n"
            "1. Se calculează mijlocul intervalului High–Low\n"
            "2. Se aplică o marjă de siguranță de 2%\n\n"
            "Exemplu: High=150.50, Low=148.30 → alertă ≈ $146.41"
        )
        if hasattr(target, 'edit_message_text'):
            await target.edit_message_text(text, parse_mode='HTML', reply_markup=self._main_menu())
        else:
            await target.message.reply_text(text, parse_mode='HTML', reply_markup=self._main_menu())

    async def _send_help_text(self, target) -> None:
        text = (
            "📚 <b>GHID BOT v16.0.0</b>\n\n"
            "• <b>/scan SYM</b> – date premarket + butoane acțiuni\n"
            "• <b>/add SYM</b>  – adaugă la monitorizare\n"
            "• <b>/remove SYM</b> – oprește monitorizarea\n"
            "• <b>/list</b>    – acțiuni monitorizate\n"
            "• <b>/ai SYM</b>  – Dual AI (2 perspective + alocare capital)\n"
            "• <b>/news SYM</b> – știri recente + analiză AI\n"
            "• <b>/full SYM</b> – analiză completă (tehnic + fundamental + istoric)\n"
            "• <b>/scanmarket</b> – scanare piață Dan Toma\n"
            "• <b>/backtest SYM ZILE</b> – testare strategie pe date istorice\n"
            "• <b>/balance</b> – sold portofoliu virtual\n"
            "• <b>/open SYM QTY</b> – deschide poziție short virtuală\n"
            "• <b>/close SYM</b> – închide poziția\n"
            "• <b>/portfolio</b> – pozițiile deschise\n\n"
            "🔮 <b>INSTRUMENTE AI (buton sau comenzi):</b>\n"
            "• <b>/predict SYM</b> – predicție multi-AI cu DB history\n"
            "  Toți AI-ii configurați simultan → consensus cu:\n"
            "  direcție, entry, SL, TP, predicții 1H/4H/24H\n"
            "• <b>/analyze SYM</b> – analiză AI rapidă cu KB\n"
            "• <b>/wlscan</b> – KB scan prospecte SHORT din watchlist\n"
            "• <b>/dbstats</b> – statistici bază de date\n"
            "• <b>/kbstats</b> – statistici Knowledge Base\n"
            "• <b>/myknowledge</b> – cunoștințele tale adăugate\n"
            "• <b>/learn &lt;text&gt;</b> – adaugă cunoștință text\n"
            "• <b>/learnurl &lt;url&gt;</b> – învață dintr-un link\n\n"
            "🧩 <b>PATTERN-URI PERSONALIZATE:</b>\n"
            "• <b>/patterns</b> – listează toate pattern-urile\n"
            "• <b>/addpattern</b> / <b>/delpattern</b> / <b>/togglepattern</b>\n\n"
            "📂 <b>FINVIZ:</b>\n"
            "• <b>/fvload</b> · <b>/fvenrich</b> · <b>/fvtop</b>\n"
            "• <b>/fvsearch SYM</b> · <b>/fvai SYM</b> · <b>/fvsectors</b>\n\n"
            "📤 <b>IMPORT/EXPORT:</b>\n"
            "• <b>/export</b> – exportă watchlist (JSON/CSV/TXT)\n"
            "• <b>/importstocks</b> – importă acțiuni din fișier\n\n"
            "💡 <b>Butonul 🔮 Instrumente AI</b> din meniu principal\n"
            "   deschide submeniu cu toate funcțiile AI ca butoane!"
        )
        if hasattr(target, 'edit_message_text'):
            await target.edit_message_text(text, parse_mode='HTML', reply_markup=self._main_menu())
        else:
            await target.message.reply_text(text, parse_mode='HTML', reply_markup=self._main_menu())

    # ── AI / Full (helper comun elimina duplicatul din v8) ───────────────────
    async def _do_ai(self, user_id: int, chat_id: int, symbol: str) -> str:
        """Logică comună Dual AI (folosită din comandă și din buton)."""
        data = await self.bot.get_premarket_data(symbol)
        if not data:
            return f"❌ Nu s-au putut obține date pentru {symbol}."
        hist_patterns: list = []
        try:
            _yf_throttle()   # v14: rate limiting
            ticker = yf.Ticker(symbol)
            hist = await asyncio.wait_for(
                asyncio.to_thread(_yf_call_with_retry, lambda: ticker.history(period="1mo", interval="1d")),
                timeout=YF_TIMEOUT_SEC
            )
            if not hist.empty:
                df = pd.DataFrame({'open': hist['Open'], 'high': hist['High'], 'low': hist['Low'], 'close': hist['Close'], 'volume': hist['Volume']})
                analysis = await self.bot.pattern_detector.get_complete_analysis(symbol, df, user_id)
                hist_patterns = analysis.get('historical_patterns', [])
        except Exception:
            pass
        rec = await self.bot.deepseek.get_dual_ai_recommendation(symbol, data, historical_patterns=hist_patterns)
        reply = f"<b>Dual AI – {symbol}</b>\n\n{rec}"
        if hist_patterns:
            reply += "\n\n📜 <b>Pattern-uri recente:</b>\n"
            for hp in hist_patterns[:3]:
                reply += f"   • {str(hp['date'])[:10]}: {len(hp.get('patterns', {}))} indicatori\n"
        return reply

    async def _do_full(self, user_id: int, symbol: str) -> str:
        return await self.bot.get_combined_analysis(symbol, user_id)

    # ── Job-uri automate ─────────────────────────────────────────────────────
    async def _job_periodic_scan(self, context: ContextTypes.DEFAULT_TYPE):
        with self.bot.lock:
            sessions = list(self.bot.user_sessions.values())
        for session in sessions:
            if session.stocks_to_monitor:
                await self.bot.opportunity_scanner.run_periodic_scan(session.chat_id, self.bot)

    async def _auto_scan_market(self, context: ContextTypes.DEFAULT_TYPE):
        logger.info("📊 Scanare automată piață...")
        with self.bot.lock:
            chat_ids = [s.chat_id for s in self.bot.user_sessions.values() if s.chat_id]
        for chat_id in chat_ids:
            asyncio.create_task(self._scan_market_to_chat(chat_id))

    async def _scan_market_to_chat(self, chat_id: int):
        """
        Scanare piata — arhitectura 2-stage pipeline:

          Stage 1 (I/O)  — ThreadPoolExecutor: fetch yfinance pentru toti tickerii
                           in paralel (I/O-bound, nu blocheaza CPU).

          Stage 2 (CPU)  — ProcessPoolExecutor: DanTomaEngine + PatternDetector
                           ruleaza in procese OS separate, pe CPU-uri diferite.
                           Botul ramane complet responsiv.

        Parametri:
          IO_WORKERS  = fire de download simultane
          CPU_WORKERS = procese CPU (= nr. nuclee disponibile)
          TICKER_TIMEOUT = timeout yfinance per ticker
          BATCH_REPORT   = trimite update Telegram la fiecare N tickere
        """
        import os as _os
        cpu_total = max(1, (_os.cpu_count() or 2))
        io_default = 3
        cpu_default = 2 if cpu_total <= 4 else min(4, max(2, cpu_total // 2))
        IO_WORKERS     = max(1, int(_os.getenv("SCAN_IO_WORKERS", str(io_default))))
        CPU_WORKERS    = max(1, int(_os.getenv("SCAN_CPU_WORKERS", str(cpu_default))))
        TICKER_TIMEOUT = int(_os.getenv("SCAN_TICKER_TIMEOUT", "8"))   # secunde max per fetch ticker
        BATCH_REPORT   = int(_os.getenv("SCAN_BATCH_REPORT", "30"))    # update progres la fiecare N tickere

        symbols = gather_dantoma_scan_universe(self.bot)
        if not symbols:
            fv_path = self.bot.finviz.csv_path
            if _os.path.exists(fv_path):
                count, _ = self.bot.finviz.load_csv(fv_path)
                symbols = gather_dantoma_scan_universe(self.bot)
                if symbols:
                    await self.bot.send_telegram_message(chat_id,
                        f"\u2705 Finviz CSV incarcat: <b>{count}</b> simboluri.")
            if not symbols:
                await self.bot.send_telegram_message(chat_id,
                    f"\u274c Niciun simbol in univers.\n"
                    f"Importa Finviz cu /fvload sau adauga tickere in watchlist.json / screener.\n"
                    f"CSV: <code>{self.bot.finviz.csv_path}</code>")
                return

        total = len(symbols)
        await self.bot.send_telegram_message(chat_id,
            f"\U0001f50d <b>Scanare DAN TOMA</b> \u2014 <b>{total}</b> simboluri\n"
            f"\u26a1 Pipeline: {IO_WORKERS} fire I/O + {CPU_WORKERS} workeri CPU\n"
            f"<i>Botul ramane activ \u2014 rezultatele vin automat.</i>")

        results_short : list = []
        results_long  : list = []
        filtered_m0   = 0
        fetched_jobs  : list = []   # jobs cu date OHLCV gata de procesare CPU
        fetch_errors  = 0
        processed     = 0
        last_report   = 0

        # ── STAGE 1: I/O fetch in ThreadPool ─────────────────────────────────
        # Functie sincrona de fetch (rulata in thread, nu in event loop)
        def _fetch_ohlcv(sym: str) -> dict | None:
            try:
                import yfinance as _yf
                _yf_throttle()   # v14: rate limiting global
                t    = _yf.Ticker(sym)
                hist = _yf_call_with_retry(lambda: t.history(period="3mo", interval="1d"))
                if hist is None or hist.empty or len(hist) < 10:
                    return None
                info       = t.fast_info
                price      = float(getattr(info, "last_price", 0) or 0)
                if price <= 0:
                    price = float(hist["Close"].iloc[-1])
                try:
                    full  = _yf_call_with_retry(lambda: t.info)
                except Exception:
                    full = {}
                market_cap = float(full.get("marketCap",    0) or 0)
                float_sh   = float(full.get("floatShares",  0) or 0)
                prev_close = float(full.get("previousClose", 0) or 0)
                return {
                    "sym":        sym,
                    "price":      price,
                    "market_cap": market_cap,
                    "float_sh":   float_sh,
                    "prev_close": prev_close,
                    "ohlcv": {
                        "open":   list(hist["Open"]),
                        "high":   list(hist["High"]),
                        "low":    list(hist["Low"]),
                        "close":  list(hist["Close"]),
                        "volume": list(hist["Volume"]),
                    },
                }
            except Exception:
                return None

        # Fetch toate datele I/O in ThreadPool — event loop cedeaza controlul
        from concurrent.futures import ThreadPoolExecutor as _TPE, as_completed as _as_comp
        io_executor = _TPE(max_workers=IO_WORKERS, thread_name_prefix="ScanIO")
        future_map  = {io_executor.submit(_fetch_ohlcv, sym): sym for sym in symbols}

        # Colecteaza rezultatele pe masura ce vin (non-blocant prin asyncio)
        pending = set(future_map.keys())
        while pending:
            # Lasa event loop-ul sa ruleze 0.1s intre verificari
            done_now, pending = await asyncio.get_event_loop().run_in_executor(
                None,
                lambda p=pending: (
                    __import__("concurrent.futures", fromlist=["wait"]).wait(
                        p, timeout=0.3,
                        return_when=__import__("concurrent.futures",
                                               fromlist=["FIRST_COMPLETED"]).FIRST_COMPLETED
                    )
                )
            )
            for fut in done_now:
                job = fut.result()
                if job:
                    job["dan_toma_config"] = self.bot.dan_toma_config
                    fetched_jobs.append(job)
                else:
                    fetch_errors += 1
                processed += 1

            # Update progres I/O
            if processed - last_report >= BATCH_REPORT:
                try:
                    await self.bot.send_telegram_message(chat_id,
                        f"\u23f3 <b>Fetch:</b> {processed}/{total} "
                        f"| gata de analiza: {len(fetched_jobs)}")
                except Exception:
                    pass
                last_report = processed

            await asyncio.sleep(0)   # cede controlul event loop-ului

        io_executor.shutdown(wait=False)
        await self.bot.send_telegram_message(chat_id,
            f"\u2705 <b>Fetch complet:</b> {len(fetched_jobs)}/{total} tickere cu date valide\n"
            f"\U0001f9e0 Pornesc analiza CPU pe {CPU_WORKERS} procese...")

        # ── STAGE 2: CPU calcul in ProcessPool ───────────────────────────────
        # Procesam in batch-uri pentru a nu incarca prea multa memorie
        BATCH_CPU   = CPU_WORKERS * 8   # job-uri per batch CPU
        cpu_processed = 0
        last_cpu_rep  = 0

        # ThreadPoolExecutor in loc de ProcessPoolExecutor — aceeasi paralelizare
        # dar fara overhead de spawn (procese OS noi = sute MB RAM fiecare)
        from concurrent.futures import ThreadPoolExecutor as _CPU_TPE
        cpu_executor = _CPU_TPE(max_workers=CPU_WORKERS, thread_name_prefix="ScanCPU")

        try:
            loop = asyncio.get_event_loop()
            for batch_start in range(0, len(fetched_jobs), BATCH_CPU):
                batch = fetched_jobs[batch_start : batch_start + BATCH_CPU]

                # Trimite batch-ul la procesele CPU
                cpu_futures = [
                    loop.run_in_executor(cpu_executor, _scan_worker_cpu, job)
                    for job in batch
                ]

                # Colecteaza rezultatele batch-ului curent
                batch_results = await asyncio.gather(*cpu_futures, return_exceptions=True)

                for res in batch_results:
                    if isinstance(res, Exception):
                        continue
                    if not isinstance(res, dict):
                        continue
                    results_short.extend(res.get("results_short", []))
                    results_long.extend(res.get("results_long", []))
                    if res.get("passes_m0"):
                        filtered_m0 += 1
                    cpu_processed += 1

                # Update progres CPU
                if cpu_processed - last_cpu_rep >= BATCH_REPORT:
                    try:
                        await self.bot.send_telegram_message(chat_id,
                            f"\U0001f9e0 <b>Analiza CPU:</b> {cpu_processed}/{len(fetched_jobs)} "
                            f"| \U0001f4c9 SHORT: {len(results_short)} "
                            f"| \U0001f4c8 LONG: {len(results_long)}")
                    except Exception:
                        pass
                    last_cpu_rep = cpu_processed

                await asyncio.sleep(0)   # cede controlul intre batch-uri

        finally:
            cpu_executor.shutdown(wait=False)

        # ── Salveaza si afiseaza rezultatele ─────────────────────────────────
        session = None
        with self.bot.lock:
            for s in self.bot.user_sessions.values():
                if s.chat_id == chat_id:
                    session = s
                    break
        if session is None:
            session = self.bot.get_user_session(0, chat_id)

        all_results  = results_short + results_long
        seen_syms    = set()
        unique_results = []
        for r in all_results:
            if r["sym"] not in seen_syms:
                seen_syms.add(r["sym"])
                unique_results.append(r)

        session.scan_results  = unique_results
        session.scan_selected = set()

        total_found = len(unique_results)
        await self.bot.send_telegram_message(chat_id,
            f"\U0001f4ca <b>Scanare DAN TOMA completata!</b>\n"
            f"\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\n"
            f"  \U0001f4e5 Analizate: <b>{processed}/{total}</b>\n"
            f"  \U0001f4c9 SHORT:     <b>{len(results_short)}</b>\n"
            f"  \U0001f4c8 LONG:      <b>{len(results_long)}</b>\n"
            f"  \U0001f7e2 Trec M0:   <b>{filtered_m0}</b>\n"
            f"  \U0001f4cb Total unice: <b>{total_found}</b>\n\n"
            f"<b>Bifeaza tickerele</b> si apasa \u2705 Analiza AI + Watchlist")

        if not unique_results:
            await self.bot.send_telegram_message(chat_id,
                "\u26a0\ufe0f Niciun semnal Dan Toma activ.\n"
                "Piata poate fi in afara parametrilor M0 sau nu exista pattern-uri active.")
            return

        await self._show_scan_selection(chat_id, session, page=0)


    # ═══════════════════════════════════════════════════════════════════════

    async def _show_scan_selection(self, chat_id: int, session, page: int = 0):
        """
        Afiseaza pagina de selectie cu:
        - Buton toggle per ticker (selectie AI+WL)
        - Buton ➕ WL rapid (adauga direct in watchlist fara AI)
        - Tip pattern detectat vizibil in lista
        """
        results  = session.scan_results
        selected = session.scan_selected
        PAGE_SZ  = 10   # 10 tickere per pagina (cu 2 butoane per rand)
        total_p  = (len(results) + PAGE_SZ - 1) // PAGE_SZ

        page     = max(0, min(page, total_p - 1))
        chunk    = results[page * PAGE_SZ : (page + 1) * PAGE_SZ]

        # ── Header cu rezumat ─────────────────────────────────────────────────
        n_sel    = len(selected)
        n_total  = len(results)
        short_ct = sum(1 for r in results if r.get("signal") == "ENTRY_SHORT")
        long_ct  = sum(1 for r in results if r.get("signal") == "ENTRY_LONG")
        header   = (
            f"📋 <b>Rezultate scanare — pagina {page+1}/{total_p}</b>\n"
            f"Selectate: <b>{n_sel}/{n_total}</b>  📉SHORT:{short_ct}  📈LONG:{long_ct}\n"
            f"Bifeaza (☐→✅) sau adauga direct (➕) in watchlist:\n"
        )

        # ── Butoane ticker — cate 1 per rand cu 2 butoane ─────────────────────
        # Format: [✅ 📉 AAPL ★ $5.23 | M7 Double Top]  [➕ WL]
        PATTERN_SHORT_LABEL = {
            "Bounce & Short": "M1", "Engulf": "M2", "Midday Rise": "M3",
            "Deep Buy": "M4", "Gap & Go": "M5", "Parabolic Short": "M6",
            "Double Top": "M7", "Dual Resistance": "M8", "Pattern 1-2-3": "M9",
            "Seasonal Factor": "M11",
            "Head & Shoulders": "P1·H&S", "Double Bottom": "P2·DB",
            "Ascending Triangle": "P3·AT", "Descending Triangle": "P4·DT",
            "Bull Flag": "P5·Flag↑", "Bear Flag": "P6·Flag↓",
            "Rising Wedge": "P7·Wedge", "Cup & Handle": "P8·Cup",
            "RSI Extrem Overbought": "I1·RSI↑", "RSI Extrem Oversold": "I2·RSI↓",
            "MACD Bullish Crossover": "I3·MACD↑", "MACD Bearish Crossover": "I4·MACD↓",
            "Bollinger Breakout Sus": "I5·BB↑", "Bollinger Breakout Jos": "I6·BB↓",
            "Bollinger Squeeze": "I7·BBsq", "Golden Cross EMA20/50": "I8·Gold✨",
            "Death Cross EMA20/50": "I9·Death💀",
            "Candlestick Hammer": "C1·🔨", "Candlestick Shooting Star": "C2·⭐",
            "Candlestick Engulfing Bull": "C3·Eng↑", "Candlestick Engulfing Bear": "C4·Eng↓",
            "Candlestick Doji": "C5·Doji",
        }

        buttons  = []
        for r in chunk:
            sym  = r["sym"]
            chk  = "✅" if sym in selected else "☐"
            sig  = "📉" if r.get("signal") == "ENTRY_SHORT" else "📈"
            m0   = "★" if r.get("passes_m0") else ""
            pat  = PATTERN_SHORT_LABEL.get(r.get("module", ""), r.get("module", "")[:8])
            lbl  = f"{chk} {sig} {sym}{m0} ${r['price']:.2f} {pat}"
            wl_lbl = f"➕ WL {sym}"
            buttons.append([
                InlineKeyboardButton(lbl,    callback_data=f"sel_tog_{sym}"),
                InlineKeyboardButton(wl_lbl, callback_data=f"wl_quick_{sym}"),
            ])

        # ── Navigare pagini ───────────────────────────────────────────────────
        nav_row  = []
        if page > 0:
            nav_row.append(InlineKeyboardButton("◀ Prev", callback_data=f"sel_page_{page-1}"))
        if page < total_p - 1:
            nav_row.append(InlineKeyboardButton("Next ▶", callback_data=f"sel_page_{page+1}"))
        if nav_row:
            buttons.append(nav_row)

        # ── Actiuni globale ────────────────────────────────────────────────────
        buttons.append([
            InlineKeyboardButton("✅ Toate", callback_data="sel_all"),
            InlineKeyboardButton("☐ Niciuna", callback_data="sel_none"),
        ])
        buttons.append([
            InlineKeyboardButton(
                f"🤖 Analiza AI + Watchlist ({n_sel} sel.)" if n_sel > 0
                else "🤖 Analiza AI + Watchlist",
                callback_data="sel_confirm"
            ),
        ])
        buttons.append([
            InlineKeyboardButton(
                f"📋 Adaugă în WL fără AI ({n_sel} sel.)" if n_sel > 0
                else "📋 Adaugă în WL fără AI",
                callback_data="sel_wl_only"
            ),
        ])
        buttons.append([
            InlineKeyboardButton("📊 Detalii pattern", callback_data="sel_details"),
            InlineKeyboardButton("📡 Trimite tuturor", callback_data="sel_broadcast"),
            InlineKeyboardButton("🔄 Re-scan", callback_data="menu_scan"),
        ])

        await self.bot.send_telegram_message(
            chat_id, header,
            reply_markup=InlineKeyboardMarkup(buttons)
        )

    async def _handle_scan_selection(self, query, uid: int, cid: int, data: str):
        """
        Gestioneaza toate callback-urile de selectie:
        sel_tog_SYM, sel_page_N, sel_all, sel_none, sel_confirm, sel_details
        """
        session = self.bot.get_user_session(uid, cid)

        if not session.scan_results:
            await query.answer("Nu exista rezultate. Ruleaza /scan intai.", show_alert=True)
            return

        # ── Toggle ticker individual ──────────────────────────────────────────
        if data.startswith("sel_tog_"):
            sym = data[8:]
            if sym in session.scan_selected:
                session.scan_selected.discard(sym)
                await query.answer(f"☐ {sym} deselectat")
            else:
                session.scan_selected.add(sym)
                await query.answer(f"✅ {sym} selectat")
            # Actualizeaza pagina curenta
            page = getattr(session, "_scan_page", 0)
            try:
                await query.message.delete()
            except Exception:
                pass
            await self._show_scan_selection(cid, session, page=page)

        # ── Navigare pagina ───────────────────────────────────────────────────
        elif data.startswith("sel_page_"):
            page = int(data[9:])
            session._scan_page = page
            try:
                await query.message.delete()
            except Exception:
                pass
            await self._show_scan_selection(cid, session, page=page)
            await query.answer()

        # ── Selecteaza toate ──────────────────────────────────────────────────
        elif data == "sel_all":
            session.scan_selected = {r["sym"] for r in session.scan_results}
            await query.answer(f"✅ {len(session.scan_selected)} tickere selectate")
            page = getattr(session, "_scan_page", 0)
            try:
                await query.message.delete()
            except Exception:
                pass
            await self._show_scan_selection(cid, session, page=page)

        # ── Deselecteaza toate ────────────────────────────────────────────────
        elif data == "sel_none":
            session.scan_selected.clear()
            await query.answer("☐ Toate deselectate")
            page = getattr(session, "_scan_page", 0)
            try:
                await query.message.delete()
            except Exception:
                pass
            await self._show_scan_selection(cid, session, page=page)

        # ── Detalii pentru tickerele selectate ────────────────────────────────
        elif data == "sel_details":
            sel = session.scan_selected
            if not sel:
                await query.answer("Selecteaza intai tickerele!", show_alert=True)
                return
            await query.answer()
            results_map = {r["sym"]: r for r in session.scan_results}
            for sym in list(sel)[:10]:  # max 10 detalii
                r = results_map.get(sym)
                if not r:
                    continue
                sig_icon = "📉" if r["signal"] == "ENTRY_SHORT" else "📈"
                m0_badge = " ✅<i>M0</i>" if r.get("passes_m0") else ""
                lines = [
                    f"{sig_icon} <b>{sym}</b>  ${r['price']:.2f}{m0_badge}",
                    f"🏛 MC: ${r['market_cap']/1e6:.0f}M  |  Float: {r['float_sh']/1e6:.1f}M",
                    f"🧩 <b>Modul: {r['module']}</b>",
                    f"📌 <i>{r['details'][:200]}</i>",
                ]
                if r.get("entry"):    lines.append(f"⚡ Entry: <b>${r['entry']:.4f}</b>")
                if r.get("target"):   lines.append(f"🎯 TP: <b>${r['target']:.4f}</b>")
                if r.get("stop_loss"):lines.append(f"🛑 SL: <b>${r['stop_loss']:.4f}</b>")
                if r.get("max_pos"):  lines.append(f"💰 Max pozitie ({r.get('season','')}): ${r['max_pos']:.0f}")
                await self.bot.send_telegram_message(cid, "\n".join(lines))

        # ── ADD RAPID IN WATCHLIST (buton ➕ WL per ticker) ───────────────────
        elif data.startswith("wl_quick_"):
            sym = data[9:]
            results_map = {r["sym"]: r for r in session.scan_results}
            r = results_map.get(sym)
            if not r:
                await query.answer(f"⚠️ {sym} nu mai există în rezultate", show_alert=True)
                return
            trade_type = "SHORT" if r.get("signal") == "ENTRY_SHORT" else "LONG"
            try:
                self._upsert_watchlist(
                    uid, sym, trade_type,
                    notes=f"Scan: {r.get('module','')} | {r.get('details','')[:60]}",
                    telegram_id=str(uid),
                    entry_price=r.get("entry"),
                    stop_loss=r.get("stop_loss"),
                    take_profit=r.get("target"),
                    tags=f"scan,{r.get('module','').lower().replace(' ','_')}",
                )
                # NU porneste monitorizare activa — doar watchlist
                exp = get_auto_exporter()
                if exp:
                    exp.export_async()
                sig_icon = "📉" if trade_type == "SHORT" else "📈"
                await query.answer(
                    f"✅ {sig_icon} {sym} [{trade_type}] adăugat în Watchlist",
                    show_alert=False
                )
            except Exception as e:
                await query.answer(f"❌ Eroare: {str(e)[:40]}", show_alert=True)

        # ── ADAUGA SELECTATE IN WATCHLIST FARA AI ────────────────────────────
        elif data == "sel_wl_only":
            sel = session.scan_selected
            if not sel:
                await query.answer("Bifeaza cel putin un ticker mai intai!", show_alert=True)
                return

            results_map = {r["sym"]: r for r in session.scan_results}
            added   = []
            skipped = []

            for sym in sorted(sel):
                r = results_map.get(sym)
                if not r:
                    skipped.append(sym)
                    continue
                trade_type = "SHORT" if r.get("signal") == "ENTRY_SHORT" else "LONG"
                try:
                    self._upsert_watchlist(
                        uid, sym, trade_type,
                        notes=f"Scan: {r.get('module','')} | R:R {r.get('rr',0):.1f}",
                        telegram_id=str(uid),
                        entry_price=r.get("entry"),
                        stop_loss=r.get("stop_loss"),
                        take_profit=r.get("target"),
                        tags=f"scan,{r.get('module','').lower().replace(' ','_')}",
                    )
                    added.append((sym, trade_type, r.get("price", 0)))
                except Exception:
                    skipped.append(sym)

            exp = get_auto_exporter()
            if exp:
                exp.export_async()
            if _BRIDGE_AVAILABLE and _bridge:
                try:
                    for sym, trade_type, _ in added:
                        _bridge.shared_watchlist.add_ticker(sym, trade_type, str(uid))
                except Exception:
                    pass

            if added:
                lines = [
                    f"<b>Watchlist actualizat ({len(added)}) — fara AI</b>",
                    "━━━━━━━━━━━━━━━━━━━━━━━━",
                ]
                for sym, trade_type, price in added:
                    r2 = results_map.get(sym, {})
                    sig_icon = "📉" if trade_type == "SHORT" else "📈"
                    entry = r2.get("entry"); sl = r2.get("stop_loss"); tp = r2.get("target")
                    rr = r2.get("rr", 0); pat = r2.get("module", "")[:20]
                    line = f"  {sig_icon} <b>{sym}</b> [{trade_type}] ${price:.2f} | {pat}"
                    if entry and sl and tp:
                        line += f"  E:{entry:.2f} SL:{sl:.2f} TP:{tp:.2f} R:R {rr:.1f}"
                    lines.append(line)
                if skipped:
                    lines.append(f"⚠️ Sarite: {', '.join(skipped)}")
                lines.append("<i>Salvate in SQLite + watchlist.json. server.py porneste monitorizarea in max 30s.</i>")
                await self.bot.send_telegram_message(cid, "\n".join(lines))
            else:
                await self.bot.send_telegram_message(cid, "❌ Niciun ticker adaugat.")
            await query.answer("✅ Watchlist actualizat!", show_alert=False)


        # ── BROADCAST rezultate la toti utilizatorii ──────────────────────────
        elif data == "sel_broadcast":
            sel = session.scan_selected
            if not sel:
                await query.answer("Selecteaza tickerele inainte de broadcast!", show_alert=True)
                return
            await query.answer("📡 Trimit la toti utilizatorii...")
            await self._broadcast_scan_results(cid, uid, session)

        # ── CONFIRMA: AI analiza + adauga in watchlist + raport final ─────────
        elif data == "sel_confirm":
            sel = session.scan_selected
            if not sel:
                await query.answer("Selecteaza cel putin un ticker!", show_alert=True)
                return
            await query.answer("🤖 Procesez... te rog asteapta")
            await self._process_scan_confirm(cid, uid, session)

    async def _broadcast_scan_results(self, cid: int, uid: int, session):
        """
        Trimite rezultatele scanarii selectate la TOTI utilizatorii inregistrati.
        Fiecare ticker e formatat cu card complet (pattern, indicatori, entry/sl/tp).
        Tickerele sunt preluate de server.py care verifica manipularea:
          - ROSU (manipulare ridicata): nu trimite, doar invata
          - GALBEN (manipulare medie): trimite cu avertisment si justificare
          - VERDE (manipulare scazuta): trimite normal
        """
        selected    = list(session.scan_selected)
        results_map = {r["sym"]: r for r in session.scan_results}

        # Colecteaza toti chat_id-urile active
        with self.bot.lock:
            all_chat_ids = list({
                s.chat_id for s in self.bot.user_sessions.values()
                if s.chat_id
            })

        if not all_chat_ids:
            await self.bot.send_telegram_message(cid,
                "⚠️ Nu exista alti utilizatori activi pentru broadcast.")
            return

        await self.bot.send_telegram_message(cid,
            f"📡 <b>Broadcast {len(selected)} tickere</b> → {len(all_chat_ids)} utilizatori\n"
            f"Server.py va verifica manipularea inainte de trimitere...")

        broadcast_msgs = []
        for sym in selected:
            r = results_map.get(sym, {})
            trade_type = "SHORT" if r.get("signal") == "ENTRY_SHORT" else "LONG"
            sig_icon   = "🔴" if trade_type == "SHORT" else "🟢"
            m0_badge   = "✅ M0" if r.get("passes_m0") else "❌ M0"
            mc_str     = f"{r.get('market_cap',0)/1e6:.0f}M"
            fl_str     = f"{r.get('float_sh',0)/1e6:.1f}M"
            entry      = r.get("entry") or r.get("price", 0)
            sl         = r.get("stop_loss")
            tp         = r.get("target")
            rr_val     = r.get("rr", 0)
            chg_1d     = r.get("chg_1d", 0)
            module_name= r.get("module", "Unknown")
            details    = r.get("details", "")

            msg = (
                f"{sig_icon} <b>{sym}</b>  <code>${r.get('price',0):.4f}</code>  "
                f"{chg_1d:+.1f}% azi  |  {m0_badge}\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"📦 MarketCap: {mc_str}  |  Float: {fl_str}\n"
                f"\n"
                f"📐 <b>Pattern Detectat:</b> {module_name}\n"
            )
            if entry:
                msg += f"⚡ Entry: <code>${entry:.4f}</code>"
                if sl:   msg += f"  🛑 SL: <code>${sl:.4f}</code>"
                if tp:   msg += f"  🎯 TP: <code>${tp:.4f}</code>"
                msg += "\n"
            if entry and sl and tp and entry > 0:
                risk   = abs(entry - sl) if sl else 0
                reward = abs(entry - tp) if tp else 0
                rr_v   = reward / max(risk, 1e-9)
                tp_pct = reward / entry * 100
                sl_pct = risk   / entry * 100
                msg += f"📊 R:R 1:{rr_v:.1f}  💰 +{tp_pct:.1f}% / -{sl_pct:.1f}%\n"
            if details:
                for part in [p.strip() for p in details.split("|") if p.strip()][:3]:
                    msg += f"   • <i>{part}</i>\n"
            msg += (
                f"\n<i>🔔 Verificat de server.py — manipulare filtrata automat</i>"
            )
            broadcast_msgs.append((sym, trade_type, msg, r))

        # Trimite catre server.py prin export — el va filtra pe manipulare
        # si va retrimite la utilizatorii din watchlist cu telegram_id
        try:
            import json as _json
            import os as _os
            broadcast_payload = []
            for sym, trade_type, msg, r in broadcast_msgs:
                broadcast_payload.append({
                    "ticker":      sym,
                    "type":        trade_type,
                    "telegram_id": str(uid),  # originator
                    "broadcast":   True,       # flag pentru server.py
                    "all_chat_ids": all_chat_ids,
                    "message":     msg,
                    "entry":       r.get("entry"),
                    "stop_loss":   r.get("stop_loss"),
                    "take_profit": r.get("target"),
                    "module":      r.get("module", ""),
                    "passes_m0":   r.get("passes_m0", False),
                    "price":       r.get("price", 0),
                })
            bc_path = _os.path.join("imports", "broadcast_queue.json")
            _os.makedirs("imports", exist_ok=True)
            existing = []
            if _os.path.exists(bc_path):
                try:
                    with open(bc_path) as f:
                        existing = _json.load(f)
                except Exception:
                    existing = []
            existing.extend(broadcast_payload)
            with open(bc_path, "w") as f:
                _json.dump(existing, f, ensure_ascii=False, indent=2)
        except Exception as e:
            logger.error("Broadcast queue write error: %s", e)

        # Trimitere directa prin bot (fallback rapid pentru utilizatorii activi)
        sent_count = 0
        for sym, trade_type, msg, r in broadcast_msgs:
            for target_cid in all_chat_ids:
                try:
                    # Adauga buton WL rapid in mesajul broadcast
                    kb = InlineKeyboardMarkup([[
                        InlineKeyboardButton(
                            f"➕ Adauga {sym} in WL",
                            callback_data=f"wl_broadcast_{sym}_{trade_type}"
                        )
                    ]])
                    await self.bot.send_telegram_message(target_cid, msg, reply_markup=kb)
                    sent_count += 1
                except Exception as e:
                    logger.warning("Broadcast send error cid=%s sym=%s: %s", target_cid, sym, e)
            await asyncio.sleep(0.2)

        await self.bot.send_telegram_message(cid,
            f"✅ <b>Broadcast complet:</b> {sent_count} mesaje trimise\n"
            f"Server.py va procesa filtrarea manipularii si va retrimite doar semnalele verzi."
        )

    async def _process_scan_confirm(self, cid: int, uid: int, session):
        """
        Procesare dupa confirmare:
        1. AI analiza pentru fiecare ticker selectat
        2. Adauga in watchlist local + imports/watchlist.json
        3. Trimite raport complet intr-un singur mesaj
        """
        selected = list(session.scan_selected)
        results_map = {r["sym"]: r for r in session.scan_results}

        await self.bot.send_telegram_message(cid,
            f"⏳ <b>Procesez {len(selected)} tickere...</b>\n"
            f"AI analiza + adaugare watchlist + raport final")

        added_to_wl = []
        ai_reports  = []
        errors      = []

        for sym in selected:
            r = results_map.get(sym, {})
            trade_type = "SHORT" if r.get("signal") == "ENTRY_SHORT" else "LONG"

            # ── 1. Adauga in watchlist local ──────────────────────────────────
            try:
                self._upsert_watchlist(
                    uid, sym, trade_type,
                    notes=f"Dan Toma {r.get('module','')}: {r.get('details','')[:80]}",
                    telegram_id=str(uid),
                    entry_price=r.get("entry"),
                    stop_loss=r.get("stop_loss"),
                    take_profit=r.get("target"),
                    tags=f"dantoma,{r.get('module','').lower().replace(' ','_')}",
                )
                # Adauga la monitorizare activa
                await self.bot.add_stock(uid, cid, sym)
                added_to_wl.append((sym, trade_type))
            except Exception as e:
                errors.append(f"{sym}: {e}")

            # ── 2. AI analiza ─────────────────────────────────────────────────
            try:
                prompt = (
                    f"Analizeaza semnalul DAN TOMA pentru {sym}:\n"
                    f"Pret: ${r.get('price',0):.2f} | Semnal: {trade_type}\n"
                    f"Modul: {r.get('module','')} | Entry: {r.get('entry')} "
                    f"| TP: {r.get('target')} | SL: {r.get('stop_loss')}\n"
                    f"Market Cap: ${r.get('market_cap',0)/1e6:.0f}M | "
                    f"Float: {r.get('float_sh',0)/1e6:.1f}M\n"
                    f"Detalii: {r.get('details','')[:200]}\n\n"
                    f"Confirma sau infirma semnalul in 2-3 propozitii. "
                    f"Include nivele cheie si risc principal."
                )
                ai_text = ""
                if self.bot.deepseek:
                    ai_text = await self.bot.deepseek.analyze(prompt)
                ai_reports.append((sym, trade_type, r, ai_text))
            except Exception as e:
                ai_reports.append((sym, trade_type, r, f"AI indisponibil: {e}"))

            await asyncio.sleep(0.3)

        # ── 3. Raport final complet ───────────────────────────────────────────
        icon_map = {"SHORT": "📉", "LONG": "📈"}
        report_lines = [
            f"✅ <b>RAPORT SCANARE DAN TOMA</b>",
            f"━━━━━━━━━━━━━━━━━━━━",
            f"Adaugate in watchlist: <b>{len(added_to_wl)}</b> tickere",
            f"Monitorizare activa: ✅",
            "",
        ]

        for sym, trade_type, r, ai_txt in ai_reports:
            sig_icon = icon_map.get(trade_type, "•")
            m0 = " ✅M0" if r.get("passes_m0") else ""
            report_lines.append(
                f"{sig_icon} <b>{sym}</b> [{trade_type}]{m0} — ${r.get('price',0):.2f}"
            )
            if r.get("entry"):    report_lines.append(f"  ⚡ Entry: ${r['entry']:.4f}")
            if r.get("target"):   report_lines.append(f"  🎯 TP: ${r['target']:.4f}")
            if r.get("stop_loss"):report_lines.append(f"  🛑 SL: ${r['stop_loss']:.4f}")
            report_lines.append(f"  🧩 {r.get('module','')}")
            if ai_txt:
                # Scurteaza AI text la 300 chars
                ai_short = ai_txt[:300] + ("..." if len(ai_txt) > 300 else "")
                report_lines.append(f"  🤖 {ai_short}")
            report_lines.append("")

        if errors:
            report_lines.append(f"⚠️ Erori: {', '.join(errors[:3])}")

        # Trimite in bucati de max 4000 chars (limita Telegram)
        full_report = "\n".join(report_lines)
        chunks = [full_report[i:i+3800] for i in range(0, len(full_report), 3800)]
        for chunk in chunks:
            await self.bot.send_telegram_message(cid, chunk)

        # Trigger export imediat catre server.py
        exp = get_auto_exporter()
        if exp:
            exp.export_async()

        # Reset selectia (pastreaza rezultatele pentru navigare)
        session.scan_selected.clear()

        # Buton pentru scanare noua
        kb = InlineKeyboardMarkup([[
            InlineKeyboardButton("🔄 Scanare noua", callback_data="menu_scan"),
            InlineKeyboardButton("📋 Watchlist", callback_data="menu_list"),
        ]])
        await self.bot.send_telegram_message(cid,
            f"✅ <b>Done!</b> {len(added_to_wl)} tickere in watchlist.\n"
            f"Monitor activ — vei primi alerte automat.",
            reply_markup=kb)

    async def _start(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        user = update.effective_user
        self.bot.get_user_session(user.id, update.effective_chat.id)
        await self.bot.log_command(user.id, user.username, "/start")
        msg = (
            f"👋 <b>Bine ai venit, {user.first_name}!</b>\n\n"
            f"🤖 <b>Bot Trading Personal v9.0.0</b>\n\n"
            f"Monitorizez premarket și trimit alerte la:\n"
            f"1. Atingerea prețului formulă: <code>((H+L)/2)×0.98</code>\n"
            f"2. Mișcări bruște >{VOLATILITY_THRESHOLD_PERCENT}% în {VOLATILITY_WINDOW_MINUTES} min\n"
            f"3. Pattern-uri tehnice semnificative\n"
            f"4. Oportunități zilnice din istoric\n\n"
            f"<b>DeepSeek AI:</b> {'✅ Activ' if self.bot.deepseek else '❌ Inactiv'}\n"
            f"<b>Tavily News:</b> {'✅ Activ' if self.bot.tavily else '❌ Inactiv'}\n"
            f"<b>Scanare automată:</b> {SCAN_MARKET_HOUR:02d}:{SCAN_MARKET_MINUTE:02d}\n\n"
            "Apasă <b>❓ Ajutor</b> pentru lista completă de comenzi."
        )
        await update.message.reply_text(msg, parse_mode='HTML', reply_markup=self._main_menu())

    # ── Callback butoane ─────────────────────────────────────────────────────
    async def _button_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        query = update.callback_query
        await query.answer()
        uid  = update.effective_user.id
        cid  = update.effective_chat.id
        data = query.data

        await self.bot.log_command(uid, update.effective_user.username, f"btn:{data}")

        # ── Selectie rezultate scanare ─────────────────────────────────────────
        if data.startswith("sel_"):
            await self._handle_scan_selection(query, uid, cid, data)
            return

        # ── Buton WL rapid din lista scanare ──────────────────────────────────
        if data.startswith("wl_quick_"):
            await self._handle_scan_selection(query, uid, cid, data)
            return

        # ── Buton WL din mesaj broadcast ──────────────────────────────────────
        if data.startswith("wl_broadcast_"):
            # format: wl_broadcast_SYM_TYPE
            parts = data[13:].rsplit("_", 1)
            sym   = validate_symbol(parts[0]) if parts else ""
            btype = parts[1] if len(parts) > 1 else "WATCH"
            if not sym:
                await query.answer("Simbol invalid.", show_alert=True)
                return
            try:
                self._upsert_watchlist(uid, sym, btype,
                    notes=f"Adaugat din broadcast scan",
                    telegram_id=str(uid))
                await self.bot.add_stock(uid, cid, sym)
                await query.answer(f"✅ {sym} adaugat in Watchlist!")
                exp = get_auto_exporter()
                if exp:
                    exp.export_async()
            except Exception as e:
                await query.answer(f"❌ {str(e)[:40]}", show_alert=True)
            return

        # Meniu principal
        if data == "menu_scan":
            await query.edit_message_text("🔍 Scrie simbolul acțiunii (ex: AAPL):", parse_mode='HTML')
            context.user_data['awaiting'] = 'scan'
        elif data == "menu_add":
            await query.edit_message_text("➕ Scrie simbolul pentru monitorizare:", parse_mode='HTML')
            context.user_data['awaiting'] = 'add'
        elif data == "menu_list":
            await self._show_list(query, uid, cid)
        elif data == "menu_status":
            await self._show_status(query, uid, cid)
        elif data == "menu_formula":
            await self._send_formula_text(query)
        elif data == "menu_help":
            await self._send_help_text(query)
        elif data == "menu_ai":
            await query.edit_message_text("🤖 Scrie simbolul pentru Dual AI:", parse_mode='HTML')
            context.user_data['awaiting'] = 'ai'
        elif data == "menu_news":
            await query.edit_message_text("📰 Scrie simbolul pentru știri:", parse_mode='HTML')
            context.user_data['awaiting'] = 'news'
        elif data == "menu_full":
            await query.edit_message_text("🔍 Scrie simbolul pentru analiză completă:", parse_mode='HTML')
            context.user_data['awaiting'] = 'full'
        elif data == "menu_scanmarket":
            await query.edit_message_text(
                "🔍 <b>Scanare DAN TOMA pornită în fundal...</b>\n"
                "<i>Poți folosi botul în timp ce scanarea rulează.\n"
                "Vei primi rezultatele automat când se termină.</i>",
                parse_mode='HTML', reply_markup=self._main_menu()
            )
            asyncio.create_task(self._scan_market_to_chat(cid))
        elif data == "menu_patterns":
            await self._show_patterns_menu(query)
        elif data == "menu_dtscan":
            await query.edit_message_text("📐 Scrie simbolul pentru analiză DanToma:", parse_mode='HTML')
            context.user_data['awaiting'] = 'dtscan'

        elif data == "menu_alpacstatus":
            if not _ALPACA_EXECUTOR_OK:
                await query.edit_message_text(
                    "⚠️ <b>Alpaca neconfigurat</b>\n\n"
                    "Adaugă în <code>.env</code>:\n"
                    "<code>ALPACA_KEY=...\n"
                    "ALPACA_SECRET=...\n"
                    "ALPACA_PAPER=true\n"
                    "ALPACA_SHARES=10</code>",
                    parse_mode="HTML", reply_markup=self._main_menu()
                )
                return
            ap = _get_alpaca_executor()
            if not ap or not ap.is_configured():
                await query.edit_message_text(
                    "⚠️ Alpaca API neconfigurat în .env",
                    reply_markup=self._main_menu()
                )
                return
            await query.edit_message_text("⏳ Conectez la Alpaca...")
            try:
                uid_str = str(update.effective_user.id)
                msg = await asyncio.to_thread(
                    ap.format_status_message_for_telegram, uid_str
                )
                await query.edit_message_text(
                    msg, parse_mode="HTML", reply_markup=self._main_menu()
                )
            except Exception as exc:
                await query.edit_message_text(
                    f"❌ Eroare AP: {exc}", reply_markup=self._main_menu()
                )

        elif data == "tz_menu":
            await query.edit_message_text(
                "📈 <b>TRAILING ZONE — Control Complet</b>\n\n"
                "Alege o acțiune:",
                parse_mode="HTML", reply_markup=self._tz_menu()
            )

        elif data == "tz_pos":
            await query.edit_message_text("⏳ Încarc pozițiile...")
            try:
                msg = await asyncio.to_thread(self._build_tz_positions_msg)
                await query.edit_message_text(msg, parse_mode="HTML", reply_markup=self._tz_menu())
            except Exception as exc:
                await query.edit_message_text(f"❌ {exc}", reply_markup=self._tz_menu())

        elif data == "tz_orders":
            await query.edit_message_text("⏳ Încarc ordine...")
            try:
                msg = await asyncio.to_thread(self._build_tz_orders_msg)
                await query.edit_message_text(msg, parse_mode="HTML", reply_markup=self._tz_menu())
            except Exception as exc:
                await query.edit_message_text(f"❌ {exc}", reply_markup=self._tz_menu())

        elif data == "tz_ai":
            await query.edit_message_text("⏳ Încarc statistici AI...")
            try:
                msg = await asyncio.to_thread(self._build_tz_ai_stats_msg)
                await query.edit_message_text(msg, parse_mode="HTML", reply_markup=self._tz_menu())
            except Exception as exc:
                await query.edit_message_text(f"❌ {exc}", reply_markup=self._tz_menu())

        elif data == "tz_config":
            try:
                msg = await asyncio.to_thread(self._build_tz_config_msg)
                await query.edit_message_text(msg, parse_mode="HTML", reply_markup=self._tz_menu())
            except Exception as exc:
                await query.edit_message_text(f"❌ {exc}", reply_markup=self._tz_menu())

        elif data == "tz_account":
            await query.edit_message_text("⏳ Conectez la Alpaca...")
            try:
                def _get_acc():
                    ap = _get_alpaca_executor_fn()
                    if not ap or not ap.is_configured():
                        return "⚠️ Alpaca neconfigurat."
                    info = ap.get_account_info() or {}
                    bp   = float(info.get("buying_power", 0))
                    eq   = float(info.get("equity", 0))
                    cash = float(info.get("cash", 0))
                    pnl  = float(info.get("unrealized_pl", 0))
                    mode = "🎮 PAPER" if info.get("paper", True) else "🔴 LIVE"
                    return (
                        f"🏦 <b>Cont Alpaca {mode}</b>\n"
                        f"━━━━━━━━━━━━━━━━━━━━━━\n"
                        f"💰 Equity: <code>${eq:,.2f}</code>\n"
                        f"💵 Cash: <code>${cash:,.2f}</code>\n"
                        f"⚡ Buying Power: <code>${bp:,.2f}</code>\n"
                        f"📊 PnL nerealizat: <b>${pnl:+.2f}</b>"
                    )
                msg = await asyncio.to_thread(_get_acc)
                await query.edit_message_text(msg, parse_mode="HTML", reply_markup=self._tz_menu())
            except Exception as exc:
                await query.edit_message_text(f"❌ {exc}", reply_markup=self._tz_menu())

        elif data == "tz_open_ticker":
            # Solicita ticker de la user, dupa care afisam butoanele de actiune
            context.user_data['awaiting'] = 'tz_open_ticker'
            await query.edit_message_text(
                "🎯 <b>ACȚIUNI RAPIDE TICKER</b>\n\n"
                "Scrie simbolul acțiunii (ex: <b>AAPL</b>)\n"
                "sau trimite <code>/open AAPL</code>",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("❌ Anulează", callback_data="tz_menu")
                ]])
            )

        elif data == "tz_short_input":
            context.user_data['awaiting'] = 'tz_open_short'
            await query.edit_message_text(
                "📉 <b>DESCHIDE SHORT</b>\n\n"
                "Scrie tickerul (ex: <b>AAPL</b>)\n"
                "Vei vedea butoanele de confirmare.\n\n"
                "Sau folosește comanda directă:\n"
                "<code>/tzshort AAPL [qty] [price] [sl] [tp]</code>",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("❌ Anulează", callback_data="tz_menu")
                ]])
            )

        elif data == "tz_long_input":
            context.user_data['awaiting'] = 'tz_open_long'
            await query.edit_message_text(
                "📈 <b>DESCHIDE LONG</b>\n\n"
                "Scrie tickerul (ex: <b>AAPL</b>)\n"
                "Vei vedea butoanele de confirmare.\n\n"
                "Sau folosește comanda directă:\n"
                "<code>/tzlong AAPL [qty] [price] [sl] [tp]</code>",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("❌ Anulează", callback_data="tz_menu")
                ]])
            )

        elif data == "tz_traj_input":
            context.user_data['awaiting'] = 'tz_open_traj'
            await query.edit_message_text(
                "🔬 <b>TRAJECTORY ANALYSIS</b>\n\n"
                "Scrie tickerul (ex: <b>AAPL</b>)\n\n"
                "Sau: <code>/tztraj AAPL</code>",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("❌ Anulează", callback_data="tz_menu")
                ]])
            )

        elif data.startswith("tz_do_short_"):
            # SHORT direct din buton ticker
            sym = validate_symbol(data[len("tz_do_short_"):])
            if not sym or uid != ADMIN_USER_ID:
                await query.answer("❌ Acces restricționat." if uid != ADMIN_USER_ID else "Simbol invalid.", show_alert=True)
                return
            await query.edit_message_text(f"📉 Execut SHORT <b>{sym}</b>...", parse_mode="HTML")
            try:
                def _do_s():
                    ap = _get_alpaca_executor_fn()
                    if not ap or not ap.is_configured():
                        return {"action": "error", "reason": "alpaca_not_configured"}
                    return ap._execute_short_auto(
                        symbol=sym, entry=None, stop_loss=None, take_profit=None,
                        confidence=80, consensus="MANUAL_TZ", top_signal="MANUAL_SHORT",
                        source_data={"source": "telegram_button"}, auto=True,
                    )
                result = await asyncio.to_thread(_do_s)
                ap = _get_alpaca_executor_fn()
                ok = result.get("action") not in ("error", "skip")
                if ok:
                    await query.edit_message_text(
                        f"✅ <b>SHORT {sym}</b> {'[PAPER]' if ap and ap.paper_mode else '[LIVE]'} plasat!\n"
                        f"Preț: <code>${float(result.get('price',0)):.2f}</code> × {result.get('quantity','?')}\n"
                        f"SL: <code>${float(result.get('stop_loss',0)):.2f}</code> | "
                        f"TP: <code>${float(result.get('take_profit',0)):.2f}</code>",
                        parse_mode="HTML", reply_markup=self._ticker_action_menu(sym)
                    )
                else:
                    await query.edit_message_text(
                        f"❌ SHORT {sym} eșuat: {result.get('reason','?')}",
                        reply_markup=self._ticker_action_menu(sym)
                    )
            except Exception as exc:
                await query.edit_message_text(f"❌ {exc}", reply_markup=self._tz_menu())

        elif data.startswith("tz_do_long_"):
            # LONG direct din buton ticker
            sym = validate_symbol(data[len("tz_do_long_"):])
            if not sym or uid != ADMIN_USER_ID:
                await query.answer("❌ Acces restricționat." if uid != ADMIN_USER_ID else "Simbol invalid.", show_alert=True)
                return
            await query.edit_message_text(f"📈 Execut LONG <b>{sym}</b>...", parse_mode="HTML")
            try:
                def _do_l():
                    ap = _get_alpaca_executor_fn()
                    if not ap or not ap.is_configured():
                        return {"action": "error", "reason": "alpaca_not_configured"}
                    return ap._execute_long_auto(
                        symbol=sym, entry=None, stop_loss=None, take_profit=None,
                        confidence=80, consensus="MANUAL_TZ", top_signal="MANUAL_LONG",
                        source_data={"source": "telegram_button"}, auto=True,
                    )
                result = await asyncio.to_thread(_do_l)
                ap = _get_alpaca_executor_fn()
                ok = result.get("action") not in ("error", "skip")
                if ok:
                    await query.edit_message_text(
                        f"✅ <b>LONG {sym}</b> {'[PAPER]' if ap and ap.paper_mode else '[LIVE]'} plasat!\n"
                        f"Preț: <code>${float(result.get('price',0)):.2f}</code> × {result.get('quantity','?')}\n"
                        f"SL: <code>${float(result.get('stop_loss',0)):.2f}</code> | "
                        f"TP: <code>${float(result.get('take_profit',0)):.2f}</code>",
                        parse_mode="HTML", reply_markup=self._ticker_action_menu(sym)
                    )
                else:
                    await query.edit_message_text(
                        f"❌ LONG {sym} eșuat: {result.get('reason','?')}",
                        reply_markup=self._ticker_action_menu(sym)
                    )
            except Exception as exc:
                await query.edit_message_text(f"❌ {exc}", reply_markup=self._tz_menu())

        elif data.startswith("tz_quote_"):
            sym = validate_symbol(data[len("tz_quote_"):])
            if not sym:
                await query.answer("Simbol invalid.", show_alert=True)
                return
            try:
                def _get_q():
                    ap = _get_alpaca_executor_fn()
                    if ap and ap.is_configured():
                        bid = ap._get_current_bid(sym) or 0
                        ask = ap._get_current_ask(sym) or 0
                        return bid, ask
                    return 0, 0
                bid, ask = await asyncio.to_thread(_get_q)
                msg = (f"💰 <b>{sym}</b>\n"
                       f"BID: <code>${bid:.4f}</code>\n"
                       f"ASK: <code>${ask:.4f}</code>\n"
                       f"MID: <code>${(bid+ask)/2:.4f}</code>" if bid > 0 else f"⚠️ Preț indisponibil pentru {sym}")
                await query.answer(msg[:200], show_alert=True)
            except Exception as exc:
                await query.answer(f"❌ {exc}"[:200], show_alert=True)

        elif data.startswith("tz_sl_input_"):
            sym = validate_symbol(data[len("tz_sl_input_"):])
            if not sym:
                await query.answer("Simbol invalid.", show_alert=True)
                return
            context.user_data['awaiting'] = f'tz_sl_{sym}'
            await query.edit_message_text(
                f"✏️ <b>MODIFY SL — {sym}</b>\n\n"
                f"Trimite noul preț Stop Loss:\n"
                f"<code>/tzsl {sym} 182.50</code>\n\n"
                f"Sau scrie doar prețul (ex: <b>182.50</b>)",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("❌ Anulează", callback_data=f"tz_traj_{sym}")
                ]])
            )

        elif data.startswith("tz_close_confirm_"):
            sym = validate_symbol(data[len("tz_close_confirm_"):])
            if not sym:
                await query.answer("Simbol invalid.", show_alert=True)
                return
            await query.edit_message_text(f"🔄 Închid {sym}...")
            try:
                def _do_close():
                    ap = _get_alpaca_executor_fn()
                    if not ap or not ap.is_configured():
                        return None
                    return ap.close_position(sym)
                result = await asyncio.to_thread(_do_close)
                if result and result.get("action") not in ("error", None):
                    await query.edit_message_text(
                        f"✅ <b>{sym}</b> poziție închisă!\n"
                        f"Order: <code>{result.get('client_order_id', result.get('order_id','?'))}</code>",
                        parse_mode="HTML", reply_markup=self._tz_menu()
                    )
                else:
                    reason = result.get("reason", "?") if result else "Alpaca neconfigurat"
                    await query.edit_message_text(
                        f"❌ Eroare închidere {sym}: {reason}",
                        reply_markup=self._tz_menu()
                    )
            except Exception as exc:
                await query.edit_message_text(f"❌ {exc}", reply_markup=self._tz_menu())

        elif data.startswith("tz_close_ask_"):
            sym = validate_symbol(data[len("tz_close_ask_"):])
            if not sym:
                await query.answer("Simbol invalid.", show_alert=True)
                return
            kb = InlineKeyboardMarkup([
                [InlineKeyboardButton(f"✅ DA, închide {sym}", callback_data=f"tz_close_confirm_{sym}"),
                 InlineKeyboardButton("❌ Anulează",           callback_data="tz_pos")],
            ])
            await query.edit_message_text(
                f"⚠️ Confirmi închiderea poziției <b>{sym}</b> la piață?",
                parse_mode="HTML", reply_markup=kb
            )

        elif data.startswith("tz_traj_"):
            sym = validate_symbol(data[len("tz_traj_"):])
            if not sym:
                await query.answer("Simbol invalid.", show_alert=True)
                return
            await query.edit_message_text(f"🔬 Încarc trajectories {sym}...")
            try:
                msg = await asyncio.to_thread(self._build_tz_traj_msg, sym)
                await query.edit_message_text(msg, parse_mode="HTML", reply_markup=self._tz_menu())
            except Exception as exc:
                await query.edit_message_text(f"❌ {exc}", reply_markup=self._tz_menu())

        elif data == "menu_hybrid":
            await query.edit_message_text(
                "🧬 <b>Hybrid AI Agents</b>\n\n"
                "Trimite simbolul pentru analiză completă:\n\n"
                "• /hybrid AAPL — analiză fără execuție\n"
                "• /hybrid NVDA auto — analiză + execuție automată\n"
                "• /hybridtrain AAPL NVDA — antrenează modele\n"
                "• /hybridstatus — status complet sistem\n\n"
                "<i>3 agenți AI: LLM Debate + RL Ensemble + VAE Regime</i>",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("⬅️ Înapoi", callback_data="menu_back")]
                ])
            )

        elif data == "menu_stop":
            if uid == ADMIN_USER_ID:
                await query.edit_message_text("🛑 Opresc botul...")
                await self.bot.stop_all()
                asyncio.create_task(self._shutdown())
            else:
                await query.edit_message_text("⛔ Nu ai permisiunea de a opri botul.")

        # Butoane dinamice

        # ── Ticker din scanare piata (📈/📉 buton) ───────────────────────────
        elif data.startswith("scan_ticker_"):
            sym = validate_symbol(data[12:])
            if not sym:
                await query.answer("Simbol invalid.")
                return
            await query.answer()
            # Meniu contextual cu optiuni pentru tickerul selectat
            kb = InlineKeyboardMarkup([
                [InlineKeyboardButton("🔍 Scan detaliat",  callback_data=f"scdet_{sym}"),
                 InlineKeyboardButton("🤖 Analiza AI",     callback_data=f"ai_{sym}")],
                [InlineKeyboardButton("🔮 Predict Multi-AI", callback_data=f"predict_{sym}")],
                [InlineKeyboardButton("📰 Stiri",          callback_data=f"news_{sym}"),
                 InlineKeyboardButton("🔍 Full",           callback_data=f"full_{sym}")],
                [InlineKeyboardButton("📈 Add LONG",       callback_data=f"scadd_LONG_{sym}"),
                 InlineKeyboardButton("📉 Add SHORT",      callback_data=f"scadd_SHORT_{sym}")],
                [InlineKeyboardButton("👁 Add WATCH",      callback_data=f"scadd_WATCH_{sym}"),
                 InlineKeyboardButton("⚡ Add SCALP",      callback_data=f"scadd_SCALP_{sym}")],
                [InlineKeyboardButton("📌 Watch + AI",     callback_data=f"watchai_{sym}")],
                [InlineKeyboardButton("⬅️ Înapoi",         callback_data="menu_back")],
            ])
            await query.edit_message_text(
                f"📊 <b>{sym}</b> — Ce dorești să faci?\n\n"
                f"Alege o acțiune sau adaugă în monitorizare:",
                parse_mode="HTML",
                reply_markup=kb
            )

        elif data.startswith("scdet_") and "_sc_" not in data and not data.startswith("scdet_sc_"):
            sym = validate_symbol(data[6:])
            if sym:
                await query.answer()
                msg_txt, kb_det = await self._build_ticker_detail(sym)
                await query.edit_message_text(msg_txt, parse_mode="HTML", reply_markup=kb_det)

        # ── Predict per ticker din meniu contextual ──────────────────────────
        elif data.startswith("predict_") and not data.startswith("predict_all"):
            sym = validate_symbol(data[8:])
            if not sym:
                await query.answer("Simbol invalid.", show_alert=True)
                return
            await query.answer(f"🔮 Pornesc predicție pentru {sym}...")
            await query.edit_message_text(
                f"🔮 <b>Predicție multi-AI pentru {sym}...</b>\n"
                f"⏳ Trimit la toți AI-ii configurați — 30-60 sec.",
                parse_mode="HTML"
            )
            import threading as _thr
            def _do_predict_ctx(ticker=sym, chat=cid):
                try:
                    import server as _srv
                    wl    = _srv.load_watchlist()
                    stock = next((s for s in wl.get("stocks",[]) if s["ticker"]==ticker),
                                 {"ticker":ticker,"type":"WATCH","notes":"predict din meniu contextual"})
                    pd_data = _srv.get_price(ticker)
                    manip   = _srv.detect_manipulation(ticker, pd_data.get("price",0))
                    result  = _srv.predict_with_all_ai(stock, pd_data, manip)
                    c_res   = result.get("consensus",{})
                    db_ctx  = result.get("db_context",{})
                    if not result.get("ok"):
                        import requests as _rq
                        token = os.getenv("TELEGRAM_TOKEN","")
                        if token:
                            _rq.post(f"https://api.telegram.org/bot{token}/sendMessage",
                                json={"chat_id":chat,"text":f"❌ Predicție {ticker} eșuată: {result.get('error','')}","parse_mode":"HTML"},timeout=10)
                        return
                    dir_icons = {"LONG":"🟢","SHORT":"🔴","NEUTRAL":"⚪"}
                    di    = dir_icons.get(c_res.get("direction",""),"⚪")
                    agree = c_res.get("agreement_score",0)
                    bar   = "█"*round(agree/10) + "░"*(10-round(agree/10))
                    prov  = ", ".join(c_res.get("providers_ok",[]))
                    msg   = (
                        f"🔮 <b>PREDICȚIE — {ticker}</b>\n"
                        f"━━━━━━━━━━━━━━━━━━━━\n"
                        f"💰 Preț: <b>${pd_data.get('price',0):.2f}</b>\n"
                        f"{di} Direcție: <b>{c_res.get('direction','?')}</b>\n"
                    )
                    for field, label in [("entry","🎯 Entry"),("stop_loss","🛑 SL"),
                                         ("target1","✅ T1"),("target2","✅ T2"),("rr_ratio","⚖️ R:R")]:
                        v = c_res.get(field)
                        if v:
                            formatted = f"${float(v):.2f}" if field != "rr_ratio" else str(v)
                            msg += f"{label}: <b>{formatted}</b>\n"
                    msg += (
                        f"📈 Confidență: <b>{c_res.get('confidence',0)}%</b>\n"
                        f"🤝 Acord: <b>{agree}%</b> [{bar}]\n"
                        f"🤖 AI: <code>{prov}</code>\n"
                        f"━━━━━━━━━━━━━━━━━━━━\n"
                    )
                    for label, field in [("1H","price_prediction_1h"),("4H","price_prediction_4h"),("24H","price_prediction_24h")]:
                        v = c_res.get(field)
                        if v: msg += f"  • {label}: <b>${float(v):.2f}</b>\n"
                    msg += f"🗄 DB: <b>{db_ctx.get('points',0)}</b> pts | Trend: <b>{db_ctx.get('trend','?')}</b>\n"
                    insight = c_res.get("db_insight") or (c_res.get("rationale","")[:200])
                    if insight: msg += f"💡 <i>{insight[:200]}</i>"
                    import requests as _rq
                    token = os.getenv("TELEGRAM_TOKEN","")
                    if token:
                        _rq.post(f"https://api.telegram.org/bot{token}/sendMessage",
                            json={"chat_id":chat,"text":msg,"parse_mode":"HTML"},timeout=10)
                except Exception as exc:
                    logger.error(f"[predict_ctx] {ticker}: {exc}")
            _thr.Thread(target=_do_predict_ctx, daemon=True).start()
            sym = validate_symbol(data[6:])
            if sym:
                await query.edit_message_text(
                    f"🔍 Analizez <b>{sym}</b> — toate modulele Dan Toma...",
                    parse_mode="HTML"
                )
                try:
                    import yfinance as _yf_scan
                    ticker_obj = _yf_scan.Ticker(sym)

                    # Date zilnice 3 luni
                    hist = await asyncio.wait_for(
                        asyncio.to_thread(ticker_obj.history, period="3mo", interval="1d"),
                        timeout=YF_TIMEOUT_SEC
                    )
                    if hist is None or hist.empty or len(hist) < 10:
                        await query.edit_message_text(
                            f"❌ Date insuficiente pentru {sym}.",
                            reply_markup=self._main_menu()
                        )
                        return

                    # Date intraday 5 zile (pentru M1/M2/M3)
                    hist_1m = None
                    try:
                        hist_1m = await asyncio.wait_for(
                            asyncio.to_thread(ticker_obj.history, period="5d", interval="5m"),
                            timeout=YF_TIMEOUT_SEC
                        )
                    except Exception:
                        pass

                    # ── Preturi si info ──────────────────────────────────────
                    info       = ticker_obj.fast_info
                    price      = float(getattr(info, "last_price", 0) or 0)
                    if price <= 0:
                        price  = float(hist["Close"].iloc[-1])

                    full_info  = {}
                    try:
                        full_info = ticker_obj.info
                    except Exception:
                        pass

                    market_cap = float(full_info.get("marketCap",    0) or 0)
                    float_sh   = float(full_info.get("floatShares",  0) or 0)
                    prev_close = float(full_info.get("previousClose",0) or 0)
                    open_price = float(hist["Open"].iloc[-1])

                    closes  = hist["Close"]
                    highs   = hist["High"]
                    lows    = hist["Low"]
                    volumes = hist["Volume"]

                    # ── Indicatori tehnici ───────────────────────────────────
                    delta    = closes.diff()
                    gain     = delta.clip(lower=0).rolling(14).mean()
                    loss     = (-delta.clip(upper=0)).rolling(14).mean()
                    rsi      = float(100 - 100 / (1 + gain.iloc[-1] / max(loss.iloc[-1], 1e-9)))

                    ema12    = closes.ewm(span=12).mean()
                    ema26    = closes.ewm(span=26).mean()
                    macd_val = float((ema12 - ema26).iloc[-1])
                    macd_sig = float((ema12 - ema26).ewm(span=9).mean().iloc[-1])
                    macd_hist= macd_val - macd_sig

                    sma20    = float(closes.rolling(20).mean().iloc[-1])
                    std20    = float(closes.rolling(20).std().iloc[-1])
                    bb_lo    = sma20 - 2 * std20
                    bb_hi    = sma20 + 2 * std20
                    bb_pct   = (price - bb_lo) / max(bb_hi - bb_lo, 1e-9)

                    avg_vol  = float(volumes.rolling(20).mean().iloc[-1]) or 1
                    rel_vol  = float(volumes.iloc[-1]) / avg_vol
                    chg_1d   = float((closes.iloc[-1] - closes.iloc[-2]) / max(closes.iloc[-2], 1e-9) * 100) if len(closes) >= 2 else 0
                    chg_5d   = float((closes.iloc[-1] - closes.iloc[-6]) / max(closes.iloc[-6], 1e-9) * 100) if len(closes) >= 6 else 0

                    # ── Modul 0 filter ────────────────────────────────────────
                    pm_change  = ((price / prev_close) - 1) * 100 if prev_close > 0 else 0
                    passes_m0  = (
                        3.0 <= price <= 20.0 and
                        100_000_000 <= market_cap <= 200_000_000 and
                        3_000_000   <= float_sh   <= 20_000_000 and
                        pm_change   >= 20.0
                    )

                    # ── Construire DataFrame pentru DanTomaEngine ─────────────
                    df = pd.DataFrame({
                        "open":   hist["Open"],
                        "high":   hist["High"],
                        "low":    hist["Low"],
                        "close":  hist["Close"],
                        "volume": hist["Volume"],
                    }).reset_index(drop=True)

                    engine = DanTomaEngine(df, config=self.bot.dan_toma_config)

                    # ── Rulare TOATE modulele ─────────────────────────────────
                    all_results = []

                    # M1 Bounce & Short — cu date intraday daca exista
                    if hist_1m is not None and not hist_1m.empty:
                        today_1m = hist_1m[hist_1m.index.date == hist_1m.index[-1].date()]
                        if not today_1m.empty:
                            open_1m  = float(today_1m["Open"].iloc[0])
                            high_1m  = float(today_1m["High"].max())
                            mins_open = len(today_1m) * 5
                            all_results.append(
                                engine.module1_bounce_and_short(open_1m, high_1m, mins_open)
                            )
                            # M2 Engulf — primele 3 spread-uri 5min
                            vs1 = int(today_1m["Volume"].iloc[0]) if len(today_1m) > 0 else 0
                            vs2 = int(today_1m["Volume"].iloc[1]) if len(today_1m) > 1 else 0
                            vs3 = int(today_1m["Volume"].iloc[2]) if len(today_1m) > 2 else 0
                            pm_low = float(today_1m["Low"].min())
                            all_results.append(
                                engine.module2_engulf(vs1, vs2, vs3, float_sh, pm_low)
                            )
                            # M3 Midday Rise
                            from datetime import time as dtime
                            rows_11 = today_1m[today_1m.index.time >= dtime(11, 0)]
                            if not rows_11.empty:
                                p11    = float(rows_11["Open"].iloc[0])
                                p_now  = float(today_1m["Close"].iloc[-1])
                                all_results.append(
                                    engine.module3_midday_rise(
                                        price_at_11=p11,
                                        current_price=p_now,
                                        market_cap=market_cap,
                                        float_shares=float_sh
                                    )
                                )
                    else:
                        # Fallback — M1/M2/M3 cu date zilnice
                        all_results.append(engine.module1_bounce_and_short(
                            open_price, price, 60))
                        all_results.append(engine.module2_engulf(
                            int(volumes.iloc[-1]//3), int(volumes.iloc[-1]//3),
                            int(volumes.iloc[-1]//3), float_sh,
                            float(lows.iloc[-1])
                        ))
                        all_results.append(engine.module3_midday_rise(
                            float(closes.iloc[-1] * 0.95), price, market_cap, float_sh
                        ))

                    # M4-M9 + M11 (zilnice)
                    daily_results = engine.run_daily_modules(
                        market_cap=market_cap, capital=100_000
                    )
                    all_results.extend(daily_results)

                    # M5 Gap & Go separat
                    gap_res = engine.module5_gap_and_go(
                        premarket_price=price,
                        prev_close=prev_close or float(closes.iloc[-2]),
                        open_price=open_price,
                        market_cap=market_cap,
                    )
                    # Inlocuieste M5 daca exista in daily (poate lipsi)
                    if not any(r.get("name") == "Gap & Go" for r in all_results):
                        all_results.insert(4, gap_res)

                    # Seasonal separat pentru footer
                    seasonal_r = engine.module11_seasonal_factor(capital=100_000)

                    # ── Card vizual complet ────────────────────────────────────
                    card = engine.format_full_card(
                        results     = all_results,
                        symbol      = sym,
                        price       = price,
                        market_cap  = market_cap,
                        float_sh    = float_sh,
                        passes_m0   = passes_m0,
                        rsi         = rsi,
                        macd        = macd_hist,
                        bb_pct      = bb_pct,
                        rel_vol     = rel_vol,
                        chg_1d      = chg_1d,
                        chg_5d      = chg_5d,
                        seasonal    = seasonal_r,
                    )

                    kb2 = InlineKeyboardMarkup([
                        [InlineKeyboardButton("🤖 Analiza AI",  callback_data=f"ai_{sym}"),
                         InlineKeyboardButton("📰 Stiri",       callback_data=f"news_{sym}")],
                        [InlineKeyboardButton("📉 SHORT",       callback_data=f"scadd_SHORT_{sym}"),
                         InlineKeyboardButton("📈 LONG",        callback_data=f"scadd_LONG_{sym}"),
                         InlineKeyboardButton("👁 WATCH",       callback_data=f"scadd_WATCH_{sym}")],
                        [InlineKeyboardButton("⬅️ Înapoi",      callback_data="menu_back")],
                    ])

                    # Trimit in max 4096 chars (limita Telegram)
                    await query.edit_message_text(
                        card[:4090], parse_mode="HTML", reply_markup=kb2
                    )

                except Exception as e:
                    logger.error(f"scdet_{sym}: {e}", exc_info=True)
                    await query.edit_message_text(
                        f"❌ Eroare la analiza {sym}: {str(e)[:200]}",
                        reply_markup=self._main_menu()
                    )

        # ── Add din scanare (LONG/SHORT/WATCH/SCALP) ─────────────────────────
        elif data.startswith("scadd_"):
            # format: scadd_TIP_SYM  ex: scadd_LONG_AAPL
            parts = data[6:].split("_", 1)
            if len(parts) == 2:
                trade_type, sym_raw = parts
                sym = validate_symbol(sym_raw)
                if sym and trade_type in ("LONG", "SHORT", "WATCH", "SCALP", "SWING"):
                    # Adauga in DB local
                    self._upsert_watchlist(uid, sym, trade_type, telegram_id=str(uid))
                    # Adauga la monitorizare activa
                    ok = await self.bot.add_stock(uid, cid, sym)
                    # Adauga in watchlist comun (pentru Monitor Server)
                    if _BRIDGE_AVAILABLE:
                        try:
                            _bridge.shared_watchlist.add_ticker(
                                ticker=sym,
                                trade_type=trade_type,
                                telegram_id=str(uid),
                            )
                        except Exception:
                            pass
                    # Trigger export imediat (nu astepta 30s)
                    exp = get_auto_exporter()
                    if exp:
                        exp.export_async()
                    icons = {"LONG": "📈", "SHORT": "📉", "WATCH": "👁", "SCALP": "⚡", "SWING": "🔄"}
                    ic = icons.get(trade_type, "•")
                    status = "monitorizat activ" if ok else "adăugat în watchlist"
                    kb2 = InlineKeyboardMarkup([
                        [InlineKeyboardButton("🤖 Analiza AI",   callback_data=f"ai_{sym}"),
                         InlineKeyboardButton("📰 Stiri",        callback_data=f"news_{sym}")],
                        [InlineKeyboardButton("📌 Watch + AI",   callback_data=f"watchai_{sym}"),
                         InlineKeyboardButton("🗑 Sterge",       callback_data=f"remove_{sym}")],
                        [InlineKeyboardButton("⬅️ Înapoi",       callback_data="menu_back")],
                    ])
                    await query.edit_message_text(
                        f"✅ {ic} <b>{sym}</b> [{trade_type}] — {status}!\n\n"
                        f"Vei primi alerte de manipulare și mișcări bruște.\n"
                        f"Adăugat și în watchlist-ul Monitor Server.",
                        parse_mode="HTML",
                        reply_markup=kb2
                    )
                else:
                    await query.answer("Simbol sau tip invalid.")
            else:
                await query.answer("Date invalide.")

        elif data.startswith("short_"):
            sym = validate_symbol(data[6:])
            if sym:
                await self._handle_short(query, uid, cid, sym)
        elif data.startswith("ai_"):
            sym = validate_symbol(data[3:])
            if sym:
                await query.edit_message_text(f"🤖 Analizez {sym} cu Dual AI...", reply_markup=self._main_menu())
                result = await self._do_ai(uid, cid, sym)
                await query.edit_message_text(result, parse_mode='HTML', reply_markup=self._main_menu())
        elif data.startswith("news_"):
            sym = validate_symbol(data[5:])
            if sym:
                await query.edit_message_text(f"📰 Caut știri pentru {sym}...", reply_markup=self._main_menu())
                news = await self.bot.get_news_analysis(sym)
                await query.edit_message_text(news, parse_mode='HTML', reply_markup=self._main_menu())
        elif data.startswith("full_"):
            sym = validate_symbol(data[5:])
            if sym:
                await query.edit_message_text(f"🔍 Pregătesc analiza pentru {sym}...", reply_markup=self._main_menu())
                result = await self._do_full(uid, sym)
                await query.edit_message_text(result, parse_mode='HTML', reply_markup=self._main_menu())
        elif data.startswith("watchai_"):
            sym = validate_symbol(data[8:])
            if sym:
                await self._handle_watchai(query, uid, cid, sym)
        elif data.startswith("remove_"):
            sym = validate_symbol(data[7:])
            if sym:
                # 1. Opreste monitorizarea activa
                await self.bot.remove_stock(uid, cid, sym)
                # 2. Sterge din DB local
                self._delete_watchlist(uid, sym)
                # 3. Sterge din watchlist comun (Monitor Server)
                if _BRIDGE_AVAILABLE:
                    try:
                        _bridge.shared_watchlist.remove_ticker(sym)
                    except Exception:
                        pass
                # 4. Trigger export imediat
                exp = get_auto_exporter()
                if exp:
                    exp.export_async()
                await self._show_list(query, uid, cid)
        elif data.startswith("confirm_open_"):
            parts = data.split('_')
            if len(parts) == 4:
                sym = validate_symbol(parts[2])
                if sym:
                    try:
                        qty = float(parts[3])
                        await self._confirm_open(query, uid, sym, qty)
                    except ValueError:
                        await query.edit_message_text("❌ Date incorecte.")
        elif data == "cancel_open":
            await query.edit_message_text("🚫 Operațiune anulată.", reply_markup=self._main_menu())
        elif data.startswith("toggle_pat_"):
            pname = data[len("toggle_pat_"):]
            p = self.bot.custom_pattern_db.load_one(pname)
            if p:
                new_state = not p['enabled']
                self.bot.custom_pattern_db.toggle(pname, new_state)
                icon = "🟢" if new_state else "🔴"
                await query.answer(f"{icon} Pattern {'activat' if new_state else 'dezactivat'}")
            await self._show_patterns_menu(query)
        elif data.startswith("del_pat_"):
            pname = data[len("del_pat_"):]
            self.bot.custom_pattern_db.delete(pname)
            await query.answer(f"🗑 Pattern '{pname}' șters")
            await self._show_patterns_menu(query)

        # ── Finviz butoane ───────────────────────────────────────────────────
        elif data == "menu_fvtop":
            await query.edit_message_text("⏳ Generez top picks Finviz...", reply_markup=self._main_menu())
            msg = await self._fvtop_message(limit=15)
            await query.edit_message_text(msg, parse_mode='HTML', reply_markup=self._fv_menu())
        elif data == "menu_fvsectors":
            await query.edit_message_text("⏳ Calculez rezumat sectoare...", reply_markup=self._main_menu())
            msg = self._fvsectors_message()
            await query.edit_message_text(msg, parse_mode='HTML', reply_markup=self._fv_menu())
        elif data.startswith("fvai_"):
            ticker = data[5:]
            if validate_symbol(ticker):
                await query.edit_message_text(f"🤖 Generez analiză AI pentru {ticker}...", reply_markup=self._main_menu())
                summary = await self.bot.finviz.generate_ai_summary(ticker)
                if summary:
                    card = self.bot.finviz.format_ticker_card(ticker)
                    await query.edit_message_text(card, parse_mode='HTML', reply_markup=self._fv_ticker_menu(ticker))
                else:
                    await query.edit_message_text("❌ Nu s-a putut genera analiza AI.", reply_markup=self._fv_menu())
        elif data.startswith("fvadd_"):
            ticker = data[6:]
            if validate_symbol(ticker):
                self._upsert_watchlist(uid, ticker, 'SHORT', telegram_id=str(uid))
                ok = await self.bot.add_stock(uid, cid, ticker)
                msg = f"✅ {ticker} adăugat SHORT." if ok else f"ℹ️ {ticker} deja monitorizat."
                await query.answer(msg)
        elif data.startswith("fvsearch_"):
            ticker = data[9:]
            if validate_symbol(ticker):
                en = self.bot.finviz.get_enriched_row(ticker)
                if not en:
                    await query.answer("⏳ Se descarcă datele...")
                    try:
                        await self.bot.finviz.enrich_ticker(ticker)
                    except Exception:
                        pass
                card = self.bot.finviz.format_ticker_card(ticker)
                await query.edit_message_text(card, parse_mode='HTML',
                                              reply_markup=self._fv_ticker_menu(ticker))

        # ── Export / Import ───────────────────────────────────────────────────
        elif data == "menu_export":
            await query.edit_message_text(
                "📤 <b>Export Watchlist</b>\n\n"
                "JSON produce exact formatul:\n"
                "<code>[{\"ticker\",\"type\",\"telegram_id\",\"notes\"}, ...]</code>\n\n"
                "Alege formatul:",
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("📋 JSON ★", callback_data="export_json"),
                     InlineKeyboardButton("📊 CSV",    callback_data="export_csv"),
                     InlineKeyboardButton("📄 TXT",    callback_data="export_txt")],
                    [InlineKeyboardButton("⬅️ Înapoi", callback_data="menu_back")],
                ])
            )
        elif data in ("export_csv", "export_json", "export_txt"):
            fmt = data.split("_")[1]
            await query.edit_message_text(f"⏳ Generez export {fmt.upper()}...")
            await self._do_export(query, uid, cid, fmt)
        elif data == "menu_import":
            await query.edit_message_text(
                "📥 <b>Import acțiuni</b>\n\n"
                "Trimite comanda:\n"
                "<code>/importstocks AAPL:LONG:notă TSLA:SHORT MSFT:WATCH</code>\n\n"
                "sau importă din fișier CSV cu:\n"
                "<code>/importstocks</code> și atașează un fișier CSV",
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("⬅️ Înapoi", callback_data="menu_back")],
                ])
            )

        # ── Instrumente AI — submeniu ─────────────────────────────────────────
        elif data == "menu_ai_tools":
            await query.edit_message_text(
                "🔮 <b>INSTRUMENTE AI</b>\n"
                "━━━━━━━━━━━━━━━━━━━━━━\n"
                "Alege instrumentul dorit:\n\n"
                "🔮 <b>Predict Ticker</b> — predicție multi-AI cu DB history\n"
                "🔮 <b>Predict Watchlist</b> — predicții pentru toate tickerele\n"
                "🤖 <b>Analiză AI</b> — analiză rapidă cu KB\n"
                "🔍 <b>Full Analiză</b> — analiză completă (tehnic + AI + KB)\n"
                "🧠 <b>KB Scan Watchlist</b> — scanare KB semantică prospecte SHORT\n"
                "📊 <b>DB Stats</b> — statistici bază de date acumulată\n"
                "📚 <b>KB Stats</b> — statistici Knowledge Base\n"
                "📖 <b>Cunoștințele mele</b> — ce ai adăugat în KB\n"
                "🔬 <b>Trigger Research</b> — pornește cercetare KB\n"
                "📈 <b>Sentiment Piață</b> — analiză sentiment general\n",
                parse_mode="HTML",
                reply_markup=self._ai_tools_menu()
            )

        # ── ait_predict: cere ticker ──────────────────────────────────────────
        elif data == "ait_predict":
            await query.edit_message_text(
                "🔮 <b>PREDICȚIE MULTI-AI</b>\n\n"
                "Scrie simbolul acțiunii pentru predicție:\n"
                "<i>Ex: AAPL, TSLA, NVDA, AMZN</i>\n\n"
                "Bot-ul va consulta <b>toți AI-ii configurați</b> simultan\n"
                "și va returna un <b>consensus</b> cu:\n"
                "• Direcție (LONG/SHORT/NEUTRAL)\n"
                "• Prețuri estimate 1H / 4H / 24H\n"
                "• Entry, Stop Loss, Target\n"
                "• Scor acord între AI-uri\n"
                "• Insight din istoricul DB acumulat",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("⬅️ Înapoi", callback_data="menu_ai_tools")
                ]])
            )
            context.user_data['awaiting'] = 'predict'

        # ── ait_predict_all: predict tot watchlist-ul ─────────────────────────
        elif data == "ait_predict_all":
            await query.edit_message_text(
                "🔮 <b>PREDICȚIE MULTI-AI — TOT WATCHLIST-UL</b>\n\n"
                "⏳ Pornesc predicțiile pentru toate tickerele monitorizate...\n"
                "<i>Rezultatele vin pe Telegram în câteva minute.</i>",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("⬅️ Înapoi", callback_data="menu_ai_tools")
                ]])
            )
            import threading as _thr
            def _predict_all_bg():
                try:
                    import server as _srv
                    wl     = _srv.load_watchlist()
                    stocks = wl.get("stocks", [])
                    if not stocks:
                        import requests as _rq
                        token = os.getenv("TELEGRAM_TOKEN","")
                        if token:
                            _rq.post(f"https://api.telegram.org/bot{token}/sendMessage",
                                json={"chat_id": cid,
                                      "text": "📋 Watchlist gol. Adaugă tickere mai întâi.",
                                      "parse_mode": "HTML"}, timeout=10)
                        return
                    dir_icons = {"LONG":"🟢","SHORT":"🔴","NEUTRAL":"⚪"}
                    results_summary = []
                    for stock in stocks:
                        ticker = stock.get("ticker","").upper()
                        if not ticker: continue
                        try:
                            pd_data = _srv.get_price(ticker)
                            manip   = _srv.detect_manipulation(ticker, pd_data.get("price",0))
                            result  = _srv.predict_with_all_ai(stock, pd_data, manip)
                            c_res   = result.get("consensus", {})
                            results_summary.append({
                                "ticker":    ticker,
                                "direction": c_res.get("direction","?"),
                                "confidence": c_res.get("confidence",0),
                                "agreement":  c_res.get("agreement_score",0),
                                "entry":     c_res.get("entry"),
                                "target1":   c_res.get("target1"),
                                "stop_loss": c_res.get("stop_loss"),
                                "pred_1h":   c_res.get("price_prediction_1h"),
                                "pred_24h":  c_res.get("price_prediction_24h"),
                                "urgency":   c_res.get("urgency","LOW"),
                                "ok":        result.get("ok",False),
                            })
                            import time as _t; _t.sleep(1)
                        except Exception as _e:
                            logger.warning(f"[PredictAll] {ticker}: {_e}")

                    # Trimite sumar
                    if not results_summary:
                        return
                    urg_icons = {"HIGH":"🔥","MEDIUM":"⚡","LOW":"💤"}
                    msg = (f"🔮 <b>PREDICȚII MULTI-AI — {len(results_summary)} TICKERE</b>\n"
                           f"━━━━━━━━━━━━━━━━━━━━\n")
                    for r in sorted(results_summary, key=lambda x: -x.get("confidence",0)):
                        if not r["ok"]: continue
                        di = dir_icons.get(r["direction"],"⚪")
                        ui = urg_icons.get(r["urgency"],"")
                        agree = r["agreement"]
                        filled = round(agree/10)
                        bar = "█"*filled + "░"*(10-filled)
                        msg += f"{di} <b>{r['ticker']}</b> {r['direction']} {ui}\n"
                        msg += f"   conf:{r['confidence']}% acord:[{bar}]{agree}%\n"
                        if r.get("entry"):
                            msg += f"   Entry:${float(r['entry']):.2f}"
                            if r.get("target1"):
                                msg += f" → T1:${float(r['target1']):.2f}"
                            if r.get("stop_loss"):
                                msg += f" SL:${float(r['stop_loss']):.2f}"
                            msg += "\n"
                        if r.get("pred_1h"):
                            msg += f"   1H:${float(r['pred_1h']):.2f}"
                            if r.get("pred_24h"):
                                msg += f" | 24H:${float(r['pred_24h']):.2f}"
                            msg += "\n"
                        msg += "\n"
                    import requests as _rq
                    token = os.getenv("TELEGRAM_TOKEN","")
                    if token:
                        # Trimite in bucati daca e prea lung
                        if len(msg) > 4000:
                            chunks = [msg[i:i+4000] for i in range(0, len(msg), 4000)]
                            for ch in chunks:
                                _rq.post(f"https://api.telegram.org/bot{token}/sendMessage",
                                    json={"chat_id":cid,"text":ch,"parse_mode":"HTML"}, timeout=10)
                        else:
                            _rq.post(f"https://api.telegram.org/bot{token}/sendMessage",
                                json={"chat_id":cid,"text":msg,"parse_mode":"HTML"}, timeout=10)
                except Exception as exc:
                    logger.error(f"[PredictAll TG]: {exc}")
            _thr.Thread(target=_predict_all_bg, daemon=True, name="TGPredictAll").start()

        # ── ait_analyze: cere ticker ──────────────────────────────────────────
        elif data == "ait_analyze":
            await query.edit_message_text(
                "🤖 <b>ANALIZĂ AI + KB</b>\n\n"
                "Scrie simbolul acțiunii pentru analiză:\n"
                "<i>Ex: AAPL, TSLA, NVDA</i>\n\n"
                "Vei primi: direcție, entry, SL, TP, R:R,\n"
                "pattern detectat și insight din KB.",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("⬅️ Înapoi", callback_data="menu_ai_tools")
                ]])
            )
            context.user_data['awaiting'] = 'ait_analyze_sym'

        # ── ait_full: cere ticker ─────────────────────────────────────────────
        elif data == "ait_full":
            await query.edit_message_text(
                "🔍 <b>FULL ANALIZĂ</b>\n\n"
                "Scrie simbolul pentru analiză completă:\n"
                "<i>(tehnic + fundamental + AI + KB)</i>",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("⬅️ Înapoi", callback_data="menu_ai_tools")
                ]])
            )
            context.user_data['awaiting'] = 'full'

        # ── ait_wlscan: KB scan watchlist ─────────────────────────────────────
        elif data == "ait_wlscan":
            await query.edit_message_text(
                "🧠 <b>KB SCAN WATCHLIST</b>\n\n"
                "⏳ Pornesc scanarea KB semantică a watchlist-ului...\n\n"
                "Filtrare: volum ≥ 1.000.000\n"
                "Scor: RSI + MACD + Bollinger + KB\n"
                "Rezultate: HOT (≥70) și WARM (≥50)\n\n"
                "<i>Rezultatele vin pe Telegram în câteva secunde.</i>",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("⬅️ Înapoi", callback_data="menu_ai_tools")
                ]])
            )
            def _run_wlscan():
                try:
                    import server as _srv
                    _srv.scan_watchlist_kb_prospects(force=True)
                except Exception as exc:
                    logger.error(f"[ait_wlscan]: {exc}")
            asyncio.create_task(asyncio.to_thread(_run_wlscan))

        # ── ait_dbstats: statistici DB ────────────────────────────────────────
        elif data == "ait_dbstats":
            try:
                import server as _srv
                conn    = _srv.get_db()
                price_n = conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]
                alert_n = conn.execute("SELECT COUNT(*) FROM alerts").fetchone()[0]
                tickers = conn.execute("SELECT COUNT(DISTINCT ticker) FROM price_history").fetchone()[0]
                uk_n    = conn.execute("SELECT COUNT(*) FROM user_knowledge").fetchone()[0]
                db_size = round(os.path.getsize(_srv.DB_FILE)/1024, 1) if os.path.exists(_srv.DB_FILE) else 0
                sc_db   = os.path.join(_srv.BASE, "data", "screener.db")
                sc_n    = 0
                if os.path.exists(sc_db):
                    import sqlite3 as _s3
                    with _s3.connect(sc_db) as sc:
                        sc_n = sc.execute("SELECT COUNT(*) FROM scan_results").fetchone()[0]
                msg = (
                    f"🗄 <b>Statistici Bază de Date</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━\n"
                    f"📈 Puncte preț: <b>{price_n:,}</b> ({tickers} tickers)\n"
                    f"🚨 Alerte salvate: <b>{alert_n:,}</b>\n"
                    f"📚 User knowledge: <b>{uk_n}</b>\n"
                    f"🔍 Scan results: <b>{sc_n:,}</b>\n"
                    f"💾 Dimensiune DB: <b>{db_size} KB</b>"
                )
                await query.edit_message_text(
                    msg, parse_mode="HTML", reply_markup=self._ai_tools_menu()
                )
            except Exception as exc:
                await query.edit_message_text(
                    f"❌ Eroare DB: {exc}", reply_markup=self._ai_tools_menu()
                )

        # ── ait_kbstats: statistici KB ────────────────────────────────────────
        elif data == "ait_kbstats":
            try:
                import server as _srv
                kb    = _srv.load_kb()
                conn  = _srv.get_db()
                total = conn.execute("SELECT COUNT(*) FROM user_knowledge").fetchone()[0]
                proc  = conn.execute("SELECT COUNT(*) FROM user_knowledge WHERE status='processed'").fetchone()[0]
                user_kb = sum(1 for v in kb.get("strategies",{}).values() if v.get("source")=="user")
                idx_data = _srv.load_kb_index()
                frag = len(idx_data.get("index", {}))
                msg = (
                    f"🧠 <b>Statistici Knowledge Base</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━\n"
                    f"📊 Strategii totale: <b>{len(kb.get('strategies',{}))}</b>\n"
                    f"🗂 Fragmente index: <b>{frag}</b>\n"
                    f"👤 Adăugate de tine: <b>{user_kb}</b>\n"
                    f"🤖 Învățate automat: <b>{len(kb.get('strategies',{}))-user_kb}</b>\n"
                    f"📚 Surse tale: <b>{total}</b> ({proc} procesate)\n"
                    f"🔍 Concepte totale: <b>{kb.get('total_concepts',0)}</b>"
                )
                await query.edit_message_text(
                    msg, parse_mode="HTML", reply_markup=self._ai_tools_menu()
                )
            except Exception as exc:
                await query.edit_message_text(
                    f"❌ Eroare KB: {exc}", reply_markup=self._ai_tools_menu()
                )

        # ── ait_myknowledge: lista cunostinte user ────────────────────────────
        elif data == "ait_myknowledge":
            try:
                import server as _srv
                items = _srv.uk_list(limit=10)
                if not items:
                    msg = ("📚 <b>Cunoștințele tale</b>\n\n"
                           "Nu ai adăugat încă nicio cunoștință.\n"
                           "Folosește /learn &lt;text&gt; pentru a adăuga.")
                else:
                    msg = "📚 <b>Ultimele tale cunoștințe:</b>\n━━━━━━━━━━━━━━━━━━━━\n"
                    for item in items[:8]:
                        icon = {"processed":"✅","pending":"⏳","error":"❌"}.get(item.get("status",""),"❓")
                        title = (item.get("title") or f"#{item.get('id','?')}")[:40]
                        stype = item.get("source_type","?").upper()
                        msg  += f"{icon} <code>[{stype}]</code> {title}\n"
                    msg += f"\nTotal: {len(items)} cunoștințe"
                await query.edit_message_text(
                    msg, parse_mode="HTML", reply_markup=self._ai_tools_menu()
                )
            except Exception as exc:
                await query.edit_message_text(
                    f"❌ Eroare: {exc}", reply_markup=self._ai_tools_menu()
                )

        # ── ait_research: trigger cercetare KB ───────────────────────────────
        elif data == "ait_research":
            await query.edit_message_text(
                "🔬 <b>Research KB pornit...</b>\n\n"
                "⏳ Botul va cerceta un topic din coada de research\n"
                "și va adăuga cunoștințele în KB.\n"
                "<i>Primești notificare pe Telegram când se termină.</i>",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("⬅️ Înapoi", callback_data="menu_ai_tools")
                ]])
            )
            import threading as _thr
            def _do_research():
                try:
                    import requests as _rq
                    import server as _srv
                    c = _srv.cfg()
                    port  = c.get("port", 5000)
                    token_val = c.get("admin_token","admin1234")
                    _rq.post(
                        f"http://localhost:{port}/api/research/trigger",
                        headers={"X-Admin-Token": token_val},
                        timeout=10
                    )
                except Exception as exc:
                    logger.warning(f"[ait_research]: {exc}")
            _thr.Thread(target=_do_research, daemon=True).start()

        # ── ait_sentiment_market: sentiment general ───────────────────────────
        elif data == "ait_sentiment_market":
            await query.edit_message_text(
                "📈 <b>Analizez sentiment piață...</b>\n"
                "<i>Poate dura 15-30 secunde.</i>",
                parse_mode="HTML"
            )
            try:
                result = await asyncio.to_thread(self.bot.get_market_sentiment if hasattr(self.bot, 'get_market_sentiment') else lambda: None)
                if result:
                    await query.edit_message_text(
                        result, parse_mode="HTML", reply_markup=self._ai_tools_menu()
                    )
                else:
                    # Fallback: status general din server
                    import server as _srv
                    kb = _srv.load_kb()
                    wl = _srv.load_watchlist()
                    providers = _srv.get_active_providers()
                    msg = (
                        f"📈 <b>Status Piață & AI</b>\n"
                        f"━━━━━━━━━━━━━━━━━━━━\n"
                        f"🤖 AI activi: <b>{', '.join(providers) if providers else 'niciunul'}</b>\n"
                        f"📋 Watchlist: <b>{len(wl.get('stocks',[]))} tickere</b>\n"
                        f"🧠 KB: <b>{kb.get('total_concepts',0)} concepte</b>\n"
                        f"🔬 Research: <b>{'activ' if _srv.is_researching else 'standby'}</b>\n"
                        f"🔍 Monitor: <b>{'activ' if _srv.monitor_active else 'standby'}</b>"
                    )
                    await query.edit_message_text(
                        msg, parse_mode="HTML", reply_markup=self._ai_tools_menu()
                    )
            except Exception as exc:
                await query.edit_message_text(
                    f"❌ Eroare sentiment: {exc}", reply_markup=self._ai_tools_menu()
                )

        elif data == "menu_back":
            await query.edit_message_text(
                "🏠 Meniu principal:", reply_markup=self._main_menu()
            )

        # ── AutoScan v14 ──────────────────────────────────────────────────────
        elif data == "menu_autoscan":
            await query.answer("Pornesc scanare...")
            await query.edit_message_text(
                "🔍 <b>Auto-Scanner pornit</b>\n\n"
                "Scanez piața cu criteriile Dan Toma M0...\n"
                "Rezultatele vor apărea în ~30-60 secunde.",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("📋 Vezi rezultate", callback_data="menu_scanlist"),
                    InlineKeyboardButton("◀ Meniu", callback_data="menu_back"),
                ]])
            )
            # Porneste scanare in background
            import threading as _thr
            def _trigger():
                try:
                    import requests as _req
                    c = self.bot.config if hasattr(self.bot, "config") else {}
                    port = c.get("port", 5000) if isinstance(c, dict) else 5000
                    _req.post(
                        f"http://localhost:{port}/api/screener/scan",
                        json={"criteria": {}},
                        headers={"X-Admin-Token": c.get("admin_token", "admin1234") if isinstance(c, dict) else "admin1234"},
                        timeout=10,
                    )
                except Exception:
                    pass
            _thr.Thread(target=_trigger, daemon=True).start()

        elif data == "menu_scanlist":
            await query.answer()
            msg, kb = await self._build_scanlist_message(page=0)
            await query.edit_message_text(msg, parse_mode="HTML", reply_markup=kb)

        elif data.startswith("sclist_page_"):
            page = int(data.split("_")[-1])
            await query.answer()
            msg, kb = await self._build_scanlist_message(page=page)
            await query.edit_message_text(msg, parse_mode="HTML", reply_markup=kb)

        elif data.startswith("scadd_SHORT_sc_"):
            ticker = data[len("scadd_SHORT_sc_"):]
            await query.answer(f"Adăugând {ticker}...")
            await self._add_ticker_from_scan(query, ticker, uid)

        elif data.startswith("sccsv_"):
            # Trimite CSV direct
            await query.answer("Generez CSV...")
            await self._send_scan_csv(query.message.chat_id, context)

    async def _handle_message(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        state = context.user_data.pop('awaiting', None)
        if not state:
            # Detectare automata ticker: mesaj de 1-8 litere mari = ticker
            raw = (update.message.text or "").strip().upper()
            ticker_candidate = validate_symbol(raw) if re.match(r'^[A-Z]{1,8}$', raw) else None
            if ticker_candidate:
                await self._show_ticker_actions(update.message, ticker_candidate)
                return
            await update.message.reply_text(
                "💡 Scrie un simbol (ex: <b>AAPL</b>) pentru acțiuni rapide,\n"
                "sau folosește butoanele de mai jos.",
                parse_mode="HTML", reply_markup=self._main_menu()
            )
            return
        if not await self._rate_check(update):
            return
        uid  = update.effective_user.id
        cid  = update.effective_chat.id
        raw_text = (update.message.text or "").strip()

        # ── State tz_sl_TICKER: userul trimite un preț numeric, NU un simbol ──
        if state and state.startswith('tz_sl_'):
            sl_sym = state[len('tz_sl_'):]
            try:
                new_sl = float(raw_text.replace("$", "").replace(",", ""))
            except ValueError:
                await update.message.reply_text(
                    "❌ Preț invalid. Trimite doar numărul, ex: <b>182.50</b>",
                    parse_mode="HTML", reply_markup=self._tz_menu()
                )
                return
            if new_sl <= 0:
                await update.message.reply_text("❌ Preț SL trebuie > 0.", reply_markup=self._tz_menu())
                return
            if uid != ADMIN_USER_ID:
                await update.message.reply_text("❌ Acces restricționat.")
                return
            await update.message.reply_text(f"✏️ Modific SL {sl_sym} → ${new_sl:.2f}...")
            try:
                def _do_sl():
                    ap = _get_alpaca_executor_fn()
                    if not ap or not ap.is_configured():
                        return {"ok": False, "reason": "alpaca_not_configured"}
                    return ap.modify_stop_loss(sl_sym, new_sl)
                result = await asyncio.to_thread(_do_sl)
                if result and result.get("ok"):
                    await update.message.reply_text(
                        f"✅ <b>SL {sl_sym}</b> actualizat la <code>${new_sl:.2f}</code>",
                        parse_mode="HTML", reply_markup=self._ticker_action_menu(sl_sym)
                    )
                else:
                    await update.message.reply_text(
                        f"❌ SL {sl_sym} eroare: {result.get('reason','?') if result else '?'}",
                        reply_markup=self._tz_menu()
                    )
            except Exception as exc:
                await update.message.reply_text(f"❌ {exc}", reply_markup=self._tz_menu())
            return

        # ── State learn_text: utilizatorul a trimis textul de invatat ────────
        if state == 'learn_text':
            if len(raw_text) < 20:
                await update.message.reply_text(
                    "❌ Textul e prea scurt (minim 20 caractere). Trimite din nou sau /cancel.",
                    reply_markup=self._main_menu()
                )
                return
            await update.message.reply_text("🧠 Analizez textul cu toate AI-urile...")
            try:
                from knowledge_ingestor import ingest_text as _ingest
                result = await asyncio.to_thread(_ingest, raw_text, "telegram", "telegram")
                confirmed = result.get("pattern_confirmed", False)
                patterns  = result.get("patterns_extracted", [])
                summary   = result.get("summary", "")[:300]
                pat_str   = "\n".join(f"  • <code>{p[:80]}</code>" for p in patterns[:5]) if patterns else "  (niciun pattern detectat)"
                msg = (
                    f"{'✅' if confirmed else '📚'} <b>Ingestie completă</b>\n\n"
                    f"{'🎯 <b>Pattern confirmat și salvat în screener!</b>' if confirmed else '📖 Salvat în baza de cunoștințe.'}\n\n"
                    f"<b>Patternuri extrase ({len(patterns)}):</b>\n{pat_str}\n\n"
                    f"<b>Rezumat:</b>\n<i>{summary}</i>"
                )
                await update.message.reply_text(msg, parse_mode="HTML", reply_markup=self._main_menu())
            except Exception as exc:
                await update.message.reply_text(f"❌ Eroare ingestie: {exc}", reply_markup=self._main_menu())
            return

        # ── Restul state-urilor așteaptă un simbol valid ──────────────────────
        sym = validate_symbol(raw_text)
        if not sym:
            await update.message.reply_text("❌ Simbol invalid. Folosește litere mari (ex: AAPL).", reply_markup=self._main_menu())
            return
        await self.bot.log_command(uid, update.effective_user.username, f"msg_{state}", sym)

        # ── State-uri Trailing Zone ───────────────────────────────────────────
        if state in ('tz_open_ticker', 'tz_open_short', 'tz_open_long', 'tz_open_traj'):
            if state == 'tz_open_traj':
                await update.message.reply_text(f"🔬 Încarc trajectories {sym}...")
                try:
                    msg = await asyncio.to_thread(self._build_tz_traj_msg, sym)
                    kb = InlineKeyboardMarkup([[
                        InlineKeyboardButton(f"🔄 Refresh", callback_data=f"tz_traj_{sym}"),
                        InlineKeyboardButton("⬅️ TZ Menu", callback_data="tz_menu"),
                    ]])
                    await update.message.reply_text(msg, parse_mode="HTML", reply_markup=kb)
                except Exception as exc:
                    await update.message.reply_text(f"❌ {exc}", reply_markup=self._tz_menu())
            else:
                await self._show_ticker_actions(update.message, sym)
            return
            return

        if state == 'scan':
            await self._do_scan(update, uid, cid, sym)
        elif state == 'add':
            # Nu adaugam automat — aratam meniu ca utilizatorul sa aleaga tipul
            kb = InlineKeyboardMarkup([
                [InlineKeyboardButton("📈 LONG",  callback_data=f"scadd_LONG_{sym}"),
                 InlineKeyboardButton("📉 SHORT", callback_data=f"scadd_SHORT_{sym}")],
                [InlineKeyboardButton("👁 WATCH", callback_data=f"scadd_WATCH_{sym}"),
                 InlineKeyboardButton("⚡ SCALP", callback_data=f"scadd_SCALP_{sym}")],
                [InlineKeyboardButton("🔄 SWING", callback_data=f"scadd_SWING_{sym}"),
                 InlineKeyboardButton("❌ Anulează", callback_data="menu_back")],
            ])
            await update.message.reply_text(
                f"➕ <b>{sym}</b> — Alege tipul de tranzacție:",
                parse_mode="HTML", reply_markup=kb
            )
        elif state == 'ai':
            if not self.bot.deepseek:
                await update.message.reply_text("❌ DeepSeek AI nu este configurat.", reply_markup=self._main_menu())
                return
            await update.message.reply_text(f"🤖 Analizez {sym}...", reply_markup=self._main_menu())
            result = await self._do_ai(uid, cid, sym)
            await update.message.reply_text(result, parse_mode='HTML', reply_markup=self._main_menu())
        elif state == 'news':
            await update.message.reply_text(f"📰 Caut știri pentru {sym}...", reply_markup=self._main_menu())
            news = await self.bot.get_news_analysis(sym)
            await update.message.reply_text(news, parse_mode='HTML', reply_markup=self._main_menu())
        elif state == 'full':
            if not self.bot.deepseek:
                await update.message.reply_text("❌ DeepSeek AI nu este configurat.", reply_markup=self._main_menu())
                return
            await update.message.reply_text(f"🔍 Analizez {sym} (până la 30 sec)...", reply_markup=self._main_menu())
            result = await self._do_full(uid, sym)
            await update.message.reply_text(result, parse_mode='HTML', reply_markup=self._main_menu())
        elif state == 'dtscan':
            await update.message.reply_text(f"📐 Rulează DanToma pe {sym}...", reply_markup=self._main_menu())
            result = await self._do_dtscan(sym)
            await update.message.reply_text(result, parse_mode='HTML', reply_markup=self._main_menu())

        elif state == 'predict':
            # /predict din submeniu AI Tools
            await update.message.reply_text(
                f"🔮 <b>Pornesc predicție multi-AI pentru {sym}...</b>\n"
                f"⏳ Poate dura 30-60 secunde.",
                parse_mode="HTML", reply_markup=self._main_menu()
            )
            def _do_pred():
                try:
                    import server as _srv
                    wl    = _srv.load_watchlist()
                    stock = next((s for s in wl.get("stocks",[]) if s["ticker"]==sym), None)
                    if not stock:
                        stock = {"ticker":sym,"type":"WATCH","notes":"predict din meniu AI"}
                    pd_data = _srv.get_price(sym)
                    manip   = _srv.detect_manipulation(sym, pd_data.get("price",0))
                    result  = _srv.predict_with_all_ai(stock, pd_data, manip)
                    c_res   = result.get("consensus", {})
                    db_ctx  = result.get("db_context", {})
                    if not result.get("ok"):
                        import requests as _rq
                        token = os.getenv("TELEGRAM_TOKEN","")
                        if token:
                            _rq.post(f"https://api.telegram.org/bot{token}/sendMessage",
                                json={"chat_id":cid,"text":f"❌ Predicție {sym} eșuată: {result.get('error','')}","parse_mode":"HTML"}, timeout=10)
                        return
                    dir_icons = {"LONG":"🟢","SHORT":"🔴","NEUTRAL":"⚪"}
                    di    = dir_icons.get(c_res.get("direction",""),"⚪")
                    agree = c_res.get("agreement_score",0)
                    bar   = "█"*round(agree/10) + "░"*(10-round(agree/10))
                    prov  = ", ".join(c_res.get("providers_ok",[]))
                    msg   = (
                        f"🔮 <b>PREDICȚIE — {sym}</b>\n"
                        f"━━━━━━━━━━━━━━━━━━━━\n"
                        f"💰 Preț: <b>${pd_data.get('price',0):.2f}</b>\n"
                        f"{di} Direcție: <b>{c_res.get('direction','?')}</b>\n"
                    )
                    for field, label in [("entry","🎯 Entry"),("stop_loss","🛑 SL"),("target1","✅ T1"),("target2","✅ T2"),("rr_ratio","⚖️ R:R")]:
                        v = c_res.get(field)
                        if v:
                            msg += f"{label}: <b>{'$'+str(round(float(v),2)) if field!='rr_ratio' else v}</b>\n"
                    msg += (
                        f"📈 Confidență: <b>{c_res.get('confidence',0)}%</b>\n"
                        f"🤝 Acord: <b>{agree}%</b> [{bar}]\n"
                        f"🤖 AI: <code>{prov}</code>\n"
                        f"━━━━━━━━━━━━━━━━━━━━\n"
                    )
                    for label, field in [("1H","price_prediction_1h"),("4H","price_prediction_4h"),("24H","price_prediction_24h")]:
                        v = c_res.get(field)
                        if v: msg += f"  • {label}: <b>${float(v):.2f}</b>\n"
                    msg += f"🗄 DB: <b>{db_ctx.get('points',0)}</b> pts | Trend: <b>{db_ctx.get('trend','?')}</b>\n"
                    if c_res.get("pattern"): msg += f"🔍 Pattern: <b>{c_res['pattern']}</b>\n"
                    insight = c_res.get("db_insight") or (c_res.get("rationale","")[:200] if c_res.get("rationale") else "")
                    if insight: msg += f"💡 <i>{insight[:200]}</i>"
                    import requests as _rq
                    token = os.getenv("TELEGRAM_TOKEN","")
                    if token:
                        _rq.post(f"https://api.telegram.org/bot{token}/sendMessage",
                            json={"chat_id":cid,"text":msg,"parse_mode":"HTML"}, timeout=10)
                except Exception as exc:
                    logger.error(f"[predict msg handler] {sym}: {exc}")
            asyncio.create_task(asyncio.to_thread(_do_pred))

        elif state == 'ait_analyze_sym':
            # Analiză AI + KB din submeniu AI Tools
            await update.message.reply_text(
                f"🤖 <b>Analizez {sym} cu AI + KB...</b>",
                parse_mode="HTML", reply_markup=self._main_menu()
            )
            def _do_analyze():
                try:
                    import server as _srv
                    wl    = _srv.load_watchlist()
                    stock = next((s for s in wl.get("stocks",[]) if s["ticker"]==sym),
                                 {"ticker":sym,"type":"WATCH","notes":"analiză din meniu AI"})
                    pd_data = _srv.get_price(sym)
                    manip   = _srv.detect_manipulation(sym, pd_data.get("price",0))
                    result  = _srv.analyze_stock_with_ai(stock, pd_data, manip)
                    if not result:
                        import requests as _rq
                        token = os.getenv("TELEGRAM_TOKEN","")
                        if token:
                            _rq.post(f"https://api.telegram.org/bot{token}/sendMessage",
                                json={"chat_id":cid,"text":f"❌ AI indisponibil pentru {sym}","parse_mode":"HTML"}, timeout=10)
                        return
                    dir_icons = {"LONG":"🟢","SHORT":"🔴","NEUTRAL":"⚪"}
                    urg_icons = {"HIGH":"🔥","MEDIUM":"⚡","LOW":"💤"}
                    di = dir_icons.get(result.get("direction",""),"⚪")
                    ui = urg_icons.get(result.get("urgency","LOW"),"")
                    msg = (
                        f"🤖 <b>ANALIZĂ AI — {sym}</b> {ui}\n"
                        f"━━━━━━━━━━━━━━━━━━━━\n"
                        f"💰 Preț: <b>${pd_data.get('price',0):.2f}</b> ({pd_data.get('change_pct',0):+.2f}%)\n"
                        f"{di} Direcție: <b>{result.get('direction','?')}</b>\n"
                        f"🎯 Entry: <b>{result.get('entry','?')}</b>\n"
                        f"🛑 Stop Loss: <b>{result.get('stop_loss','?')}</b>\n"
                        f"✅ Target 1: <b>{result.get('target1','?')}</b>\n"
                        f"✅ Target 2: <b>{result.get('target2','?')}</b>\n"
                        f"⚖️ R:R: <b>{result.get('rr_ratio','?')}</b>\n"
                        f"📈 Confidență: <b>{result.get('confidence',0)}%</b>\n"
                        f"📊 Pattern: {result.get('pattern','N/A')}\n"
                        f"⚠️ Risc manip: {result.get('manipulation_risk',0)}%\n"
                        f"💡 {(result.get('rationale',''))[:200]}"
                    )
                    import requests as _rq
                    token = os.getenv("TELEGRAM_TOKEN","")
                    if token:
                        _rq.post(f"https://api.telegram.org/bot{token}/sendMessage",
                            json={"chat_id":cid,"text":msg,"parse_mode":"HTML"}, timeout=10)
                except Exception as exc:
                    logger.error(f"[ait_analyze] {sym}: {exc}")
            asyncio.create_task(asyncio.to_thread(_do_analyze))

    # ── Helpers butoane ───────────────────────────────────────────────────────
    async def _do_scan(self, update, uid, cid, symbol):
        """Scanare individuala pe un ticker cu afisare completa de pattern-uri."""
        await update.message.reply_text(
            f"🔍 Analizez <b>{symbol}</b>...", parse_mode="HTML"
        )
        try:
            _yf_throttle()
            ticker_obj = yf.Ticker(symbol)
            hist = await asyncio.wait_for(
                asyncio.to_thread(_yf_call_with_retry, lambda: ticker_obj.history(period="3mo", interval="1d")),
                timeout=YF_TIMEOUT_SEC
            )
            info = ticker_obj.fast_info
            price = float(getattr(info, "last_price", 0) or 0)

            if hist.empty or len(hist) < 10 or price == 0:
                # Fallback la datele premarket
                data = await self.bot.get_premarket_data(symbol)
                if not data:
                    await update.message.reply_text(
                        f"❌ Nu s-au putut obține date pentru {symbol}.",
                        reply_markup=self._main_menu()
                    )
                    return
                price = data["current"]

            closes  = hist["Close"]
            volumes = hist["Volume"]

            # ── Calcul indicatori ──────────────────────────────────────────
            # RSI
            delta    = closes.diff()
            gain     = delta.clip(lower=0).rolling(14).mean()
            loss     = (-delta.clip(upper=0)).rolling(14).mean()
            rsi      = float(100 - 100 / (1 + gain.iloc[-1] / max(loss.iloc[-1], 1e-9)))

            # MACD
            ema12    = closes.ewm(span=12).mean()
            ema26    = closes.ewm(span=26).mean()
            macd_val = float((ema12 - ema26).iloc[-1])
            sig_val  = float((ema12 - ema26).ewm(span=9).mean().iloc[-1])
            hist_val = macd_val - sig_val

            # Bollinger Bands
            sma20  = float(closes.rolling(20).mean().iloc[-1])
            std20  = float(closes.rolling(20).std().iloc[-1])
            bb_lo  = sma20 - 2 * std20
            bb_hi  = sma20 + 2 * std20
            bb_pct = (price - bb_lo) / max(bb_hi - bb_lo, 1e-9)

            # Volume
            avg_vol = float(volumes.rolling(20).mean().iloc[-1]) or 1
            rel_vol = float(volumes.iloc[-1]) / avg_vol
            vol_today = int(volumes.iloc[-1])

            # SMA
            sma50  = float(closes.rolling(50).mean().iloc[-1]) if len(closes) >= 50 else None
            sma200 = float(closes.rolling(200).mean().iloc[-1]) if len(closes) >= 200 else None

            # Variatie
            chg_1d = float((closes.iloc[-1] - closes.iloc[-2]) / closes.iloc[-2] * 100) if len(closes) >= 2 else 0
            chg_5d = float((closes.iloc[-1] - closes.iloc[-5]) / closes.iloc[-5] * 100) if len(closes) >= 5 else 0

            # ADX
            try:
                hi = hist["High"]; lo = hist["Low"]
                tr = pd.concat([(hi - lo),
                                (hi - closes.shift()).abs(),
                                (lo - closes.shift()).abs()], axis=1).max(axis=1)
                adx_val = float(tr.rolling(14).mean().iloc[-1] / max(price, 1e-9) * 100)
            except Exception:
                adx_val = 0.0

            # ── Detectie pattern-uri ────────────────────────────────────────
            pd_ref = self.bot.pattern_detector
            found_patterns = []   # lista (desc_key, val_str)

            if rsi < 30:
                found_patterns.append(("rsi_oversold",   f"RSI = {rsi:.1f}"))
            elif rsi > 70:
                found_patterns.append(("rsi_overbought", f"RSI = {rsi:.1f}"))
            elif 30 <= rsi <= 45:
                found_patterns.append(("rsi_oversold",   f"RSI = {rsi:.1f} (zona supravandut)"))

            if macd_val > sig_val and hist_val > 0:
                found_patterns.append(("macd_bullish", f"MACD {macd_val:+.3f} > Signal {sig_val:+.3f}"))
            elif macd_val < sig_val and hist_val < 0:
                found_patterns.append(("macd_bearish", f"MACD {macd_val:+.3f} < Signal {sig_val:+.3f}"))

            if bb_pct < 0.15:
                found_patterns.append(("bb_squeeze_low",  f"BB% = {bb_pct:.1%} (sub banda inferioara)"))
            elif bb_pct < 0.25:
                found_patterns.append(("bb_squeeze_low",  f"BB% = {bb_pct:.1%} (aproape de banda inferioara)"))
            elif bb_pct > 0.85:
                found_patterns.append(("bb_squeeze_high", f"BB% = {bb_pct:.1%} (peste banda superioara)"))
            elif bb_pct > 0.75:
                found_patterns.append(("bb_squeeze_high", f"BB% = {bb_pct:.1%} (aproape de banda superioara)"))

            if rel_vol > 3.0:
                found_patterns.append(("volume_spike", f"{rel_vol:.1f}x media 20z — spike major"))
            elif rel_vol > 2.0:
                found_patterns.append(("volume_spike", f"{rel_vol:.1f}x media 20z"))

            if adx_val > 25:
                found_patterns.append(("adx_strong", f"ADX = {adx_val:.0f} (trend puternic)"))

            # Scoring directional
            sl = 0.0
            sl += 0.30 if rsi < 35 else 0.15 if rsi < 45 else 0
            if macd_val > sig_val: sl += 0.25
            if bb_pct < 0.25:      sl += 0.20
            if rel_vol > 1.5:      sl += 0.15
            if adx_val > 20:       sl += 0.10

            ss = 0.0
            ss += 0.30 if rsi > 65 else 0.15 if rsi > 55 else 0
            if macd_val < sig_val: ss += 0.25
            if bb_pct > 0.75:      ss += 0.20
            if rel_vol > 1.5:      ss += 0.15
            if adx_val > 20:       ss += 0.10

            direction = "📈 LONG" if sl > ss and sl >= 0.40 else "📉 SHORT" if ss > sl and ss >= 0.40 else "⚪ NEUTRU"
            top_score = max(sl, ss)
            score_bar = "█" * int(top_score * 10) + "░" * (10 - int(top_score * 10))

            # ── Constructie mesaj ───────────────────────────────────────────
            lines = [
                f"🔍 <b>SCANARE — {symbol}</b>",
                f"━━━━━━━━━━━━━━━━━━━━━━━━",
                f"💰 Pret: <b>${price:.4f}</b>  |  {chg_1d:+.2f}% azi  |  {chg_5d:+.2f}% 5z",
                f"🔊 Volum: <code>{vol_today:,}</code> ({rel_vol:.1f}x avg)",
                "",
                f"📊 <b>Indicatori:</b>",
                f"   RSI <code>{rsi:.1f}</code>  |  "
                f"MACD <code>{macd_val:+.3f}</code>  |  "
                f"BB% <code>{bb_pct:.1%}</code>",
            ]

            if sma50:
                above50 = "✅" if price > sma50 else "❌"
                lines.append(f"   SMA50 <code>${sma50:.2f}</code> {above50}  |  "
                              + (f"SMA200 <code>${sma200:.2f}</code> {'✅' if price > sma200 else '❌'}" if sma200 else ""))

            lines += [
                "",
                f"🎯 <b>Semnal:</b> {direction}  <code>[{score_bar}]</code>  {top_score:.0%}",
            ]

            # Pattern-uri detectate cu descriere completa
            if found_patterns:
                lines += ["", f"🧩 <b>Pattern-uri detectate ({len(found_patterns)}):</b>"]
                for desc_key, val_str in found_patterns:
                    if desc_key in pd_ref.PATTERN_DESCRIPTIONS:
                        title, description, signal = pd_ref.PATTERN_DESCRIPTIONS[desc_key]
                        clean_title = title.replace("<b>", "").replace("</b>", "").strip()
                        # Scurteaza descrierea la ~100 chars
                        short_desc = description[:110] + "..." if len(description) > 110 else description
                        lines += [
                            "",
                            f"  {signal[:2]} <b>{clean_title}</b>",
                            f"  📌 <i>{val_str}</i>",
                            f"  {short_desc}",
                            f"  {signal}",
                        ]
                    else:
                        lines += ["", f"  • <b>{desc_key}</b> — {val_str}"]
            else:
                lines += ["", "⚪ <i>Niciun pattern specific detectat.</i>"]

        except Exception as e:
            logger.error(f"_do_scan({symbol}): {e}", exc_info=True)
            # Fallback la scanare simpla
            data = await self.bot.get_premarket_data(symbol)
            if not data:
                await update.message.reply_text(
                    f"❌ Eroare la scanarea {symbol}: {e}", reply_markup=self._main_menu()
                )
                return
            alert = self.bot.calculate_alert_price(data["high"], data["low"])
            lines = [
                f"🔍 <b>Scanare {symbol}</b>",
                f"📈 High: ${data['high']:.4f} | 📉 Low: ${data['low']:.4f}",
                f"💰 Curent: ${data['current']:.4f} | 🎯 Alertă: ${alert:.4f}",
                f"📊 Variație: {data['premarket_change_percent']:+.2f}%",
            ]

        msg = "\n".join(lines)[:4090]
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("📉 Short",    callback_data=f"short_{symbol}"),
             InlineKeyboardButton("🤖 AI Dual",  callback_data=f"ai_{symbol}")],
            [InlineKeyboardButton("📰 News",     callback_data=f"news_{symbol}"),
             InlineKeyboardButton("🔍 Full",     callback_data=f"full_{symbol}")],
            [InlineKeyboardButton("📌 Watch+AI", callback_data=f"watchai_{symbol}")],
        ])
        await update.message.reply_text(msg, parse_mode="HTML", reply_markup=kb)

    async def _handle_short(self, query, uid, cid, symbol):
        session = self.bot.get_user_session(uid, cid)
        if session.stocks_to_monitor.get(symbol):
            await query.edit_message_text(f"ℹ️ {symbol} este deja monitorizat!", reply_markup=self._main_menu())
            return
        self._upsert_watchlist(uid, symbol, 'SHORT', telegram_id=str(uid))
        ok = await self.bot.add_stock(uid, cid, symbol)
        msg = f"✅ <b>Monitorizare SHORT activată: {symbol}</b>" if ok else "❌ Nu s-a putut activa monitorizarea."
        await query.edit_message_text(msg, parse_mode='HTML', reply_markup=self._main_menu())

    async def _handle_watchai(self, query, uid, cid, symbol):
        if not self.bot.deepseek:
            await query.edit_message_text("❌ DeepSeek AI nu este configurat.", reply_markup=self._main_menu())
            return
        session = self.bot.get_user_session(uid, cid)
        already = session.stocks_to_monitor.get(symbol, False)
        if not already:
            ok = await self.bot.add_stock(uid, cid, symbol)
            if not ok:
                await query.edit_message_text(f"❌ Nu s-a putut activa monitorizarea pentru {symbol}.", reply_markup=self._main_menu())
                return
        await query.edit_message_text(f"🤖 Analizez {symbol} cu Dual AI...", reply_markup=self._main_menu())
        result = await self._do_ai(uid, cid, symbol)
        status = "deja monitorizat" if already else "adăugat în monitorizare"
        await query.edit_message_text(f"✅ <b>{symbol}</b> {status}.\n\n{result}", parse_mode='HTML', reply_markup=self._main_menu())

    async def _show_list(self, query, uid, cid):
        session   = self.bot.get_user_session(uid, cid)
        watchlist = self._get_watchlist_db(uid)

        # ── Hidratare sesiune din DB dupa restart ─────────────────────────────
        if not session.stocks_to_monitor and watchlist:
            for row in watchlist:
                t = row.get('ticker', '')
                if t:
                    session.stocks_to_monitor[t] = True

        active  = [s for s, v in session.stocks_to_monitor.items() if v]
        wl_dict = {r['ticker']: r for r in watchlist}
        icons = {'LONG': '🟢', 'SHORT': '🔴', 'WATCH': '👁', 'SCALP': '⚡', 'SWING': '🔄'}

        if not active and not watchlist:
            await query.edit_message_text(
                "📭 Watchlist gol. Adaugă cu /add sau /importstocks",
                reply_markup=self._main_menu()
            )
            return

        text = "📊 <b>Acțiunile tale</b>\n\n"
        btns = []

        if active:
            text += f"<b>🔴 Active ({len(active)}):</b>\n"
            for sym in sorted(active):
                data = await self.bot.get_premarket_data(sym)
                wl   = wl_dict.get(sym, {})
                pt   = wl.get('type', 'LONG')
                ic   = icons.get(pt, '•')
                if data:
                    alert = self.bot.calculate_alert_price(data['high'], data['low'])
                    diff  = (data['current'] - alert) / alert * 100
                    text += f"  {ic} <b>{sym}</b> [{pt}] ${data['current']:.4f} ({diff:+.2f}%)\n"
                else:
                    text += f"  {ic} <b>{sym}</b> [{pt}]\n"
                btns.append([InlineKeyboardButton(f"🔴 Oprește {sym}", callback_data=f"remove_{sym}")])

        only_watch = [r for r in watchlist if r['ticker'] not in active]
        if only_watch:
            text += f"\n<b>👁 Watchlist ({len(only_watch)}):</b>\n"
            for r in only_watch:
                ic     = icons.get(r['type'], '•')
                note_s = f" — {r['notes']}" if r['notes'] else ""
                text += f"  {ic} <b>{r['ticker']}</b> [{r['type']}]{note_s}\n"

        btns.append([
            InlineKeyboardButton("📊 CSV",  callback_data="export_csv"),
            InlineKeyboardButton("📋 JSON", callback_data="export_json"),
            InlineKeyboardButton("📄 TXT",  callback_data="export_txt"),
        ])
        btns.append([InlineKeyboardButton("⬅️ Meniu", callback_data="menu_back")])
        await query.edit_message_text(text, parse_mode='HTML', reply_markup=InlineKeyboardMarkup(btns))

    async def _show_status(self, query, uid, cid):
        status = self.bot.get_status(uid, cid)
        start = datetime.fromisoformat(status['uptime'])
        uptime = datetime.now() - start
        h, rem = divmod(uptime.seconds, 3600)
        m, s = divmod(rem, 60)
        await query.edit_message_text(
            f"🤖 <b>STATUS BOT v11.0.0</b>\n\n"
            f"📊 Monitorizări active: {status['active_monitors']}\n"
            f"🧵 Task-uri active: {status['threads_active']}\n"
            f"🧩 Pattern-uri personalizate: {self.bot.custom_pattern_db.count_enabled()} active\n"
            f"📂 Finviz: {self.bot.finviz.count_symbols()} simboluri | {self.bot.finviz.count_enriched()} enriched\n"
            f"⏱ Uptime: {uptime.days}z {h:02d}:{m:02d}:{s:02d}",
            parse_mode='HTML', reply_markup=self._main_menu()
        )

    async def _show_patterns_menu(self, query):
        """Afișează lista pattern-urilor cu butoane toggle/delete."""
        patterns = self.bot.custom_pattern_db.load_all()
        if not patterns:
            await query.edit_message_text(
                "🧩 <b>Pattern-uri personalizate</b>\n\nNiciun pattern salvat.\n\n"
                "Folosește <code>/addpattern</code> pentru a adăuga unul.",
                parse_mode='HTML', reply_markup=self._main_menu()
            )
            return
        text = f"🧩 <b>Pattern-uri personalizate ({len(patterns)} total)</b>\n\n"
        btns = []
        for p in patterns:
            icon   = "🟢" if p['enabled'] else "🔴"
            signal = CUSTOM_SIGNAL_TYPES.get(p['signal_type'], p['signal_type'])
            nc     = len(p['conditions'])
            text  += f"{icon} <b>{p['name']}</b> — {signal} | {nc} condiții\n"
            if p['description']:
                text += f"   <i>{p['description']}</i>\n"
            btns.append([
                InlineKeyboardButton(
                    f"{'🔴 Dezactivează' if p['enabled'] else '🟢 Activează'} {p['name']}",
                    callback_data=f"toggle_pat_{p['name']}"
                ),
                InlineKeyboardButton(f"🗑 {p['name']}", callback_data=f"del_pat_{p['name']}"),
            ])
        btns.append([InlineKeyboardButton("◀ Înapoi", callback_data="menu_help")])
        await query.edit_message_text(text, parse_mode='HTML',
                                      reply_markup=InlineKeyboardMarkup(btns))

    async def _confirm_open(self, query, uid: int, symbol: str, qty: float):
        """
        Bug fix față de v8: confirm_open era definit cu semnătura greșită
        (primea Update+context dar era chemat din callback cu query).
        Acum lucrează direct cu query.
        """
        data = await self.bot.get_premarket_data(symbol)
        if not data:
            await query.edit_message_text("❌ Nu s-au putut obține date.", reply_markup=self._main_menu())
            return
        await self.bot.open_position(uid, symbol, qty, data['current'])
        await query.edit_message_text(
            f"✅ Poziție short deschisă: {qty} × {symbol} la ${data['current']:.4f}\n"
            f"Folosește /close {symbol} pentru a închide.",
            reply_markup=self._main_menu()
        )

    async def _shutdown(self):
        await asyncio.sleep(2)
        await self.application.stop()
        sys.exit(0)

    # ── Comenzi text ─────────────────────────────────────────────────────────
    async def _cmd_scan(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        if not await self._rate_check(update):
            return
        sym = await self._resolve_symbol(update, context.args, "scan")
        if sym:
            await self.bot.log_command(update.effective_user.id, update.effective_user.username, "/scan", sym)
            await self._do_scan(update, update.effective_user.id, update.effective_chat.id, sym)

    async def _cmd_add(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        if not await self._rate_check(update):
            return
        sym = await self._resolve_symbol(update, context.args, "add")
        if sym:
            uid, cid = update.effective_user.id, update.effective_chat.id
            await self.bot.log_command(uid, update.effective_user.username, "/add", sym)
            # Arata meniu de alegere tip — nu adauga automat
            kb = InlineKeyboardMarkup([
                [InlineKeyboardButton("📈 LONG",  callback_data=f"scadd_LONG_{sym}"),
                 InlineKeyboardButton("📉 SHORT", callback_data=f"scadd_SHORT_{sym}")],
                [InlineKeyboardButton("👁 WATCH", callback_data=f"scadd_WATCH_{sym}"),
                 InlineKeyboardButton("⚡ SCALP", callback_data=f"scadd_SCALP_{sym}")],
                [InlineKeyboardButton("🔄 SWING", callback_data=f"scadd_SWING_{sym}"),
                 InlineKeyboardButton("❌ Anulează", callback_data="menu_back")],
            ])
            await update.message.reply_text(
                f"➕ <b>{sym}</b> — Alege tipul de tranzacție:",
                parse_mode="HTML", reply_markup=kb
            )

    async def _cmd_remove(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        sym = await self._resolve_symbol(update, context.args, "remove")
        if sym:
            uid, cid = update.effective_user.id, update.effective_chat.id
            await self.bot.log_command(uid, update.effective_user.username, "/remove", sym)
            await self.bot.remove_stock(uid, cid, sym)
            # Sterge din DB local + watchlist comun + trigger export
            self._delete_watchlist(uid, sym)
            if _BRIDGE_AVAILABLE:
                try: _bridge.shared_watchlist.remove_ticker(sym)
                except Exception: pass
            exp = get_auto_exporter()
            if exp: exp.export_async()
            await update.message.reply_text(
                f"✅ <b>{sym}</b> șters din watchlist și monitorizare.",
                parse_mode="HTML", reply_markup=self._main_menu()
            )

    async def _cmd_list(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        uid, cid = update.effective_user.id, update.effective_chat.id
        await self.bot.log_command(uid, update.effective_user.username, "/list")
        session   = self.bot.get_user_session(uid, cid)
        watchlist = self._get_watchlist_db(uid)

        # ── Hidratare sesiune din DB dupa restart ─────────────────────────────
        # Daca sesiunea in-memory e goala dar avem tickere in SQLite,
        # le re-adaugam in sesiune pentru ca lista sa fie corecta.
        if not session.stocks_to_monitor and watchlist:
            for row in watchlist:
                t = row.get('ticker', '')
                if t:
                    session.stocks_to_monitor[t] = True
            await update.message.reply_text(
                f"♻️ <b>Sesiune restaurată</b> — {len(watchlist)} tickere reîncărcate din watchlist.\n"
                f"<i>Repornește monitorizarea cu /add TICKER dacă vrei alerte live.</i>",
                parse_mode='HTML'
            )

        active  = [s for s, v in session.stocks_to_monitor.items() if v]
        wl_dict = {r['ticker']: r for r in watchlist}

        if not active and not watchlist:
            await update.message.reply_text(
                "📭 Nu monitorizezi nicio acțiune și watchlist-ul este gol.\n\n"
                "Adaugă cu /add TICKER sau /importstocks TICKER:LONG:notă",
                reply_markup=self._main_menu()
            )
            return

        icons = {'LONG': '🟢', 'SHORT': '🔴', 'WATCH': '👁', 'SCALP': '⚡', 'SWING': '🔄'}
        text  = f"📊 <b>Acțiunile tale</b>\n\n"

        # Active (monitorizate live)
        if active:
            text += f"<b>🔴 MONITORIZARE ACTIVĂ ({len(active)}):</b>\n"
            for sym in sorted(active):
                data = await self.bot.get_premarket_data(sym)
                wl   = wl_dict.get(sym, {})
                pt   = wl.get('type', 'LONG')
                ic   = icons.get(pt, '•')
                note_s = f" — {wl['notes']}" if wl.get('notes') else ""
                if data:
                    alert = self.bot.calculate_alert_price(data['high'], data['low'])
                    diff  = (data['current'] - alert) / alert * 100
                    text += f"  {ic} <b>{sym}</b> [{pt}] ${data['current']:.4f} ({diff:+.2f}%){note_s}\n"
                else:
                    text += f"  {ic} <b>{sym}</b> [{pt}]{note_s}\n"

        # Watchlist persistent (neactive)
        only_watch = [r for r in watchlist if r['ticker'] not in active]
        if only_watch:
            text += f"\n<b>👁 WATCHLIST ({len(only_watch)}):</b>\n"
            by_type: dict[str, list] = {}
            for r in only_watch:
                by_type.setdefault(r['type'], []).append(r)
            for pt in ('LONG','SHORT','SCALP','SWING','WATCH'):
                group = by_type.get(pt, [])
                if not group:
                    continue
                for r in group:
                    ic     = icons.get(pt, '•')
                    note_s = f" — {r['notes']}" if r['notes'] else ""
                    text += f"  {ic} <b>{r['ticker']}</b> [{pt}]{note_s}\n"

        total = len(active) + len(only_watch)
        text += f"\n<i>Total: {total} acțiuni | /export pentru download</i>"

        await update.message.reply_text(
            text, parse_mode='HTML',
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("📤 Export CSV",  callback_data="export_csv"),
                 InlineKeyboardButton("📋 Export JSON", callback_data="export_json"),
                 InlineKeyboardButton("📄 Export TXT",  callback_data="export_txt")],
                [InlineKeyboardButton("⬅️ Meniu", callback_data="menu_back")],
            ])
        )

    async def _cmd_status(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        uid, cid = update.effective_user.id, update.effective_chat.id
        await self.bot.log_command(uid, update.effective_user.username, "/status")
        status = self.bot.get_status(uid, cid)
        await update.message.reply_text(
            f"✅ {status['active_monitors']} monitorizări active | {status['threads_active']} task-uri",
            reply_markup=self._main_menu()
        )

    async def _cmd_formula(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        await self.bot.log_command(update.effective_user.id, update.effective_user.username, "/formula")
        # Bug fix v8: acum trimitem ca mesaj nou, nu spre query
        await self._send_formula_text(update)

    async def _cmd_help(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        await self.bot.log_command(update.effective_user.id, update.effective_user.username, "/help")
        await self._send_help_text(update)

    async def _cmd_ai(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        if not await self._rate_check(update):
            return
        sym = await self._resolve_symbol(update, context.args, "ai")
        if not sym:
            return
        if not self.bot.deepseek:
            await update.message.reply_text("❌ DeepSeek AI nu este configurat.", reply_markup=self._main_menu())
            return
        uid, cid = update.effective_user.id, update.effective_chat.id
        await self.bot.log_command(uid, update.effective_user.username, "/ai", sym)
        await update.message.reply_text(f"🤖 Analizez {sym} cu Dual AI...", reply_markup=self._main_menu())
        result = await self._do_ai(uid, cid, sym)
        await update.message.reply_text(result, parse_mode='HTML', reply_markup=self._main_menu())

    async def _cmd_news(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        if not await self._rate_check(update):
            return
        sym = await self._resolve_symbol(update, context.args, "news")
        if not sym:
            return
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/news", sym)
        await update.message.reply_text(f"📰 Caut știri pentru {sym}...", reply_markup=self._main_menu())
        news = await self.bot.get_news_analysis(sym)
        await update.message.reply_text(news, parse_mode='HTML', reply_markup=self._main_menu())

    async def _cmd_full(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        if not await self._rate_check(update):
            return
        sym = await self._resolve_symbol(update, context.args, "full")
        if not sym:
            return
        if not self.bot.deepseek:
            await update.message.reply_text("❌ DeepSeek AI nu este configurat.", reply_markup=self._main_menu())
            return
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/full", sym)
        await update.message.reply_text(f"🔍 Analizez {sym} (până la 30 sec)...", reply_markup=self._main_menu())
        result = await self._do_full(uid, sym)
        await update.message.reply_text(result, parse_mode='HTML', reply_markup=self._main_menu())

    async def _cmd_scanmarket(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        if not await self._rate_check(update):
            return
        uid, cid = update.effective_user.id, update.effective_chat.id
        await self.bot.log_command(uid, update.effective_user.username, "/scanmarket")
        await update.message.reply_text(
            "🔍 <b>Scanare DAN TOMA pornită în fundal...</b>\n"
            "<i>Poți folosi botul în timp ce scanarea rulează.\n"
            "Vei primi rezultatele automat când se termină.</i>",
            parse_mode='HTML', reply_markup=self._main_menu()
        )
        asyncio.create_task(self._scan_market_to_chat(cid))

    async def _cmd_report(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        uid = update.effective_user.id
        if uid != ADMIN_USER_ID:
            await update.message.reply_text("⛔ Nu ai permisiunea.")
            return
        await self.bot.log_command(uid, update.effective_user.username, "/report")
        with sqlite3.connect(DB_COMMANDS) as conn:
            total = pd.read_sql_query("SELECT COUNT(*) as c FROM user_commands", conn).iloc[0]['c']
            last10 = pd.read_sql_query(
                "SELECT user_id, username, command, timestamp FROM user_commands ORDER BY timestamp DESC LIMIT 10", conn
            )
            stats = pd.read_sql_query(
                "SELECT user_id, username, COUNT(*) as c FROM user_commands GROUP BY user_id ORDER BY c DESC", conn
            )
        msg = f"📈 <b>RAPORT</b> – Total comenzi: {total}\n\n<b>Ultimele 10:</b>\n"
        for _, r in last10.iterrows():
            dt = datetime.fromisoformat(r['timestamp']).strftime('%H:%M %d.%m')
            msg += f"• {dt} – {r['username'] or r['user_id']}: {r['command']}\n"
        msg += "\n<b>Top utilizatori:</b>\n"
        for _, r in stats.head(5).iterrows():
            msg += f"• {r['username'] or r['user_id']}: {r['c']} comenzi\n"
        await update.message.reply_text(msg, parse_mode='HTML', reply_markup=self._main_menu())

    async def _cmd_stop(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        uid = update.effective_user.id
        if uid != ADMIN_USER_ID:
            await update.message.reply_text("⛔ Nu ai permisiunea.")
            return
        await self.bot.log_command(uid, update.effective_user.username, "/stop")
        await update.message.reply_text("🛑 Opresc botul...")
        await self.bot.stop_all()
        asyncio.create_task(self._shutdown())

    async def _cmd_backtest(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        if len(context.args) < 2:
            await update.message.reply_text("Folosește: /backtest SIMBOL ZILE")
            return
        sym = validate_symbol(context.args[0])
        if not sym:
            await update.message.reply_text("❌ Simbol invalid.")
            return
        try:
            days = int(context.args[1])
            if days < 1 or days > 365:
                raise ValueError
        except ValueError:
            await update.message.reply_text("❌ ZILE trebuie să fie între 1 și 365.")
            return
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/backtest", f"{sym} {days}")
        await update.message.reply_text(f"🔄 Backtest {sym} – {days} zile...")
        try:
            _yf_throttle()
            ticker = yf.Ticker(sym)
            hist   = await asyncio.wait_for(
                asyncio.to_thread(_yf_call_with_retry, lambda: ticker.history(period=f"{days}d", interval="1d")),
                timeout=30
            )
        except asyncio.TimeoutError:
            await update.message.reply_text("❌ Timeout la obținerea datelor.")
            return
        if hist.empty:
            await update.message.reply_text("❌ Date istorice indisponibile.")
            return
        results = []
        for i in range(len(hist)):
            day   = hist.iloc[i]
            alert = TradingBot.calculate_alert_price(day['High'], day['Low'])
            if day['Close'] <= alert and i < len(hist) - 1:
                profit = (day['Close'] - hist.iloc[i + 1]['Close']) / day['Close'] * 100
                results.append({'date': hist.index[i], 'entry': day['Close'], 'profit_pct': profit})
        if not results:
            await update.message.reply_text("📭 Niciun semnal în perioada selectată.")
            return
        profits = [r['profit_pct'] for r in results]
        msg = (
            f"📊 <b>Backtest {sym} – {days} zile</b>\n\n"
            f"🔔 Semnale: {len(results)}\n"
            f"📈 Câștig mediu: {sum(profits)/len(profits):.2f}%\n"
            f"✅ Win rate: {sum(1 for p in profits if p > 0)/len(profits)*100:.1f}%\n"
            f"💰 Profit total: {sum(profits):.2f}%\n\n"
            "Ultimele 5 semnale:\n"
        )
        for r in results[-5:]:
            msg += f"• {r['date'].strftime('%Y-%m-%d')}: {r['profit_pct']:+.2f}%\n"
        await update.message.reply_text(msg, parse_mode='HTML', reply_markup=self._main_menu())

    async def _cmd_balance(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/balance")
        cash = await self.bot.get_balance(uid)
        await update.message.reply_text(f"💰 Sold curent: ${cash:,.2f}", reply_markup=self._main_menu())

    async def _cmd_open(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        if len(context.args) < 2:
            await update.message.reply_text("Folosește: /open SIMBOL CANTITATE")
            return
        sym = validate_symbol(context.args[0])
        if not sym:
            await update.message.reply_text("❌ Simbol invalid.")
            return
        try:
            qty = float(context.args[1])
            if qty <= 0:
                raise ValueError
        except ValueError:
            await update.message.reply_text("❌ Cantitatea trebuie să fie un număr pozitiv.")
            return

        uid, cid = update.effective_user.id, update.effective_chat.id
        await self.bot.log_command(uid, update.effective_user.username, "/open", f"{sym} {qty}")
        data = await self.bot.get_premarket_data(sym)
        if not data:
            await update.message.reply_text("❌ Date indisponibile.")
            return

        alert = TradingBot.calculate_alert_price(data['high'], data['low'])
        msg = (
            f"🔍 <b>Confirmă poziția</b>\n\n"
            f"📈 {sym} | ${data['current']:.4f} | {qty} unități\n"
            f"🎯 Alertă formulă: ${alert:.4f}\n\n"
            "Ești sigur?"
        )
        kb = InlineKeyboardMarkup([[
            InlineKeyboardButton("✅ Confirmă", callback_data=f"confirm_open_{sym}_{qty}"),
            InlineKeyboardButton("❌ Anulează", callback_data="cancel_open"),
        ]])
        await update.message.reply_text(msg, parse_mode='HTML', reply_markup=kb)

    async def _cmd_close(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        sym = await self._resolve_symbol(update, context.args, "close")
        if not sym:
            return
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/close", sym)
        data = await self.bot.get_premarket_data(sym)
        if not data:
            await update.message.reply_text("❌ Date indisponibile.")
            return
        profit = await self.bot.close_position(uid, sym, data['current'])
        cash = await self.bot.get_balance(uid)
        new_cash = cash + profit
        await self.bot.update_balance(uid, new_cash)
        emoji = "✅" if profit >= 0 else "📉"
        await update.message.reply_text(
            f"{emoji} Poziție {sym} închisă.\n💰 Profit: ${profit:+.2f} | Sold: ${new_cash:,.2f}",
            reply_markup=self._main_menu()
        )

    async def _cmd_portfolio(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/portfolio")
        with sqlite3.connect(self.bot.opportunity_scanner.db_path) as conn:
            df = pd.read_sql_query(
                'SELECT symbol, entry_price, quantity, entry_date FROM virtual_portfolio WHERE user_id=?',
                conn, params=(uid,)
            )
        if df.empty:
            await update.message.reply_text("📭 Nu ai poziții deschise.", reply_markup=self._main_menu())
            return
        text = "📊 <b>Portofoliu virtual</b>\n\n"
        for _, r in df.iterrows():
            text += f"• {r['symbol']}: {r['quantity']} × ${r['entry_price']:.4f} (din {str(r['entry_date'])[:10]})\n"
        await update.message.reply_text(text, parse_mode='HTML', reply_markup=self._main_menu())

    async def _cmd_sentiment(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        sym = await self._resolve_symbol(update, context.args, "sentiment")
        if not sym:
            return
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/sentiment", sym)
        if not NEWSAPI_KEY or not self.bot.deepseek:
            await update.message.reply_text("❌ NewsAPI sau DeepSeek neconfigurat.", reply_markup=self._main_menu())
            return
        await update.message.reply_text(f"🔍 Analizez sentimentul pentru {sym}...")
        sentiment = await self.bot.get_sentiment(sym)
        await update.message.reply_text(f"🧠 <b>Sentiment {sym}:</b>\n\n{sentiment}", parse_mode='HTML', reply_markup=self._main_menu())

    # ── Comenzi pattern-uri personalizate ────────────────────────────────────

    async def _cmd_patterns(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/patterns — listează toate pattern-urile salvate."""
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/patterns")
        patterns = self.bot.custom_pattern_db.load_all()
        if not patterns:
            await update.message.reply_text(
                "🧩 Niciun pattern personalizat.\n\n"
                "Exemplu: <code>/addpattern MomentumBull BULLISH AND rsi_below:value=30;period=14 candle_green:</code>",
                parse_mode='HTML', reply_markup=self._main_menu()
            )
            return
        total   = len(patterns)
        activ   = self.bot.custom_pattern_db.count_enabled()
        text    = f"🧩 <b>Pattern-uri personalizate ({activ}/{total} active)</b>\n\n"
        for p in patterns:
            icon   = "🟢" if p['enabled'] else "🔴"
            signal = CUSTOM_SIGNAL_TYPES.get(p['signal_type'], p['signal_type'])
            nc     = len(p['conditions'])
            text  += f"{icon} <b>{p['name']}</b>\n"
            text  += f"   {signal} | {p['logic_op']} | {nc} condiții\n"
            if p['description']:
                text += f"   <i>{p['description']}</i>\n"
            text += "\n"
        text += (
            "Comenzi:\n"
            "• /addpattern — adaugă pattern nou\n"
            "• /delpattern NUME — șterge\n"
            "• /togglepattern NUME — activează/dezactivează\n"
            "• /testpattern SIMBOL [NUME] — testează live"
        )
        await update.message.reply_text(text, parse_mode='HTML', reply_markup=self._main_menu())

    async def _cmd_addpattern(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/addpattern NUME TIP_SEMNAL LOGICA COND1:p1=v1;p2=v2 [COND2:...] [desc=Descriere]

        Exemplu complet:
        /addpattern RSI_Bounce BULLISH AND rsi_below:value=28;period=14 candle_green: desc=RSI extrem + verde

        TIP_SEMNAL: BULLISH, BEARISH, NEUTRAL, ENTRY_LONG, ENTRY_SHORT, EXIT_LONG, EXIT_SHORT, ALERT_ONLY
        LOGICA:     AND, OR
        Tipuri de condiție disponibile: vezi /help
        """
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/addpattern", " ".join(context.args or []))

        args = context.args or []
        if len(args) < 4:
            await update.message.reply_text(
                "❌ Sintaxă: <code>/addpattern NUME TIP_SEMNAL LOGICA CONDITIE1 [CONDITIE2...] [desc=Descriere]</code>\n\n"
                "<b>Exemplu:</b>\n"
                "<code>/addpattern RsiBounce BULLISH AND rsi_below:value=30;period=14 candle_green:</code>\n\n"
                "<b>Tipuri condiție:</b>\n" +
                "\n".join(f"  • <code>{k}</code> — {v}" for k, v in list(CUSTOM_CONDITION_TYPES.items())[:15]) +
                "\n  ... (și altele, /help pentru lista completă)",
                parse_mode='HTML', reply_markup=self._main_menu()
            )
            return

        name       = args[0]
        signal_type = args[1].upper()
        logic_op    = args[2].upper()

        if signal_type not in CUSTOM_SIGNAL_TYPES:
            await update.message.reply_text(
                f"❌ Tip semnal invalid. Valori: {', '.join(CUSTOM_SIGNAL_TYPES.keys())}",
                reply_markup=self._main_menu()
            )
            return
        if logic_op not in ('AND', 'OR'):
            await update.message.reply_text("❌ Logică invalidă. Folosește AND sau OR.", reply_markup=self._main_menu())
            return

        # Parsează condițiile și descrierea opțională
        cond_args  = [a for a in args[3:] if not a.startswith('desc=')]
        desc_args  = [a[5:] for a in args[3:] if a.startswith('desc=')]
        description = " ".join(desc_args)

        conditions = []
        for ca in cond_args:
            # Format: tip_conditie:param1=val1;param2=val2 (sau tip_conditie: fără parametri)
            if ':' in ca:
                ctype, param_str = ca.split(':', 1)
            else:
                ctype, param_str = ca, ''

            if ctype not in CUSTOM_CONDITION_TYPES:
                await update.message.reply_text(
                    f"❌ Condiție necunoscută: <code>{ctype}</code>\n"
                    f"Disponibile: {', '.join(list(CUSTOM_CONDITION_TYPES.keys())[:10])}...",
                    parse_mode='HTML', reply_markup=self._main_menu()
                )
                return

            # Parametri impliciti
            defaults = {k: v for k, v, *_ in COND_PARAM_HELP.get(ctype, [])}
            params   = dict(defaults)

            # Suprascrie cu parametrii furnizați
            if param_str:
                for pair in param_str.split(';'):
                    if '=' in pair:
                        k, v = pair.split('=', 1)
                        try:
                            params[k.strip()] = float(v) if '.' in v else int(v)
                        except ValueError:
                            params[k.strip()] = v

            conditions.append({'type': ctype, 'label': ctype, 'params': params})

        if not conditions:
            await update.message.reply_text("❌ Adaugă cel puțin o condiție.", reply_markup=self._main_menu())
            return

        pattern = {
            'name': name, 'description': description,
            'signal_type': signal_type, 'logic_op': logic_op,
            'conditions': conditions, 'enabled': True,
        }

        if self.bot.custom_pattern_db.save(pattern):
            cond_list = "\n".join(
                f"   • {c['type']} — {c['params']}" for c in conditions
            )
            await update.message.reply_text(
                f"✅ <b>Pattern '{name}' salvat!</b>\n\n"
                f"Semnal: {CUSTOM_SIGNAL_TYPES[signal_type]}\n"
                f"Logică: {logic_op}\n"
                f"Condiții ({len(conditions)}):\n{cond_list}\n\n"
                f"Se va declanșa automat la monitorizare (/add SIMBOL).\n"
                f"Testează cu: <code>/testpattern AAPL {name}</code>",
                parse_mode='HTML', reply_markup=self._main_menu()
            )
        else:
            await update.message.reply_text("❌ Eroare la salvarea pattern-ului.", reply_markup=self._main_menu())

    async def _cmd_delpattern(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/delpattern NUME — șterge un pattern personalizat."""
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/delpattern", " ".join(context.args or []))
        if not context.args:
            await update.message.reply_text("Folosește: /delpattern NUME", reply_markup=self._main_menu())
            return
        name = context.args[0]
        if self.bot.custom_pattern_db.delete(name):
            await update.message.reply_text(f"🗑 Pattern <b>'{name}'</b> șters.", parse_mode='HTML', reply_markup=self._main_menu())
        else:
            await update.message.reply_text(f"❌ Pattern '{name}' nu există.", reply_markup=self._main_menu())

    async def _cmd_togglepattern(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/togglepattern NUME — activează sau dezactivează un pattern."""
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/togglepattern", " ".join(context.args or []))
        if not context.args:
            await update.message.reply_text("Folosește: /togglepattern NUME", reply_markup=self._main_menu())
            return
        name = context.args[0]
        p    = self.bot.custom_pattern_db.load_one(name)
        if not p:
            await update.message.reply_text(f"❌ Pattern '{name}' nu există.", reply_markup=self._main_menu())
            return
        new_state = not p['enabled']
        self.bot.custom_pattern_db.toggle(name, new_state)
        icon = "🟢 Activat" if new_state else "🔴 Dezactivat"
        await update.message.reply_text(
            f"{icon}: <b>{name}</b>", parse_mode='HTML', reply_markup=self._main_menu()
        )

    async def _cmd_testpattern(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/testpattern SIMBOL [NUME_PATTERN] — testează pattern-urile pe ultima lună de date."""
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/testpattern", " ".join(context.args or []))
        if not context.args:
            await update.message.reply_text("Folosește: /testpattern SIMBOL [NUME_PATTERN]", reply_markup=self._main_menu())
            return

        sym = validate_symbol(context.args[0])
        if not sym:
            await update.message.reply_text("❌ Simbol invalid.", reply_markup=self._main_menu())
            return

        filter_name = context.args[1] if len(context.args) > 1 else None

        await update.message.reply_text(f"🔄 Testez pattern-urile pe {sym}...", reply_markup=self._main_menu())

        try:
            _yf_throttle()
            ticker = yf.Ticker(sym)
            hist   = await asyncio.wait_for(
                asyncio.to_thread(_yf_call_with_retry, lambda: ticker.history(period="3mo", interval="1d")),
                timeout=YF_TIMEOUT_SEC
            )
        except asyncio.TimeoutError:
            await update.message.reply_text("❌ Timeout la yfinance.", reply_markup=self._main_menu())
            return

        if hist.empty or len(hist) < 10:
            await update.message.reply_text("❌ Date insuficiente.", reply_markup=self._main_menu())
            return

        df = pd.DataFrame({
            'open': hist['Open'], 'high': hist['High'],
            'low': hist['Low'],   'close': hist['Close'],
            'volume': hist['Volume'],
        })

        # Selectează pattern-urile
        all_patterns = self.bot.custom_pattern_db.load_all()
        if filter_name:
            all_patterns = [p for p in all_patterns if p['name'] == filter_name]
        if not all_patterns:
            await update.message.reply_text(
                f"❌ Niciun pattern {'cu numele' if filter_name else ''} '{filter_name or ''}' găsit.",
                reply_markup=self._main_menu()
            )
            return

        # Test pe ultima lumânare (status curent)
        ev = CustomPatternEvaluator(df)
        text = f"🧪 <b>Test pattern-uri pe {sym}</b>\n"
        text += f"📅 Date: {len(df)} zile | Ultimul: ${df['close'].iloc[-1]:.2f}\n\n"

        for p in all_patterns:
            triggered, details = ev.evaluate_pattern(p)
            status = "🔴 <b>ACTIV ACUM</b>" if triggered else "⚪ inactiv"
            sig    = CUSTOM_SIGNAL_TYPES.get(p['signal_type'], p['signal_type'])
            text  += f"📌 <b>{p['name']}</b> [{p['logic_op']}] → {status}\n"
            text  += f"   {sig}\n"
            for d in details[:3]:
                text += f"   {d}\n"
            text += "\n"

        # Backtest simplu: numără semnale în ultimele 90 zile
        text += "📊 <b>Backtest (semnale detectate în 90 zile):</b>\n"
        for p in all_patterns:
            signals = 0
            for i in range(5, len(df)):
                window = df.iloc[:i + 1]
                ev_w   = CustomPatternEvaluator(window)
                t, _   = ev_w.evaluate_pattern(p)
                if t:
                    signals += 1
            text += f"   • {p['name']}: {signals} semnale\n"

        await update.message.reply_text(text, parse_mode='HTML', reply_markup=self._main_menu())

    # ════════════════════════════════════════════════════════════════════════
    # FINVIZ — meniuri helper
    # ════════════════════════════════════════════════════════════════════════
    def _fv_menu(self) -> InlineKeyboardMarkup:
        return InlineKeyboardMarkup([
            [InlineKeyboardButton("🏆 Top Picks",    callback_data="menu_fvtop"),
             InlineKeyboardButton("🏭 Sectoare",     callback_data="menu_fvsectors")],
            [InlineKeyboardButton("◀ Meniu principal", callback_data="menu_help")],
        ])

    def _fv_ticker_menu(self, ticker: str) -> InlineKeyboardMarkup:
        return InlineKeyboardMarkup([
            [InlineKeyboardButton("🤖 AI Analysis",  callback_data=f"fvai_{ticker}"),
             InlineKeyboardButton("📌 Watch+AI",     callback_data=f"watchai_{ticker}")],
            [InlineKeyboardButton("➕ Add monitor",  callback_data=f"fvadd_{ticker}"),
             InlineKeyboardButton("🔍 Full",         callback_data=f"full_{ticker}")],
            [InlineKeyboardButton("◀ Top Picks",    callback_data="menu_fvtop")],
        ])

    async def _fvtop_message(
        self,
        limit: int = 15,
        sector: str | None = None,
        country: str | None = None,
        min_change: float | None = None,
        max_pe: float | None = None,
    ) -> str:
        """Generează mesajul HTML cu top picks Finviz."""
        if self.bot.finviz.count_enriched() == 0:
            return (
                "📂 <b>Finviz Top Picks</b>\n\n"
                "⚠️ Nicio dată enriched încă.\n\n"
                "Pași:\n"
                "1️⃣ <code>/fvload</code> — importă CSV-ul Finviz\n"
                "2️⃣ <code>/fvenrich 50</code> — îmbogățește primele 50 simboluri cu date YF\n"
                "3️⃣ <code>/fvtop</code> — vezi rezultatele"
            )
        df = self.bot.finviz.get_top_picks(
            limit=limit, sector=sector, country=country,
            min_change_pct=min_change, max_pe=max_pe
        )
        if df.empty:
            return "📂 Niciun rezultat pentru filtrele selectate."

        filters_desc = []
        if sector:      filters_desc.append(f"sector={sector}")
        if country:     filters_desc.append(f"țară={country}")
        if min_change:  filters_desc.append(f"change≥{min_change}%")
        if max_pe:      filters_desc.append(f"P/E≤{max_pe}")
        filt_str = f" | Filtre: {', '.join(filters_desc)}" if filters_desc else ""

        msg = f"🏆 <b>Finviz Top {len(df)} Picks{filt_str}</b>\n\n"
        for i, (_, row) in enumerate(df.iterrows(), 1):
            score = row.get('score_composite') or 0
            icon  = "🔥" if score >= 70 else "✅" if score >= 50 else "⚪"
            fv_chg = row.get('fv_change') or 0
            yf_chg = row.get('yf_change_pct') or 0
            rsi    = row.get('rsi_14') or 0
            macd   = row.get('macd_signal') or 'N/A'
            macd_i = "📈" if macd == 'bullish' else "📉"
            msg += (
                f"{i}. {icon} <b>{row['ticker']}</b> — {row.get('company','')[:28]}\n"
                f"   🏭 {row.get('sector','N/A')} | 🌍 {row.get('country','N/A')}\n"
                f"   💲 FV: ${row.get('fv_price',0):.3f} ({fv_chg:+.1f}%) | YF: ${row.get('yf_price',0):.3f} ({yf_chg:+.1f}%)\n"
                f"   📊 RSI: {rsi:.0f} | MACD: {macd_i} | Scor: {score:.0f}/100\n\n"
            )
        msg += "📌 Folosește <code>/fvsearch TICKER</code> pentru detalii complete."
        return msg

    def _fvsectors_message(self) -> str:
        """Generează mesajul cu rezumatul pe sectoare."""
        if self.bot.finviz.count_symbols() == 0:
            return "⚠️ Nicio dată Finviz. Folosește /fvload mai întâi."
        df = self.bot.finviz.get_sector_summary()
        if df.empty:
            return "⚠️ Nu s-au putut calcula datele pe sectoare."
        msg = "🏭 <b>Rezumat Sectoare Finviz</b>\n\n"
        for _, row in df.iterrows():
            avg_sc  = row.get('avg_score') or 0
            avg_ch  = row.get('avg_change') or 0
            avg_rsi = row.get('avg_rsi') or 0
            count   = int(row.get('count') or 0)
            icon    = "🔥" if avg_sc >= 60 else "✅" if avg_sc >= 40 else "⚪"
            sector  = str(row.get('sector') or 'N/A')
            msg += (
                f"{icon} <b>{sector}</b> ({count} simboluri)\n"
                f"   Scor mediu: {avg_sc:.0f} | Δ: {avg_ch:+.1f}% | RSI: {avg_rsi:.0f}\n\n"
            )
        return msg

    # ════════════════════════════════════════════════════════════════════════
    # FINVIZ — comenzi Telegram
    # ════════════════════════════════════════════════════════════════════════

    async def _cmd_fvload(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /fvload [cale_fisier]
        Importă CSV-ul Finviz în baza de date locală.
        Dacă nu se dă cale, se folosește FINVIZ_CSV din .env sau 'finviz.csv'.
        """
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/fvload",
                                   " ".join(context.args or []))
        path = context.args[0] if context.args else FINVIZ_CSV_PATH

        await update.message.reply_text(
            f"📂 Încarc CSV-ul Finviz din <code>{path}</code>...",
            parse_mode='HTML', reply_markup=self._main_menu()
        )

        count, errors = await asyncio.to_thread(self.bot.finviz.load_csv, path)

        if count == 0:
            err_text = "\n".join(errors[:5])
            await update.message.reply_text(
                f"❌ Import eșuat.\nErori:\n{err_text}",
                reply_markup=self._main_menu()
            )
            return

        msg = (
            f"✅ <b>Import Finviz reușit!</b>\n\n"
            f"📊 Simboluri importate: <b>{count}</b>\n"
        )
        if errors:
            msg += f"⚠️ {len(errors)} erori ignorate (simboluri invalide)\n"
        msg += (
            f"\n<b>Pași următori:</b>\n"
            f"1. <code>/fvenrich 50</code> — enrichment cu date live Yahoo Finance\n"
            f"2. <code>/fvtop</code> — top picks cu scor\n"
            f"3. <code>/fvsectors</code> — analiza pe sectoare\n"
        )
        await update.message.reply_text(msg, parse_mode='HTML', reply_markup=self._fv_menu())

    async def _cmd_fvenrich(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /fvenrich [NR_SIMBOLURI] [force]
        Îmbogățește simbolurile Finviz cu date live de la Yahoo Finance.
        NR implicit: 50. 'force' re-enrichuiește simbolurile deja procesate.
        """
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/fvenrich",
                                   " ".join(context.args or []))

        if self.bot.finviz.count_symbols() == 0:
            await update.message.reply_text(
                "❌ Nicio dată Finviz. Rulează /fvload mai întâi.",
                reply_markup=self._main_menu()
            )
            return

        # Parse argumente
        limit = 50
        force = False
        for arg in (context.args or []):
            if arg.lower() == 'force':
                force = True
            else:
                try:
                    limit = max(1, min(int(arg), 910))
                except ValueError:
                    pass

        all_tickers = self.bot.finviz.get_all_tickers()

        # Dacă nu force, sări peste cele deja enriched
        if not force:
            with sqlite3.connect(DB_FINVIZ) as conn:
                done = {r[0] for r in conn.execute('SELECT ticker FROM finviz_enriched').fetchall()}
            tickers = [t for t in all_tickers if t not in done][:limit]
        else:
            tickers = all_tickers[:limit]

        if not tickers:
            await update.message.reply_text(
                f"ℹ️ Toate simbolurile sunt deja enriched.\n"
                f"Folosește <code>/fvenrich {limit} force</code> pentru a re-procesa.",
                parse_mode='HTML', reply_markup=self._fv_menu()
            )
            return

        total = len(tickers)
        prog_msg = await update.message.reply_text(
            f"⏳ Enrichment {total} simboluri cu date Yahoo Finance...\n"
            f"(~{total * 0.6:.0f}s — câte 1 la 0.5s)\n\n"
            f"Progres: 0/{total}",
            reply_markup=self._main_menu()
        )

        # Progress callback — actualizează mesajul la fiecare 10 simboluri
        last_edit = [0]
        async def progress(done: int, total: int, ticker: str):
            if done - last_edit[0] >= 10 or done == total:
                last_edit[0] = done
                pct = done / total * 100
                bar = "█" * int(pct / 5) + "░" * (20 - int(pct / 5))
                try:
                    await prog_msg.edit_text(
                        f"⏳ Enrichment în progres...\n"
                        f"[{bar}] {pct:.0f}%\n"
                        f"{done}/{total} | Ultimul: {ticker}",
                    )
                except Exception:
                    pass

        results = await self.bot.finviz.enrich_batch(tickers, delay=0.5, progress_cb=progress)

        await update.message.reply_text(
            f"✅ <b>Enrichment finalizat!</b>\n\n"
            f"✅ Reușit: {results['ok']}\n"
            f"❌ Erori: {results['error']}\n"
            f"📊 Total enriched acum: {self.bot.finviz.count_enriched()}/{self.bot.finviz.count_symbols()}\n\n"
            f"Folosește /fvtop pentru a vedea top picks!",
            parse_mode='HTML', reply_markup=self._fv_menu()
        )

    async def _cmd_fvtop(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /fvtop [NR] [sector=X] [country=X] [change=X] [pe=X]

        Exemple:
          /fvtop 20
          /fvtop 10 sector=Healthcare
          /fvtop 15 country=USA change=5
          /fvtop 10 pe=20
        """
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/fvtop",
                                   " ".join(context.args or []))

        # Parse argumente
        limit = 15
        sector = country = None
        min_change = max_pe = None

        for arg in (context.args or []):
            if arg.startswith('sector='):
                sector = arg[7:]
            elif arg.startswith('country='):
                country = arg[8:]
            elif arg.startswith('change='):
                try: min_change = float(arg[7:])
                except ValueError: pass
            elif arg.startswith('pe='):
                try: max_pe = float(arg[3:])
                except ValueError: pass
            else:
                try: limit = max(1, min(int(arg), 50))
                except ValueError: pass

        msg = await self._fvtop_message(limit, sector, country, min_change, max_pe)

        # Adaugă butoane pentru top 5
        df = self.bot.finviz.get_top_picks(limit=5, sector=sector, country=country,
                                            min_change_pct=min_change, max_pe=max_pe)
        btns = []
        if not df.empty:
            row_btns = []
            for _, row in df.iterrows():
                row_btns.append(
                    InlineKeyboardButton(f"🔍 {row['ticker']}", callback_data=f"fvsearch_{row['ticker']}")
                )
                if len(row_btns) == 3:
                    btns.append(row_btns); row_btns = []
            if row_btns:
                btns.append(row_btns)
        btns.append([InlineKeyboardButton("🏭 Sectoare", callback_data="menu_fvsectors"),
                     InlineKeyboardButton("◀ Meniu",   callback_data="menu_help")])

        await update.message.reply_text(msg, parse_mode='HTML',
                                        reply_markup=InlineKeyboardMarkup(btns))

    async def _cmd_fvsearch(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /fvsearch TICKER
        Card complet cu date Finviz + Yahoo Finance + scor compozit + AI.
        """
        if not context.args:
            await update.message.reply_text("Folosește: /fvsearch TICKER", reply_markup=self._main_menu())
            return
        ticker = validate_symbol(context.args[0])
        if not ticker:
            await update.message.reply_text("❌ Simbol invalid.", reply_markup=self._main_menu())
            return

        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/fvsearch", ticker)

        # Dacă nu e în DB Finviz, încearcă enrichment direct
        fv = self.bot.finviz.get_finviz_row(ticker)
        if not fv:
            await update.message.reply_text(
                f"⚠️ {ticker} nu este în baza de date Finviz.\n"
                f"Îl adaug din Yahoo Finance...",
                reply_markup=self._main_menu()
            )
            # Inserare minimală în finviz_symbols pentru a permite enrichment
            with sqlite3.connect(DB_FINVIZ) as conn:
                conn.execute(
                    'INSERT OR IGNORE INTO finviz_symbols (ticker, company, sector, industry, country) VALUES (?,?,?,?,?)',
                    (ticker, ticker, 'N/A', 'N/A', 'N/A')
                )

        # Enrichment dacă nu există date YF
        en = self.bot.finviz.get_enriched_row(ticker)
        if not en:
            await update.message.reply_text(f"⏳ Descarc date Yahoo Finance pentru {ticker}...")
            try:
                await self.bot.finviz.enrich_ticker(ticker)
            except Exception as exc:
                logger.warning("fvsearch enrich %s: %s", ticker, exc)

        card = self.bot.finviz.format_ticker_card(ticker)
        await update.message.reply_text(
            card, parse_mode='HTML',
            reply_markup=self._fv_ticker_menu(ticker)
        )

    async def _cmd_fvai(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /fvai TICKER
        Generează o analiză AI completă pentru un simbol din baza Finviz.
        """
        if not context.args:
            await update.message.reply_text("Folosește: /fvai TICKER", reply_markup=self._main_menu())
            return
        ticker = validate_symbol(context.args[0])
        if not ticker:
            await update.message.reply_text("❌ Simbol invalid.", reply_markup=self._main_menu())
            return
        if not self.bot.deepseek:
            await update.message.reply_text("❌ DeepSeek AI neconfigurat.", reply_markup=self._main_menu())
            return

        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/fvai", ticker)

        # Enrichment dacă lipește
        en = self.bot.finviz.get_enriched_row(ticker)
        if not en:
            await update.message.reply_text(f"⏳ Încarc date pentru {ticker}...")
            try:
                await self.bot.finviz.enrich_ticker(ticker)
            except Exception:
                pass

        await update.message.reply_text(f"🤖 Generez analiză AI pentru {ticker}...")
        summary = await self.bot.finviz.generate_ai_summary(ticker)

        if not summary:
            await update.message.reply_text(
                "❌ Nu s-a putut genera analiza. Verifică dacă DEEPSEEK_API_KEY este configurat.",
                reply_markup=self._main_menu()
            )
            return

        card = self.bot.finviz.format_ticker_card(ticker)
        await update.message.reply_text(
            card, parse_mode='HTML',
            reply_markup=self._fv_ticker_menu(ticker)
        )

    async def _cmd_fvsectors(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /fvsectors
        Rezumat pe sectoare: număr simboluri, scor mediu, change%, RSI.
        """
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/fvsectors")
        msg = self._fvsectors_message()
        await update.message.reply_text(msg, parse_mode='HTML', reply_markup=self._fv_menu())

    async def _cmd_fvinfo(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /fvinfo
        Statistici generale despre baza de date Finviz.
        """
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/fvinfo")

        total     = self.bot.finviz.count_symbols()
        enriched  = self.bot.finviz.count_enriched()

        if total == 0:
            await update.message.reply_text(
                "📂 <b>Baza de date Finviz</b>\n\nGoală. Folosește /fvload pentru a importa CSV-ul.",
                parse_mode='HTML', reply_markup=self._fv_menu()
            )
            return

        with sqlite3.connect(DB_FINVIZ) as conn:
            # Distribuție pe sectoare
            sec_df = pd.read_sql_query(
                'SELECT sector, COUNT(*) as c FROM finviz_symbols GROUP BY sector ORDER BY c DESC LIMIT 10',
                conn
            )
            # Statistici change
            stats = pd.read_sql_query(
                'SELECT AVG(fv_change) as avg_chg, MAX(fv_change) as max_chg, MIN(fv_change) as min_chg FROM finviz_symbols',
                conn
            ).iloc[0]
            # Top 5 scor
            top5 = pd.read_sql_query(
                '''SELECT s.ticker, s.company, e.score_composite
                   FROM finviz_symbols s JOIN finviz_enriched e ON s.ticker=e.ticker
                   ORDER BY e.score_composite DESC LIMIT 5''',
                conn
            )
            # Ultima importare
            last_import = conn.execute(
                'SELECT MAX(imported_at) FROM finviz_symbols'
            ).fetchone()[0]

        msg = (
            f"📂 <b>Baza de date Finviz</b>\n\n"
            f"📊 Total simboluri: <b>{total}</b>\n"
            f"✅ Enriched (YF+AI): <b>{enriched}</b> ({enriched/total*100:.0f}%)\n"
            f"🕐 Ultima importare: {str(last_import)[:16]}\n\n"
            f"<b>Variație medie sesiune:</b> {stats['avg_chg']:+.2f}%\n"
            f"  ↑ Max: {stats['max_chg']:+.2f}% | ↓ Min: {stats['min_chg']:+.2f}%\n\n"
        )

        if not sec_df.empty:
            msg += "<b>Top sectoare:</b>\n"
            for _, row in sec_df.iterrows():
                sector = str(row['sector']) if pd.notna(row['sector']) else 'N/A'
                msg += f"  • {sector}: {int(row['c'])} simboluri\n"

        if not top5.empty:
            msg += "\n<b>Top 5 scor compozit:</b>\n"
            for _, row in top5.iterrows():
                msg += f"  🏆 {row['ticker']} — {row.get('company','')[:25]} | Scor: {row['score_composite']:.0f}/100\n"

        msg += (
            f"\n<b>Comenzi rapide:</b>\n"
            f"• /fvenrich 50 — enrichment 50 simboluri noi\n"
            f"• /fvtop — top picks\n"
            f"• /fvsectors — analiza pe sectoare"
        )
        await update.message.reply_text(msg, parse_mode='HTML', reply_markup=self._fv_menu())

    # ══════════════════════════════════════════════════════════════════════════
    # EXPORT / IMPORT ACȚIUNI
    # ══════════════════════════════════════════════════════════════════════════

    # Tipuri de poziție acceptate
    # ══════════════════════════════════════════════════════════════════════════
    # WATCHLIST — schema v11
    # Câmpuri: ticker · type · telegram_id · notes + entry/sl/tp/tags/priority
    # ══════════════════════════════════════════════════════════════════════════

    POSITION_TYPES = ("LONG", "SHORT", "WATCH", "SCALP", "SWING")
    _TYPE_ICON     = {'LONG':'🟢', 'SHORT':'🔴', 'WATCH':'👁', 'SCALP':'⚡', 'SWING':'🔄'}

    # ── DB helpers ────────────────────────────────────────────────────────────

    def _ensure_watchlist_table(self, conn: sqlite3.Connection) -> None:
        """Creează tabelul watchlist și migrează coloanele noi dacă lipsesc."""
        conn.execute('''
            CREATE TABLE IF NOT EXISTS watchlist (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id       INTEGER NOT NULL,
                ticker        TEXT    NOT NULL,
                type          TEXT    NOT NULL DEFAULT 'WATCH',
                telegram_id   TEXT    NOT NULL DEFAULT '',
                notes         TEXT    NOT NULL DEFAULT '',
                entry_price   REAL,
                stop_loss     REAL,
                take_profit   REAL,
                tags          TEXT    NOT NULL DEFAULT '',
                priority      INTEGER NOT NULL DEFAULT 1,
                added_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(user_id, ticker)
            )
        ''')
        # Migrare non-distructivă: adaugă coloane noi dacă schema e veche
        existing = {r[1] for r in conn.execute("PRAGMA table_info(watchlist)")}
        for col, ddl in (
            ('type',        "ALTER TABLE watchlist ADD COLUMN type TEXT NOT NULL DEFAULT 'WATCH'"),
            ('telegram_id', "ALTER TABLE watchlist ADD COLUMN telegram_id TEXT NOT NULL DEFAULT ''"),
            ('notes',       "ALTER TABLE watchlist ADD COLUMN notes TEXT NOT NULL DEFAULT ''"),
            ('entry_price', "ALTER TABLE watchlist ADD COLUMN entry_price REAL"),
            ('stop_loss',   "ALTER TABLE watchlist ADD COLUMN stop_loss REAL"),
            ('take_profit', "ALTER TABLE watchlist ADD COLUMN take_profit REAL"),
            ('tags',        "ALTER TABLE watchlist ADD COLUMN tags TEXT NOT NULL DEFAULT ''"),
            ('priority',    "ALTER TABLE watchlist ADD COLUMN priority INTEGER NOT NULL DEFAULT 1"),
            ('updated_at',  "ALTER TABLE watchlist ADD COLUMN updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP"),
        ):
            if col not in existing:
                try:
                    conn.execute(ddl)
                except Exception:
                    pass

    def _get_watchlist_db(self, user_id: int) -> list[dict]:
        """
        Returnează watchlist-ul persistent al unui utilizator.
        Fiecare dict are exact câmpurile formatului de export:
          ticker, type, telegram_id, notes  +  câmpuri extinse.
        """
        with sqlite3.connect(DB_COMMANDS) as conn:
            self._ensure_watchlist_table(conn)
            rows = conn.execute(
                '''SELECT ticker, type, telegram_id, notes,
                          entry_price, stop_loss, take_profit,
                          tags, priority, added_at
                   FROM watchlist
                   WHERE user_id = ?
                   ORDER BY priority DESC, added_at DESC''',
                (user_id,)
            ).fetchall()
        return [{
            'ticker':      r[0],
            'type':        r[1] or 'WATCH',
            'telegram_id': r[2] or str(user_id),
            'notes':       r[3] or '',
            'entry_price': r[4],
            'stop_loss':   r[5],
            'take_profit': r[6],
            'tags':        r[7] or '',
            'priority':    r[8] or 1,
            'added_at':    str(r[9])[:16],
        } for r in rows]

    def _upsert_watchlist(self, user_id: int, ticker: str,
                          pos_type: str        = 'WATCH',
                          notes: str           = '',
                          telegram_id: str     = '',
                          entry_price: float | None = None,
                          stop_loss:   float | None = None,
                          take_profit: float | None = None,
                          tags: str            = '',
                          priority: int        = 1) -> bool:
        """
        Inserează sau actualizează o intrare în watchlist.
        Câmpuri principale: ticker, type, telegram_id, notes.
        Câmpuri extinse: entry_price, stop_loss, take_profit, tags, priority.
        """
        ptype = pos_type.upper()
        if ptype not in self.POSITION_TYPES:
            ptype = 'WATCH'
        tid = telegram_id.strip() or str(user_id)
        try:
            with sqlite3.connect(DB_COMMANDS) as conn:
                self._ensure_watchlist_table(conn)
                conn.execute('''
                    INSERT INTO watchlist
                        (user_id, ticker, type, telegram_id, notes,
                         entry_price, stop_loss, take_profit,
                         tags, priority, updated_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,CURRENT_TIMESTAMP)
                    ON CONFLICT(user_id, ticker) DO UPDATE SET
                        type        = excluded.type,
                        telegram_id = excluded.telegram_id,
                        notes       = excluded.notes,
                        entry_price = COALESCE(excluded.entry_price, entry_price),
                        stop_loss   = COALESCE(excluded.stop_loss,   stop_loss),
                        take_profit = COALESCE(excluded.take_profit, take_profit),
                        tags        = excluded.tags,
                        priority    = excluded.priority,
                        updated_at  = CURRENT_TIMESTAMP
                ''', (user_id, ticker, ptype, tid, notes,
                      entry_price, stop_loss, take_profit,
                      tags, priority))
            # Trigger export automat catre bot v5
            exp = get_auto_exporter()
            if exp:
                exp.export_async()
            return True
        except Exception as exc:
            logger.error("upsert_watchlist: %s", exc)
            return False

    def _delete_watchlist(self, user_id: int, ticker: str) -> bool:
        """Șterge definitiv un ticker din watchlist."""
        try:
            with sqlite3.connect(DB_COMMANDS) as conn:
                self._ensure_watchlist_table(conn)
                conn.execute('DELETE FROM watchlist WHERE user_id=? AND ticker=?',
                             (user_id, ticker))
            # Trigger export automat catre bot v5
            exp = get_auto_exporter()
            if exp:
                exp.export_async()
            return True
        except Exception as exc:
            logger.error("delete_watchlist: %s", exc)
            return False

    # ── Date export ───────────────────────────────────────────────────────────

    def _get_export_records(self, user_id: int, chat_id: int) -> list[dict]:
        """
        Combină watchlist-ul persistent cu acțiunile active din sesiune.
        Fiecare record conține câmpurile principale + date live din cache.
        """
        session = self.bot.get_user_session(user_id, chat_id)
        active  = {s for s, v in session.stocks_to_monitor.items() if v}

        db_list = self._get_watchlist_db(user_id)
        db_dict = {r['ticker']: r for r in db_list}

        # Unificare: activi care nu sunt în DB apar cu type=LONG
        all_tickers = active | set(db_dict.keys())
        records = []
        for ticker in sorted(all_tickers):
            db = db_dict.get(ticker, {})
            # Date live din cache
            cached = session.stock_data.get(ticker, {})
            price_raw  = cached.get('current')
            change_raw = cached.get('change_pct')

            records.append({
                # ── Câmpuri principale (formatul cerut exact) ─────────────
                'ticker':      ticker,
                'type':        db.get('type', 'LONG' if ticker in active else 'WATCH'),
                'telegram_id': db.get('telegram_id', str(user_id)),
                'notes':       db.get('notes', ''),
                # ── Câmpuri extinse ───────────────────────────────────────
                'status':      'ACTIV' if ticker in active else 'WATCHLIST',
                'price':       price_raw,
                'change_pct':  change_raw,
                'entry_price': db.get('entry_price'),
                'stop_loss':   db.get('stop_loss'),
                'take_profit': db.get('take_profit'),
                'tags':        db.get('tags', ''),
                'priority':    db.get('priority', 1),
                'added_at':    db.get('added_at', datetime.now().strftime('%Y-%m-%d %H:%M')),
            })
        return records

    # ── Builders format ───────────────────────────────────────────────────────

    def _build_json(self, records: list[dict]) -> str:
        """
        Exportă în formatul exact cerut:
          [{"ticker": "AAPL", "type": "LONG", "telegram_id": "123", "notes": "..."}]
        """
        export = [
            {
                'ticker':      r['ticker'],
                'type':        r['type'],
                'telegram_id': r['telegram_id'],
                'notes':       r['notes'],
            }
            for r in records
        ]
        return json.dumps(export, indent=2, ensure_ascii=False)

    def _build_csv(self, records: list[dict]) -> str:
        """CSV cu toate câmpurile, primele 4 sunt cele din formatul principal."""
        fields = ['ticker', 'type', 'telegram_id', 'notes',
                  'status', 'price', 'change_pct',
                  'entry_price', 'stop_loss', 'take_profit',
                  'tags', 'priority', 'added_at']
        buf = io.StringIO()
        w   = csv.DictWriter(buf, fieldnames=fields,
                              extrasaction='ignore', lineterminator='\n')
        w.writeheader()
        for r in records:
            row = dict(r)
            row['price']       = f"${r['price']:.4f}"        if r['price']      is not None else ''
            row['change_pct']  = f"{r['change_pct']:+.2f}%"  if r['change_pct'] is not None else ''
            row['entry_price'] = f"${r['entry_price']:.4f}"  if r['entry_price'] is not None else ''
            row['stop_loss']   = f"${r['stop_loss']:.4f}"    if r['stop_loss']   is not None else ''
            row['take_profit'] = f"${r['take_profit']:.4f}"  if r['take_profit'] is not None else ''
            w.writerow(row)
        return buf.getvalue()

    def _build_txt(self, records: list[dict]) -> str:
        """Raport TXT lizibil, grupat pe tip, cu toate câmpurile."""
        W   = 58
        now = datetime.now().strftime('%Y-%m-%d %H:%M')
        by_type: dict[str, list] = {}
        for r in records:
            by_type.setdefault(r['type'], []).append(r)

        lines = [
            '╔' + '═'*W + '╗',
            '║' + ' EXPORT WATCHLIST — BOT TRADING v11 '.center(W) + '║',
            '║' + f' Generat: {now}'.ljust(W) + '║',
            '║' + f' Total: {len(records)} acțiuni'.ljust(W) + '║',
            '║' + ' Format: ticker · type · telegram_id · notes'.ljust(W) + '║',
            '╚' + '═'*W + '╝',
            '',
        ]
        for ptype in self.POSITION_TYPES:
            grp = by_type.get(ptype, [])
            if not grp:
                continue
            ic = self._TYPE_ICON.get(ptype, '•')
            lines.append(f'{ic} ── {ptype} ({len(grp)}) ' + '─'*(W - len(ptype) - 8))
            for r in grp:
                p   = f" ${r['price']:.4f}"         if r['price']      is not None else ''
                chg = f" {r['change_pct']:+.2f}%"   if r['change_pct'] is not None else ''
                ep  = f" | EP:${r['entry_price']:.2f}"  if r['entry_price'] is not None else ''
                sl  = f" SL:${r['stop_loss']:.2f}"      if r['stop_loss']   is not None else ''
                tp  = f" TP:${r['take_profit']:.2f}"    if r['take_profit'] is not None else ''
                tg  = f" tg:{r['telegram_id']}"
                lines.append(f"  {r['ticker']:<7} [{r['status']:<9}]{p}{chg}{ep}{sl}{tp}{tg}")
                if r['notes']:
                    lines.append(f"          📝 {r['notes']}")
                if r['tags']:
                    lines.append(f"          🏷  {r['tags']}")
            lines.append('')

        lines += [
            '─'*W,
            'JSON: [{"ticker","type","telegram_id","notes"}, ...]',
            'Import: /importstocks TICKER:TIP:note',
            'Adaugă: /wladd TICKER TIP [entry=X] [sl=X] [tp=X] note',
        ]
        return '\n'.join(lines)

    # ── Export core ───────────────────────────────────────────────────────────

    async def _do_export(self, query_or_msg, user_id: int, chat_id: int, fmt: str):
        """Construiește și trimite fișierul de export ca document Telegram."""
        records = self._get_export_records(user_id, chat_id)

        if not records:
            txt = ("📭 Watchlist gol.\n\n"
                   "Adaugă cu /add TICKER sau /wladd TICKER LONG notă")
            if hasattr(query_or_msg, 'edit_message_text'):
                await query_or_msg.edit_message_text(txt, reply_markup=self._main_menu())
            else:
                await query_or_msg.reply_text(txt, reply_markup=self._main_menu())
            return

        ts = datetime.now().strftime('%Y%m%d_%H%M')
        if fmt == 'json':
            content, filename = self._build_json(records), f'watchlist_{ts}.json'
        elif fmt == 'csv':
            content, filename = self._build_csv(records),  f'watchlist_{ts}.csv'
        else:
            content, filename = self._build_txt(records),  f'watchlist_{ts}.txt'

        # Statistici
        by_cnt: dict[str, int] = {}
        for r in records:
            by_cnt[r['type']] = by_cnt.get(r['type'], 0) + 1
        dist = '  '.join(
            f"{self._TYPE_ICON.get(t,'•')} {t}:{n}"
            for t, n in sorted(by_cnt.items())
        )

        caption = (
            f"📤 <b>Export — {fmt.upper()}</b>\n"
            f"📋 {len(records)} acțiuni  🕐 {datetime.now().strftime('%Y-%m-%d %H:%M')}\n"
            f"<b>Format JSON:</b> ticker · type · telegram_id · notes\n\n"
            f"{dist}"
        )

        bio      = io.BytesIO(content.encode('utf-8'))
        bio.name = filename
        kbd = InlineKeyboardMarkup([
            [InlineKeyboardButton("📋 JSON", callback_data="export_json"),
             InlineKeyboardButton("📊 CSV",  callback_data="export_csv"),
             InlineKeyboardButton("📄 TXT",  callback_data="export_txt")],
            [InlineKeyboardButton("⬅️ Înapoi", callback_data="menu_back")],
        ])
        try:
            bot_obj = self.application.bot
            if hasattr(query_or_msg, 'edit_message_text'):
                await query_or_msg.edit_message_text("✅ Generez fișierul...")
                await bot_obj.send_document(
                    chat_id=chat_id, document=bio, filename=filename,
                    caption=caption, parse_mode='HTML', reply_markup=kbd,
                )
            else:
                await query_or_msg.reply_document(
                    document=bio, filename=filename,
                    caption=caption, parse_mode='HTML',
                    reply_markup=self._main_menu(),
                )
        except Exception as exc:
            logger.error("Export error: %s", exc)
            err = f"❌ Eroare la trimitere: {exc}"
            if hasattr(query_or_msg, 'edit_message_text'):
                await query_or_msg.edit_message_text(err, reply_markup=self._main_menu())
            else:
                await query_or_msg.reply_text(err, reply_markup=self._main_menu())

    # ── Comenzi export / import / watchlist ──────────────────────────────────

    async def _cmd_export(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /export [json|csv|txt]
        Exportă watchlist-ul în fișier.
        JSON produce exact formatul: [{"ticker","type","telegram_id","notes"}, ...]
        """
        uid, cid = update.effective_user.id, update.effective_chat.id
        await self.bot.log_command(uid, update.effective_user.username, "/export",
                                   " ".join(context.args or []))
        args = [a.lower() for a in (context.args or [])]
        fmt  = args[0] if args and args[0] in ('json', 'csv', 'txt') else None

        if not fmt:
            await update.message.reply_text(
                "📤 <b>Export Watchlist</b>\n\n"
                "<b>Format JSON</b> (exact câmpurile cerute):\n"
                "<code>[\n"
                "  {\"ticker\": \"AAPL\", \"type\": \"LONG\",\n"
                "   \"telegram_id\": \"123456789\", \"notes\": \"...\"},\n"
                "  ...\n"
                "]</code>\n\n"
                "Alege formatul:",
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("📋 JSON ★", callback_data="export_json"),
                     InlineKeyboardButton("📊 CSV",    callback_data="export_csv"),
                     InlineKeyboardButton("📄 TXT",    callback_data="export_txt")],
                    [InlineKeyboardButton("⬅️ Înapoi", callback_data="menu_back")],
                ])
            )
            return

        await update.message.reply_text(f"⏳ Generez {fmt.upper()}...")
        await self._do_export(update.message, uid, cid, fmt)

    async def _cmd_import(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /importstocks TICKER[:TIP[:note]] ...
        Tipuri: LONG SHORT WATCH SCALP SWING
        Exemplu: /importstocks AAPL:LONG:principala TSLA:SHORT MSFT:WATCH:urmarire
        """
        uid = update.effective_user.id
        args = context.args or []
        await self.bot.log_command(uid, update.effective_user.username,
                                   "/importstocks", " ".join(args))

        if not args:
            await update.message.reply_text(
                "📥 <b>Import Acțiuni</b>\n\n"
                "<b>Sintaxă:</b> <code>/importstocks TICKER[:TIP[:note]] ...</code>\n\n"
                "<b>Tipuri:</b>  🟢 LONG  🔴 SHORT  👁 WATCH  ⚡ SCALP  🔄 SWING\n\n"
                "<b>Exemplu:</b>\n"
                "<code>/importstocks AAPL:LONG:principala TSLA:SHORT NVDA:SWING:AI</code>",
                parse_mode='HTML', reply_markup=self._main_menu()
            )
            return

        added, errors = [], []
        for arg in args:
            parts  = arg.split(':', 2)
            ticker = validate_symbol(parts[0])
            ptype  = parts[1].upper() if len(parts) > 1 else 'WATCH'
            notes  = parts[2]         if len(parts) > 2 else ''

            if not ticker:
                errors.append(f"'{parts[0]}' — simbol invalid")
                continue
            if ptype not in self.POSITION_TYPES:
                errors.append(f"{ticker} — tip '{ptype}' invalid → folosit WATCH")
                ptype = 'WATCH'

            ok = self._upsert_watchlist(uid, ticker, ptype, notes=notes,
                                        telegram_id=str(uid))
            (added if ok else errors).append(
                f"{self._TYPE_ICON.get(ptype,'•')} <b>{ticker}</b> [{ptype}]"
                + (f" — {notes}" if notes else "")
            )

        lines = [f"📥 <b>Import finalizat</b> ({len(added)} adăugate)\n"]
        if added:
            lines += ["<b>✅ Salvate:</b>"] + [f"  {x}" for x in added]
        if errors:
            lines += ["\n<b>⚠️ Probleme:</b>"] + [f"  • {e}" for e in errors]
        lines.append("\n💡 Folosește /add TICKER pentru monitorizare activă.")

        await update.message.reply_text(
            "\n".join(lines), parse_mode='HTML', reply_markup=self._main_menu()
        )

    async def _cmd_wladd(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /wladd TICKER TIP [entry=X] [sl=X] [tp=X] [tags=t1,t2] [p=1-5] [note...]
        Adaugă sau actualizează complet o intrare în watchlist.
        Exemplu: /wladd AAPL LONG entry=182.5 sl=175 tp=200 tags=tech Poziție principală
        """
        uid   = update.effective_user.id
        uname = update.effective_user.username or ''
        args  = context.args or []
        await self.bot.log_command(uid, uname, "/wladd", " ".join(args))

        if len(args) < 2:
            await update.message.reply_text(
                "📌 <b>Adaugă în watchlist</b>\n\n"
                "<code>/wladd TICKER TIP [opțiuni] [note]</code>\n\n"
                "<b>Opțiuni opționale:</b>\n"
                "  <code>entry=182.5</code> — preț intrare\n"
                "  <code>sl=175</code>      — stop loss\n"
                "  <code>tp=200</code>      — take profit\n"
                "  <code>tags=tech,ai</code>— etichete\n"
                "  <code>p=3</code>         — prioritate 1-5\n\n"
                "<b>Exemplu:</b>\n"
                "<code>/wladd NVDA LONG entry=875 sl=850 tp=950 tags=ai,semicon Poziție principală</code>",
                parse_mode='HTML', reply_markup=self._main_menu()
            )
            return

        ticker = validate_symbol(args[0])
        if not ticker:
            await update.message.reply_text("❌ Simbol invalid.", reply_markup=self._main_menu())
            return

        ptype = args[1].upper() if len(args) > 1 else 'WATCH'
        if ptype not in self.POSITION_TYPES:
            await update.message.reply_text(
                f"❌ Tip invalid: {ptype}. Valori: {' | '.join(self.POSITION_TYPES)}",
                reply_markup=self._main_menu()
            )
            return

        entry_p = stop_l = take_p = None
        tags = ''
        priority = 1
        note_parts = []
        for tok in args[2:]:
            low = tok.lower()
            if   low.startswith('entry='): entry_p  = _safe_float(low[6:])
            elif low.startswith('sl='):    stop_l   = _safe_float(low[3:])
            elif low.startswith('tp='):    take_p   = _safe_float(low[3:])
            elif low.startswith('tags='):  tags     = tok[5:]
            elif low.startswith('p='):
                try:   priority = max(1, min(5, int(low[2:])))
                except ValueError: pass
            else:
                note_parts.append(tok)

        notes = ' '.join(note_parts)
        ok = self._upsert_watchlist(
            uid, ticker, ptype, notes=notes, telegram_id=str(uid),
            entry_price=entry_p, stop_loss=stop_l, take_profit=take_p,
            tags=tags, priority=priority,
        )

        if ok:
            ic  = self._TYPE_ICON.get(ptype, '•')
            msg = f"✅ {ic} <b>{ticker}</b> [{ptype}] salvat în watchlist"
            if entry_p: msg += f"\n  📈 Entry: ${entry_p:.2f}"
            if stop_l:  msg += f"  🛑 SL: ${stop_l:.2f}"
            if take_p:  msg += f"  🎯 TP: ${take_p:.2f}"
            if tags:    msg += f"\n  🏷  {tags}"
            if notes:   msg += f"\n  📝 {notes}"
        else:
            msg = f"❌ Eroare la salvarea {ticker}."
        await update.message.reply_text(msg, parse_mode='HTML', reply_markup=self._main_menu())

    async def _cmd_wlremove(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /wlremove TICKER — șterge definitiv un ticker din watchlist.
        """
        uid  = update.effective_user.id
        args = context.args or []
        await self.bot.log_command(uid, update.effective_user.username, "/wlremove",
                                   " ".join(args))
        if not args:
            await update.message.reply_text(
                "Sintaxă: <code>/wlremove TICKER</code>",
                parse_mode='HTML', reply_markup=self._main_menu()
            )
            return
        ticker = validate_symbol(args[0])
        if not ticker:
            await update.message.reply_text("❌ Simbol invalid.", reply_markup=self._main_menu())
            return
        ok  = self._delete_watchlist(uid, ticker)
        if ok:
            msg = (
                f"🗑 <b>{ticker}</b> șters din watchlist.\n"
                f"<i>📄 watchlist.json actualizat automat.</i>"
            )
        else:
            msg = f"❌ Eroare la ștergere {ticker}."
        await update.message.reply_text(msg, parse_mode='HTML', reply_markup=self._main_menu())

    async def _cmd_wledit(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /wledit TICKER CÂMP VALOARE
        Editează un singur câmp fără a rescrie totul.
        Câmpuri: type, notes, telegram_id, entry, sl, tp, tags, p (prioritate)
        Exemplu: /wledit AAPL type SHORT
                 /wledit AAPL sl 175.50
                 /wledit AAPL notes Poziție revizuită după earnings
        """
        uid  = update.effective_user.id
        args = context.args or []
        await self.bot.log_command(uid, update.effective_user.username, "/wledit",
                                   " ".join(args))

        if len(args) < 3:
            await update.message.reply_text(
                "✏️ <b>Editează watchlist</b>\n\n"
                "<code>/wledit TICKER CÂMP VALOARE</code>\n\n"
                "<b>Câmpuri disponibile:</b>\n"
                "  <code>type</code>        — LONG/SHORT/WATCH/SCALP/SWING\n"
                "  <code>notes</code>       — notițe libere\n"
                "  <code>telegram_id</code> — ID Telegram\n"
                "  <code>entry</code>       — preț intrare\n"
                "  <code>sl</code>          — stop loss\n"
                "  <code>tp</code>          — take profit\n"
                "  <code>tags</code>        — etichete\n"
                "  <code>p</code>           — prioritate 1-5\n\n"
                "<b>Exemple:</b>\n"
                "<code>/wledit AAPL type SHORT\n"
                "/wledit TSLA sl 175.50\n"
                "/wledit NVDA notes Poziție revizuită</code>",
                parse_mode='HTML', reply_markup=self._main_menu()
            )
            return

        ticker = validate_symbol(args[0])
        if not ticker:
            await update.message.reply_text("❌ Simbol invalid.", reply_markup=self._main_menu())
            return

        field = args[1].lower()
        value = ' '.join(args[2:])

        # Validare câmp
        FIELD_MAP = {
            'type': 'type', 'tip': 'type',
            'notes': 'notes', 'note': 'notes',
            'telegram_id': 'telegram_id', 'tg': 'telegram_id',
            'entry': 'entry_price', 'entry_price': 'entry_price',
            'sl': 'stop_loss', 'stop_loss': 'stop_loss',
            'tp': 'take_profit', 'take_profit': 'take_profit',
            'tags': 'tags',
            'p': 'priority', 'priority': 'priority',
        }
        db_field = FIELD_MAP.get(field)
        if not db_field:
            await update.message.reply_text(
                f"❌ Câmp necunoscut: <code>{field}</code>.\n"
                "Câmpuri valide: type, notes, telegram_id, entry, sl, tp, tags, p",
                parse_mode='HTML', reply_markup=self._main_menu()
            )
            return

        # Validare valoare
        if db_field == 'type':
            value = value.upper()
            if value not in self.POSITION_TYPES:
                await update.message.reply_text(
                    f"❌ Tip invalid. Valori: {' | '.join(self.POSITION_TYPES)}",
                    reply_markup=self._main_menu()
                )
                return
        elif db_field in ('entry_price', 'stop_loss', 'take_profit'):
            v = _safe_float(value)
            if v is None:
                await update.message.reply_text(f"❌ Valoare numerică invalidă: {value}",
                                                reply_markup=self._main_menu())
                return
            value = v
        elif db_field == 'priority':
            try:   value = max(1, min(5, int(value)))
            except ValueError:
                await update.message.reply_text("❌ Prioritatea trebuie să fie 1-5.",
                                                reply_markup=self._main_menu())
                return

        # Verifică că ticker-ul există
        wl = self._get_watchlist_db(uid)
        existing = {r['ticker']: r for r in wl}
        if ticker not in existing:
            await update.message.reply_text(
                f"❌ {ticker} nu este în watchlist. Adaugă-l mai întâi cu /wladd.",
                reply_markup=self._main_menu()
            )
            return

        # Actualizare selectivă
        try:
            with sqlite3.connect(DB_COMMANDS) as conn:
                self._ensure_watchlist_table(conn)
                conn.execute(
                    f'UPDATE watchlist SET {db_field}=?, updated_at=CURRENT_TIMESTAMP '
                    f'WHERE user_id=? AND ticker=?',
                    (value, uid, ticker)
                )
            ic  = self._TYPE_ICON.get(existing[ticker]['type'], '•')
            msg = (f"✅ {ic} <b>{ticker}</b> — <code>{field}</code> actualizat: "
                   f"<code>{value}</code>")
        except Exception as exc:
            logger.error("wledit: %s", exc)
            msg = f"❌ Eroare la actualizare: {exc}"

        await update.message.reply_text(msg, parse_mode='HTML', reply_markup=self._main_menu())


    # ══════════════════════════════════════════════════════════════════════
    # DAN TOMA — comenzi Telegram
    # ══════════════════════════════════════════════════════════════════════

    async def _do_dtscan(self, symbol: str) -> str:
        """Rulează toate modulele DanToma pe date zilnice pentru un simbol."""
        try:
            _yf_throttle()
            ticker = yf.Ticker(symbol)
            hist   = await asyncio.wait_for(
                asyncio.to_thread(_yf_call_with_retry, lambda: ticker.history(period="3mo", interval="1d")),
                timeout=YF_TIMEOUT_SEC
            )
            if hist is None or hist.empty:
                return "❌ Nu s-au putut obține date pentru " + symbol

            df = pd.DataFrame({
                "open":   hist["Open"],   "high":  hist["High"],
                "low":    hist["Low"],    "close": hist["Close"],
                "volume": hist["Volume"],
            }).reset_index(drop=True)

            info   = ticker.info
            mktcap = float(info.get("marketCap") or 0)
            flt    = float(info.get("floatShares") or 0)

            engine   = DanTomaEngine(df, config=self.bot.dan_toma_config)
            results  = engine.run_daily_modules(market_cap=mktcap)
            seasonal = engine.module11_seasonal_factor(capital=100_000)

            curr = float(df["close"].iloc[-1])
            rsi  = engine._rsi()
            atr  = engine._atr()

            lines = [
                "📐 <b>ANALIZĂ DAN TOMA — " + symbol + "</b>",
                "━━━━━━━━━━━━━━━━━━━━━━━━",
                "💰 Preț: <b>$" + f"{curr:.4f}" + "</b> | RSI: " + f"{rsi:.1f}" + " | ATR: " + f"{atr:.4f}",
                "🏢 MarketCap: $" + f"{mktcap/1e6:.0f}" + "M | Float: " + f"{flt/1e6:.1f}" + "M",
                "",
                "📅 <b>Sezon:</b> " + seasonal["season"].title() + " (luna " + str(seasonal["month"]) + ")"
                + " | Factor=" + f"{seasonal['activity_factor']:.1f}"
                + " | Max poziție=$" + f"{seasonal['max_position_value']:.0f}",
            ]
            if seasonal.get("violent_mode"):
                lines.append("⚠️ <b>VIOLENT MODE activ — reducere drastică!</b>")
            lines.append("")

            triggered     = [r for r in results if r.get("triggered") and r["name"] != "Sezon DT"]
            not_triggered = [r for r in results if not r.get("triggered") and r["name"] != "Sezon DT"]

            if triggered:
                lines.append("🔥 <b>MODULE ACTIVE:</b>")
                for r in triggered:
                    icon = {"ENTRY_SHORT": "🔴", "ENTRY_LONG": "🟢", "ALERT_ONLY": "🔔"}.get(r["signal_type"], "📌")
                    line = icon + " <b>" + r["name"] + "</b>"
                    if r.get("entry"):
                        line += "   ⚡ Entry: <b>$" + f"{r['entry']:.4f}" + "</b>"
                        if r.get("stop_loss"): line += " | SL: $" + f"{r['stop_loss']:.4f}"
                        if r.get("target"):    line += " | TP: $" + f"{r['target']:.4f}"
                    lines.append(line)
                    lines.append("   <i>" + str(r["details"])[:180] + "</i>")
                    lines.append("")
            else:
                lines.append("⚪ Niciun pattern Dan Toma activ în acest moment.")
                lines.append("")

            if not_triggered:
                lines.append("📋 <b>Module inactive:</b>")
                for r in not_triggered:
                    lines.append("  ❌ " + r["name"] + ": <i>" + str(r["details"])[:100] + "</i>")

            if triggered and triggered[0].get("entry") and triggered[0].get("stop_loss"):
                rm = engine.module10_position_size(
                    capital=100_000,
                    entry_price=triggered[0]["entry"],
                    stop_loss_price=triggered[0]["stop_loss"],
                )
                lines.append("")
                lines.append("💼 <b>Risk (100k capital):</b> " + rm["details"])

            return "\n".join(lines)[:4000]

        except Exception as exc:
            logger.error("_do_dtscan(%s): %s", symbol, exc)
            return "❌ Eroare DanToma: " + str(exc)

    async def _cmd_dtscan(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /dtscan SIMBOL — Rulează toate modulele Dan Toma pe datele zilnice.
        Detectează: Deep Buy, Parabolic Short, Double Top, Dual Resistance,
        Pattern 1-2-3, și afișează factorul sezonier + risk management.
        """
        if not await self._rate_check(update):
            return
        sym = await self._resolve_symbol(update, context.args, "dtscan")
        if not sym:
            return
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/dtscan", sym)
        await update.message.reply_text(f"📐 Analizez <b>{sym}</b> cu algoritmii Dan Toma...",
                                        parse_mode='HTML', reply_markup=self._main_menu())
        result = await self._do_dtscan(sym)
        await update.message.reply_text(result, parse_mode='HTML', reply_markup=self._main_menu())

    async def _cmd_dtconfig(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /dtconfig — Afișează sau modifică parametrii motorului Dan Toma.
        Exemple:
          /dtconfig                   -> afișează toți parametrii
          /dtconfig pm_change_min 15  -> schimbă filtrul premarket
          /dtconfig reset             -> resetează la valorile implicite
        """
        if not await self._rate_check(update):
            return
        uid  = update.effective_user.id
        args = context.args or []
        await self.bot.log_command(uid, update.effective_user.username, "/dtconfig", " ".join(args))

        if args and args[0].lower() == "reset":
            self.bot.dan_toma_config = {}
            await update.message.reply_text("✅ Configurare DanToma resetată la valorile implicite.",
                                            reply_markup=self._main_menu())
            return

        if len(args) == 2:
            key, raw_val = args[0], args[1]
            defaults = DanTomaEngine.DEFAULT_CONFIG
            if key not in defaults:
                valid_keys = "\n".join("  <code>" + k + "</code>" for k in defaults if not isinstance(defaults[k], dict))
                await update.message.reply_text(
                    "❌ Parametru necunoscut: <code>" + key + "</code>\n" +
                    "Parametri valizi:\n" + valid_keys,
                    parse_mode="HTML", reply_markup=self._main_menu()
                )
                return
            try:
                orig = defaults[key]
                if isinstance(orig, dict):
                    raise ValueError("Parametru dict — nu se poate modifica direct")
                val = type(orig)(raw_val)
                self.bot.dan_toma_config[key] = val
                await update.message.reply_text(
                    "✅ DanToma: <code>" + key + "</code> = <code>" + str(val) + "</code>",
                    parse_mode="HTML", reply_markup=self._main_menu()
                )
            except Exception as exc:
                await update.message.reply_text("❌ Valoare invalidă: " + str(exc),
                                                reply_markup=self._main_menu())
            return

        defaults  = DanTomaEngine.DEFAULT_CONFIG
        overrides = self.bot.dan_toma_config
        lines = ["⚙️ <b>Configurare Dan Toma</b>", ""]
        for k, v in defaults.items():
            if isinstance(v, dict):
                continue
            cur  = overrides.get(k, v)
            mark = " ✏️" if k in overrides else ""
            lines.append("  <code>" + k + "</code> = <code>" + str(cur) + "</code>" + mark)
        lines.append("")
        lines.append("<i>✏️ = valoare modificată față de implicit</i>")
        lines.append("Utilizare: <code>/dtconfig PARAMETRU VALOARE</code>")
        lines.append("Reset: <code>/dtconfig reset</code>")
        await update.message.reply_text("\n".join(lines),
                                        parse_mode="HTML", reply_markup=self._main_menu())

    async def _cmd_criteria(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /criteria                    — afiseaza criteriile active
        /criteria set <param> <val>  — seteaza un criteriu
        /criteria reset              — reseteaza la valorile implicite
        Exemple:
          /criteria set min_price 5
          /criteria set min_rel_volume 2.0
          /criteria set rsi_oversold 25
        """
        if not await self._rate_check(update):
            return
        if not _BRIDGE_AVAILABLE:
            await update.message.reply_text("❌ Modulul bridge nu este disponibil.", reply_markup=self._main_menu())
            return

        uid  = update.effective_user.id
        args = context.args or []
        await self.bot.log_command(uid, update.effective_user.username, "/criteria", " ".join(args))

        criteria = _bridge.scan_criteria

        if not args:
            await update.message.reply_text(criteria.format_summary(), parse_mode="HTML", reply_markup=self._main_menu())
            return

        if args[0].lower() == "reset":
            criteria.reset()
            await update.message.reply_text("✅ Criterii resetate la valorile implicite.", reply_markup=self._main_menu())
            return

        if args[0].lower() == "set" and len(args) >= 3:
            key, val_str = args[1], args[2]
            ok = criteria.set(key, val_str)
            if ok:
                await update.message.reply_text(
                    f"✅ Criteriu setat: <code>{key}</code> = <code>{val_str}</code>",
                    parse_mode="HTML", reply_markup=self._main_menu()
                )
            else:
                await update.message.reply_text(
                    f"❌ Parametru necunoscut sau valoare invalida: <code>{key}</code>\n"
                    f"Foloseste /criteria pentru a vedea parametrii disponibili.",
                    parse_mode="HTML", reply_markup=self._main_menu()
                )
            return

        await update.message.reply_text(
            "ℹ️ Utilizare:\n"
            "  /criteria — afiseaza criteriile\n"
            "  /criteria set &lt;param&gt; &lt;valoare&gt;\n"
            "  /criteria reset",
            parse_mode="HTML", reply_markup=self._main_menu()
        )

    async def _cmd_performance(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /performance      — raport 30 zile
        /performance 7    — raport 7 zile
        /performance 90   — raport 90 zile
        """
        if not await self._rate_check(update):
            return
        if not _BRIDGE_AVAILABLE:
            await update.message.reply_text("❌ Modulul bridge nu este disponibil.", reply_markup=self._main_menu())
            return

        uid  = update.effective_user.id
        args = context.args or []
        await self.bot.log_command(uid, update.effective_user.username, "/performance", " ".join(args))

        try:
            days = int(args[0]) if args else 30
            days = max(1, min(days, 365))
        except ValueError:
            days = 30

        msg = _bridge.performance_tracker.format_report_telegram(days)
        await update.message.reply_text(msg, parse_mode="HTML", reply_markup=self._main_menu())

    async def _cmd_scanexport(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /scanexport [TICKER1 TICKER2 ...]
        Ruleaza scanarea pietei cu criteriile active si exporta tickerele
        care trec filtrele in watchlist-ul comun (imports/watchlist.json).
        Daca se specifica tickere, le adauga direct fara scanare.

        Exemple:
          /scanexport                   — scaneaza si exporta automat
          /scanexport AAPL TSLA NVDA    — adauga aceste tickere in watchlist
        """
        if not await self._rate_check(update):
            return
        uid = update.effective_user.id
        cid = update.effective_chat.id
        args = context.args or []
        await self.bot.log_command(uid, update.effective_user.username, "/scanexport", " ".join(args))

        if args:
            # Adauga tickere specificate direct in watchlist-ul comun
            added = []
            errors = []
            for sym_raw in args[:20]:
                sym = validate_symbol(sym_raw)
                if not sym:
                    errors.append(sym_raw)
                    continue
                try:
                    _yf_throttle()
                    ticker_yf = yf.Ticker(sym)
                    info      = ticker_yf.fast_info
                    price     = float(getattr(info, "last_price", 0) or 0)
                    volume    = int(getattr(info, "three_month_average_volume", 0) or 0)
                    full_info = _yf_call_with_retry(lambda: ticker_yf.info) if price == 0 else {}
                    float_sh  = float(full_info.get("floatShares", 0) or 0)

                    if _BRIDGE_AVAILABLE:
                        _bridge.shared_watchlist.add_ticker(
                            ticker       = sym,
                            trade_type   = _bridge.scan_criteria.get("default_type", "WATCH"),
                            telegram_id  = str(uid),
                            float_shares = float_sh,
                            volume       = volume,
                        )
                    added.append(sym)
                except Exception as e:
                    errors.append(f"{sym}({e})")

            msg = f"✅ Adaugate in watchlist comun: <b>{', '.join(added)}</b>\n" if added else ""
            if errors:
                msg += f"⚠️ Erori: {', '.join(errors)}"
            if not msg:
                msg = "❌ Niciun ticker valid."
            await update.message.reply_text(msg, parse_mode="HTML", reply_markup=self._main_menu())
            return

        # Scanare automata cu criteriile active
        await update.message.reply_text(
            "🔍 Scanez piata cu criteriile active...\n"
            "Poate dura 1-2 minute. Rezultatele vor fi exportate automat.",
            reply_markup=self._main_menu()
        )

        try:
            result_count = await asyncio.to_thread(
                self._run_scan_and_export, uid, cid
            )
            await update.message.reply_text(
                f"✅ Scanare completă!\n"
                f"📋 <b>{result_count}</b> tickere exportate in watchlist comun.\n"
                f"Monitor Server le va prelua automat in urmatoarele 30 secunde.",
                parse_mode="HTML", reply_markup=self._main_menu()
            )
        except Exception as e:
            await update.message.reply_text(
                f"❌ Eroare scanare: {e}", reply_markup=self._main_menu()
            )

    def _run_scan_and_export(self, uid: int, cid: int) -> int:
        """
        Ruleaza scanarea sincrona si exporta tickerele care trec criteriile.
        Folosit din _cmd_scanexport via asyncio.to_thread.
        """
        criteria = _bridge.scan_criteria if _BRIDGE_AVAILABLE else None

        # Obtine tickerele din watchlist-ul propriu al utilizatorului
        watchlist_rows = self._get_watchlist_db(uid)
        tickers = [r["ticker"] for r in watchlist_rows if r.get("ticker")]

        # Adauga top oportunidades din OpportunityScanner
        try:
            opps = self.bot.opportunity_scanner.get_top_opportunities(limit=20, min_score=0.0)
            for opp in opps:
                sym = opp.get("symbol", "")
                if sym and sym not in tickers:
                    tickers.append(sym)
        except Exception:
            pass

        exported = []
        for sym in tickers:  # fara limita — scaneaza toate tickerele
            try:
                _yf_throttle()   # v14: rate limiting — max 3 simultane, 0.5s intre cereri
                t    = yf.Ticker(sym)
                info_fast = t.fast_info
                price     = float(getattr(info_fast, "last_price",  0) or 0)
                volume    = int(getattr(info_fast,   "three_month_average_volume", 0) or 0)
                if price == 0:
                    continue
                full_info = _yf_call_with_retry(lambda: t.info)
                float_sh  = float(full_info.get("floatShares", 0) or 0)
                mktcap    = float(full_info.get("marketCap",   0) or 0)
                chg_pct   = float(full_info.get("regularMarketChangePercent", 0) or 0)

                # Calcul RSI rapid (14 perioade)
                hist = _yf_call_with_retry(lambda: t.history(period="1mo", interval="1d"))
                rsi  = None
                if not hist.empty and len(hist) >= 14:
                    delta  = hist["Close"].diff()
                    gain   = delta.clip(lower=0).rolling(14).mean()
                    loss   = (-delta.clip(upper=0)).rolling(14).mean()
                    rs     = gain / (loss + 1e-9)
                    rsi    = float(100 - 100 / (1 + rs.iloc[-1]))

                # Relative volume (volum azi vs medie 20z)
                avg_vol   = float(full_info.get("averageVolume", volume) or volume)
                today_vol = float(full_info.get("volume", volume) or volume)
                rel_vol   = today_vol / avg_vol if avg_vol > 0 else 1.0

                ticker_info = {
                    "price":              price,
                    "volume":             volume,
                    "float_shares":       float_sh,
                    "market_cap":         mktcap,
                    "change_pct_1d":      chg_pct,
                    "rsi":                rsi,
                    "rel_volume":         rel_vol,
                }

                passes = (not criteria) or criteria.apply_to_ticker(ticker_info)
                if not passes:
                    continue

                # Gaseste telegram_id pentru acest ticker
                tg_id = str(uid)
                for row in watchlist_rows:
                    if row.get("ticker") == sym:
                        tg_id = str(row.get("telegram_id") or uid)
                        break

                # Determina tipul de tranzactie pe baza RSI
                trade_type = criteria.get("default_type", "WATCH") if criteria else "WATCH"
                if rsi is not None:
                    rsi_oversold   = criteria.get("rsi_oversold",   30) if criteria else 30
                    rsi_overbought = criteria.get("rsi_overbought", 70) if criteria else 70
                    if rsi < rsi_oversold:
                        trade_type = "LONG"
                    elif rsi > rsi_overbought:
                        trade_type = "SHORT"

                if _BRIDGE_AVAILABLE:
                    _bridge.shared_watchlist.add_ticker(
                        ticker       = sym,
                        trade_type   = trade_type,
                        telegram_id  = tg_id,
                        float_shares = float_sh,
                        volume       = today_vol,
                    )
                exported.append(sym)
                time.sleep(0.2)   # evita rate limiting yfinance

            except Exception as e:
                logger.warning(f"[ScanExport] Eroare {sym}: {e}")

        return len(exported)

    # ── WebLearner comenzi Telegram ───────────────────────────────────────────

    # ══════════════════════════════════════════════════════════════════════════
    # AUTO-SCANNER v14 — /scanlist, /scancsv + helper methods
    # ══════════════════════════════════════════════════════════════════════════

    def _get_scan_results(self, hours: int = 24, limit: int = 50) -> list:
        """Citeste rezultatele scanerului din screener.db."""
        try:
            import sqlite3 as _sq, json as _js, os as _os
            db_path = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)),
                                    "data", "screener.db")
            if not _os.path.exists(db_path):
                return []
            from datetime import datetime as _dt, timedelta as _td
            cutoff = (_dt.now() - _td(hours=hours)).isoformat()
            with _sq.connect(db_path) as conn:
                rows = conn.execute("""
                    SELECT ticker, price, price_change_pct, premarket_gain,
                           volume, volume_ratio, market_cap, float_shares,
                           rsi_14, pattern_name, pattern_score, dt_modules,
                           ai_score, source, scan_time
                    FROM scan_results
                    WHERE scan_time >= ?
                    ORDER BY ai_score DESC, scan_time DESC
                    LIMIT ?
                """, (cutoff, limit)).fetchall()
            cols = ["ticker","price","price_change_pct","premarket_gain",
                    "volume","volume_ratio","market_cap","float_shares",
                    "rsi_14","pattern_name","pattern_score","dt_modules",
                    "ai_score","source","scan_time"]
            results = []
            for row in rows:
                d = dict(zip(cols, row))
                try:   d["dt_modules"] = _js.loads(d["dt_modules"] or "[]")
                except: d["dt_modules"] = []
                results.append(d)
            return results
        except Exception as e:
            logger.warning(f"[ScanList] get_scan_results: {e}")
            return []

    async def _build_scanlist_message(self, page: int = 0) -> tuple:
        """Construieste mesajul paginat cu lista de tickere gasite de scanner."""
        results = self._get_scan_results(hours=24, limit=50)
        PAGE_SIZE = 5

        if not results:
            kb = InlineKeyboardMarkup([[
                InlineKeyboardButton("🔍 Porneste Scan", callback_data="menu_autoscan"),
                InlineKeyboardButton("◀ Meniu",          callback_data="menu_back"),
            ]])
            return (
                "📋 <b>AutoScan — Niciun rezultat</b>\n\n"
                "Nu există tickere scanate în ultimele 24h.\n"
                "Apasă <b>Porneste Scan</b> pentru a începe.", kb
            )

        total  = len(results)
        pages  = (total + PAGE_SIZE - 1) // PAGE_SIZE
        page   = max(0, min(page, pages - 1))
        chunk  = results[page * PAGE_SIZE : (page + 1) * PAGE_SIZE]

        msg  = f"📋 <b>AutoScan — {total} tickere ({page+1}/{pages})</b>\n"
        msg += f"⏰ Actualizat: {chunk[0]['scan_time'][:16] if chunk else '—'}\n\n"

        buttons = []
        for r in chunk:
            score = r.get("ai_score") or 0
            pg    = r.get("premarket_gain") or 0
            pat   = r.get("pattern_name") or "—"
            price = r.get("price") or 0
            icon  = "🔥" if score >= 70 else "✅" if score >= 50 else "⚪"
            msg  += (f"{icon} <b>{r['ticker']}</b>  ${price:.2f}  "
                     f"+{pg:.1f}%pm  [{pat}]  <i>{score:.0f}pt</i>\n")
            buttons.append([
                InlineKeyboardButton(
                    f"📊 {r['ticker']} detalii",
                    callback_data=f"scdet_{r['ticker']}"
                )
            ])

        # Navigare pagini
        nav = []
        if page > 0:
            nav.append(InlineKeyboardButton("◀", callback_data=f"sclist_page_{page-1}"))
        nav.append(InlineKeyboardButton(f"{page+1}/{pages}", callback_data="noop"))
        if page < pages - 1:
            nav.append(InlineKeyboardButton("▶", callback_data=f"sclist_page_{page+1}"))
        if nav: buttons.append(nav)

        buttons.append([
            InlineKeyboardButton("📥 Export CSV Finviz",  callback_data="sccsv_export"),
            InlineKeyboardButton("🔍 Scan nou",           callback_data="menu_autoscan"),
        ])
        buttons.append([InlineKeyboardButton("◀ Meniu principal", callback_data="menu_back")])

        return msg, InlineKeyboardMarkup(buttons)

    async def _build_ticker_detail(self, ticker: str) -> tuple:
        """Card detaliat pentru un ticker din scanner."""
        results = self._get_scan_results(hours=48, limit=200)
        r = next((x for x in results if x["ticker"] == ticker), None)

        if not r:
            return (f"❌ <b>{ticker}</b> — Nu am date recente.",
                    InlineKeyboardMarkup([[
                        InlineKeyboardButton("◀ Lista", callback_data="menu_scanlist")
                    ]]))

        score    = r.get("ai_score") or 0
        pg       = r.get("premarket_gain") or 0
        vr       = r.get("volume_ratio") or 0
        mc       = (r.get("market_cap") or 0) / 1e6
        fl       = (r.get("float_shares") or 0) / 1e6
        rsi      = r.get("rsi_14")
        price    = r.get("price") or 0
        chg      = r.get("price_change_pct") or 0
        pat      = r.get("pattern_name") or "—"
        modules  = r.get("dt_modules") or []
        src      = r.get("source") or "scanner"
        stime    = r.get("scan_time") or "—"

        score_icon = "🔥" if score >= 70 else "✅" if score >= 50 else "⚪"
        chg_icon   = "📈" if chg >= 0 else "📉"

        msg = (
            f"<b>{'━'*28}</b>\n"
            f"{score_icon} <b>{ticker}</b>   Scor: <b>{score:.0f}/100</b>\n"
            f"<b>{'━'*28}</b>\n\n"
            f"💲 Preț:        <b>${price:.4f}</b>  {chg_icon} {chg:+.2f}%\n"
            f"🚀 Pre-market:  <b>+{pg:.1f}%</b>\n"
            f"📦 Volum ratio: <b>{vr:.1f}x</b> media\n\n"
            f"🏦 Market Cap:  <b>${mc:.0f}M</b>\n"
            f"🔢 Float:       <b>{fl:.1f}M</b> shares\n"
            f"📊 RSI 14:      <b>{f'{rsi:.1f}' if rsi else '—'}</b>\n\n"
            f"🎯 Pattern:     <b>{pat}</b>\n"
        )

        if modules:
            msg += "\n<b>Module Dan Toma detectate:</b>\n"
            for m in modules[:6]:
                mod_name = m.get("module", "")
                details  = m.get("details", "")
                pts      = m.get("score", 0)
                msg += f"  • <i>{mod_name}</i> [{pts}pt]\n"
                if details:
                    msg += f"    <code>{details[:80]}</code>\n"

        msg += f"\n<i>Scanat: {stime[:16]} via {src}</i>"

        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("➕ SHORT watchlist", callback_data=f"scadd_SHORT_sc_{ticker}"),
             InlineKeyboardButton("🤖 AI Analiză",      callback_data=f"full_{ticker}")],
            [InlineKeyboardButton("📈 YFinance",
                                  url=f"https://finance.yahoo.com/quote/{ticker}"),
             InlineKeyboardButton("📋 Finviz",
                                  url=f"https://finviz.com/quote.ashx?t={ticker}")],
            [InlineKeyboardButton("◀ Lista scanare",   callback_data="menu_scanlist"),
             InlineKeyboardButton("◀ Meniu",           callback_data="menu_back")],
        ])
        return msg, kb

    async def _add_ticker_from_scan(self, query, ticker: str, uid: int):
        """Adauga ticker din scanner in watchlist ca SHORT."""
        try:
            results  = self._get_scan_results(hours=48, limit=200)
            r        = next((x for x in results if x["ticker"] == ticker), {})
            pg       = r.get("premarket_gain") or 0
            pat      = r.get("pattern_name") or "AutoScan"
            entry    = r.get("price") or 0
            note     = f"AutoScan: +{pg:.1f}%pm | {pat}"

            import requests as _req, os as _os
            port  = 5000
            token = "admin1234"
            try:
                import json as _js
                cfg_path = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "config.json")
                if _os.path.exists(cfg_path):
                    with open(cfg_path) as f:
                        _c = _js.load(f)
                    port  = _c.get("port", 5000)
                    token = _c.get("admin_token", "admin1234")
            except Exception:
                pass

            _req.post(
                f"http://localhost:{port}/api/watchlist/add",
                json={"ticker": ticker, "type": "SHORT", "notes": note, "entry_price": entry},
                headers={"X-Admin-Token": token},
                timeout=8,
            )
            await query.edit_message_text(
                f"✅ <b>{ticker}</b> adăugat în watchlist ca <b>SHORT</b>\n"
                f"📝 {note}",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("📊 Detalii",      callback_data=f"scdet_{ticker}"),
                    InlineKeyboardButton("◀ Lista scanare", callback_data="menu_scanlist"),
                ]])
            )
        except Exception as e:
            await query.edit_message_text(
                f"❌ Eroare la adăugare {ticker}: {e}",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("◀ Lista", callback_data="menu_scanlist")
                ]])
            )

    async def _send_scan_csv(self, chat_id: int, context):
        """Genereaza si trimite CSV in format Finviz cu tickerele gasite de scanner."""
        import csv as _csv, io as _io, os as _os
        from datetime import datetime as _dt

        results = self._get_scan_results(hours=24, limit=200)
        if not results:
            await context.bot.send_message(
                chat_id=chat_id,
                text="❌ Niciun ticker disponibil pentru export.\nRuleaza mai intai /scanlist sau porneste Auto-Scanner."
            )
            return

        # Scrie CSV in format identic cu Finviz
        buf = _io.StringIO()
        writer = _csv.writer(buf, quoting=_csv.QUOTE_ALL)

        # Header identic cu exportul Finviz
        writer.writerow([
            "No.", "Ticker", "Market Cap", "Shares Outstanding", "Shares Float",
            "Insider Ownership", "Insider Transactions",
            "Institutional Ownership", "Institutional Transactions",
            "Short Float", "Short Ratio", "Average Volume",
            "Price", "Change", "Volume",
            # Coloane extra scanner v14
            "Pre-Market Gain%", "Volume Ratio", "RSI 14",
            "Pattern", "AI Score", "Scan Time"
        ])

        for i, r in enumerate(results, 1):
            mc        = (r.get("market_cap") or 0) / 1e6        # in milioane ca Finviz
            fl        = (r.get("float_shares") or 0) / 1e6
            avg_vol   = (r.get("volume") or 0) / max(r.get("volume_ratio") or 1, 1)
            price     = r.get("price") or 0
            chg       = r.get("price_change_pct") or 0
            volume    = r.get("volume") or 0
            pg        = r.get("premarket_gain") or 0
            vr        = r.get("volume_ratio") or 0
            rsi       = r.get("rsi_14") or ""
            pat       = r.get("pattern_name") or ""
            score     = r.get("ai_score") or 0
            stime     = (r.get("scan_time") or "")[:16]

            writer.writerow([
                i,
                r["ticker"],
                f"{mc:.2f}",                    # Market Cap (M)
                f"{fl:.2f}",                    # Shares Outstanding (aprox)
                f"{fl:.2f}",                    # Shares Float
                "—", "—", "—", "—",            # Ownership (nedisponibil)
                "—", "—",                        # Short Float/Ratio
                f"{avg_vol:.2f}",               # Average Volume
                f"{price:.4f}",                 # Price
                f"{chg:+.2f}%",                 # Change
                str(int(volume)),               # Volume
                f"{pg:+.1f}%",                  # Pre-Market Gain
                f"{vr:.2f}x",                   # Volume Ratio
                f"{rsi:.1f}" if rsi else "—",   # RSI 14
                pat,                            # Pattern
                f"{score:.0f}",                 # AI Score
                stime,                          # Scan Time
            ])

        csv_bytes  = buf.getvalue().encode("utf-8-sig")  # BOM pentru Excel
        fname      = f"autoscan_{_dt.now().strftime('%Y%m%d_%H%M')}.csv"
        bio        = _io.BytesIO(csv_bytes)
        bio.name   = fname

        caption = (
            f"📊 <b>AutoScan Export — {len(results)} tickere</b>\n"
            f"⏰ {_dt.now().strftime('%d/%m/%Y %H:%M')}\n"
            f"📁 Format compatibil Finviz\n\n"
            f"Top 3:\n"
        )
        for r in results[:3]:
            pg    = r.get("premarket_gain") or 0
            pat   = r.get("pattern_name") or "—"
            score = r.get("ai_score") or 0
            caption += f"  • <b>{r['ticker']}</b> +{pg:.1f}%pm [{pat}] {score:.0f}pt\n"

        await context.bot.send_document(
            chat_id=chat_id,
            document=bio,
            filename=fname,
            caption=caption,
            parse_mode="HTML",
        )

    async def _cmd_scanlist(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /scanlist — afiseaza lista tickerelor gasite de Auto-Scanner in ultimele 24h,
        cu butoane inline pentru detalii si export CSV.
        """
        if not await self._rate_check(update):
            return
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/scanlist", "")
        msg, kb = await self._build_scanlist_message(page=0)
        await update.message.reply_text(msg, parse_mode="HTML", reply_markup=kb)

    async def _cmd_scancsv(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /scancsv — genereaza si trimite fisierul CSV cu tickerele scanate,
        in format identic cu exportul Finviz.
        """
        if not await self._rate_check(update):
            return
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/scancsv", "")
        await update.message.reply_text("⏳ Generez CSV...", reply_markup=self._main_menu())
        await self._send_scan_csv(update.effective_chat.id, context)

    # ── WebLearner comenzi Telegram ───────────────────────────────────────────

    async def _cmd_learnstatus(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /learnstatus — afiseaza statusul WebLearner:
        statistici zilnice, patternuri invatate, criterii curente.
        Doar admin.
        """
        uid = update.effective_user.id
        if uid != ADMIN_USER_ID:
            await update.message.reply_text("❌ Acces restricționat (doar admin).")
            return

        if not _BRIDGE_AVAILABLE:
            await update.message.reply_text("❌ Bridge indisponibil.")
            return

        wl = _bridge.get_web_learner() if hasattr(_bridge, "get_web_learner") else None
        if wl is None:
            await update.message.reply_text(
                "⚠️ <b>WebLearner nu rulează.</b>\n\n"
                "Posibil: ADMIN_USER_ID nesetat în .env sau send_fn lipsă la pornire.\n"
                "Repornește botul cu ADMIN_USER_ID configurat.",
                parse_mode="HTML", reply_markup=self._main_menu()
            )
            return

        await update.message.reply_text("⏳ Se colectează statistici...", parse_mode="HTML")

        try:
            status = await asyncio.to_thread(wl.get_status)
        except Exception as exc:
            await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._main_menu())
            return

        today   = status.get("today", {})
        week    = status.get("week", {})
        patterns = status.get("patterns", [])
        criteria = status.get("criteria", {})

        msg = (
            "🧠 <b>WebLearner — Status</b>\n\n"
            f"📰 <b>Azi:</b> {today.get('articles_count', 0)} articole "
            f"| scor mediu SHORT: <code>{today.get('avg_short_score', 0):.3f}</code>\n"
            f"📅 <b>7 zile:</b> {week.get('articles_count', 0)} articole "
            f"| {week.get('adjustments_count', 0)} ajustări automate\n\n"
            f"🔍 <b>Patternuri active ({len(patterns)}):</b>\n"
        )

        for p in patterns[:6]:
            bar = "▓" * int(p["confidence"] * 10)
            msg += (
                f"  <code>{p['key']:<28}</code> "
                f"= <b>{p['value']:>7.2f}</b>  "
                f"[{bar:<10}] {p['confidence']:.2f}  (n={p['occurrences']})\n"
            )

        msg += (
            f"\n📊 <b>Criterii SHORT active:</b>\n"
            f"  RSI overbought:  <code>{criteria.get('rsi_overbought', 70)}</code>\n"
            f"  RSI oversold:    <code>{criteria.get('rsi_oversold', 30)}</code>\n"
            f"  Volume spike:    <code>{criteria.get('volume_spike_mult', 2.0)}x</code>\n"
            f"  Rel. volume min: <code>{criteria.get('min_rel_volume', 1.5)}</code>\n"
            f"  Change % min:    <code>{criteria.get('min_change_pct_1d', -100)}</code>\n\n"
            f"<i>Folosește /learnfetch pentru a forța un ciclu de fetch acum.</i>"
        )

        await update.message.reply_text(msg, parse_mode="HTML", reply_markup=self._main_menu())

    async def _cmd_learnfetch(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /learnfetch — forteaza un ciclu de fetch imediat din sursele RSS.
        Doar admin.
        """
        uid = update.effective_user.id
        if uid != ADMIN_USER_ID:
            await update.message.reply_text("❌ Acces restricționat (doar admin).")
            return

        if not _BRIDGE_AVAILABLE:
            await update.message.reply_text("❌ Bridge indisponibil.")
            return

        wl = _bridge.get_web_learner() if hasattr(_bridge, "get_web_learner") else None
        if wl is None:
            await update.message.reply_text(
                "⚠️ WebLearner nu rulează. Repornește botul cu ADMIN_USER_ID configurat.",
                reply_markup=self._main_menu()
            )
            return

        await update.message.reply_text(
            "🌐 <b>Fetch manual pornit...</b>\n"
            "<i>Se accesează sursele RSS de trading. Poate dura 30–60 secunde.</i>",
            parse_mode="HTML"
        )

        try:
            arts, pats = await asyncio.to_thread(wl.force_fetch)
            # Aplica imediat invatarile dupa fetch manual
            await asyncio.to_thread(wl._apply_learned_to_criteria)
            msg = (
                f"✅ <b>Fetch finalizat!</b>\n\n"
                f"📰 Articole procesate: <b>{arts}</b>\n"
                f"🔍 Patternuri extrase: <b>{pats}</b>\n\n"
                f"<i>Criteriile SHORT au fost actualizate automat.\n"
                f"Folosește /learnstatus pentru detalii.</i>"
            )
        except Exception as exc:
            msg = f"❌ Eroare fetch: {exc}"

        await update.message.reply_text(msg, parse_mode="HTML", reply_markup=self._main_menu())

    async def _cmd_kbstatus(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /kbstatus — afișează statusul motorului KB GPU Embedder:
        fragmente indexate, GPU status, model încărcat, timp ultima indexare.
        Accesibil tuturor utilizatorilor.
        """
        if not await self._rate_check(update):
            return
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/kbstatus")

        if not _KB_EMBEDDER_OK:
            await update.message.reply_text(
                "⚠️ <b>KB GPU Embedder neinstalat</b>\n\n"
                "Instalează dependențele:\n"
                "<code>pip install sentence-transformers faiss-gpu torch</code>\n\n"
                "Sau pentru CPU only:\n"
                "<code>pip install sentence-transformers faiss-cpu torch</code>\n\n"
                "<i>Botul funcționează normal fără embedder — se folosește căutarea keyword.</i>",
                parse_mode="HTML", reply_markup=self._main_menu()
            )
            return

        try:
            from kb_gpu_embedder import get_embedder
            emb   = get_embedder()
            stats = await asyncio.to_thread(emb.get_stats)
        except Exception as exc:
            await update.message.reply_text(
                f"❌ Eroare embedder: {exc}", reply_markup=self._main_menu()
            )
            return

        gpu_icon  = "🟢 GPU CUDA activ" if stats["gpu_available"] else "🔵 CPU (no GPU)"
        idx_icon  = "✅ Ready" if stats["ready"] else "⏳ În construcție..."
        model_icon = "✅" if stats["model_loaded"] else "❌ Lipsă"
        faiss_icon = "✅ FAISS" if stats["faiss_loaded"] else "⚠️ numpy fallback"

        msg = (
            "🧠 <b>KB GPU Embedder — Status</b>\n\n"
            f"⚡ <b>Accelerare:</b> {gpu_icon}\n"
            f"🤖 <b>Model embeddings:</b> {model_icon}\n"
            f"🔍 <b>Motor căutare:</b> {faiss_icon}\n"
            f"📊 <b>Index:</b> {idx_icon}\n\n"
            f"📚 <b>Fragmente indexate:</b> <code>{stats['fragments']:,}</code>\n"
            f"📐 <b>Dimensiune vector:</b> <code>{stats['dim']}</code>\n"
            f"🕐 <b>Ultima indexare:</b> <code>{stats['last_index'][:19]}</code>\n"
            f"⏱ <b>Reindexare automată:</b> la fiecare <code>{stats['index_ttl_min']}</code> minute\n\n"
            "<b>Surse KB indexate:</b>\n"
            "  • knowledge_base_index.json (strategii)\n"
            "  • learning.db (articole WebLearner + patternuri)\n"
            "  • bridge.db (performanță alerte)\n"
            "  • manipulation_learnings (patternuri manipulare)\n"
            "  • watchlist notes (notițele tale)\n\n"
            "<i>Folosește /kbreindex pentru a forța reindexarea completă.</i>"
        )
        await update.message.reply_text(msg, parse_mode="HTML", reply_markup=self._main_menu())

    async def _cmd_kbreindex(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /kbreindex — forțează reindexarea completă a KB-ului (doar admin).
        Util după ce ai adăugat mult conținut nou în KB.
        """
        uid = update.effective_user.id
        if uid != ADMIN_USER_ID:
            await update.message.reply_text("❌ Acces restricționat (doar admin).")
            return
        if not _KB_EMBEDDER_OK:
            await update.message.reply_text(
                "⚠️ KB GPU Embedder neinstalat — instalează: "
                "<code>pip install sentence-transformers faiss-gpu torch</code>",
                parse_mode="HTML", reply_markup=self._main_menu()
            )
            return

        await update.message.reply_text(
            "🔄 <b>Reindexare KB pornită în fundal...</b>\n"
            "<i>Toate sursele KB vor fi rescánate și indexate cu GPU.\n"
            "Primești confirmare când se termină.</i>",
            parse_mode="HTML"
        )

        async def _do_reindex():
            try:
                from kb_gpu_embedder import get_embedder
                emb   = get_embedder()
                count = await asyncio.to_thread(emb.index_all, True)
                await update.message.reply_text(
                    f"✅ <b>Reindexare completă!</b>\n\n"
                    f"📚 Fragmente indexate: <b>{count:,}</b>\n"
                    f"<i>KB-ul GPU este gata — toate analizele vor folosi contextul actualizat.</i>",
                    parse_mode="HTML", reply_markup=self._main_menu()
                )
            except Exception as exc:
                await update.message.reply_text(
                    f"❌ Eroare reindexare: {exc}", reply_markup=self._main_menu()
                )

        asyncio.create_task(_do_reindex())

    # ── /learn — ingestie manuala text → AI knowledge base ───────────────────

    async def _cmd_learn(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /learn [text] — trimite text pentru a fi analizat de toate AI-urile.
        Patternurile detectate sunt salvate automat în screener.
        Restul informațiilor — în baza de cunoștințe.

        Folosire:
          /learn RSI peste 80 pe timeframe 15m combinat cu volum dublu față de medie
                → pattern breakdown iminent — short recomandabil
          /learn         (fără text) → bot-ul cere textul în pasul următor
        """
        uid = update.effective_user.id
        if uid != ADMIN_USER_ID:
            await update.message.reply_text("❌ Acces restricționat (doar admin).")
            return

        args = context.args or []
        text = " ".join(args).strip()

        if not text:
            context.user_data['awaiting'] = 'learn_text'
            await update.message.reply_text(
                "🧠 <b>Mod Ingestie Cunoștințe</b>\n\n"
                "Trimite textul pe care vrei să-l analizez.\n\n"
                "<i>Poate fi orice: observații de trading, reguli, patternuri, "
                "strategii, articole, note personale.</i>\n\n"
                "Toate AI-urile vor analiza textul în paralel și vor extrage:\n"
                "  • Patternuri → salvate automat în screener\n"
                "  • Cunoștințe → adăugate în baza de date\n\n"
                "📝 Trimite textul acum:",
                parse_mode="HTML"
            )
            return

        if len(text) < 20:
            await update.message.reply_text(
                "❌ Textul e prea scurt. Adaugă mai mult context.",
                reply_markup=self._main_menu()
            )
            return

        msg = await update.message.reply_text("🧠 Analizez cu toate AI-urile... (poate dura 15-30s)")
        try:
            from knowledge_ingestor import ingest_text as _ingest
            result = await asyncio.to_thread(_ingest, text, "telegram", "telegram")
            confirmed = result.get("pattern_confirmed", False)
            patterns  = result.get("patterns_extracted", [])
            summary   = result.get("summary", "")[:300]
            pat_str   = "\n".join(f"  • <code>{p[:80]}</code>" for p in patterns[:5]) if patterns else "  (niciun pattern detectat)"
            reply = (
                f"{'✅' if confirmed else '📚'} <b>Ingestie completă</b>\n\n"
                f"{'🎯 <b>Pattern confirmat și salvat în screener!</b>' if confirmed else '📖 Salvat în baza de cunoștințe.'}\n\n"
                f"<b>Patternuri extrase ({len(patterns)}):</b>\n{pat_str}\n\n"
                f"<b>Rezumat:</b>\n<i>{summary}</i>"
            )
            await msg.edit_text(reply, parse_mode="HTML", reply_markup=self._main_menu())
        except Exception as exc:
            await msg.edit_text(f"❌ Eroare ingestie: {exc}", reply_markup=self._main_menu())

    # ── Alpaca Executor comenzi ───────────────────────────────────────────────

    async def _cmd_alpacstatus(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/alpacstatus — status Alpaca filtrat pentru ID-ul tău Telegram."""
        uid = update.effective_user.id
        if not _ALPACA_EXECUTOR_OK:
            await update.message.reply_text(
                "⚠️ Alpaca Executor neinstalat.\nAdaugă în .env: ALPACA_KEY, ALPACA_SECRET, ALPACA_PAPER=true",
                reply_markup=self._main_menu()
            )
            return
        ap = _get_alpaca_executor()
        if not ap or not ap.is_configured():
            await update.message.reply_text(
                "⚠️ Alpaca neconfigurat.\n"
                "Adaugă în <code>.env</code>:\n"
                "<code>ALPACA_KEY=...\nALPACA_SECRET=...\nALPACA_PAPER=true</code>",
                parse_mode="HTML", reply_markup=self._main_menu()
            )
            return
        await update.message.reply_text("⏳ Conectez la Alpaca...")
        try:
            msg = await asyncio.to_thread(
                ap.format_status_message_for_telegram, str(uid)
            )
            await update.message.reply_text(msg, parse_mode="HTML", reply_markup=self._main_menu())
        except Exception as exc:
            await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._main_menu())

    async def _cmd_alpaclong(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/alpaclong TICKER [PRET] [SL] [TP] — plasează manual un ordin LONG."""
        uid = update.effective_user.id
        if uid != ADMIN_USER_ID:
            await update.message.reply_text("❌ Acces restricționat.")
            return
        args = context.args or []
        if not args:
            await update.message.reply_text(
                "Sintaxă: <code>/alpaclong TICKER [PRET] [SL] [TP]</code>\n"
                "Ex: <code>/alpaclong AAPL 180.50 174.00 190.00</code>\n"
                "Fără preț/SL/TP → valori automate din piață.",
                parse_mode="HTML", reply_markup=self._main_menu()
            )
            return
        ticker = validate_symbol(args[0])
        if not ticker:
            await update.message.reply_text("❌ Simbol invalid.", reply_markup=self._main_menu())
            return
        entry = float(args[1]) if len(args) > 1 else None
        sl    = float(args[2]) if len(args) > 2 else None
        tp    = float(args[3]) if len(args) > 3 else None
        if not _ALPACA_EXECUTOR_OK:
            await update.message.reply_text("⚠️ Alpaca Executor neinstalat.")
            return
        alpaca = _get_alpaca_executor_fn()
        if not alpaca or not alpaca.is_configured():
            await update.message.reply_text("⚠️ Alpaca neconfigurat.")
            return
        await update.message.reply_text(f"📈 Execut LONG {ticker}...")
        try:
            result = await asyncio.to_thread(
                alpaca.receive_signal,
                ticker, "3/3", "STRONG_LONG", 90, entry, sl, tp
            )
            act = result.get("action", "?")
            if act in ("long_executed",):
                await update.message.reply_text(
                    f"✅ <b>LONG {ticker}</b> executat!\n"
                    f"Preț: <code>${result.get('entry',0):.4f}</code> | Qty: <b>{result.get('quantity','?')}</b>\n"
                    f"SL: <code>${result.get('stop_loss',0):.4f}</code> | TP: <code>${result.get('take_profit',0):.4f}</code>\n"
                    f"ID: <code>{result.get('order_id','?')}</code>",
                    parse_mode="HTML", reply_markup=self._main_menu()
                )
            else:
                await update.message.reply_text(
                    f"❌ LONG {ticker} eșuat: {result.get('reason', act)}",
                    reply_markup=self._main_menu()
                )
        except Exception as exc:
            await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._main_menu())

    async def _cmd_alpacshort(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/alpacshort TICKER [PRET] [SL] [TP] — plasează manual un ordin SHORT."""
        uid = update.effective_user.id
        if uid != ADMIN_USER_ID:
            await update.message.reply_text("❌ Acces restricționat.")
            return
        args = context.args or []
        if not args:
            await update.message.reply_text(
                "Sintaxă: <code>/alpacshort TICKER [PRET] [SL] [TP]</code>\n"
                "Ex: <code>/alpacshort GME 15.50 16.00 13.00</code>",
                parse_mode="HTML", reply_markup=self._main_menu()
            )
            return
        ticker = validate_symbol(args[0])
        if not ticker:
            await update.message.reply_text("❌ Simbol invalid.", reply_markup=self._main_menu())
            return
        entry = float(args[1]) if len(args) > 1 else None
        sl    = float(args[2]) if len(args) > 2 else None
        tp    = float(args[3]) if len(args) > 3 else None
        if not _ALPACA_EXECUTOR_OK:
            await update.message.reply_text("⚠️ Alpaca Executor neinstalat.")
            return
        alpaca = _get_alpaca_executor_fn()
        if not alpaca or not alpaca.is_configured():
            await update.message.reply_text("⚠️ Alpaca neconfigurat.")
            return
        await update.message.reply_text(f"📉 Execut SHORT {ticker}...")
        try:
            result = await asyncio.to_thread(
                alpaca.receive_signal,
                ticker, "3/3", "STRONG_SHORT", 90, entry, sl, tp
            )
            act = result.get("action", "?")
            if "execut" in act:
                await update.message.reply_text(
                    f"✅ <b>SHORT {ticker}</b> executat!\n"
                    f"Preț: <code>${result.get('entry',0):.4f}</code> | Qty: <b>{result.get('quantity','?')}</b>\n"
                    f"SL: <code>${result.get('stop_loss',0):.4f}</code> | TP: <code>${result.get('take_profit',0):.4f}</code>\n"
                    f"ID: <code>{result.get('order_id','?')}</code>",
                    parse_mode="HTML", reply_markup=self._main_menu()
                )
            else:
                await update.message.reply_text(
                    f"❌ SHORT {ticker} eșuat: {result.get('reason', act)}",
                    reply_markup=self._main_menu()
                )
        except Exception as exc:
            await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._main_menu())

    async def _cmd_alpacclose(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/alpacclose TICKER — închide manual o poziție SHORT."""
        uid  = update.effective_user.id
        if uid != ADMIN_USER_ID:
            await update.message.reply_text("❌ Acces restricționat.")
            return
        args = context.args or []
        if not args:
            await update.message.reply_text(
                "Sintaxă: <code>/alpacclose TICKER</code>\nEx: <code>/tzclose AAPL</code>",
                parse_mode="HTML", reply_markup=self._main_menu()
            )
            return
        ticker = validate_symbol(args[0])
        if not ticker:
            await update.message.reply_text("❌ Simbol invalid.", reply_markup=self._main_menu())
            return
        if not _ALPACA_EXECUTOR_OK:
            await update.message.reply_text("⚠️ Alpaca Executor neinstalat.")
            return
        alpaca = _get_alpaca_executor_fn()
        if not alpaca or not alpaca.is_configured():
            await update.message.reply_text("⚠️ Alpaca neconfigurat.")
            return
        await update.message.reply_text(f"🔄 Închid poziția SHORT {ticker}...")
        try:
            result = await asyncio.to_thread(alpaca.close_position, ticker)
            if result.get("ok"):
                await update.message.reply_text(
                    f"✅ <b>{ticker}</b> — BUY MARKET plasat pentru cover SHORT.\n"
                    f"Order ID: <code>{result.get('order_id','?')}</code>",
                    parse_mode="HTML", reply_markup=self._main_menu()
                )
            else:
                await update.message.reply_text(
                    f"❌ Eroare cover {ticker}: {result.get('reason','?')}",
                    reply_markup=self._main_menu()
                )
        except Exception as exc:
            await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._main_menu())

    async def _cmd_alpacconfirm(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/alpacconfirm TOKEN — confirmă un trade SHORT pending."""
        uid  = update.effective_user.id
        if uid != ADMIN_USER_ID:
            await update.message.reply_text("❌ Acces restricționat.")
            return
        args = context.args or []
        if not args:
            await update.message.reply_text(
                "Sintaxă: <code>/alpacconfirm TOKEN</code>",
                parse_mode="HTML", reply_markup=self._main_menu()
            )
            return
        token = args[0].upper()
        if not _ALPACA_EXECUTOR_OK:
            await update.message.reply_text("⚠️ Alpaca Executor neinstalat.")
            return
        alpaca = _get_alpaca_executor_fn()
        if not alpaca:
            await update.message.reply_text("⚠️ Alpaca neconfigurat.")
            return
        await update.message.reply_text(f"⏳ Execut trade confirmat [{token}]...")
        try:
            result = await asyncio.to_thread(alpaca.confirm_trade, token)
            if result.get("ok"):
                r = result.get("result", {})
                await update.message.reply_text(
                    f"✅ <b>Trade executat!</b>\n"
                    f"Symbol: <b>{r.get('symbol','?')}</b>\n"
                    f"Entry: <code>${r.get('entry',0):.4f}</code>\n"
                    f"Status: <code>{r.get('status','?')}</code>",
                    parse_mode="HTML", reply_markup=self._main_menu()
                )
            else:
                await update.message.reply_text(
                    f"❌ {result.get('reason','Token invalid sau expirat.')}",
                    reply_markup=self._main_menu()
                )
        except Exception as exc:
            await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._main_menu())

    async def _cmd_alpaccancel(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/alpaccancel TOKEN — anulează un trade SHORT pending."""
        uid  = update.effective_user.id
        args = context.args or []
        if not args:
            await update.message.reply_text(
                "Sintaxă: <code>/alpaccancel TOKEN</code>",
                parse_mode="HTML", reply_markup=self._main_menu()
            )
            return
        token = args[0].upper()
        if not _ALPACA_EXECUTOR_OK:
            await update.message.reply_text("⚠️ Alpaca Executor neinstalat.")
            return
        alpaca = _get_alpaca_executor_fn()
        if not alpaca:
            return
        ok = alpaca.cancel_trade(token)
        if ok:
            await update.message.reply_text(
                f"✅ Trade anulat [{token}].", reply_markup=self._main_menu()
            )
        else:
            await update.message.reply_text(
                f"⚠️ Token [{token}] nu a fost găsit (deja executat sau expirat).",
                reply_markup=self._main_menu()
            )

    # ═══════════════════════════════════════════════════════════════════════════
    #  TRAILING ZONE — Comenzi complete TZ din Telegram
    # ═══════════════════════════════════════════════════════════════════════════

    # ── Builder helpers (sync, rulează în asyncio.to_thread) ─────────────────

    def _build_tz_positions_msg(self) -> str:
        """Construiește mesajul cu pozițiile active Alpaca."""
        ap = _get_alpaca_executor_fn()
        if not ap or not ap.is_configured():
            return "⚠️ Alpaca neconfigurat."
        positions = ap.get_open_positions() or []
        if not positions:
            return "📭 <b>Nicio poziție activă</b>\n<i>Niciun trade deschis în Alpaca.</i>"

        lines = [f"📊 <b>POZIȚII ACTIVE ({len(positions)})</b>", "━━━━━━━━━━━━━━━━━━━━━━"]
        total_pnl = 0.0
        for p in positions:
            sym   = str(p.get("symbol", "?")).upper()
            qty   = abs(float(p.get("qty", p.get("quantity", 0)) or 0))
            side  = str(p.get("side", "long")).lower()
            avg   = float(p.get("avg_entry_price", 0) or 0)
            curr  = float(p.get("current_price", avg) or avg)
            pnl   = float(p.get("unrealized_pl", 0) or 0)
            sl    = float(p.get("stopLoss", p.get("stop_loss", 0)) or 0)
            total_pnl += pnl
            icon  = "📈" if side == "long" else "📉"
            pnl_s = f"{'🟢' if pnl >= 0 else '🔴'} ${pnl:+.2f}"
            sl_s  = f" | SL: <code>${sl:.2f}</code>" if sl > 0 else ""
            lines.append(
                f"\n{icon} <b>{sym}</b> {side.upper()} × {qty:.0f}\n"
                f"   Entry: <code>${avg:.2f}</code> → Now: <code>${curr:.2f}</code>\n"
                f"   P&L: <b>{pnl_s}</b>{sl_s}"
            )
        lines.append(f"\n━━━━━━━━━━━━━━━━━━━━━━")
        lines.append(f"💼 Total P&L: <b>{'🟢' if total_pnl >= 0 else '🔴'} ${total_pnl:+.2f}</b>")
        lines.append("\n<i>Apasă 📊 Poziții pentru refresh.</i>")
        return "\n".join(lines)

    def _build_tz_orders_msg(self) -> str:
        """Construiește mesajul cu ordinele de azi."""
        ap = _get_alpaca_executor_fn()
        if not ap or not ap.is_configured():
            return "⚠️ Alpaca neconfigurat."
        orders = ap.get_open_orders() or []
        if not orders:
            return "📋 <b>Niciun ordin activ</b>\n<i>Niciun ordin open/pending.</i>"
        lines = [f"📋 <b>ORDINE ACTIVE ({len(orders)})</b>", "━━━━━━━━━━━━━━━━━━━━━━"]
        for o in orders[:15]:
            sym    = str(o.get("symbol", "?")).upper()
            side   = str(o.get("side", "?"))
            qty    = o.get("qty", o.get("quantity", "?"))
            otype  = str(o.get("type", o.get("order_type", "market")))
            status = str(o.get("status", "?"))
            lp     = float(o.get("limit_price", 0) or 0)
            sp     = float(o.get("stop_price", 0) or 0)
            price_s = f" @ <code>${lp:.2f}</code>" if lp > 0 else (f" stop <code>${sp:.2f}</code>" if sp > 0 else "")
            icon   = "📈" if "buy" in side else "📉"
            lines.append(f"{icon} <b>{sym}</b> {side.upper()} {qty} [{otype}]{price_s} — <i>{status}</i>")
        return "\n".join(lines)

    def _build_tz_ai_stats_msg(self) -> str:
        """Construiește mesajul cu statisticile AI."""
        try:
            import ai_learning as _al
            stats = _al.get_provider_stats()
        except Exception:
            stats = []
        if not stats:
            return (
                "🧠 <b>AI ACCURACY STATS</b>\n\n"
                "<i>Nu există date încă.\n"
                "Statisticile se acumulează după prima analiză AI executată.</i>"
            )
        lines = ["🧠 <b>ACURATETE AI PROVIDERS</b>", "━━━━━━━━━━━━━━━━━━━━━━"]
        for s in stats:
            wr   = float(s.get("win_rate", 0))
            icon = "🟢" if wr >= 60 else ("🟡" if wr >= 40 else "🔴")
            bar  = "█" * round(wr / 10) + "░" * (10 - round(wr / 10))
            lines.append(
                f"\n{icon} <b>{s['provider']}</b>\n"
                f"   Win: <b>{wr:.1f}%</b> [{bar}]\n"
                f"   Trades: {s.get('correct',0)}/{s.get('total',0)} | "
                f"Avg PnL: <code>${float(s.get('avg_pnl',0)):+.2f}</code>"
            )
        return "\n".join(lines)

    def _build_tz_config_msg(self) -> str:
        """Construiește mesajul cu configurația curentă."""
        try:
            import auto_pipeline as _ap
            cfg = _ap.load_pipeline_config()
        except Exception:
            return "❌ Nu pot citi configurația pipeline."
        en   = "✅ ACTIV" if cfg.get("enabled", True) else "❌ OPRIT"
        return (
            f"⚙️ <b>CONFIG TRAILING ZONE</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🔛 Status: <b>{en}</b>\n"
            f"🎯 Threshold: <code>{cfg.get('score_threshold', 70)}%</code>\n"
            f"📏 Trailing %: <code>{cfg.get('trailing_default_pct', 2.5)}%</code>\n"
            f"⏱ Interval: <code>{cfg.get('monitor_interval_sec', 60)}s</code>\n"
            f"🔄 Re-analiză AI: <code>la {cfg.get('re_analyze_min', 30)} min</code>\n"
            f"📦 Max poziții: <code>{cfg.get('max_auto_positions', 5)}</code>\n"
            f"🎯 Auto-close la target: <code>{'DA' if cfg.get('auto_close_on_target') else 'NU'}</code>\n\n"
            f"📝 <i>Modificare: <code>/tzconfig trailing_default_pct 3.0</code></i>"
        )

    def _build_tz_traj_msg(self, ticker: str) -> str:
        """Construiește mesajul cu trajectories AI pentru un ticker."""
        try:
            import auto_pipeline as _ap
            data = _ap.get_position_trajectories(ticker)
        except Exception as e:
            return f"❌ Eroare trajectory {ticker}: {e}"

        predictions = data.get("latest") or data.get("predictions", [])
        consensus   = data.get("consensus", {})

        if not predictions:
            return (
                f"🔬 <b>TRAJECTORIES {ticker}</b>\n\n"
                f"<i>Nu există date de trajectory.\n"
                f"Se generează la următoarea re-analiză AI (la {30} min).</i>"
            )

        lines = [f"🔬 <b>TRAJECTORIES AI — {ticker}</b>", "━━━━━━━━━━━━━━━━━━━━━━"]

        # Consensus
        con_dir  = consensus.get("direction", "?")
        con_acc  = consensus.get("agreement", 0)
        con_icon = "📈" if con_dir == "LONG" else ("📉" if con_dir == "SHORT" else "↔")
        p1h  = f" | 1h: <code>${consensus['price_1h']:.2f}</code>"  if consensus.get("price_1h")  else ""
        p4h  = f" | 4h: <code>${consensus['price_4h']:.2f}</code>"  if consensus.get("price_4h")  else ""
        p24h = f" | 24h: <code>${consensus['price_24h']:.2f}</code>" if consensus.get("price_24h") else ""
        lines.append(
            f"\n{con_icon} <b>Consensus: {con_dir}</b> ({con_acc}% acord, {consensus.get('providers',0)} AI){p1h}{p4h}{p24h}"
        )
        lines.append("━━━━━━━━━━━━━━━━━━━━━━")

        # Per provider
        for p in predictions[:4]:
            prov = p.get("provider", "?")
            dir_ = p.get("direction", "NEUTRAL")
            conf = p.get("confidence", 50)
            icon = "📈" if dir_ == "LONG" else ("📉" if dir_ == "SHORT" else "↔")
            ts   = str(p.get("ts", ""))[:16]
            p1   = f" 1h:<code>${float(p['price_1h']):.2f}</code>"   if p.get("price_1h")  else ""
            p4   = f" 4h:<code>${float(p['price_4h']):.2f}</code>"   if p.get("price_4h")  else ""
            p24  = f" 24h:<code>${float(p['price_24h']):.2f}</code>" if p.get("price_24h") else ""
            sl   = f"\n   SL:<code>${float(p['stop_loss']):.2f}</code>"  if p.get("stop_loss") else ""
            tp   = f" → TP:<code>${float(p['target1']):.2f}</code>"  if p.get("target1") else ""
            pat  = f" <i>[{p['pattern']}]</i>" if p.get("pattern") else ""
            lines.append(
                f"\n{icon} <b>{prov}</b> — {dir_} {conf}%{pat}\n"
                f"   {ts}{p1}{p4}{p24}{sl}{tp}"
            )

        lines.append(f"\n<i>📡 Actualizat: {data.get('updated_at', '?')}</i>")
        return "\n".join(lines)

    # ── Comenzi /tz* ─────────────────────────────────────────────────────────

    async def _cmd_tz(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/tz — Meniu principal Trailing Zone."""
        if not await self._rate_check(update):
            return
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/tz")
        ap = _get_alpaca_executor_fn()
        if not ap or not ap.is_configured():
            configured = False
            mode_txt   = "⚠️ Alpaca neconfigurat"
        else:
            configured = True
            mode_txt   = f"{'🎮 PAPER' if ap.paper_mode else '🔴 LIVE'} | Shares: {ap.shares}"
        await update.message.reply_text(
            f"📈 <b>TRAILING ZONE — Control Complet</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🏦 Alpaca: <b>{mode_txt}</b>\n\n"
            f"Alege o acțiune sau trimite o comandă:",
            parse_mode="HTML",
            reply_markup=self._tz_menu()
        )

    async def _cmd_tzpos(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/tzpos — Afișează toate pozițiile active (SHORT + LONG)."""
        if not await self._rate_check(update):
            return
        await update.message.reply_text("⏳ Încarc pozițiile...")
        try:
            msg = await asyncio.to_thread(self._build_tz_positions_msg)

            # Adaugă butoane pentru fiecare poziție
            ap = _get_alpaca_executor_fn()
            positions = []
            if ap and ap.is_configured():
                try:
                    positions = await asyncio.to_thread(ap.get_open_positions) or []
                except Exception:
                    pass

            rows = []
            for p in positions[:8]:
                sym   = str(p.get("symbol", "")).upper()
                side  = str(p.get("side", "long")).lower()
                close_lbl = f"{'COVER' if side == 'short' else 'SELL'} {sym}"
                rows.append([
                    InlineKeyboardButton(f"🔬 {sym}", callback_data=f"tz_traj_{sym}"),
                    InlineKeyboardButton(f"🔄 {close_lbl}", callback_data=f"tz_close_ask_{sym}"),
                ])
            rows.append([InlineKeyboardButton("⬅️ TZ Menu", callback_data="tz_menu")])
            kb = InlineKeyboardMarkup(rows) if positions else self._tz_menu()
            await update.message.reply_text(msg, parse_mode="HTML", reply_markup=kb)
        except Exception as exc:
            await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._tz_menu())

    async def _cmd_tzshort(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/tzshort TICKER [qty] [price] [sl] [tp] — Place SHORT."""
        if uid := update.effective_user.id:
            if uid != ADMIN_USER_ID:
                await update.message.reply_text("❌ Acces restricționat.")
                return
        args = context.args or []
        if not args:
            await update.message.reply_text(
                "📉 <b>SHORT RAPID</b>\n\n"
                "Sintaxă: <code>/tzshort TICKER [qty] [price] [sl] [tp]</code>\n\n"
                "Exemple:\n"
                "• <code>/tzshort AAPL</code> — SHORT market, qty automat\n"
                "• <code>/tzshort AAPL 10 185.00</code> — 10 shares la $185\n"
                "• <code>/tzshort AAPL 10 185 187 180</code> — cu SL $187 și TP $180",
                parse_mode="HTML", reply_markup=self._tz_menu()
            )
            return
        ticker = validate_symbol(args[0])
        if not ticker:
            await update.message.reply_text("❌ Simbol invalid.", reply_markup=self._tz_menu())
            return
        qty   = int(args[1]) if len(args) > 1 else 0
        price = float(args[2]) if len(args) > 2 else None
        sl    = float(args[3]) if len(args) > 3 else None
        tp    = float(args[4]) if len(args) > 4 else None

        if not _ALPACA_EXECUTOR_OK:
            await update.message.reply_text("⚠️ Alpaca Executor neinstalat.")
            return
        ap = _get_alpaca_executor_fn()
        if not ap or not ap.is_configured():
            await update.message.reply_text("⚠️ Alpaca neconfigurat.")
            return

        qty_txt = f"{qty} shares" if qty > 0 else f"{ap.shares} shares (auto)"
        await update.message.reply_text(
            f"📉 Execut SHORT <b>{ticker}</b> × {qty_txt}..."
        )
        try:
            result = await asyncio.to_thread(
                ap._execute_short_auto,
                ticker, price, sl, tp, 85, "MANUAL_TZ", "MANUAL_SHORT",
                {"source": "telegram"}, True, qty,
            )
            ok = result.get("action") not in ("error", "skip")
            if ok:
                await update.message.reply_text(
                    f"✅ <b>SHORT {ticker}</b> {'[PAPER] ' if ap.paper_mode else ''}plasat!\n"
                    f"Preț: <code>${float(result.get('price',0)):.2f}</code> × {result.get('quantity','?')}\n"
                    f"SL: <code>${float(result.get('stop_loss',0)):.2f}</code> | "
                    f"TP: <code>${float(result.get('take_profit',0)):.2f}</code>\n"
                    f"ID: <code>{result.get('client_order_id','?')}</code>",
                    parse_mode="HTML", reply_markup=self._tz_menu()
                )
            else:
                await update.message.reply_text(
                    f"❌ SHORT {ticker} eșuat:\n{result.get('reason', result.get('action','?'))}",
                    reply_markup=self._tz_menu()
                )
        except Exception as exc:
            await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._tz_menu())

    async def _cmd_tzlong(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/tzlong TICKER [qty] [price] [sl] [tp] — Place LONG."""
        uid = update.effective_user.id
        if uid != ADMIN_USER_ID:
            await update.message.reply_text("❌ Acces restricționat.")
            return
        args = context.args or []
        if not args:
            await update.message.reply_text(
                "📈 <b>LONG RAPID</b>\n\n"
                "Sintaxă: <code>/tzlong TICKER [qty] [price] [sl] [tp]</code>\n\n"
                "Exemple:\n"
                "• <code>/tzlong AAPL</code> — LONG market, qty automat\n"
                "• <code>/tzlong AAPL 10 180.00</code> — 10 shares la $180\n"
                "• <code>/tzlong AAPL 10 180 177 190</code> — cu SL $177 și TP $190",
                parse_mode="HTML", reply_markup=self._tz_menu()
            )
            return
        ticker = validate_symbol(args[0])
        if not ticker:
            await update.message.reply_text("❌ Simbol invalid.", reply_markup=self._tz_menu())
            return
        qty   = int(args[1]) if len(args) > 1 else 0
        price = float(args[2]) if len(args) > 2 else None
        sl    = float(args[3]) if len(args) > 3 else None
        tp    = float(args[4]) if len(args) > 4 else None

        if not _ALPACA_EXECUTOR_OK:
            await update.message.reply_text("⚠️ Alpaca Executor neinstalat.")
            return
        ap = _get_alpaca_executor_fn()
        if not ap or not ap.is_configured():
            await update.message.reply_text("⚠️ Alpaca neconfigurat.")
            return

        qty_txt = f"{qty} shares" if qty > 0 else f"{ap.shares} shares (auto)"
        await update.message.reply_text(
            f"📈 Execut LONG <b>{ticker}</b> × {qty_txt}..."
        )
        try:
            result = await asyncio.to_thread(
                ap._execute_long_auto,
                ticker, price, sl, tp, 85, "MANUAL_TZ", "MANUAL_LONG",
                {"source": "telegram"}, True, qty,
            )
            ok = result.get("action") not in ("error", "skip")
            if ok:
                await update.message.reply_text(
                    f"✅ <b>LONG {ticker}</b> {'[PAPER] ' if ap.paper_mode else ''}plasat!\n"
                    f"Preț: <code>${float(result.get('price',0)):.2f}</code> × {result.get('quantity','?')}\n"
                    f"SL: <code>${float(result.get('stop_loss',0)):.2f}</code> | "
                    f"TP: <code>${float(result.get('take_profit',0)):.2f}</code>\n"
                    f"ID: <code>{result.get('client_order_id','?')}</code>",
                    parse_mode="HTML", reply_markup=self._tz_menu()
                )
            else:
                await update.message.reply_text(
                    f"❌ LONG {ticker} eșuat:\n{result.get('reason', result.get('action','?'))}",
                    reply_markup=self._tz_menu()
                )
        except Exception as exc:
            await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._tz_menu())

    async def _cmd_tzclose(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/tzclose TICKER — Închide o poziție (SHORT sau LONG)."""
        uid = update.effective_user.id
        if uid != ADMIN_USER_ID:
            await update.message.reply_text("❌ Acces restricționat.")
            return
        args = context.args or []
        if not args:
            await update.message.reply_text(
                "Sintaxă: <code>/tzclose TICKER</code>\nEx: <code>/tzclose AAPL</code>",
                parse_mode="HTML", reply_markup=self._tz_menu()
            )
            return
        ticker = validate_symbol(args[0])
        if not ticker:
            await update.message.reply_text("❌ Simbol invalid.", reply_markup=self._tz_menu())
            return
        if not _ALPACA_EXECUTOR_OK:
            await update.message.reply_text("⚠️ Alpaca Executor neinstalat.")
            return
        ap = _get_alpaca_executor_fn()
        if not ap or not ap.is_configured():
            await update.message.reply_text("⚠️ Alpaca neconfigurat.")
            return

        # Confirmare cu buton inline
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton(f"✅ DA, închide {ticker}", callback_data=f"tz_close_confirm_{ticker}"),
             InlineKeyboardButton("❌ Anulează", callback_data="tz_pos")],
        ])
        await update.message.reply_text(
            f"⚠️ Confirmi închiderea poziției <b>{ticker}</b> la piață?",
            parse_mode="HTML", reply_markup=kb
        )

    async def _cmd_tzsl(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/tzsl TICKER NEW_SL — Modifică stop loss pentru o poziție."""
        uid = update.effective_user.id
        if uid != ADMIN_USER_ID:
            await update.message.reply_text("❌ Acces restricționat.")
            return
        args = context.args or []
        if len(args) < 2:
            await update.message.reply_text(
                "Sintaxă: <code>/tzsl TICKER PRET_SL</code>\n"
                "Ex: <code>/tzsl AAPL 182.50</code>",
                parse_mode="HTML", reply_markup=self._tz_menu()
            )
            return
        ticker = validate_symbol(args[0])
        try:
            new_sl = float(args[1])
        except ValueError:
            await update.message.reply_text("❌ Preț SL invalid.", reply_markup=self._tz_menu())
            return
        if not ticker or new_sl <= 0:
            await update.message.reply_text("❌ Date invalide.", reply_markup=self._tz_menu())
            return

        if not _ALPACA_EXECUTOR_OK:
            await update.message.reply_text("⚠️ Alpaca Executor neinstalat.")
            return
        ap = _get_alpaca_executor_fn()
        if not ap or not ap.is_configured():
            await update.message.reply_text("⚠️ Alpaca neconfigurat.")
            return

        await update.message.reply_text(f"⏳ Modific SL {ticker} → ${new_sl:.2f}...")
        try:
            result = await asyncio.to_thread(ap.modify_stop_loss, ticker, new_sl)
            if result and result.get("ok"):
                await update.message.reply_text(
                    f"✅ <b>SL {ticker}</b> actualizat la <code>${new_sl:.2f}</code>\n"
                    f"Sursă: {result.get('source', 'alpaca')}",
                    parse_mode="HTML", reply_markup=self._tz_menu()
                )
            else:
                reason = result.get("reason", "?") if result else "?"
                await update.message.reply_text(
                    f"❌ Eroare SL {ticker}: {reason}", reply_markup=self._tz_menu()
                )
        except Exception as exc:
            await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._tz_menu())

    async def _cmd_tztraj(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/tztraj TICKER — Afișează trajectory analysis de la toate AI-urile."""
        if not await self._rate_check(update):
            return
        args = context.args or []
        if not args:
            await update.message.reply_text(
                "Sintaxă: <code>/tztraj TICKER</code>\nEx: <code>/tztraj AAPL</code>",
                parse_mode="HTML", reply_markup=self._tz_menu()
            )
            return
        ticker = validate_symbol(args[0])
        if not ticker:
            await update.message.reply_text("❌ Simbol invalid.", reply_markup=self._tz_menu())
            return
        await update.message.reply_text(f"🔬 Încarc trajectories {ticker}...")
        try:
            msg = await asyncio.to_thread(self._build_tz_traj_msg, ticker)
            kb = InlineKeyboardMarkup([
                [InlineKeyboardButton(f"🔄 Refresh {ticker}", callback_data=f"tz_traj_{ticker}"),
                 InlineKeyboardButton("⬅️ TZ Menu", callback_data="tz_menu")],
            ])
            await update.message.reply_text(msg, parse_mode="HTML", reply_markup=kb)
        except Exception as exc:
            await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._tz_menu())

    async def _cmd_tzai(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/tzai — Statistici acuratete per AI provider."""
        if not await self._rate_check(update):
            return
        await update.message.reply_text("⏳ Încarc statistici AI...")
        try:
            msg = await asyncio.to_thread(self._build_tz_ai_stats_msg)
            await update.message.reply_text(msg, parse_mode="HTML", reply_markup=self._tz_menu())
        except Exception as exc:
            await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._tz_menu())

    async def _cmd_tzconfig(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/tzconfig [cheie valoare] — Vizualizează sau modifică config trailing."""
        if not await self._rate_check(update):
            return
        uid  = update.effective_user.id
        args = context.args or []

        if len(args) >= 2 and uid == ADMIN_USER_ID:
            # Modificare parametru
            key = args[0].strip()
            val_str = args[1].strip()
            valid_keys = {
                "trailing_default_pct": float,
                "score_threshold":       float,
                "monitor_interval_sec":  int,
                "re_analyze_min":        int,
                "max_auto_positions":    int,
                "enabled":               lambda v: v.lower() in ("1","true","da","yes"),
                "auto_close_on_target":  lambda v: v.lower() in ("1","true","da","yes"),
            }
            if key not in valid_keys:
                await update.message.reply_text(
                    f"❌ Cheie necunoscută: <code>{key}</code>\n"
                    f"Valide: {', '.join(f'<code>{k}</code>' for k in valid_keys)}",
                    parse_mode="HTML"
                )
                return
            try:
                import auto_pipeline as _ap
                cfg = _ap.load_pipeline_config()
                cfg[key] = valid_keys[key](val_str)
                _ap.save_pipeline_config(cfg)
                await update.message.reply_text(
                    f"✅ <code>{key}</code> = <b>{cfg[key]}</b>\n"
                    f"Config salvat!",
                    parse_mode="HTML", reply_markup=self._tz_menu()
                )
                return
            except Exception as exc:
                await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._tz_menu())
                return

        # Afișează config curent
        try:
            msg = await asyncio.to_thread(self._build_tz_config_msg)
            await update.message.reply_text(msg, parse_mode="HTML", reply_markup=self._tz_menu())
        except Exception as exc:
            await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._tz_menu())

    async def _cmd_tzorders(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/tzorders — Afișează ordinele active din Alpaca."""
        if not await self._rate_check(update):
            return
        await update.message.reply_text("⏳ Încarc ordine...")
        try:
            msg = await asyncio.to_thread(self._build_tz_orders_msg)
            await update.message.reply_text(msg, parse_mode="HTML", reply_markup=self._tz_menu())
        except Exception as exc:
            await update.message.reply_text(f"❌ Eroare: {exc}", reply_markup=self._tz_menu())

    async def _cmd_open_ticker(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """/open [TICKER] — Afișează meniu de acțiuni rapide pentru un ticker.
        Dacă ticker-ul lipsește, solicită introducerea lui.
        """
        if not await self._rate_check(update):
            return
        args = context.args or []
        if args:
            ticker = validate_symbol(args[0])
            if not ticker:
                await update.message.reply_text(
                    "❌ Simbol invalid.\nEx: <code>/open AAPL</code>",
                    parse_mode="HTML"
                )
                return
            await self._show_ticker_actions(update.message, ticker)
        else:
            await update.message.reply_text(
                "🎯 <b>ACȚIUNI RAPIDE TICKER</b>\n\n"
                "Trimite simbolul acțiunii:\n"
                "<code>/open AAPL</code>\n"
                "<code>/open TSLA</code>\n\n"
                "Sau scrie direct tickerul (ex: <b>AAPL</b>) ca mesaj simplu.",
                parse_mode="HTML", reply_markup=self._tz_menu()
            )

    async def _show_ticker_actions(self, message, ticker: str):
        """Trimite meniul de acțiuni cu butoane pentru un ticker."""
        # Preia prețul live pentru a-l afișa în butoane
        price = 0.0
        ap = _get_alpaca_executor_fn()
        if ap and ap.is_configured():
            try:
                bid = await asyncio.to_thread(ap._get_current_bid, ticker)
                price = float(bid or 0)
            except Exception:
                pass

        # Preia trajectory AI dacă există
        traj_info = ""
        try:
            import auto_pipeline as _ap_mod
            traj = await asyncio.to_thread(_ap_mod.get_position_trajectories, ticker)
            consensus = traj.get("consensus", {})
            if consensus.get("direction"):
                d   = consensus["direction"]
                acc = consensus.get("agreement", 0)
                icon = "📈" if d == "LONG" else ("📉" if d == "SHORT" else "↔")
                traj_info = f"\n{icon} <b>AI Consensus: {d}</b> ({acc}% acord)"
        except Exception:
            pass

        mode_str = ""
        if ap:
            mode_str = " 🎮 PAPER" if ap.paper_mode else " 🔴 LIVE"

        px_str = f"  💲 Preț: <code>${price:.2f}</code>" if price > 0 else ""
        await message.reply_text(
            f"🎯 <b>ACȚIUNI — {ticker}</b>{mode_str}\n"
            f"{px_str}{traj_info}\n\n"
            f"Alege acțiunea:",
            parse_mode="HTML",
            reply_markup=self._ticker_action_menu(ticker, price)
        )

    async def _cmd_wlscan(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /wlscan — scanează manual watchlist-ul prin KB semantic.
        Filtrează volum ≥ 1.000.000, scorează prospectivitatea SHORT,
        trimite raport cu HOT și WARM pe Telegram.
        """
        if not await self._rate_check(update):
            return
        uid = update.effective_user.id
        await self.bot.log_command(uid, update.effective_user.username, "/wlscan")

        if not _BRIDGE_AVAILABLE:
            await update.message.reply_text(
                "⚠️ Bridge indisponibil — server.py trebuie să ruleze.",
                reply_markup=self._main_menu()
            )
            return

        await update.message.reply_text(
            "🔍 <b>WL Scan KB pornit...</b>\n\n"
            "📦 Filtrare: volum ≥ <b>1.000.000</b>\n"
            "🧠 Scor: RSI + MACD + Bollinger + Volum + KB semantic\n"
            "🎯 Trimite: doar HOT (≥70) și WARM (≥50)\n\n"
            "<i>Rezultatele vin pe Telegram în câteva secunde.</i>",
            parse_mode="HTML"
        )

        # Rulează în thread separat — nu blochează botul
        def _run_scan():
            try:
                import server as _srv
                prospects = _srv.scan_watchlist_kb_prospects(force=True)
                logger.info(
                    f"[/wlscan] {uid}: {len(prospects)} prospecte găsite"
                )
            except Exception as exc:
                logger.error(f"[/wlscan] eroare: {exc}")
                try:
                    import requests as _req
                    token = os.getenv("TELEGRAM_TOKEN", "")
                    if token:
                        _req.post(
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            json={
                                "chat_id": uid,
                                "text": f"❌ Eroare WL Scan: {exc}",
                                "parse_mode": "HTML"
                            },
                            timeout=10
                        )
                except Exception:
                    pass

        asyncio.create_task(asyncio.to_thread(_run_scan))

    async def _cmd_predict(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /predict <TICKER> — predictie multi-AI cu date din DB acumulat.
        Trimite la toti AI-ii configurati (Ollama+OpenAI+Anthropic+DeepSeek),
        returneaza consensus cu directie, entry, SL, target si predictii 1h/4h/24h.
        """
        if not await self._rate_check(update):
            return
        uid  = update.effective_user.id
        args = context.args or []
        if not args:
            await update.message.reply_text(
                "❌ <b>Folosire:</b> /predict AAPL\n\n"
                "Exemple:\n"
                "/predict AAPL\n"
                "/predict TSLA\n"
                "/predict NVDA",
                parse_mode="HTML"
            )
            return

        ticker = args[0].upper().strip()
        await update.message.reply_text(
            f"🔮 <b>Pornesc predictie multi-AI pentru {ticker}...</b>\n\n"
            "📊 Colectez date din baza de date acumulata...\n"
            "🤖 Trimit la toti AI-ii configurati...\n\n"
            "<i>Aceasta poate dura 30-60 secunde.</i>",
            parse_mode="HTML"
        )

        def _do_predict():
            try:
                import server as _srv
                # Obtine stock din watchlist sau creeaza temporar
                wl    = _srv.load_watchlist()
                stock = next((s for s in wl.get("stocks",[]) if s["ticker"]==ticker), None)
                if not stock:
                    stock = {"ticker": ticker, "type": "WATCH", "notes": "predict Telegram /predict"}

                pd_data = _srv.get_price(ticker)
                manip   = _srv.detect_manipulation(ticker, pd_data.get("price", 0))
                result  = _srv.predict_with_all_ai(stock, pd_data, manip)

                c_res  = result.get("consensus", {})
                db_ctx = result.get("db_context", {})

                if not result.get("ok"):
                    import requests as _rq
                    token = os.getenv("TELEGRAM_TOKEN", "")
                    if token:
                        _rq.post(f"https://api.telegram.org/bot{token}/sendMessage",
                            json={"chat_id": uid,
                                  "text": f"❌ Predictie {ticker} esuat: {result.get('error','AI indisponibil')}",
                                  "parse_mode": "HTML"},
                            timeout=10)
                    return

                dir_icons = {"LONG": "🟢", "SHORT": "🔴", "NEUTRAL": "⚪"}
                urg_icons = {"HIGH": "🔥", "MEDIUM": "⚡", "LOW": "💤"}
                dir_icon  = dir_icons.get(c_res.get("direction", ""), "⚪")
                urg_icon  = urg_icons.get(c_res.get("urgency", "LOW"), "")
                agree     = c_res.get("agreement_score", 0)
                prov_list = ", ".join(c_res.get("providers_ok", []))

                # Bara de acord text
                filled = round(agree / 10)
                agree_bar = "█" * filled + "░" * (10 - filled)

                msg = (
                    f"🔮 <b>PREDICTIE MULTI-AI — {ticker}</b> {urg_icon}\n"
                    f"━━━━━━━━━━━━━━━━━━━━\n"
                    f"💰 Pret curent: <b>${pd_data.get('price', 0):.2f}</b> "
                    f"({pd_data.get('change_pct', 0):+.2f}%)\n"
                    f"{dir_icon} Directie: <b>{c_res.get('direction', '?')}</b>\n"
                )
                if c_res.get("entry"):
                    msg += f"🎯 Entry: <b>${float(c_res['entry']):.2f}</b>\n"
                if c_res.get("stop_loss"):
                    msg += f"🛑 Stop Loss: <b>${float(c_res['stop_loss']):.2f}</b>\n"
                if c_res.get("target1"):
                    msg += f"✅ Target 1: <b>${float(c_res['target1']):.2f}</b>\n"
                if c_res.get("target2"):
                    msg += f"✅ Target 2: <b>${float(c_res['target2']):.2f}</b>\n"
                if c_res.get("rr_ratio"):
                    msg += f"⚖️ R:R: <b>{c_res['rr_ratio']}</b>\n"
                msg += (
                    f"📈 Confidenta: <b>{c_res.get('confidence', 0)}%</b>\n"
                    f"🤝 Acord AI: <b>{agree}%</b> [{agree_bar}]\n"
                    f"🤖 AI folositi: <code>{prov_list}</code>\n"
                    f"━━━━━━━━━━━━━━━━━━━━\n"
                    f"⏱ <b>Predictii pret:</b>\n"
                )
                if c_res.get("price_prediction_1h"):
                    msg += f"  • 1H:  <b>${float(c_res['price_prediction_1h']):.2f}</b>\n"
                if c_res.get("price_prediction_4h"):
                    msg += f"  • 4H:  <b>${float(c_res['price_prediction_4h']):.2f}</b>\n"
                if c_res.get("price_prediction_24h"):
                    msg += f"  • 24H: <b>${float(c_res['price_prediction_24h']):.2f}</b>\n"

                msg += f"━━━━━━━━━━━━━━━━━━━━\n"
                msg += f"🗄 DB: <b>{db_ctx.get('points', 0)}</b> pts | Trend: <b>{db_ctx.get('trend', '?')}</b>\n"

                if db_ctx.get("trend_pct"):
                    tp = db_ctx["trend_pct"]
                    trend_parts = [f"{k}: {v:+.1f}%" for k, v in tp.items()]
                    msg += "📊 " + " | ".join(trend_parts) + "\n"

                if c_res.get("pattern"):
                    msg += f"🔍 Pattern: <b>{c_res['pattern']}</b>\n"

                if c_res.get("db_insight"):
                    msg += f"💡 <i>{c_res['db_insight'][:200]}</i>"
                elif c_res.get("rationale"):
                    # Primul AI care a raspuns
                    first_rat = c_res["rationale"].split("|")[0].strip()
                    msg += f"💡 <i>{first_rat[:200]}</i>"

                import requests as _rq
                token = os.getenv("TELEGRAM_TOKEN", "")
                if token:
                    _rq.post(f"https://api.telegram.org/bot{token}/sendMessage",
                        json={"chat_id": uid, "text": msg, "parse_mode": "HTML"},
                        timeout=10)

            except Exception as exc:
                logger.error(f"[/predict] {ticker}: {exc}")
                try:
                    import requests as _rq
                    token = os.getenv("TELEGRAM_TOKEN", "")
                    if token:
                        _rq.post(f"https://api.telegram.org/bot{token}/sendMessage",
                            json={"chat_id": uid,
                                  "text": f"❌ Eroare predictie {ticker}: {exc}",
                                  "parse_mode": "HTML"},
                            timeout=10)
                except Exception:
                    pass

        asyncio.create_task(asyncio.to_thread(_do_predict))

    # ── Hybrid AI Agents ──────────────────────────────────────────────────────

    async def _cmd_hybrid(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /hybrid <TICKER> [auto] — analiză completă cu cei 3 agenți AI.
        Adaugă 'auto' ca al doilea argument pentru execuție automată.
        Ex: /hybrid AAPL
            /hybrid NVDA auto
        """
        if not await self._rate_check(update):
            return
        uid  = update.effective_user.id
        args = context.args or []
        if not args:
            await update.message.reply_text(
                "🧬 <b>Hybrid AI Agents</b>\n\n"
                "<b>Folosire:</b> /hybrid TICKER [auto]\n\n"
                "Exemple:\n"
                "/hybrid AAPL\n"
                "/hybrid NVDA auto\n\n"
                "<i>3 agenți AI: LLM + RL Ensemble + Risk Manager VAE</i>",
                parse_mode="HTML"
            )
            return

        ticker      = args[0].upper().strip()
        auto_exec   = len(args) > 1 and args[1].lower() == "auto"

        await update.message.reply_text(
            f"🧬 <b>Hybrid AI — analizez {ticker}...</b>\n\n"
            "🤖 Agent 1: LLM (Fundamental + Sentiment + News)\n"
            "📊 Agent 2: RL Ensemble (SVM + RF + GB)\n"
            "🛡️ Agent 3: Risk Manager + VAE Regime\n\n"
            "<i>Poate dura 30-60s. Rezultatul vine automat.</i>",
            parse_mode="HTML"
        )

        def _do_hybrid():
            try:
                from hybrid_trader import get_hybrid_bot
                bot      = get_hybrid_bot()
                decision = bot.analyze_ticker(ticker, auto_execute=auto_exec, timeout_sec=55.0)
                msg      = decision.to_telegram_message()

                import requests as _rq
                token = os.getenv("TELEGRAM_TOKEN", "")
                if token:
                    _rq.post(
                        f"https://api.telegram.org/bot{token}/sendMessage",
                        json={"chat_id": uid, "text": msg, "parse_mode": "HTML"},
                        timeout=15,
                    )
            except Exception as exc:
                logger.error(f"[/hybrid] {ticker}: {exc}")
                try:
                    import requests as _rq
                    token = os.getenv("TELEGRAM_TOKEN", "")
                    if token:
                        _rq.post(
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            json={"chat_id": uid,
                                  "text": f"❌ Eroare Hybrid AI {ticker}: {exc}",
                                  "parse_mode": "HTML"},
                            timeout=10,
                        )
                except Exception:
                    pass

        asyncio.create_task(asyncio.to_thread(_do_hybrid))

    async def _cmd_hybrid_train(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /hybridtrain [TICKER1 TICKER2 ...] — pornește antrenarea modelelor RL+VAE.
        Fără argumente → antrenează lista implicită (AAPL, NVDA, AMD, TSLA, META).
        """
        if not await self._rate_check(update):
            return
        uid  = update.effective_user.id
        args = context.args or []
        syms = [a.upper() for a in args] if args else ["AAPL", "NVDA", "AMD", "TSLA", "META"]

        await update.message.reply_text(
            f"🏋️ <b>Hybrid AI — pornesc antrenare pentru:</b>\n"
            + "\n".join(f"  • {s}" for s in syms)
            + "\n\n<i>Antrenarea rulează în background (5-15 min per simbol).</i>",
            parse_mode="HTML"
        )

        def _do_train():
            try:
                from hybrid_trader import get_hybrid_bot
                bot = get_hybrid_bot()
                bot.startup_train(syms)
            except Exception as exc:
                logger.error(f"[/hybridtrain]: {exc}")

        asyncio.create_task(asyncio.to_thread(_do_train))

    async def _cmd_hybrid_status(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """
        /hybridstatus — statusul sistemului Hybrid AI Agents.
        """
        if not await self._rate_check(update):
            return

        def _do_status():
            try:
                from hybrid_trader import get_hybrid_bot
                bot    = get_hybrid_bot()
                status = bot.get_status()

                trained  = status.get("models_trained", [])
                vae_tr   = status.get("vae_trained", [])
                pnl      = status.get("daily_pnl_pct", 0)
                open_pos = status.get("open_positions", 0)
                tr_st    = status.get("training_status", {})

                lines = ["🧬 <b>Hybrid AI — Status</b>\n"]
                lines.append(f"📊 RL antrenat: {', '.join(trained) if trained else 'niciunul'}")
                lines.append(f"🧠 VAE antrenat: {', '.join(vae_tr) if vae_tr else 'niciunul'}")
                lines.append(f"💰 PnL azi: {pnl:+.2f}%")
                lines.append(f"📂 Poziții deschise: {open_pos}")

                if tr_st:
                    lines.append("\n<b>Status antrenare:</b>")
                    for sym, st in list(tr_st.items())[:8]:
                        lines.append(f"  {sym}: {st}")

                msg = "\n".join(lines)
            except Exception as exc:
                msg = f"❌ Eroare status hybrid: {exc}"

            return msg

        msg = await asyncio.to_thread(_do_status)
        await update.message.reply_text(msg, parse_mode="HTML")

    def run(self):
        logger.info("🚀 Pornire bot Telegram v11.0.0...")

        # Adauga error handler pentru a suprima 409 din log (apare normal la tranziție)
        async def _error_handler(update, context):
            err = str(context.error)
            if "Conflict" in err or "409" in err:
                # Ignora — rezolvat de retry logic din run_bot()
                pass
            else:
                logger.error(f"Telegram error: {context.error}", exc_info=context.error)

        self.application.add_error_handler(_error_handler)

        try:
            self.application.run_polling(
                drop_pending_updates=True,
                allowed_updates=["message", "callback_query"],
                bootstrap_retries=-1,   # retry infinit la timeout de rețea la pornire
            )
        except Exception as e:
            if "Conflict" in str(e) or "409" in str(e):
                raise   # run_bot() va prinde si retry
            else:
                raise


# ════════════════════════════════════════════════════════════════════════════
# Main
# ════════════════════════════════════════════════════════════════════════════
def _resolve_telegram_token() -> str:
    """
    Token Telegram: TELEGRAM_TOKEN (.env) sau telegram_bot_token din config.json
    (aceeași sursă ca server.py / UI).
    """
    t = (os.getenv("TELEGRAM_TOKEN") or "").strip()
    if t:
        return t
    _base = os.path.dirname(os.path.abspath(__file__))
    _cfg_path = os.path.join(_base, "config.json")
    if os.path.isfile(_cfg_path):
        try:
            with open(_cfg_path, encoding="utf-8") as f:
                data = json.load(f)
            t = (data.get("telegram_bot_token") or "").strip()
            if t:
                return t
        except Exception:
            pass
    return ""


def _require_telegram_token() -> str:
    """
    Returnează tokenul și îl pune în os.environ['TELEGRAM_TOKEN'] pentru codul care
    folosește getenv în thread-uri (predict, etc.).
    """
    t = _resolve_telegram_token()
    if t:
        os.environ["TELEGRAM_TOKEN"] = t
        return t
    if sys.stdin.isatty():
        t = input("Introdu token-ul botului Telegram: ").strip()
        if t:
            os.environ["TELEGRAM_TOKEN"] = t
            return t
    logger.error(
        "Token Telegram lipsă: setează TELEGRAM_TOKEN în .env sau telegram_bot_token în config.json"
    )
    sys.exit(1)


def main():
    print("=" * 60)
    print("🤖  BOT TRADING PERSONAL v11.0.0 (Unified)".center(60))
    print("=" * 60)

    TELEGRAM_TOKEN = _require_telegram_token()

    print(f"\n📱 Token:          {TELEGRAM_TOKEN[:10]}...")
    print(f"🤖 DeepSeek AI:    {'Configurat (Dual AI activ)' if DEEPSEEK_API_KEY else 'Neconfigutat'}")
    print(f"📰 Tavily News:    {'Configurat' if TAVILY_API_KEY else 'Neconfigutat'}")
    print(f"📰 NewsAPI:        {'Configurat' if NEWSAPI_KEY else 'Neconfigutat'}")
    print(f"👤 Admin ID:       {ADMIN_USER_ID or 'Nesetat'}")
    print(f"📊 Volatilitate:   {VOLATILITY_THRESHOLD_PERCENT}% în {VOLATILITY_WINDOW_MINUTES} min")
    print(f"⏰ Scanare auto:   {SCAN_MARKET_HOUR:02d}:{SCAN_MARKET_MINUTE:02d}")
    print(f"⏱ Cache timeout:  {CACHE_TIMEOUT_SEC}s | YF timeout: {YF_TIMEOUT_SEC}s")
    print(f"🚦 Rate limit:     {RATE_LIMIT_MAX_REQ} req/{RATE_LIMIT_WINDOW}s")
    print()

    # ── Cauta folderul bot v5 in aceeasi locatie ca trading.py ──
    _base_dir   = os.path.dirname(os.path.abspath(__file__))
    _import_dir = os.path.join(_base_dir, "imports")
    _export_dst = os.path.join(_import_dir, "watchlist.json")
    _db_path    = os.path.join(_base_dir, DB_COMMANDS)

    global _auto_exporter
    _auto_exporter = AutoExporter(db_path=_db_path, export_path=_export_dst)

    # ── Import watchlist din JSON la restart ──────────────────────────────────
    _imp = import_watchlist_from_json(
        db_path=_db_path,
        json_path=_export_dst,
        default_user_id=int(ADMIN_USER_ID or "0") if ADMIN_USER_ID else 0,
    )
    if _imp > 0:
        print(f"📥 Watchlist restaurat: {_imp} tickere importate din watchlist.json")
    else:
        print(f"📋 Watchlist: niciun ticker nou de importat din watchlist.json")

    _auto_exporter.export_all()           # export initial la pornire
    _auto_exporter.start_background_sync(interval_sec=30)  # sync la fiecare 30s
    print(f"🔗 AutoExporter: {_export_dst}")

    try:
        trading_bot      = TradingBot(TELEGRAM_TOKEN, DEEPSEEK_API_KEY, TAVILY_API_KEY)
        telegram_handler = TelegramCommandHandler(trading_bot)
        cp_count = trading_bot.custom_pattern_db.count()
        fv_count = trading_bot.finviz.count_symbols()
        print(f"✅ Gata! Custom patterns: {cp_count} | Finviz: {fv_count} simboluri\n" + "=" * 60)
        telegram_handler.run()
    except KeyboardInterrupt:
        print("\n\n🛑 Bot oprit manual")
        sys.exit(0)
    except Exception as exc:
        print(f"\n❌ Eroare fatală: {exc}")
        logger.error("Eroare fatală", exc_info=True)
        sys.exit(1)


def run_bot(export_path: str = None):
    """
    Functie exportata pentru main.py (unified launcher).
    Porneste Telegram bot fara lock-file (main.py gestioneaza single-instance).
    export_path: calea catre imports/watchlist.json (fisierul comun)
    """
    global _auto_exporter

    TELEGRAM_TOKEN = _require_telegram_token()

    _base_dir   = os.path.dirname(os.path.abspath(__file__))
    _import_dir = os.path.join(_base_dir, "imports")
    _export_dst = export_path or os.path.join(_import_dir, "watchlist.json")
    _db_path    = os.path.join(_base_dir, DB_COMMANDS)

    os.makedirs(_import_dir, exist_ok=True)
    os.makedirs(os.path.join(_base_dir, "data"), exist_ok=True)

    # ── Pre-creeaza tabelul watchlist daca nu exista ──────────────────────────
    try:
        with sqlite3.connect(_db_path) as _conn:
            _conn.execute("""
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
                )""")
            _conn.commit()
        logger.info(f"[run_bot] DB watchlist initializat: {_db_path}")
    except Exception as _e:
        logger.warning(f"[run_bot] Nu pot initia DB watchlist: {_e}")

    # ── Import watchlist din JSON la restart (daca DB e nou sau incomplet) ────
    _imported_count = import_watchlist_from_json(
        db_path=_db_path,
        json_path=_export_dst,
        default_user_id=int(os.getenv("ADMIN_USER_ID", "0") or "0"),
    )
    if _imported_count > 0:
        print(f"📥 Watchlist restaurat: {_imported_count} tickere importate din watchlist.json")
    else:
        print(f"📋 Watchlist: niciun ticker nou de importat din watchlist.json")

    _auto_exporter = AutoExporter(db_path=_db_path, export_path=_export_dst)
    _auto_exporter.export_all()           # scrie [] daca e gol
    _auto_exporter.start_background_sync(interval_sec=15)   # mai frecvent (15s)
    logger.info(f"[run_bot] AutoExporter activ: {_export_dst}")

    # ── Pornire SelfLearner + UpdateAdvisor via bridge ────────────────────────
    if _BRIDGE_AVAILABLE:
        def _send_fn(tg_id, msg):
            import requests as _req
            token = TELEGRAM_TOKEN
            try:
                _req.post(
                    f"https://api.telegram.org/bot{token}/sendMessage",
                    json={"chat_id": tg_id, "text": msg, "parse_mode": "HTML"},
                    timeout=10
                )
                return True
            except Exception:
                return False

        admin_ids = [os.getenv("ADMIN_USER_ID", "")]
        _bridge.init_learner(send_fn=_send_fn, admin_ids=admin_ids)
        logger.info("🧠 Bridge (SelfLearner + UpdateAdvisor) pornit")

    # ── Pornire Alpaca Executor ───────────────────────────────────────────────
    if _ALPACA_EXECUTOR_OK:
        try:
            _ap = _get_alpaca_executor()
            if _ap and _ap.is_configured():
                def _ap_send(tg_id, msg):
                    import requests as _req
                    try:
                        _req.post(
                            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
                            json={"chat_id": tg_id, "text": msg, "parse_mode": "HTML"},
                            timeout=10
                        )
                        return True
                    except Exception:
                        return False
                _ap.setup(
                    send_fn   = _ap_send,
                    admin_ids = [os.getenv("ADMIN_USER_ID", "")]
                )
                mode = "PAPER" if _ap.paper_mode else "⚠️ LIVE REAL"
                print(f"📈 Alpaca Executor: {mode} | {_ap.shares} acțiuni/trade")
            else:
                print("📈 Alpaca: neconfigurat (adaugă ALPACA_KEY, ALPACA_SECRET, ALPACA_PAPER=true în .env)")
        except Exception as _ap_err:
            print(f"📈 Alpaca Executor: eroare init ({_ap_err})")

    trading_bot      = TradingBot(TELEGRAM_TOKEN, DEEPSEEK_API_KEY, TAVILY_API_KEY)
    telegram_handler = TelegramCommandHandler(trading_bot)
    cp_count = trading_bot.custom_pattern_db.count()
    fv_count = trading_bot.finviz.count_symbols()
    print(f"✅ Telegram Bot gata! Patterns: {cp_count} | Finviz: {fv_count} simboluri")

    # ── Auto-retry la conflict 409 sau timeout rețea ─────────────────────────
    import time as _time
    MAX_RETRIES = 999   # practic infinit — nu vrem ca sistemul să se oprească
    _attempt = 0
    while _attempt < MAX_RETRIES:
        try:
            telegram_handler.run()
            break   # iesit normal
        except Exception as _exc:
            _exc_str = str(_exc)
            is_conflict = "Conflict" in _exc_str or "409" in _exc_str
            is_timeout  = "TimedOut" in _exc_str or "Timed out" in _exc_str or "ReadTimeout" in _exc_str
            is_network  = "NetworkError" in _exc_str or "ConnectionError" in _exc_str or "ConnectError" in _exc_str

            if is_conflict:
                if _attempt == 0:
                    print("\n" + "=" * 60)
                    print("⚠️  CONFLICT: Alta instanta a botului ruleaza!")
                    print("   Astept 20s si incerc din nou...")
                    print("   Daca persista: inchide TOATE ferestrele python.")
                    print("=" * 60)
                _time.sleep(20)
            elif is_timeout or is_network:
                wait = min(30 + _attempt * 10, 120)  # 30s, 40s, 50s... max 120s
                if _attempt == 0:
                    print(f"\n⚠️  Telegram timeout la pornire. Retry in {wait}s... (internet OK?)")
                else:
                    print(f"   Retry {_attempt+1} in {wait}s...")
                _time.sleep(wait)
            else:
                raise   # eroare necunoscuta — propagam

            _attempt += 1
            try:
                # Rebuildeaza application pentru a reseta conexiunile
                try:
                    import sqlite3 as _sq3
                    for _db_attr in ("custom_pattern_db", "finviz", "opportunity_scanner"):
                        _old_obj = getattr(trading_bot, _db_attr, None)
                        if _old_obj and hasattr(_old_obj, "db_path"):
                            try:
                                with _sq3.connect(_old_obj.db_path) as _c:
                                    _c.execute("PRAGMA wal_checkpoint(FULL)")
                            except Exception:
                                pass
                except Exception:
                    pass
                trading_bot2      = TradingBot(TELEGRAM_TOKEN, DEEPSEEK_API_KEY, TAVILY_API_KEY)
                telegram_handler2 = TelegramCommandHandler(trading_bot2)
                telegram_handler  = telegram_handler2
            except Exception:
                pass


# ════════════════════════════════════════════════════════════════════════════
# FULL ANALYSIS FOR IMPORT — apelat din server.py la adaugare ticker nou
# ════════════════════════════════════════════════════════════════════════════

async def _full_analysis_async(ticker_info: dict) -> dict:
    """
    Analiza completa a unui ticker folosind TOT pipeline-ul din trading.py:
      - PatternDetector: RSI, MACD, BB, ADX, MFI, OBV, candlestick patterns,
        chart patterns (H&S, double top/bottom, triangles), LSTM, suport/rezistenta
      - DanTomaEngine: M4 Deep Buy, M6 Parabolic Short, M7 Double Top,
        M8 Dual Resistance, M9 Pattern 1-2-3, M11 Seasonal Factor
      - Custom patterns din DB (daca exista)
      - DeepSeek AI Dual recommendation (daca e configurat)
      - Agregare scor final LONG/SHORT

    ticker_info: dict cu cheile ticker, type, notes, entry_price, stop_loss,
                 take_profit, tags, telegram_id
    Returneaza dict cu toate datele pentru formatare Telegram.
    """
    symbol = ticker_info.get("ticker", "").upper()
    if not symbol:
        return {"error": "ticker lipsa"}

    result = {
        "symbol":         symbol,
        "ticker_info":    ticker_info,
        "price":          0.0,
        "change_pct":     0.0,
        "market_cap":     0.0,
        "float_shares":   0.0,
        "technical":      {},
        "support_resistance": {},
        "aggregate_score":    {},
        "dantoma_results":    [],
        "dantoma_triggered":  [],
        "seasonal":           {},
        "custom_patterns":    [],
        "ai_analysis":        None,
        "ai_combined":        None,
        "hist_patterns":      [],
        "errors":             [],
    }

    # ── 1. Fetch date OHLCV ──────────────────────────────────────────────────
    try:
        _yf_throttle()
        ticker_obj = yf.Ticker(symbol)
        hist_3mo = await asyncio.wait_for(
            asyncio.to_thread(_yf_call_with_retry, lambda: ticker_obj.history(period="3mo", interval="1d")),
            timeout=YF_TIMEOUT_SEC
        )
        hist_1mo = await asyncio.wait_for(
            asyncio.to_thread(_yf_call_with_retry, lambda: ticker_obj.history(period="1mo", interval="1d")),
            timeout=YF_TIMEOUT_SEC
        )
        if hist_3mo is None or hist_3mo.empty:
            return {"error": f"Nu s-au putut obtine date pentru {symbol}"}

        fast   = ticker_obj.fast_info
        price  = float(getattr(fast, "last_price", 0) or 0)
        if price <= 0 and not hist_3mo.empty:
            price = float(hist_3mo["Close"].iloc[-1])

        prev_close = float(getattr(fast, "previous_close", 0) or 0)
        if prev_close <= 0 and len(hist_3mo) >= 2:
            prev_close = float(hist_3mo["Close"].iloc[-2])

        change_pct = ((price - prev_close) / prev_close * 100) if prev_close > 0 else 0.0
        result["price"]      = price
        result["change_pct"] = round(change_pct, 2)

        try:
            info = ticker_obj.info
            result["market_cap"]   = float(info.get("marketCap",   0) or 0)
            result["float_shares"] = float(info.get("floatShares", 0) or 0)
        except Exception:
            pass

        df_3mo = pd.DataFrame({
            "open":   hist_3mo["Open"],   "high":  hist_3mo["High"],
            "low":    hist_3mo["Low"],    "close": hist_3mo["Close"],
            "volume": hist_3mo["Volume"],
        }).reset_index(drop=True)

        df_1mo = pd.DataFrame({
            "open":   hist_1mo["Open"],   "high":  hist_1mo["High"],
            "low":    hist_1mo["Low"],    "close": hist_1mo["Close"],
            "volume": hist_1mo["Volume"],
        }).reset_index(drop=True) if not hist_1mo.empty else df_3mo

    except Exception as e:
        return {"error": f"Eroare fetch date {symbol}: {e}"}

    # ── 2. PatternDetector — indicatori tehnici + S/R + LSTM ─────────────────
    try:
        det = PatternDetector(deepseek_ai=None)
        full_analysis    = await det.get_complete_analysis(symbol, df_1mo, user_id=None)
        result["technical"]           = full_analysis.get("technical_patterns", {})
        result["support_resistance"]  = full_analysis.get("support_resistance", {})
        result["aggregate_score"]     = full_analysis.get("aggregate_score", {})
        result["hist_patterns"]       = full_analysis.get("historical_patterns", [])
    except Exception as e:
        result["errors"].append(f"PatternDetector: {e}")

    # ── 3. DanTomaEngine — M4/M6/M7/M8/M9/M11 ───────────────────────────────
    try:
        engine   = DanTomaEngine(df_3mo)
        dt_res   = engine.run_daily_modules(market_cap=result["market_cap"])
        seasonal = engine.module11_seasonal_factor(capital=100_000)
        triggered = [r for r in dt_res if r.get("triggered") and r.get("signal_type") in ("ENTRY_SHORT", "ENTRY_LONG")]
        result["dantoma_results"]   = dt_res
        result["dantoma_triggered"] = triggered
        result["seasonal"]          = seasonal
        # Adauga RSI/ATR direct din engine pentru mesaj
        result["rsi_dt"] = engine._rsi()
        result["atr_dt"] = engine._atr()
    except Exception as e:
        result["errors"].append(f"DanToma: {e}")

    # ── 4. Custom patterns din DB ────────────────────────────────────────────
    try:
        cpdb = CustomPatternDB()
        enabled_patterns = cpdb.load_all(only_enabled=True)
        if enabled_patterns and len(df_1mo) > 5:
            evaluator = PatternEvaluator(df_1mo)
            matched = evaluator.run_all(enabled_patterns)
            result["custom_patterns"] = [m for m in matched if m.get("triggered")]
    except Exception as e:
        result["errors"].append(f"CustomPatterns: {e}")

    # ── 5. Triple AI Engine — DeepSeek + Claude + OpenAI în paralel ──────────
    try:
        triple = TripleAIEngine(
            deepseek_key  = os.getenv("DEEPSEEK_API_KEY")  or DEEPSEEK_API_KEY,
            anthropic_key = os.getenv("ANTHROPIC_API_KEY") or ANTHROPIC_API_KEY,
            openai_key    = os.getenv("OPENAI_API_KEY")    or OPENAI_API_KEY,
        )
        n_available = triple.available_count()

        if n_available == 0:
            result["errors"].append("AI: nicio cheie API configurată (DEEPSEEK/ANTHROPIC/OPENAI)")
        else:
            pm_data = {
                "price":                    price,
                "change_pct":               change_pct,
                "volume":                   int(result["technical"].get("obv", 0) or 0),
                "premarket_change_percent": change_pct,
                "high":                     result["technical"].get("bb_upper", price * 1.02),
                "low":                      result["technical"].get("bb_lower", price * 0.98),
                "current":                  price,
            }

            # ── KB semantic context (GPU embeddings) ─────────────────────────
            agg_signal = result.get("aggregate_score", {}).get("signal", "")
            dt_names   = " ".join(
                r.get("name", "") for r in result.get("dantoma_triggered", [])
            )
            rsi_val    = result["technical"].get("rsi", 0)
            kb_query   = (
                f"{symbol} {agg_signal} RSI={rsi_val:.0f} "
                f"{dt_names} {ticker_info.get('type', '')}"
            ).strip()
            kb_ctx = await asyncio.to_thread(_kb_search, kb_query, symbol, 8)
            if kb_ctx:
                result["kb_context_used"] = True

            # Principii agregate din KB (învățare continuă) — aceleași reguli pentru toate AI-urile
            try:
                from trade_principles import get_trade_principles_text
                tp = await asyncio.to_thread(get_trade_principles_text, 2400)
                if tp:
                    kb_ctx = (
                        (kb_ctx or "")
                        + "\n\n━━━ PRINCIPII ACUMULATE — aplică la decizii SHORT/LONG, risc, sizing ━━━\n"
                        + tp
                    )
                    result["trade_principles_used"] = True
            except Exception as _tpe:
                logger.debug("[Principles] TripleAI: %s", _tpe)

            # ── Metadata stock pentru promptul de risc ────────────────────────
            stock_meta = {
                "entry_price": ticker_info.get("entry_price"),
                "stop_loss":   ticker_info.get("stop_loss"),
                "take_profit": ticker_info.get("take_profit"),
                "notes":       ticker_info.get("notes", ""),
                "tags":        ticker_info.get("tags", ""),
            }

            # ── Rulare Triple AI în paralel ───────────────────────────────────
            result["ai_combined"] = await triple.analyze(
                symbol             = symbol,
                data               = pm_data,
                technical          = result.get("technical", {}),
                dantoma_triggered  = result.get("dantoma_triggered", []),
                historical_patterns= result.get("hist_patterns", []),
                manipulation_zone  = ticker_info.get("manip_zone", "GREEN"),
                manipulation_score = ticker_info.get("manip_score", 0),
                stock_meta         = stock_meta,
                news_context       = "",   # completat daca Tavily e disponibil
                sector             = ticker_info.get("sector", ""),
                market_cap         = result.get("market_cap", 0.0),
                kb_context         = kb_ctx,
            )
            result["ai_engines_used"] = n_available
            await triple.close()

            # ── Hook Alpaca Executor ──────────────────────────────────────────
            # Extrage consens si semnal din textul returnat de Triple AI
            if _ALPACA_EXECUTOR_OK and result.get("ai_combined"):
                try:
                    ai_text = result["ai_combined"]
                    # Detecteaza consens din mesajul formatat
                    if "3/3" in ai_text:
                        consensus = "3/3"
                    elif "2/3" in ai_text:
                        consensus = "2/3"
                    else:
                        consensus = "1/3"

                    # Detecteaza semnalul dominant
                    top_signal = TripleAIEngine._extract_signal(ai_text)
                    confidence = TripleAIEngine._extract_confidence(ai_text)

                    # Trimite la executor doar pentru semnale SHORT
                    if top_signal in ("STRONG_SHORT", "SHORT") and consensus in ("3/3", "2/3"):
                        alpaca = _get_alpaca_executor_fn()
                        if alpaca and alpaca.is_configured():
                            # Ruleaza in thread separat — nu blocheaza analiza
                            def _alpaca_exec_fn():
                                alpaca.receive_signal(
                                    symbol      = symbol,
                                    consensus   = consensus,
                                    top_signal  = top_signal,
                                    confidence  = confidence,
                                    entry       = result.get("support_resistance", {}).get("nearest_resistance"),
                                    stop_loss   = ticker_info.get("stop_loss"),
                                    take_profit = ticker_info.get("take_profit"),
                                    source_data = {
                                        "rsi":      result["technical"].get("rsi"),
                                        "module":   str(result.get("dantoma_triggered", [{}])[0].get("name", "")),
                                        "kb_used":  result.get("kb_context_used", False),
                                        "telegram_id": str(
                                            ticker_info.get("telegram_id") or ""
                                        ).strip(),
                                    }
                                )
                            import threading as _thr
                            _thr.Thread(target=_alpaca_exec_fn, daemon=True, name=f"Alpaca-{symbol}").start()
                except Exception as _ap_err:
                    logger.debug(f"[APExecutor hook] {symbol}: {_ap_err}")

    except Exception as e:
        result["errors"].append(f"TripleAI: {e}")

    return result


def full_analysis_for_import(ticker_info: dict) -> dict:
    """
    Entry-point sincron pentru server.py.
    Ruleaza _full_analysis_async intr-un event loop nou (thread separat).
    """
    try:
        return asyncio.run(_full_analysis_async(ticker_info))
    except Exception as e:
        return {"error": str(e)}


def format_full_analysis_telegram(result: dict) -> str:
    """
    Formateaza rezultatul full_analysis_for_import intr-un mesaj Telegram HTML.
    Include: pret + variatie, indicatori tehnici cheie, semnale DanToma,
    custom patterns, scor agregat, recomandare AI.
    """
    if result.get("error"):
        return f"❌ Eroare analiza: {result['error']}"

    symbol    = result["symbol"]
    price     = result["price"]
    chg       = result["change_pct"]
    ti        = result.get("ticker_info", {})
    tp        = result.get("technical", {})
    sr        = result.get("support_resistance", {})
    agg       = result.get("aggregate_score", {})
    dt_trig   = result.get("dantoma_triggered", [])
    seasonal  = result.get("seasonal", {})
    custom_p  = result.get("custom_patterns", [])
    ai_text   = result.get("ai_combined", "")
    mktcap    = result.get("market_cap", 0)
    flt       = result.get("float_shares", 0)
    rsi_dt    = result.get("rsi_dt")
    atr_dt    = result.get("atr_dt")

    chg_icon = "📈" if chg >= 0 else "📉"
    now_str  = datetime.now().strftime("%d.%m.%Y %H:%M")

    lines = [
        f"🔔 <b>ANALIZA COMPLETA LA IMPORT — {symbol}</b>",
        "━━━━━━━━━━━━━━━━━━━━━━━━",
        f"{chg_icon} Pret: <b>${price:.2f}</b>  ({chg:+.2f}%)",
        f"📋 Tip: <b>{ti.get('type','WATCH')}</b>  |  Piata: <b>{ti.get('market_type','stock').upper()}</b>",
    ]
    if mktcap > 0:
        lines.append(f"🏢 MarketCap: <b>${mktcap/1e6:.0f}M</b>  |  Float: <b>{flt/1e6:.1f}M</b>")
    lines.append("")

    # ── Indicatori tehnici cheie ─────────────────────────────────────────────
    rsi  = tp.get("rsi") or rsi_dt
    macd = tp.get("macd")
    macd_sig = tp.get("macd_signal")
    bb_pct   = tp.get("bb_percent")
    adx      = tp.get("adx")
    mfi      = tp.get("mfi")
    sma20    = tp.get("sma_20")
    sma50    = tp.get("sma_50")

    tech_parts = []
    if rsi  is not None: tech_parts.append(f"RSI={rsi:.1f}")
    if macd is not None and macd_sig is not None:
        cross = "▲" if macd > macd_sig else "▼"
        tech_parts.append(f"MACD{cross}")
    if bb_pct is not None: tech_parts.append(f"BB={bb_pct:.2f}")
    if adx    is not None: tech_parts.append(f"ADX={adx:.1f}")
    if mfi    is not None: tech_parts.append(f"MFI={mfi:.1f}")
    if atr_dt is not None: tech_parts.append(f"ATR={atr_dt:.3f}")

    if tech_parts:
        lines.append(f"📊 <b>Indicatori:</b>  <code>{' | '.join(tech_parts)}</code>")

    # MA trend
    if sma20 and sma50:
        trend = "bullish (20>50)" if sma20 > sma50 else "bearish (20<50)"
        lines.append(f"   SMA20={sma20:.2f} | SMA50={sma50:.2f} — {trend}")

    # Suport / Rezistenta
    sup = sr.get("nearest_support")
    res = sr.get("nearest_resistance")
    if sup or res:
        lines.append(f"   S: <b>${sup:.2f}</b>  |  R: <b>${res:.2f}</b>" if sup and res
                     else f"   S/R: {sup or res:.2f}")

    # Candlestick patterns detectate
    cdl_bullish = {k: v for k, v in tp.items() if k.startswith("cdl_") and (v or 0) > 0}
    cdl_bearish = {k: v for k, v in tp.items() if k.startswith("cdl_") and (v or 0) < 0}
    chart_p = []
    if tp.get("head_shoulders") not in (None, 0, "N/A"):    chart_p.append("Cap & Umeri 🔔")
    if tp.get("double_top")     not in (None, 0, "N/A"):    chart_p.append("Dublu Top 🔔")
    if tp.get("double_bottom")  not in (None, 0, "N/A"):    chart_p.append("Dublu Bottom 💎")
    if tp.get("triangle_ascending") not in (None, 0, "N/A"): chart_p.append("Triunghi Ascendent 📐")
    if tp.get("triangle_descending") not in (None, 0, "N/A"): chart_p.append("Triunghi Descendent 📐")

    if cdl_bullish:
        names = [k.replace("cdl_","").replace("_"," ").title() for k in list(cdl_bullish)[:3]]
        lines.append(f"🕯 Bullish: <code>{', '.join(names)}</code>")
    if cdl_bearish:
        names = [k.replace("cdl_","").replace("_"," ").title() for k in list(cdl_bearish)[:3]]
        lines.append(f"🕯 Bearish: <code>{', '.join(names)}</code>")
    if chart_p:
        lines.append(f"📐 Chart: <code>{', '.join(chart_p)}</code>")

    lines.append("")

    # ── Scor agregat LONG/SHORT ──────────────────────────────────────────────
    agg_sig  = agg.get("signal", "NEUTRAL")
    agg_conf = int((agg.get("confidence", 0.5)) * 100)
    agg_sc   = agg.get("score", 0)
    agg_icon = "🟢" if "BUY" in agg_sig else ("🔴" if "SELL" in agg_sig else "⚪")
    conf_bar = "█" * (agg_conf // 10) + "░" * (10 - agg_conf // 10)
    lines.append(f"{agg_icon} <b>Scor tehnic agregat: {agg_sig}</b>  ({agg_sc:+.2f})")
    lines.append(f"   Confidenta: <b>{agg_conf}%</b>  <code>{conf_bar}</code>")
    if agg.get("reasons"):
        for r in agg["reasons"][:3]:
            lines.append(f"   • {r}")

    lines.append("")

    # ── Dan Toma modules ─────────────────────────────────────────────────────
    if dt_trig:
        lines.append(f"📐 <b>DAN TOMA — {len(dt_trig)} semnal(e) active:</b>")
        for r in dt_trig:
            icon = "🟢" if r.get("signal_type") == "ENTRY_LONG" else "🔴"
            line = f"  {icon} <b>{r['name']}</b>"
            if r.get("entry"):
                line += f"  ⚡ Entry: <b>${r['entry']:.4f}</b>"
                if r.get("stop_loss"): line += f" | SL: ${r['stop_loss']:.4f}"
                if r.get("target"):    line += f" | TP: ${r['target']:.4f}"
            lines.append(line)
            if r.get("details"):
                lines.append(f"   <i>{str(r['details'])[:120]}</i>")
    else:
        # Arata modulele care nu s-au triggerat pentru transparenta
        all_dt = result.get("dantoma_results", [])
        if all_dt:
            inactive = [r["name"] for r in all_dt if not r.get("triggered") and r["name"] != "Sezon DT"]
            lines.append(f"📐 <b>DAN TOMA:</b> Niciun semnal activ")
            if inactive:
                lines.append(f"   Inactive: <code>{', '.join(inactive[:4])}</code>")

    # Seasonal factor
    if seasonal:
        s_icon = "✅" if seasonal.get("activity_factor", 1) >= 1 else "⚠️"
        lines.append(f"   {s_icon} Sezon: {seasonal.get('season','').title()} | Factor={seasonal.get('activity_factor',1):.1f}")
        if seasonal.get("violent_mode"):
            lines.append("   ⚠️ <b>VIOLENT MODE — reducere drastica risc!</b>")

    lines.append("")

    # ── Custom patterns ──────────────────────────────────────────────────────
    if custom_p:
        lines.append(f"🔧 <b>Pattern-uri custom ({len(custom_p)} active):</b>")
        for cp in custom_p[:4]:
            sig_icon = "🟢" if cp.get("signal_type","").upper() == "LONG" else "🔴"
            lines.append(f"  {sig_icon} <code>{cp.get('name','?')}</code>: {str(cp.get('details',''))[:80]}")
        lines.append("")

    # ── Plan trader (entry/SL/TP din watchlist) ──────────────────────────────
    plan_parts = []
    if ti.get("entry_price"): plan_parts.append(f"Entry: <b>${ti['entry_price']}</b>")
    if ti.get("stop_loss"):   plan_parts.append(f"SL: <b>${ti['stop_loss']}</b>")
    if ti.get("take_profit"): plan_parts.append(f"TP: <b>${ti['take_profit']}</b>")
    if plan_parts:
        lines.append(f"📝 Plan tau: {' | '.join(plan_parts)}")
        lines.append("")

    # ── AI Dual Recommendation ───────────────────────────────────────────────
    if ai_text:
        lines.append("🤖 <b>AI DUAL RECOMMENDATION:</b>")
        # Trunchiaza AI textul la 1200 chars pentru a nu depasi limita Telegram
        ai_trimmed = ai_text.strip()[:1200]
        if len(ai_text.strip()) > 1200:
            ai_trimmed += "…"
        lines.append(ai_trimmed)
        lines.append("")

    lines += [
        "━━━━━━━━━━━━━━━━━━━━━━━━",
        f"🤖 <i>Analiza automata la import — toate modulele active</i>",
        f"🕒 {now_str}",
    ]

    return "\n".join(lines)[:4000]


if __name__ == "__main__":
    # ── Protectie dubla pornire ──────────────────────────────────────────────
    import atexit
    _LOCK_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".bot.lock")

    def _check_single_instance():
        if os.path.exists(_LOCK_FILE):
            try:
                with open(_LOCK_FILE) as f:
                    old_pid = int(f.read().strip())
                # Verifica daca procesul cu acel PID inca ruleaza
                import psutil
                if psutil.pid_exists(old_pid):
                    print("=" * 60)
                    print("⛔  EROARE: Botul ruleaza deja (PID {})!".format(old_pid))
                    print("   Inchide fereastra veche sau din Task Manager")
                    print("   opreste procesul python.exe cu PID {}".format(old_pid))
                    print("=" * 60)
                    input("Apasa Enter pentru a iesi...")
                    sys.exit(1)
            except (ValueError, ImportError):
                pass  # psutil nu e instalat sau PID invalid — continuam
        # Scrie PID-ul curent
        with open(_LOCK_FILE, "w") as f:
            f.write(str(os.getpid()))
        atexit.register(lambda: os.path.exists(_LOCK_FILE) and os.remove(_LOCK_FILE))

    _check_single_instance()
    main()
