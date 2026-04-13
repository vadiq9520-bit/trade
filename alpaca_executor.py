#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ALPACA_EXECUTOR.PY — Execuție automată ordine Alpaca Markets
=============================================================
Modul de execuție ordine pe Alpaca Markets via REST API v2.

Logică de execuție:
  - STRONG_SHORT (3/3 consens Triple AI) → SHORT automat imediat
  - SHORT (2/3 consens)                  → notificare Telegram cu buton „Confirmă"
  - Orice altceva                        → ignorat

Fiecare trade SHORT:
  1. Verifică dacă piața e deschisă
  2. Verifică dacă ticker-ul nu e deja în poziție deschisă
  3. Obține prețul curent (bid pentru SHORT)
  4. Calculează SL și TP din datele DanToma/scan
  5. Plasează SHORT (sell short) via Alpaca REST API
  6. Notifică Telegram cu detalii complete
  7. Monitorizează fill-ul și actualizează SQLite

Configurare .env:
  ALPACA_KEY=...
  ALPACA_SECRET=...
  ALPACA_PAPER=true          # true=paper trading, false=live
  ALPACA_SHARES=10           # acțiuni per trade (default 10)
  ALPACA_MAX_DAILY_LOSS=500  # oprire automată dacă pierderea zilnică depășește $X
  ALPACA_AUTO_EXECUTE=true   # false=numai notifică, nu execută
  ALPACA_TRAILING_PCT=10     # % trailing stop
"""

import os
import json
import time
import uuid
import sqlite3
import logging
import threading
from datetime import datetime, timedelta
from typing import Optional

import requests
import urllib3
urllib3.disable_warnings()

try:
    from trade_learner import get_learner as _get_learner
    _LEARNER_OK = True
except ImportError:
    _LEARNER_OK = False
    def _get_learner():
        return None

logger = logging.getLogger("alpaca_executor")

# ── Alpaca REST API base URLs ─────────────────────────────────────────────────
ALPACA_PAPER_URL = "https://paper-api.alpaca.markets"
ALPACA_LIVE_URL  = "https://api.alpaca.markets"
ALPACA_DATA_URL  = "https://data.alpaca.markets"

# ── DB local pentru tracking ordine ──────────────────────────────────────────
BASE_DIR   = os.path.dirname(os.path.abspath(__file__))
ORDERS_DB  = os.path.join(BASE_DIR, "data", "alpaca_orders.db")


def _alpaca_price(p: float) -> str:
    """
    Normalizează un preț conform regulilor Alpaca:
      - >= $1.00 → 2 zecimale (minimum increment $0.01)
      - < $1.00  → 4 zecimale (minimum increment $0.0001)
    Returnează string gata de trimis în payload JSON.
    """
    if p >= 1.0:
        return f"{p:.2f}"
    return f"{p:.4f}"


class AlpacaExecutor:
    """
    Modul de execuție automată ordine SHORT pe Alpaca Markets.

    Flux complet per semnal:
      receive_signal(symbol, consensus, top_signal, confidence,
                     entry, stop_loss, take_profit, source_data)
        │
        ├─ STRONG_SHORT (3/3) → _execute_short_auto()
        │     └─ sell_short + sl_stop + tp_limit → Telegram confirmare
        │
        └─ SHORT (2/3) → _request_manual_confirm()
              └─ Telegram buton „Confirmă SHORT" → _execute_short_auto()

    Thread-safe. Singleton pe process.
    """

    _instance: Optional["AlpacaExecutor"] = None
    _lock = threading.Lock()

    def __new__(cls):
        with cls._lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance._initialized = False
            return cls._instance

    def __init__(self):
        if self._initialized:
            return
        self._initialized = True

        # ── Configurare din .env ──────────────────────────────────────────────
        self.api_key        = os.getenv("ALPACA_KEY",    "")
        self.api_secret     = os.getenv("ALPACA_SECRET", "")
        self.paper_mode     = os.getenv("ALPACA_PAPER", "true").lower() in ("true", "1", "yes")
        self.shares         = int(os.getenv("ALPACA_SHARES", "20"))
        self.max_daily_loss = float(os.getenv("ALPACA_MAX_DAILY_LOSS", "500"))
        self.auto_execute   = os.getenv("ALPACA_AUTO_EXECUTE", "true").lower() in ("true", "1")
        # ALPACA_AUTO_2_3=true → execuție automată și la 2/3 AI consens (nu doar 3/3)
        self.auto_execute_2_3 = os.getenv("ALPACA_AUTO_2_3", "true").lower() in ("true", "1")
        self.trailing_enabled  = os.getenv("ALPACA_TRAILING_ENABLED", "true").lower() in ("true", "1", "yes")
        self.trailing_pct      = float(os.getenv("ALPACA_TRAILING_PCT", "10"))
        self.trailing_step_pct = float(os.getenv("ALPACA_TRAILING_STEP_PCT", "0.25"))
        self.monitor_interval  = max(5, int(os.getenv("ALPACA_MONITOR_INTERVAL", "60")))

        self._base_url = ALPACA_PAPER_URL if self.paper_mode else ALPACA_LIVE_URL
        self._headers  = {
            "APCA-API-KEY-ID":     self.api_key,
            "APCA-API-SECRET-KEY": self.api_secret,
            "Content-Type":        "application/json",
            "Accept":              "application/json",
        }
        self._http = requests.Session()

        # Callback pentru Telegram (setat din trading.py)
        self._send_fn        = None
        self._send_photo_fn  = None   # fn(chat_id, png_bytes, caption) — optional
        self._admin_ids: list = []

        # Pending confirmări manuale { confirm_token: signal_data }
        self._pending_confirms: dict = {}
        self._pending_lock = threading.Lock()

        # Daily P&L tracker
        self._daily_pnl      = 0.0
        self._daily_pnl_date = datetime.now().date()

        # Set de tickere cu ordine active (evita duplicate)
        self._active_symbols: set = set()
        self._active_lock = threading.Lock()

        # Ultimul mesaj de eroare de la Alpaca API (pentru raportare)
        self._last_api_error: str = ""

        # Watchlist auto-trading
        self.watchlist_auto_trade    = os.getenv("ALPACA_WATCHLIST_AUTO", "true").lower() in ("true", "1")
        self.watchlist_scan_interval = max(60, int(os.getenv("ALPACA_WATCHLIST_INTERVAL", "120")))
        self._watchlist_last_signals: dict = {}

        os.makedirs(os.path.dirname(ORDERS_DB), exist_ok=True)
        self._init_db()

        mode_str = "PAPER" if self.paper_mode else "⚠️ LIVE REAL"
        logger.info(
            f"[AlpacaExecutor] Init: mode={mode_str} shares={self.shares} "
            f"auto={self.auto_execute} auto_2_3={self.auto_execute_2_3} "
            f"trailing={self.trailing_enabled} "
            f"trail_pct={self.trailing_pct}% max_loss=${self.max_daily_loss}"
        )

        # Porneste monitoring loop
        threading.Thread(target=self._monitor_loop, daemon=True, name="AlpacaMonitor").start()
        threading.Thread(target=self._watchlist_loop, daemon=True, name="AlpacaWatchlist").start()

    # ── Setup ─────────────────────────────────────────────────────────────────

    def setup(self, send_fn, admin_ids: list, send_photo_fn=None):
        """Injecteaza callback-ul Telegram (si optional send_photo_fn(chat_id, bytes, caption))."""
        self._send_fn       = send_fn
        self._send_photo_fn = send_photo_fn
        self._admin_ids     = [str(a) for a in admin_ids if a]
        logger.info(f"[AlpacaExecutor] Telegram setup: {len(self._admin_ids)} admini")

    def set_monitor_interval(self, seconds: int):
        self.monitor_interval = max(5, min(300, int(seconds)))
        os.environ["ALPACA_MONITOR_INTERVAL"] = str(self.monitor_interval)
        logger.info(f"[AlpacaExecutor] Monitor interval → {self.monitor_interval}s")

    def is_configured(self) -> bool:
        return bool(self.api_key and self.api_secret)

    def check_shortable(self, symbol: str) -> tuple[bool, str]:
        """
        Verifică dacă simbolul poate fi vândut short pe Alpaca.
        Returnează (shortable: bool, reason: str).

        În PAPER mode Alpaca permite shorting indiferent de easy_to_borrow,
        deci blocăm doar dacă simbolul nu e tradable deloc.
        În LIVE mode aplicăm verificarea completă (shortable + easy_to_borrow).
        """
        try:
            asset = self._api_get(f"assets/{symbol.upper()}")
            if not asset:
                return False, f"Asset '{symbol}' negăsit în Alpaca"
            if not asset.get("tradable", True):
                return False, f"{symbol} nu este tranzacționabil pe Alpaca"

            etb  = asset.get("easy_to_borrow", False)
            shrt = asset.get("shortable", False)

            if self.paper_mode:
                # Paper mode: Alpaca permite shorting pe orice simbol tradable
                # Avertizăm dacă nu e easy_to_borrow, dar NU blocăm
                if not shrt:
                    logger.info(
                        f"[AlpacaExecutor] PAPER: {symbol} shortable={shrt} "
                        f"easy_to_borrow={etb} — procedem oricum (paper mode)"
                    )
                return True, f"{symbol} [PAPER] tradable={True} shortable={shrt} etb={etb}"

            # LIVE mode: verificare strictă
            if not shrt:
                return False, (
                    f"{symbol} NU este shortable pe Alpaca "
                    f"(easy_to_borrow={etb}, "
                    f"fractionable={asset.get('fractionable')})"
                )
            return True, f"{symbol} este shortable (easy_to_borrow={etb})"
        except Exception as e:
            return False, f"Eroare la verificare shortability: {e}"

    def reconfigure(self, api_key: str = "", api_secret: str = "", paper_mode: bool = True, **kwargs):
        """Reconfigurare dinamică fără restart."""
        if api_key:
            self.api_key = api_key.strip()
        if api_secret:
            self.api_secret = api_secret.strip()
        self.paper_mode = paper_mode
        self._base_url  = ALPACA_PAPER_URL if paper_mode else ALPACA_LIVE_URL
        self._headers["APCA-API-KEY-ID"]     = self.api_key
        self._headers["APCA-API-SECRET-KEY"] = self.api_secret
        if "auto_execute_2_3" in kwargs:
            self.auto_execute_2_3 = bool(kwargs.pop("auto_execute_2_3"))
            os.environ["ALPACA_AUTO_2_3"] = "true" if self.auto_execute_2_3 else "false"
        for k, v in kwargs.items():
            if hasattr(self, k):
                setattr(self, k, v)
        logger.info(
            f"[AlpacaExecutor] Reconfigurat: paper={paper_mode} "
            f"auto_2_3={self.auto_execute_2_3}"
        )

    # ── DB ────────────────────────────────────────────────────────────────────

    def _init_db(self):
        with sqlite3.connect(ORDERS_DB) as conn:
            conn.executescript("""
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=NORMAL;

                CREATE TABLE IF NOT EXISTS alpaca_orders (
                    id              INTEGER PRIMARY KEY AUTOINCREMENT,
                    client_order_id TEXT    UNIQUE NOT NULL,
                    alpaca_order_id TEXT    DEFAULT '',
                    symbol          TEXT    NOT NULL,
                    side            TEXT    NOT NULL,
                    order_type      TEXT    NOT NULL,
                    quantity        INTEGER NOT NULL,
                    limit_price     REAL,
                    stop_price      REAL,
                    take_profit     REAL,
                    stop_loss       REAL,
                    status          TEXT    NOT NULL DEFAULT 'new',
                    filled_price    REAL,
                    filled_qty      INTEGER DEFAULT 0,
                    pnl             REAL,
                    source_signal   TEXT    DEFAULT '',
                    consensus       TEXT    DEFAULT '',
                    confidence      INTEGER DEFAULT 0,
                    paper_mode      INTEGER NOT NULL DEFAULT 1,
                    alpaca_response TEXT    DEFAULT '{}',
                    sl_order_id     TEXT    DEFAULT '',
                    tp_order_id     TEXT    DEFAULT '',
                    telegram_id     TEXT    DEFAULT '',
                    created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS alpaca_daily_pnl (
                    trade_date   TEXT    PRIMARY KEY,
                    realized_pnl REAL    NOT NULL DEFAULT 0.0,
                    trades_count INTEGER NOT NULL DEFAULT 0,
                    wins         INTEGER NOT NULL DEFAULT 0,
                    losses       INTEGER NOT NULL DEFAULT 0
                );

                CREATE INDEX IF NOT EXISTS idx_alp_symbol  ON alpaca_orders(symbol);
                CREATE INDEX IF NOT EXISTS idx_alp_status  ON alpaca_orders(status);
                CREATE INDEX IF NOT EXISTS idx_alp_created ON alpaca_orders(created_at DESC);
            """)

    # ── API helpers ───────────────────────────────────────────────────────────

    def _api_get(self, path: str, data_api: bool = False) -> dict | list | None:
        base = ALPACA_DATA_URL if data_api else self._base_url
        url  = f"{base}/v2/{path}"
        try:
            r = self._http.get(url, headers=self._headers, timeout=12)
            r.raise_for_status()
            return r.json()
        except requests.exceptions.HTTPError as exc:
            logger.warning(f"[AlpacaExecutor] GET {path} → HTTP {exc.response.status_code}: {exc.response.text[:200]}")
            return None
        except Exception as exc:
            logger.error(f"[AlpacaExecutor] GET {path}: {exc}")
            return None

    def _api_post(self, path: str, body: dict) -> dict | None:
        url = f"{self._base_url}/v2/{path}"
        try:
            r = self._http.post(url, headers=self._headers, json=body, timeout=12)
            r.raise_for_status()
            return r.json()
        except requests.exceptions.HTTPError as exc:
            err_body = exc.response.text[:500] if exc.response is not None else ""
            logger.error(
                f"[AlpacaExecutor] POST {path} → HTTP {exc.response.status_code}: {err_body}"
            )
            # stocăm ultimul mesaj de eroare Alpaca pentru raportare în Telegram
            self._last_api_error = (
                f"HTTP {exc.response.status_code}: "
                + (exc.response.json().get("message", err_body) if exc.response is not None else err_body)
            )
            return None
        except Exception as exc:
            logger.error(f"[AlpacaExecutor] POST {path}: {exc}")
            self._last_api_error = str(exc)[:200]
            return None

    def _api_delete(self, path: str) -> bool:
        url = f"{self._base_url}/v2/{path}"
        try:
            r = self._http.delete(url, headers=self._headers, timeout=10)
            r.raise_for_status()
            return True
        except Exception as exc:
            logger.error(f"[AlpacaExecutor] DELETE {path}: {exc}")
            return False

    def _api_patch(self, path: str, body: dict) -> dict | None:
        url = f"{self._base_url}/v2/{path}"
        try:
            r = self._http.patch(url, headers=self._headers, json=body, timeout=10)
            r.raise_for_status()
            return r.json()
        except Exception as exc:
            logger.error(f"[AlpacaExecutor] PATCH {path}: {exc}")
            return None

    # ── Market helpers ────────────────────────────────────────────────────────

    def _is_market_open(self) -> bool:
        """Verifică dacă piața US e deschisă via Alpaca clock."""
        try:
            clock = self._api_get("clock")
            if clock and isinstance(clock, dict):
                return bool(clock.get("is_open", False))
        except Exception:
            pass
        # Fallback: orele standard NYSE (14:30–21:00 UTC)
        now_utc = datetime.utcnow()
        wd = now_utc.weekday()
        if wd >= 5:
            return False
        h, m = now_utc.hour, now_utc.minute
        return (h == 14 and m >= 30) or (15 <= h < 21)

    def _calc_atr_qty(self, symbol: str, risk_pct: float = 1.0) -> int:
        """Calculează qty bazat pe ATR-14 și equity cont.

        qty = int(equity * risk_pct/100 / (atr * 1.5))
        Fallback la self.shares dacă ATR indisponibil sau cont neconectat.
        """
        try:
            import yfinance as yf
            df = yf.download(symbol, period="30d", interval="1d",
                             auto_adjust=True, progress=False)
            if df is None or len(df) < 15:
                return self.shares
            high = df["High"].values
            low  = df["Low"].values
            close = df["Close"].values
            tr = [max(high[i] - low[i],
                      abs(high[i] - close[i-1]),
                      abs(low[i]  - close[i-1]))
                  for i in range(1, len(close))]
            atr = sum(tr[-14:]) / 14.0
            if atr <= 0:
                return self.shares
            acct = self.get_account_info() if self.is_configured() else None
            equity = float(acct["equity"]) if acct and acct.get("equity") else 10000.0
            qty = int((equity * risk_pct / 100.0) / (atr * 1.5))
            qty = max(1, min(qty, max(self.shares * 10, 500)))
            logger.info(f"[ATR] {symbol} ATR={atr:.2f} equity=${equity:.0f} → qty={qty}")
            return qty
        except Exception as e:
            logger.debug(f"[ATR] fallback self.shares ({e})")
            return self.shares

    def _get_current_bid(self, symbol: str) -> float:
        """Obține prețul bid curent via Alpaca data API sau yfinance fallback.

        Încearcă în ordine:
          1. quotes/latest?feed=iex   (paper/free tier)
          2. quotes/latest            (live cu SIP subscription)
          3. trades/latest?feed=iex  (ultimul trade — fallback rapid)
          4. yfinance
          5. Yahoo HTTP direct
        """
        # ── Alpaca latest quote (iex = free/paper, sip = live cu sub) ────────
        for path in (
            f"stocks/{symbol}/quotes/latest?feed=iex",
            f"stocks/{symbol}/quotes/latest",
        ):
            try:
                data = self._api_get(path, data_api=True)
                if data:
                    q   = data.get("quote") or data
                    bid = float(q.get("bp", q.get("bid_price", 0)) or 0)
                    ask = float(q.get("ap", q.get("ask_price", 0)) or 0)
                    if bid > 0:
                        return bid
                    if ask > 0:
                        return ask
            except Exception:
                pass

        # ── Alpaca latest trade (prețul ultimului trade) ──────────────────────
        for path in (
            f"stocks/{symbol}/trades/latest?feed=iex",
            f"stocks/{symbol}/trades/latest",
        ):
            try:
                data = self._api_get(path, data_api=True)
                if data:
                    t = data.get("trade") or data
                    p = float(t.get("p", t.get("price", 0)) or 0)
                    if p > 0:
                        logger.debug("[AlpacaExecutor] %s preț via trade: $%.4f", symbol, p)
                        return p
            except Exception:
                pass

        # ── yfinance fallback ─────────────────────────────────────────────────
        try:
            import yfinance as yf
            t    = yf.Ticker(symbol)
            fi   = t.fast_info
            last = float(getattr(fi, "last_price", 0) or getattr(fi, "regular_market_price", 0) or 0)
            if last > 0:
                return last
        except Exception:
            pass

        # ── Yahoo HTTP fallback ───────────────────────────────────────────────
        try:
            r = requests.get(
                f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
                "?range=1d&interval=1m&includePrePost=true",
                headers={"User-Agent": "Mozilla/5.0"}, timeout=8,
            )
            if r.status_code == 200:
                meta = r.json().get("chart", {}).get("result", [{}])[0].get("meta", {})
                price = float(meta.get("regularMarketPrice") or meta.get("chartPreviousClose") or 0)
                if price > 0:
                    return price
        except Exception:
            pass

        return 0.0

    # ── Verificări de siguranță ───────────────────────────────────────────────

    def _check_daily_loss_limit(self) -> bool:
        today = datetime.now().date()
        if today != self._daily_pnl_date:
            self._daily_pnl      = 0.0
            self._daily_pnl_date = today
        if self._daily_pnl <= -self.max_daily_loss:
            logger.warning(f"[AlpacaExecutor] LIMITA ZILNICĂ DEPĂȘITĂ: P&L={self._daily_pnl:.2f}")
            return False
        return True

    def _has_open_position(self, symbol: str) -> bool:
        positions = self.get_open_positions()
        sym_up = symbol.upper()
        for p in (positions or []):
            if str(p.get("symbol", "")).upper() == sym_up:
                qty = float(p.get("qty", p.get("quantity", 0)) or 0)
                if qty != 0:
                    return True
        return False

    # ── Notificare Telegram ───────────────────────────────────────────────────

    def _notify_admins(self, message: str):
        if not self._send_fn or not self._admin_ids:
            return
        for tid in self._admin_ids:
            try:
                self._send_fn(tid, message)
            except Exception:
                pass

    def _generate_trade_chart(
        self, symbol: str, entry: float, sl: float, tp: float, direction: str = "SHORT"
    ) -> bytes | None:
        """Genereaza grafic pret + SL/TP linii ca PNG bytes. Returneaza None daca matplotlib indisponibil."""
        try:
            import io as _io
            import yfinance as _yf
            import matplotlib
            matplotlib.use("Agg")
            import matplotlib.pyplot as plt
            import matplotlib.ticker as mticker

            df = _yf.download(symbol, period="30d", interval="1d",
                              auto_adjust=True, progress=False)
            if df is None or len(df) < 5:
                return None

            closes = df["Close"].values.flatten()
            dates  = list(range(len(closes)))

            fig, ax = plt.subplots(figsize=(8, 4), facecolor="#0d1117")
            ax.set_facecolor("#0d1117")

            line_color = "#ff3d5e" if direction.upper() == "SHORT" else "#00e09a"
            ax.plot(dates, closes, color=line_color, linewidth=1.5, label="Preț")
            ax.fill_between(dates, closes, closes.min() * 0.995,
                            alpha=0.12, color=line_color)

            ax.axhline(entry, color="#f0c040", linewidth=1.2, linestyle="--", label=f"Entry ${entry:.2f}")
            ax.axhline(sl,    color="#ff3d5e", linewidth=1.0, linestyle=":",  label=f"SL ${sl:.2f}")
            ax.axhline(tp,    color="#00e09a", linewidth=1.0, linestyle=":",  label=f"TP ${tp:.2f}")

            ax.tick_params(colors="#aaa", labelsize=8)
            for spine in ax.spines.values():
                spine.set_edgecolor("#333")
            ax.set_title(
                f"{symbol} — {'SHORT' if direction.upper() == 'SHORT' else 'LONG'}  |  Entry ${entry:.2f}",
                color="#eee", fontsize=10, pad=8
            )
            ax.legend(fontsize=7, facecolor="#1a1a2e", labelcolor="#ddd",
                      edgecolor="#444", loc="upper left")
            ax.yaxis.set_major_formatter(mticker.FormatStrFormatter("$%.2f"))

            buf = _io.BytesIO()
            fig.tight_layout(pad=1.5)
            fig.savefig(buf, format="png", dpi=110, facecolor=fig.get_facecolor())
            plt.close(fig)
            buf.seek(0)
            return buf.read()
        except Exception as e:
            logger.debug(f"[Chart] generare esuata: {e}")
            return None

    def _notify_admins_with_chart(
        self, message: str, symbol: str, entry: float, sl: float, tp: float, direction: str
    ):
        """Trimite mesaj text + grafic PNG (daca send_photo_fn e setat)."""
        self._notify_admins(message)
        if not self._send_photo_fn or not self._admin_ids:
            return
        png = self._generate_trade_chart(symbol, entry, sl, tp, direction)
        if not png:
            return
        caption = f"{symbol} {'SHORT' if direction.upper()=='SHORT' else 'LONG'} — Entry ${entry:.2f} | SL ${sl:.2f} | TP ${tp:.2f}"
        for tid in self._admin_ids:
            try:
                self._send_photo_fn(tid, png, caption)
            except Exception as e:
                logger.debug(f"[Chart] send_photo failed: {e}")

    # ── Semnal principal ──────────────────────────────────────────────────────

    def receive_signal(
        self,
        symbol:      str,
        consensus:   str   = "2/3",
        top_signal:  str   = "SHORT",
        confidence:  int   = 75,
        entry:       float = None,
        stop_loss:   float = None,
        take_profit: float = None,
        source_data: dict  = None,
    ) -> dict:
        """
        Primește semnal AI și decide execuție / notificare Telegram.
        Returnează dict cu action, reason, order_id, etc.
        """
        sym = str(symbol or "").upper().strip()
        if not sym:
            return {"action": "skip", "reason": "symbol_missing"}

        if not self.auto_execute:
            return {"action": "notify_only", "reason": "auto_execute_disabled", "symbol": sym}

        if not self._check_daily_loss_limit():
            return {"action": "skip", "reason": "daily_loss_limit", "symbol": sym}

        top = str(top_signal or "").upper()

        # STRONG_SHORT (3/3) → execuție imediată întotdeauna
        if top == "STRONG_SHORT":
            return self._execute_short_auto(
                symbol=sym, entry=entry, stop_loss=stop_loss,
                take_profit=take_profit, confidence=confidence,
                consensus=consensus, top_signal=top_signal,
                source_data=source_data or {}, auto=True,
            )

        # SHORT (2/3) → execuție automată dacă ALPACA_AUTO_2_3=true,
        #               altfel trimite Telegram pentru confirmare manuală
        if top in ("SHORT", "SHORT_CONFIRMED"):
            if self.auto_execute_2_3 or top == "SHORT_CONFIRMED":
                logger.info(f"[AlpacaExecutor] SHORT → auto-execute: {sym}")
                return self._execute_short_auto(
                    symbol=sym, entry=entry, stop_loss=stop_loss,
                    take_profit=take_profit, confidence=confidence,
                    consensus=consensus, top_signal=top_signal,
                    source_data=source_data or {}, auto=True,
                )
            else:
                return self._request_manual_confirm(
                    symbol=sym, entry=entry, stop_loss=stop_loss,
                    take_profit=take_profit, confidence=confidence,
                    consensus=consensus, source_data=source_data or {},
                    direction="SHORT",
                )

        # STRONG_LONG (3/3) → cumpărare imediată
        if top == "STRONG_LONG":
            return self._execute_long_auto(
                symbol=sym, entry=entry, stop_loss=stop_loss,
                take_profit=take_profit, confidence=confidence,
                consensus=consensus, top_signal=top_signal,
                source_data=source_data or {}, auto=True,
            )

        # LONG (2/3) → execuție automată sau confirmare
        if top in ("LONG", "LONG_CONFIRMED"):
            if self.auto_execute_2_3 or top == "LONG_CONFIRMED":
                logger.info(f"[AlpacaExecutor] LONG → auto-execute: {sym}")
                return self._execute_long_auto(
                    symbol=sym, entry=entry, stop_loss=stop_loss,
                    take_profit=take_profit, confidence=confidence,
                    consensus=consensus, top_signal=top_signal,
                    source_data=source_data or {}, auto=True,
                )
            else:
                return self._request_manual_confirm(
                    symbol=sym, entry=entry, stop_loss=stop_loss,
                    take_profit=take_profit, confidence=confidence,
                    consensus=consensus, source_data=source_data or {},
                    direction="LONG",
                )

        return {"action": "skip", "reason": f"signal_not_actionable: {top}", "symbol": sym}

    def _request_manual_confirm(self, symbol, entry, stop_loss, take_profit,
                                  confidence, consensus, source_data,
                                  direction: str = "SHORT") -> dict:
        token  = uuid.uuid4().hex[:8].upper()
        price  = entry or self._get_current_bid(symbol) or 0

        # SL/TP defaults differ by direction
        if direction == "LONG":
            sl_val = stop_loss   or (round(price * 0.97, 4) if price else 0)  # sotto entry
            tp_val = take_profit or (round(price * 1.05, 4) if price else 0)  # sopra entry
            icon   = "📈"
        else:  # SHORT
            sl_val = stop_loss   or (round(price * 1.03, 4) if price else 0)  # sopra entry
            tp_val = take_profit or (round(price * 0.95, 4) if price else 0)  # sotto entry
            icon   = "📉"

        data = {
            "symbol": symbol, "entry": price, "stop_loss": sl_val,
            "take_profit": tp_val, "confidence": confidence,
            "consensus": consensus, "token": token, "direction": direction,
            "created_at": datetime.now().isoformat(), "source_data": source_data,
        }
        with self._pending_lock:
            self._pending_confirms[token] = data

        # Curăță tokenele expirate (>15 min)
        now = time.time()
        with self._pending_lock:
            old = [t for t, d in self._pending_confirms.items()
                   if (now - datetime.fromisoformat(d["created_at"]).timestamp()) > 900]
            for t in old:
                del self._pending_confirms[t]

        mode = "PAPER" if self.paper_mode else "LIVE"
        msg = (
            f"{icon} <b>SEMNAL {direction} — {symbol}</b> [Confirmare necesară]\n"
            f"Consens: <b>{consensus}</b> | Conf: <b>{confidence}%</b>\n"
            f"Preț: <code>${price:.4f}</code>\n"
            f"SL: <code>${sl_val:.4f}</code> | TP: <code>${tp_val:.4f}</code>\n"
            f"Mod: <b>{mode}</b>\n\n"
            f"Token: <code>{token}</code>\n"
            f"Execută: <code>/alpacconfirm {token}</code>\n"
            f"Anulează: <code>/alpaccancel {token}</code>"
        )
        self._notify_admins(msg)
        logger.info(f"[AlpacaExecutor] {symbol} ({direction}): confirmare așteptată token={token}")
        return {"action": "pending_confirm", "token": token, "symbol": symbol,
                "price": price, "direction": direction}

    def confirm_trade(self, token: str) -> dict:
        """Confirmare manuală trade din Telegram — suportă atât SHORT cât și LONG."""
        with self._pending_lock:
            data = self._pending_confirms.pop(token, None)
        if not data:
            return {"ok": False, "reason": "token_invalid_or_expired"}
        direction = str(data.get("direction", "SHORT")).upper()
        if direction == "LONG":
            result = self._execute_long_auto(
                symbol      = data["symbol"],
                entry       = data.get("entry"),
                stop_loss   = data.get("stop_loss"),
                take_profit = data.get("take_profit"),
                confidence  = data.get("confidence", 75),
                consensus   = data.get("consensus", "2/3"),
                top_signal  = "LONG_CONFIRMED",
                source_data = data.get("source_data", {}),
                auto        = True,
            )
        else:
            result = self._execute_short_auto(
                symbol      = data["symbol"],
                entry       = data.get("entry"),
                stop_loss   = data.get("stop_loss"),
                take_profit = data.get("take_profit"),
                confidence  = data.get("confidence", 75),
                consensus   = data.get("consensus", "2/3"),
                top_signal  = "SHORT_CONFIRMED",
                source_data = data.get("source_data", {}),
                auto        = True,
            )
        result["ok"] = result.get("action") not in ("error", "skip")
        return result

    def cancel_trade(self, token: str) -> dict:
        with self._pending_lock:
            data = self._pending_confirms.pop(token, None)
        if not data:
            return {"action": "error", "reason": "token_not_found"}
        return {"action": "canceled", "symbol": data.get("symbol"), "token": token}

    # ── Execuție SHORT ────────────────────────────────────────────────────────

    def _execute_short_auto(
        self, symbol, entry, stop_loss, take_profit,
        confidence, consensus, top_signal, source_data, auto=True,
        quantity: int = 0,
    ) -> dict:
        """
        Plasează ordin SHORT via Alpaca REST API.

        Strategie ordine:
          1. Încearcă bracket order (entry + SL stop + TP limit ca OCO).
             → Când SL sau TP se execută, celălalt e anulat automat de Alpaca.
          2. Dacă bracket eșuează (ex. piața închisă, short-sell restrict),
             plasează entry simplu și programează SL/TP la primul ciclu de monitor.
        """

        with self._active_lock:
            if symbol in self._active_symbols:
                return {"action": "skip", "reason": "already_active", "symbol": symbol}

        # Preia ÎNTOTDEAUNA prețul live — entry din AI poate fi vechi (stale)
        # Alpaca validează stop_loss față de prețul REAL la momentul ordinului
        live_price = float(self._get_current_bid(symbol) or 0)
        ai_entry   = float(entry or 0)
        # Folosim live_price ca baza; dacă AI-ul a dat un entry mai conservator
        # (mai mare = mai rău pt SHORT), îl respectăm
        price = live_price if live_price > 0 else ai_entry
        if price <= 0:
            return {"action": "error", "reason": "price_unavailable", "symbol": symbol}

        # Calculam SL/TP față de prețul live (nu AI entry stale)
        sl  = round(float(stop_loss  or price * (1 + self.trailing_pct / 100.0)), 4)
        tp  = round(float(take_profit or price * 0.95), 4)

        # ── Validare direcție SHORT față de prețul LIVE ───────────────────────
        # Alpaca: stop_loss.stop_price >= fill_price + 0.01
        # Pentru market orders, fill_price ≈ live_price
        if sl <= price:
            sl = round(price * (1 + self.trailing_pct / 100.0), 4)
        sl = max(sl, round(price + 0.02, 4))   # margine minimă +2 cenți față de live
        if tp >= price:
            tp = round(price * 0.95, 4)
        tp = min(tp, round(price - 0.01, 4))

        qty = int(quantity) if int(quantity or 0) > 0 else self._calc_atr_qty(symbol)
        cid = f"ALP_{symbol}_{uuid.uuid4().hex[:8].upper()}"
        mode_str = "PAPER" if self.paper_mode else "LIVE"

        alp_response  = None
        alp_order_id  = ""
        sl_order_id   = ""
        tp_order_id   = ""
        used_bracket  = False
        shortable_ok  = True
        shortable_msg = ""
        self._last_api_error = ""

        # ── Pre-flight: verificare shortability ───────────────────────────────
        if self.is_configured():
            shortable_ok, shortable_msg = self.check_shortable(symbol)
            if not shortable_ok:
                logger.warning(f"[AlpacaExecutor] SHORT respins: {shortable_msg}")
                self._notify_admins(
                    f"❌ <b>SHORT RESPINS [{mode_str}] — {symbol}</b>\n"
                    f"⚠️ {shortable_msg}\n"
                    f"💡 Alege un simbol cu <b>easy_to_borrow=True</b> pe Alpaca."
                )
                return {"action": "error", "reason": "not_shortable",
                        "symbol": symbol, "detail": shortable_msg}

        if auto and self.is_configured():
            # ── Încearcă 1: bracket MARKET (execuție imediată garantată) ─────
            bracket_market = {
                "symbol":          symbol,
                "qty":             str(qty),
                "side":            "sell",
                "type":            "market",
                "time_in_force":   "day",
                "order_class":     "bracket",
                "client_order_id": cid,
                "take_profit": {"limit_price": _alpaca_price(tp)},
                "stop_loss":   {"stop_price":  _alpaca_price(sl)},
            }
            alp_response = self._api_post("orders", bracket_market)

            if alp_response and alp_response.get("id"):
                alp_order_id = str(alp_response.get("id", ""))
                used_bracket = True
                for leg in (alp_response.get("legs") or []):
                    leg_type = str(leg.get("order_type", leg.get("type", ""))).lower()
                    if leg_type in ("stop", "stop_limit"):
                        sl_order_id = str(leg.get("id", ""))
                    elif leg_type == "limit":
                        tp_order_id = str(leg.get("id", ""))
                logger.info(
                    f"[AlpacaExecutor] BRACKET SHORT MARKET: {symbol} x{qty} "
                    f"SL=${sl} TP=${tp} [{mode_str}] id={alp_order_id}"
                )
            else:
                # ── Încearcă 2: bracket LIMIT IOC (execuție imediată sau anulare) ──
                # IOC = Immediate Or Cancel — NU lasă ordinul pending (GTC ar rămâne
                # în "Recent Orders" fără să se execute niciodată dacă prețul se mișcă)
                logger.warning(f"[AlpacaExecutor] Bracket MARKET eșuat {symbol} — încerc LIMIT IOC")
                cid2 = cid + "_L"
                bracket_limit = {
                    "symbol":          symbol,
                    "qty":             str(qty),
                    "side":            "sell",
                    "type":            "limit",
                    "limit_price":     _alpaca_price(price),
                    "time_in_force":   "day",   # DAY: expiră la final de zi, nu GTC
                    "order_class":     "bracket",
                    "client_order_id": cid2,
                    "take_profit": {"limit_price": _alpaca_price(tp)},
                    "stop_loss":   {"stop_price":  _alpaca_price(sl)},
                }
                alp_response = self._api_post("orders", bracket_limit)
                if alp_response and alp_response.get("id"):
                    alp_order_id = str(alp_response.get("id", ""))
                    used_bracket = True
                    for leg in (alp_response.get("legs") or []):
                        leg_type = str(leg.get("order_type", leg.get("type", ""))).lower()
                        if leg_type in ("stop", "stop_limit"):
                            sl_order_id = str(leg.get("id", ""))
                        elif leg_type == "limit":
                            tp_order_id = str(leg.get("id", ""))
                    logger.info(
                        f"[AlpacaExecutor] BRACKET SHORT LIMIT DAY: {symbol} x{qty} @ ${price:.4f} "
                        f"SL=${sl} TP=${tp} [{mode_str}] id={alp_order_id}"
                    )
                else:
                    # Dacă Alpaca a returnat explicit "cannot be sold short" →
                    # nu mai are rost să încercăm MARKET simplu (va eșua la fel)
                    if "cannot be sold short" in (self._last_api_error or "").lower():
                        logger.warning(
                            f"[AlpacaExecutor] {symbol} blocat de Alpaca — "
                            f"'cannot be sold short' (chiar și în paper mode)"
                        )
                        alp_response = None
                    else:
                        # ── Fallback final: ordin MARKET simplu (garantat execuție) ─
                        logger.warning(f"[AlpacaExecutor] Bracket eșuat {symbol} — fallback MARKET simplu")
                        simple_body = {
                            "symbol":          symbol,
                            "qty":             str(qty),
                            "side":            "sell",
                            "type":            "market",
                            "time_in_force":   "day",
                            "client_order_id": cid + "_M",
                        }
                        alp_response = self._api_post("orders", simple_body)
                        if alp_response and alp_response.get("id"):
                            alp_order_id = str(alp_response.get("id", ""))
                            logger.info(
                                f"[AlpacaExecutor] SIMPLE SHORT MARKET: {symbol} x{qty} "
                                f"[{mode_str}] id={alp_order_id}"
                            )
                        else:
                            alp_response = None
                            logger.warning(f"[AlpacaExecutor] SHORT eșuat complet: {symbol}")

            if alp_response:
                with self._active_lock:
                    self._active_symbols.add(symbol)
                if _LEARNER_OK:
                    try:
                        _get_learner().record_entry(
                            client_order_id=cid,
                            symbol=symbol,
                            side="short",
                            entry_price=price,
                            stop_loss=sl,
                            take_profit=tp,
                            confidence=confidence,
                            consensus=str(consensus),
                            top_signal=str(top_signal),
                            paper_mode=self.paper_mode,
                        )
                    except Exception as _le:
                        logger.debug("[TradeLearner] record_entry SHORT: %s", _le)

        # ── Salvare în DB ─────────────────────────────────────────────────────
        try:
            with sqlite3.connect(ORDERS_DB) as conn:
                conn.execute("""
                    INSERT OR IGNORE INTO alpaca_orders
                    (client_order_id, alpaca_order_id, symbol, side, order_type,
                     quantity, limit_price, stop_loss, take_profit,
                     sl_order_id, tp_order_id,
                     status, paper_mode, source_signal, consensus, confidence, alpaca_response)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, (
                    cid, alp_order_id, symbol, "sell", "bracket" if used_bracket else "limit",
                    qty, price, sl, tp,
                    sl_order_id, tp_order_id,
                    "new" if alp_response else "error",
                    1 if self.paper_mode else 0,
                    top_signal, consensus, confidence,
                    json.dumps(alp_response or {}),
                ))
        except Exception as e:
            logger.debug(f"[AlpacaExecutor] DB insert {cid}: {e}")

        # ── Notificare Telegram ───────────────────────────────────────────────
        if alp_response:
            bracket_note = (
                "\n\n📋 <b>Alpaca a creat automat 2 ordine BUY</b> (cover SHORT):\n"
                "  • BUY STOP @ <code>${:.4f}</code> = Stop Loss (prețul urcă)\n"
                "  • BUY LIMIT @ <code>${:.4f}</code> = Take Profit (prețul scade)\n"
                "  ➤ Acestea sunt NORMALE — nu e o cumpărare! Poziția ta este SELL/SHORT."
            ).format(sl, tp) if used_bracket else ""
            self._notify_admins_with_chart(
                f"✅ <b>SHORT EXECUTAT [BRACKET] [{mode_str}] — {symbol}</b>\n"
                f"Preț entry: <code>${price:.4f}</code> | Qty: <b>{qty}</b>\n"
                f"SL (Buy Stop):   <code>${sl:.4f}</code>\n"
                f"TP (Buy Limit):  <code>${tp:.4f}</code>\n"
                f"Consens: {consensus} | Conf: {confidence}%\n"
                f"Order ID: <code>{alp_order_id}</code>"
                f"{bracket_note}",
                symbol=symbol, entry=price, sl=sl, tp=tp, direction="SHORT"
            )
        else:
            err_detail = self._last_api_error or "necunoscut"
            err_lower  = err_detail.lower()
            if "cannot be sold short" in err_lower:
                reason_msg = (
                    f"🚫 <b>{symbol} NU poate fi vândut short</b> pe Alpaca.\n"
                    f"Alpaca blochează short-ul pe acest simbol chiar și în paper mode.\n"
                    f"💡 Alege un simbol diferit (ex: AAPL, TSLA, NVDA)."
                )
            else:
                reason_msg = (
                    f"⚠️ Eroare Alpaca: <code>{err_detail}</code>\n\n"
                    f"💡 Cauze posibile:\n"
                    f"  • Piața e închisă sau pre/post-market\n"
                    f"  • Contul nu are margin activat\n"
                    f"  • API key invalid sau expirat"
                )
            self._notify_admins(
                f"❌ <b>SHORT EȘUAT [{mode_str}] — {symbol}</b>\n"
                f"Preț: <code>${price:.4f}</code> | Qty: <b>{qty}</b>\n"
                f"{reason_msg}"
            )
            reason_key = "cannot_be_sold_short" if "cannot be sold short" in err_lower else "api_rejected"

        return {
            "action":          "executed" if alp_response else "error",
            "client_order_id": cid,
            "order_id":        alp_order_id,
            "symbol":          symbol,
            "price":           price,
            "stop_loss":       sl,
            "take_profit":     tp,
            "quantity":        qty,
            "mode":            mode_str,
            "bracket":         used_bracket,
            "reason":          "" if alp_response else (
                "cannot_be_sold_short" if "cannot be sold short" in (self._last_api_error or "").lower()
                else (self._last_api_error or "api_rejected")
            ),
        }

    # ── Execuție LONG ─────────────────────────────────────────────────────────

    def _execute_long_auto(
        self, symbol, entry, stop_loss, take_profit,
        confidence, consensus, top_signal, source_data, auto=True,
        quantity: int = 0,
    ) -> dict:
        """
        Plasează ordin LONG (buy) via Alpaca REST API cu bracket SL+TP.

        Logică LONG:
          - Entry: BUY la prețul curent (ask/market)
          - SL: stop DEDESUBT entry (ex: -3%) → ordin SELL stop
          - TP: limit DEASUPRA entry (ex: +5%) → ordin SELL limit
          - Bracket OCO: când SL sau TP se execută, celălalt se anulează automat
        """
        with self._active_lock:
            if symbol in self._active_symbols:
                return {"action": "skip", "reason": "already_active", "symbol": symbol}

        # Preia ÎNTOTDEAUNA prețul live — entry din AI poate fi vechi (stale)
        live_price = float(self._get_current_ask(symbol) or 0)
        ai_entry   = float(entry or 0)
        price = live_price if live_price > 0 else ai_entry
        if price <= 0:
            return {"action": "error", "reason": "price_unavailable", "symbol": symbol}

        sl  = round(float(stop_loss   or price * (1 - self.trailing_pct / 100.0)), 4)
        tp  = round(float(take_profit or price * 1.05), 4)

        # ── Validare direcție LONG față de prețul LIVE ────────────────────────
        # Alpaca: stop_loss.stop_price <= fill_price - 0.01
        if sl >= price:
            sl = round(price * (1 - self.trailing_pct / 100.0), 4)
        sl = min(sl, round(price - 0.02, 4))   # margine minimă -2 cenți față de live
        if tp <= price:
            tp = round(price * 1.05, 4)
        tp = max(tp, round(price + 0.01, 4))

        qty = int(quantity) if int(quantity or 0) > 0 else self._calc_atr_qty(symbol)
        cid = f"ALP_L_{symbol}_{uuid.uuid4().hex[:8].upper()}"
        mode_str = "PAPER" if self.paper_mode else "LIVE"

        alp_response = None
        alp_order_id = ""
        sl_order_id  = ""
        tp_order_id  = ""
        used_bracket = False

        if auto and self.is_configured():
            # ── Încearcă 1: bracket MARKET (execuție imediată) ───────────────
            bracket_market = {
                "symbol":          symbol,
                "qty":             str(qty),
                "side":            "buy",
                "type":            "market",
                "time_in_force":   "day",
                "order_class":     "bracket",
                "client_order_id": cid,
                "take_profit": {"limit_price": _alpaca_price(tp)},
                "stop_loss":   {"stop_price":  _alpaca_price(sl)},
            }
            alp_response = self._api_post("orders", bracket_market)

            if alp_response and alp_response.get("id"):
                alp_order_id = str(alp_response.get("id", ""))
                used_bracket = True
                for leg in (alp_response.get("legs") or []):
                    leg_type = str(leg.get("order_type", leg.get("type", ""))).lower()
                    if leg_type in ("stop", "stop_limit"):
                        sl_order_id = str(leg.get("id", ""))
                    elif leg_type == "limit":
                        tp_order_id = str(leg.get("id", ""))
                logger.info(
                    f"[AlpacaExecutor] BRACKET LONG MARKET: {symbol} x{qty} "
                    f"SL=${sl} TP=${tp} [{mode_str}] id={alp_order_id}"
                )
            else:
                # ── Încearcă 2: bracket LIMIT ────────────────────────────────
                logger.warning(f"[AlpacaExecutor] Bracket LONG MARKET eșuat {symbol} — încerc LIMIT DAY")
                cid2 = cid + "_L"
                bracket_limit = {
                    "symbol":          symbol,
                    "qty":             str(qty),
                    "side":            "buy",
                    "type":            "limit",
                    "limit_price":     _alpaca_price(price),
                    "time_in_force":   "day",   # DAY: expiră la final de zi, nu GTC
                    "order_class":     "bracket",
                    "client_order_id": cid2,
                    "take_profit": {"limit_price": _alpaca_price(tp)},
                    "stop_loss":   {"stop_price":  _alpaca_price(sl)},
                }
                alp_response = self._api_post("orders", bracket_limit)
                if alp_response and alp_response.get("id"):
                    alp_order_id = str(alp_response.get("id", ""))
                    used_bracket = True
                    for leg in (alp_response.get("legs") or []):
                        leg_type = str(leg.get("order_type", leg.get("type", ""))).lower()
                        if leg_type in ("stop", "stop_limit"):
                            sl_order_id = str(leg.get("id", ""))
                        elif leg_type == "limit":
                            tp_order_id = str(leg.get("id", ""))
                    logger.info(
                        f"[AlpacaExecutor] BRACKET LONG LIMIT DAY: {symbol} x{qty} @ ${price:.4f} "
                        f"SL=${sl} TP=${tp} [{mode_str}] id={alp_order_id}"
                    )
                else:
                    # ── Fallback final: MARKET simplu (garantat execuție) ──────
                    logger.warning(f"[AlpacaExecutor] Bracket eșuat {symbol} — fallback MARKET simplu")
                    simple_body = {
                        "symbol":          symbol,
                        "qty":             str(qty),
                        "side":            "buy",
                        "type":            "market",
                        "time_in_force":   "day",
                        "client_order_id": cid + "_M",
                    }
                    alp_response = self._api_post("orders", simple_body)
                    if alp_response and alp_response.get("id"):
                        alp_order_id = str(alp_response.get("id", ""))
                        logger.info(
                            f"[AlpacaExecutor] SIMPLE LONG MARKET: {symbol} x{qty} "
                            f"[{mode_str}] id={alp_order_id}"
                        )
                    else:
                        alp_response = None
                        logger.warning(f"[AlpacaExecutor] LONG eșuat complet: {symbol}")

            if alp_response:
                with self._active_lock:
                    self._active_symbols.add(symbol)
                if _LEARNER_OK:
                    try:
                        _get_learner().record_entry(
                            client_order_id=cid,
                            symbol=symbol,
                            side="long",
                            entry_price=price,
                            stop_loss=sl,
                            take_profit=tp,
                            confidence=confidence,
                            consensus=str(consensus),
                            top_signal=str(top_signal),
                            paper_mode=self.paper_mode,
                        )
                    except Exception as _le:
                        logger.debug("[TradeLearner] record_entry LONG: %s", _le)

        # Salvare DB
        try:
            with sqlite3.connect(ORDERS_DB) as conn:
                conn.execute("""
                    INSERT OR IGNORE INTO alpaca_orders
                    (client_order_id, alpaca_order_id, symbol, side, order_type,
                     quantity, limit_price, stop_loss, take_profit,
                     sl_order_id, tp_order_id,
                     status, paper_mode, confidence, consensus, source_signal, alpaca_response, created_at)
                    VALUES (?,?,?,'buy','limit',?,?,?,?,?,?,'open',?,?,?,?,?,CURRENT_TIMESTAMP)
                """, (
                    cid, alp_order_id, symbol,
                    qty, round(price, 4), sl, tp,
                    sl_order_id, tp_order_id,
                    1 if self.paper_mode else 0,
                    confidence, consensus, top_signal,
                    json.dumps(alp_response or {}),
                ))
                conn.commit()
        except Exception as db_err:
            logger.warning(f"[AlpacaExecutor] LONG DB save: {db_err}")

        bracket_tag = " [BRACKET OCO]" if used_bracket else ""
        icon = "✅" if alp_response else "❌"
        msg = (
            f"{icon} <b>LONG {'EXECUTAT' if alp_response else 'EȘUAT'}{bracket_tag} [{mode_str}] — {symbol}</b>\n"
            f"Consens: <b>{consensus}</b> | Conf: <b>{confidence}%</b>\n"
            f"Preț: <code>${price:.4f}</code> | Qty: <b>{qty}</b>\n"
            f"SL: <code>${sl:.4f}</code> | TP: <code>${tp:.4f}</code>\n"
            f"Client ID: <code>{cid}</code>"
        )
        if alp_response:
            self._notify_admins_with_chart(msg, symbol=symbol, entry=price, sl=sl, tp=tp, direction="LONG")
        else:
            self._notify_admins(msg)

        return {
            "action":          "long_executed" if alp_response else "long_failed",
            "symbol":          symbol,
            "entry":           price,
            "stop_loss":       sl,
            "take_profit":     tp,
            "quantity":        qty,
            "order_id":        alp_order_id,
            "client_order_id": cid,
            "bracket":         used_bracket,
            "paper":           self.paper_mode,
            "status":          "executed" if alp_response else "failed",
        }

    def _get_current_ask(self, symbol: str) -> float | None:
        """Obține prețul ask curent pentru un simbol (pentru ordine LONG)."""
        for path in (
            f"stocks/{symbol}/quotes/latest?feed=iex",
            f"stocks/{symbol}/quotes/latest",
        ):
            try:
                data = self._api_get(path, data_api=True)   # data_api=True → data.alpaca.markets
                if data:
                    q   = data.get("quote") or data
                    ask = float(q.get("ap", q.get("ask_price", 0)) or 0)
                    if ask > 0:
                        return ask
            except Exception:
                pass
        # Fallback: bid ≈ ask pentru stocuri lichide
        return self._get_current_bid(symbol)

    # ── Modificare Stop Loss ──────────────────────────────────────────────────

    def modify_stop_loss(self, symbol: str, new_sl: float) -> dict:
        """
        Modifica stop-loss-ul pentru o pozitie deschisa.
        Cauta ordinul SL activ in DB si il modifica via PATCH pe Alpaca.
        Returneaza {"ok": True/False, "source": "alpaca"/"db", "reason": "..."}.
        """
        sym = symbol.upper().strip()
        if not self.is_configured():
            return {"ok": False, "reason": "alpaca_not_configured"}

        # 1. Gaseste sl_order_id din DB
        sl_order_id = ""
        try:
            with sqlite3.connect(ORDERS_DB) as conn:
                row = conn.execute(
                    "SELECT sl_order_id, stop_loss FROM alpaca_orders "
                    "WHERE symbol=? AND status NOT IN ('filled','canceled','expired','closed') "
                    "ORDER BY id DESC LIMIT 1",
                    (sym,)
                ).fetchone()
            if row:
                sl_order_id = str(row[0] or "")
        except Exception as e:
            logger.debug(f"[AlpacaExecutor] modify_sl DB lookup {sym}: {e}")

        # 2. Incearca PATCH pe ordinul SL existent
        if sl_order_id:
            patch = self._api_patch(f"orders/{sl_order_id}",
                                    {"stop_price": str(new_sl)})
            if patch:
                try:
                    with sqlite3.connect(ORDERS_DB) as conn:
                        conn.execute(
                            "UPDATE alpaca_orders SET stop_loss=?, updated_at=CURRENT_TIMESTAMP "
                            "WHERE sl_order_id=?",
                            (new_sl, sl_order_id)
                        )
                except Exception:
                    pass
                logger.info(f"[AlpacaExecutor] SL {sym} → ${new_sl:.4f} via PATCH")
                return {"ok": True, "source": "alpaca", "new_sl": new_sl,
                        "order_id": sl_order_id}

        # 3. Fallback: cancel + recrea SL standalone
        positions = self.get_open_positions()
        qty = 0
        pos_side = "short"
        for p in (positions or []):
            if str(p.get("symbol","")).upper() == sym:
                qty = int(abs(float(p.get("qty", 0)) or 0))
                raw_qty = float(p.get("qty", 0) or 0)
                pos_side = "short" if (raw_qty < 0 or
                                       str(p.get("side","")).lower() == "short") else "long"
                break
        if qty <= 0:
            qty = self.shares

        # Anuleaza vechiul SL daca exista
        if sl_order_id:
            self._api_delete(f"orders/{sl_order_id}")

        # Creeaza nou SL
        sl_side = "buy" if pos_side == "short" else "sell"
        cid_parent = f"MAN_{sym}_{uuid.uuid4().hex[:6].upper()}"
        new_sl_id = self._place_stop_order(sym, qty, new_sl, cid_parent, "SL", side=sl_side)
        if new_sl_id:
            try:
                with sqlite3.connect(ORDERS_DB) as conn:
                    conn.execute(
                        "UPDATE alpaca_orders SET stop_loss=?, sl_order_id=?, "
                        "updated_at=CURRENT_TIMESTAMP WHERE symbol=? "
                        "AND status NOT IN ('filled','canceled','expired','closed')",
                        (new_sl, new_sl_id, sym)
                    )
            except Exception:
                pass
            logger.info(f"[AlpacaExecutor] SL {sym} → ${new_sl:.4f} (recreated)")
            return {"ok": True, "source": "alpaca_recreated", "new_sl": new_sl,
                    "order_id": new_sl_id}

        return {"ok": False, "reason": "sl_order_not_found_or_patch_failed"}

    # ── Închidere poziție ─────────────────────────────────────────────────────

    def close_position(self, symbol: str) -> dict:
        """Închide/acoperă o poziție deschisă pe symbol."""
        sym = symbol.upper().strip()
        cid = f"COVER_{sym}_{uuid.uuid4().hex[:6].upper()}"

        if self.is_configured():
            resp = self._api_delete(f"positions/{sym}")
            if resp is not False:
                with self._active_lock:
                    self._active_symbols.discard(sym)
                self._notify_admins(
                    f"🔒 <b>POZIȚIE ÎNCHISĂ — {sym}</b>\n"
                    f"Client ID: <code>{cid}</code>"
                )
                return {"action": "closed", "symbol": sym, "client_order_id": cid}
            # Fallback: plasează ordin de închidere (buy pt SHORT, sell pt LONG)
            price = self._get_current_bid(sym) or 0
            positions = self.get_open_positions()
            qty = 0
            pos_side = "short"  # implicit SHORT (backward compat)
            for p in (positions or []):
                if str(p.get("symbol","")).upper() == sym:
                    qty = int(abs(float(p.get("qty", 0)) or 0))
                    raw_qty = float(p.get("qty", 0) or 0)
                    pos_side = "short" if (raw_qty < 0 or
                                           str(p.get("side","")).lower() == "short") else "long"
                    break
            if qty <= 0:
                qty = self.shares
            # SHORT → acoperim cu BUY | LONG → închidem cu SELL
            close_side = "buy" if pos_side == "short" else "sell"
            body = {
                "symbol": sym, "qty": str(qty), "side": close_side,
                "type": "market", "time_in_force": "day",
                "client_order_id": cid,
            }
            resp2 = self._api_post("orders", body)
            if resp2:
                with self._active_lock:
                    self._active_symbols.discard(sym)
                return {"action": "closed", "symbol": sym, "client_order_id": cid,
                        "order_id": resp2.get("id", "")}
            return {"action": "error", "reason": "close_failed", "symbol": sym}

        # DEMO
        with self._active_lock:
            self._active_symbols.discard(sym)
        return {"action": "closed_demo", "symbol": sym, "client_order_id": cid}

    # ── Info cont & poziții ───────────────────────────────────────────────────

    def get_account_info(self) -> dict | None:
        """Returnează informații cont Alpaca (buying power, equity, etc.)."""
        if not self.is_configured():
            return None
        data = self._api_get("account")
        if data and isinstance(data, dict):
            return {
                "account_id":    data.get("id", ""),
                "status":        data.get("status", ""),
                "equity":        float(data.get("equity", 0) or 0),
                "buying_power":  float(data.get("buying_power", 0) or 0),
                "cash":          float(data.get("cash", 0) or 0),
                "paper":         self.paper_mode,
            }
        return None

    def get_open_positions(self) -> list:
        """Returnează lista pozițiilor deschise."""
        if not self.is_configured():
            return []
        data = self._api_get("positions")
        if isinstance(data, list):
            return data
        return []

    def get_orders(self, status: str = "open") -> list:
        """Returnează ordinele cu statusul specificat."""
        if not self.is_configured():
            return []
        data = self._api_get(f"orders?status={status}&limit=100")
        if isinstance(data, list):
            return data
        return []

    def get_open_orders(self) -> list:
        """Alias pentru get_orders('open') — returnează toate ordinele active."""
        return self.get_orders("open")

    def format_status_message_for_telegram(self, user_id: str = "") -> str:
        """
        Returnează un mesaj HTML complet cu statusul contului Alpaca:
        cont, buying power, poziții deschise, ordine active.
        Folosit de /alpaca și callback-ul alpaca_status din Telegram.
        """
        mode_str  = "📄 PAPER" if self.paper_mode else "🔴 LIVE REAL"
        lines: list[str] = [f"<b>📊 Alpaca Status — {mode_str}</b>\n"]

        # ── Cont ─────────────────────────────────────────────────────────────
        acct = self.get_account_info()
        if acct:
            lines.append(
                f"💰 <b>Equity:</b>       <code>${acct['equity']:,.2f}</code>\n"
                f"💳 <b>Buying power:</b> <code>${acct['buying_power']:,.2f}</code>\n"
                f"🏦 <b>Cash:</b>         <code>${acct['cash']:,.2f}</code>\n"
                f"🔖 <b>Status cont:</b>  <code>{acct['status']}</code>"
            )
        else:
            lines.append("⚠️ Cont indisponibil (API key invalid?)")

        # ── Poziții deschise ─────────────────────────────────────────────────
        positions = self.get_open_positions()
        lines.append(f"\n\n<b>📌 Poziții deschise: {len(positions)}</b>")
        if positions:
            for p in positions[:10]:
                sym   = p.get("symbol", "?")
                qty   = float(p.get("qty", 0))
                side  = "SHORT" if qty < 0 else "LONG"
                entry = float(p.get("avg_entry_price", 0) or 0)
                cur   = float(p.get("current_price",   0) or 0)
                unr   = float(p.get("unrealized_pl",   0) or 0)
                icon  = "📉" if side == "SHORT" else "📈"
                sign  = "+" if unr >= 0 else ""
                lines.append(
                    f"\n  {icon} <b>{sym}</b> [{side}] x{abs(qty):.0f} "
                    f"@ <code>${entry:.2f}</code> → <code>${cur:.2f}</code> "
                    f"P&L: <code>{sign}${unr:.2f}</code>"
                )
            if len(positions) > 10:
                lines.append(f"\n  … și {len(positions)-10} mai multe")
        else:
            lines.append("\n  — nicio poziție deschisă")

        # ── Ordine active ────────────────────────────────────────────────────
        orders = self.get_orders("open")
        # filtrăm picioarele bracket (OCO) — sunt gestionate de Alpaca automat
        main_orders = [
            o for o in orders
            if o.get("order_class") not in ("oco",) and
               "_SLT" not in str(o.get("client_order_id","")) and
               "_TPT" not in str(o.get("client_order_id",""))
        ]
        lines.append(f"\n\n<b>📋 Ordine active: {len(main_orders)}</b>")
        if main_orders:
            for o in main_orders[:8]:
                sym   = o.get("symbol","?")
                side  = str(o.get("side","")).upper()
                qty   = o.get("qty","?")
                otype = o.get("type","")
                lp    = o.get("limit_price") or ""
                sp    = o.get("stop_price")  or ""
                price_str = ""
                if lp:
                    price_str += f" limit ${lp}"
                if sp:
                    price_str += f" stop ${sp}"
                lines.append(f"\n  • <b>{sym}</b> {side} x{qty} [{otype}]{price_str}")
        else:
            lines.append("\n  — niciun ordin activ")

        # ── Config local ─────────────────────────────────────────────────────
        lines.append(
            f"\n\n<b>⚙️ Config executor:</b>\n"
            f"  Shares: <code>{self.shares}</code> | "
            f"Trail: <code>{self.trailing_pct}%</code> | "
            f"Auto: <code>{'da' if self.auto_execute else 'nu'}</code> | "
            f"2/3: <code>{'da' if self.auto_execute_2_3 else 'nu'}</code>\n"
            f"  P&L azi: <code>${self._daily_pnl:+.2f}</code>"
        )

        return "".join(lines)

    # ── Trailing stops ────────────────────────────────────────────────────────

    def _apply_trailing_stops(self):
        """
        Trailing SL + TP continuu pentru pozițiile SHORT deschise.

        Logică SHORT:
          SL — DEASUPRA prețului. Coboară când prețul scade (trail_pct% distanță).
               Nu urcă niciodată (nu agravăm riscul).
          TP — DEDESUBT. Coboară și el când prețul scade (trail_pct/2% distanță),
               blocând profit crescând.

        Metodă de update:
          - Dacă SL/TP sunt ordine bracket → PATCH (modificare directă, fără cancel).
          - Dacă sunt ordine standalone (fallback) → cancel + recrare.
          - Dacă nu există ordine SL/TP deloc → le creăm acum ca standalone OCO simulat.

        Detectare închidere poziție:
          La fiecare ciclu verificăm dacă poziția mai există în Alpaca.
          Dacă nu mai există → a fost închisă (SL/TP executat sau manual).
        """
        if self.trailing_pct <= 0:
            return

        # ── 1. Obține pozițiile REALE din Alpaca ─────────────────────────────
        open_positions = self.get_open_positions()
        open_symbols   = {str(p.get("symbol", "")).upper() for p in open_positions}

        # ── 2. Detectează simboluri care nu mai sunt în Alpaca ────────────────
        with self._active_lock:
            tracked = set(self._active_symbols)

        for sym in tracked:
            if sym not in open_symbols:
                # Poziția a fost închisă (SL/TP executat sau manual)
                self._on_position_closed(sym)

        if not open_positions:
            return

        tp_pct = max(self.trailing_pct / 2.0, 1.0)

        for pos in open_positions:
            try:
                symbol = str(pos.get("symbol", "")).upper().strip()
                if not symbol:
                    continue
                side = str(pos.get("side", "")).lower()
                is_long  = (side == "long")
                is_short = (side == "short")
                if not (is_long or is_short):
                    continue
                qty = int(abs(float(pos.get("qty", 0)) or 0))
                if qty <= 0:
                    continue

                current_price = float(pos.get("current_price") or pos.get("lastPrice") or 0)
                if current_price <= 0:
                    current_price = self._get_current_bid(symbol) or 0
                if current_price <= 0:
                    continue

                # Niveluri optime trailing — logică diferă pe direcție
                if is_long:
                    # LONG: SL sub preț (urcă cu prețul), TP deasupra (urcă cu prețul)
                    new_sl = round(current_price * (1 - self.trailing_pct / 100.0), 4)
                    new_tp = round(current_price * (1 + tp_pct / 100.0), 4)
                else:
                    # SHORT: SL deasupra prețului (coboară cu prețul), TP sub preț
                    new_sl = round(current_price * (1 + self.trailing_pct / 100.0), 4)
                    new_tp = round(current_price * (1 - tp_pct / 100.0), 4)

                # Citire DB
                with sqlite3.connect(ORDERS_DB) as conn:
                    row = conn.execute(
                        "SELECT client_order_id, sl_order_id, tp_order_id, "
                        "stop_loss, take_profit, order_type "
                        "FROM alpaca_orders WHERE symbol=? AND "
                        "status NOT IN ('filled','canceled','expired','closed') "
                        "ORDER BY id DESC LIMIT 1",
                        (symbol,)
                    ).fetchone()

                if not row:
                    # Nu avem înregistrare — position poate fi deschisă manual
                    # Creăm SL+TP standalone
                    self._create_standalone_sl_tp(symbol, qty, current_price, new_sl, new_tp,
                                                   pos_side=side)
                    continue

                parent_cid      = row[0] or ""
                old_sl_id       = row[1] or ""
                old_tp_id       = row[2] or ""
                current_sl      = float(row[3] or 0)
                take_profit_raw = row[4]  # None = trailing-only (fără TP)
                trailing_only   = (take_profit_raw is None)
                current_tp      = float(take_profit_raw or 0)
                order_type      = str(row[5] or "limit")
                is_bracket      = (order_type == "bracket")

                # Inițializare valori lipsă
                if current_sl <= 0:
                    current_sl = round(current_price * (1 + self.trailing_pct / 100.0) * 1.005, 4)
                if (not trailing_only) and current_tp <= 0:
                    current_tp = round(current_price * (1 - tp_pct / 100.0) * 0.995, 4)

                min_move = max(current_price * (self.trailing_step_pct / 100.0), 0.01)
                sl_updated = False
                tp_updated = False

                # ══════════════════════════════════════════════════════════════
                # UPDATE SL — direcție specifică poziției
                # SHORT: SL coboară cu prețul (nu urcă niciodată)
                # LONG:  SL urcă cu prețul (nu coboară niciodată)
                # ══════════════════════════════════════════════════════════════
                sl_should_update = (
                    (is_short and new_sl < current_sl - min_move) or
                    (is_long  and new_sl > current_sl + min_move)
                )
                sl_side = "buy" if is_short else "sell"
                if sl_should_update:
                    if old_sl_id:
                        if is_bracket:
                            # PATCH pe ordinul bracket leg → nu recreăm, modificăm direct
                            patch = self._api_patch(f"orders/{old_sl_id}",
                                                    {"stop_price": _alpaca_price(new_sl)})
                            if patch:
                                new_sl_id = old_sl_id  # ID rămâne același
                                sl_updated = True
                            else:
                                # PATCH eșuat → delete + recrea
                                self._api_delete(f"orders/{old_sl_id}")
                                new_sl_id = self._place_stop_order(
                                    symbol, qty, new_sl, parent_cid, "SLT", side=sl_side)
                                sl_updated = bool(new_sl_id)
                        else:
                            # Standalone → cancel + recrea
                            self._api_delete(f"orders/{old_sl_id}")
                            new_sl_id = self._place_stop_order(
                                symbol, qty, new_sl, parent_cid, "SLT", side=sl_side)
                            sl_updated = bool(new_sl_id)
                    else:
                        # Niciun SL existent → creăm
                        new_sl_id = self._place_stop_order(
                            symbol, qty, new_sl, parent_cid, "SLT", side=sl_side)
                        sl_updated = bool(new_sl_id)

                    if sl_updated:
                        with sqlite3.connect(ORDERS_DB) as conn:
                            conn.execute(
                                "UPDATE alpaca_orders SET stop_loss=?, sl_order_id=?, "
                                "updated_at=CURRENT_TIMESTAMP WHERE client_order_id=?",
                                (new_sl, new_sl_id, parent_cid)
                            )
                        logger.info(f"[AlpacaTrailing] {symbol} ({side.upper()}): SL {current_sl:.4f}→{new_sl:.4f}")
                    else:
                        new_sl = current_sl

                # ══════════════════════════════════════════════════════════════
                # UPDATE TP — direcție specifică
                # SHORT: TP coboară cu prețul
                # LONG:  TP urcă cu prețul
                # Sărit complet pentru trailing-only (take_profit IS NULL în DB)
                # ══════════════════════════════════════════════════════════════
                tp_should_update = (not trailing_only) and (
                    (is_short and new_tp < current_tp - min_move) or
                    (is_long  and new_tp > current_tp + min_move)
                )
                tp_side = "buy" if is_short else "sell"
                if tp_should_update:
                    if old_tp_id:
                        if is_bracket:
                            patch = self._api_patch(f"orders/{old_tp_id}",
                                                    {"limit_price": _alpaca_price(new_tp)})
                            if patch:
                                new_tp_id = old_tp_id
                                tp_updated = True
                            else:
                                self._api_delete(f"orders/{old_tp_id}")
                                new_tp_id = self._place_limit_order(
                                    symbol, qty, new_tp, parent_cid, "TPT", side=tp_side)
                                tp_updated = bool(new_tp_id)
                        else:
                            self._api_delete(f"orders/{old_tp_id}")
                            new_tp_id = self._place_limit_order(
                                symbol, qty, new_tp, parent_cid, "TPT", side=tp_side)
                            tp_updated = bool(new_tp_id)
                    else:
                        new_tp_id = self._place_limit_order(
                            symbol, qty, new_tp, parent_cid, "TPT", side=tp_side)
                        tp_updated = bool(new_tp_id)

                    if tp_updated:
                        with sqlite3.connect(ORDERS_DB) as conn:
                            conn.execute(
                                "UPDATE alpaca_orders SET take_profit=?, tp_order_id=?, "
                                "updated_at=CURRENT_TIMESTAMP WHERE client_order_id=?",
                                (new_tp, new_tp_id, parent_cid)
                            )
                        logger.info(f"[AlpacaTrailing] {symbol}: TP {current_tp:.4f}→{new_tp:.4f}")
                    else:
                        new_tp = current_tp

                # Notificare Telegram
                if sl_updated or tp_updated:
                    tag = "SL+TP" if sl_updated and tp_updated else ("SL" if sl_updated else "TP")
                    parts = [f"🔄 <b>Trailing {tag} — {symbol}</b>"]
                    if sl_updated:
                        parts.append(f"SL: <code>${current_sl:.4f}</code> → <code>${new_sl:.4f}</code>")
                    if tp_updated:
                        parts.append(f"TP: <code>${current_tp:.4f}</code> → <code>${new_tp:.4f}</code>")
                    parts.append(f"Preț curent: <code>${current_price:.4f}</code>")
                    self._notify_admins("\n".join(parts))

            except Exception as exc:
                logger.debug(f"[AlpacaTrailing] {pos}: {exc}")

    # ── Helpers trailing ──────────────────────────────────────────────────────

    def _place_stop_order(self, symbol: str, qty: int,
                          stop_price: float, parent_cid: str, tag: str,
                          side: str = "buy") -> str:
        """
        Plasează un ordin stop și returnează ID-ul.
        Returnează '__HELD__' dacă shares-urile sunt blocate în bracket-uri existente
        (403 insufficient qty / held_for_orders) — caller-ul trebuie să skipeze.
        """
        cid  = f"{parent_cid}_{tag}{datetime.now().strftime('%H%M%S')}"
        resp = self._api_post("orders", {
            "symbol": symbol, "qty": str(qty), "side": side,
            "type": "stop", "stop_price": _alpaca_price(stop_price),
            "time_in_force": "gtc", "client_order_id": cid,
        })
        if resp:
            return str(resp.get("id", ""))
        # Detectează "held_for_orders" — shares blocate în bracket existent
        err = (self._last_api_error or "").lower()
        if "insufficient qty" in err or "held_for_orders" in err or "available: 0" in err:
            return "__HELD__"
        return ""

    def _place_limit_order(self, symbol: str, qty: int,
                           limit_price: float, parent_cid: str, tag: str,
                           side: str = "buy") -> str:
        """
        Plasează un ordin limit și returnează ID-ul.
        Returnează '__HELD__' dacă shares-urile sunt blocate în bracket-uri existente.
        """
        cid  = f"{parent_cid}_{tag}{datetime.now().strftime('%H%M%S')}"
        resp = self._api_post("orders", {
            "symbol": symbol, "qty": str(qty), "side": side,
            "type": "limit", "limit_price": _alpaca_price(limit_price),
            "time_in_force": "gtc", "client_order_id": cid,
        })
        if resp:
            return str(resp.get("id", ""))
        err = (self._last_api_error or "").lower()
        if "insufficient qty" in err or "held_for_orders" in err or "available: 0" in err:
            return "__HELD__"
        return ""

    def _create_standalone_sl_tp(self, symbol: str, qty: int,
                                  price: float, sl: float, tp: float,
                                  pos_side: str = "short"):
        """
        Creează SL și TP standalone pentru o poziție fără înregistrare DB.
        Skip automat dacă toate shares-urile sunt deja blocate în bracket-uri existente
        (eroare Alpaca 403 'insufficient qty available' / 'held_for_orders').
        """
        cid = f"MAN_{symbol}_{uuid.uuid4().hex[:6].upper()}"
        sl_side = "buy"  if pos_side == "short" else "sell"
        tp_side = "buy"  if pos_side == "short" else "sell"
        sl_id = self._place_stop_order(symbol, qty, sl, cid, "SL", side=sl_side)

        # Dacă SL-ul a eșuat cu "HELD" (shares blocate în bracket existent) — skip TP
        if sl_id == "__HELD__":
            logger.debug(
                f"[AlpacaTrailing] {symbol}: shares blocate în bracket existent "
                f"— skip standalone SL/TP (bracket legs active)"
            )
            return

        tp_id = self._place_limit_order(symbol, qty, tp, cid, "TP", side=tp_side)
        entry_side = "sell" if pos_side == "short" else "buy"
        if sl_id or tp_id:
            try:
                with sqlite3.connect(ORDERS_DB) as conn:
                    conn.execute("""
                        INSERT OR IGNORE INTO alpaca_orders
                        (client_order_id, symbol, side, order_type, quantity,
                         limit_price, stop_loss, take_profit, sl_order_id, tp_order_id,
                         status, paper_mode)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                    """, (cid, symbol, entry_side, "manual", qty,
                          price, sl, tp, sl_id or "", tp_id or "",
                          "filled", 1 if self.paper_mode else 0))
            except Exception:
                pass
        logger.info(f"[AlpacaTrailing] {symbol}: SL/TP standalone create SL={sl} TP={tp}")

    # ── Execute Trailing Only (no TP = profit nelimitat) ─────────────────────

    def execute_trailing_only(
        self, symbol: str, side: str = "short",
        budget: float = 0.0, qty: int = 0,
        entry_price: float = None,
        confidence: int = 80, consensus: str = "MANUAL",
        source: str = "bulk_open",
    ) -> dict:
        """
        Plasează un ordin MARKET simplu (SHORT sau LONG) fără Take Profit.
        Trailing stop-ul va monitoriza poziția și va muta SL-ul continuu.
        Profitul este nelimitat (nicio limitare de TP).

        budget  = buget în USD. Shares = budget / price (dacă qty=0)
        qty     = număr fix de acțiuni (ignoră budget dacă > 0)
        """
        sym  = symbol.upper().strip()
        side = side.lower().strip()  # "short" sau "long"
        if side not in ("short", "long"):
            return {"action": "error", "reason": "side_invalid", "symbol": sym}

        with self._active_lock:
            if sym in self._active_symbols:
                return {"action": "skip", "reason": "already_active", "symbol": sym}

        # ── Preia prețul live ─────────────────────────────────────────────────
        if side == "short":
            live_price = float(self._get_current_bid(sym) or 0)
        else:
            live_price = float(self._get_current_ask(sym) or 0)
        ai_price = float(entry_price or 0)
        price = live_price if live_price > 0 else ai_price
        if price <= 0:
            return {"action": "error", "reason": "price_unavailable", "symbol": sym}

        # ── Calculează shares din budget ──────────────────────────────────────
        if int(qty or 0) > 0:
            shares = int(qty)
        elif budget > 0:
            shares = max(1, int(budget / price))
        else:
            shares = self.shares
        if shares <= 0:
            return {"action": "error", "reason": "qty_zero", "symbol": sym}

        # ── SL inițial (trailing va actualiza continuu) ───────────────────────
        sl_pct = self.trailing_pct / 100.0
        if side == "short":
            sl_init = round(price * (1 + sl_pct), 4)
            order_side = "sell"
            # Verificare shortability
            if self.is_configured():
                ok, msg = self.check_shortable(sym)
                if not ok:
                    return {"action": "error", "reason": "not_shortable",
                            "symbol": sym, "detail": msg}
        else:
            sl_init = round(price * (1 - sl_pct), 4)
            order_side = "buy"

        cid      = f"TRO_{sym}_{uuid.uuid4().hex[:8].upper()}"
        mode_str = "PAPER" if self.paper_mode else "LIVE"
        alp_resp = None
        alp_id   = ""

        if self.is_configured():
            body = {
                "symbol":          sym,
                "qty":             str(shares),
                "side":            order_side,
                "type":            "market",
                "time_in_force":   "day",
                "client_order_id": cid,
            }
            alp_resp = self._api_post("orders", body)
            if alp_resp and alp_resp.get("id"):
                alp_id = str(alp_resp.get("id", ""))
                with self._active_lock:
                    self._active_symbols.add(sym)
                logger.info(
                    f"[TrailingOnly] {side.upper()} {sym} x{shares} @ ${price:.4f} "
                    f"SL_init=${sl_init:.4f} [{mode_str}] id={alp_id}"
                )
            else:
                alp_resp = None
                logger.warning(f"[TrailingOnly] {sym} ordin eșuat: {self._last_api_error}")

        # ── Salvare DB (take_profit=NULL = trailing only, fără limită profit) ─
        try:
            with sqlite3.connect(ORDERS_DB) as conn:
                conn.execute("""
                    INSERT OR IGNORE INTO alpaca_orders
                    (client_order_id, alpaca_order_id, symbol, side, order_type,
                     quantity, limit_price, stop_loss, take_profit,
                     status, paper_mode, source_signal, consensus, confidence, alpaca_response)
                    VALUES (?,?,?,?,?,?,?,?,NULL,?,?,?,?,?,?)
                """, (
                    cid, alp_id, sym, order_side, "market",
                    shares, price, sl_init,
                    "new" if alp_resp else "error",
                    1 if self.paper_mode else 0,
                    source, consensus, confidence,
                    json.dumps(alp_resp or {}),
                ))
        except Exception as db_err:
            logger.debug(f"[TrailingOnly] DB {cid}: {db_err}")

        # ── Notificare Telegram ────────────────────────────────────────────────
        icon = "✅" if alp_resp else "❌"
        self._notify_admins(
            f"{icon} <b>{'TRAILING-ONLY ' + side.upper()} [{mode_str}] — {sym}</b>\n"
            f"Preț: <code>${price:.4f}</code> | Qty: <b>{shares}</b>"
            + (f" | Budget: <b>${budget:.0f}</b>" if budget > 0 else "") + "\n"
            f"SL inițial: <code>${sl_init:.4f}</code> ({self.trailing_pct:.1f}% trailing)\n"
            f"TP: <b>NELIMITAT</b> — trailing stop continuu\n"
            f"Client ID: <code>{cid}</code>"
        )

        return {
            "action":          f"{side}_executed" if alp_resp else f"{side}_failed",
            "symbol":          sym,
            "side":            side,
            "entry":           price,
            "stop_loss":       sl_init,
            "take_profit":     None,   # fără TP
            "quantity":        shares,
            "budget":          budget,
            "order_id":        alp_id,
            "client_order_id": cid,
            "trailing_only":   True,
            "paper":           self.paper_mode,
            "status":          "executed" if alp_resp else "failed",
        }

    def get_price_history_json(self, symbol: str, limit: int = 120) -> list:
        """
        Returnează ultimele `limit` puncte de preț pentru un simbol.
        Folosit de frontend pentru graficele în timp real.
        Returnează: [{"t": "HH:MM:SS", "p": float}, ...]
        """
        sym = symbol.upper().strip()
        if not self.is_configured():
            return []
        try:
            import yfinance as _yf
            t    = _yf.Ticker(sym)
            hist = t.history(period="1d", interval="1m")
            if hist is None or hist.empty:
                return []
            hist = hist.tail(limit)
            result = []
            for ts, row in hist.iterrows():
                result.append({
                    "t": str(ts.strftime("%H:%M")),
                    "p": round(float(row["Close"]), 4),
                    "v": int(row["Volume"]),
                })
            return result
        except Exception as exc:
            logger.debug(f"[PriceHistory] {sym}: {exc}")
            return []

    def _on_position_closed(self, symbol: str):
        """
        Apelat când o poziție dispare din Alpaca (SL/TP executat sau închis manual).
        Actualizează DB + _active_symbols + notifică Telegram.
        """
        with self._active_lock:
            if symbol not in self._active_symbols:
                return
            self._active_symbols.discard(symbol)

        # Anulează orice ordine SL/TP deschise (pentru siguranță)
        try:
            open_orders = self.get_orders(status="open")
            for o in (open_orders or []):
                if str(o.get("symbol", "")).upper() == symbol:
                    oid = o.get("id", "")
                    if oid:
                        self._api_delete(f"orders/{oid}")
        except Exception:
            pass

        # Marchează în DB ca închis
        try:
            with sqlite3.connect(ORDERS_DB) as conn:
                conn.execute(
                    "UPDATE alpaca_orders SET status='closed', "
                    "updated_at=CURRENT_TIMESTAMP "
                    "WHERE symbol=? AND status NOT IN ('canceled','expired','closed')",
                    (symbol,)
                )
        except Exception:
            pass

        if _LEARNER_OK:
            try:
                _get_learner().record_outcome(
                    symbol=symbol, outcome="manual",
                    exit_price=0.0, pnl=None,
                )
            except Exception as _le:
                logger.debug("[TradeLearner] outcome manual: %s", _le)

        logger.info(f"[AlpacaTrailing] {symbol}: poziție ÎNCHISĂ — curățat ordine și DB")
        self._notify_admins(
            f"🔒 <b>POZIȚIE ÎNCHISĂ — {symbol}</b>\n"
            f"SL sau TP executat / închis manual.\n"
            f"Ordine reziduale anulate automat."
        )

    # ── Monitor loop ──────────────────────────────────────────────────────────

    def _monitor_loop(self):
        """Thread background — sincronizare ordine și trailing stops."""
        time.sleep(30)
        while True:
            try:
                if self.is_configured():
                    self._sync_orders_and_pnl()
                if self.trailing_enabled:
                    self._apply_trailing_stops()
            except Exception as exc:
                logger.debug(f"[AlpacaMonitor] eroare: {exc}", exc_info=True)
            time.sleep(max(5, self.monitor_interval))

    def _sync_orders_and_pnl(self):
        """
        Sincronizează ordinele cu Alpaca și actualizează P&L.

        Verifică:
          1. Ordinul principal (entry SHORT)
          2. Ordinul SL (stop) — dacă s-a executat = poziție închisă la pierdere
          3. Ordinul TP (limit) — dacă s-a executat = poziție închisă la profit
          4. Pozițiile reale din Alpaca — detectare închidere din exterior
        """
        if not self.is_configured():
            return
        today = datetime.now().date()
        if today != self._daily_pnl_date:
            self._daily_pnl = 0.0
            self._daily_pnl_date = today

        # ── Pozițiile REALE curente din Alpaca ────────────────────────────────
        try:
            real_positions = self.get_open_positions()
            open_syms = {str(p.get("symbol","")).upper() for p in real_positions}
        except Exception:
            open_syms = None  # Nu putem ști — skip verificare poziții

        # ── Preia rândurile active din DB ─────────────────────────────────────
        try:
            with sqlite3.connect(ORDERS_DB) as conn:
                rows = conn.execute(
                    "SELECT client_order_id, alpaca_order_id, sl_order_id, tp_order_id, "
                    "symbol, side, limit_price, stop_loss, take_profit "
                    "FROM alpaca_orders "
                    "WHERE status NOT IN ('filled','canceled','expired','closed','error') "
                    "ORDER BY created_at DESC LIMIT 60"
                ).fetchall()
        except Exception:
            return

        total_pnl = 0.0

        for cid, alp_id, sl_oid, tp_oid, sym, side, limit_px, sl_px, tp_px in rows:
            sym = (sym or "").upper()
            try:
                # ── Verificare ordin principal ────────────────────────────────
                entry_closed  = False
                entry_avg_px  = 0.0
                entry_filled  = 0
                entry_status  = "new"

                if alp_id:
                    order = self._api_get(f"orders/{alp_id}")
                    if order and isinstance(order, dict):
                        entry_status = str(order.get("status", "")).lower()
                        entry_filled = int(float(order.get("filled_qty", 0) or 0))
                        entry_avg_px = float(order.get("filled_avg_price", 0) or 0)

                        with sqlite3.connect(ORDERS_DB) as conn:
                            conn.execute(
                                "UPDATE alpaca_orders SET status=?, filled_price=?, "
                                "filled_qty=?, updated_at=CURRENT_TIMESTAMP "
                                "WHERE client_order_id=?",
                                (entry_status,
                                 entry_avg_px if entry_filled > 0 else None,
                                 entry_filled, cid)
                            )

                # ── Verificare SL executat ────────────────────────────────────
                sl_filled = False
                sl_avg_px = 0.0
                if sl_oid:
                    sl_order = self._api_get(f"orders/{sl_oid}")
                    if sl_order and isinstance(sl_order, dict):
                        sl_status = str(sl_order.get("status", "")).lower()
                        if sl_status == "filled":
                            sl_filled  = True
                            sl_avg_px  = float(sl_order.get("filled_avg_price", 0) or 0)
                            sl_qty     = int(float(sl_order.get("filled_qty", 0) or 0))
                            # P&L: (entry_price - cover_price) * qty  (negativ = pierdere)
                            entry_ref  = float(limit_px or 0)
                            pnl = (entry_ref - sl_avg_px) * sl_qty if entry_ref > 0 else 0
                            total_pnl += pnl
                            icon = "🔴" if pnl < 0 else "🟡"
                            self._notify_admins(
                                f"{icon} <b>STOP LOSS EXECUTAT — {sym}</b>\n"
                                f"Acoperit la: <code>${sl_avg_px:.4f}</code> | Qty: {sl_qty}\n"
                                f"P&L: <b>${pnl:+.2f}</b>"
                            )
                            logger.info(f"[AlpacaSync] {sym}: SL executat @ {sl_avg_px:.4f} P&L={pnl:+.2f}")
                            if _LEARNER_OK:
                                try:
                                    _get_learner().record_outcome(
                                        symbol=sym, outcome="sl",
                                        exit_price=sl_avg_px, pnl=pnl,
                                        client_order_id=cid,
                                    )
                                except Exception as _le:
                                    logger.debug("[TradeLearner] outcome SL: %s", _le)
                            # Anulează TP dacă e încă deschis
                            if tp_oid:
                                self._api_delete(f"orders/{tp_oid}")
                            entry_closed = True

                # ── Verificare TP executat ────────────────────────────────────
                tp_filled = False
                tp_avg_px = 0.0
                if tp_oid and not sl_filled:
                    tp_order = self._api_get(f"orders/{tp_oid}")
                    if tp_order and isinstance(tp_order, dict):
                        tp_status = str(tp_order.get("status", "")).lower()
                        if tp_status == "filled":
                            tp_filled  = True
                            tp_avg_px  = float(tp_order.get("filled_avg_price", 0) or 0)
                            tp_qty     = int(float(tp_order.get("filled_qty", 0) or 0))
                            entry_ref  = float(limit_px or 0)
                            pnl = (entry_ref - tp_avg_px) * tp_qty if entry_ref > 0 else 0
                            total_pnl += pnl
                            icon = "🟢" if pnl >= 0 else "🔴"
                            self._notify_admins(
                                f"{icon} <b>TAKE PROFIT EXECUTAT — {sym}</b>\n"
                                f"Acoperit la: <code>${tp_avg_px:.4f}</code> | Qty: {tp_qty}\n"
                                f"P&L: <b>${pnl:+.2f}</b>"
                            )
                            logger.info(f"[AlpacaSync] {sym}: TP executat @ {tp_avg_px:.4f} P&L={pnl:+.2f}")
                            if _LEARNER_OK:
                                try:
                                    _get_learner().record_outcome(
                                        symbol=sym, outcome="tp",
                                        exit_price=tp_avg_px, pnl=pnl,
                                        client_order_id=cid,
                                    )
                                except Exception as _le:
                                    logger.debug("[TradeLearner] outcome TP: %s", _le)
                            # Anulează SL dacă e încă deschis
                            if sl_oid:
                                self._api_delete(f"orders/{sl_oid}")
                            entry_closed = True

                # ── Detectare închidere din exterior ──────────────────────────
                # Dacă poziția nu mai există în Alpaca dar e marcată activ în DB
                if (open_syms is not None and sym not in open_syms
                        and entry_status in ("filled", "partially_filled", "new")
                        and not entry_closed):
                    # Poate fi deja acoperită prin bracket sau manual
                    entry_closed = True
                    logger.info(f"[AlpacaSync] {sym}: poziție dispărută din Alpaca — marcăm closed")

                # ── Actualizare finală DB ─────────────────────────────────────
                if entry_closed or sl_filled or tp_filled:
                    final_pnl = (sl_avg_px or tp_avg_px)
                    with sqlite3.connect(ORDERS_DB) as conn:
                        conn.execute(
                            "UPDATE alpaca_orders SET status='closed', "
                            "pnl=?, updated_at=CURRENT_TIMESTAMP "
                            "WHERE client_order_id=?",
                            (total_pnl if total_pnl != 0 else None, cid)
                        )
                    with self._active_lock:
                        self._active_symbols.discard(sym)

            except Exception as exc:
                logger.debug(f"[AlpacaSync] {cid}: {exc}")

        # ── Actualizare P&L zilnic ────────────────────────────────────────────
        if total_pnl != 0:
            self._daily_pnl += total_pnl
            try:
                with sqlite3.connect(ORDERS_DB) as conn:
                    conn.execute("""
                        INSERT INTO alpaca_daily_pnl (trade_date, realized_pnl, trades_count)
                        VALUES (?, ?, 1)
                        ON CONFLICT(trade_date) DO UPDATE SET
                            realized_pnl = realized_pnl + excluded.realized_pnl,
                            trades_count = trades_count + 1
                    """, (str(today), total_pnl))
            except Exception:
                pass
            if self._daily_pnl <= -self.max_daily_loss:
                self._notify_admins(
                    f"🚨 <b>LIMITA ZILNICĂ ATINSĂ!</b>\n"
                    f"P&L zilnic: <b>${self._daily_pnl:.2f}</b>\n"
                    f"Limita: <b>-${self.max_daily_loss:.0f}</b>"
                )

    # ── Watchlist auto ────────────────────────────────────────────────────────

    def _watchlist_loop(self):
        time.sleep(60)
        while True:
            try:
                if self.watchlist_auto_trade:
                    self._scan_watchlist_for_signals()
            except Exception as exc:
                logger.debug(f"[AlpacaWatchlist] eroare: {exc}")
            time.sleep(max(60, self.watchlist_scan_interval))

    def _scan_watchlist_for_signals(self):
        if not self.is_configured():
            return
        watchlist = self._load_watchlist()
        if not watchlist:
            return
        now = time.time()
        COOLDOWN = 1800

        for item in watchlist:
            try:
                symbol = str(item.get("ticker", item.get("symbol", ""))).upper().strip()
                if not symbol:
                    continue
                if (now - self._watchlist_last_signals.get(symbol, 0)) < COOLDOWN:
                    continue
                with self._active_lock:
                    if symbol in self._active_symbols:
                        continue
                price = self._get_current_bid(symbol)
                if not price or price <= 0:
                    continue
                signal = self._predict_signal_for_watchlist(symbol, price, item)
                if not signal:
                    continue
                direction  = signal.get("direction", "")
                confidence = int(signal.get("confidence", 0))
                consensus  = signal.get("consensus", "0/3")
                parts = consensus.split("/")
                votes = int(parts[0]) if parts else 0
                if votes == 3 and direction == "SHORT":
                    top_signal = "STRONG_SHORT"
                elif votes >= 2 and direction == "SHORT":
                    top_signal = "SHORT"
                elif votes == 3 and direction == "LONG":
                    top_signal = "STRONG_LONG"
                elif votes >= 2 and direction == "LONG":
                    top_signal = "LONG"
                else:
                    continue
                self._watchlist_last_signals[symbol] = now
                self.receive_signal(
                    symbol=symbol, consensus=consensus, top_signal=top_signal,
                    confidence=confidence,
                    entry=float(signal.get("entry", price) or price),
                    stop_loss=float(signal.get("stop_loss", 0) or 0) or None,
                    take_profit=float(signal.get("take_profit", 0) or 0) or None,
                    source_data={"source": "watchlist_auto", "ticker_data": item},
                )
            except Exception as exc:
                logger.debug(f"[AlpacaWatchlist] {item}: {exc}")

    def _load_watchlist(self) -> list:
        db_paths = [
            os.path.join(BASE_DIR, "data", "trading.db"),
            os.path.join(BASE_DIR, "data", "watchlist.db"),
            os.path.join(BASE_DIR, "trading.db"),
        ]
        for db_path in db_paths:
            if not os.path.exists(db_path):
                continue
            try:
                with sqlite3.connect(db_path) as conn:
                    for query in [
                        "SELECT ticker, type, telegram_id FROM watchlist WHERE active=1 OR active IS NULL LIMIT 50",
                        "SELECT ticker, type, telegram_id FROM watchlist LIMIT 50",
                        "SELECT symbol as ticker FROM watchlist LIMIT 50",
                    ]:
                        try:
                            rows = conn.execute(query).fetchall()
                            if rows:
                                cols = [d[0] for d in conn.execute(query).description]
                                return [dict(zip(cols, r)) for r in rows]
                        except Exception:
                            continue
            except Exception:
                continue
        for json_path in [
            os.path.join(BASE_DIR, "data", "watchlist.json"),
            os.path.join(BASE_DIR, "imports", "watchlist.json"),
        ]:
            if os.path.exists(json_path):
                try:
                    with open(json_path, "r", encoding="utf-8") as f:
                        data = json.load(f)
                    if isinstance(data, list):
                        return data
                    if isinstance(data, dict):
                        return data.get("watchlist", data.get("tickers", []))
                except Exception:
                    continue
        return []

    def _predict_signal_for_watchlist(self, symbol: str, price: float, item: dict) -> dict | None:
        try:
            import server as srv
            if hasattr(srv, "predict_with_all_ai"):
                result = srv.predict_with_all_ai(symbol)
                if result and isinstance(result, dict):
                    return result
        except Exception:
            pass
        try:
            import trading as tr
            if hasattr(tr, "predict_signal"):
                result = tr.predict_signal(symbol)
                if result and isinstance(result, dict):
                    return result
        except Exception:
            pass
        try:
            import yfinance as yf
            ticker_obj = yf.Ticker(symbol)
            hist = ticker_obj.history(period="5d", interval="1h")
            if hist is None or len(hist) < 10:
                return None
            closes     = hist["Close"].tolist()
            vol        = hist["Volume"].tolist()
            recent_avg = sum(closes[-3:]) / 3
            hist_avg   = sum(closes[-10:]) / 10
            vol_recent = sum(vol[-3:]) / 3
            vol_hist   = sum(vol[-10:]) / 10
            momentum   = (recent_avg - hist_avg) / hist_avg * 100
            vol_spike  = vol_recent / max(vol_hist, 1)

            # SHORT: momentum negativ + volum spike
            if momentum < -2.0 and vol_spike > 1.3:
                confidence = min(85, int(50 + abs(momentum) * 5 + vol_spike * 10))
                return {
                    "direction":   "SHORT", "consensus": "2/3",
                    "confidence":  confidence,
                    "entry":       round(price, 4),
                    "stop_loss":   round(price * 1.03, 4),
                    "take_profit": round(price * 0.95, 4),
                    "source":      "momentum_fallback",
                }

            # LONG: momentum pozitiv + volum spike
            if momentum > 2.0 and vol_spike > 1.3:
                # Verificăm tipul din watchlist — acceptăm LONG sau WATCH
                item_type = str(item.get("type", "WATCH")).upper()
                if item_type in ("LONG", "WATCH", "SWING", "SCALP"):
                    confidence = min(85, int(50 + abs(momentum) * 5 + vol_spike * 10))
                    return {
                        "direction":   "LONG", "consensus": "2/3",
                        "confidence":  confidence,
                        "entry":       round(price, 4),
                        "stop_loss":   round(price * 0.97, 4),
                        "take_profit": round(price * 1.05, 4),
                        "source":      "momentum_fallback_long",
                    }
        except Exception:
            pass
        return None

    # ── Getter posori din DB local ────────────────────────────────────────────

    def get_db_orders(self, limit: int = 50) -> list:
        """Returnează ultimele ordine din DB local."""
        try:
            with sqlite3.connect(ORDERS_DB) as conn:
                rows = conn.execute(
                    "SELECT client_order_id, alpaca_order_id, symbol, side, "
                    "quantity, limit_price, status, filled_price, pnl, "
                    "created_at, paper_mode "
                    "FROM alpaca_orders ORDER BY created_at DESC LIMIT ?",
                    (limit,)
                ).fetchall()
                cols = ["client_order_id", "alpaca_order_id", "symbol", "side",
                        "quantity", "limit_price", "status", "filled_price",
                        "pnl", "created_at", "paper_mode"]
                return [dict(zip(cols, r)) for r in rows]
        except Exception:
            return []

    def get_daily_pnl(self) -> dict:
        try:
            with sqlite3.connect(ORDERS_DB) as conn:
                row = conn.execute(
                    "SELECT realized_pnl, trades_count, wins, losses "
                    "FROM alpaca_daily_pnl WHERE trade_date=?",
                    (str(datetime.now().date()),)
                ).fetchone()
            if row:
                return {"date": str(datetime.now().date()), "realized_pnl": row[0],
                        "trades_count": row[1], "wins": row[2], "losses": row[3]}
        except Exception:
            pass
        return {"date": str(datetime.now().date()), "realized_pnl": 0.0,
                "trades_count": 0, "wins": 0, "losses": 0}

    # ── Restore din DB (echivalent trailing_restore_from_tz) ─────────────────

    def restore_positions_from_db(self) -> list:
        """Reconstruiește pozițiile din DB local (pentru trailing monitor)."""
        try:
            with sqlite3.connect(ORDERS_DB) as conn:
                rows = conn.execute(
                    "SELECT symbol, side, quantity, limit_price, filled_price, "
                    "stop_loss, take_profit, created_at "
                    "FROM alpaca_orders WHERE status='filled' AND side='sell' "
                    "ORDER BY created_at DESC LIMIT 100"
                ).fetchall()
            result = []
            for r in rows:
                result.append({
                    "symbol":      r[0],
                    "side":        r[1],
                    "shares":      r[2] or 0,
                    "entry_price": r[4] or r[3] or 0,
                    "stop_loss":   r[5] or 0,
                    "take_profit": r[6] or 0,
                    "opened_at":   r[7] or "",
                    "broker":      "alpaca",
                })
            return result
        except Exception:
            return []


# ── Singleton helpers ─────────────────────────────────────────────────────────

_executor: Optional[AlpacaExecutor] = None
_executor_lock = threading.Lock()


def get_executor() -> AlpacaExecutor:
    global _executor
    if _executor is None:
        with _executor_lock:
            if _executor is None:
                _executor = AlpacaExecutor()
    return _executor


def reinit_executor():
    """Resetează singleton-ul — forțează reinițializare cu noua configurație."""
    global _executor
    with _executor_lock:
        AlpacaExecutor._instance   = None
        AlpacaExecutor._initialized = False  # ignorat, se vede mai jos
        _executor = None
    # Resetează _initialized pe clasa nouă
    with AlpacaExecutor._lock:
        AlpacaExecutor._instance = None
    logger.info("[AlpacaExecutor] Executor reinitializat")
