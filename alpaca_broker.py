#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ALPACA_BROKER.PY — Broker wrapper Alpaca Markets
=================================================
Broker wrapper pentru Alpaca Markets.

Alpaca oferă un REST API complet — nu e nevoie de Playwright/Selenium.
Wrapper thin peste AlpacaExecutor cu interfata simplificata.

Interfata publica:
  get_browser()     → AlpacaBroker singleton
  broker.configure(...)
  broker.is_configured() → bool
  broker.login()    → dict (compatibilitate, nu face nimic real)
  broker.sync_all() → dict cu positions, orders, account
  broker.session_valid → bool
"""

import logging
import os
import threading
import time
from typing import Optional

logger = logging.getLogger("alpaca_broker")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))


class AlpacaBroker:
    """
    Wrapper thin peste AlpacaExecutor cu interfata simplificata.

    Alpaca folosește REST API — nu e nevoie de browser automation.
    """

    _instance = None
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

        self._api_key    = ""
        self._api_secret = ""
        self._paper_mode = True
        self._configured = False

        self.logged_in     = False
        self.session_valid = False
        self.last_login_at = 0.0
        self.last_error    = ""
        self.last_sync_at  = 0.0

        self._positions  = []
        self._orders     = []
        self._account    = {}
        self._data_lock  = threading.RLock()

        logger.info("[AlpacaBroker] Init")

    def configure(self, api_key: str = "", api_secret: str = "",
                  paper_mode: bool = True, **kwargs):
        """Configurează broker-ul cu credențialele Alpaca."""
        if api_key:
            self._api_key    = api_key.strip()
        if api_secret:
            self._api_secret = api_secret.strip()
        self._paper_mode = paper_mode
        self._configured = bool(self._api_key and self._api_secret)

        # Propagă la executor
        try:
            from alpaca_executor import get_executor
            exc = get_executor()
            exc.reconfigure(
                api_key    = self._api_key,
                api_secret = self._api_secret,
                paper_mode = self._paper_mode,
            )
        except Exception as e:
            logger.warning(f"[AlpacaBroker] configure executor: {e}")

        logger.info(f"[AlpacaBroker] Configurat: paper={paper_mode} configured={self._configured}")

    def is_configured(self) -> bool:
        return self._configured

    def login(self) -> dict:
        """
        Verifică conexiunea la Alpaca. Cu REST API nu e nevoie de login explicit —
        testăm endpoint-ul /account.
        """
        if not self._configured:
            self.last_error = "credentials_missing"
            return {"ok": False, "reason": "credentials_missing"}
        try:
            from alpaca_executor import get_executor
            exc  = get_executor()
            info = exc.get_account_info()
            if info:
                self.logged_in     = True
                self.session_valid = True
                self.last_login_at = time.time()
                self.last_error    = ""
                logger.info(f"[AlpacaBroker] Conexiune OK — equity=${info.get('equity', 0):.2f}")
                return {"ok": True, "account": info}
            self.last_error = "api_error"
            return {"ok": False, "reason": "api_error"}
        except Exception as e:
            self.last_error = str(e)
            return {"ok": False, "reason": str(e)}

    def sync_all(self) -> dict:
        """
        Sincronizează positions, orders, account cu Alpaca.
        Returnează dict cu ok, positions, orders, account, source.
        """
        if not self._configured:
            return {"ok": False, "reason": "not_configured"}
        try:
            from alpaca_executor import get_executor
            exc = get_executor()

            positions = exc.get_open_positions() or []
            orders    = exc.get_orders(status="open") or []
            account   = exc.get_account_info() or {}

            with self._data_lock:
                self._positions = positions
                self._orders    = orders
                self._account   = account

            self.session_valid = True
            self.last_sync_at  = time.time()

            return {
                "ok":        True,
                "positions": positions,
                "orders":    orders,
                "account":   account,
                "source":    "alpaca_api",
            }
        except Exception as e:
            logger.warning(f"[AlpacaBroker] sync_all: {e}")
            self.session_valid = False
            return {"ok": False, "reason": str(e)}

    def get_positions(self) -> list:
        with self._data_lock:
            return list(self._positions)

    def get_orders(self) -> list:
        with self._data_lock:
            return list(self._orders)

    def get_account(self) -> dict:
        with self._data_lock:
            return dict(self._account)

    def place_order(self, symbol: str, side: str, qty: int,
                    order_type: str = "limit", price: float = 0) -> dict:
        """Plasează un ordin via AlpacaExecutor."""
        try:
            from alpaca_executor import get_executor
            exc = get_executor()
            body = {
                "symbol": symbol.upper(), "qty": str(qty),
                "side": side.lower(), "type": order_type.lower(),
                "time_in_force": "day",
            }
            if order_type.lower() == "limit" and price > 0:
                body["limit_price"] = str(round(price, 4))
            resp = exc._api_post("orders", body)
            return resp or {"error": "order_rejected"}
        except Exception as e:
            return {"error": str(e)}

    def modify_stop_loss(self, symbol: str, new_sl: float,
                         shares: int, old_sl_id: str = "", route: str = "") -> str:
        """
        Modifică stop-loss. Anulează SL vechi și plasează unul nou.
        Returnează ID-ul noului ordin SL sau "" la eroare.
        """
        try:
            from alpaca_executor import get_executor
            exc = get_executor()
            if old_sl_id:
                exc._api_delete(f"orders/{old_sl_id}")
            import uuid
            cid  = f"SL_{symbol}_{uuid.uuid4().hex[:6].upper()}"
            body = {
                "symbol": symbol.upper(), "qty": str(shares),
                "side": "buy", "type": "stop",
                "stop_price": str(round(new_sl, 4)),
                "time_in_force": "gtc", "client_order_id": cid,
            }
            resp = exc._api_post("orders", body)
            if resp:
                return resp.get("id", cid)
        except Exception as e:
            logger.warning(f"[AlpacaBroker] modify_stop_loss {symbol}: {e}")
        return ""


# ── Singleton helper ──────────────────────────────────────────────────────────

def get_browser() -> AlpacaBroker:
    """Returnează singleton-ul AlpacaBroker."""
    return AlpacaBroker()
