#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ALPACA_ROUTES.PY — Flask Blueprint Alpaca Markets + Config din UI
=================================================================
Înlocuiește tz_routes.py cu endpoint-uri Alpaca.

Rute expuse:
  /trailing                        → Pagina Trailing Stop Dashboard
  GET  /api/alpaca/config          → Citeste configuratia Alpaca salvata
  POST /api/alpaca/config          → Salveaza configuratia Alpaca (din UI)
  POST /api/alpaca/config/test     → Testeaza conexiunea cu credentialele date
  POST /alpaca/connect             → Conecteaza cont Alpaca
  POST /alpaca/order               → Plaseaza ordin SHORT/COVER/BUY/SELL
  GET  /alpaca/quote/<symbol>      → Pret bid/ask/last
  GET  /tz/quote/<symbol>         → Alias pret bid/ask/last (pentru mobile TZ)
  GET  /alpaca/status              → Status executor + pozitii
  GET  /alpaca/positions           → Pozitii deschise
  GET  /alpaca/orders              → Ordine de azi
  POST /alpaca/close/<symbol>      → Inchide pozitie
  POST /alpaca/confirm/<token>     → Confirmare trade manual
  POST /alpaca/cancel/<token>      → Anulare trade pending
  GET  /alpaca/account             → Info cont (buying power)

Config Alpaca se salveaza in data/alpaca_config.json.
"""

import json
import logging
import os
import time
import threading
from datetime import datetime
from typing import Optional

logger = logging.getLogger("alpaca_routes")

BASE_DIR          = os.path.dirname(os.path.abspath(__file__))
ALPACA_CONFIG_FILE = os.path.join(BASE_DIR, "data", "alpaca_config.json")

# ─────────────────────────────────────────────────────────────────────────────
#  CONFIG MANAGEMENT
# ─────────────────────────────────────────────────────────────────────────────

_CONFIG_DEFAULTS = {
    "api_key":           "",
    "api_secret":        "",
    "paper_mode":        True,
    "shares":            20,
    "max_daily_loss":    500.0,
    "auto_execute":      True,
    "auto_2_3":          True,   # trade automat și la 2/3 AI consens
    "monitor_interval":  60,
    "trailing_pct":      10.0,
    "trailing_step_pct": 0.25,
    "trailing_enabled":  True,
}

_config_lock = threading.Lock()


def _load_alpaca_config() -> dict:
    try:
        if os.path.exists(ALPACA_CONFIG_FILE):
            with open(ALPACA_CONFIG_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
            cfg = dict(_CONFIG_DEFAULTS)
            cfg.update(saved)
            return cfg
    except Exception as exc:
        logger.warning(f"[Alpaca Config] Eroare citire {ALPACA_CONFIG_FILE}: {exc}")
    return dict(_CONFIG_DEFAULTS)


def _save_alpaca_config(cfg: dict) -> bool:
    try:
        os.makedirs(os.path.dirname(ALPACA_CONFIG_FILE), exist_ok=True)
        with _config_lock:
            with open(ALPACA_CONFIG_FILE, "w", encoding="utf-8") as f:
                json.dump(cfg, f, indent=2, ensure_ascii=False)
        return True
    except Exception as exc:
        logger.error(f"[Alpaca Config] Eroare scriere: {exc}")
        return False


def _apply_config_to_env(cfg: dict):
    """Seteaza variabilele de mediu din config — suprascrie .env la runtime."""
    if cfg.get("api_key"):
        os.environ["ALPACA_KEY"]    = cfg["api_key"]
    if cfg.get("api_secret"):
        os.environ["ALPACA_SECRET"] = cfg["api_secret"]
    os.environ["ALPACA_PAPER"]              = "true" if cfg.get("paper_mode", True) else "false"
    os.environ["ALPACA_SHARES"]             = str(int(cfg.get("shares", 10)))
    os.environ["ALPACA_MAX_DAILY_LOSS"]     = str(float(cfg.get("max_daily_loss", 500)))
    os.environ["ALPACA_AUTO_EXECUTE"]       = "true" if cfg.get("auto_execute", True) else "false"
    os.environ["ALPACA_AUTO_2_3"]           = "true" if cfg.get("auto_2_3", True) else "false"
    os.environ["ALPACA_MONITOR_INTERVAL"]   = str(int(cfg.get("monitor_interval", 60)))
    os.environ["ALPACA_TRAILING_PCT"]       = str(float(cfg.get("trailing_pct", 10.0)))
    os.environ["ALPACA_TRAILING_STEP_PCT"]  = str(float(cfg.get("trailing_step_pct", 0.25)))
    os.environ["ALPACA_TRAILING_ENABLED"]   = "true" if cfg.get("trailing_enabled", True) else "false"


def _reinit_executor():
    try:
        from alpaca_executor import reinit_executor
        reinit_executor()
        logger.info("[Alpaca Config] Executor reinitializat cu noile credentiale.")
    except Exception as exc:
        logger.warning(f"[Alpaca Config] Reinit executor: {exc}")


# Aplica configuratia salvata la pornire
_startup_cfg = _load_alpaca_config()
if _startup_cfg.get("api_key") or _startup_cfg.get("api_secret"):
    _apply_config_to_env(_startup_cfg)
    logger.info("[Alpaca Config] Configuratie incarcata din data/alpaca_config.json la pornire.")


# ─────────────────────────────────────────────────────────────────────────────
#  Quote cache
# ─────────────────────────────────────────────────────────────────────────────

_quote_cache: dict = {}
_QUOTE_CACHE_TTL   = 3.0
_quote_cache_lock  = threading.Lock()
_account_sessions: dict = {}
_sessions_lock = threading.Lock()


def _get_quote(symbol: str) -> dict:
    now    = time.time()
    with _quote_cache_lock:
        cached = _quote_cache.get(symbol.upper())
    if cached and (now - cached.get("ts", 0)) < _QUOTE_CACHE_TTL:
        return cached

    result = {"bid": 0.0, "ask": 0.0, "last": 0.0, "symbol": symbol.upper(), "source": "unknown"}

    # ── Metoda 1: Alpaca quote ────────────────────────────────────────────────
    try:
        from alpaca_executor import get_executor
        exc = get_executor()
        if exc and exc.is_configured():
            for _qpath in (
                f"stocks/{symbol}/quotes/latest?feed=iex",
                f"stocks/{symbol}/quotes/latest",
            ):
                data = exc._api_get(_qpath, data_api=True)
                if data:
                    q   = data.get("quote") or data
                    bid = float(q.get("bp", q.get("bid_price", 0)) or 0)
                    ask = float(q.get("ap", q.get("ask_price", 0)) or 0)
                    if bid > 0 or ask > 0:
                        last = (bid + ask) / 2 if bid and ask else (bid or ask)
                        result.update({"bid": round(bid, 4), "ask": round(ask, 4),
                                       "last": round(last, 4), "source": "alpaca"})
                        break
    except Exception as exc_e:
        logger.debug(f"[Alpaca Quote] alpaca {symbol}: {exc_e}")

    # ── Metoda 2: yfinance ────────────────────────────────────────────────────
    if result["last"] <= 0:
        try:
            import yfinance as yf
            t    = yf.Ticker(symbol)
            fi   = t.fast_info
            last = (float(getattr(fi, "last_price",           0) or 0) or
                    float(getattr(fi, "regular_market_price",  0) or 0) or
                    float(getattr(fi, "previous_close",        0) or 0))
            bid  = float(getattr(fi, "regular_market_bid",    0) or 0)
            ask  = float(getattr(fi, "regular_market_ask",    0) or 0)
            if last <= 0:
                info = t.info
                last = (float(info.get("currentPrice")       or 0) or
                        float(info.get("regularMarketPrice") or 0) or
                        float(info.get("previousClose")      or 0) or
                        float(info.get("ask")                or 0))
                bid  = bid  or float(info.get("bid")  or 0)
                ask  = ask  or float(info.get("ask")  or 0)
            if last > 0:
                if bid == 0: bid = round(last - 0.01, 4)
                if ask == 0: ask = round(last + 0.01, 4)
                result.update({"bid": round(bid, 4), "ask": round(ask, 4),
                               "last": round(last, 4), "source": "yfinance"})
        except Exception as exc2:
            logger.warning(f"[Alpaca Quote] yfinance {symbol}: {exc2}")

    # ── Metoda 3: server.get_price() ─────────────────────────────────────────
    if result["last"] <= 0:
        try:
            from server import get_price as _server_get_price
            pd   = _server_get_price(symbol)
            price = float(pd.get("price") or 0)
            if price > 0:
                result.update({
                    "last":   round(price, 4),
                    "bid":    round(price - 0.01, 4),
                    "ask":    round(price + 0.01, 4),
                    "source": pd.get("source", "server_fallback"),
                })
        except Exception as exc3:
            logger.debug(f"[Alpaca Quote] server fallback {symbol}: {exc3}")

    # ── Metoda 4: Yahoo HTTP direct ───────────────────────────────────────────
    if result["last"] <= 0:
        try:
            import requests as _rq
            r = _rq.get(
                f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
                "?range=1d&interval=1m&includePrePost=true",
                headers={"User-Agent": "Mozilla/5.0"}, timeout=8,
            )
            if r.status_code == 200:
                meta  = r.json().get("chart", {}).get("result", [{}])[0].get("meta", {})
                price = float(meta.get("regularMarketPrice") or meta.get("chartPreviousClose") or 0)
                if price > 0:
                    result.update({
                        "last":   round(price, 4),
                        "bid":    round(price - 0.01, 4),
                        "ask":    round(price + 0.01, 4),
                        "source": "yahoo_http",
                    })
        except Exception as exc4:
            logger.debug(f"[Alpaca Quote] yahoo http {symbol}: {exc4}")

    result["ts"] = now
    with _quote_cache_lock:
        _quote_cache[symbol.upper()] = result
    return result


# ─────────────────────────────────────────────────────────────────────────────
#  MAIN REGISTRATION
# ─────────────────────────────────────────────────────────────────────────────

def register_alpaca_routes(app, require_admin=None, send_telegram=None):
    from flask import request, jsonify, send_from_directory
    import uuid as _uuid

    try:
        from alpaca_executor import get_executor
        _ALPACA_AVAILABLE = True
    except ImportError as e:
        _ALPACA_AVAILABLE = False
        get_executor = None
        logger.warning(f"[Alpaca Routes] alpaca_executor indisponibil: {e}")

    def _exc():
        if not _ALPACA_AVAILABLE:
            return None
        try:
            return get_executor()
        except Exception:
            return None

    STATIC_DIR = os.path.join(BASE_DIR, "static")

    # ── /trailing  ────────────────────────────────────────────────────────────
    @app.route("/trailing")
    def page_trailing():
        return send_from_directory(STATIC_DIR, "trailing.html")

    # ── /setup  ───────────────────────────────────────────────────────────────
    @app.route("/setup")
    def page_setup():
        return send_from_directory(STATIC_DIR, "setup.html")

    # ── /screener  ────────────────────────────────────────────────────────────
    @app.route("/screener")
    def page_screener():
        return send_from_directory(STATIC_DIR, "screener_panel.html")

    # ── GET /api/alpaca/config  ───────────────────────────────────────────────
    @app.route("/api/alpaca/config", methods=["GET"])
    def api_alpaca_config_get():
        cfg  = _load_alpaca_config()
        safe = dict(cfg)
        if safe.get("api_key"):
            safe["api_key"] = "●●●●" + safe["api_key"][-4:] if len(safe["api_key"]) > 4 else "●●●●"
        if safe.get("api_secret"):
            safe["api_secret"] = "●●●●" + safe["api_secret"][-4:] if len(safe["api_secret"]) > 4 else "●●●●"
        safe["has_api_key"]    = bool(cfg.get("api_key"))
        safe["has_api_secret"] = bool(cfg.get("api_secret"))
        safe["configured"]     = bool(cfg.get("api_key") and cfg.get("api_secret"))
        return jsonify(safe)

    # ── POST /api/alpaca/config  ──────────────────────────────────────────────
    @app.route("/api/alpaca/config", methods=["POST"])
    def api_alpaca_config_post():
        data = request.get_json(silent=True) or {}
        cfg  = _load_alpaca_config()

        if data.get("api_key")    and not str(data["api_key"]).startswith("●"):
            cfg["api_key"]    = data["api_key"].strip()
        if data.get("api_secret") and not str(data["api_secret"]).startswith("●"):
            cfg["api_secret"] = data["api_secret"].strip()
        if "paper_mode"      in data: cfg["paper_mode"]      = bool(data["paper_mode"])
        if "shares"          in data: cfg["shares"]          = max(1, int(data.get("shares", 10)))
        if "max_daily_loss"  in data: cfg["max_daily_loss"]  = max(0, float(data.get("max_daily_loss", 500)))
        if "auto_execute"    in data: cfg["auto_execute"]    = bool(data["auto_execute"])
        if "monitor_interval" in data: cfg["monitor_interval"] = max(5, int(data.get("monitor_interval", 60)))
        if "trailing_pct"    in data: cfg["trailing_pct"]    = float(data.get("trailing_pct", 10.0))
        if "trailing_enabled" in data: cfg["trailing_enabled"] = bool(data["trailing_enabled"])

        if not _save_alpaca_config(cfg):
            return jsonify({"ok": False, "error": "Nu s-a putut salva configuratia"}), 500

        _apply_config_to_env(cfg)
        _reinit_executor()

        exc = _exc()
        if exc:
            exc.reconfigure(
                api_key    = cfg.get("api_key", ""),
                api_secret = cfg.get("api_secret", ""),
                paper_mode = cfg.get("paper_mode", True),
                shares     = cfg.get("shares", 10),
                max_daily_loss  = cfg.get("max_daily_loss", 500),
                auto_execute    = cfg.get("auto_execute", True),
                trailing_pct    = cfg.get("trailing_pct", 10.0),
                trailing_enabled = cfg.get("trailing_enabled", True),
            )

        logger.info(f"[Alpaca Config] Actualizat din UI — paper={cfg.get('paper_mode')}")
        return jsonify({
            "ok":         True,
            "configured": bool(cfg.get("api_key") and cfg.get("api_secret")),
            "paper_mode": cfg["paper_mode"],
            "message":    "Configuratie Alpaca salvata si aplicata.",
        })

    # ── POST /api/alpaca/config/test  ─────────────────────────────────────────
    @app.route("/api/alpaca/config/test", methods=["POST"])
    def api_alpaca_config_test():
        data       = request.get_json(silent=True) or {}
        api_key    = data.get("api_key", "").strip()
        api_secret = data.get("api_secret", "").strip()
        paper_mode = bool(data.get("paper_mode", True))

        if not (api_key and api_secret):
            return jsonify({"ok": False, "error": "Completeaza API Key si Secret"}), 400

        base_url = "https://paper-api.alpaca.markets" if paper_mode else "https://api.alpaca.markets"
        try:
            import requests as _rq
            r = _rq.get(
                f"{base_url}/v2/account",
                headers={"APCA-API-KEY-ID": api_key, "APCA-API-SECRET-KEY": api_secret},
                timeout=10,
            )
            if r.status_code == 200:
                acc  = r.json()
                mode = "PAPER" if paper_mode else "LIVE"
                return jsonify({
                    "ok":      True,
                    "message": f"Conexiune reusita! [{mode}] Alpaca OK",
                    "account": {
                        "equity":       float(acc.get("equity", 0) or 0),
                        "buying_power": float(acc.get("buying_power", 0) or 0),
                        "status":       acc.get("status", ""),
                    },
                })
            return jsonify({"ok": False, "error": f"Alpaca API HTTP {r.status_code}: {r.text[:200]}"})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500

    # ── POST /alpaca/connect  ─────────────────────────────────────────────────
    @app.route("/alpaca/connect", methods=["POST"])
    def alpaca_connect():
        data       = request.get_json(silent=True) or {}
        account_id = str(data.get("account_id", "default"))
        username   = data.get("username", "")
        exc        = _exc()

        if exc and exc.is_configured():
            info = exc.get_account_info()
            if info is not None:
                with _sessions_lock:
                    _account_sessions[account_id] = {
                        "connected":    True,
                        "connected_at": datetime.now().isoformat(),
                        "username":     username or "alpaca",
                        "paper":        exc.paper_mode,
                    }
                mode = "PAPER" if exc.paper_mode else "LIVE"
                return jsonify({"success": True, "message": f"Conectat Alpaca [{mode}]",
                                "paper": exc.paper_mode, "configured": True})
            with _sessions_lock:
                _account_sessions[account_id] = {"connected": False}
            return jsonify({"success": False,
                            "message": "Alpaca API nu raspunde. Verifica credentialele din Setari.",
                            "configured": True}), 502

        with _sessions_lock:
            _account_sessions[account_id] = {"connected": True,
                                              "connected_at": datetime.now().isoformat(),
                                              "username": username, "paper": True}
        return jsonify({"success": True,
                        "message": "PAPER — Seteaza credentialele Alpaca din Setari pentru conexiune reala.",
                        "paper": True, "configured": False})

    # ── POST /alpaca/order  ───────────────────────────────────────────────────
    @app.route("/alpaca/order", methods=["POST"])
    def alpaca_order():
        data       = request.get_json(silent=True) or {}
        symbol     = str(data.get("symbol", "")).upper().strip()
        action     = str(data.get("action", "")).upper().strip()
        quantity   = int(data.get("quantity", 0))
        order_type = str(data.get("order_type", "LIMIT")).upper()
        price      = float(data.get("price", 0) or 0)

        if not symbol:   return jsonify({"success": False, "error": "Symbol lipsa"}), 400
        if action not in ("SHORT", "LONG", "COVER", "CLOSE", "BUY", "SELL"):
            return jsonify({"success": False, "error": f"Action necunoscut: {action}"}), 400
        if quantity <= 0:
            quantity = exc.shares if (exc := _exc()) else 20

        exc = _exc()
        if exc and exc.is_configured():
            try:
                stop_loss   = float(data.get("stop_loss",   0) or 0) or None
                take_profit = float(data.get("take_profit", 0) or 0) or None

                if action == "SHORT":
                    result = exc._execute_short_auto(
                        symbol=symbol, entry=price if price > 0 else None,
                        stop_loss=stop_loss, take_profit=take_profit,
                        confidence=80, consensus="MANUAL_UI",
                        top_signal="MANUAL_SHORT", source_data=data, auto=True,
                    )
                    rid = result.get("client_order_id", f"ALP_S_{symbol}_{int(time.time())}")
                    return jsonify({"success": result.get("action") not in ("error", "skip"),
                                    "request_id": rid, "paper": exc.paper_mode,
                                    "result": result, "demo": exc.paper_mode})

                elif action == "LONG":
                    result = exc._execute_long_auto(
                        symbol=symbol, entry=price if price > 0 else None,
                        stop_loss=stop_loss, take_profit=take_profit,
                        confidence=80, consensus="MANUAL_UI",
                        top_signal="MANUAL_LONG", source_data=data, auto=True,
                    )
                    rid = result.get("client_order_id", f"ALP_L_{symbol}_{int(time.time())}")
                    return jsonify({"success": result.get("action") not in ("error", "skip"),
                                    "request_id": rid, "paper": exc.paper_mode,
                                    "result": result, "demo": exc.paper_mode})

                elif action in ("COVER", "CLOSE"):
                    result = exc.close_position(symbol)
                    return jsonify({"success": result.get("action") != "error",
                                    "request_id": result.get("client_order_id", f"COVER_{symbol}"),
                                    "paper": exc.paper_mode, "result": result})

                else:
                    side = "buy" if action == "BUY" else "sell"
                    cid  = f"ALP_{action}_{symbol}_{_uuid.uuid4().hex[:6].upper()}"
                    body = {
                        "symbol": symbol, "qty": str(quantity), "side": side,
                        "type": order_type.lower(), "time_in_force": "day",
                        "client_order_id": cid,
                    }
                    if order_type == "LIMIT" and price > 0:
                        body["limit_price"] = str(price)
                    resp = exc._api_post("orders", body)
                    if resp:
                        return jsonify({"success": True, "request_id": cid,
                                        "paper": exc.paper_mode})
                    return jsonify({"success": False,
                                    "error": "Alpaca API a respins ordinul",
                                    "paper": exc.paper_mode}), 502

            except Exception as e:
                logger.error(f"[Alpaca Order] {e}", exc_info=True)
                return jsonify({"success": False, "error": str(e)}), 500

        # PAPER fallback
        rid = f"DEMO_{action}_{symbol}_{_uuid.uuid4().hex[:8].upper()}"
        return jsonify({"success": True, "request_id": rid, "paper": True,
                        "message": f"[PAPER] {action} {symbol} x{quantity} simulat"})

    # ── GET /alpaca/quote/<symbol>  ───────────────────────────────────────────
    @app.route("/alpaca/quote/<symbol>", methods=["GET"])
    def alpaca_quote(symbol: str):
        return jsonify(_get_quote(symbol.upper().strip()))

    # ── GET /alpaca/status  ───────────────────────────────────────────────────
    @app.route("/alpaca/status", methods=["GET"])
    def alpaca_status():
        exc = _exc()
        cfg = _load_alpaca_config()
        if not exc:
            return jsonify({"configured": False, "available": False,
                            "sessions": dict(_account_sessions),
                            "config": {"paper_mode": cfg["paper_mode"], "shares": cfg["shares"]}})
        return jsonify({
            "configured":    exc.is_configured(),
            "available":     True,
            "paper":         exc.paper_mode,
            "auto_execute":  exc.auto_execute,
            "shares":        exc.shares,
            "max_daily_loss": exc.max_daily_loss,
            "sessions":      dict(_account_sessions),
            "config": {
                "paper_mode":   cfg["paper_mode"],
                "shares":       cfg["shares"],
                "auto_execute": cfg["auto_execute"],
            },
        })

    # ── GET /alpaca/positions  ────────────────────────────────────────────────
    @app.route("/alpaca/positions", methods=["GET"])
    def alpaca_positions():
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"positions": [], "paper": True})
        try:
            positions = exc.get_open_positions()
            return jsonify({"positions": positions or [], "paper": exc.paper_mode})
        except Exception as e:
            return jsonify({"positions": [], "error": str(e), "paper": True})

    # ── GET /alpaca/orders  ───────────────────────────────────────────────────
    @app.route("/alpaca/orders", methods=["GET"])
    def alpaca_orders():
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"orders": [], "paper": True})
        try:
            orders = exc.get_orders(status="open")
            db_orders = exc.get_db_orders(limit=50)
            return jsonify({"orders": orders or [], "db_orders": db_orders,
                            "paper": exc.paper_mode})
        except Exception as e:
            return jsonify({"orders": [], "error": str(e), "paper": True})

    # ── POST /alpaca/close/<symbol>  ──────────────────────────────────────────
    @app.route("/alpaca/close/<symbol>", methods=["POST"])
    def alpaca_close(symbol: str):
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"success": False, "error": "Executor neconfigurat"}), 400
        result = exc.close_position(symbol.upper().strip())
        return jsonify({"success": result.get("action") in ("closed", "closed_demo"),
                        "result": result})

    # ── POST /alpaca/confirm/<token>  ─────────────────────────────────────────
    @app.route("/alpaca/confirm/<token>", methods=["POST"])
    def alpaca_confirm(token: str):
        exc = _exc()
        if not exc:
            return jsonify({"success": False, "error": "Executor indisponibil"}), 503
        result = exc.confirm_trade(token.upper().strip())
        return jsonify({"success": result.get("action") not in ("error",), "result": result})

    # ── POST /alpaca/cancel/<token>  ──────────────────────────────────────────
    @app.route("/alpaca/cancel/<token>", methods=["POST"])
    def alpaca_cancel(token: str):
        exc = _exc()
        if not exc:
            return jsonify({"success": False, "error": "Executor indisponibil"}), 503
        result = exc.cancel_trade(token.upper().strip())
        return jsonify({"success": result.get("action") == "canceled", "result": result})

    # ── GET /alpaca/account  ──────────────────────────────────────────────────
    @app.route("/alpaca/account", methods=["GET"])
    def alpaca_account():
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"ok": False, "error": "Executor neconfigurat sau chei lipsa"}), 400
        info = exc.get_account_info()
        if info:
            return jsonify({"ok": True, "account": info})
        return jsonify({"ok": False, "error": "Nu pot obtine info cont Alpaca"}), 502

    # ── POST /alpaca/set_shares  ──────────────────────────────────────────────
    @app.route("/alpaca/set_shares", methods=["POST"])
    def alpaca_set_shares():
        """Setează numărul de acțiuni per trade pentru AlpacaExecutor."""
        exc = _exc()
        if not exc:
            return jsonify({"ok": False, "error": "Executor indisponibil"}), 503
        body = request.json or {}
        qty  = int(body.get("shares", 0))
        if qty < 1:
            return jsonify({"ok": False, "error": "shares trebuie să fie ≥ 1"}), 400
        exc.shares = qty
        # Persistă în alpaca_config.json
        try:
            cfg = _load_alpaca_config()
            cfg["shares"] = qty
            _save_alpaca_config(cfg)
        except Exception as e:
            logger.warning("[AlpacaRoutes] set_shares: nu pot salva config: %s", e)
        logger.info("[AlpacaRoutes] shares setat la %d", qty)
        return jsonify({"ok": True, "shares": qty, "msg": f"{qty} acțiuni/trade activ"})

    # ── GET /alpaca/config  ───────────────────────────────────────────────────
    @app.route("/alpaca/config", methods=["GET"])
    def alpaca_get_config():
        """Returnează config curent (shares, trailing_pct, paper_mode)."""
        exc = _exc()
        cfg = _load_alpaca_config()
        return jsonify({
            "ok":           True,
            "shares":       getattr(exc, "shares", cfg.get("shares", 20)) if exc else cfg.get("shares", 20),
            "trailing_pct": getattr(exc, "trailing_pct", cfg.get("trailing_pct", 10.0)) if exc else cfg.get("trailing_pct", 10.0),
            "paper_mode":   getattr(exc, "paper_mode", cfg.get("paper_mode", True)) if exc else cfg.get("paper_mode", True),
            "configured":   bool(exc and exc.is_configured()),
        })

    # ── GET /alpaca/pnl  ──────────────────────────────────────────────────────
    @app.route("/alpaca/pnl", methods=["GET"])
    def alpaca_pnl():
        exc = _exc()
        if not exc:
            return jsonify({"ok": False, "pnl": {}})
        return jsonify({"ok": True, "pnl": exc.get_daily_pnl()})

    # ── GET /api/alpaca/trajectory/<symbol>  ─────────────────────────────────
    @app.route("/api/alpaca/trajectory/<symbol>", methods=["GET"])
    def alpaca_trajectory(symbol):
        """
        Returnează ultimele N puncte de preț (sparkline) + predicție AI direcție.

        Response JSON:
          {
            "ok": true,
            "symbol": "AAPL",
            "prices": [170.1, 170.3, 169.8, ...],   // ultimele 30 minute (1-min bars)
            "timestamps": ["09:30", "09:31", ...],
            "current": 169.8,
            "change_pct": -0.52,
            "prediction": {
              "direction": "DOWN",      // UP / DOWN / NEUTRAL
              "confidence": 72,         // 0-100
              "reason": "Trend descendent + momentum negativ"
            }
          }
        """
        import requests as _rq
        sym = str(symbol).upper().strip()
        if not sym:
            return jsonify({"ok": False, "error": "Symbol invalid"}), 400

        prices     = []
        timestamps = []

        # ── Încearcă Alpaca Data API (bara 1-min, ultimele 30 bare) ──────────
        try:
            cfg = _load_alpaca_config()
            api_key    = os.getenv("ALPACA_KEY", "")    or cfg.get("api_key", "")
            api_secret = os.getenv("ALPACA_SECRET", "") or cfg.get("api_secret", "")
            paper_mode = os.getenv("ALPACA_PAPER", "true").lower() in ("true","1","yes")
            if not paper_mode:
                paper_mode = cfg.get("paper_mode", True)

            if api_key and api_secret:
                from datetime import datetime as _dt, timedelta as _td
                end   = _dt.utcnow()
                start = end - _td(minutes=60)
                params = {
                    "symbols": sym,
                    "timeframe": "1Min",
                    "start": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "end":   end.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "limit": 30,
                    "feed":  "iex",
                }
                r = _rq.get(
                    f"https://data.alpaca.markets/v2/stocks/bars",
                    headers={"APCA-API-KEY-ID": api_key, "APCA-API-SECRET-KEY": api_secret},
                    params=params, timeout=8
                )
                if r.status_code == 200:
                    bars = r.json().get("bars", {}).get(sym, [])
                    for b in bars[-30:]:
                        prices.append(round(float(b.get("c", b.get("close", 0))), 4))
                        ts_raw = b.get("t", b.get("time", ""))
                        if ts_raw:
                            try:
                                timestamps.append(ts_raw[11:16])  # HH:MM
                            except Exception:
                                timestamps.append("")
        except Exception as _e:
            logger.debug(f"[Trajectory] Alpaca bars {sym}: {_e}")

        # ── Fallback yfinance dacă n-am bare ─────────────────────────────────
        if len(prices) < 5:
            try:
                import yfinance as yf
                tk   = yf.Ticker(sym)
                hist = tk.history(period="1d", interval="1m")
                if not hist.empty:
                    closes = hist["Close"].dropna().tail(30).tolist()
                    prices = [round(float(p), 4) for p in closes]
                    timestamps = [str(idx.strftime("%H:%M")) for idx in hist.index[-len(closes):]]
            except Exception as _e:
                logger.debug(f"[Trajectory] yfinance {sym}: {_e}")

        if not prices:
            return jsonify({"ok": False, "error": "Nu am putut obține date de preț"}), 503

        current    = prices[-1]
        first      = prices[0]
        change_pct = round((current - first) / first * 100, 2) if first else 0

        # ── Predicție AI simplistă (regresie liniară + momentum) ─────────────
        direction  = "NEUTRAL"
        confidence = 50
        reason     = "Tendință neutră"

        try:
            n = len(prices)
            if n >= 3:
                # Pantă liniară (normalizată pe ultimele n puncte)
                mean_x = (n - 1) / 2.0
                mean_y = sum(prices) / n
                num = sum((i - mean_x) * (prices[i] - mean_y) for i in range(n))
                den = sum((i - mean_x) ** 2 for i in range(n)) or 1e-9
                slope = num / den  # $/tick

                slope_pct = slope / (mean_y or 1) * 100  # normalizat %/tick

                # Momentum (ultimele 5 vs primele 5)
                momentum = 0.0
                if n >= 10:
                    avg_first5 = sum(prices[:5]) / 5
                    avg_last5  = sum(prices[-5:]) / 5
                    momentum = (avg_last5 - avg_first5) / (avg_first5 or 1) * 100

                # Volatilitate (std dev normalizată)
                variance = sum((p - mean_y) ** 2 for p in prices) / n
                vol = (variance ** 0.5) / (mean_y or 1) * 100

                combined = slope_pct * 0.6 + momentum * 0.4

                if combined < -0.05:
                    direction = "DOWN"
                    raw_conf  = min(95, int(50 + abs(combined) / max(vol, 0.01) * 30))
                    confidence = max(55, raw_conf)
                    reason = (
                        "Trend descendent"
                        + (" + momentum negativ" if momentum < -0.05 else "")
                    )
                elif combined > 0.05:
                    direction = "UP"
                    raw_conf  = min(95, int(50 + abs(combined) / max(vol, 0.01) * 30))
                    confidence = max(55, raw_conf)
                    reason = (
                        "Trend ascendent"
                        + (" + momentum pozitiv" if momentum > 0.05 else "")
                    )
                else:
                    direction  = "NEUTRAL"
                    confidence = max(40, 50 - int(vol * 10))
                    reason     = "Mișcare laterală"
        except Exception as _e:
            logger.debug(f"[Trajectory] AI prediction {sym}: {_e}")

        return jsonify({
            "ok":        True,
            "symbol":    sym,
            "prices":    prices,
            "timestamps": timestamps,
            "current":   current,
            "change_pct": change_pct,
            "prediction": {
                "direction":  direction,
                "confidence": confidence,
                "reason":     reason,
            },
        })

    # ── GET /api/alpaca/all-positions  ───────────────────────────────────────
    @app.route("/api/alpaca/all-positions", methods=["GET"])
    def alpaca_all_positions():
        """Returnează toate pozițiile deschise (alias extins pentru /alpaca/positions)."""
        exc = _exc()
        if not exc:
            return jsonify({"ok": False, "positions": []})
        positions = exc.get_open_positions() or []
        return jsonify({"ok": True, "positions": positions, "count": len(positions)})

    # ── POST /api/alpaca/modify-sl  ───────────────────────────────────────────
    @app.route("/api/alpaca/modify-sl", methods=["POST"])
    def alpaca_modify_sl():
        """Modifică manual Stop Loss pentru un ticker din portofoliu."""
        data   = request.get_json(silent=True) or {}
        symbol = str(data.get("symbol", "")).upper().strip()
        new_sl = float(data.get("stop_loss", 0) or 0)
        exc    = _exc()
        if not symbol or new_sl <= 0:
            return jsonify({"ok": False, "error": "Symbol și stop_loss sunt obligatorii"}), 400
        if not exc or not exc.is_configured():
            return jsonify({"ok": False, "error": "Executor neconfigurat"}), 400
        try:
            import sqlite3 as _sq
            _orders_db = os.path.join(BASE_DIR, "data", "alpaca_orders.db")
            with _sq.connect(_orders_db) as conn:
                conn.execute(
                    "UPDATE alpaca_orders SET stop_loss=?, updated_at=CURRENT_TIMESTAMP "
                    "WHERE symbol=? AND status IN ('filled','new','partial')",
                    (new_sl, symbol)
                )
            return jsonify({"ok": True, "symbol": symbol, "new_sl": new_sl})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500

    # ── GET|POST /api/alpaca/toggle-demo  ─────────────────────────────────────
    @app.route("/api/alpaca/toggle-demo", methods=["GET", "POST"])
    def alpaca_toggle_demo():
        """Comută între modul PAPER (demo) și LIVE."""
        exc = _exc()
        if not exc:
            return jsonify({"ok": False, "error": "Executor indisponibil"})
        if request.method == "POST":
            data      = request.get_json(silent=True) or {}
            paper_new = bool(data.get("paper", not exc.paper_mode))
            exc.reconfigure(
                api_key    = exc.api_key,
                api_secret = exc.api_secret,
                paper_mode = paper_new,
            )
            cfg = _load_alpaca_config()
            cfg["paper_mode"] = paper_new
            _save_alpaca_config(cfg)
            os.environ["ALPACA_PAPER"] = "true" if paper_new else "false"
            mode = "PAPER" if paper_new else "LIVE"
            return jsonify({"ok": True, "paper": paper_new, "mode": mode,
                            "message": f"Mod schimbat la {mode}"})
        mode = "PAPER" if exc.paper_mode else "LIVE"
        return jsonify({"ok": True, "paper": exc.paper_mode, "mode": mode})

    # ── GET|POST /api/alpaca/diagnose  ────────────────────────────────────────
    @app.route("/api/alpaca/diagnose", methods=["GET", "POST"])
    def alpaca_diagnose():
        """Diagnosticare conexiune Alpaca — verifică API key, cont, piață."""
        exc = _exc()
        result = {
            "ok":         False,
            "configured": False,
            "connected":  False,
            "paper_mode": True,
            "account":    None,
            "errors":     [],
        }
        if not exc:
            result["errors"].append("Executor alpaca_executor.py indisponibil")
            return jsonify(result)
        result["configured"] = exc.is_configured()
        result["paper_mode"] = exc.paper_mode
        if not exc.is_configured():
            result["errors"].append("ALPACA_KEY sau ALPACA_SECRET lipsesc — configurează în Setup")
            return jsonify(result)
        try:
            acc = exc.get_account_info()
            if acc:
                result["connected"] = True
                result["ok"]        = True
                result["account"]   = acc
            else:
                result["errors"].append("API nu a răspuns — verifică cheile și conexiunea la internet")
        except Exception as e:
            result["errors"].append(f"Eroare conectare: {e}")
        return jsonify(result)

    # ── GET|POST /api/alpaca/interval  ────────────────────────────────────────
    @app.route("/api/alpaca/interval", methods=["GET", "POST"])
    def alpaca_interval():
        """Citește sau setează intervalul de monitorizare (secunde)."""
        exc = _exc()
        if request.method == "POST":
            data     = request.get_json(silent=True) or {}
            seconds  = int(data.get("interval", data.get("seconds", 60)) or 60)
            seconds  = max(5, min(300, seconds))
            os.environ["ALPACA_MONITOR_INTERVAL"] = str(seconds)
            if exc:
                exc.set_monitor_interval(seconds)
            cfg = _load_alpaca_config()
            cfg["monitor_interval"] = seconds
            _save_alpaca_config(cfg)
            return jsonify({"ok": True, "interval": seconds})
        current = int(os.getenv("ALPACA_MONITOR_INTERVAL", "60"))
        return jsonify({"ok": True, "interval": current})

    # ── POST /api/alpaca/tickers/export  ──────────────────────────────────────
    @app.route("/api/alpaca/tickers/export", methods=["GET", "POST"])
    def alpaca_tickers_export():
        """Exportă tickerele din watchlist spre Alpaca (compatibilitate UI)."""
        try:
            import sqlite3 as _sq
            wl_db = os.path.join(BASE_DIR, "data", "alpaca_export_sync.db")
            if not os.path.exists(wl_db):
                return jsonify({"ok": True, "exported": 0, "tickers": []})
            with _sq.connect(wl_db) as conn:
                rows = conn.execute(
                    "SELECT ticker FROM watchlist ORDER BY added_at DESC LIMIT 100"
                ).fetchall()
            tickers = [r[0] for r in rows]
            return jsonify({"ok": True, "exported": len(tickers), "tickers": tickers})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e), "tickers": []})

    # ── Browser config stubs (Alpaca nu necesita browser, dar UI-ul le asteapta) ─
    @app.route("/api/alpaca/browser-config", methods=["GET", "POST"])
    def alpaca_browser_config():
        """Alpaca foloseste REST API — nu necesita browser. Returnează config curent."""
        cfg = _load_alpaca_config()
        if request.method == "POST":
            data = request.get_json(silent=True) or {}
            # Ignoram câmpurile de browser; salvăm eventuale setări utile
            if data.get("monitor_interval"):
                cfg["monitor_interval"] = int(data["monitor_interval"])
                _save_alpaca_config(cfg)
            return jsonify({"ok": True, "message": "Alpaca nu necesita browser automation — REST API activ."})
        return jsonify({
            "ok":              True,
            "api_type":        "REST",
            "note":            "Alpaca Markets REST API — nu necesita browser.",
            "monitor_interval": cfg.get("monitor_interval", 60),
        })

    @app.route("/api/alpaca/browser-login", methods=["POST"])
    def alpaca_browser_login():
        """Stub — Alpaca autentifică prin API Key, nu prin browser."""
        exc = _exc()
        if exc and exc.is_configured():
            acc = exc.get_account_info()
            if acc:
                return jsonify({"ok": True, "status": "connected",
                                "message": "Conectat via REST API Alpaca."})
        return jsonify({"ok": False, "status": "not_configured",
                        "message": "Seteaza ALPACA_KEY si ALPACA_SECRET in Setup."})

    @app.route("/api/alpaca/browser-status", methods=["GET"])
    def alpaca_browser_status():
        """Stare conexiune Alpaca REST API."""
        exc = _exc()
        if exc and exc.is_configured():
            return jsonify({"ok": True, "status": "rest_api",
                            "logged_in": True, "paper": exc.paper_mode,
                            "message": "REST API activ"})
        return jsonify({"ok": True, "status": "not_configured",
                        "logged_in": False, "message": "Credentiale lipsa"})

    @app.route("/api/alpaca/browser-sync", methods=["POST"])
    def alpaca_browser_sync():
        """Sincronizare manuală pozitii + ordine din Alpaca."""
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"ok": False, "error": "Executor neconfigurat"})
        try:
            positions = exc.get_open_positions() or []
            account   = exc.get_account_info() or {}
            return jsonify({
                "ok":        True,
                "positions": positions,
                "account":   account,
                "synced_at": datetime.now().isoformat(),
            })
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)})

    # ── GET|POST /api/user/state/trailing_settings  ───────────────────────────
    @app.route("/api/user/state/trailing_settings", methods=["GET", "POST"])
    def user_trailing_settings():
        """Persistă setările UI pentru trailing stop."""
        _settings_file = os.path.join(BASE_DIR, "data", "trailing_ui_settings.json")
        if request.method == "POST":
            data = request.get_json(silent=True) or {}
            try:
                os.makedirs(os.path.dirname(_settings_file), exist_ok=True)
                with open(_settings_file, "w", encoding="utf-8") as f:
                    json.dump(data, f, indent=2)
                return jsonify({"ok": True})
            except Exception as e:
                return jsonify({"ok": False, "error": str(e)})
        try:
            if os.path.exists(_settings_file):
                with open(_settings_file, "r", encoding="utf-8") as f:
                    return jsonify({"ok": True, "settings": json.load(f)})
        except Exception:
            pass
        return jsonify({"ok": True, "settings": {}})

    # ── GET /api/alpaca/api-test  ─────────────────────────────────────────────
    @app.route("/api/alpaca/api-test", methods=["GET", "POST"])
    def alpaca_api_test():
        """Test complet API Alpaca (read-only): account, positions, orders, quotes."""
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"ok": False, "summary": "Alpaca neconfigurat", "results": {}})
        results = {}
        acc = exc._api_get("account") or {}
        results["account"] = {"ok": bool(acc), "status": 200 if acc else 401,
                               "data": {k: acc.get(k) for k in ("id","status","equity","buying_power","cash") if k in acc}}
        pos = exc._api_get("positions") or []
        results["positions"] = {"ok": isinstance(pos, list), "status": 200,
                                 "data": {"count": len(pos) if isinstance(pos, list) else 0}}
        ords = exc._api_get("orders?status=open&limit=5") or []
        results["orders"] = {"ok": isinstance(ords, list), "status": 200,
                              "data": {"count": len(ords) if isinstance(ords, list) else 0}}
        for sym in ("AAPL", "GME"):
            qd = {}
            try:
                for _qp in (
                    f"stocks/{sym}/quotes/latest?feed=iex",
                    f"stocks/{sym}/quotes/latest",
                ):
                    qr = exc._api_get(_qp, data_api=True)
                    if qr:
                        qd = qr.get("quote") or qr
                        break
            except Exception:
                pass
            results[f"quote_{sym}"] = {"ok": bool(qd), "status": 200 if qd else 404, "data": qd}
        all_ok = results["account"]["ok"] and results["positions"]["ok"]
        return jsonify({
            "ok":         all_ok,
            "summary":    "Alpaca API funcțional ✅" if all_ok else "Unele teste au eșuat ⚠️",
            "account_id": acc.get("id", ""),
            "demo_mode":  exc.paper_mode,
            "key_prefix": (os.getenv("APCA_API_KEY_ID", "") or "")[:6] + "...",
            "results":    results,
        })

    # ── POST /api/alpaca/write-test  ──────────────────────────────────────────
    @app.route("/api/alpaca/write-test", methods=["POST"])
    def alpaca_write_test():
        """Test write: plasează ordin $0.01 și îl anulează imediat."""
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"ok": False, "summary": "Alpaca neconfigurat"})
        import uuid as _uuid
        cid = "WRITETEST_" + _uuid.uuid4().hex[:6].upper()
        results = {}
        placed_id = ""
        try:
            resp = exc._api_post("orders", {
                "symbol": "AAPL", "qty": "1", "side": "buy",
                "type": "limit", "limit_price": "0.01",
                "time_in_force": "day", "client_order_id": cid,
            })
            if resp and resp.get("id"):
                placed_id = resp["id"]
                results["place_order"] = {"ok": True, "status": 200,
                                           "body": {"id": placed_id, "status": resp.get("status", "")}}
                exc._api_delete(f"orders/{placed_id}")
                results["cancel_order"] = {"ok": True, "status": 200}
            else:
                results["place_order"] = {"ok": False, "status": 422,
                                           "error": str(resp)[:100] if resp else "no response"}
        except Exception as e:
            results["place_order"] = {"ok": False, "status": 0, "error": str(e)[:100]}
        ok = results.get("place_order", {}).get("ok", False)
        return jsonify({"ok": ok,
                        "summary":  "Write test OK ✅" if ok else "Write test EȘUAT ❌",
                        "placed_id": placed_id,
                        "results":  results})

    # ── POST /api/alpaca/place-order-direct  ──────────────────────────────────
    @app.route("/api/alpaca/place-order-direct", methods=["POST"])
    def alpaca_place_order_direct():
        """Plasează ordin direct pe Alpaca (din UI Test panel)."""
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"ok": False, "error": "Alpaca neconfigurat"})
        data        = request.get_json(silent=True) or {}
        symbol      = str(data.get("symbol", "")).upper().strip()
        side        = str(data.get("side", "buy")).lower()
        qty         = int(data.get("qty", 1))
        price       = float(data.get("price", 0) or 0)
        stop_loss   = float(data.get("stop_loss", 0) or 0)
        take_profit = float(data.get("take_profit", 0) or 0)
        order_type  = str(data.get("order_type", "limit"))
        if not symbol or qty <= 0:
            return jsonify({"ok": False, "error": "Ticker sau qty invalid"})
        import uuid as _uuid
        cid  = f"DIRECT_{symbol}_{_uuid.uuid4().hex[:6].upper()}"
        body = {
            "symbol": symbol, "qty": str(qty), "side": side,
            "type": order_type, "time_in_force": "day",
            "client_order_id": cid,
        }
        def _ap(p): return f"{p:.2f}" if p >= 1.0 else f"{p:.4f}"
        if order_type == "limit" and price > 0:
            body["limit_price"] = _ap(price)
        if stop_loss > 0 and take_profit > 0:
            body["order_class"]   = "bracket"
            body["time_in_force"] = "gtc"
            body["stop_loss"]     = {"stop_price":  _ap(stop_loss)}
            body["take_profit"]   = {"limit_price": _ap(take_profit)}
        resp = exc._api_post("orders", body)
        if resp and resp.get("id"):
            return jsonify({"ok": True, "client_order_id": cid,
                            "order": resp, "route": "ALPACA_REST"})
        return jsonify({"ok": False, "error": "Ordin respins de Alpaca", "order": resp})

    # ── GET /api/alpaca/debug-short  ─────────────────────────────────────────
    @app.route("/api/alpaca/debug-short", methods=["GET", "POST"])
    def alpaca_debug_short():
        """
        Diagnostic complet pentru SHORT selling pe Alpaca.
        Verifică: account margin, shortability simbol, plasează 1 acțiune short de test
        și anulează imediat. Returnează JSON cu toate detaliile.
        """
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"ok": False, "summary": "Alpaca neconfigurat"})

        symbol = str((request.get_json(silent=True) or {}).get("symbol", "") or
                     request.args.get("symbol", "AAPL")).upper().strip() or "AAPL"
        results = {}

        # 1. Verificare cont
        acc = exc._api_get("account") or {}
        acct_type = acc.get("account_type", acc.get("pattern_day_trader", "?"))
        results["account"] = {
            "status": acc.get("status"),
            "equity": acc.get("equity"),
            "buying_power": acc.get("buying_power"),
            "shorting_enabled": acc.get("shorting_enabled", "necunoscut"),
            "pattern_day_trader": acc.get("pattern_day_trader"),
            "account_type": acct_type,
        }

        # 2. Verificare shortability simbol
        shortable_ok, shortable_msg = exc.check_shortable(symbol)
        results["shortability"] = {
            "symbol": symbol,
            "shortable": shortable_ok,
            "detail": shortable_msg,
        }

        # 3. Verificare piață deschisă
        clock = exc._api_get("clock") or {}
        results["market"] = {
            "is_open": clock.get("is_open", False),
            "next_open": clock.get("next_open", "?"),
            "next_close": clock.get("next_close", "?"),
        }

        # 4. Preț curent
        bid = exc._get_current_bid(symbol) or 0
        results["price"] = {"bid": bid, "symbol": symbol}

        # 5. Test SHORT order (qty=1, bracket market, anulat imediat)
        test_order = None
        test_error = ""
        if shortable_ok and bid > 0:
            # Alpaca: >= $1 → 2 zecimale; < $1 → 4 zecimale
            def _ap(p): return f"{p:.2f}" if p >= 1.0 else f"{p:.4f}"
            sl_test  = round(bid * 1.03, 2) if bid >= 1.0 else round(bid * 1.03, 4)
            tp_test  = round(bid * 0.97, 2) if bid >= 1.0 else round(bid * 0.97, 4)
            # sl_test must be >= bid + 0.01
            sl_test  = max(sl_test, round(bid + 0.02, 2))
            cid_test = f"DBGSHORT_{symbol}_{int(time.time())}"
            exc._last_api_error = ""
            test_order = exc._api_post("orders", {
                "symbol": symbol, "qty": "1", "side": "sell",
                "type": "market", "time_in_force": "day",
                "order_class": "bracket", "client_order_id": cid_test,
                "take_profit": {"limit_price": _ap(tp_test)},
                "stop_loss":   {"stop_price":  _ap(sl_test)},
            })
            test_error = exc._last_api_error
            if test_order and test_order.get("id"):
                # Anulăm imediat — inclusiv legs
                oid = test_order["id"]
                exc._api_delete(f"orders/{oid}")
                results["test_short"] = {
                    "ok": True,
                    "message": "✅ SHORT bracket plassat și anulat cu succes!",
                    "order_id": oid,
                    "note": (
                        "Cele 2 ordine BUY din Alpaca sunt NORMALE — "
                        "sunt ordinele de acoperire (cover) ale SHORT-ului. "
                        "Pozitia SHORT se vede in tab-ul 'Positions' cu qty negativ."
                    ),
                }
            else:
                results["test_short"] = {
                    "ok": False,
                    "message": f"❌ SHORT respins: {test_error or 'eroare necunoscuta'}",
                    "fix": (
                        "Verifică: 1) Piata e deschisă? "
                        "2) Contul are margin/short-selling activat? "
                        "3) Simbolul e shortable?"
                    ),
                }
        else:
            results["test_short"] = {
                "ok": False,
                "skipped": True,
                "reason": shortable_msg if not shortable_ok else "bid=0 (fara pret curent)",
            }

        all_ok = results.get("test_short", {}).get("ok", False)
        return jsonify({
            "ok": all_ok,
            "symbol": symbol,
            "summary": (
                f"✅ SHORT funcționează pe {symbol}" if all_ok
                else f"❌ SHORT nu funcționează: {results.get('test_short', {}).get('message', '')}"
            ),
            "results": results,
        })

    # ══════════════════════════════════════════════════════════════════════════
    #  /tz/ și /api/tz/ — alias-uri pentru Trailing Zone (mobile UI)
    #  Mobile-ul apelează /tz/* — mapăm direct la logica Alpaca existentă
    # ══════════════════════════════════════════════════════════════════════════

    def _pos_to_tz(p: dict) -> dict:
        """Converteste un dict pozitie Alpaca → formatul asteptat de mobile TZ."""
        qty_raw = float(p.get("qty", p.get("quantity", 0)) or 0)
        side    = str(p.get("side", "long")).lower()
        if qty_raw < 0:
            side = "short"
        shares  = abs(qty_raw)
        avg     = float(p.get("avg_entry_price", p.get("averagePrice",
                   p.get("priceAvg", 0))) or 0)
        curr    = float(p.get("current_price", p.get("lastPrice",
                   p.get("priceClose", avg))) or avg)
        sym     = str(p.get("symbol", p.get("ticker", "")) or "").upper()
        pnl     = float(p.get("unrealized_pl", p.get("pnl", 0)) or 0)
        return {
            "symbol":       sym,
            "ticker":       sym,
            "shares":       shares,
            "quantity":     shares,
            "side":         side,
            "priceAvg":     avg,
            "averagePrice": avg,
            "priceClose":   curr,
            "lastPrice":    curr,
            "stopLoss":     float(p.get("stop_loss", p.get("stopLoss", 0)) or 0),
            "pnl":          pnl,
            "unrealized_pl": pnl,
        }

    def _order_to_tz(o: dict) -> dict:
        """Converteste un dict ordin Alpaca → formatul asteptat de mobile TZ.

        Bracket legs: ordinele SL+TP din bracket sunt ordine OPUSE pozitiei principale:
          - SHORT (sell)  → bracket legs BUY STOP (SL) + BUY LIMIT (TP)  — NORMAL
          - LONG  (buy)   → bracket legs SELL STOP (SL) + SELL LIMIT (TP) — NORMAL
        Le marcam cu is_bracket_leg=True pentru afisare corecta in UI.
        """
        status     = str(o.get("status", o.get("orderStatus", "new")) or "new")
        side       = str(o.get("side", "") or "")
        order_type = str(o.get("type", o.get("order_type", "")) or "")
        order_class= str(o.get("order_class", "") or "")
        cid        = str(o.get("client_order_id", "") or "")

        # Detecteaza bracket legs: tip stop sau limit + side opus pozitiei
        # Alpaca le marcheaza cu order_class="oco" sau CID-ul contine _SLT/_TPT
        is_bracket_leg = (
            order_class in ("oco", "bracket") or
            "_SLT" in cid or "_TPT" in cid or
            (order_type in ("stop", "stop_limit", "limit") and
             order_class not in ("simple", "bracket"))
        )

        # Descriere rol ordin (pentru UI)
        if is_bracket_leg:
            if order_type in ("stop", "stop_limit"):
                role = "SL bracket"
            elif order_type == "limit":
                role = "TP bracket"
            else:
                role = "bracket"
        else:
            role = "main"

        return {
            "symbol":          str(o.get("symbol", "") or "").upper(),
            "orderStatus":     status,
            "status":          status,
            "side":            side,
            "order_type":      order_type,
            "order_class":     order_class,
            "is_bracket_leg":  is_bracket_leg,
            "role":            role,
            "qty":             o.get("qty", o.get("filled_qty", 0)),
            "filled_qty":      o.get("filled_qty", 0),
            "limit_price":     o.get("limit_price"),
            "stop_price":      o.get("stop_price"),
            "id":              o.get("id", o.get("order_id", "")),
            "client_order_id": cid,
            "created_at":      o.get("created_at", ""),
        }

    # ── /tz/status ────────────────────────────────────────────────────────────
    @app.route("/tz/status", methods=["GET"])
    def tz_status():
        exc = _exc()
        return jsonify({
            "configured": bool(exc and exc.is_configured()),
            "paper":      bool(exc and exc.paper_mode),
            "available":  bool(exc),
        })

    # ── /tz/order (POST) — plasare ordin SHORT/BUY ────────────────────────────
    @app.route("/tz/order", methods=["POST"])
    def tz_order():
        data        = request.get_json(silent=True) or {}
        symbol      = str(data.get("symbol", "")).upper().strip()
        action      = str(data.get("action", "")).upper().strip()
        quantity    = int(data.get("quantity", 0) or 0)
        order_type  = str(data.get("order_type", "MARKET")).upper()
        price       = float(data.get("price", 0) or 0)
        stop_loss   = float(data.get("stop_loss", 0) or 0) or None
        take_profit = float(data.get("take_profit", 0) or 0) or None

        if not symbol:
            return jsonify({"success": False, "error": "Symbol lipsa"}), 400
        if action not in ("SHORT", "LONG", "COVER", "CLOSE", "BUY", "SELL"):
            return jsonify({"success": False, "error": f"Action necunoscut: {action}"}), 400

        exc = _exc()
        if not exc:
            return jsonify({"success": False, "error": "Alpaca neconfigurat"}), 503

        if quantity <= 0:
            quantity = exc.shares

        try:
            if action == "SHORT":
                result = exc._execute_short_auto(
                    symbol=symbol, entry=price if price > 0 else None,
                    stop_loss=stop_loss, take_profit=take_profit,
                    confidence=80, consensus="MANUAL_TZ",
                    top_signal="MANUAL_SHORT", source_data=data, auto=True,
                    quantity=quantity,
                )
                ok  = result.get("action") not in ("error", "skip")
                rid = result.get("client_order_id", f"TZ_S_{symbol}_{int(time.time())}")
                return jsonify({"success": ok, "request_id": rid,
                                "demo": exc.paper_mode, "result": result,
                                "error": result.get("reason", "") if not ok else None})

            elif action in ("LONG", "BUY"):
                result = exc._execute_long_auto(
                    symbol=symbol, entry=price if price > 0 else None,
                    stop_loss=stop_loss, take_profit=take_profit,
                    confidence=80, consensus="MANUAL_TZ",
                    top_signal="MANUAL_LONG", source_data=data, auto=True,
                    quantity=quantity,
                )
                ok  = result.get("action") not in ("error", "skip")
                rid = result.get("client_order_id", f"TZ_L_{symbol}_{int(time.time())}")
                return jsonify({"success": ok, "request_id": rid,
                                "demo": exc.paper_mode, "result": result,
                                "error": result.get("reason", "") if not ok else None})

            elif action in ("COVER", "CLOSE", "SELL"):
                result = exc.close_position(symbol)
                ok = result.get("action") != "error"
                return jsonify({"success": ok, "request_id": result.get("client_order_id", ""),
                                "demo": exc.paper_mode, "result": result,
                                "error": result.get("reason", "") if not ok else None})

        except Exception as e:
            logger.error(f"[TZ Order] {e}", exc_info=True)
            return jsonify({"success": False, "error": str(e)}), 500

    # ── /tz/quote/<symbol> (GET) — alias pentru /alpaca/quote ────────────────
    @app.route("/tz/quote/<symbol>", methods=["GET"])
    def tz_quote(symbol: str):
        return jsonify(_get_quote(symbol.upper().strip()))

    # ── /tz/positions (GET) ───────────────────────────────────────────────────
    @app.route("/tz/positions", methods=["GET"])
    def tz_positions():
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"positions": [], "source": "alpaca", "paper": True})
        try:
            raw = exc.get_open_positions() or []
            positions = [_pos_to_tz(p) for p in raw]
            return jsonify({"positions": positions, "source": "alpaca",
                            "paper": exc.paper_mode})
        except Exception as e:
            return jsonify({"positions": [], "error": str(e), "source": "error"})

    # ── /tz/orders (GET) ─────────────────────────────────────────────────────
    @app.route("/tz/orders", methods=["GET"])
    def tz_orders():
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"orders": [], "paper": True})
        try:
            raw    = exc.get_orders(status="open") or []
            orders = [_order_to_tz(o) for o in raw]
            return jsonify({"orders": orders, "paper": exc.paper_mode})
        except Exception as e:
            return jsonify({"orders": [], "error": str(e)})

    # ── /tz/close/<symbol> (POST) ─────────────────────────────────────────────
    @app.route("/tz/close/<symbol>", methods=["POST"])
    def tz_close(symbol: str):
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"success": False, "error": "Alpaca neconfigurat"}), 503
        result = exc.close_position(symbol.upper().strip())
        ok = result.get("action") not in ("error",)
        return jsonify({"success": ok, "result": result,
                        "error": result.get("reason", "") if not ok else None})

    # ── /tz/account (GET) ────────────────────────────────────────────────────
    @app.route("/tz/account", methods=["GET"])
    def tz_account():
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"ok": False, "configured": False})
        info = exc.get_account_info() or {}
        info["configured"] = True
        return jsonify(info)

    # ── /api/tz/config (GET) ─────────────────────────────────────────────────
    @app.route("/api/tz/config", methods=["GET"])
    def api_tz_config():
        exc = _exc()
        cfg = _load_alpaca_config()
        return jsonify({
            "ok":           True,
            "demo_mode":    bool(cfg.get("paper_mode", True)),
            "paper":        bool(cfg.get("paper_mode", True)),
            "configured":   bool(exc and exc.is_configured()),
            "shares":       cfg.get("shares", 10),
            "auto_execute": cfg.get("auto_execute", False),
        })

    # ── /api/tz/interval (GET/POST) ──────────────────────────────────────────
    @app.route("/api/tz/interval", methods=["GET", "POST"])
    def api_tz_interval():
        import auto_pipeline as _ap2
        if request.method == "POST":
            body = request.get_json(silent=True) or {}
            new_ivl = int(body.get("interval", body.get("monitor_interval", 60)) or 60)
            new_trail = float(body.get("trailing_pct", 0) or 0)
            try:
                pc = _ap2.load_pipeline_config()
                pc["monitor_interval_sec"] = max(5, new_ivl)
                if new_trail > 0:
                    pc["trailing_default_pct"] = new_trail
                _ap2.save_pipeline_config(pc)
            except Exception as _e:
                logger.debug(f"[TZ interval save] {_e}")
            exc = _exc()
            if exc and new_ivl > 0:
                exc.set_monitor_interval(new_ivl)
            return jsonify({"ok": True, "monitor_interval": new_ivl,
                            "trailing_pct": new_trail})
        # GET
        try:
            pc = _ap2.load_pipeline_config()
            ivl   = int(pc.get("monitor_interval_sec", 60))
            trail = float(pc.get("trailing_default_pct", 2.5))
        except Exception:
            ivl, trail = 60, 2.5
        return jsonify({"ok": True, "monitor_interval": ivl, "trailing_pct": trail})

    # ── /api/tz/all-positions (GET) ──────────────────────────────────────────
    @app.route("/api/tz/all-positions", methods=["GET"])
    def api_tz_all_positions():
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"positions": [], "source": "alpaca", "configured": False})
        try:
            raw = exc.get_open_positions() or []
            positions = [_pos_to_tz(p) for p in raw]
            return jsonify({"positions": positions, "source": "alpaca",
                            "paper": exc.paper_mode, "count": len(positions)})
        except Exception as e:
            return jsonify({"positions": [], "source": "error", "error": str(e)})

    # ── /api/tz/browser-status (GET) ─────────────────────────────────────────
    @app.route("/api/tz/browser-status", methods=["GET"])
    def api_tz_browser_status():
        """Browser automation nu este disponibil — se foloseste Alpaca REST API."""
        exc = _exc()
        return jsonify({
            "ok":          True,
            "active":      False,
            "session_ok":  False,
            "mode":        "alpaca_rest",
            "configured":  bool(exc and exc.is_configured()),
            "message":     "Trailing Zone foloseste Alpaca REST API direct (fara browser).",
        })

    # ── /api/tz/browser-sync (POST) ──────────────────────────────────────────
    @app.route("/api/tz/browser-sync", methods=["POST"])
    def api_tz_browser_sync():
        exc = _exc()
        if not exc or not exc.is_configured():
            return jsonify({"ok": False, "error": "Alpaca neconfigurat"})
        try:
            raw       = exc.get_open_positions() or []
            positions = [_pos_to_tz(p) for p in raw]
            return jsonify({"ok": True, "positions": positions,
                            "count": len(positions), "source": "alpaca_rest"})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)})

    # ── /api/tz/tickers/import (POST) ────────────────────────────────────────
    @app.route("/api/tz/tickers/import", methods=["POST"])
    def api_tz_tickers_import():
        """Importa tickers in watchlist pentru monitorizare TZ."""
        body    = request.get_json(silent=True) or {}
        tickers = body.get("tickers", [])
        if isinstance(tickers, str):
            tickers = [t.strip().upper() for t in tickers.replace(",", "\n").splitlines() if t.strip()]
        tickers = [str(t).upper().strip() for t in tickers if t]
        added, skipped = [], []
        try:
            import server as _srv
            owner = "admin"
            wl    = _srv._load_user_watchlist(owner)
            existing = {s["ticker"] for s in wl.get("stocks", [])}
            for t in tickers:
                if t in existing:
                    skipped.append(t)
                else:
                    wl["stocks"].append({
                        "ticker": t, "type": "WATCH", "telegram_id": "",
                        "notes": "Importat din TZ",
                        "added": __import__("datetime").datetime.now().isoformat(),
                        "last_price": None, "last_analysis": None,
                        "last_analysis_time": 0, "alerts_sent": 0, "active": True,
                    })
                    added.append(t)
            if added:
                _srv._save_user_watchlist(owner, wl)
        except Exception as e:
            logger.error(f"[TZ import] {e}")
            return jsonify({"ok": False, "error": str(e)})
        return jsonify({"ok": True, "added": added, "skipped": skipped,
                        "total": len(added)})

    # ── /api/tz/locate/<ticker> (GET) ────────────────────────────────────────
    @app.route("/api/tz/locate/<ticker>", methods=["GET"])
    def api_tz_locate(ticker: str):
        exc = _exc()
        sym = ticker.upper().strip()
        if not exc or not exc.is_configured():
            return jsonify({"ok": False, "symbol": sym, "shortable": False})
        shortable, msg = exc.check_shortable(sym)
        bid = exc._get_current_bid(sym) or 0
        return jsonify({
            "ok":        True,
            "symbol":    sym,
            "shortable": shortable,
            "detail":    msg,
            "bid":       bid,
        })

    # ── /api/tz/stream (GET — SSE stub) ─────────────────────────────────────
    @app.route("/api/tz/stream", methods=["GET"])
    def api_tz_stream():
        """Browser automation stream nu este disponibil."""
        return jsonify({"ok": False, "error": "Browser stream indisponibil"}), 404

    # ── /api/tz/navigate, /api/tz/click, /api/tz/type (browser stubs) ────────
    def _make_tz_stub(ep_name):
        def _stub():
            return jsonify({"ok": False,
                            "error": "Browser automation indisponibil — se foloseste Alpaca REST API."})
        _stub.__name__ = ep_name
        return _stub

    for _stub_path in ("/api/tz/navigate", "/api/tz/click", "/api/tz/type",
                       "/api/tz/browser-login"):
        _ep = "tz_stub_" + _stub_path.replace("/", "_").strip("_")
        app.route(_stub_path, methods=["POST"], endpoint=_ep)(_make_tz_stub(_ep))

    # ── /api/tz/trajectory/<symbol> — trajectories per-AI pentru un ticker ────
    @app.route("/api/tz/trajectory/<symbol>", methods=["GET"])
    def api_tz_trajectory(symbol: str):
        """Returneaza predictiile de trajectorie per AI provider pentru un ticker."""
        try:
            import auto_pipeline as _ap
            data = _ap.get_position_trajectories(symbol.upper().strip())
            return jsonify({"ok": True, **data})
        except Exception as e:
            logger.error(f"[TZ trajectory] {e}", exc_info=True)
            return jsonify({"ok": False, "error": str(e), "ticker": symbol.upper(),
                            "predictions": [], "consensus": {}}), 500

    # ── /api/tz/trajectories — toate pozitiile active ────────────────────────
    @app.route("/api/tz/trajectories", methods=["GET"])
    def api_tz_trajectories_all():
        """Trajectories pentru toate pozitiile active din pipeline."""
        try:
            import auto_pipeline as _ap
            positions  = _ap._get_active_positions()
            result     = {}
            for pos in positions:
                ticker        = pos["ticker"]
                result[ticker] = _ap.get_position_trajectories(ticker)
            return jsonify({"ok": True, "trajectories": result, "count": len(result)})
        except Exception as e:
            logger.error(f"[TZ trajectories] {e}", exc_info=True)
            return jsonify({"ok": False, "error": str(e), "trajectories": {}}), 500

    # ── /api/tz/price-history/<symbol> — istoric preturi pentru mini chart ────
    @app.route("/api/tz/price-history/<symbol>", methods=["GET"])
    def api_tz_price_history(symbol: str):
        """Returneaza istoricul de preturi pentru mini chart in mobile UI."""
        points_limit = min(int(request.args.get("points", 60)), 300)
        bot_db = os.path.join(BASE_DIR, "data", "bot_memory.db")
        try:
            with __import__("sqlite3").connect(bot_db, timeout=10) as conn:
                rows = conn.execute("""
                    SELECT price, ts FROM price_history
                     WHERE ticker = ?
                     ORDER BY ts DESC LIMIT ?
                """, (symbol.upper().strip(), points_limit)).fetchall()
            rows = list(reversed(rows))   # cronologic
            prices = [{"price": r[0], "ts": r[1]} for r in rows]
        except Exception as e:
            logger.debug(f"[TZ price-history] {symbol}: {e}")
            prices = []

        # Calculeaza min/max/entry pentru normalizare chart
        vals   = [p["price"] for p in prices if p["price"]]
        p_min  = min(vals) if vals else 0
        p_max  = max(vals) if vals else 0
        p_last = vals[-1] if vals else 0

        return jsonify({
            "ok":     True,
            "ticker": symbol.upper(),
            "prices": prices,
            "count":  len(prices),
            "min":    round(p_min, 4),
            "max":    round(p_max, 4),
            "last":   round(p_last, 4),
        })

    # ── /api/tz/ai-stats — acuratete per AI provider ─────────────────────────
    @app.route("/api/tz/ai-stats", methods=["GET"])
    def api_tz_ai_stats():
        """Statistici de acuratete per AI provider (din ai_learning.db)."""
        try:
            import ai_learning as _al
            stats = _al.get_provider_stats()
            total_preds = sum(s.get("total", 0) for s in stats)
            return jsonify({
                "ok":            True,
                "providers":     stats,
                "total_predictions": total_preds,
            })
        except Exception as e:
            logger.error(f"[TZ ai-stats] {e}", exc_info=True)
            return jsonify({"ok": False, "error": str(e), "providers": []}), 500

    # ── POST /alpaca/bulk_open  ──────────────────────────────────────────────
    @app.route("/alpaca/bulk_open", methods=["POST"])
    def alpaca_bulk_open():
        """
        Deschide mai multe pozitii simultan cu calcul automat actiuni din buget.

        Body JSON:
          {
            "items": [
              {"ticker": "AAPL", "side": "short", "budget": 500, "notes": "Dan Toma M5"},
              {"ticker": "TSLA", "side": "long",  "budget": 300},
              ...
            ],
            "trailing_only": true,   // fara TP, profit nelimitat (default: true)
            "default_budget": 200,   // buget default daca nu e specificat per ticker
          }

        Response:
          {
            "ok": true,
            "results": [
              {"ticker": "AAPL", "ok": true,  "qty": 2, "price": 185.50, "order_id": "..."},
              {"ticker": "TSLA", "ok": false, "error": "not_shortable"},
              ...
            ],
            "success_count": 1, "fail_count": 1
          }
        """
        data         = request.get_json(silent=True) or {}
        items        = data.get("items", [])
        trailing_only= bool(data.get("trailing_only", True))
        default_bgt  = float(data.get("default_budget", 200) or 200)
        exc          = _exc()

        if not items:
            return jsonify({"ok": False, "error": "Lista items goala"}), 400

        results = []
        for item in items:
            ticker = str(item.get("ticker", "")).upper().strip()
            side   = str(item.get("side", "short")).lower().strip()
            budget = float(item.get("budget", default_bgt) or default_bgt)
            notes  = str(item.get("notes", ""))
            qty    = int(item.get("qty", 0) or 0)

            if not ticker:
                results.append({"ticker": "", "ok": False, "error": "ticker_empty"})
                continue

            if exc and exc.is_configured():
                try:
                    if trailing_only:
                        result = exc.execute_trailing_only(
                            symbol=ticker, side=side,
                            budget=budget, qty=qty,
                            confidence=80, consensus="BULK_UI",
                            source=f"bulk_open:{notes or 'web'}",
                        )
                    else:
                        # Calculeaza pretul live + shares pentru bracket normal
                        if side == "short":
                            price = float(exc._get_current_bid(ticker) or 0)
                            result = exc._execute_short_auto(
                                symbol=ticker, entry=price if price > 0 else None,
                                stop_loss=None, take_profit=None,
                                confidence=80, consensus="BULK_UI",
                                top_signal="BULK_OPEN",
                                source_data={"notes": notes},
                                auto=True,
                                quantity=int(budget / price) if price > 0 else 0,
                            )
                        else:
                            price = float(exc._get_current_ask(ticker) or 0)
                            result = exc._execute_long_auto(
                                symbol=ticker, entry=price if price > 0 else None,
                                stop_loss=None, take_profit=None,
                                confidence=80, consensus="BULK_UI",
                                top_signal="BULK_OPEN",
                                source_data={"notes": notes},
                                auto=True,
                                quantity=int(budget / price) if price > 0 else 0,
                            )

                    ok = result.get("action") not in ("error", "skip", "short_failed", "long_failed")
                    results.append({
                        "ticker":   ticker,
                        "ok":       ok,
                        "side":     side,
                        "qty":      result.get("quantity", 0),
                        "price":    result.get("entry", 0),
                        "budget":   budget,
                        "order_id": result.get("client_order_id", ""),
                        "error":    result.get("reason", "") if not ok else "",
                        "paper":    result.get("paper", True),
                    })
                except Exception as e:
                    logger.error(f"[BulkOpen] {ticker}: {e}", exc_info=True)
                    results.append({"ticker": ticker, "ok": False, "error": str(e)})
            else:
                # PAPER / demo fallback
                import uuid as _uuid2
                results.append({
                    "ticker":   ticker,
                    "ok":       True,
                    "side":     side,
                    "qty":      max(1, int(budget / 100)),
                    "price":    0.0,
                    "budget":   budget,
                    "order_id": f"DEMO_{ticker}_{_uuid2.uuid4().hex[:6].upper()}",
                    "error":    "",
                    "paper":    True,
                    "demo":     True,
                })

        success = sum(1 for r in results if r.get("ok"))
        return jsonify({
            "ok":           True,
            "results":      results,
            "success_count": success,
            "fail_count":   len(results) - success,
        })

    # ── GET /alpaca/price_history/<symbol>  ──────────────────────────────────
    @app.route("/alpaca/price_history/<symbol>", methods=["GET"])
    def alpaca_price_history(symbol: str):
        """
        Returnează ultimele N bare de 1-minut pentru graficul live per pozitie.
        ?limit=120  (default 120 = ultimele 2 ore)
        """
        sym   = symbol.upper().strip()
        limit = min(500, max(10, int(request.args.get("limit", 120))))
        exc   = _exc()

        # Incearca yfinance direct (mai rapid decat Alpaca pentru date intraday)
        prices     = []
        timestamps = []
        try:
            import yfinance as _yf
            t    = _yf.Ticker(sym)
            hist = t.history(period="1d", interval="1m")
            if hist is not None and not hist.empty:
                hist = hist.tail(limit)
                for ts, row in hist.iterrows():
                    prices.append(round(float(row["Close"]), 4))
                    timestamps.append(str(ts.strftime("%H:%M")))
        except Exception as e:
            logger.debug(f"[PriceHistory] yfinance {sym}: {e}")

        # Fallback Alpaca bars
        if len(prices) < 5 and exc and exc.is_configured():
            try:
                data_hist = exc.get_price_history_json(sym, limit=limit)
                prices     = [d["p"] for d in data_hist]
                timestamps = [d["t"] for d in data_hist]
            except Exception as e:
                logger.debug(f"[PriceHistory] alpaca {sym}: {e}")

        current    = prices[-1] if prices else 0.0
        first      = prices[0]  if prices else 0.0
        change_pct = round((current - first) / first * 100, 2) if first else 0.0

        return jsonify({
            "ok":         bool(prices),
            "symbol":     sym,
            "prices":     prices,
            "timestamps": timestamps,
            "current":    current,
            "change_pct": change_pct,
            "count":      len(prices),
        })

    logger.info("[Alpaca Routes] Rute /alpaca/* înregistrate.")
    logger.info("[Alpaca Routes] Rute /tz/* si /api/tz/* înregistrate.")
    logger.info("[Alpaca Routes] Rute /api/tz/trajectory,trajectories,price-history,ai-stats înregistrate.")
    logger.info("[Alpaca Routes] Rute /alpaca/bulk_open,price_history înregistrate.")
