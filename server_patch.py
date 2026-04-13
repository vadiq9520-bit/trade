#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
SERVER_PATCH.PY — Patch pentru server.py v14
=============================================
Rezolva problemele de stabilitate:

  1. ERROR HANDLERS GLOBALI — 500/502/503/504 returnate ca JSON, nu HTML
  2. WAITRESS WSGI SERVER    — inlocuieste Flask dev server (threaded, stabil)
  3. GPU MEMORY MANAGEMENT   — evita OOM din FAISS/embedder
  4. REQUEST TIMEOUT         — kill requests blocate dupa 60s
  5. ROUTE SCREENER          — endpoints noi /api/screener/*

Cum se foloseste:
  Aplica patch-ul la sfarsitul server.py (inainte de `if __name__ == "__main__"`):
    from server_patch import apply_patch
    apply_patch(app)

  SAU ruleaza standalone cu Waitress:
    python server_patch.py
    → porneste server.py cu Waitress pe portul configurat
"""

import os
import sys
import json
import time
import logging
import threading
import traceback
from functools import wraps
from datetime import datetime

logger = logging.getLogger("server_patch")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# ─────────────────────────────────────────────────────────────────────────────
#  1. ERROR HANDLERS GLOBALI
# ─────────────────────────────────────────────────────────────────────────────
def register_error_handlers(app):
    """
    Inregistreaza error handlers Flask pentru a returna JSON,
    nu pagina HTML de eroare (care face interfata web sa cada).
    """
    from flask import jsonify, request

    @app.errorhandler(400)
    def bad_request(e):
        logger.warning(f"[HTTP 400] {request.path} — {e}")
        return jsonify({"ok": False, "error": "Bad Request", "msg": str(e)}), 400

    @app.errorhandler(401)
    def unauthorized(e):
        return jsonify({"ok": False, "error": "Unauthorized", "msg": str(e)}), 401

    @app.errorhandler(403)
    def forbidden(e):
        return jsonify({"ok": False, "error": "Forbidden", "msg": str(e)}), 403

    @app.errorhandler(404)
    def not_found(e):
        # Daca e cerere pentru fisier static, returneaza 404 normal
        if request.path.startswith("/static/") or "." in request.path.split("/")[-1]:
            return e
        logger.debug(f"[HTTP 404] {request.path}")
        return jsonify({"ok": False, "error": "Not Found", "msg": str(e)}), 404

    @app.errorhandler(405)
    def method_not_allowed(e):
        return jsonify({"ok": False, "error": "Method Not Allowed", "msg": str(e)}), 405

    @app.errorhandler(408)
    def request_timeout(e):
        logger.warning(f"[HTTP 408] Timeout: {request.path}")
        return jsonify({"ok": False, "error": "Request Timeout", "msg": "Cererea a durat prea mult"}), 408

    @app.errorhandler(429)
    def too_many_requests(e):
        return jsonify({"ok": False, "error": "Too Many Requests", "msg": str(e)}), 429

    @app.errorhandler(500)
    def internal_error(e):
        tb = traceback.format_exc()
        logger.error(f"[HTTP 500] {request.path}\n{tb}")
        return jsonify({
            "ok":    False,
            "error": "Internal Server Error",
            "msg":   str(e),
            "path":  request.path,
        }), 500

    @app.errorhandler(502)
    def bad_gateway(e):
        logger.error(f"[HTTP 502] Bad Gateway: {request.path}")
        return jsonify({"ok": False, "error": "Bad Gateway", "msg": str(e)}), 502

    @app.errorhandler(503)
    def service_unavailable(e):
        logger.error(f"[HTTP 503] Service Unavailable: {request.path}")
        return jsonify({"ok": False, "error": "Service Unavailable",
                        "msg": "Serverul este temporar indisponibil. Reincearca in 10s."}), 503

    @app.errorhandler(Exception)
    def handle_unexpected_exception(e):
        """Prinde orice exceptie necaptata — evita crash-ul serverului."""
        tb = traceback.format_exc()
        logger.error(f"[UNCAUGHT EXCEPTION] {request.method} {request.path}\n{tb}")
        return jsonify({
            "ok":    False,
            "error": "Unexpected Error",
            "msg":   str(e)[:200],
        }), 500

    logger.info("[Patch] Error handlers inregistrati ✅")


# ─────────────────────────────────────────────────────────────────────────────
#  2. AFTER-REQUEST: CORS + JSON Content-Type sigur
# ─────────────────────────────────────────────────────────────────────────────
def register_after_request(app):
    @app.after_request
    def _after(response):
        # Asigura CORS pe toate raspunsurile
        response.headers["Access-Control-Allow-Origin"]  = "*"
        response.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization, X-Admin-Token"
        response.headers["Access-Control-Allow-Methods"] = "GET, POST, PUT, DELETE, OPTIONS"
        # Previne caching-ul API-urilor
        if response.content_type == "application/json":
            response.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        return response

    @app.before_request
    def _options_preflight():
        """Raspunde la OPTIONS inainte ca Flask sa mai faca ceva."""
        from flask import request, make_response
        if request.method == "OPTIONS":
            r = make_response()
            r.headers["Access-Control-Allow-Origin"]  = "*"
            r.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization, X-Admin-Token"
            r.headers["Access-Control-Allow-Methods"] = "GET, POST, PUT, DELETE, OPTIONS"
            return r, 204


# ─────────────────────────────────────────────────────────────────────────────
#  3. GPU MEMORY MANAGEMENT
# ─────────────────────────────────────────────────────────────────────────────
def setup_gpu_memory():
    """
    Configurare GPU pentru a evita OOM si a accelera FAISS/sentence-transformers.
    Apelat o singura data la pornirea serverului.
    """
    try:
        import torch
        if not torch.cuda.is_available():
            logger.info("[GPU] CUDA indisponibil — folosesc CPU")
            return False

        gpu_name = torch.cuda.get_device_name(0)
        total_mb = torch.cuda.get_device_properties(0).total_memory // (1024 * 1024)
        logger.info(f"[GPU] Detectat: {gpu_name} ({total_mb} MB VRAM)")

        # Seteaza memoria maxima pentru PyTorch (configurabil din env).
        env_fraction = os.getenv("GPU_MEMORY_FRACTION", "").strip()
        if env_fraction:
            try:
                fraction = float(env_fraction)
                fraction = max(0.10, min(0.95, fraction))
                usable_mb = int(total_mb * fraction)
            except Exception:
                fraction = 0.0
                usable_mb = 0
        else:
            fraction = 0.0
            usable_mb = 0

        if fraction <= 0:
            reserved_mb = int(os.getenv("GPU_RESERVED_MB", "512"))
            usable_mb   = max(total_mb - reserved_mb, total_mb // 2)
            fraction    = usable_mb / total_mb

        torch.cuda.set_per_process_memory_fraction(fraction, 0)
        logger.info(f"[GPU] PyTorch memory fraction: {fraction:.2f} ({usable_mb} MB)")

        # Curata memoria la pornire
        torch.cuda.empty_cache()

        # Thread de monitorizare memorie GPU (la fiecare 60s)
        def _gpu_monitor():
            while True:
                try:
                    time.sleep(60)
                    allocated = torch.cuda.memory_allocated(0) // (1024 * 1024)
                    cached    = torch.cuda.memory_reserved(0)  // (1024 * 1024)
                    free      = total_mb - cached
                    if free < 200:
                        logger.warning(f"[GPU] Memorie scazuta! Free={free}MB — curatam cache...")
                        torch.cuda.empty_cache()
                except Exception:
                    pass

        threading.Thread(target=_gpu_monitor, daemon=True, name="GPUMonitor").start()
        logger.info("[GPU] Monitor memorie GPU pornit ✅")
        return True

    except ImportError:
        logger.info("[GPU] PyTorch neinstalat")
        return False
    except Exception as e:
        logger.warning(f"[GPU] setup_gpu_memory: {e}")
        return False


# ─────────────────────────────────────────────────────────────────────────────
#  4. ROUTE WATCHER — detecteaza route-uri lente
# ─────────────────────────────────────────────────────────────────────────────
_SLOW_THRESHOLD_SEC = 10.0
_route_timings: dict = {}
_route_lock = threading.Lock()


def register_route_watcher(app):
    """Inregistreaza timings per route pentru debugging."""
    from flask import request, g

    @app.before_request
    def _start_timer():
        g._start_time = time.time()

    @app.after_request
    def _record_timing(response):
        if hasattr(g, "_start_time"):
            elapsed = time.time() - g._start_time
            path    = request.path

            # Logheza request-uri lente
            if elapsed > _SLOW_THRESHOLD_SEC:
                logger.warning(f"[SLOW] {request.method} {path} → {elapsed:.1f}s")

            # Tine statistica per route
            with _route_lock:
                if path not in _route_timings:
                    _route_timings[path] = {"count": 0, "total": 0.0, "max": 0.0}
                _route_timings[path]["count"] += 1
                _route_timings[path]["total"] += elapsed
                _route_timings[path]["max"]    = max(_route_timings[path]["max"], elapsed)

        return response


# ─────────────────────────────────────────────────────────────────────────────
#  5. ROUTES SCREENER — /api/screener/*
# ─────────────────────────────────────────────────────────────────────────────
def register_screener_routes(app, require_admin=None, send_telegram=None):
    """
    Inregistreaza endpoint-urile auto-screener in aplicatia Flask existenta.

    Parametri:
        app           : Flask app instance din server.py
        require_admin : decoratorul require_admin din server.py (optional)
        send_telegram : functia send_telegram din server.py (optional)
    """
    from flask import request, jsonify

    # Import screener (trebuie sa fie in acelasi director)
    try:
        import screener as sc
        _SC_OK = True
    except ImportError:
        _SC_OK = False
        logger.error("[Screener Routes] screener.py nu a fost gasit!")

    # Initializeaza scanner global
    if _SC_OK:
        def _on_scan_found(results):
            """Trimite notificare Telegram cand scanarea gaseste tickere."""
            if send_telegram and results:
                msg = sc.format_scan_summary_tg(results)
                try:
                    from server import cfg as _cfg
                    _c = _cfg()
                    _tg_id = _c.get("notification_tg_id") or _c.get("telegram_chat_id","")
                    if _tg_id:
                        send_telegram(_tg_id, msg, parse_mode="HTML")
                except Exception as e:
                    logger.warning(f"[Screener] Telegram notify: {e}")

        _scanner = sc.get_auto_scanner(on_found=_on_scan_found)
    else:
        _scanner = None

    admin = require_admin if require_admin else lambda f: f

    # ── GET /api/screener/status ─────────────────────────────────────────────
    @app.route("/api/screener/status")
    @admin
    def screener_status():
        """Status scanner: running, ultima scanare, disponibilitate librarii."""
        if not _SC_OK:
            return jsonify({
                "ok": False,
                "error": "screener.py neinstalat",
                "install": "pip install tradingview-screener yfinance"
            })
        status = _scanner.get_status()
        status["ok"] = True
        return jsonify(status)

    # ── GET /api/screener/diagnostics ────────────────────────────────────────
    @app.route("/api/screener/diagnostics")
    @admin
    def screener_diagnostics():
        """Detalii debug pentru ultima rulare scanner (pipeline + motive filtrare)."""
        if not _SC_OK:
            return jsonify({"ok": False, "error": "screener.py neinstalat"}), 500
        try:
            diag = sc.get_last_diagnostics()
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500
        return jsonify({"ok": True, "diagnostics": diag})

    # ── POST /api/screener/scan ──────────────────────────────────────────────
    @app.route("/api/screener/scan", methods=["POST"])
    @admin
    def screener_scan_now():
        """
        Declanseaza scanare imediata.
        Body JSON optional: criteria overrides.
        Returneaza imediat {"ok": true, "msg": "Scanare pornita..."}.
        Rezultatele vin via /api/screener/results sau Telegram.
        """
        if not _SC_OK:
            return jsonify({"ok": False, "error": "screener.py neinstalat"}), 500

        body = {}
        try:
            body = request.get_json(silent=True) or {}
        except Exception:
            pass

        # Update criterii daca sunt specificate
        if body.get("criteria"):
            _scanner.update_criteria(body["criteria"])

        # Rulare asincron
        threading.Thread(
            target=_scanner.trigger_now,
            daemon=True,
            name="ScreenerManual",
        ).start()

        return jsonify({
            "ok":  True,
            "msg": "Scanare auto pornita. Rezultatele apar in /api/screener/results.",
            "tv_available":   sc._TV_OK,
            "yf_available":   sc._YF_OK,
            "active_sources": [n for n, s in sc.SCAN_SOURCES.items() if s["enabled"]],
        })

    # ── GET /api/screener/results ────────────────────────────────────────────
    @app.route("/api/screener/results")
    @admin
    def screener_results():
        """
        Returneaza rezultatele recente din DB.
        Query params:
          hours=24    → rezultate din ultimele N ore
          limit=100   → max N rezultate
          min_score=0 → filtru scor minim
        """
        if not _SC_OK:
            return jsonify({"ok": False, "results": [], "error": "screener.py neinstalat"})

        hours     = int(request.args.get("hours", 24))
        limit     = int(request.args.get("limit", 100))
        min_score = float(request.args.get("min_score", 0))

        results = sc.get_recent_results(hours=hours, limit=limit)

        if min_score > 0:
            results = [r for r in results if (r.get("ai_score") or 0) >= min_score]

        return jsonify({
            "ok":      True,
            "count":   len(results),
            "results": results,
            "scan_time": datetime.now().isoformat(),
        })

    # ── GET /api/screener/live ───────────────────────────────────────────────
    @app.route("/api/screener/live")
    @admin
    def screener_live():
        """Rezultatele din scanarea curenta (in memorie, nu DB)."""
        if not _SC_OK or not _scanner:
            return jsonify({"ok": False, "results": []})
        results = _scanner.get_results()
        return jsonify({
            "ok":      True,
            "count":   len(results),
            "results": results,
        })

    # ── GET /api/screener/sources ────────────────────────────────────────────
    @app.route("/api/screener/sources")
    @admin
    def screener_sources():
        """
        Returneaza statusul tuturor surselor de scanare disponibile.
        {
          "tradingview":   {"name":"...", "enabled":true,  "prio":1},
          "yf_predefined": {"name":"...", "enabled":true,  "prio":2},
          "finviz":        {"name":"...", "enabled":true,  "prio":3},
          "databento":     {"name":"...", "enabled":false, "prio":4},
          "alpaca":        {"name":"...", "enabled":false, "prio":5},
        }
        """
        if not _SC_OK:
            return jsonify({"ok": False, "error": "screener.py neinstalat"}), 500
        try:
            sources = sc.get_scan_sources_status()
            active  = [n for n, s in sources.items() if s["enabled"]]
            return jsonify({
                "ok":           True,
                "sources":      sources,
                "active":       active,
                "count_active": len(active),
                "install_hints": {
                    "databento":      "pip install databento  →  DATABENTO_KEY in config.json",
                    "alpaca":         "pip install alpaca-py  →  ALPACA_KEY + ALPACA_SECRET in config.json",
                    "tradingview_lib":"pip install tradingview-screener  →  (optional, creste viteza TV)",
                    "yfinance":       "pip install yfinance  →  (optional, imbogateste date)",
                },
            })
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500

    # ── POST /api/screener/start ─────────────────────────────────────────────
    @app.route("/api/screener/start", methods=["POST"])
    @admin
    def screener_start():
        """Porneste auto-scanner periodic."""
        if not _SC_OK:
            return jsonify({"ok": False, "error": "screener.py neinstalat"}), 500
        body = request.get_json(silent=True) or {}
        if body.get("criteria"):
            _scanner.update_criteria(body["criteria"])
        _scanner.start()
        return jsonify({"ok": True, "msg": "Auto-scanner pornit ✅"})

    # ── POST /api/screener/stop ──────────────────────────────────────────────
    @app.route("/api/screener/stop", methods=["POST"])
    @admin
    def screener_stop():
        """Opreste auto-scanner periodic."""
        if not _SC_OK:
            return jsonify({"ok": False}), 500
        _scanner.stop()
        return jsonify({"ok": True, "msg": "Auto-scanner oprit ✅"})

    # ── POST /api/screener/criteria ──────────────────────────────────────────
    @app.route("/api/screener/criteria", methods=["GET", "POST"])
    @admin
    def screener_criteria():
        """GET = citeste criteriile curente. POST = actualizeaza si persista criteriile."""
        if not _SC_OK:
            return jsonify({"ok": False}), 500
        if request.method == "GET":
            return jsonify({"ok": True, "criteria": _scanner.criteria,
                            "defaults": sc._CRITERIA_DEFAULT})
        body = request.get_json(silent=True) or {}
        _scanner.update_criteria(body)   # update_criteria deja persista pe disc
        return jsonify({"ok": True, "criteria": _scanner.criteria})

    # ── GET/POST /api/access/config ──────────────────────────────────────────
    @app.route("/api/access/config", methods=["GET", "POST"])
    @admin
    def access_config():
        """
        GET  → returneaza external_url si notification_tg_id din config.
        POST → salveaza external_url si/sau notification_tg_id.
        """
        try:
            import server as _srv
            c = _srv.cfg()
        except Exception as _e:
            return jsonify({"ok": False, "error": str(_e)}), 500

        if request.method == "GET":
            port     = c.get("port", 5000)
            ext_url  = str(c.get("external_url", "")).strip().rstrip("/")
            tg_id    = str(c.get("notification_tg_id", "")).strip()
            local_url = f"http://localhost:{port}/mobile"
            mobile_url = f"{ext_url}/mobile" if ext_url else local_url
            return jsonify({
                "ok": True,
                "external_url":       ext_url,
                "notification_tg_id": tg_id,
                "mobile_url":         mobile_url,
                "local_url":          local_url,
                "port":               port,
            })

        # POST — salveaza
        body = request.get_json(silent=True) or {}
        changed = False
        for field in ("external_url", "notification_tg_id"):
            if field in body:
                c[field] = str(body[field]).strip()
                changed = True
        if changed:
            try:
                _srv.save_cfg(c)
            except Exception as _e:
                return jsonify({"ok": False, "error": str(_e)}), 500

        # Daca URL-ul s-a schimbat si avem TG id, trimite notificare
        if changed and c.get("notification_tg_id") and c.get("telegram_bot_token") and send_telegram:
            try:
                from datetime import datetime as _dt
                ext_url  = str(c.get("external_url", "")).strip().rstrip("/")
                mobile_url = f"{ext_url}/mobile" if ext_url else f"http://localhost:{c.get('port',5000)}/mobile"
                _msg = (
                    f"🔗 <b>URL Acces Actualizat</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"📱 <b>Mobil:</b>\n<code>{mobile_url}</code>\n"
                )
                if ext_url:
                    _msg += f"🌐 <b>Web:</b>\n<code>{ext_url}</code>\n"
                _msg += f"⏰ {_dt.now().strftime('%d.%m.%Y %H:%M:%S')}"
                send_telegram(c["notification_tg_id"], _msg)
            except Exception as _te:
                logger.warning(f"[Access] TG notify update: {_te}")

        return jsonify({"ok": True, "external_url": c.get("external_url", ""),
                        "notification_tg_id": c.get("notification_tg_id", "")})

    # ── POST /api/access/send_link ───────────────────────────────────────────
    @app.route("/api/access/send_link", methods=["POST"])
    @admin
    def access_send_link():
        """Trimite manual link-ul de acces mobil pe Telegram."""
        if not send_telegram:
            return jsonify({"ok": False, "error": "send_telegram nedisponibil"}), 500
        try:
            import server as _srv
            from datetime import datetime as _dt
            c = _srv.cfg()
            tg_id   = str(c.get("notification_tg_id", "")).strip()
            ext_url = str(c.get("external_url", "")).strip().rstrip("/")
            if not tg_id:
                return jsonify({"ok": False, "error": "notification_tg_id negasit in config"}), 400
            if not c.get("telegram_bot_token"):
                return jsonify({"ok": False, "error": "telegram_bot_token neconfigurat"}), 400
            port       = c.get("port", 5000)
            local_url  = f"http://localhost:{port}/mobile"
            mobile_url = f"{ext_url}/mobile" if ext_url else local_url
            msg = (
                f"📱 <b>Link Acces Mobil</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━\n"
                f"<code>{mobile_url}</code>\n"
            )
            if ext_url:
                msg += f"🌐 <b>Interfata Web:</b>\n<code>{ext_url}</code>\n"
            msg += f"⏰ {_dt.now().strftime('%d.%m.%Y %H:%M:%S')}"
            ok, err = send_telegram(tg_id, msg)
            if ok:
                return jsonify({"ok": True, "msg": f"Trimis pe {tg_id}"})
            else:
                return jsonify({"ok": False, "error": err}), 500
        except Exception as _e:
            return jsonify({"ok": False, "error": str(_e)}), 500

    # ── POST /api/screener/add_to_watchlist ──────────────────────────────────
    @app.route("/api/screener/add_to_watchlist", methods=["POST"])
    @admin
    def screener_add_to_wl():
        """
        Adauga un ticker din screener direct in watchlist.
        Body: {"ticker": "AAPL", "type": "SHORT", "telegram_id": "123"}
        """
        if not _SC_OK:
            return jsonify({"ok": False}), 500
        body   = request.get_json(silent=True) or {}
        ticker = str(body.get("ticker", "")).upper().strip()
        if not ticker:
            return jsonify({"ok": False, "msg": "Ticker lipsa"}), 400

        # Marcheaza in DB screener
        try:
            import sqlite3
            with sqlite3.connect(sc.SCREENER_DB) as conn:
                conn.execute(
                    "UPDATE scan_results SET added_to_wl=1 WHERE ticker=?",
                    (ticker,)
                )
        except Exception:
            pass

        # Raspunde cu date pentru frontend (watchlist add se face din JS)
        results = sc.get_recent_results(hours=48)
        match   = next((r for r in results if r["ticker"] == ticker), {})

        return jsonify({
            "ok":     True,
            "ticker": ticker,
            "type":   body.get("type", "SHORT"),
            "notes":  f"AutoScan: +{match.get('premarket_gain', 0):.1f}%pm | "
                      f"Score={match.get('ai_score', 0):.0f} | "
                      f"{match.get('pattern_name', '')}",
            "entry":  match.get("price"),
            "scan_data": match,
        })

    # ── GET /api/screener/timings ────────────────────────────────────────────
    @app.route("/api/screener/timings")
    @admin
    def screener_timings():
        """Statistici de timing per route (debugging performanta)."""
        with _route_lock:
            data = {
                path: {
                    "count": t["count"],
                    "avg_ms": round(t["total"] / max(t["count"], 1) * 1000, 1),
                    "max_ms": round(t["max"] * 1000, 1),
                }
                for path, t in sorted(
                    _route_timings.items(),
                    key=lambda x: x[1]["max"],
                    reverse=True,
                )
                if t["count"] > 0
            }
        return jsonify({"ok": True, "timings": data})

    logger.info("[Patch] Screener routes inregistrate ✅")
    return _scanner


# ─────────────────────────────────────────────────────────────────────────────
#  APPLY PATCH — entry point principal
# ─────────────────────────────────────────────────────────────────────────────
def register_alpaca_bridge(app, require_admin=None, send_telegram=None):
    """
    Înregistrează rutele /alpaca/* din alpaca_routes.py pe instanța Flask.
    Apelat automat din apply_patch().
    """
    try:
        from alpaca_routes import register_alpaca_routes
        register_alpaca_routes(app, require_admin=require_admin, send_telegram=send_telegram)
        logger.info("[Patch] ✅ Alpaca Routes înregistrate (/alpaca/connect, /alpaca/order, /alpaca/quote, ...)")
    except ImportError as e:
        logger.warning(f"[Patch] alpaca_routes.py lipsește sau eroare import: {e} — rutele /alpaca/* nu sunt active")
    except Exception as e:
        logger.error(f"[Patch] Eroare înregistrare Alpaca routes: {e}", exc_info=True)


# Alias pentru compatibilitate cu codul care apelează register_tz_bridge (backward compat)
register_tz_bridge = register_alpaca_bridge


def apply_patch(app, require_admin=None, send_telegram=None):
    """
    Aplica toate patch-urile pe instanta Flask existenta.

    Apeleaza din server.py astfel:
        from server_patch import apply_patch
        apply_patch(app, require_admin=require_admin, send_telegram=send_telegram)

    Returneaza instanta AutoScanner (sau None daca screener.py lipseste).

    v14 → v16 adăugat:
        - register_alpaca_bridge(): rute /alpaca/* pentru Alpaca executor
    """
    logger.info("[Patch] Aplicare patch-uri server v16...")

    setup_gpu_memory()
    register_error_handlers(app)
    register_after_request(app)
    register_route_watcher(app)
    scanner = register_screener_routes(app, require_admin=require_admin,
                                       send_telegram=send_telegram)

    # ── NOU v16: Rute Alpaca (/alpaca/*) ─────────────────────────────────────
    register_alpaca_bridge(app, require_admin=require_admin, send_telegram=send_telegram)

    # ── NOU v17: Patternuri Custom + Pipeline Automat ─────────────────────────
    try:
        from screener_custom import (
            register_custom_routes,
            attach_pipeline,
            run_startup_scan,
        )
        # 1. Inregistreaza rutele API (/api/screener/custom_patterns, /api/screener/pipeline_config etc.)
        register_custom_routes(app, require_admin=require_admin,
                               send_telegram=send_telegram)
        # 2. Ataseaza pipeline-ul la AutoScanner (scan → watchlist → trailing → alpaca)
        attach_pipeline(scanner, send_telegram=send_telegram, app=app)
        # 3. Ruleaza scan la startup in background (detecteaza actiunile cu profit inainte de incepere)
        run_startup_scan(send_telegram=send_telegram, app=app)
        logger.info("[Patch] ✅ screener_custom: patternuri + pipeline + startup scan active")
    except ImportError:
        logger.warning("[Patch] screener_custom.py negasit — skip patternuri custom")
    except Exception as _ce:
        logger.error(f"[Patch] screener_custom eroare: {_ce}")

    logger.info("[Patch] Toate patch-urile aplicate ✅ (v17: +Custom Patterns + Pipeline)")
    return scanner


# ─────────────────────────────────────────────────────────────────────────────
#  WAITRESS RUNNER — server WSGI de productie
# ─────────────────────────────────────────────────────────────────────────────
def run_with_waitress(app, host: str = "0.0.0.0", port: int = 5000,
                      threads: int = 8):
    """
    Porneste serverul cu Waitress (server WSGI de productie).
    Mai stabil decat Flask dev server — nu cade la erori de thread.

    Instalare:
        pip install waitress

    Waitress avantaje:
      - Multi-threaded (nu blocheaza la request lung)
      - Nu necesita Nginx/proxy in fata
      - Functioneaza pe Windows fara probleme
      - Nu crasheaza la exceptii uncaught
    """
    try:
        from waitress import serve
        logger.info(f"[Waitress] Pornire server pe {host}:{port} cu {threads} threads...")
        print(f"\n{'='*60}")
        print(f"  ✅ Waitress WSGI Server — port {port}")
        print(f"  Threads: {threads} | Host: {host}")
        print(f"  URL: http://localhost:{port}")
        print(f"{'='*60}\n")
        serve(
            app,
            host=host,
            port=port,
            threads=threads,
            connection_limit=1000,
            cleanup_interval=30,
            channel_timeout=120,
            recv_bytes=8192,
            send_bytes=18000,
            url_scheme="http",
            ident="TradingBot/14",
        )
    except ImportError:
        logger.warning("[Waitress] neinstalat — pip install waitress — folosesc Flask dev server")
        app.run(host=host, port=port, debug=False, threaded=True, use_reloader=False)
    except Exception as e:
        logger.error(f"[Waitress] Eroare: {e} — fallback Flask")
        app.run(host=host, port=port, debug=False, threaded=True, use_reloader=False)


def run_with_gunicorn(app, host: str = "0.0.0.0", port: int = 5000,
                      workers: int = 2, threads: int = 4):
    """
    Alternativa Gunicorn (Linux only).
    Instaleaza cu: pip install gunicorn
    """
    try:
        import gunicorn.app.base

        class StandaloneApp(gunicorn.app.base.BaseApplication):
            def __init__(self, application, options=None):
                self.options     = options or {}
                self.application = application
                super().__init__()

            def load_config(self):
                for k, v in self.options.items():
                    if k in self.cfg.settings and v is not None:
                        self.cfg.set(k.lower(), v)

            def load(self):
                return self.application

        options = {
            "bind":                f"{host}:{port}",
            "workers":             workers,
            "threads":             threads,
            "worker_class":        "gthread",
            "timeout":             120,
            "keepalive":           5,
            "max_requests":        1000,
            "max_requests_jitter": 100,
            "preload_app":         True,
            "accesslog":           "-",
            "errorlog":            "-",
            "loglevel":            "info",
        }

        logger.info(f"[Gunicorn] Pornire {workers}w x {threads}t pe {host}:{port}")
        StandaloneApp(app, options).run()

    except ImportError:
        logger.warning("[Gunicorn] neinstalat — folosesc Waitress")
        run_with_waitress(app, host, port)


# ─────────────────────────────────────────────────────────────────────────────
#  STANDALONE — porneste server.py cu patch-uri
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    # Importa server.py si aplica toate patch-urile
    sys.path.insert(0, BASE_DIR)

    print("[Server Patch] Import server.py...")
    try:
        import server as srv
        flask_app = srv.app

        # Incearca sa preia require_admin si send_telegram din server
        req_admin = getattr(srv, "require_admin", None)
        snd_tg    = getattr(srv, "send_telegram", None)

        # Aplica patch-uri
        scanner = apply_patch(flask_app, require_admin=req_admin,
                              send_telegram=snd_tg)

        # Porneste workers din server.py
        c    = srv.cfg()
        port = c.get("port", 5000)

        if bool(srv.get_active_providers()):
            srv.start_monitor()
            srv.start_research()
            srv.start_premarket()

        if bool(c.get("telegram_bot_token")):
            srv.start_telegram_polling()

        # Porneste auto-scanner
        if scanner:
            scanner.start()

        # Ruleaza cu Waitress (stabil, multi-threaded)
        run_with_waitress(flask_app, port=port, threads=8)

    except Exception as e:
        print(f"[Server Patch] Eroare fatala: {e}")
        traceback.print_exc()
        sys.exit(1)
