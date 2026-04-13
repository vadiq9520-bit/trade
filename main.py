#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
UNIFIED TRADING SYSTEM v12.0.0 — Launcher Principal
"""

import threading, sys, os, time, signal, logging, atexit, gc

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

for _d in ("data", "imports", "backups", "static"):
    os.makedirs(os.path.join(BASE_DIR, _d), exist_ok=True)

_log_file = os.path.join(BASE_DIR, "unified_bot.log")
from logging.handlers import RotatingFileHandler as _RotatingFileHandler
logging.basicConfig(
    format="%(asctime)s [%(name)-14s] %(levelname)s: %(message)s",
    level=logging.INFO,
    handlers=[
        logging.StreamHandler(sys.stdout),
        _RotatingFileHandler(
            _log_file,
            maxBytes=5 * 1024 * 1024,  # 5 MB per fișier
            backupCount=5,              # păstrează ultimele 5 fișiere
            encoding="utf-8",
        ),
    ],
)
logger = logging.getLogger("MAIN")

EXPORT_FILE = os.path.join(BASE_DIR, "imports", "watchlist.json")
LOCK_FILE   = os.path.join(BASE_DIR, ".unified.lock")
SERVER_PORT = int(os.getenv("SERVER_PORT", "5000"))

_stop_event   = threading.Event()
_server_ready = threading.Event()


def _check_single_instance():
    if os.path.exists(LOCK_FILE):
        try:
            with open(LOCK_FILE) as f:
                old_pid = int(f.read().strip())
            try:
                import psutil
                if psutil.pid_exists(old_pid):
                    print(f"\n EROARE: Sistemul ruleaza deja (PID {old_pid})!")
                    print(f"   Sterge {LOCK_FILE} daca nu mai ruleaza.\n")
                    sys.exit(1)
            except ImportError:
                pass
        except (ValueError, IOError):
            pass
    with open(LOCK_FILE, "w") as f:
        f.write(str(os.getpid()))
    atexit.register(lambda: os.path.exists(LOCK_FILE) and os.remove(LOCK_FILE))


def _start_monitor_server():
    try:
        logger.info("Pornire Monitor Server...")
        import server as srv
        orig = srv.app.run
        def _patched(*a, **kw):
            _server_ready.set()
            orig(*a, **kw)
        srv.app.run = _patched
        srv.run_server(port=SERVER_PORT)  # threaded=True dar limitat
    except Exception as e:
        logger.error(f"Monitor Server crash: {e}", exc_info=True)
        _server_ready.set()


def _start_gc_thread():
    """Ruleaza garbage collection fortat la fiecare 5 minute."""
    def _gc_loop():
        while not _stop_event.is_set():
            gc.collect()
            _stop_event.wait(300)
    threading.Thread(target=_gc_loop, daemon=True, name="GCThread").start()


def _start_performance_checker():
    """
    Verifica preturile dupa 1h, 4h si 24h pentru fiecare alerta inregistrata.
    Nu marcheaza alertele ca 'checked' pana dupa verificarea de 24h,
    astfel incat toate cele 3 intervale sunt colectate corect.
    """
    try:
        import bridge as br
        import yfinance as yf
    except ImportError:
        logger.warning("[PerfChecker] bridge sau yfinance lipsa")
        return
    logger.info("Performance Checker pornit")
    while not _stop_event.is_set():
        try:
            now_ts = time.time()
            # Preluam alerte mai vechi de 1h care nu au fost inca complet verificate
            for alert in br.performance_tracker.get_unchecked_alerts(min_age_hours=1.0):
                alert_id    = alert["id"]
                ticker      = alert["ticker"]
                alert_price = alert["alert_price"]
                alert_type  = alert["alert_type"]
                age_h       = (now_ts - alert["alert_ts"]) / 3600

                try:
                    price = float(getattr(yf.Ticker(ticker).fast_info, "last_price", 0) or 0)
                    if price <= 0:
                        time.sleep(0.5)
                        continue

                    # Colecteaza datele pentru intervalul corespunzator varstei alertei
                    # Nu marcheaza checked=1 pana la verificarea de 24h
                    if 1.0 <= age_h < 2.0 and not alert.get("price_1h"):
                        br.performance_tracker.update_price_followup(
                            alert_id, 1, price, alert_price, alert_type,
                            mark_checked=False)
                        logger.debug(f"[PerfChecker] {ticker} 1h: ${price:.2f}")
                    elif 4.0 <= age_h < 5.0 and not alert.get("price_4h"):
                        br.performance_tracker.update_price_followup(
                            alert_id, 4, price, alert_price, alert_type,
                            mark_checked=False)
                        logger.debug(f"[PerfChecker] {ticker} 4h: ${price:.2f}")
                    elif age_h >= 24.0 and not alert.get("price_24h"):
                        # Ultima verificare — acum marcheaza checked=1
                        br.performance_tracker.update_price_followup(
                            alert_id, 24, price, alert_price, alert_type,
                            mark_checked=True)
                        logger.debug(f"[PerfChecker] {ticker} 24h: ${price:.2f} — COMPLET")

                except Exception as e:
                    logger.debug(f"[PerfChecker] {ticker} eroare pret: {e}")
                time.sleep(0.5)
        except Exception as e:
            logger.error(f"[PerfChecker] {e}")
        _stop_event.wait(1800)


def _signal_handler(sig, frame):
    logger.info(f"Semnal {sig} — shutdown...")
    _stop_event.set()
    sys.exit(0)

signal.signal(signal.SIGINT,  _signal_handler)
signal.signal(signal.SIGTERM, _signal_handler)


def main():
    print("\n" + "=" * 62)
    print("  UNIFIED TRADING SYSTEM v12.0.0".center(62))
    print("  Scanner + Monitor + Self-Learning AI".center(62))
    print("=" * 62)
    print(f"  Folder:    {BASE_DIR}")
    print(f"  Watchlist: {EXPORT_FILE}")
    print(f"  Server:    http://localhost:{SERVER_PORT}")
    print(f"  Log:       {_log_file}")
    print("=" * 62 + "\n")

    _check_single_instance()

    threading.Thread(target=_start_monitor_server, name="MonitorServer", daemon=True).start()
    if _server_ready.wait(timeout=15):
        logger.info(f"Monitor Server activ pe http://localhost:{SERVER_PORT}")
    else:
        logger.warning("Monitor Server nu a raspuns in 15s")

    # ── Trade Learner — auto-învățare din fiecare trade ───────────────────────
    try:
        from trade_learner import get_learner as _get_learner
        _get_learner()   # inițializează singleton + pornește thread analiză
        logger.info("[Main] TradeLearner pornit (analiză la fiecare 60 min).")
    except Exception as _tle:
        logger.warning(f"[Main] TradeLearner nu a pornit: {_tle}")

    # ── Self-Developer — auto-învățare în orele de piață închisă ─────────────
    try:
        from self_developer import get_developer as _get_selfdev
        _get_selfdev()   # pornește singleton + thread auto-developer
        logger.info("[Main] SelfDeveloper pornit (rulează în orele de piață închisă).")
    except Exception as _sde:
        logger.warning(f"[Main] SelfDeveloper nu a pornit: {_sde}")

    # ── Hybrid Trading Bot — antrenare modele în background ──────────────────
    try:
        from hybrid_trader import get_hybrid_bot as _get_hybrid_bot
        _hbot = _get_hybrid_bot()
        _hbot.startup_train(["AAPL", "NVDA", "AMD", "TSLA", "META"])
        logger.info("[Main] HybridBot pornit — antrenare modele în background.")
    except Exception as _hbe:
        logger.warning(f"[Main] HybridBot nu a pornit: {_hbe}")

    # ── Hybrid Auto Scanner — scanare automată tickers SHORT/LONG ────────────
    try:
        from hybrid_auto_scanner import get_auto_scanner as _get_auto_scanner
        _auto_sc = _get_auto_scanner()
        _auto_sc.start()   # porneste numai daca "enabled": true in hybrid_auto_scan.json
        logger.info("[Main] HybridAutoScanner initializat (pornit daca enabled=true in config).")
    except Exception as _ase:
        logger.warning(f"[Main] HybridAutoScanner nu a pornit: {_ase}")

    # ── Cloudflare Tunnel (optional) ─────────────────────────────────────────
    # Porneste automat daca cloudflared.exe e in PATH sau langa main.py.
    # URL-ul detectat e salvat in config si trimis pe Telegram automat.
    try:
        from cloudflare_tunnel import start_tunnel as _start_cf_tunnel
        _start_cf_tunnel(port=SERVER_PORT, restart_on_exit=True)
        logger.info("[Main] Cloudflare tunnel thread pornit.")
    except Exception as _cfe:
        logger.debug(f"[Main] cloudflare_tunnel skip: {_cfe}")

    threading.Thread(target=_start_performance_checker, name="PerfChecker", daemon=True).start()

    try:
        logger.info("Pornire Telegram Bot...")
        import trading as trd
        trd.run_bot(export_path=EXPORT_FILE)
    except KeyboardInterrupt:
        pass
    except Exception as e:
        logger.error(f"Telegram Bot crash: {e}", exc_info=True)
    finally:
        _stop_event.set()
        logger.info("Sistem oprit.")


def _run_with_pause():
    """Wrapper: afiseaza eroarea completa si asteapta Enter inainte de a se inchide."""
    import traceback
    try:
        main()
    except SystemExit:
        raise
    except Exception:
        print("\n" + "=" * 60)
        print("EROARE FATALA — detalii:")
        print("=" * 60)
        traceback.print_exc()
        print("=" * 60)
        print("\nApasa Enter pentru a inchide...")
        try:
            input()
        except Exception:
            pass
        sys.exit(1)


if __name__ == "__main__":
    _run_with_pause()
