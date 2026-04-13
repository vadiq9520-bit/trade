#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
CLOUDFLARE_TUNNEL.PY — Auto-tunnel cu notificare Telegram
==========================================================
Porneste `cloudflared tunnel --url http://localhost:PORT` ca subprocess,
citeste output-ul in timp real, detecteaza URL-ul public si:
  1. Il salveaza in config (external_url)
  2. Trimite link-ul mobil pe Telegram (notification_tg_id)

Folosire din main.py:
    from cloudflare_tunnel import start_tunnel
    start_tunnel(port=5000)   # non-blocking, ruleaza in thread

Cerinte:
    cloudflared instalat si in PATH (sau cale completa in config/env)
    pip install requests  (deja instalat)

Instalare cloudflared Windows:
    https://github.com/cloudflare/cloudflared/releases/latest
    → cloudflared-windows-amd64.exe  → redenumeste in cloudflared.exe → pune in PATH

Instalare cloudflared Linux:
    wget https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64
    chmod +x cloudflared-linux-amd64 && sudo mv cloudflared-linux-amd64 /usr/local/bin/cloudflared
"""

import os
import re
import sys
import time
import shutil
import logging
import threading
import subprocess
from datetime import datetime

logger = logging.getLogger("cloudflare_tunnel")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Regex URL Cloudflare Quick Tunnel
_URL_RE = re.compile(r"https://[a-z0-9\-]+\.trycloudflare\.com", re.IGNORECASE)

# Starea globala
_tunnel_url   = None   # URL detectat
_tunnel_proc  = None   # subprocess handle
_tunnel_lock  = threading.Lock()

def get_tunnel_url() -> str:
    """Returneaza URL-ul curent al tunnel-ului (sau '' daca nu e activ)."""
    with _tunnel_lock:
        return _tunnel_url or ""


def _find_cloudflared() -> str:
    """
    Cauta executabilul cloudflared in ordine:
      1. Variabila de env CLOUDFLARED_PATH
      2. shutil.which (PATH sistem)
      3. Folderul curent al proiectului
    Returneaza calea sau '' daca nu e gasit.
    """
    # 1. Env var explicit
    env_path = os.getenv("CLOUDFLARED_PATH", "").strip()
    if env_path and os.path.isfile(env_path):
        return env_path

    # 2. PATH sistem
    found = shutil.which("cloudflared")
    if found:
        return found

    # 3. Folderul proiectului (Windows: cloudflared.exe)
    for name in ("cloudflared.exe", "cloudflared"):
        local = os.path.join(BASE_DIR, name)
        if os.path.isfile(local):
            return local

    return ""


def _notify_telegram(url: str, port: int):
    """Trimite URL-ul pe Telegram folosind config-ul din server.py."""
    try:
        import server as _srv
        c      = _srv.cfg()
        tg_id  = str(c.get("notification_tg_id", "")).strip()
        token  = str(c.get("telegram_bot_token", "")).strip()
        if not tg_id or not token:
            logger.info("[Tunnel] notification_tg_id sau token Telegram neconfigurat — skip notify")
            return
        mobile_url = f"{url}/mobile"
        web_url    = url
        msg = (
            f"🌐 <b>Cloudflare Tunnel Activ</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📱 <b>Acces Mobil:</b>\n"
            f"<code>{mobile_url}</code>\n\n"
            f"🖥 <b>Interfata Web:</b>\n"
            f"<code>{web_url}</code>\n\n"
            f"⏰ {datetime.now().strftime('%d.%m.%Y %H:%M:%S')}"
        )
        ok, err = _srv.send_telegram(tg_id, msg)
        if ok:
            logger.info(f"[Tunnel] ✅ Link trimis pe Telegram → {tg_id}")
        else:
            logger.warning(f"[Tunnel] Telegram error: {err}")
    except Exception as e:
        logger.warning(f"[Tunnel] _notify_telegram: {e}")


def _save_url_to_config(url: str):
    """Salveaza URL-ul in config (external_url) si il trimite pe Telegram."""
    try:
        import server as _srv
        c = _srv.cfg()
        c["external_url"] = url
        _srv.save_cfg(c)
        logger.info(f"[Tunnel] external_url salvat: {url}")
    except Exception as e:
        logger.warning(f"[Tunnel] _save_url_to_config: {e}")


def _read_output(proc: subprocess.Popen, port: int):
    """
    Citeste stdout+stderr al procesului cloudflared linie cu linie.
    Detecteaza URL-ul si triggereaza notificarea.
    """
    global _tunnel_url

    url_found = False

    def _scan_line(line: str):
        nonlocal url_found
        if url_found:
            return
        m = _URL_RE.search(line)
        if m:
            url = m.group(0).rstrip("/")
            url_found = True
            with _tunnel_lock:
                _tunnel_url = url
            logger.info(f"[Tunnel] 🔗 URL detectat: {url}")
            # Salveaza si notifica intr-un thread separat (nu blocheaza reader-ul)
            threading.Thread(
                target=lambda: [_save_url_to_config(url), _notify_telegram(url, port)],
                daemon=True,
                name="TunnelNotify"
            ).start()

    # Citeste ambele streams simultan via threads
    def _read_stream(stream):
        try:
            for raw in stream:
                line = raw.decode("utf-8", errors="replace").rstrip()
                if line:
                    logger.debug(f"[cloudflared] {line}")
                    _scan_line(line)
        except Exception:
            pass

    t1 = threading.Thread(target=_read_stream, args=(proc.stdout,), daemon=True)
    t2 = threading.Thread(target=_read_stream, args=(proc.stderr,), daemon=True)
    t1.start(); t2.start()
    t1.join(); t2.join()

    # Daca procesul s-a incheiat
    rc = proc.wait()
    if rc != 0:
        logger.warning(f"[Tunnel] cloudflared s-a incheiat cu cod {rc}")
    with _tunnel_lock:
        _tunnel_url = None


def start_tunnel(port: int = 5000, restart_on_exit: bool = True):
    """
    Porneste tunnel-ul Cloudflare intr-un thread daemon.
    Non-blocking — returneaza imediat.

    Args:
        port: portul local pe care ruleaza serverul Flask
        restart_on_exit: daca True, reporneste automat la cadere
    """
    global _tunnel_proc

    cf = _find_cloudflared()
    if not cf:
        logger.warning(
            "[Tunnel] cloudflared nu a fost gasit in PATH sau folderul proiectului.\n"
            "         Descarca de la: https://github.com/cloudflare/cloudflared/releases\n"
            "         Pune cloudflared.exe langa main.py sau adauga in PATH."
        )
        return

    logger.info(f"[Tunnel] cloudflared gasit: {cf}")

    def _runner():
        global _tunnel_proc
        consecutive_fails = 0

        while True:
            try:
                logger.info(f"[Tunnel] Pornire: {cf} tunnel --url http://localhost:{port}")
                proc = subprocess.Popen(
                    [cf, "tunnel", "--url", f"http://localhost:{port}"],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    cwd=BASE_DIR,
                )
                with _tunnel_lock:
                    _tunnel_proc = proc

                _read_output(proc, port)   # blocheaza pana la inchiderea procesului
                consecutive_fails += 1

            except FileNotFoundError:
                logger.error(f"[Tunnel] Executabil negasit: {cf}")
                break
            except Exception as e:
                logger.error(f"[Tunnel] Eroare pornire: {e}")
                consecutive_fails += 1

            if not restart_on_exit:
                break

            # Backoff exponential: 5s, 10s, 20s, max 60s
            wait = min(5 * (2 ** min(consecutive_fails - 1, 3)), 60)
            logger.info(f"[Tunnel] Repornire in {wait}s... (tentativa {consecutive_fails})")
            time.sleep(wait)

    threading.Thread(target=_runner, daemon=True, name="CloudflareTunnel").start()
    logger.info("[Tunnel] Thread CloudflareTunnel pornit.")


def stop_tunnel():
    """Opreste procesul cloudflared daca ruleaza."""
    global _tunnel_proc
    with _tunnel_lock:
        proc = _tunnel_proc
    if proc:
        try:
            proc.terminate()
            proc.wait(timeout=5)
            logger.info("[Tunnel] cloudflared oprit.")
        except Exception as e:
            logger.warning(f"[Tunnel] stop_tunnel: {e}")


# ─────────────────────────────────────────────────────────────────────────────
#  TEST standalone
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG,
                        format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
    print("Test cloudflare_tunnel.py — pornesc tunnel pe port 5000...")
    start_tunnel(port=5000, restart_on_exit=False)
    try:
        # Asteapta URL-ul maxim 60s
        for i in range(60):
            time.sleep(1)
            url = get_tunnel_url()
            if url:
                print(f"\n✅ URL detectat: {url}")
                print(f"   Mobile: {url}/mobile")
                break
        else:
            print("\n⚠️  URL nedetectat in 60s")
    except KeyboardInterrupt:
        stop_tunnel()
