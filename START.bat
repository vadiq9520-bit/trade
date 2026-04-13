@echo off
title AI Trading Bot v16 — START
color 0A
cls

echo ============================================================
echo   AI TRADING BOT v16 — Unified Launcher
echo   TradeZero + Trailing Stop + Multi-AI + Screener
echo ============================================================
echo.

:: ── Verifica Python ──────────────────────────────────────────
python --version >nul 2>&1
if errorlevel 1 (
    echo [EROARE] Python nu este instalat sau nu este in PATH.
    echo   Descarca de la: https://www.python.org/downloads/
    echo   Bifeaza "Add Python to PATH" la instalare!
    pause
    exit /b 1
)
echo [OK] Python detectat.

:: ── Creeaza directoarele necesare ────────────────────────────
if not exist "data" mkdir data
if not exist "static" mkdir static
if not exist "imports" mkdir imports
if not exist "backups" mkdir backups
echo [OK] Directoare verificate.

:: ── Cloudflare Tunnel ─────────────────────────────────────────
:: Daca cloudflared.exe este langa main.py sau in PATH,
:: tunnel-ul porneste automat si URL-ul e trimis pe Telegram.
::
:: Instalare cloudflared:
::   https://github.com/cloudflare/cloudflared/releases/latest
::   → descarca cloudflared-windows-amd64.exe
::   → redenumeste in "cloudflared.exe"
::   → pune in acelasi folder cu main.py  SAU  adauga in PATH
::
:: Dupa pornire, URL-ul (ex: https://abc-xyz.trycloudflare.com)
:: apare automat in log si se trimite pe Telegram daca ai setat
:: "Telegram Chat ID (notificari sistem)" in tab-ul Auto-Scanner.
::
if exist "cloudflared.exe" (
    echo [OK] cloudflared.exe detectat — tunnel va porni automat.
) else (
    where cloudflared >nul 2>&1
    if errorlevel 1 (
        echo [INFO] cloudflared.exe negasit — acces extern dezactivat.
        echo        Pune cloudflared.exe langa main.py pentru tunnel automat.
    ) else (
        echo [OK] cloudflared detectat in PATH — tunnel va porni automat.
    )
)
echo.

:: ── Instaleaza dependentele ───────────────────────────────────
echo [INFO] Verificare/instalare dependente Python...
echo        (Prima rulare poate dura 2-3 minute)
echo.
pip install -q -r requirements.txt
if errorlevel 1 (
    echo [WARN] Unele dependente nu s-au instalat. Continuam...
)
echo [OK] Dependente verificate.

:: ── Profil performanta (CPU/GPU/RAM + trailing) ──────────────────
set "TZ_TRAILING_ENABLED=true"
set "TZ_TRAILING_PCT=10"
set "TZ_TRAILING_STEP_PCT=0.25"
set "SCAN_IO_WORKERS=3"
set "SCAN_CPU_WORKERS=3"
set "SCAN_TICKER_TIMEOUT=8"
set "SCAN_BATCH_REPORT=30"
set "GPU_MEMORY_FRACTION=0.85"

:: ── Porneste sistemul ────────────────────────────────────────
echo.
echo ============================================================
echo   Pornire server pe http://localhost:5000
echo.
echo   Pagini disponibile:
echo     http://localhost:5000/           - Command Center v16
echo     http://localhost:5000/trailing   - AI Trailing Stop
echo     http://localhost:5000/mobile     - Mobile PWA
echo.
echo   Cloudflare URL: vezi log-ul sau Telegram dupa pornire
echo ============================================================
echo.

python main.py

echo.
echo [INFO] Server oprit.
pause
