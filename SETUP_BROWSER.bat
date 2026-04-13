@echo off
chcp 65001 >nul
:: ═══════════════════════════════════════════════════════════════
::  SETUP_BROWSER.bat — Instalare Playwright pentru TradeZero Web
:: ═══════════════════════════════════════════════════════════════
echo.
echo  ╔══════════════════════════════════════════════════╗
echo  ║   TradeZero Browser Automation — Setup          ║
echo  ╚══════════════════════════════════════════════════╝
echo.

echo [1/3] Instalare playwright Python package...
pip install playwright
if %errorlevel% neq 0 (
    echo EROARE la instalare playwright. Verifica pip.
    pause
    exit /b 1
)
echo OK - playwright instalat

echo.
echo [2/3] Descarcare browser Chromium (headless)...
echo     Se foloseste: python -m playwright install chromium
python -m playwright install chromium
if %errorlevel% neq 0 (
    echo.
    echo EROARE la descarcare Chromium.
    echo Incearca manual: python -m playwright install chromium
    echo Sau: py -m playwright install chromium
    pause
    exit /b 1
)
echo OK - Chromium instalat

echo.
echo [3/3] Creare director sesiune browser...
if not exist "data\tz_browser_session" mkdir "data\tz_browser_session"
echo OK - Director creat: data\tz_browser_session\

echo.
echo ======================================================
echo  SETUP COMPLET!
echo.
echo  Pasi urmatori:
echo  1. Porneste serverul cu START.bat
echo  2. Acceseaza /trailing → tab TradeZero
echo  3. Completeaza Username + Parola TradeZero Web
echo  4. Click Salveaza → Login Now
echo  5. Botul se logheaza automat si importa date live
echo ======================================================
echo.
pause
