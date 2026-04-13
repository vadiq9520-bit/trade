#!/bin/bash
# AI Trading Bot v16 — Unified Launcher
# ======================================

set -e

echo "============================================================"
echo "  AI TRADING BOT v16 — Unified Launcher"
echo "  TradeZero + Trailing Stop + Multi-AI + Screener"
echo "============================================================"
echo ""

# ── Detecteaza Python ────────────────────────────────────────
PYTHON=$(which python3 2>/dev/null || which python 2>/dev/null)
if [ -z "$PYTHON" ]; then
    echo "[EROARE] Python 3 nu este instalat."
    echo "  Ubuntu/Debian: sudo apt install python3 python3-pip"
    echo "  macOS: brew install python3"
    exit 1
fi
echo "[OK] Python: $($PYTHON --version)"

# ── Creeaza directoarele ─────────────────────────────────────
mkdir -p data static imports backups
echo "[OK] Directoare verificate."

# ── Instaleaza dependentele ──────────────────────────────────
echo ""
echo "[INFO] Instalare dependente Python..."
pip3 install -q -r requirements.txt 2>/dev/null || pip install -q -r requirements.txt
echo "[OK] Dependente verificate."

# ── Profil performanta (CPU/GPU/RAM + trailing) ──────────────────
export TZ_TRAILING_ENABLED=true
export TZ_TRAILING_PCT=10
export TZ_TRAILING_STEP_PCT=0.25
export SCAN_IO_WORKERS=3
export SCAN_CPU_WORKERS=3
export SCAN_TICKER_TIMEOUT=8
export SCAN_BATCH_REPORT=30
export GPU_MEMORY_FRACTION=0.85

# ── Porneste sistemul ─────────────────────────────────────────
echo ""
echo "============================================================"
echo "  Pornire server pe http://localhost:5000"
echo ""
echo "  Pagini disponibile:"
echo "    http://localhost:5000/           - Command Center v16"
echo "    http://localhost:5000/trailing   - AI Trailing Stop"
echo "    http://localhost:5000/mobile     - Mobile PWA"
echo "============================================================"
echo ""

$PYTHON main.py
