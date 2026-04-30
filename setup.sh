#!/usr/bin/env bash
# setup.sh — one-time setup for the Polymarket AI Trading Agent

set -e

echo ""
echo "╔═══════════════════════════════════════════╗"
echo "║   Polymarket AI Agent — Setup             ║"
echo "╚═══════════════════════════════════════════╝"
echo ""

# Python check
if ! command -v python3 &>/dev/null; then
  echo "❌  Python 3.10+ required. Install from https://python.org"; exit 1
fi

PY_VER=$(python3 -c "import sys; print(sys.version_info.minor)")
if [ "$PY_VER" -lt 10 ]; then
  echo "❌  Python 3.10+ required (found 3.$PY_VER)"; exit 1
fi
echo "✓  Python 3.$PY_VER found"

# Virtualenv
if [ ! -d ".venv" ]; then
  echo "→  Creating virtual environment…"
  python3 -m venv .venv
fi
source .venv/bin/activate
echo "✓  Virtual environment active"

# Dependencies
echo "→  Installing dependencies…"
pip install -q --upgrade pip
pip install -q -r requirements.txt
echo "✓  Dependencies installed"

# .env
if [ ! -f ".env" ]; then
  cp .env.example .env
  echo ""
  echo "⚠️   Created .env from template."
  echo "    Open .env and fill in:"
  echo "      ANTHROPIC_API_KEY  — https://console.anthropic.com/"
  echo "      POLYMARKET_PRIVATE_KEY  — your Polygon wallet key"
  echo ""
  echo "    DRY_RUN=true by default (safe paper trading)."
  echo "    Change to false only when ready for real money."
else
  echo "✓  .env already exists"
fi

echo ""
echo "╔═══════════════════════════════════════════╗"
echo "║   Setup complete! Next steps:             ║"
echo "╠═══════════════════════════════════════════╣"
echo "║  1. Edit .env with your API keys          ║"
echo "║  2. Test one scan:                        ║"
echo "║     source .venv/bin/activate             ║"
echo "║     python agent.py --once                ║"
echo "║  3. Run the agent:                        ║"
echo "║     python agent.py                       ║"
echo "║  4. Open dashboard:                       ║"
echo "║     python dashboard.py                   ║"
echo "║     → http://localhost:5001               ║"
echo "╚═══════════════════════════════════════════╝"
echo ""
