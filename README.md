# Polymarket AI Trading Agent

An AI-powered trading agent that uses Claude to analyze Polymarket prediction markets and autonomously place trades.

## How it works

1. Every 3 minutes the agent fetches the top 30 markets by 24h volume
2. Claude analyzes each market for mispricings using its world knowledge + base-rate reasoning
3. The risk engine filters by confidence, edge, position limits, and daily loss cap
4. Approved trades are placed via the Polymarket CLOB API
5. All activity is logged and visible in a local web dashboard

## Quick start

```bash
# 1. Setup (one time)
bash setup.sh

# 2. Edit your credentials
nano .env      # or open in any editor

# 3. Test a single scan (safe — DRY_RUN=true by default)
source .venv/bin/activate
python agent.py --once

# 4. Run the agent continuously
python agent.py

# 5. Open the dashboard in a second terminal
python dashboard.py
# → http://localhost:5001
```

## Configuration (.env)

| Variable | Default | Description |
|---|---|---|
| `ANTHROPIC_API_KEY` | required | Claude API key |
| `POLYMARKET_PRIVATE_KEY` | required for live | Polygon wallet private key |
| `DRY_RUN` | `true` | Paper trade. Set to `false` for real money |
| `MAX_POSITION_USDC` | `50` | Max $ per trade |
| `MAX_DAILY_LOSS_USDC` | `150` | Daily kill switch |
| `MAX_OPEN_POSITIONS` | `8` | Max concurrent positions |
| `MIN_CONFIDENCE` | `0.70` | AI confidence threshold (0–1) |
| `MIN_EDGE` | `0.04` | Min price edge (4%) |
| `LOOP_INTERVAL_SEC` | `180` | Scan frequency |
| `TELEGRAM_BOT_TOKEN` | optional | Telegram alerts |
| `TELEGRAM_CHAT_ID` | optional | Telegram chat ID |

## Risk profile (moderate)

The default settings represent a **moderate risk profile**:
- Maximum $50 per trade, capped at 15% of wallet per position
- Daily loss limit of $150 stops all trading for the day
- Requires 70% AI confidence and 4% price edge to enter
- Max 8 concurrent open positions

## Wallet setup

1. Create a fresh Polygon wallet (never reuse a wallet with large holdings)
2. Bridge USDC to Polygon: https://app.polygon.technology/bridge
3. Fund your Polymarket account: https://polymarket.com/wallet
4. Export the private key and add to `.env`

## Disclaimer

This software is for educational purposes. Prediction market trading involves financial risk. Past performance does not guarantee future results. Never trade with money you cannot afford to lose. Always test extensively in dry-run mode first.
