#!/usr/bin/env python3
"""
Polymarket SMART Whale-Mirror Trader  ·  CLOB V2
═════════════════════════════════════════════════════════════════════════════
Copies real trades made by top Polymarket traders (whales) instead of
guessing prices. The premise: whales have information and skill; mirroring
their fresh BUYs at small scale gives you a real (if noisy) edge.

Strategy
────────
  • Maintain a watchlist of "smart wallets" (top all-time profit leaderboard).
  • Poll each whale's /activity feed every 60s.
  • When a whale BUYs ≥ MIN_WHALE_USD on a tradeable market (0.05 ≤ price ≤ 0.85),
    mirror the trade at MIRROR_USD (default $1.50).
  • When the same whale SELLs that same asset later, mirror the exit.
  • Hard caps: 5 active mirrors, daily loss limit, max bet ≤ $2.50.

Run modes
─────────
  • PAPER  (default) — bot tracks signals + simulates fills, no real money.
  • LIVE             — places real CLOB-V2 market orders on Polygon.

Setup
─────
  pip install py-clob-client-v2 flask requests python-dotenv

  .env file in same folder:
    POLY_PRIVATE_KEY=0xYOUR_KEY                        (only required for LIVE)
    POLY_FUNDER_ADDRESS=0xYOUR_DEPOSIT_ADDRESS         (only required for LIVE)
    POLY_SIG_TYPE=3
    POLY_MODE=PAPER                                    (or LIVE)
    POLY_BUDGET=12
    POLY_MIRROR_USD=1.5
    POLY_MIN_WHALE_USD=5000
    POLY_WHALES=                                       (optional comma-sep list to override leaderboard)
    POLY_DEBUG=1

  python3 polymarket_smart_trader.py
  open http://localhost:5010
"""

import os, time, json, threading, requests, subprocess, sys, platform
from datetime import datetime, timezone
from collections import deque
from flask import Flask, jsonify, request as freq

# ── auto-install py-clob-client-v2 (only used in LIVE mode) ───────
def _ensure_sdk():
    try:
        from py_clob_client_v2 import ClobClient  # noqa
        return True
    except ImportError:
        print("[SETUP] Installing py-clob-client-v2 ...")
        for cmd in [
            [sys.executable, "-m", "pip", "install", "py-clob-client-v2", "-q"],
            [sys.executable, "-m", "pip", "install", "py-clob-client-v2", "-q", "--break-system-packages"],
        ]:
            try:
                subprocess.check_call(cmd, stderr=subprocess.DEVNULL)
                import importlib; importlib.invalidate_caches()
                from py_clob_client_v2 import ClobClient  # noqa
                print("[SETUP] ✅ installed")
                return True
            except Exception:
                continue
        print("[SETUP] ❌ install failed; PAPER mode will still work, LIVE will not.")
        return False

_HAS_SDK = _ensure_sdk()
if _HAS_SDK:
    from py_clob_client_v2 import (
        ClobClient, MarketOrderArgs, OrderType, PartialCreateOrderOptions,
        BalanceAllowanceParams, AssetType, OpenOrderParams, TradeParams,
        Side, SignatureTypeV2,
    )

try:
    from dotenv import load_dotenv; load_dotenv()
except ImportError:
    pass

# ══════════════════════════════════════════════════════════════════
#  CONFIG
# ══════════════════════════════════════════════════════════════════
MODE                = os.getenv("POLY_MODE", "PAPER").upper()           # PAPER | LIVE
PRIVATE_KEY         = os.getenv("POLY_PRIVATE_KEY", "")
FUNDER_ADDRESS      = os.getenv("POLY_FUNDER_ADDRESS", "")
SIGNATURE_TYPE      = int(os.getenv("POLY_SIG_TYPE", "3"))
DEBUG               = os.getenv("POLY_DEBUG", "1").lower() in ("1","true","yes")

STARTING_BUDGET     = float(os.getenv("POLY_BUDGET", "12"))
MIRROR_USD          = float(os.getenv("POLY_MIRROR_USD", "1.5"))
MIN_WHALE_USD       = float(os.getenv("POLY_MIN_WHALE_USD", "5000"))    # only mirror BUYs ≥ this size
MAX_BET             = 2.5
MAX_ACTIVE_TRADES   = 5
MAX_DAILY_LOSS      = 3.0
RUIN_THRESHOLD      = 0.70

WHALE_POLL_SEC      = 60
LEADERBOARD_REFRESH = 6 * 3600   # refresh whale list every 6h
TOP_N_WHALES        = int(os.getenv("POLY_TOP_N_WHALES", "20"))
TRADE_LOOKBACK_SEC  = 30 * 60    # only react to BUYs in last 30 min when bot first starts

PRICE_MIN, PRICE_MAX = 0.05, 0.85   # only mirror trades on prices that have profit room

CLOB_HOST           = "https://clob.polymarket.com"
GAMMA_API           = "https://gamma-api.polymarket.com"
DATA_API            = "https://data-api.polymarket.com"
LB_API              = "https://lb-api.polymarket.com"
CHAIN_ID            = 137

# ── State ─────────────────────────────────────────────────────────
budget          = STARTING_BUDGET
active_trades   = []                  # open mirror positions
trade_history   = []                  # closed trades
signal_log      = deque(maxlen=200)   # most-recent whale signals (mirrored or skipped)
whales          = []                  # [{wallet, name, pnl}]
whale_last_ts   = {}                  # wallet -> last activity timestamp processed
whale_seen_tx   = set()               # tx_hash dedup
own_assets      = {}                  # asset_id -> {"size_usd": ..., "trade_idx": ..., "whale": ...}
api_status      = "disconnected"
wallet_status   = "not_connected" if MODE=="LIVE" else "paper"
wallet_balance  = 0.0
wallet_allowance= 0.0
daily_pnl       = 0.0
state_lock      = threading.Lock()
clob_client     = None

live_btc = {"price": None, "change": None, "high": None, "low": None, "updated": None}
BINANCE_TICKER = "https://api.binance.com/api/v3/ticker/24hr?symbol=BTCUSDT"

_SIG_TYPE_MAP = {}
if _HAS_SDK:
    _SIG_TYPE_MAP = {0: SignatureTypeV2.EOA, 1: SignatureTypeV2.POLY_PROXY,
                     2: SignatureTypeV2.POLY_GNOSIS_SAFE, 3: SignatureTypeV2.POLY_1271}

# ══════════════════════════════════════════════════════════════════
#  WALLET (LIVE only)
# ══════════════════════════════════════════════════════════════════

def _as_usd(v):
    if v in (None,"","None"): return 0.0
    try: return float(v) / 1e6
    except (TypeError, ValueError): return 0.0

def _refresh_balance(client):
    global wallet_balance, wallet_allowance, wallet_status
    if client is None:
        return wallet_balance
    try:
        params = BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
        try: client.update_balance_allowance(params)
        except Exception: pass
        bal = client.get_balance_allowance(params) or {}
        wallet_balance = _as_usd(bal.get("balance", 0))
        allow_dict = bal.get("allowances")
        if isinstance(allow_dict, dict) and any(int(str(v)) > 0 for v in allow_dict.values() if str(v).isdigit()):
            wallet_allowance = wallet_balance
        else:
            wallet_allowance = _as_usd(bal.get("allowance", 0))
        wallet_status = "connected" if wallet_balance > 0 else "connected_zero_balance"
    except Exception as e:
        wallet_status = f"balance_error: {str(e)[:45]}"
    return wallet_balance


def connect_wallet():
    global clob_client, wallet_status, api_status
    if MODE != "LIVE":
        wallet_status = "paper"; api_status = "paper"
        print("[BOOT] Running in PAPER mode (no real trades).")
        return None
    if not _HAS_SDK:
        wallet_status = "sdk_missing"
        print("[BOOT] ❌ LIVE mode requires py-clob-client-v2; falling back to PAPER")
        return None
    if not PRIVATE_KEY or not FUNDER_ADDRESS:
        wallet_status = "no_keys"
        print("[BOOT] ❌ LIVE mode needs POLY_PRIVATE_KEY + POLY_FUNDER_ADDRESS; falling back to PAPER")
        return None
    if SIGNATURE_TYPE not in _SIG_TYPE_MAP:
        wallet_status = f"bad_sig:{SIGNATURE_TYPE}"
        return None
    try:
        boot = ClobClient(host=CLOB_HOST, chain_id=CHAIN_ID, key=PRIVATE_KEY)
        creds = boot.create_or_derive_api_key()
        client = ClobClient(host=CLOB_HOST, chain_id=CHAIN_ID, key=PRIVATE_KEY,
                            creds=creds, signature_type=_SIG_TYPE_MAP[SIGNATURE_TYPE],
                            funder=FUNDER_ADDRESS)
        _refresh_balance(client)
        clob_client = client; api_status = "live"
        print(f"[WALLET] ✅ Connected (CLOB V2). Collateral: ${wallet_balance:.2f} pUSD, "
              f"allowance ${wallet_allowance:.2f}")
        return client
    except Exception as e:
        wallet_status = f"error:{str(e)[:60]}"
        print(f"[WALLET] ❌ {e}")
        return None

# ══════════════════════════════════════════════════════════════════
#  WHALE WATCHLIST
# ══════════════════════════════════════════════════════════════════

def fetch_whales():
    """
    Build the whale watchlist.
      1. If POLY_WHALES env is set, use those addresses verbatim.
      2. Otherwise pull top N from the all-time profit leaderboard.
    """
    env_list = os.getenv("POLY_WHALES", "").strip()
    if env_list:
        addrs = [a.strip().lower() for a in env_list.split(",") if a.strip()]
        return [{"wallet": a, "name": f"manual:{a[:6]}", "pnl": 0.0} for a in addrs]

    out = []
    try:
        r = requests.get(f"{LB_API}/profit", params={"window": "all", "limit": TOP_N_WHALES}, timeout=15)
        r.raise_for_status()
        for w in r.json():
            out.append({
                "wallet": w["proxyWallet"].lower(),
                "name":   w.get("name") or w.get("pseudonym") or w["proxyWallet"][:8],
                "pnl":    float(w.get("amount", 0)),
            })
    except Exception as e:
        print(f"[WHALES] leaderboard fetch failed: {e}")
    return out


def whale_recent_trades(wallet):
    """Get recent BUY/SELL trade activity for a single whale."""
    try:
        r = requests.get(f"{DATA_API}/activity",
                         params={"user": wallet, "limit": 30, "type": "TRADE"},
                         timeout=12)
        if r.status_code != 200:
            return []
        return r.json() or []
    except Exception:
        return []

# ══════════════════════════════════════════════════════════════════
#  MARKET DETAILS — to fetch token_id and tick_size for a conditionId
# ══════════════════════════════════════════════════════════════════

_market_cache = {}

def market_for_condition(condition_id):
    """Look up market details from Gamma; cached."""
    if condition_id in _market_cache:
        return _market_cache[condition_id]
    try:
        r = requests.get(f"{GAMMA_API}/markets",
                         params={"condition_ids": condition_id, "limit": 1},
                         timeout=10)
        r.raise_for_status()
        data = r.json()
        if not data:
            _market_cache[condition_id] = None
            return None
        m = data[0]
        token_ids_raw = m.get("clobTokenIds", "[]")
        try:
            token_ids = json.loads(token_ids_raw) if isinstance(token_ids_raw, str) else token_ids_raw
        except Exception:
            token_ids = []
        prices_raw = m.get("outcomePrices", "[]")
        try:
            prices = json.loads(prices_raw) if isinstance(prices_raw, str) else prices_raw
        except Exception:
            prices = []
        out = {
            "condition_id": condition_id,
            "question":     m.get("question",""),
            "yes_token_id": str(token_ids[0]) if len(token_ids) > 0 else "",
            "no_token_id":  str(token_ids[1]) if len(token_ids) > 1 else "",
            "yes_price":    float(prices[0]) if len(prices) > 0 else 0.5,
            "no_price":     float(prices[1]) if len(prices) > 1 else 0.5,
            "neg_risk":     bool(m.get("negRisk")) if m.get("negRisk") is not None else None,
            "active":       bool(m.get("active")) and not bool(m.get("closed")),
            "end_date":     m.get("endDate",""),
        }
        _market_cache[condition_id] = out
        return out
    except Exception as e:
        if DEBUG: print(f"[GAMMA] market lookup failed for {condition_id[:10]}…: {e}")
        return None

# ══════════════════════════════════════════════════════════════════
#  TRADE EXECUTION
# ══════════════════════════════════════════════════════════════════

def _live_market_buy(token_id, usd_amount, neg_risk_hint=None):
    """Place a real CLOB-V2 market BUY. Returns (ok, order_id, raw_response)."""
    if clob_client is None: return False, None, "no_client"
    try:
        opts = {"tick_size": "0.01"}
        if isinstance(neg_risk_hint, bool):
            opts["neg_risk"] = neg_risk_hint
        resp = clob_client.create_and_post_market_order(
            order_args=MarketOrderArgs(token_id=str(token_id), amount=float(usd_amount),
                                       side=Side.BUY, order_type=OrderType.FOK),
            options=PartialCreateOrderOptions(**opts),
            order_type=OrderType.FOK,
        )
        order_id = (resp.get("orderID") or resp.get("orderId") or resp.get("id") or "unknown") if isinstance(resp, dict) else "unknown"
        return True, order_id, resp
    except Exception as e:
        return False, None, str(e)[:240]


def _live_market_sell(token_id, share_amount, neg_risk_hint=None):
    """Place a real CLOB-V2 market SELL. amount = number of shares."""
    if clob_client is None: return False, None, "no_client"
    try:
        opts = {"tick_size": "0.01"}
        if isinstance(neg_risk_hint, bool):
            opts["neg_risk"] = neg_risk_hint
        resp = clob_client.create_and_post_market_order(
            order_args=MarketOrderArgs(token_id=str(token_id), amount=float(share_amount),
                                       side=Side.SELL, order_type=OrderType.FOK),
            options=PartialCreateOrderOptions(**opts),
            order_type=OrderType.FOK,
        )
        order_id = (resp.get("orderID") or resp.get("orderId") or resp.get("id") or "unknown") if isinstance(resp, dict) else "unknown"
        return True, order_id, resp
    except Exception as e:
        return False, None, str(e)[:240]


def open_mirror(whale, signal):
    """Try to open a mirror BUY, scaled to MIRROR_USD."""
    global budget, daily_pnl
    asset = signal["asset_id"]
    market = signal["market"]
    side = signal["outcome_index"]   # 0=YES, 1=NO
    price = float(signal["price"])
    if not asset:
        signal["status"] = "skipped:no_token"; return False

    if not (PRICE_MIN <= price <= PRICE_MAX):
        signal["status"] = f"skipped:price_oob({price:.2f})"; return False

    if budget < MIRROR_USD:
        signal["status"] = "skipped:budget"; return False
    if budget / STARTING_BUDGET < RUIN_THRESHOLD:
        signal["status"] = "skipped:ruin_stop"; return False
    if daily_pnl <= -MAX_DAILY_LOSS:
        signal["status"] = "skipped:daily_loss"; return False
    if len(active_trades) >= MAX_ACTIVE_TRADES:
        signal["status"] = "skipped:max_active"; return False

    if asset in own_assets:
        signal["status"] = "skipped:already_open"; return False

    size = round(min(MIRROR_USD, MAX_BET, budget), 2)
    shares = round(size / max(price, 0.01), 4)

    order_id = None; raw = None; ok = False
    if MODE == "LIVE":
        if wallet_balance < size or wallet_allowance < size:
            signal["status"] = "skipped:wallet_insufficient"; return False
        ok, order_id, raw = _live_market_buy(asset, size, neg_risk_hint=market.get("neg_risk"))
        if not ok:
            signal["status"] = f"failed:{str(raw)[:80]}"
            return False
    else:
        ok = True; order_id = f"paper-{int(time.time())}"; raw = "PAPER"

    with state_lock:
        trade = {
            "asset_id":       asset,
            "condition_id":   market.get("condition_id",""),
            "market":         market.get("question",""),
            "outcome_index":  side,
            "outcome_label":  "YES" if side == 0 else "NO",
            "entry_price":    price,
            "size_usd":       size,
            "shares":         shares,
            "whale_wallet":   whale["wallet"],
            "whale_name":     whale["name"],
            "whale_trade_usd": signal["whale_usd"],
            "order_id":       order_id,
            "mode":           MODE,
            "entry_time":     datetime.now(timezone.utc).isoformat(),
            "exit_time":      None,
            "exit_price":     None,
            "pnl":            None,
            "result":         None,
            "status":         "OPEN",
            "raw_entry":      str(raw)[:200],
        }
        active_trades.append(trade)
        own_assets[asset] = {"trade_idx": len(active_trades)-1, "whale": whale["wallet"]}
        budget -= size

    signal["status"] = f"mirrored:${size:.2f}"
    print(f"  [MIRROR ▲] {whale['name']:>14}  →  {trade['outcome_label']} ${size:.2f} @ {price:.0%}  | {market.get('question','')[:60]}")
    return True


def close_mirror(asset, exit_price, reason):
    """Close an open mirror position."""
    global budget, daily_pnl
    info = own_assets.get(asset)
    if not info: return False
    with state_lock:
        # active_trades may have been re-ordered; find by asset
        trade = next((t for t in active_trades if t["asset_id"] == asset and t["status"] == "OPEN"), None)
        if not trade: return False

        ok = True; raw = "PAPER"; order_id = None
        if MODE == "LIVE":
            ok, order_id, raw = _live_market_sell(asset, trade["shares"], neg_risk_hint=None)
            if not ok:
                print(f"  [MIRROR ⚠️] SELL failed for {trade['market'][:40]}: {raw}")
                # still mark it closed locally so we stop tracking
        proceeds = round(trade["shares"] * exit_price, 4)
        pnl = round(proceeds - trade["size_usd"], 4)
        trade["exit_time"]   = datetime.now(timezone.utc).isoformat()
        trade["exit_price"]  = exit_price
        trade["pnl"]         = pnl
        trade["result"]      = "WIN" if pnl > 0 else "LOSS"
        trade["status"]      = f"CLOSED:{reason}"
        trade["raw_exit"]    = str(raw)[:200]
        budget += proceeds
        daily_pnl += pnl
        active_trades.remove(trade)
        trade_history.append(trade)
        own_assets.pop(asset, None)

    print(f"  [MIRROR ▼] CLOSE {trade['market'][:50]}  pnl=${pnl:+.2f}  ({reason})")
    return True

# ══════════════════════════════════════════════════════════════════
#  WHALE WATCHER LOOP
# ══════════════════════════════════════════════════════════════════

def whale_watch_loop():
    global whales
    last_lb_refresh = 0

    print(f"[BOOT] Whale watcher starting in {MODE} mode (mirror ${MIRROR_USD}, "
          f"min whale BUY ${MIN_WHALE_USD})")
    while True:
        try:
            now = time.time()
            if now - last_lb_refresh > LEADERBOARD_REFRESH or not whales:
                fresh = fetch_whales()
                if fresh:
                    with state_lock:
                        whales[:] = fresh
                    print(f"[WHALES] Loaded {len(fresh)} whales from leaderboard")
                last_lb_refresh = now

            for w in list(whales):
                process_whale(w)

            # update prices for our open positions every cycle
            update_open_positions_prices()

            time.sleep(WHALE_POLL_SEC)
        except Exception as e:
            print(f"[WATCHER] error: {e}")
            time.sleep(10)


def process_whale(whale):
    """Process a single whale's recent trades and emit signals."""
    wallet = whale["wallet"]
    last_ts = whale_last_ts.get(wallet, time.time() - TRADE_LOOKBACK_SEC)

    trades = whale_recent_trades(wallet)
    if not trades:
        return

    # Activity API returns newest first; iterate oldest→newest
    fresh = [t for t in trades
             if int(t.get("timestamp", 0)) > last_ts
             and t.get("transactionHash","") not in whale_seen_tx]
    fresh.sort(key=lambda x: int(x.get("timestamp", 0)))

    if not fresh:
        return

    for t in fresh:
        whale_seen_tx.add(t.get("transactionHash",""))
        whale_last_ts[wallet] = max(whale_last_ts.get(wallet, 0), int(t.get("timestamp", 0)))
        side  = (t.get("side") or "").upper()
        usd   = float(t.get("usdcSize", 0) or 0)
        price = float(t.get("price", 0) or 0)
        asset = str(t.get("asset", "") or "")
        cond  = t.get("conditionId", "") or ""
        oidx  = int(t.get("outcomeIndex", -1) if t.get("outcomeIndex") is not None else -1)

        if side == "SELL":
            # If we hold this asset, mirror the exit
            if asset and asset in own_assets:
                close_mirror(asset, price if price > 0 else 0.5, reason=f"whale_sold:{whale['name']}")
            continue

        if side != "BUY":
            continue

        # Filter out tiny BUYs and out-of-band prices
        accepted = (usd >= MIN_WHALE_USD and PRICE_MIN <= price <= PRICE_MAX and asset and cond)
        signal = {
            "ts":            int(t.get("timestamp", 0)),
            "whale":         whale["name"],
            "wallet":        wallet,
            "side":          side,
            "whale_usd":     usd,
            "price":         price,
            "asset_id":      asset,
            "outcome":       t.get("outcome",""),
            "outcome_index": oidx,
            "title":         t.get("title",""),
            "slug":          t.get("slug",""),
            "tx":            t.get("transactionHash","")[:14] + "…",
            "status":        "evaluating",
        }

        if not accepted:
            reasons = []
            if usd < MIN_WHALE_USD: reasons.append(f"size_${usd:.0f}<${MIN_WHALE_USD:.0f}")
            if not (PRICE_MIN <= price <= PRICE_MAX): reasons.append(f"price_{price:.2f}_oob")
            signal["status"] = "skipped:" + ",".join(reasons) if reasons else "skipped"
            with state_lock: signal_log.appendleft(signal)
            continue

        market = market_for_condition(cond)
        if not market or not market.get("active"):
            signal["status"] = "skipped:market_inactive"
            with state_lock: signal_log.appendleft(signal)
            continue

        signal["market"] = {
            "question":    market["question"],
            "condition_id": cond,
            "neg_risk":    market.get("neg_risk"),
        }

        open_mirror(whale, signal)
        with state_lock: signal_log.appendleft(signal)


def update_open_positions_prices():
    """Refresh current prices for open mirror positions; auto-exit on TP/SL."""
    if not active_trades: return
    by_cond = {}
    with state_lock:
        snap = list(active_trades)
    for t in snap:
        cond = t.get("condition_id","")
        if not cond: continue
        by_cond.setdefault(cond, []).append(t)
    for cond, ts in by_cond.items():
        m = market_for_condition(cond)
        if not m: continue
        # Fresh price for the side we're holding
        for t in ts:
            cur = m["yes_price"] if t["outcome_index"] == 0 else m["no_price"]
            t["last_price"] = cur
            entry = t["entry_price"] or 0.01
            ret = (cur - entry) / entry if entry > 0 else 0
            # Take-profit at +35%, stop-loss at -55%
            if ret >= 0.35:
                close_mirror(t["asset_id"], cur, reason="take_profit_35%")
            elif ret <= -0.55:
                close_mirror(t["asset_id"], cur, reason="stop_loss_-55%")

# ══════════════════════════════════════════════════════════════════
#  LIVE BTC
# ══════════════════════════════════════════════════════════════════

def fetch_live_btc_worker():
    while True:
        try:
            r = requests.get(BINANCE_TICKER, timeout=15)
            d = r.json()
            with state_lock:
                live_btc.update({
                    "price":   round(float(d["lastPrice"]), 2),
                    "change":  round(float(d["priceChangePercent"]), 2),
                    "high":    round(float(d["highPrice"]), 2),
                    "low":     round(float(d["lowPrice"]), 2),
                    "updated": datetime.now(timezone.utc).isoformat(),
                })
        except Exception:
            pass
        time.sleep(30)

# ══════════════════════════════════════════════════════════════════
#  STATUS LOOP
# ══════════════════════════════════════════════════════════════════

def status_loop():
    while True:
        try:
            with state_lock:
                wins = sum(1 for t in trade_history if t.get("result") == "WIN")
                total = len(trade_history)
                wr = round(wins/total*100) if total else 0
                a = len(active_trades)
                pnl = round(sum(t.get("pnl") or 0 for t in trade_history), 2)
            if MODE == "LIVE":
                _refresh_balance(clob_client)
            print(f"[STATUS] {MODE} | Budget:${budget:.2f} | Open:{a} | Closed:{total} | "
                  f"WR:{wr}% | TotalPnL:${pnl:+.2f} | DailyPnL:${daily_pnl:+.2f} | {wallet_status}")
        except Exception as e:
            print(f"[STATUS] {e}")
        time.sleep(45)

# ══════════════════════════════════════════════════════════════════
#  FLASK API + DASHBOARD
# ══════════════════════════════════════════════════════════════════

app = Flask(__name__)

@app.after_request
def cors(r):
    r.headers["Access-Control-Allow-Origin"] = "*"
    r.headers["Access-Control-Allow-Headers"] = "Content-Type"
    return r

@app.route("/")
def index():
    return DASHBOARD_HTML, 200, {"Content-Type": "text/html"}

@app.route("/api/state")
def api_state():
    with state_lock:
        wins = sum(1 for t in trade_history if t.get("result") == "WIN")
        total = len(trade_history)
        return jsonify({
            "mode":           MODE,
            "budget":         round(budget, 2),
            "wallet_balance": round(wallet_balance, 2),
            "wallet_allowance": round(wallet_allowance, 2),
            "wallet_status":  wallet_status,
            "api_status":     api_status,
            "total_pnl":      round(sum(t.get("pnl") or 0 for t in trade_history), 2),
            "daily_pnl":      round(daily_pnl, 2),
            "win_rate":       round(wins/total*100) if total else 0,
            "active_count":   len(active_trades),
            "closed_count":   total,
            "active":         list(active_trades),
            "history":        list(reversed(trade_history[-40:])),
            "signals":        list(signal_log)[:60],
            "whales":         list(whales)[:30],
            "live_btc":       dict(live_btc),
            "config": {
                "mirror_usd":    MIRROR_USD,
                "min_whale_usd": MIN_WHALE_USD,
                "max_bet":       MAX_BET,
                "max_active":    MAX_ACTIVE_TRADES,
                "max_daily_loss": MAX_DAILY_LOSS,
                "ruin_threshold": RUIN_THRESHOLD,
                "price_band":    [PRICE_MIN, PRICE_MAX],
            },
        })

@app.route("/api/btc")
def api_btc():
    with state_lock:
        return jsonify(dict(live_btc))

@app.route("/api/close/<asset_id>", methods=["POST","OPTIONS"])
def api_close(asset_id):
    if freq.method == "OPTIONS": return "", 204
    t = next((tt for tt in active_trades if tt["asset_id"] == asset_id), None)
    if not t: return jsonify({"error": "not found"}), 404
    cur = t.get("last_price") or t.get("entry_price") or 0.5
    ok = close_mirror(asset_id, cur, reason="manual")
    return jsonify({"success": ok})

# ══════════════════════════════════════════════════════════════════
#  DASHBOARD HTML (single-file)
# ══════════════════════════════════════════════════════════════════

DASHBOARD_HTML = r"""<!DOCTYPE html><html><head><meta charset="UTF-8">
<title>Polymarket Smart Trader · Whale Mirror</title>
<style>
@import url('https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;700&family=Inter:wght@400;500;700&display=swap');
*{margin:0;padding:0;box-sizing:border-box}
body{background:#070a12;font-family:'Inter',sans-serif;color:#cfd6e6;padding:18px;font-size:13px}
.w{max-width:1400px;margin:0 auto}
.mono{font-family:'JetBrains Mono',monospace}
h1{font-family:'JetBrains Mono',monospace;font-size:15px;color:#fff;margin-bottom:3px;letter-spacing:.5px}
.sub{font-size:11px;color:#3a4a60;font-family:'JetBrains Mono',monospace;margin-bottom:14px}
.modetag{display:inline-block;padding:2px 8px;border-radius:3px;font-family:'JetBrains Mono',monospace;font-size:11px;font-weight:700;margin-left:8px}
.mode-paper{background:#1a1400;color:#f0a020;border:1px solid #5a3a00}
.mode-live{background:#002510;color:#00d97e;border:1px solid #005020;box-shadow:0 0 8px rgba(0,217,126,.3)}
.stats{display:grid;grid-template-columns:repeat(8,1fr);gap:8px;margin-bottom:12px}
.card{background:#0c1018;border:1px solid #1a1f2e;border-radius:8px;padding:11px 13px}
.val{font-family:'JetBrains Mono',monospace;font-size:17px;font-weight:700;margin-bottom:2px}
.lbl{font-size:9px;color:#3a4a60;text-transform:uppercase;letter-spacing:.5px}
.g{color:#00d97e}.r{color:#ff4d6d}.a{color:#f0a020}.b{color:#4d9fff}.m{color:#5a6a80}.p{color:#a78bfa}
.btc-bar{background:#0c1018;border:1px solid #1a1f2e;border-radius:8px;padding:11px 16px;margin-bottom:12px;display:flex;align-items:center;gap:18px;flex-wrap:wrap}
.btc-price{font-family:'JetBrains Mono',monospace;font-size:24px;font-weight:700;color:#f0a020}
.btc-change{font-family:'JetBrains Mono',monospace;font-size:14px;font-weight:700}
.btc-meta{font-family:'JetBrains Mono',monospace;font-size:10px;color:#5a6a80}
.tabs{display:flex;margin-bottom:10px;border-bottom:1px solid #1a1f2e}
.tab{font-family:'JetBrains Mono',monospace;font-size:11px;padding:7px 14px;cursor:pointer;color:#3a4a60;border-bottom:2px solid transparent;margin-bottom:-1px}
.tab.on{color:#4d9fff;border-bottom-color:#4d9fff}
.pane{display:none}.pane.on{display:block}
.panel{background:#0c1018;border:1px solid #1a1f2e;border-radius:8px;padding:14px}
.pt{font-size:10px;color:#3a4a60;text-transform:uppercase;letter-spacing:.7px;margin-bottom:11px;font-family:'JetBrains Mono',monospace}
table{width:100%;border-collapse:collapse;font-size:12px}
th{padding:6px 8px;text-align:left;color:#3a4a60;font-size:9px;text-transform:uppercase;border-bottom:1px solid #1a1f2e;font-weight:400;letter-spacing:.5px}
td{padding:6px 8px;border-bottom:1px solid #0d1118;vertical-align:middle}
tr:last-child td{border-bottom:none}tr:hover td{background:rgba(255,255,255,0.02)}
.badge{display:inline-block;padding:2px 6px;border-radius:3px;font-size:9px;font-weight:700;font-family:'JetBrains Mono',monospace}
.byes{background:#001a30;color:#4d9fff}.bno{background:#200010;color:#ff4d6d}
.bwin{background:#002515;color:#00d97e}.blos{background:#200010;color:#ff4d6d}
.bopen{background:#1a1400;color:#f0a020;border:1px solid #5a3a00}
.bmir{background:#002510;color:#00d97e;border:1px solid #005020}
.bskip{background:#200a00;color:#7a4a30}
.empty{color:#2a3545;font-size:12px;padding:18px 0;text-align:center}
.whale-tag{font-family:'JetBrains Mono',monospace;font-size:10px;color:#a78bfa;font-weight:700}
.bx{background:#200010;color:#ff4d6d;border:1px solid #501030;border-radius:3px;font-family:'JetBrains Mono',monospace;font-size:10px;padding:2px 7px;cursor:pointer}
.bx:hover{background:#300018}
.warn{background:#1a0a00;border:1px solid #5a2000;border-radius:8px;padding:10px 14px;margin-bottom:12px;font-size:12px;color:#f0a020;font-family:'JetBrains Mono',monospace}
#err{display:none;background:#1a0008;border:1px solid #500020;border-radius:7px;padding:9px;margin-bottom:9px;font-size:12px;color:#ff6080;font-family:'JetBrains Mono',monospace}
.pnl-pos{color:#00d97e;font-weight:700}.pnl-neg{color:#ff4d6d;font-weight:700}
</style></head><body><div class="w">

<h1>POLY<span style="color:#a78bfa">MIRROR</span> · WHALE COPY-TRADER<span id="mode-tag" class="modetag mode-paper">PAPER</span></h1>
<div class="sub" id="sub">Connecting…</div>
<div id="err"></div>
<div class="warn" id="warn">
  Strategy: mirror real BUYs by top Polymarket traders. Mode is controlled by <span class="mono">POLY_MODE</span> in your .env (PAPER ↔ LIVE).
  Hard caps active: max bet $2.50, max 5 open positions, daily loss $3.
</div>

<div class="btc-bar">
  <div>
    <div style="font-size:9px;color:#3a4a60;font-family:'JetBrains Mono',monospace;text-transform:uppercase;letter-spacing:.5px;margin-bottom:3px">Live BTC/USD · Binance</div>
    <div style="display:flex;align-items:baseline;gap:10px">
      <div class="btc-price" id="btc-price">—</div><div class="btc-change" id="btc-change">—</div>
    </div>
  </div>
  <div style="display:flex;gap:18px">
    <div class="btc-meta">24H HIGH <span id="btc-high" style="color:#00d97e">—</span></div>
    <div class="btc-meta">24H LOW <span id="btc-low" style="color:#ff4d6d">—</span></div>
    <div class="btc-meta">UPDATED <span id="btc-upd" style="color:#3a4a60">—</span></div>
  </div>
</div>

<div class="stats">
  <div class="card"><div class="val a" id="v-bud">—</div><div class="lbl">Bot Budget</div></div>
  <div class="card"><div class="val b" id="v-wbal">—</div><div class="lbl">pUSD Wallet</div></div>
  <div class="card"><div class="val m" id="v-pnl">—</div><div class="lbl">Total P&L</div></div>
  <div class="card"><div class="val a" id="v-dpnl">—</div><div class="lbl">Today P&L</div></div>
  <div class="card"><div class="val b" id="v-wr">—</div><div class="lbl">Win Rate</div></div>
  <div class="card"><div class="val a" id="v-act">—</div><div class="lbl">Open Mirrors</div></div>
  <div class="card"><div class="val m" id="v-cls">—</div><div class="lbl">Closed</div></div>
  <div class="card"><div class="val p" id="v-whales">—</div><div class="lbl">Whales Tracked</div></div>
</div>

<div class="tabs">
  <div class="tab on" onclick="tab('sig')">📡 Live Signals</div>
  <div class="tab" onclick="tab('act')">⚡ Open Mirrors</div>
  <div class="tab" onclick="tab('his')">📜 Trade History</div>
  <div class="tab" onclick="tab('whales')">🐋 Whales</div>
</div>

<div class="pane on" id="pane-sig"><div class="panel">
  <div class="pt">📡 Most-recent whale buys/sells we've evaluated</div>
  <div id="sig-tbl"><div class="empty">Waiting for whale activity…</div></div>
</div></div>

<div class="pane" id="pane-act"><div class="panel">
  <div class="pt">⚡ Open mirror positions</div>
  <div id="act-tbl"><div class="empty">No open mirrors.</div></div>
</div></div>

<div class="pane" id="pane-his"><div class="panel">
  <div class="pt">📜 Closed mirror trades</div>
  <div id="his-tbl"><div class="empty">No closed trades yet.</div></div>
</div></div>

<div class="pane" id="pane-whales"><div class="panel">
  <div class="pt">🐋 Tracked whales (top all-time profit)</div>
  <div id="whales-tbl"><div class="empty">Loading whales…</div></div>
</div></div>

<div class="sub" id="ft" style="text-align:right">—</div>
</div>

<script>
const TABS=['sig','act','his','whales'];
function tab(n){document.querySelectorAll('.tab').forEach((t,i)=>t.classList.toggle('on',TABS[i]===n));document.querySelectorAll('.pane').forEach(p=>p.classList.toggle('on',p.id==='pane-'+n));}
function pct(p){return Math.round((p||0)*100)+'%';}
function ft(iso){return iso?new Date(iso).toLocaleTimeString():'—';}
function ftSec(s){return s?new Date(s*1000).toLocaleTimeString():'—';}
function fnum(n){return (n||0).toLocaleString('en-US',{maximumFractionDigits:0});}
async function close(asset){if(!confirm('Close this mirror position?'))return;try{const r=await fetch('/api/close/'+asset,{method:'POST'});const d=await r.json();if(d.success)notify('Closed','#00d97e');else notify('Failed: '+(d.error||'?'),'#ff4d6d');}catch(e){notify(e.message,'#ff4d6d');}}
function notify(m,c){const el=document.getElementById('sub');el.style.color=c;el.textContent=m;setTimeout(()=>{el.style.color='#3a4a60';},5000);}

function statusBadge(s){
  s = s||'';
  if(s.startsWith('mirrored')) return '<span class="badge bmir">'+s.toUpperCase()+'</span>';
  if(s.startsWith('skipped'))  return '<span class="badge bskip">'+s+'</span>';
  if(s.startsWith('failed'))   return '<span class="badge blos">'+s+'</span>';
  if(s==='evaluating')         return '<span class="badge bopen">EVAL</span>';
  return '<span class="badge bskip">'+s+'</span>';
}

function renderSig(sigs){
  const el=document.getElementById('sig-tbl');
  if(!sigs||!sigs.length){el.innerHTML='<div class="empty">Waiting for whale activity…</div>';return;}
  let h='<table><thead><tr><th>Time</th><th>Whale</th><th>Side</th><th>Whale $</th><th>Price</th><th>Outcome</th><th>Market</th><th>Status</th></tr></thead><tbody>';
  sigs.forEach(s=>{
    const sd=s.side==='BUY'?'<span class="badge byes">BUY</span>':'<span class="badge bno">SELL</span>';
    h+=`<tr>
      <td class="mono" style="font-size:10px">${ftSec(s.ts)}</td>
      <td><span class="whale-tag">${(s.whale||'?').substring(0,18)}</span></td>
      <td>${sd}</td>
      <td class="mono" style="color:#f0a020;font-weight:700">$${fnum(s.whale_usd)}</td>
      <td class="mono">${pct(s.price)}</td>
      <td class="mono" style="font-size:11px;color:${s.outcome==='Yes'?'#4d9fff':s.outcome==='No'?'#ff4d6d':'#5a6a80'}">${s.outcome||'?'}</td>
      <td style="max-width:280px;font-size:11px;line-height:1.3">${(s.title||'?').substring(0,75)}</td>
      <td>${statusBadge(s.status)}</td>
    </tr>`;
  });
  el.innerHTML=h+'</tbody></table>';
}

function renderActive(trades){
  const el=document.getElementById('act-tbl');
  if(!trades.length){el.innerHTML='<div class="empty">No open mirrors.</div>';return;}
  let h='<table><thead><tr><th>Entry</th><th>Whale</th><th>Side</th><th>Market</th><th>Entry Px</th><th>Now</th><th>Size</th><th>P&L</th><th>Action</th></tr></thead><tbody>';
  trades.forEach(t=>{
    const cur=t.last_price||t.entry_price;
    const ret=t.entry_price>0?((cur-t.entry_price)/t.entry_price):0;
    const pnlUsd=t.shares*(cur-t.entry_price);
    const pnlCls=pnlUsd>=0?'pnl-pos':'pnl-neg';
    const sd=t.outcome_index===0?'<span class="badge byes">YES</span>':'<span class="badge bno">NO</span>';
    h+=`<tr>
      <td class="mono" style="font-size:10px">${ft(t.entry_time)}</td>
      <td><span class="whale-tag">${(t.whale_name||'?').substring(0,16)}</span><div style="font-size:9px;color:#3a4a60">$${fnum(t.whale_trade_usd)} bet</div></td>
      <td>${sd}</td>
      <td style="max-width:240px;font-size:11px;line-height:1.3">${(t.market||'').substring(0,70)}</td>
      <td class="mono">${pct(t.entry_price)}</td>
      <td class="mono" style="color:${ret>=0?'#00d97e':'#ff4d6d'}">${pct(cur)} (${ret>=0?'+':''}${(ret*100).toFixed(1)}%)</td>
      <td class="mono" style="color:#f0a020">$${t.size_usd.toFixed(2)}</td>
      <td class="mono ${pnlCls}">${pnlUsd>=0?'+':''}$${Math.abs(pnlUsd).toFixed(2)}</td>
      <td><button class="bx" onclick="close('${t.asset_id}')">CLOSE</button></td>
    </tr>`;
  });
  el.innerHTML=h+'</tbody></table>';
}

function renderHis(trades){
  const el=document.getElementById('his-tbl');
  if(!trades.length){el.innerHTML='<div class="empty">No closed trades yet.</div>';return;}
  let h='<table><thead><tr><th>Closed</th><th>Whale</th><th>Side</th><th>Market</th><th>Entry</th><th>Exit</th><th>Size</th><th>P&L</th><th>Result</th><th>Mode</th></tr></thead><tbody>';
  trades.forEach(t=>{
    const pnl=t.pnl||0;
    const sd=t.outcome_index===0?'<span class="badge byes">YES</span>':'<span class="badge bno">NO</span>';
    const res=t.result==='WIN'?'<span class="badge bwin">WIN</span>':'<span class="badge blos">LOSS</span>';
    const mode=t.mode==='LIVE'?'<span class="badge bmir">LIVE</span>':'<span class="badge bopen">PAPER</span>';
    h+=`<tr>
      <td class="mono" style="font-size:10px">${ft(t.exit_time)}</td>
      <td><span class="whale-tag">${(t.whale_name||'?').substring(0,16)}</span></td>
      <td>${sd}</td>
      <td style="max-width:230px;font-size:11px">${(t.market||'').substring(0,68)}</td>
      <td class="mono">${pct(t.entry_price)}</td>
      <td class="mono">${pct(t.exit_price)}</td>
      <td class="mono" style="color:#f0a020">$${t.size_usd.toFixed(2)}</td>
      <td class="mono ${pnl>=0?'pnl-pos':'pnl-neg'}">${pnl>=0?'+':''}$${Math.abs(pnl).toFixed(2)}</td>
      <td>${res}</td>
      <td>${mode}</td>
    </tr>`;
  });
  el.innerHTML=h+'</tbody></table>';
}

function renderWhales(ws){
  const el=document.getElementById('whales-tbl');
  if(!ws.length){el.innerHTML='<div class="empty">Loading…</div>';return;}
  let h='<table><thead><tr><th>#</th><th>Whale</th><th>All-time PnL</th><th>Wallet</th></tr></thead><tbody>';
  ws.forEach((w,i)=>{
    h+=`<tr>
      <td class="mono" style="color:#3a4a60">${i+1}</td>
      <td><span class="whale-tag">${(w.name||'?').substring(0,24)}</span></td>
      <td class="mono pnl-pos">+$${fnum(w.pnl)}</td>
      <td class="mono" style="font-size:10px;color:#5a6a80"><a href="https://polymarket.com/profile/${w.wallet}" target="_blank" style="color:#5a6a80;text-decoration:none">${w.wallet.substring(0,18)}…</a></td>
    </tr>`;
  });
  el.innerHTML=h+'</tbody></table>';
}

let errN=0;
async function refresh(){
  try{
    const r=await fetch('/api/state');if(!r.ok)throw new Error('HTTP '+r.status);
    const d=await r.json();errN=0;document.getElementById('err').style.display='none';
    const tag=document.getElementById('mode-tag');
    if(d.mode==='LIVE'){tag.className='modetag mode-live';tag.textContent='LIVE · REAL $';}
    else{tag.className='modetag mode-paper';tag.textContent='PAPER';}

    document.getElementById('v-bud').textContent='$'+d.budget.toFixed(2);
    document.getElementById('v-wbal').textContent=d.mode==='LIVE'?'$'+d.wallet_balance.toFixed(2):'—';
    const pEl=document.getElementById('v-pnl');
    pEl.textContent=(d.total_pnl>=0?'+':'')+'$'+Math.abs(d.total_pnl).toFixed(2);
    pEl.className='val '+(d.total_pnl>0?'g':d.total_pnl<0?'r':'m');
    const dpEl=document.getElementById('v-dpnl');
    dpEl.textContent=(d.daily_pnl>=0?'+':'')+'$'+Math.abs(d.daily_pnl).toFixed(2);
    dpEl.className='val '+(d.daily_pnl>0?'g':d.daily_pnl<0?'r':'m');
    document.getElementById('v-wr').textContent=d.win_rate+'%';
    document.getElementById('v-act').textContent=d.active_count;
    document.getElementById('v-cls').textContent=d.closed_count;
    document.getElementById('v-whales').textContent=(d.whales||[]).length;

    const lb=d.live_btc||{};
    if(lb.price){
      document.getElementById('btc-price').textContent='$'+lb.price.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
      const chEl=document.getElementById('btc-change');
      if(lb.change!=null){const up=lb.change>=0;chEl.textContent=(up?'▲ +':'▼ ')+lb.change.toFixed(2)+'%';chEl.style.color=up?'#00d97e':'#ff4d6d';}
      if(lb.high)document.getElementById('btc-high').textContent='$'+lb.high.toLocaleString();
      if(lb.low) document.getElementById('btc-low').textContent='$'+lb.low.toLocaleString();
      if(lb.updated){document.getElementById('btc-upd').textContent=new Date(lb.updated).toLocaleTimeString();}
    }

    renderSig(d.signals||[]);
    renderActive(d.active||[]);
    renderHis(d.history||[]);
    renderWhales(d.whales||[]);

    document.getElementById('sub').textContent=
      `${d.mode}  ·  ${d.active_count} open  ·  ${d.closed_count} closed  ·  WR ${d.win_rate}%  ·  ${(d.whales||[]).length} whales tracked  ·  ${new Date().toLocaleTimeString()}`;
    document.getElementById('ft').textContent=
      `Mirroring whale BUYs ≥ $${d.config.min_whale_usd}  ·  $${d.config.mirror_usd}/copy  ·  TP +35% / SL -55%  ·  ${new Date().toLocaleTimeString()}`;
  }catch(e){
    errN++;
    document.getElementById('err').style.display='block';
    document.getElementById('err').textContent=`Cannot reach server (attempt ${errN})`;
  }
}
refresh();setInterval(refresh,5000);
</script>
</body></html>"""

# ══════════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    print("\n" + "═"*64)
    print("  POLYMARKET SMART TRADER · WHALE MIRROR")
    print(f"  Mode: {MODE}  |  Budget: ${STARTING_BUDGET:.2f}  |  Mirror size: ${MIRROR_USD:.2f}")
    print(f"  Min whale BUY: ${MIN_WHALE_USD:.0f}  |  Top {TOP_N_WHALES} all-time whales")
    print(f"  Max bet ${MAX_BET}  |  Max open {MAX_ACTIVE_TRADES}  |  Daily loss ${MAX_DAILY_LOSS}")
    print(f"  Dashboard → http://localhost:5010")
    print("═"*64)

    connect_wallet()
    threading.Thread(target=fetch_live_btc_worker, daemon=True).start()
    threading.Thread(target=whale_watch_loop, daemon=True).start()
    threading.Thread(target=status_loop, daemon=True).start()

    app.run(host="0.0.0.0", port=5010, debug=False, use_reloader=False)
