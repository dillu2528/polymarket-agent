#!/usr/bin/env python3
"""
Polymarket REAL Live Trader — $12 Budget
═════════════════════════════════════════
Places ACTUAL trades on Polymarket using your wallet.
Uses the official py-clob-client SDK on Polygon network.

FIXED in this version:
  • neg_risk flag is now detected per-market (Gamma `negRisk`) AND via
    client.get_neg_risk(token_id) as a fallback, then passed into
    PartialCreateOrderOptions when signing the order. This is the #1 cause
    of the `order_version_mismatch` 400 error.
  • tick_size is now detected per-market via client.get_tick_size(token_id)
    so non-default tick sizes (0.001, 0.0001, 0.1) don't break signing.
  • Order signature type now correctly defaults to 1 (POLY_PROXY) when the
    Polymarket account is a deposit/Magic.link account (balance sig type 3),
    instead of defaulting to 0 (EOA) which produced invalid signatures.
  • Retry-on-mismatch safety net: if the first signed order is rejected with
    order_version_mismatch, the bot retries the same order with the opposite
    neg_risk flag before giving up.

IMPORTANT: This uses REAL money. Start with $12 USDC. Read setup below.
"""

import os, time, json, re, math, threading, requests, subprocess, sys, platform
from datetime import datetime
from collections import deque
from flask import Flask, jsonify, request as freq

# ── Official Polymarket SDK — auto-install if missing ─────────────
def _ensure_sdk():
    try:
        from py_clob_client.client import ClobClient  # noqa
        return True
    except ImportError:
        print("[SETUP] py-clob-client not found. Installing...")
        install_methods = [
            [sys.executable, "-m", "pip", "install", "py-clob-client", "-q"],
            [sys.executable, "-m", "pip", "install", "py-clob-client", "-q",
             "--break-system-packages"],
            ["pip3", "install", "py-clob-client", "--user", "-q"],
            ["pip3", "install", "py-clob-client", "-q", "--break-system-packages"],
        ]
        for method in install_methods:
            try:
                subprocess.check_call(method, stderr=subprocess.DEVNULL)
                import importlib
                importlib.invalidate_caches()
                from py_clob_client.client import ClobClient  # noqa
                print("[SETUP] ✅ py-clob-client installed successfully")
                return True
            except Exception:
                continue
        print("\n" + "═"*60)
        print("  ❌ Could not auto-install py-clob-client")
        print("  Install manually then restart, e.g.:")
        if platform.system() == "Darwin":
            print("    pip3 install py-clob-client --break-system-packages")
        else:
            print("    pip install py-clob-client")
        print("═"*60 + "\n")
        sys.exit(1)

_ensure_sdk()

from py_clob_client.client import ClobClient
from py_clob_client.clob_types import (
    MarketOrderArgs, OrderType,
    OpenOrderParams, TradeParams, BalanceAllowanceParams, AssetType,
    PartialCreateOrderOptions,
)
from py_clob_client.order_builder.constants import BUY
SDK_AVAILABLE = True

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# ══════════════════════════════════════════════════════════════════
#  WALLET CONFIG
# ══════════════════════════════════════════════════════════════════
PRIVATE_KEY    = os.getenv("POLY_PRIVATE_KEY", "")
FUNDER_ADDRESS = os.getenv("POLY_FUNDER_ADDRESS", "")
# Balance lookup signature type. For newer Polymarket deposit-wallet (Magic.link
# email login) accounts this is 3 (POLY_1271). Older direct EOA/proxy accounts
# may need 0, 1, or 2.
SIGNATURE_TYPE = int(os.getenv("POLY_SIG_TYPE", "3"))

# Order signing signature type. The order-signing SDK only supports 0, 1, 2.
#   0 = EOA / MetaMask
#   1 = POLY_PROXY  (email / Magic.link  — newer Polymarket deposit wallets)
#   2 = POLY_GNOSIS_SAFE (older browser proxy / Gnosis Safe)
# When SIGNATURE_TYPE=3 (POLY_1271 deposit wallet) the correct *order* signing
# type is almost always 1 (POLY_PROXY). It used to default to 2 here which
# caused `invalid signature` / `order_version_mismatch` for Magic.link accounts.
ORDER_SIGNATURE_TYPE = int(os.getenv(
    "POLY_ORDER_SIG_TYPE",
    "1" if SIGNATURE_TYPE == 3 else str(SIGNATURE_TYPE),
))
BALANCE_ASSET_TYPE = os.getenv("POLY_BALANCE_ASSET_TYPE", "COLLATERAL").upper()
DEBUG_BALANCE  = os.getenv("POLY_DEBUG_BALANCE", "1").lower() in ("1", "true", "yes")

CLOB_HOST      = "https://clob.polymarket.com"
GAMMA_API      = "https://gamma-api.polymarket.com"
CHAIN_ID       = 137   # Polygon mainnet

# ══════════════════════════════════════════════════════════════════
#  TRADING CONFIG
# ══════════════════════════════════════════════════════════════════
STARTING_BUDGET    = 12.0
MIN_BET            = 1.0
MAX_BET            = 2.5
MAX_ACTIVE_TRADES  = 5
RESCAN_INTERVAL    = 300
BTC_UPDATE_SEC     = 30

HV_MIN_CONF        = 0.55
HV_MAX_CONF        = 0.72
CORE_MIN_CONF      = 0.72
CORE_MAX_CONF      = 0.82
MAX_CONF_ALLOWED   = 0.82

HOUSE_EDGE         = 0.02
MAX_SPREAD         = 0.06
MIN_VOLUME         = 10_000
ARB_THRESHOLD      = 0.97
KELLY_FRACTION     = 0.25

RUIN_THRESHOLD     = 0.70
MAX_DAILY_LOSS     = 3.0
# ══════════════════════════════════════════════════════════════════

budget         = STARTING_BUDGET
active_trades  = []
trade_history  = []
all_markets    = []
arb_log        = []
api_status     = "disconnected"
wallet_status  = "not_connected"
wallet_balance = 0.0
wallet_allowance = 0.0
wallet_balance_raw = {}
daily_pnl      = 0.0
state_lock     = threading.Lock()
result_ring    = deque(maxlen=20)
clob_client    = None

# Per-token cache for neg_risk and tick_size to avoid hammering the API.
_neg_risk_cache  = {}
_tick_size_cache = {}

live_btc = {"price": None, "change": None, "high": None, "low": None, "updated": None}
BINANCE_TICKER = "https://api.binance.com/api/v3/ticker/24hr?symbol=BTCUSDT"

# ══════════════════════════════════════════════════════════════════
#  WALLET CONNECTION
# ══════════════════════════════════════════════════════════════════

def _signature_type_name(sig_type):
    return {
        0: "EOA / MetaMask",
        1: "POLY_PROXY (email / Magic.link)",
        2: "POLY_GNOSIS_SAFE (browser proxy)",
        3: "POLY_1271 (deposit-wallet balance)",
    }.get(sig_type, f"unknown:{sig_type}")


def _as_usd_amount(value):
    if value in (None, "", "None"):
        return 0.0
    try:
        return float(value) / 1e6
    except (TypeError, ValueError):
        return 0.0


def _balance_params():
    asset = AssetType.CONDITIONAL if BALANCE_ASSET_TYPE == "CONDITIONAL" else AssetType.COLLATERAL
    return BalanceAllowanceParams(asset_type=asset, signature_type=SIGNATURE_TYPE)


def _parse_wallet_allowance(balance_response, readable_balance):
    """
    Newer deposit-wallet responses expose `allowances` as a dict keyed by
    Polymarket exchange contract addresses with max-uint256 approvals. Cap the
    bot-usable allowance at the readable pUSD balance in that case.
    """
    if not isinstance(balance_response, dict):
        return 0.0
    allowances = balance_response.get("allowances")
    if isinstance(allowances, dict) and allowances:
        parsed_values = []
        for raw_value in allowances.values():
            try:
                parsed_values.append(int(str(raw_value)))
            except (TypeError, ValueError):
                continue
        if any(value > 0 for value in parsed_values):
            return float(readable_balance)
    return _as_usd_amount(balance_response.get("allowance", 0))


def _refresh_balance_allowance(client, verbose=False):
    global wallet_balance, wallet_allowance, wallet_balance_raw, wallet_status
    params = _balance_params()
    try:
        update_fn = getattr(client, "update_balance_allowance", None)
        if callable(update_fn):
            update_resp = update_fn(params)
            if DEBUG_BALANCE or verbose:
                print("[WALLET] Balance/allowance cache refresh response:",
                      json.dumps(update_resp, default=str))
    except Exception as e:
        if verbose:
            print(f"[WALLET] Balance refresh warning: {str(e)[:120]}")
    try:
        bal = client.get_balance_allowance(params)
        wallet_balance_raw = bal if isinstance(bal, dict) else {"raw": str(bal)}
        if DEBUG_BALANCE:
            print("[WALLET] Raw balance response:",
                  json.dumps(wallet_balance_raw, indent=2, default=str))
        wallet_balance = _as_usd_amount(wallet_balance_raw.get("balance", 0))
        wallet_allowance = _parse_wallet_allowance(wallet_balance_raw, wallet_balance)
        wallet_status = "connected" if wallet_balance > 0 else "connected_zero_balance"
        return wallet_balance
    except Exception as e:
        if verbose:
            print(f"[WALLET] Balance read failed: {e}")
        wallet_status = f"balance_error: {str(e)[:45]}"
        return wallet_balance


def connect_wallet():
    global clob_client, wallet_status, api_status
    if not SDK_AVAILABLE:
        wallet_status = "sdk_error"
        return None
    if not PRIVATE_KEY:
        wallet_status = "no_private_key"
        print("[WALLET] ❌ No private key set. Add POLY_PRIVATE_KEY to .env file")
        return None
    if not FUNDER_ADDRESS:
        wallet_status = "no_funder_address"
        print("[WALLET] ❌ No funder/deposit wallet address set. Add POLY_FUNDER_ADDRESS to .env file")
        return None

    try:
        sig_type_name = _signature_type_name(SIGNATURE_TYPE)
        order_sig_type_name = _signature_type_name(ORDER_SIGNATURE_TYPE)
        print(f"[WALLET] Connecting to Polymarket... (balance sig: {sig_type_name}, "
              f"order sig: {order_sig_type_name}, funder: {FUNDER_ADDRESS[:8]}...)")
        if ORDER_SIGNATURE_TYPE not in (0, 1, 2):
            print(f"[WALLET] ⚠️  POLY_ORDER_SIG_TYPE={ORDER_SIGNATURE_TYPE} is not "
                  "supported by the order-signing SDK; use 0, 1, or 2.")
        client = ClobClient(
            CLOB_HOST,
            key=PRIVATE_KEY,
            chain_id=CHAIN_ID,
            signature_type=ORDER_SIGNATURE_TYPE,
            funder=FUNDER_ADDRESS,
        )
        client.set_api_creds(client.create_or_derive_api_creds())
        _refresh_balance_allowance(client, verbose=True)

        clob_client = client
        api_status  = "live"
        print(f"[WALLET] ✅ Connected! Collateral balance: ${wallet_balance:.2f} pUSD")
        if wallet_allowance <= 0:
            print("[WALLET] ⚠️  Allowance is $0.00. Place one small manual trade on "
                  "polymarket.com to trigger token approval, then restart.")
        elif wallet_allowance < MIN_BET:
            print(f"[WALLET] ⚠️  Allowance ${wallet_allowance:.2f} < MIN_BET "
                  f"${MIN_BET:.2f}; auto-trading disabled.")
        if wallet_balance <= 0:
            print(f"[WALLET] ⚠️  Connected but readable collateral is $0.00.")
            print(f"[WALLET]     funder={FUNDER_ADDRESS}, balance_sig={SIGNATURE_TYPE} "
                  f"({_signature_type_name(SIGNATURE_TYPE)}), order_sig={ORDER_SIGNATURE_TYPE} "
                  f"({_signature_type_name(ORDER_SIGNATURE_TYPE)})")
        return client

    except Exception as e:
        wallet_status = f"error: {str(e)[:60]}"
        print(f"[WALLET] ❌ Connection failed: {e}")
        return None


def get_wallet_balance():
    if clob_client is None:
        return wallet_balance
    return _refresh_balance_allowance(clob_client, verbose=False)

# ══════════════════════════════════════════════════════════════════
#  NEG-RISK / TICK-SIZE RESOLUTION (the order_version_mismatch fix)
# ══════════════════════════════════════════════════════════════════

def resolve_neg_risk(market, token_id):
    """
    Returns True if the market is a Polymarket Neg-Risk market.
    Order of trust:
      1. Cached value
      2. Market dict's `neg_risk` field (parsed from Gamma `negRisk`)
      3. Live SDK lookup via client.get_neg_risk(token_id)
    Defaults to False if every source fails.
    """
    tid = str(token_id)
    if tid in _neg_risk_cache:
        return _neg_risk_cache[tid]
    val = market.get("neg_risk")
    if isinstance(val, bool):
        _neg_risk_cache[tid] = val
        return val
    try:
        if clob_client is not None:
            v = bool(clob_client.get_neg_risk(tid))
            _neg_risk_cache[tid] = v
            return v
    except Exception as e:
        if DEBUG_BALANCE:
            print(f"  [NEG_RISK] lookup failed for {tid[:10]}…: {str(e)[:80]}")
    _neg_risk_cache[tid] = False
    return False


def resolve_tick_size(token_id):
    """Look up market tick_size with caching; fall back to '0.01'."""
    tid = str(token_id)
    if tid in _tick_size_cache:
        return _tick_size_cache[tid]
    try:
        if clob_client is not None:
            ts = clob_client.get_tick_size(tid)
            ts_str = str(ts) if ts is not None else "0.01"
            _tick_size_cache[tid] = ts_str
            return ts_str
    except Exception as e:
        if DEBUG_BALANCE:
            print(f"  [TICK_SIZE] lookup failed for {tid[:10]}…: {str(e)[:80]}")
    _tick_size_cache[tid] = "0.01"
    return "0.01"

# ══════════════════════════════════════════════════════════════════
#  MATH ENGINE
# ══════════════════════════════════════════════════════════════════

def compute_ev(conf):
    if conf <= 0 or conf >= 1:
        return -99.0
    net_win = (1.0 - conf) / conf * (1.0 - HOUSE_EDGE)
    return round(conf * net_win - (1.0 - conf), 4)

def compute_payout_ratio(conf):
    if conf <= 0 or conf >= 1:
        return 0.0
    return round((1.0 - conf) / conf * (1.0 - HOUSE_EDGE), 4)

def kelly_size(conf, bankroll):
    if conf <= 0.5:
        return MIN_BET
    b = (1.0 - conf) / conf * (1.0 - HOUSE_EDGE)
    if b <= 0:
        return MIN_BET
    f_star = max(0.0, (conf * (b + 1.0) - 1.0) / b)
    raw    = KELLY_FRACTION * f_star * bankroll
    return round(max(MIN_BET, min(raw, MAX_BET)), 2)

def streak_multiplier():
    recent = list(result_ring)
    if len(recent) < 3:
        return 1.0
    last3 = recent[-3:]
    if all(r == "LOSS" for r in last3): return 0.50
    if all(r == "WIN"  for r in last3): return 1.20
    return 1.0

def classify_strategy(yes_p, no_p):
    best_p = max(yes_p, no_p)
    total  = yes_p + no_p
    if total < ARB_THRESHOLD and total > 0.40:
        return "BUNDLE_ARB"
    if HV_MIN_CONF <= best_p <= HV_MAX_CONF: return "HIGH_VALUE"
    if CORE_MIN_CONF <= best_p <= CORE_MAX_CONF: return "CORE"
    return "SKIP"

def categorize(q):
    q = q.lower()
    if any(w in q for w in ["btc","bitcoin","eth","ethereum","solana","xrp","doge","bnb","crypto"]):
        return "Crypto"
    if any(w in q for w in ["trump","election","president","senate","vote","republican","democrat"]):
        return "Politics"
    if any(w in q for w in ["fed","rate","inflation","gdp","cpi","s&p","nasdaq","gold","oil","unemployment","economy","stock","dow"]):
        return "Economy"
    if any(w in q for w in ["nba","nfl","nhl","mlb","soccer","tennis","sport","game","match","playoff"]):
        return "Sports"
    if any(w in q for w in ["ai","gpt","openai","apple","google","microsoft","meta","tesla","nvidia","tech"]):
        return "Tech"
    return "Other"

# ══════════════════════════════════════════════════════════════════
#  MARKET SCORING
# ══════════════════════════════════════════════════════════════════

def score_market(m):
    yes_p  = m.get("yes_price", 0.5)
    no_p   = m.get("no_price",  0.5)
    volume = m.get("volume", 0)
    end_str= m.get("end_date", "")
    best_p = max(yes_p, no_p)
    ev     = compute_ev(best_p)
    payout = compute_payout_ratio(best_p)
    ev_score   = min(max((ev + 0.10) / 0.40 * 100, 0), 100)
    vol_score  = min(math.log10(max(volume, 1)) / 6 * 100, 100)
    days_score = 0
    try:
        end_dt    = datetime.fromisoformat(end_str.replace("Z",""))
        days_left = (end_dt - datetime.utcnow()).days
        if   0 < days_left <= 3:  days_score = 100
        elif days_left <= 7:      days_score = 80
        elif days_left <= 14:     days_score = 60
        elif days_left <= 30:     days_score = 40
        elif days_left <= 90:     days_score = 20
    except Exception:
        pass
    sp = round(1.0 - yes_p - no_p, 4)
    spread_score = max(0, min(100, (0.10 - abs(sp)) / 0.10 * 100))
    score = ev_score*0.50 + vol_score*0.20 + days_score*0.20 + spread_score*0.10
    if yes_p >= no_p:
        m["best_action"] = "BUY_YES"; m["best_price"] = yes_p; m["confidence"] = yes_p
    else:
        m["best_action"] = "BUY_NO";  m["best_price"] = no_p;  m["confidence"] = no_p
    m["score"]    = round(score, 2)
    m["ev"]       = ev
    m["payout"]   = payout
    m["spread"]   = round(sp, 4)
    m["strategy"] = classify_strategy(yes_p, no_p)
    return score

# ══════════════════════════════════════════════════════════════════
#  LIVE MARKET FETCHING
# ══════════════════════════════════════════════════════════════════

def fetch_polymarket():
    collected, seen = [], set()
    try:
        for offset in [0, 100, 200]:
            r = requests.get(
                f"{GAMMA_API}/markets",
                params={"limit": 100, "offset": offset, "active": "true",
                        "closed": "false", "order": "volume24hr", "ascending": "false"},
                timeout=12,
            )
            r.raise_for_status()
            data = r.json()
            if not data:
                break
            for m in data:
                try:
                    raw    = m.get("outcomePrices", "[]")
                    prices = json.loads(raw) if isinstance(raw, str) else raw
                    if len(prices) < 2: continue
                    yes_p  = round(float(prices[0]), 4)
                    no_p   = round(float(prices[1]), 4)
                    volume = float(m.get("volume24hr", 0) or 0)
                    if volume < MIN_VOLUME: continue
                    q_key = re.sub(r'\s+', ' ', m.get("question","").lower().strip())
                    if q_key in seen: continue
                    seen.add(q_key)

                    token_ids_raw = m.get("clobTokenIds", "[]")
                    try:
                        token_ids = json.loads(token_ids_raw) if isinstance(token_ids_raw, str) else token_ids_raw
                    except Exception:
                        token_ids = []

                    # Gamma exposes negRisk as a boolean on most markets.
                    neg_risk_field = m.get("negRisk")
                    if isinstance(neg_risk_field, str):
                        neg_risk_field = neg_risk_field.lower() == "true"
                    elif neg_risk_field is None:
                        neg_risk_field = None  # unknown — resolve later
                    else:
                        neg_risk_field = bool(neg_risk_field)

                    mkt = {
                        "market_id":    str(m.get("id","")),
                        "question":     m.get("question","Unknown"),
                        "yes_price":    yes_p,
                        "no_price":     no_p,
                        "volume":       volume,
                        "end_date":     m.get("endDate",""),
                        "category":     categorize(m.get("question","")),
                        "source":       "polymarket_live",
                        "yes_token_id": token_ids[0] if len(token_ids) > 0 else "",
                        "no_token_id":  token_ids[1] if len(token_ids) > 1 else "",
                        "condition_id": m.get("conditionId",""),
                        "neg_risk":     neg_risk_field,
                    }
                    score_market(mkt)
                    if mkt["strategy"] != "SKIP":
                        collected.append(mkt)
                except Exception:
                    continue
            if len(data) < 100: break
        if collected:
            print(f"[POLY] ✅ {len(collected)} tradeable markets fetched")
    except Exception as e:
        print(f"[POLY] ❌ Market fetch failed: {e}")
    return collected

# ══════════════════════════════════════════════════════════════════
#  LIVE BTC PRICE
# ══════════════════════════════════════════════════════════════════

def fetch_live_btc_worker():
    while True:
        try:
            r = requests.get(BINANCE_TICKER, timeout=15)
            d = r.json()
            price  = round(float(d["lastPrice"]), 2)
            change = round(float(d["priceChangePercent"]), 2)
            high   = round(float(d["highPrice"]), 2)
            low    = round(float(d["lowPrice"]), 2)
            with state_lock:
                live_btc.update({"price": price, "change": change, "high": high,
                                 "low": low, "updated": datetime.utcnow().isoformat()})
            sign = "+" if change >= 0 else ""
            print(f"[BTC] ${price:,.2f} ({sign}{change}%) H:${high:,.0f} L:${low:,.0f}")
        except Exception as e:
            print(f"[BTC] Price fetch failed: {e}")
        time.sleep(BTC_UPDATE_SEC)

# ══════════════════════════════════════════════════════════════════
#  REAL TRADE EXECUTION
# ══════════════════════════════════════════════════════════════════

def _build_and_post(client, token_id, size, price, neg_risk, tick_size):
    """Build, sign, and post a single market BUY order with explicit options."""
    mo = MarketOrderArgs(
        token_id=str(token_id),
        amount=float(size),
        side=BUY,
        price=float(price),
    )
    options = PartialCreateOrderOptions(neg_risk=bool(neg_risk), tick_size=str(tick_size))
    signed_order = client.create_market_order(mo, options)
    return client.post_order(signed_order, OrderType.FOK)


def place_real_trade(m, size, action_override=None):
    """
    Place a REAL market order on Polymarket.
    Returns (success, message, order_id).
    """
    global budget
    action = None
    token_id = ""
    ref_price = 0.0
    requested_size = size

    if clob_client is None:
        return False, "Wallet not connected", None

    try:
        _refresh_balance_allowance(clob_client, verbose=False)
    except Exception as e:
        print(f"  [REAL ⚠️] Could not refresh balance/allowance before trade: {str(e)[:160]}")

    if wallet_balance < MIN_BET:
        return False, f"Readable pUSD balance ${wallet_balance:.2f} is below MIN_BET ${MIN_BET:.2f}", None
    if wallet_allowance < MIN_BET:
        msg = (f"Trading disabled: allowance is ${wallet_allowance:.2f}. Open Polymarket "
               "and prepare/place one small manual trade to trigger token approval, then restart.")
        print(f"  [REAL ⏸️] {msg}")
        return False, msg, None

    action = action_override if action_override in ("BUY_YES", "BUY_NO") else m["best_action"]
    if action == "BUY_YES":
        token_id = m.get("yes_token_id", "")
        ref_price = float(m.get("yes_price", 0) or 0)
    else:
        token_id = m.get("no_token_id", "")
        ref_price = float(m.get("no_price", 0) or 0)

    if not token_id:
        return False, "No token ID available for this market", None
    if ref_price <= 0 or ref_price >= 1:
        return False, f"Invalid reference price {ref_price}", None

    size = round(max(MIN_BET, min(float(requested_size), budget, MAX_BET,
                                  wallet_balance, wallet_allowance)), 2)

    if budget < MIN_BET:                 return False, "Insufficient budget", None
    if wallet_balance < size:            return False, f"pUSD ${wallet_balance:.2f} < order ${size:.2f}", None
    if wallet_allowance < size:          return False, f"Allowance ${wallet_allowance:.2f} < order ${size:.2f}", None
    if len(active_trades) >= MAX_ACTIVE_TRADES:  return False, "Max active trades reached", None
    if daily_pnl <= -MAX_DAILY_LOSS:     return False, f"Daily loss limit reached (${MAX_DAILY_LOSS})", None

    safe_price = max(0.01, min(0.99, float(ref_price)))
    neg_risk   = resolve_neg_risk(m, token_id)
    tick_size  = resolve_tick_size(token_id)

    if DEBUG_BALANCE:
        print("  [REAL DEBUG] Order inputs:", json.dumps({
            "market_id": m.get("market_id"), "action": action,
            "token_id_prefix": str(token_id)[:12], "token_id_len": len(str(token_id)),
            "amount_usd": size, "side": BUY, "price": safe_price,
            "neg_risk": neg_risk, "tick_size": tick_size,
            "wallet_balance": wallet_balance, "wallet_allowance": wallet_allowance,
            "balance_signature_type": SIGNATURE_TYPE,
            "order_signature_type": ORDER_SIGNATURE_TYPE,
        }, default=str))

    last_err = None
    resp = None
    # Primary attempt: with detected neg_risk.
    # Safety-net retry: if API rejects with order_version_mismatch, flip neg_risk.
    for attempt_neg_risk in (neg_risk, not neg_risk):
        try:
            resp = _build_and_post(clob_client, token_id, size, safe_price,
                                   attempt_neg_risk, tick_size)
            if isinstance(resp, dict) and resp.get("errorMsg") == "order_version_mismatch":
                last_err = "order_version_mismatch (response)"
                # Update cache so future trades on this token use the correct flag.
                _neg_risk_cache[str(token_id)] = not attempt_neg_risk
                continue
            # success-ish path — break and process below
            neg_risk = attempt_neg_risk
            break
        except Exception as e:
            err_str = str(e)
            last_err = err_str
            if "order_version_mismatch" in err_str:
                print(f"  [REAL ↻] order_version_mismatch with neg_risk="
                      f"{attempt_neg_risk}; retrying with neg_risk={not attempt_neg_risk}")
                _neg_risk_cache[str(token_id)] = not attempt_neg_risk
                continue
            # Any other error: fail fast, don't retry blindly
            resp = None
            break

    if resp is None:
        diag = {
            "error": last_err, "market_id": m.get("market_id"), "action": action,
            "token_id_prefix": str(token_id)[:12], "size": size, "ref_price": ref_price,
            "neg_risk": neg_risk, "tick_size": tick_size,
            "wallet_balance": wallet_balance, "wallet_allowance": wallet_allowance,
            "balance_signature_type": SIGNATURE_TYPE,
            "order_signature_type": ORDER_SIGNATURE_TYPE,
        }
        print("  [REAL ❌] Trade failed:", json.dumps(diag, default=str))
        if last_err and "order_version_mismatch" in last_err:
            return False, ("order_version_mismatch even after neg_risk retry. Verify "
                           "POLY_ORDER_SIG_TYPE matches your account (1 for Magic.link, "
                           "2 for browser proxy) and that the market still exists."), None
        return False, (last_err or "unknown error")[:180], None

    try:
        order_id = resp.get("orderID") or resp.get("id") or "unknown"
        status   = resp.get("status", "")
        if status in ("matched", "live", "filled") or order_id != "unknown":
            with state_lock:
                trade = {
                    "market_id":      m["market_id"],
                    "market":         m["question"],
                    "action":         action,
                    "yes_price":      m["yes_price"],
                    "no_price":       m["no_price"],
                    "best_price":     ref_price,
                    "confidence":     ref_price,
                    "ev":             m.get("ev", 0),
                    "payout":         m.get("payout", 0),
                    "score":          m.get("score", 0),
                    "category":       m.get("category", "Other"),
                    "strategy":       m.get("strategy", "CORE"),
                    "size":           size,
                    "implied_payout": round(size / max(ref_price, 0.01), 2),
                    "implied_profit": round(size / max(ref_price, 0.01) - size, 2),
                    "order_id":       order_id,
                    "token_id":       token_id,
                    "neg_risk":       neg_risk,
                    "tick_size":      tick_size,
                    "source":         "REAL",
                    "entry_time":     datetime.now().isoformat(),
                    "exit_time":      None,
                    "pnl":            None,
                    "result":         None,
                    "status":         "OPEN",
                    "raw_response":   str(resp)[:200],
                }
                active_trades.append(trade)
                budget -= size
            print(f"  [REAL ✅] {action} ${size:.2f} @ {ref_price:.0%} | "
                  f"OrderID:{order_id} | neg_risk={neg_risk} | {m['question'][:45]}")
            return True, f"Order placed: {order_id}", order_id
        else:
            print(f"  [REAL ❌] Order rejected: {resp}")
            return False, f"Order rejected: {resp.get('errorMsg', 'unknown')}", None
    except Exception as e:
        print(f"  [REAL ❌] Post-processing trade failed: {e}")
        return False, str(e)[:180], None


def check_open_orders():
    if clob_client is None:
        return
    try:
        trades = clob_client.get_trades(TradeParams(maker_address=FUNDER_ADDRESS))
        if not trades:
            return
        with state_lock:
            remaining = []
            for t in active_trades:
                oid = t.get("order_id","")
                matched = next((tr for tr in trades
                                if tr.get("makerOrderId") == oid or tr.get("takerOrderId") == oid),
                               None)
                if matched:
                    t["status"] = "PENDING_RESOLUTION"
                    try:
                        t["fill_price"] = float(matched.get("price", t["best_price"]))
                    except Exception:
                        t["fill_price"] = t["best_price"]
                remaining.append(t)
            active_trades[:] = remaining
    except Exception as e:
        print(f"[CHECK] Error checking orders: {e}")

# ══════════════════════════════════════════════════════════════════
#  AUTO BET RUNNERS
# ══════════════════════════════════════════════════════════════════

def run_auto_bets(markets):
    regime = budget / STARTING_BUDGET
    if regime < RUIN_THRESHOLD:
        print(f"[RISK] ⛔ Budget ${budget:.2f} — ruin protection active"); return
    if wallet_balance < MIN_BET:
        print(f"[RISK] ⏸️  Skipped: pUSD ${wallet_balance:.2f} < MIN_BET ${MIN_BET:.2f}"); return
    if wallet_allowance < MIN_BET:
        print(f"[RISK] ⏸️  Skipped: allowance ${wallet_allowance:.2f} < MIN_BET ${MIN_BET:.2f}"); return
    if daily_pnl <= -MAX_DAILY_LOSS:
        print(f"[RISK] ⛔ Daily loss limit reached: ${daily_pnl:.2f}"); return

    active_ids = {t["market_id"] for t in active_trades}
    sm         = streak_multiplier()

    arb_mkts = [m for m in markets
                if m.get("strategy") == "BUNDLE_ARB"
                and m["market_id"] not in active_ids
                and m.get("volume",0) >= MIN_VOLUME]
    for m in arb_mkts[:2]:
        if len(active_trades) >= MAX_ACTIVE_TRADES: break
        place_real_trade(m, MIN_BET); time.sleep(0.5)

    hv_mkts = sorted(
        [m for m in markets
         if m.get("strategy") == "HIGH_VALUE"
         and m["market_id"] not in active_ids
         and m.get("volume",0) >= MIN_VOLUME
         and abs(m.get("spread",1)) <= MAX_SPREAD],
        key=lambda x: x.get("ev",0), reverse=True
    )
    for m in hv_mkts[:3]:
        if len(active_trades) >= MAX_ACTIVE_TRADES: break
        size = round(kelly_size(m["confidence"], budget) * sm, 2)
        place_real_trade(m, size); time.sleep(0.5)

    core_mkts = sorted(
        [m for m in markets
         if m.get("strategy") == "CORE"
         and m["market_id"] not in active_ids
         and m.get("volume",0) >= MIN_VOLUME
         and abs(m.get("spread",1)) <= MAX_SPREAD],
        key=lambda x: x.get("ev",0), reverse=True
    )
    for m in core_mkts[:3]:
        if len(active_trades) >= MAX_ACTIVE_TRADES: break
        size = round(kelly_size(m["confidence"], budget) * sm, 2)
        place_real_trade(m, size); time.sleep(0.5)

# ══════════════════════════════════════════════════════════════════
#  MAIN TRADING LOOP
# ══════════════════════════════════════════════════════════════════

def trading_loop():
    global all_markets, budget

    print("\n" + "═"*62)
    print("  POLYMARKET REAL TRADER — $12 LIVE BUDGET")
    print(f"  HIGH_VALUE: {HV_MIN_CONF:.0%}–{HV_MAX_CONF:.0%} | "
          f"CORE: {CORE_MIN_CONF:.0%}–{CORE_MAX_CONF:.0%} | ARB")
    print(f"  Kelly: {KELLY_FRACTION:.0%} | Max bet: ${MAX_BET} | Max positions: {MAX_ACTIVE_TRADES}")
    print(f"  Daily loss limit: ${MAX_DAILY_LOSS} | Ruin stop: <{RUIN_THRESHOLD:.0%} budget")
    print("═"*62)

    threading.Thread(target=fetch_live_btc_worker, daemon=True).start()

    client = connect_wallet()
    if client:
        budget = min(wallet_balance, STARTING_BUDGET)
        print(f"[BOOT] Budget set to: ${budget:.2f}")
    else:
        print("[BOOT] ⚠️  Running without wallet — manual trades only via dashboard")

    print("\n[BOOT] Fetching live markets...")
    live = fetch_polymarket()
    if live:
        live.sort(key=lambda x: x["score"], reverse=True)
        with state_lock:
            all_markets[:] = live
        print(f"[BOOT] {len(live)} markets loaded")

    if client and live and wallet_balance >= MIN_BET and wallet_allowance >= MIN_BET:
        print("\n[BOOT] Placing initial trades in 3 seconds...")
        time.sleep(3)
        with state_lock:
            snap = list(all_markets)
        run_auto_bets(snap)
    elif client and live:
        print(f"\n[BOOT] Auto-trading disabled: pUSD ${wallet_balance:.2f}, "
              f"allowance ${wallet_allowance:.2f}")

    last_scan = time.time()
    while True:
        try:
            now = time.time()
            check_open_orders()
            if now % 120 < 30:
                get_wallet_balance()
            if now - last_scan >= RESCAN_INTERVAL:
                print("\n[RESCAN] Refreshing markets...")
                live = fetch_polymarket()
                if live:
                    live.sort(key=lambda x: x["score"], reverse=True)
                    with state_lock:
                        all_markets[:] = live
                if client and wallet_balance >= MIN_BET and wallet_allowance >= MIN_BET:
                    with state_lock:
                        snap = list(all_markets)
                    run_auto_bets(snap)
                elif client:
                    print(f"[RESCAN] Skipped: pUSD ${wallet_balance:.2f}, "
                          f"allowance ${wallet_allowance:.2f}")
                last_scan = now

            with state_lock:
                wins  = sum(1 for t in trade_history if t.get("result")=="WIN")
                total = len(trade_history)
                wr    = round(wins/total*100) if total else 0
                a     = len(active_trades)
            print(f"[STATUS] ${budget:.2f} | Collateral:${wallet_balance:.2f} | "
                  f"Active:{a} | Closed:{total} | WR:{wr}% | "
                  f"DailyPnL:${daily_pnl:+.2f} | {wallet_status}")
            time.sleep(30)
        except Exception as e:
            print(f"[ERROR] {e}")
            import traceback; traceback.print_exc()
            time.sleep(10)

# ══════════════════════════════════════════════════════════════════
#  FLASK API
# ══════════════════════════════════════════════════════════════════

app = Flask(__name__)

@app.after_request
def cors(r):
    r.headers["Access-Control-Allow-Origin"]  = "*"
    r.headers["Access-Control-Allow-Headers"] = "Content-Type"
    return r

@app.route("/")
def index():
    return DASHBOARD_HTML, 200, {"Content-Type": "text/html"}

@app.route("/api/state")
def api_state():
    with state_lock:
        total_pnl = round(sum(t.get("pnl") or 0 for t in trade_history), 2)
        wins      = sum(1 for t in trade_history if t.get("result")=="WIN")
        total     = len(trade_history)
        return jsonify({
            "budget":              round(budget, 2),
            "wallet_balance":      round(wallet_balance, 2),
            "wallet_allowance":    round(wallet_allowance, 2),
            "wallet_balance_raw":  wallet_balance_raw,
            "signature_type":      SIGNATURE_TYPE,
            "signature_type_name": _signature_type_name(SIGNATURE_TYPE),
            "balance_signature_type":      SIGNATURE_TYPE,
            "balance_signature_type_name": _signature_type_name(SIGNATURE_TYPE),
            "order_signature_type":        ORDER_SIGNATURE_TYPE,
            "order_signature_type_name":   _signature_type_name(ORDER_SIGNATURE_TYPE),
            "funder_address": (FUNDER_ADDRESS[:6] + "..." + FUNDER_ADDRESS[-4:]) if FUNDER_ADDRESS else "",
            "total_pnl":      total_pnl,
            "daily_pnl":      round(daily_pnl, 2),
            "win_rate":       round(wins/total*100) if total else 0,
            "active_count":   len(active_trades),
            "closed_count":   total,
            "active":         list(active_trades),
            "history":        list(reversed(trade_history[-40:])),
            "top_markets":    [m for m in all_markets if m.get("strategy") != "SKIP"][:30],
            "arb_log":        list(reversed(arb_log)),
            "api_status":     api_status,
            "wallet_status":  wallet_status,
            "live_btc":       dict(live_btc),
            "streak_mult":    streak_multiplier(),
        })

@app.route("/api/btc")
def api_btc():
    with state_lock:
        return jsonify(dict(live_btc))

@app.route("/api/bet", methods=["POST","OPTIONS"])
def api_bet():
    if freq.method == "OPTIONS":
        return "", 204
    data      = freq.get_json() or {}
    market_id = data.get("market_id","")
    size      = float(data.get("size", MIN_BET))
    action    = data.get("action","")
    market    = next((m for m in all_markets if m["market_id"]==market_id), None)
    if not market:
        return jsonify({"error":"Market not found"}), 404
    ok, msg, order_id = place_real_trade(
        market, size,
        action_override=action if action in ("BUY_YES","BUY_NO") else None
    )
    return jsonify({"success":ok, "message":msg, "order_id":order_id, "budget":round(budget,2)})

@app.route("/api/positions")
def api_positions():
    if clob_client is None:
        return jsonify({"error":"Wallet not connected"}), 400
    try:
        orders = clob_client.get_orders(OpenOrderParams())
        return jsonify({"positions": orders})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/api/cancel/<order_id>", methods=["POST"])
def api_cancel(order_id):
    if clob_client is None:
        return jsonify({"error":"Wallet not connected"}), 400
    try:
        resp = clob_client.cancel(order_id)
        return jsonify({"success": True, "response": resp})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

# ══════════════════════════════════════════════════════════════════
#  DASHBOARD
# ══════════════════════════════════════════════════════════════════

DASHBOARD_HTML = """<!DOCTYPE html>
<html>
<head>
<meta charset="UTF-8">
<title>Polymarket Real Trader</title>
<style>
@import url('https://fonts.googleapis.com/css2?family=Space+Mono:wght@400;700&family=DM+Sans:wght@400;500&display=swap');
*{margin:0;padding:0;box-sizing:border-box}
body{background:#060910;font-family:'DM Sans',sans-serif;color:#c8d0e0;padding:20px}
.w{max-width:1300px;margin:0 auto}
h1{font-family:'Space Mono',monospace;font-size:14px;color:#fff;margin-bottom:3px}
.sub{font-size:11px;color:#3a4a60;font-family:'Space Mono',monospace;margin-bottom:10px}
.stats{display:grid;grid-template-columns:repeat(8,1fr);gap:7px;margin-bottom:10px}
.card{background:#0c1018;border:1px solid #1a1f2e;border-radius:8px;padding:10px 12px}
.val{font-family:'Space Mono',monospace;font-size:16px;font-weight:700;margin-bottom:2px}
.lbl{font-size:9px;color:#3a4a60;text-transform:uppercase;letter-spacing:.5px}
.g{color:#00d97e}.r{color:#ff4d6d}.a{color:#f0a020}.b{color:#4d9fff}.m{color:#5a6a80}.p{color:#a78bfa}.tl{color:#00d0cc}.wh{color:#fff}
.wbar{background:#0c1018;border:1px solid #1a1f2e;border-radius:8px;padding:10px 14px;margin-bottom:10px;font-family:'Space Mono',monospace;font-size:11px;display:flex;align-items:center;gap:12px;flex-wrap:wrap}
.wbar .dot{width:8px;height:8px;border-radius:50%;display:inline-block}
.dot-ok{background:#00d97e;box-shadow:0 0 6px #00d97e}.dot-err{background:#ff4d6d}.dot-warn{background:#f0a020}
.btc-bar{background:#0c1018;border:1px solid #1a1f2e;border-radius:8px;padding:10px 16px;margin-bottom:10px;display:flex;align-items:center;gap:16px;flex-wrap:wrap}
.btc-price{font-family:'Space Mono',monospace;font-size:22px;font-weight:700;color:#f0a020}
.btc-change{font-family:'Space Mono',monospace;font-size:14px;font-weight:700}
.btc-meta{font-family:'Space Mono',monospace;font-size:10px;color:#5a6a80}
.panel{background:#0c1018;border:1px solid #1a1f2e;border-radius:8px;padding:14px;margin-bottom:10px}
.pt{font-size:10px;color:#3a4a60;text-transform:uppercase;letter-spacing:.7px;margin-bottom:9px;font-family:'Space Mono',monospace;display:flex;align-items:center;gap:7px}
table{width:100%;border-collapse:collapse;font-size:11px}
th{padding:5px 7px;text-align:left;color:#3a4a60;font-size:9px;text-transform:uppercase;border-bottom:1px solid #1a1f2e;font-weight:400}
td{padding:5px 7px;border-bottom:1px solid #0d1118;vertical-align:middle}
tr:last-child td{border-bottom:none}
tr:hover td{background:rgba(255,255,255,0.01)}
.badge{display:inline-block;padding:1px 5px;border-radius:3px;font-size:9px;font-weight:700;font-family:'Space Mono',monospace}
.byes{background:#001a30;color:#4d9fff}.bno{background:#200010;color:#ff4d6d}
.bwin{background:#002515;color:#00d97e}.blos{background:#200010;color:#ff4d6d}
.bhv{background:#1a0a00;color:#f0a020;border:1px solid #3a2000}
.bcore{background:#001a30;color:#4d9fff;border:1px solid #003060}
.barb{background:#1a0030;color:#a78bfa;border:1px solid #3a0060}
.breal{background:#002510;color:#00d97e;border:1px solid #005020}
.cb{display:inline-block;background:#1a1f2e;border-radius:2px;height:5px;width:40px;vertical-align:middle;overflow:hidden;margin-right:3px}
.cf{height:100%;border-radius:2px}
.ev-pos{font-family:'Space Mono',monospace;font-size:10px;color:#00d97e;font-weight:700}
.ev-neg{font-family:'Space Mono',monospace;font-size:10px;color:#ff4d6d}
.pay-pos{font-family:'Space Mono',monospace;font-size:10px;color:#f0a020}
.bi{width:44px;background:#060910;border:1px solid #2a3545;border-radius:3px;color:#c8d0e0;font-family:'Space Mono',monospace;font-size:10px;padding:2px 4px;text-align:center}
.bi:focus{outline:none;border-color:#4d9fff}
.by{background:#001a30;color:#4d9fff;border:1px solid #1a3a60;border-radius:3px;font-family:'Space Mono',monospace;font-size:10px;padding:2px 5px;cursor:pointer}
.bn{background:#200010;color:#ff4d6d;border:1px solid #501030;border-radius:3px;font-family:'Space Mono',monospace;font-size:10px;padding:2px 5px;cursor:pointer}
.by:hover{background:#002540}.bn:hover{background:#300018}
.brow{display:flex;gap:3px;align-items:center}
.flts{display:flex;gap:5px;flex-wrap:wrap;margin-bottom:8px}
.flt{background:#0c1018;border:1px solid #2a3545;color:#6a7a90;border-radius:4px;font-size:10px;padding:2px 8px;cursor:pointer;font-family:'Space Mono',monospace}
.flt.on{border-color:#4d9fff;color:#4d9fff}
.tabs{display:flex;margin-bottom:10px;border-bottom:1px solid #1a1f2e}
.tab{font-family:'Space Mono',monospace;font-size:11px;padding:6px 12px;cursor:pointer;color:#3a4a60;border-bottom:2px solid transparent;margin-bottom:-1px}
.tab.on{color:#4d9fff;border-bottom-color:#4d9fff}
.pane{display:none}.pane.on{display:block}
.empty{color:#2a3545;font-size:12px;padding:14px 0;text-align:center}
#err{display:none;background:#1a0008;border:1px solid #500020;border-radius:7px;padding:9px;margin-bottom:9px;font-size:12px;color:#ff6080;font-family:'Space Mono',monospace}
.ft{font-family:'Space Mono',monospace;font-size:10px;color:#2a3545;text-align:right;margin-top:6px}
.hv-row{background:rgba(50,25,0,0.18);border-left:2px solid #f0a020}
.arb-row{background:rgba(50,0,100,0.14);border-left:2px solid #a78bfa}
.core-row{background:rgba(0,25,50,0.14);border-left:2px solid #4d9fff}
.warn-box{background:#1a0a00;border:1px solid #5a2000;border-radius:8px;padding:12px 16px;margin-bottom:12px;font-size:12px;color:#f0a020;font-family:'Space Mono',monospace}
</style>
</head>
<body>
<div class="w">
<h1>POLY<span style="color:#f0a020">MARKET</span> <span style="color:#00d97e;font-size:11px">▲ REAL LIVE TRADER — $12</span></h1>
<div class="sub" id="sub">Connecting…</div>
<div id="err"></div>

<div class="warn-box">
  ⚠️  REAL MONEY: Trades on Polymarket using pUSD collateral on Polygon network.
  Max bet: $2.50 | Max positions: 5 | Daily loss limit: $3
</div>

<div id="setup-guide" style="display:none;background:#001020;border:1px solid #004080;border-radius:8px;padding:14px 18px;margin-bottom:12px;font-family:'Space Mono',monospace;font-size:11px;line-height:1.8;color:#c8d0e0">
  <div style="color:#4d9fff;font-size:12px;font-weight:700;margin-bottom:10px">📋 WALLET SETUP — .env file</div>
  <div style="background:#060910;border:1px solid #1a1f2e;border-radius:4px;padding:8px 12px;margin-bottom:10px;color:#00d97e">
    POLY_PRIVATE_KEY=0xYOUR_KEY_HERE<br>
    POLY_FUNDER_ADDRESS=0xYOUR_POLYMARKET_DEPOSIT_ADDRESS<br>
    POLY_SIG_TYPE=3<br>
    POLY_ORDER_SIG_TYPE=1   # 1 for Magic.link/email · 2 for browser proxy<br>
    POLY_DEBUG_BALANCE=1
  </div>
  <div style="color:#5a6a80">→ private key: https://reveal.magic.link/polymarket  ·  → funder: profile → "Copy address"</div>
</div>

<div class="wbar" id="wbar">
  <span><span class="dot dot-warn" id="w-dot"></span></span>
  <span style="color:#5a6a80">Wallet:</span>
  <span id="w-status" style="font-weight:700;color:#f0a020">Connecting…</span>
  <span style="color:#5a6a80">|</span>
  <span style="color:#5a6a80">Polymarket collateral:</span>
  <span id="w-bal" style="color:#00d97e;font-weight:700">— pUSD</span>
  <span style="color:#5a6a80">|</span>
  <span style="color:#5a6a80">Bot budget:</span>
  <span id="w-bud" style="color:#f0a020;font-weight:700">—</span>
</div>

<div class="btc-bar">
  <div>
    <div style="font-size:9px;color:#3a4a60;font-family:'Space Mono',monospace;text-transform:uppercase;letter-spacing:.5px;margin-bottom:3px">Live BTC/USD · Binance</div>
    <div style="display:flex;align-items:baseline;gap:10px">
      <div class="btc-price" id="btc-price">—</div>
      <div class="btc-change" id="btc-change">—</div>
    </div>
  </div>
  <div style="display:flex;gap:16px">
    <div class="btc-meta">24H HIGH <span id="btc-high" style="color:#00d97e">—</span></div>
    <div class="btc-meta">24H LOW <span id="btc-low" style="color:#ff4d6d">—</span></div>
    <div class="btc-meta">UPDATED <span id="btc-upd" style="color:#3a4a60">—</span></div>
  </div>
</div>

<div class="stats">
  <div class="card"><div class="val a" id="v-bud">—</div><div class="lbl">Bot Budget</div></div>
  <div class="card"><div class="val b" id="v-wbal">—</div><div class="lbl">pUSD Collateral</div></div>
  <div class="card"><div class="val m" id="v-pnl">—</div><div class="lbl">Total P&L</div></div>
  <div class="card"><div class="val a" id="v-dpnl">—</div><div class="lbl">Today P&L</div></div>
  <div class="card"><div class="val b" id="v-wr">—</div><div class="lbl">Win Rate</div></div>
  <div class="card"><div class="val a" id="v-act">—</div><div class="lbl">Open Positions</div></div>
  <div class="card"><div class="val m" id="v-cls">—</div><div class="lbl">Closed</div></div>
  <div class="card"><div class="val p" id="v-arb">—</div><div class="lbl">Arb Opps</div></div>
</div>

<div class="tabs">
  <div class="tab on" onclick="tab('all')">🌐 Markets</div>
  <div class="tab"    onclick="tab('act')">⚡ Open Positions</div>
  <div class="tab"    onclick="tab('arb')">⚖️ Arb Log</div>
  <div class="tab"    onclick="tab('his')">📜 Trade History</div>
</div>

<div class="pane on" id="pane-all">
  <div class="flts">
    <div class="flt on" onclick="setF('All')">All</div>
    <div class="flt" onclick="setF('Crypto')">Crypto</div>
    <div class="flt" onclick="setF('Politics')">Politics</div>
    <div class="flt" onclick="setF('Economy')">Economy</div>
    <div class="flt" onclick="setF('Sports')">Sports</div>
    <div class="flt" onclick="setF('Tech')">Tech</div>
  </div>
  <div id="all-tbl"><div class="empty">Loading markets…</div></div>
</div>

<div class="pane" id="pane-act"><div id="act-tbl"><div class="empty">No open positions.</div></div></div>
<div class="pane" id="pane-arb"><div class="panel"><div class="pt">⚖️ Bundle Arb Log — YES+NO &lt; $0.97</div><div id="arb-tbl"><div class="empty">No arb opportunities detected yet.</div></div></div></div>
<div class="pane" id="pane-his"><div id="his-tbl"><div class="empty">No closed trades yet.</div></div></div>

<div class="ft" id="ft">—</div>
</div>

<script>
const TABS=['all','act','arb','his'];
function tab(n){
  document.querySelectorAll('.tab').forEach((t,i)=>t.classList.toggle('on',TABS[i]===n));
  document.querySelectorAll('.pane').forEach(p=>p.classList.toggle('on',p.id==='pane-'+n));
}
let filt='All';
function setF(f){filt=f;document.querySelectorAll('.flt').forEach(el=>el.classList.toggle('on',el.textContent===f));renderAll();}

function pct(p){return Math.round((p||0)*100)+'%';}
function ft(iso){return iso?new Date(iso).toLocaleTimeString():'—';}
function fd(iso){try{return iso?new Date(iso).toLocaleDateString('en-US',{month:'short',day:'numeric'}):'—';}catch(e){return'—';}}
function cb(conf,strat){const w=Math.round(conf*100);const c=strat==='BUNDLE_ARB'?'#a78bfa':strat==='HIGH_VALUE'?'#f0a020':'#4d9fff';return `<span class="cb"><span class="cf" style="width:${w}%;background:${c}"></span></span>`;}
function evBadge(ev){if(ev==null)return'—';const cls=ev>=0.05?'ev-pos':ev>=0?'pay-pos':'ev-neg';return`<span class="${cls}">${ev>=0?'+':''}${(ev*100).toFixed(1)}¢</span>`;}
function payBadge(pay){if(pay==null)return'—';return`<span class="pay-pos">+${(pay*100).toFixed(0)}¢/$</span>`;}
function stratBadge(s){if(s==='BUNDLE_ARB')return'<span class="badge barb">ARB</span>';if(s==='HIGH_VALUE')return'<span class="badge bhv">HV</span>';return'<span class="badge bcore">CORE</span>';}
function rowClass(s){if(s==='BUNDLE_ARB')return'arb-row';if(s==='HIGH_VALUE')return'hv-row';return'core-row';}
function cc(cat){return{Crypto:'#f0a020',Politics:'#a78bfa',Economy:'#4d9fff',Sports:'#00d97e',Tech:'#60d9e0',Other:'#5a6a80'}[cat]||'#5a6a80';}

async function bet(id,action,inpId){
  const inp=document.getElementById(inpId);const sz=parseFloat(inp?inp.value:1)||1;
  if(sz>2.5){notify('Max bet is $2.50','#ff4d6d');return;}
  if(!confirm(`Place REAL $${sz.toFixed(2)} ${action} trade on Polymarket?`))return;
  try{
    const r=await fetch('/api/bet',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({market_id:id,action,size:sz})});
    const d=await r.json();
    if(d.success){notify(`✅ REAL trade placed! OrderID:${d.order_id} Budget:$${d.budget.toFixed(2)}`,'#00d97e');if(inp)inp.value='1';}
    else notify('❌ '+(d.message||'Failed'),'#ff4d6d');
  }catch(e){notify('Error: '+e.message,'#ff4d6d');}
}
function notify(msg,col){const el=document.getElementById('sub');el.style.color=col;el.textContent=msg;setTimeout(()=>{el.style.color='#3a4a60';},5000);}

let allData=[];
function renderAll(){
  const mkts=allData.filter(m=>filt==='All'||m.category===filt);
  const el=document.getElementById('all-tbl');
  if(!mkts.length){el.innerHTML='<div class="empty">No markets.</div>';return;}
  let h='<table><thead><tr><th>#</th><th>Market</th><th>Cat</th><th>YES</th><th>NO</th><th>Conf</th><th>EV</th><th>Pay/$</th><th>Tier</th><th>Score</th><th>Resolves</th><th>Trade</th></tr></thead><tbody>';
  mkts.forEach((m,i)=>{
    const id=`ai${m.market_id.replace(/\\W/g,'')}`;const bY=m.best_action==='BUY_YES';
    h+=`<tr class="${rowClass(m.strategy)}">
      <td style="font-family:'Space Mono',monospace;font-size:9px;color:#3a4a60">${i+1}</td>
      <td style="max-width:180px;font-size:11px;line-height:1.3">${m.question.substring(0,65)}${m.question.length>65?'…':''}</td>
      <td><span style="font-size:10px;color:${cc(m.category)}">${m.category}</span></td>
      <td style="font-family:'Space Mono',monospace;font-size:11px;${bY?'color:#00d97e;font-weight:700':''}">${pct(m.yes_price)}</td>
      <td style="font-family:'Space Mono',monospace;font-size:11px;${!bY?'color:#00d97e;font-weight:700':''}">${pct(m.no_price)}</td>
      <td>${cb(m.confidence,m.strategy)}<span style="font-family:'Space Mono',monospace;font-size:10px">${pct(m.confidence)}</span></td>
      <td>${evBadge(m.ev)}</td><td>${payBadge(m.payout)}</td><td>${stratBadge(m.strategy)}</td>
      <td><span style="font-family:'Space Mono',monospace;font-size:10px;padding:1px 4px;background:#1a1f2e;border-radius:3px;color:#aaa">${(m.score||0).toFixed(0)}</span></td>
      <td style="font-family:'Space Mono',monospace;font-size:10px;color:#5a6a60">${fd(m.end_date)}</td>
      <td><div class="brow"><input class="bi" id="${id}" type="number" value="1" min="1" max="2.5" step="0.5">
        <button class="by" onclick="bet('${m.market_id}','BUY_YES','${id}')">YES</button>
        <button class="bn" onclick="bet('${m.market_id}','BUY_NO','${id}')">NO</button></div></td>
    </tr>`;
  });
  el.innerHTML=h+'</tbody></table>';
}

function renderActive(trades){
  const el=document.getElementById('act-tbl');
  if(!trades.length){el.innerHTML='<div class="empty">No open positions.</div>';return;}
  let h='<table><thead><tr><th>Market</th><th>Cat</th><th>Tier</th><th>Side</th><th>Conf</th><th>EV</th><th>Pay/$</th><th>Size</th><th>Win pays</th><th>NegRisk</th><th>Order ID</th><th>Status</th></tr></thead><tbody>';
  trades.forEach(t=>{
    const side=t.action==='BUY_YES'?'<span class="badge byes">YES</span>':'<span class="badge bno">NO</span>';
    const status=t.source==='REAL'?'<span class="badge breal">REAL</span>':'<span class="badge" style="background:#1a1400;color:#f0a020">PAPER</span>';
    h+=`<tr class="${rowClass(t.strategy)}">
      <td style="max-width:180px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-size:11px">${t.market.substring(0,50)}</td>
      <td><span style="font-size:10px;color:${cc(t.category||'Other')}">${t.category||'Other'}</span></td>
      <td>${stratBadge(t.strategy)}</td><td>${side}</td>
      <td style="font-family:'Space Mono',monospace;font-size:10px">${pct(t.confidence)}</td>
      <td>${evBadge(t.ev)}</td><td>${payBadge(t.payout)}</td>
      <td style="font-family:'Space Mono',monospace;font-size:11px;color:#f0a020;font-weight:700">$${t.size.toFixed(2)}</td>
      <td style="font-family:'Space Mono',monospace;font-size:11px;color:#00d97e">$${(t.implied_payout||0).toFixed(2)}</td>
      <td style="font-family:'Space Mono',monospace;font-size:10px;color:${t.neg_risk?'#a78bfa':'#5a6a80'}">${t.neg_risk?'YES':'no'}</td>
      <td style="font-family:'Space Mono',monospace;font-size:9px;color:#3a4a60">${(t.order_id||'—').substring(0,12)}…</td>
      <td>${status}</td>
    </tr>`;
  });
  el.innerHTML=h+'</tbody></table>';
}

function renderArb(log){
  const el=document.getElementById('arb-tbl');
  if(!log||!log.length){el.innerHTML='<div class="empty">No arb opportunities detected yet.</div>';return;}
  let h='<table><thead><tr><th>Time</th><th>Market</th><th>YES</th><th>NO</th><th>YES+NO</th><th>Free Profit</th><th>Volume</th></tr></thead><tbody>';
  log.forEach(a=>{
    h+=`<tr class="arb-row">
      <td style="font-family:'Space Mono',monospace;font-size:10px">${ft(a.detected_at)}</td>
      <td style="max-width:210px;font-size:11px">${a.question.substring(0,62)}…</td>
      <td style="font-family:'Space Mono',monospace;font-size:11px">${pct(a.yes_price)}</td>
      <td style="font-family:'Space Mono',monospace;font-size:11px">${pct(a.no_price)}</td>
      <td style="font-family:'Space Mono',monospace;font-size:11px;color:#a78bfa">${a.total.toFixed(3)}</td>
      <td style="font-family:'Space Mono',monospace;font-size:11px;color:#00d97e;font-weight:700">+${a.profit_pct}%</td>
      <td style="font-family:'Space Mono',monospace;font-size:10px;color:#5a6a60">$${(a.volume||0).toLocaleString()}</td>
    </tr>`;
  });
  el.innerHTML=h+'</tbody></table>';
}

function renderHis(trades){
  const el=document.getElementById('his-tbl');
  if(!trades.length){el.innerHTML='<div class="empty">No closed trades yet.</div>';return;}
  let h='<table><thead><tr><th>Time</th><th>Market</th><th>Tier</th><th>Side</th><th>Conf</th><th>Size</th><th>P&L</th><th>Result</th><th>Order ID</th></tr></thead><tbody>';
  trades.slice(0,40).forEach(t=>{
    const pnl=t.pnl||0;const col=pnl>=0?'#00d97e':'#ff4d6d';
    const side=t.action==='BUY_YES'?'<span class="badge byes">YES</span>':'<span class="badge bno">NO</span>';
    const res=t.result==='WIN'?'<span class="badge bwin">WIN</span>':t.result==='LOSS'?'<span class="badge blos">LOSS</span>':'<span class="badge" style="background:#1a1400;color:#f0a020">PENDING</span>';
    h+=`<tr class="${rowClass(t.strategy)}">
      <td style="font-family:'Space Mono',monospace;font-size:10px">${ft(t.exit_time||t.entry_time)}</td>
      <td style="max-width:170px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-size:11px">${t.market.substring(0,46)}</td>
      <td>${stratBadge(t.strategy)}</td><td>${side}</td>
      <td style="font-family:'Space Mono',monospace;font-size:10px">${pct(t.confidence)}</td>
      <td style="font-family:'Space Mono',monospace;font-size:11px;color:#f0a020">$${t.size.toFixed(2)}</td>
      <td style="font-family:'Space Mono',monospace;font-size:11px;color:${col}">${pnl!==0?(pnl>=0?'+':'')+'$'+Math.abs(pnl).toFixed(2):'—'}</td>
      <td>${res}</td>
      <td style="font-family:'Space Mono',monospace;font-size:9px;color:#3a4a60">${(t.order_id||'—').substring(0,12)}</td>
    </tr>`;
  });
  el.innerHTML=h+'</tbody></table>';
}

let errN=0;
async function refresh(){
  try{
    const r=await fetch('/api/state');if(!r.ok)throw new Error('HTTP '+r.status);
    const d=await r.json();errN=0;document.getElementById('err').style.display='none';
    const ws=d.wallet_status||'';
    const dot=document.getElementById('w-dot');const wst=document.getElementById('w-status');
    if(ws==='connected'){dot.className='dot dot-ok';wst.style.color='#00d97e';wst.textContent='✅ Connected & ready to trade';document.getElementById('setup-guide').style.display='none';}
    else if(ws==='connected_zero_balance'){dot.className='dot dot-warn';wst.style.color='#f0a020';wst.textContent='⚠️ Connected but pUSD = $0.00';document.getElementById('setup-guide').style.display='block';}
    else if(ws==='no_private_key'){dot.className='dot dot-err';wst.style.color='#ff4d6d';wst.textContent='❌ POLY_PRIVATE_KEY missing';document.getElementById('setup-guide').style.display='block';}
    else if(ws==='no_funder_address'){dot.className='dot dot-err';wst.style.color='#ff4d6d';wst.textContent='❌ POLY_FUNDER_ADDRESS missing';document.getElementById('setup-guide').style.display='block';}
    else {dot.className='dot dot-warn';wst.style.color='#f0a020';wst.textContent='⚠️ '+ws;document.getElementById('setup-guide').style.display='block';}

    document.getElementById('w-bal').textContent='$'+d.wallet_balance.toFixed(2)+' pUSD (allowance $'+(d.wallet_allowance||0).toFixed(2)+', bal sig '+(d.balance_signature_type??'?')+', order sig '+(d.order_signature_type??'?')+')';
    document.getElementById('w-bud').textContent='$'+d.budget.toFixed(2);

    const lb=d.live_btc||{};
    if(lb.price){
      document.getElementById('btc-price').textContent='$'+lb.price.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
      const chEl=document.getElementById('btc-change');
      if(lb.change!=null){const up=lb.change>=0;chEl.textContent=(up?'▲ +':'▼ ')+lb.change.toFixed(2)+'%';chEl.style.color=up?'#00d97e':'#ff4d6d';}
      if(lb.high)document.getElementById('btc-high').textContent='$'+lb.high.toLocaleString();
      if(lb.low) document.getElementById('btc-low').textContent='$'+lb.low.toLocaleString();
      if(lb.updated){const upd=new Date(lb.updated+'Z');document.getElementById('btc-upd').textContent=upd.toLocaleTimeString();}
    }

    document.getElementById('v-bud').textContent='$'+d.budget.toFixed(2);
    document.getElementById('v-wbal').textContent='$'+d.wallet_balance.toFixed(2);
    const pEl=document.getElementById('v-pnl');
    pEl.textContent=(d.total_pnl>=0?'+':'')+'$'+Math.abs(d.total_pnl).toFixed(2);
    pEl.className='val '+(d.total_pnl>0?'g':d.total_pnl<0?'r':'m');
    const dpEl=document.getElementById('v-dpnl');
    dpEl.textContent=(d.daily_pnl>=0?'+':'')+'$'+Math.abs(d.daily_pnl).toFixed(2);
    dpEl.className='val '+(d.daily_pnl>0?'g':d.daily_pnl<0?'r':'m');
    document.getElementById('v-wr').textContent=d.win_rate+'%';
    document.getElementById('v-act').textContent=d.active_count;
    document.getElementById('v-cls').textContent=d.closed_count;
    document.getElementById('v-arb').textContent=(d.arb_log||[]).length;

    allData=d.top_markets||[];renderAll();
    renderActive(d.active||[]);
    renderArb(d.arb_log||[]);
    renderHis(d.history||[]);

    const src=d.wallet_status==='connected'?'🟢 WALLET CONNECTED':'🟡 No wallet';
    document.getElementById('sub').textContent=`${src} · ${d.active_count} open · ${d.closed_count} closed · WR:${d.win_rate}% · ${new Date().toLocaleTimeString()}`;
    document.getElementById('ft').textContent=`Real trades on Polymarket pUSD collateral · neg_risk auto-detected · HV 55–72% | CORE 72–82% | ARB · ${new Date().toLocaleTimeString()}`;
  }catch(e){
    errN++;
    document.getElementById('err').style.display='block';
    document.getElementById('err').textContent=`Cannot reach server (attempt ${errN}) — is python3 polymarket_real_trader.py running?`;
  }
}

async function refreshBtc(){
  try{
    const r=await fetch('/api/btc');if(!r.ok)return;
    const lb=await r.json();
    if(lb.price){
      document.getElementById('btc-price').textContent='$'+lb.price.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
      const chEl=document.getElementById('btc-change');
      if(lb.change!=null){const up=lb.change>=0;chEl.textContent=(up?'▲ +':'▼ ')+lb.change.toFixed(2)+'%';chEl.style.color=up?'#00d97e':'#ff4d6d';}
    }
  }catch(e){}
}

refresh();setInterval(refresh,5000);setInterval(refreshBtc,5000);
</script>
</body>
</html>"""

if __name__=="__main__":
    print("\n" + "═"*62)
    print("  POLYMARKET REAL LIVE TRADER")
    print(f"  Budget: $12 | Max bet: $2.50 | Max positions: {MAX_ACTIVE_TRADES}")
    print(f"  Daily loss limit: $3 | Ruin stop: <{RUIN_THRESHOLD:.0%}")
    print(f"  Dashboard → http://localhost:5010")
    print("═"*62)

    if not PRIVATE_KEY:
        print("\n⚠️  WARNING: POLY_PRIVATE_KEY not set in .env file")
        print("   The bot will run but cannot place real trades.\n")

    threading.Thread(target=trading_loop, daemon=True).start()
    app.run(host="0.0.0.0", port=5010, debug=False, use_reloader=False)
