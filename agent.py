"""
Polymarket AI Trading Agent  —  ALL markets, Groq/Llama, 5-min scans
"""
import os, sys, json, time, logging, argparse
from datetime import datetime, timezone, date
from typing import Optional
from dataclasses import dataclass, field, asdict
from pathlib import Path
from dotenv import load_dotenv
load_dotenv()
import requests
from groq import Groq
from rich.console import Console
from rich.table import Table

console = Console()
POLYMARKET_HOST = "https://clob.polymarket.com"
GAMMA_API       = "https://gamma-api.polymarket.com"

PRIVATE_KEY    = os.environ.get("POLYMARKET_PRIVATE_KEY", "")
API_KEY        = os.environ.get("POLYMARKET_API_KEY", "")
API_SECRET     = os.environ.get("POLYMARKET_API_SECRET", "")
API_PASSPHRASE = os.environ.get("POLYMARKET_API_PASSPHRASE", "")
GROQ_API_KEY   = os.environ.get("GROQ_API_KEY", "")

MAX_POSITION_USDC   = float(os.environ.get("MAX_POSITION_USDC",   "50"))
MAX_DAILY_LOSS_USDC = float(os.environ.get("MAX_DAILY_LOSS_USDC", "150"))
MAX_OPEN_POSITIONS  = int(os.environ.get("MAX_OPEN_POSITIONS",     "20"))
MIN_CONFIDENCE      = float(os.environ.get("MIN_CONFIDENCE",       "0.60"))
MIN_EDGE            = float(os.environ.get("MIN_EDGE",             "0.03"))
LOOP_INTERVAL_SEC   = int(os.environ.get("LOOP_INTERVAL_SEC",      "300"))
MAX_MARKETS_TO_SCAN = int(os.environ.get("MAX_MARKETS_TO_SCAN",    "100"))
DRY_RUN             = os.environ.get("DRY_RUN", "true").lower() == "true"
TELEGRAM_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT  = os.environ.get("TELEGRAM_CHAT_ID", "")
STATE_FILE = Path("agent_state.json")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler("trades.log"), logging.StreamHandler(sys.stdout)])
log = logging.getLogger(__name__)

@dataclass
class AgentState:
    open_positions: list = field(default_factory=list)
    trade_history:  list = field(default_factory=list)
    daily: dict = field(default_factory=lambda: {"date": str(date.today()), "loss": 0.0, "trades": 0})
    def save(self): STATE_FILE.write_text(json.dumps(asdict(self), indent=2))
    @classmethod
    def load(cls):
        if STATE_FILE.exists():
            try: return cls(**json.loads(STATE_FILE.read_text()))
            except: pass
        return cls()
    def reset_if_new_day(self):
        if self.daily.get("date") != str(date.today()):
            self.daily = {"date": str(date.today()), "loss": 0.0, "trades": 0}

def notify(msg):
    if TELEGRAM_TOKEN and TELEGRAM_CHAT:
        try: requests.post(f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
                json={"chat_id": TELEGRAM_CHAT, "text": msg}, timeout=5)
        except: pass

def get_btc_price() -> Optional[float]:
    try:
        r = requests.get("https://api.coingecko.com/api/v3/simple/price",
            params={"ids": "bitcoin", "vs_currencies": "usd"}, timeout=10)
        r.raise_for_status()
        return float(r.json()["bitcoin"]["usd"])
    except: return None

def fetch_markets() -> list[dict]:
    try:
        r = requests.get(f"{GAMMA_API}/markets",
            params={"active": "true", "closed": "false", "limit": MAX_MARKETS_TO_SCAN,
                    "order": "volume24hr", "ascending": "false"}, timeout=15)
        r.raise_for_status()
        markets = r.json()
        log.info(f"Fetched {len(markets)} markets")
        return markets
    except Exception as e:
        log.error(f"Market fetch failed: {e}"); return []

def fetch_book(token_id: str) -> Optional[dict]:
    try:
        r = requests.get(f"{POLYMARKET_HOST}/book", params={"token_id": token_id}, timeout=10)
        r.raise_for_status()
        book = r.json()
        bids = sorted(book.get("bids",[]), key=lambda x: float(x["price"]), reverse=True)
        asks = sorted(book.get("asks",[]), key=lambda x: float(x["price"]))
        return {"best_bid": float(bids[0]["price"]) if bids else None,
                "best_ask": float(asks[0]["price"]) if asks else None,
                "bid_depth": sum(float(b["size"]) for b in bids[:5]),
                "ask_depth": sum(float(a["size"]) for a in asks[:5])}
    except: return None

def get_balance(wallet_addr: str) -> float:
    try:
        r = requests.get(f"{POLYMARKET_HOST}/balance", params={"address": wallet_addr}, timeout=10)
        r.raise_for_status()
        return float(r.json().get("balance", 0))
    except: return 9999.0 if DRY_RUN else 0.0

def analyze(markets: list[dict], btc_price: Optional[float], balance: float, open_count: int, already_open_ids: set) -> list[dict]:
    # Filter out markets already in open positions
    markets = [m for m in markets if str(m.get("id","")) not in already_open_ids]
    if not markets:
        return []

    summaries = []
    for m in markets:
        raw = m.get("outcomePrices") or ["0.5","0.5"]
        if isinstance(raw, str):
            try: raw = json.loads(raw)
            except: raw = ["0.5","0.5"]
        prices = []
        for p in raw:
            try: prices.append(round(float(p),4))
            except: prices.append(0.5)
        summaries.append({
            "id": m.get("id"),
            "question": m.get("question"),
            "end_date": m.get("endDate"),
            "volume_24h": round(float(m.get("volume24hr") or 0)),
            "outcomes": m.get("outcomes", ["Yes","No"]),
            "prices": prices,
            "description": (m.get("description") or "")[:150],
        })

    btc_context = f"Live BTC price: ${btc_price:,.0f} USD" if btc_price else ""

    system = (
        "You are an expert prediction market trader on Polymarket. "
        "Analyze ALL types of markets: crypto, politics, sports, economics, science. "
        "Find genuine mispricings using your knowledge of current events. "
        "Account for the 2% Polymarket fee. Only high conviction trades. "
        "Return ONLY a valid JSON array, no markdown, no explanation."
    )

    user = f"""Analyze these Polymarket markets and find the best trading opportunities across ALL categories.

{btc_context}
UTC: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M')}
USDC: ${balance:.0f} | Open: {open_count}/{MAX_OPEN_POSITIONS} | Max/trade: ${MAX_POSITION_USDC}

Markets:
{json.dumps(summaries, indent=2)}

Return JSON array. Each element:
{{"market_id":"<id>","question":"<short label>","action":"BUY_YES" or "BUY_NO" or "SKIP","confidence":0.0-1.0,"edge":0.0-1.0,"suggested_size_usdc":float,"reasoning":"<1-2 sentences>","category":"crypto" or "politics" or "sports" or "economics" or "other"}}

Only include trades where action != SKIP, confidence >= {MIN_CONFIDENCE}, edge >= {MIN_EDGE}.
RETURN ONLY THE JSON ARRAY. NO OTHER TEXT."""

    try:
        client = Groq(api_key=GROQ_API_KEY)
        resp = client.chat.completions.create(
            model="llama-3.3-70b-versatile",
            messages=[{"role":"system","content":system},{"role":"user","content":user}],
            temperature=0.2, max_tokens=2048)
        raw = resp.choices[0].message.content.strip().lstrip("```json").lstrip("```").rstrip("```").strip()
        return json.loads(raw)
    except json.JSONDecodeError as e:
        log.error(f"AI JSON parse error: {e}"); return []
    except Exception as e:
        log.error(f"AI analysis error: {e}"); return []

def risk_check(opp, book, balance, state):
    if opp.get("confidence",0) < MIN_CONFIDENCE: return False, "confidence too low"
    if opp.get("edge",0) < MIN_EDGE: return False, "edge too low"
    if len(state.open_positions) >= MAX_OPEN_POSITIONS: return False, "positions cap reached"
    if state.daily.get("loss",0) >= MAX_DAILY_LOSS_USDC: return False, "daily loss limit hit"
    size = min(opp.get("suggested_size_usdc", MAX_POSITION_USDC), MAX_POSITION_USDC, balance * 0.15)
    opp["suggested_size_usdc"] = round(size, 2)
    if book and opp.get("action") == "BUY_YES" and not book.get("best_ask"): return False, "no ask liquidity"
    if book and opp.get("action") == "BUY_NO"  and not book.get("best_bid"): return False, "no bid liquidity"
    return True, "approved"

def resolve_token(market, action):
    tokens = market.get("clobTokenIds") or []
    outcomes = market.get("outcomes", ["Yes","No"])
    if not tokens: return None
    target = "Yes" if action == "BUY_YES" else "No"
    idx = outcomes.index(target) if target in outcomes else (0 if action == "BUY_YES" else 1)
    return tokens[idx] if idx < len(tokens) else tokens[0]

def resolve_price(market, action, book):
    if book:
        p = book["best_ask"] if action == "BUY_YES" else book["best_bid"]
        if p: return p
    prices = market.get("outcomePrices", ["0.5","0.5"])
    if isinstance(prices, str):
        try: prices = json.loads(prices)
        except: prices = ["0.5","0.5"]
    idx = 0 if action == "BUY_YES" else 1
    try: return float(prices[idx]) if idx < len(prices) else 0.5
    except: return 0.5

def place_order(token_id, action, price, size_usdc):
    shares = round(size_usdc / price, 4)
    if DRY_RUN:
        log.info(f"  [DRY RUN] {action} {shares} shares @ {price:.4f} (${size_usdc:.2f})")
        return {"status":"DRY_RUN","shares":shares,"price":price}
    try:
        from py_clob_client.client import ClobClient
        from py_clob_client.clob_types import OrderArgs, ApiCreds
        from py_clob_client.order_builder.constants import BUY, SELL
        creds = ApiCreds(api_key=API_KEY, api_secret=API_SECRET, api_passphrase=API_PASSPHRASE) if API_KEY else None
        clob = ClobClient(host=POLYMARKET_HOST, key=PRIVATE_KEY, chain_id=137, creds=creds, signature_type=2)
        order = OrderArgs(token_id=token_id, price=price, size=shares, side=BUY if action=="BUY_YES" else SELL)
        resp = clob.create_and_post_order(order)
        return {"status":"OK","resp":str(resp),"shares":shares,"price":price}
    except Exception as e:
        log.error(f"  Execution error: {e}"); return {"status":"ERROR","error":str(e)}

def print_opportunities(opportunities, loop, btc_price):
    btc_str = f"  BTC: ${btc_price:,.0f}" if btc_price else ""
    t = Table(title=f"All Markets  —  Loop #{loop}  {datetime.now().strftime('%H:%M:%S')}{btc_str}",
              show_lines=True, min_width=100)
    t.add_column("Market",    style="cyan",    max_width=40)
    t.add_column("Category",  style="blue",    width=10)
    t.add_column("Action",    style="yellow",  width=9)
    t.add_column("Conf",      style="green",   width=6)
    t.add_column("Edge",      style="green",   width=6)
    t.add_column("Size",      style="magenta", width=7)
    t.add_column("Reasoning", style="dim",     max_width=35)
    for o in opportunities:
        t.add_row(
            (o.get("question") or "")[:39],
            (o.get("category") or "other")[:9],
            o.get("action","?"),
            f"{o.get('confidence',0):.0%}",
            f"{o.get('edge',0):.0%}",
            f"${o.get('suggested_size_usdc',0):.0f}",
            (o.get("reasoning") or "")[:34])
    console.print(t)

def run(once=False, force_live=False):
    global DRY_RUN
    if force_live: DRY_RUN = False
    if not GROQ_API_KEY:
        console.print("[red]GROQ_API_KEY missing from .env[/red]"); sys.exit(1)
    if not DRY_RUN and not PRIVATE_KEY:
        console.print("[red]POLYMARKET_PRIVATE_KEY required for live trading[/red]"); sys.exit(1)

    mode = "[yellow]DRY RUN[/yellow]" if DRY_RUN else "[bold red]LIVE TRADING[/bold red]"
    console.rule(f"[bold]Polymarket AI Agent  ·  ALL Markets  ·  Groq/Llama  ·  {mode}[/bold]")
    console.print(
        f"  Scanning ALL markets every {LOOP_INTERVAL_SEC}s  |  Top {MAX_MARKETS_TO_SCAN} by volume\n"
        f"  Confidence >= {MIN_CONFIDENCE:.0%}  |  Edge >= {MIN_EDGE:.0%}  |  "
        f"Max/trade ${MAX_POSITION_USDC}  |  Daily loss limit ${MAX_DAILY_LOSS_USDC}")

    state = AgentState.load()
    loop  = 0
    wallet_addr = "0x0000000000000000000000000000000000000000"
    if PRIVATE_KEY:
        try:
            from eth_account import Account
            wallet_addr = Account.from_key(PRIVATE_KEY).address
            console.print(f"  Wallet: {wallet_addr}")
        except: console.print("[yellow]  balance mocked (eth_account not installed)[/yellow]")
    console.print()

    while True:
        loop += 1
        state.reset_if_new_day()

        btc_price = get_btc_price()
        btc_str   = f"${btc_price:,.0f}" if btc_price else "N/A"
        balance   = get_balance(wallet_addr)
        already_open_ids = {str(p.get("market_id")) for p in state.open_positions}

        console.print(
            f"[dim]-- Loop #{loop}  BTC={btc_str}  balance=${balance:.2f}  "
            f"open={len(state.open_positions)}  daily_loss=${state.daily['loss']:.2f}[/dim]")

        if not DRY_RUN and balance < 2:
            console.print("[red]Balance too low[/red]"); time.sleep(LOOP_INTERVAL_SEC); continue

        markets = fetch_markets()
        if not markets:
            log.warning("No markets returned"); time.sleep(LOOP_INTERVAL_SEC); continue

        opps = analyze(markets, btc_price, balance, len(state.open_positions), already_open_ids)

        if opps: print_opportunities(opps, loop, btc_price)
        else: console.print("  [dim]No opportunities above thresholds this scan[/dim]")

        for opp in opps:
            mid    = str(opp.get("market_id",""))
            action = opp.get("action","SKIP")
            if action == "SKIP": continue
            if mid in already_open_ids:
                console.print(f"  [dim]Skip duplicate: {mid}[/dim]"); continue

            market = next((m for m in markets if str(m.get("id")) == mid), None)
            if not market: continue
            token_id = resolve_token(market, action)
            if not token_id: continue
            book = fetch_book(token_id)
            ok, reason = risk_check(opp, book, balance, state)
            if not ok:
                console.print(f"  [red]x[/red] {reason}  --  {(opp.get('question') or '')[:50]}"); continue

            price  = resolve_price(market, action, book)
            size   = opp["suggested_size_usdc"]
            result = place_order(token_id, action, price, size)

            record = {"ts":datetime.now(timezone.utc).isoformat(),"market_id":mid,
                "question":opp.get("question"),"action":action,"price":price,
                "size_usdc":size,"shares":result.get("shares",0),
                "confidence":opp.get("confidence"),"edge":opp.get("edge"),
                "reasoning":opp.get("reasoning"),"status":result.get("status"),
                "dry_run":DRY_RUN,"category":opp.get("category","other"),
                "btc_price":btc_price}
            state.trade_history.append(record)

            if result["status"] in ("OK","DRY_RUN"):
                console.print(
                    f"  [green]✓ {result['status']}[/green]  [{opp.get('category','?')}] "
                    f"{action} ${size:.0f} @ {price:.4f}  --  {(opp.get('question') or '')[:40]}")
                state.open_positions.append({"market_id":mid,"question":opp.get("question"),
                    "action":action,"price":price,"size":size,"opened_at":record["ts"],
                    "category":opp.get("category","other")})
                already_open_ids.add(mid)
                notify(
                    f"{'[DRY RUN] ' if DRY_RUN else ''}✅ [{opp.get('category','?')}] {action}\n"
                    f"{(opp.get('question') or '')[:60]}\n"
                    f"Price {price:.4f} · ${size:.0f} · conf {opp.get('confidence',0):.0%}\n"
                    f"{opp.get('reasoning','')}")
            else:
                state.daily["loss"] += size * 0.01
                console.print(f"  [red]x ERROR[/red]  {result.get('error')}")
            state.daily["trades"] += 1
            state.save()

        if once:
            console.print("\n[bold]--once: exiting.[/bold]"); break
        console.print(f"[dim]  Next scan in {LOOP_INTERVAL_SEC}s...[/dim]\n")
        time.sleep(LOOP_INTERVAL_SEC)

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--once", action="store_true")
    p.add_argument("--live", action="store_true")
    args = p.parse_args()
    run(once=args.once, force_live=args.live)
