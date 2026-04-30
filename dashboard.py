"""
dashboard.py — Local monitoring dashboard with P&L panel
Run:  python dashboard.py
Open: http://localhost:5001
"""
import json
from pathlib import Path
from datetime import datetime
from flask import Flask, jsonify, render_template_string

app = Flask(__name__)
STATE_FILE = Path("agent_state.json")
LOG_FILE   = Path("trades.log")

HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Polymarket Agent Dashboard</title>
<style>
  * { box-sizing:border-box; margin:0; padding:0; }
  body { font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif; background:#0f0f13; color:#e2e2e8; min-height:100vh; }
  header { padding:1.2rem 2rem; border-bottom:1px solid #2a2a35; display:flex; align-items:center; justify-content:space-between; }
  header h1 { font-size:1.1rem; font-weight:600; color:#fff; }
  .badge { font-size:.7rem; padding:3px 10px; border-radius:20px; font-weight:600; letter-spacing:.04em; text-transform:uppercase; }
  .live { background:#0d2e1a; color:#3ddc84; border:1px solid #1e5c36; }
  .dry  { background:#2a1e05; color:#f0a500; border:1px solid #5c3e0d; }

  .grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(150px,1fr)); gap:1rem; padding:1.5rem 2rem 0; }
  .card { background:#16161e; border:1px solid #25252f; border-radius:10px; padding:1.1rem 1.2rem; }
  .card .label { font-size:.72rem; color:#777; text-transform:uppercase; letter-spacing:.06em; margin-bottom:.4rem; }
  .card .value { font-size:1.6rem; font-weight:600; color:#fff; }
  .card .value.green  { color:#3ddc84; }
  .card .value.red    { color:#f05d5d; }
  .card .value.amber  { color:#f0a500; }
  .card .value.purple { color:#b388ff; }

  /* P&L Panel */
  .pnl-panel { margin:1.5rem 2rem 0; background:#16161e; border:1px solid #25252f; border-radius:10px; padding:1.2rem 1.5rem; }
  .pnl-panel h2 { font-size:.85rem; color:#666; text-transform:uppercase; letter-spacing:.08em; margin-bottom:1rem; }
  .pnl-grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(160px,1fr)); gap:1rem; }
  .pnl-item { text-align:center; }
  .pnl-item .pl { font-size:.75rem; color:#777; margin-bottom:.3rem; }
  .pnl-item .pv { font-size:1.3rem; font-weight:600; }
  .pos { color:#3ddc84; }
  .neg { color:#f05d5d; }
  .neu { color:#888; }
  .pnl-bar-wrap { margin-top:1rem; }
  .pnl-bar-label { font-size:.72rem; color:#666; margin-bottom:.3rem; }
  .pnl-bar-bg { background:#1e1e28; border-radius:4px; height:8px; overflow:hidden; }
  .pnl-bar-fill { height:100%; border-radius:4px; transition:width .5s; }

  section { padding:1.5rem 2rem; }
  h2 { font-size:.85rem; color:#666; text-transform:uppercase; letter-spacing:.08em; margin-bottom:.8rem; }
  table { width:100%; border-collapse:collapse; font-size:.82rem; }
  th { text-align:left; padding:.55rem .8rem; color:#666; font-weight:500; border-bottom:1px solid #25252f; }
  td { padding:.55rem .8rem; border-bottom:1px solid #1c1c24; vertical-align:middle; }
  tr:hover td { background:#1a1a23; }
  .pill { display:inline-block; padding:2px 9px; border-radius:12px; font-size:.7rem; font-weight:600; }
  .pill.yes   { background:#0d2e1a; color:#3ddc84; }
  .pill.no    { background:#2e0d0d; color:#f05d5d; }
  .pill.ok    { background:#0d2e1a; color:#3ddc84; }
  .pill.dry   { background:#2a1e05; color:#f0a500; }
  .pill.error { background:#2e0d0d; color:#f05d5d; }
  .cat { font-size:.68rem; padding:1px 7px; border-radius:8px; background:#1e1e28; color:#888; margin-left:4px; }
  .log-box { background:#0c0c10; border:1px solid #25252f; border-radius:8px; padding:1rem 1.2rem;
             max-height:200px; overflow-y:auto; font-family:monospace; font-size:.75rem; color:#888; line-height:1.7; }
  .empty { color:#444; font-style:italic; font-size:.85rem; padding:1.5rem 0; }
  .refresh { font-size:.7rem; color:#555; }
</style>
</head>
<body>
<header>
  <h1>🤖 Polymarket AI Agent</h1>
  <div style="display:flex;align-items:center;gap:1rem">
    <span id="mode-badge" class="badge dry">Loading…</span>
    <span class="refresh" id="last-refresh">—</span>
  </div>
</header>

<!-- Stats cards -->
<div class="grid" id="stats"></div>

<!-- P&L Panel -->
<div class="pnl-panel">
  <h2>📊 P&L Summary</h2>
  <div class="pnl-grid" id="pnl-grid"></div>
  <div class="pnl-bar-wrap" id="pnl-bars"></div>
</div>

<section>
  <h2>Open Positions</h2>
  <div id="positions-wrap"></div>
</section>

<section style="margin-top:1rem">
  <h2>Recent Trades</h2>
  <div id="trades-wrap"></div>
</section>

<section style="margin-top:1rem">
  <h2>Agent Log</h2>
  <div class="log-box" id="log-box">Loading…</div>
</section>

<script>
function pnlClass(v) { return v > 0 ? 'pos' : v < 0 ? 'neg' : 'neu'; }
function fmt(v)      { return (v >= 0 ? '+' : '') + '$' + Math.abs(v).toFixed(2); }

function calcPnL(history, open) {
  // Estimate P&L from trade history
  // For resolved trades: payout - cost
  // For open trades: mark at current price (we don't have live prices so estimate)
  let totalInvested = 0;
  let totalReturned = 0;
  let wins = 0, losses = 0, pending = 0;
  let totalTrades = history.length;
  let openValue = 0;

  // Sum invested from all trades
  history.forEach(t => {
    if (t.status === 'DRY_RUN' || t.status === 'OK') {
      totalInvested += (t.size_usdc || 0);
    }
  });

  // Open positions still pending
  open.forEach(p => {
    openValue += (p.size || 0);
    pending++;
  });

  // We can't know real P&L without resolution data
  // Show invested, open value, and estimated return
  let resolved = totalTrades - pending;
  let paperPnL = 0; // placeholder until real resolution

  return { totalInvested, openValue, resolved, pending, totalTrades, paperPnL };
}

async function refresh() {
  const [stateResp, logResp] = await Promise.all([fetch('/api/state'), fetch('/api/log')]);
  const state = await stateResp.json();
  const log   = await logResp.json();

  const badge = document.getElementById('mode-badge');
  if (state.dry_run) { badge.textContent='Dry Run'; badge.className='badge dry'; }
  else               { badge.textContent='Live';    badge.className='badge live'; }

  const daily   = state.daily || {};
  const history = state.trade_history || [];
  const open    = state.open_positions || [];
  const pnl     = calcPnL(history, open);
  const wins    = history.filter(t => t.status === 'OK').length;

  // Stats
  document.getElementById('stats').innerHTML = `
    <div class="card"><div class="label">Open Positions</div><div class="value amber">${open.length}</div></div>
    <div class="card"><div class="label">Trades Today</div><div class="value">${daily.trades||0}</div></div>
    <div class="card"><div class="label">Daily Loss</div><div class="value red">$${(daily.loss||0).toFixed(2)}</div></div>
    <div class="card"><div class="label">Total Trades</div><div class="value">${history.length}</div></div>
    <div class="card"><div class="label">Executed (live)</div><div class="value green">${wins}</div></div>
  `;

  // P&L Panel
  const winRate = pnl.totalTrades > 0 ? Math.round((pnl.resolved / pnl.totalTrades) * 100) : 0;
  const barPct  = Math.min(100, pnl.totalTrades > 0 ? (open.length / pnl.totalTrades) * 100 : 0);

  document.getElementById('pnl-grid').innerHTML = `
    <div class="pnl-item">
      <div class="pl">Total Invested (paper)</div>
      <div class="pv neu">$${pnl.totalInvested.toFixed(2)}</div>
    </div>
    <div class="pnl-item">
      <div class="pl">Open Position Value</div>
      <div class="pv amber">$${pnl.openValue.toFixed(2)}</div>
    </div>
    <div class="pnl-item">
      <div class="pl">Pending Positions</div>
      <div class="pv amber">${pnl.pending}</div>
    </div>
    <div class="pnl-item">
      <div class="pl">Avg Position Size</div>
      <div class="pv neu">${pnl.totalTrades > 0 ? '$'+(pnl.totalInvested/pnl.totalTrades).toFixed(2) : '$0'}</div>
    </div>
    <div class="pnl-item">
      <div class="pl">Real P&L</div>
      <div class="pv neu">${state.dry_run ? 'Paper mode' : '$0.00'}</div>
    </div>
    <div class="pnl-item">
      <div class="pl">Note</div>
      <div class="pv" style="font-size:.8rem;color:#555">P&L realized when markets resolve</div>
    </div>
  `;

  // Category breakdown
  const cats = {};
  history.forEach(t => { const c = t.category||'other'; cats[c] = (cats[c]||0) + 1; });
  const catHtml = Object.entries(cats).map(([c,n]) =>
    `<span class="cat">${c}: ${n}</span>`).join(' ');

  document.getElementById('pnl-bars').innerHTML = `
    <div class="pnl-bar-label">Positions still open: ${open.length} / ${history.length} total &nbsp; ${catHtml}</div>
    <div class="pnl-bar-bg"><div class="pnl-bar-fill" style="width:${barPct}%;background:#f0a500"></div></div>
  `;

  // Open positions
  const posWrap = document.getElementById('positions-wrap');
  if (!open.length) {
    posWrap.innerHTML = '<p class="empty">No open positions</p>';
  } else {
    posWrap.innerHTML = `<table>
      <thead><tr><th>Market</th><th>Cat</th><th>Action</th><th>Price</th><th>Size</th><th>Opened</th></tr></thead>
      <tbody>${open.map(p=>`<tr>
        <td>${(p.question||'').slice(0,52)}</td>
        <td><span class="cat">${p.category||'?'}</span></td>
        <td><span class="pill ${p.action==='BUY_YES'?'yes':'no'}">${p.action}</span></td>
        <td>${(p.price||0).toFixed(4)}</td>
        <td>$${(p.size||0).toFixed(2)}</td>
        <td style="color:#555">${(p.opened_at||'').slice(0,16).replace('T',' ')}</td>
      </tr>`).join('')}</tbody></table>`;
  }

  // Recent trades
  const recent = [...history].reverse().slice(0,20);
  const trWrap = document.getElementById('trades-wrap');
  if (!recent.length) {
    trWrap.innerHTML = '<p class="empty">No trades yet</p>';
  } else {
    trWrap.innerHTML = `<table>
      <thead><tr><th>Time</th><th>Market</th><th>Cat</th><th>Action</th><th>Price</th><th>Size</th><th>Conf</th><th>Status</th></tr></thead>
      <tbody>${recent.map(t=>`<tr>
        <td style="color:#555">${(t.ts||'').slice(0,16).replace('T',' ')}</td>
        <td>${(t.question||'').slice(0,42)}</td>
        <td><span class="cat">${t.category||'?'}</span></td>
        <td><span class="pill ${t.action==='BUY_YES'?'yes':'no'}">${t.action}</span></td>
        <td>${(t.price||0).toFixed(4)}</td>
        <td>$${(t.size_usdc||0).toFixed(2)}</td>
        <td>${((t.confidence||0)*100).toFixed(0)}%</td>
        <td><span class="pill ${(t.status||'').toLowerCase()}">${t.status||'?'}</span></td>
      </tr>`).join('')}</tbody></table>`;
  }

  // Log
  document.getElementById('log-box').innerHTML =
    (log.lines||[]).map(l=>`<div>${l}</div>`).join('') || '<span>No log yet</span>';

  document.getElementById('last-refresh').textContent = 'Updated ' + new Date().toLocaleTimeString();
}

refresh();
setInterval(refresh, 10000);
</script>
</body>
</html>"""

@app.route("/")
def index(): return render_template_string(HTML)

@app.route("/api/state")
def api_state():
    if not STATE_FILE.exists():
        return jsonify({"open_positions":[],"trade_history":[],"daily":{},"dry_run":True})
    try:
        data = json.loads(STATE_FILE.read_text())
        history = data.get("trade_history",[])
        data["dry_run"] = history[-1].get("dry_run", True) if history else True
        return jsonify(data)
    except Exception as e:
        return jsonify({"error":str(e)}), 500

@app.route("/api/log")
def api_log():
    if not LOG_FILE.exists(): return jsonify({"lines":[]})
    return jsonify({"lines": LOG_FILE.read_text().splitlines()[-40:]})

if __name__ == "__main__":
    print("Dashboard running at http://localhost:5001")
    app.run(port=5001, debug=False)
