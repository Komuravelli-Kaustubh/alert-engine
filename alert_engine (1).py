import yfinance as yf
import datetime
import threading
import time
import json
import queue
import os
import pytz

from ta.trend import EMAIndicator
from ta.momentum import RSIIndicator
from flask import Flask, Response, jsonify, request, render_template_string

# ================================================================
# CONFIG
# ================================================================

EMA_THRESHOLD        = 0.0015
VOL_MULTIPLIER       = 1.8
PRICE_MOVE_THRESHOLD = 0.004
STOCK_FILE           = "stocks.txt"
IST                  = pytz.timezone("Asia/Kolkata")
PORT                 = int(os.environ.get("PORT", 5000))

# ================================================================
# STATE
# ================================================================

alerts       = []           # last 100 alerts (shown on dashboard)
watchlist    = {}           # {ticker: url}  — live editable
watchlist_lock = threading.Lock()
client_queues  = []         # one queue per SSE browser tab
cq_lock        = threading.Lock()
last_scan_time = None       # IST datetime of last scan

app = Flask(__name__)

# ================================================================
# MARKET HOURS  (9:15 AM – 3:30 PM IST, Mon–Fri)
# ================================================================

def market_status():
    now = datetime.datetime.now(IST)
    if now.weekday() >= 5:
        return False, now, "Weekend"
    open_t  = now.replace(hour=9,  minute=15, second=0, microsecond=0)
    close_t = now.replace(hour=15, minute=30, second=0, microsecond=0)
    if now < open_t:
        return False, now, f"Opens at 09:15"
    if now > close_t:
        return False, now, "Closed for today"
    return True, now, "OPEN"

# ================================================================
# WATCHLIST  (load / save / add / remove)
# ================================================================

def load_watchlist():
    stocks = {}
    if not os.path.exists(STOCK_FILE):
        return stocks
    with open(STOCK_FILE) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            parts = line.split(",", 1)
            if len(parts) == 2:
                stocks[parts[0].strip()] = parts[1].strip()
    return stocks

def save_watchlist():
    with watchlist_lock:
        with open(STOCK_FILE, "w") as f:
            for ticker, url in watchlist.items():
                f.write(f"{ticker},{url}\n")

# ================================================================
# SSE  — push to every connected browser tab
# ================================================================

def push_to_clients(event_type: str, payload: dict):
    data = json.dumps({"type": event_type, **payload})
    with cq_lock:
        dead = []
        for q in client_queues:
            try:
                q.put_nowait(data)
            except queue.Full:
                dead.append(q)
        for q in dead:
            client_queues.remove(q)

@app.route("/stream")
def stream():
    q = queue.Queue(maxsize=50)
    with cq_lock:
        client_queues.append(q)

    def generate():
        try:
            while True:
                try:
                    data = q.get(timeout=25)
                    yield f"data: {data}\n\n"
                except queue.Empty:
                    yield ": heartbeat\n\n"   # keep connection alive
        except GeneratorExit:
            pass
        finally:
            with cq_lock:
                if q in client_queues:
                    client_queues.remove(q)

    return Response(
        generate(),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        }
    )

# ================================================================
# ALERT
# ================================================================

ALERT_COLORS = {
    "EMA NEAR + VOLUME SPIKE":          "#f59e0b",
    "EMA CROSS":                        "#3b82f6",
    "EMA CROSS + VOLUME + STRONG MOVE": "#ef4444",
    "VOLUME + RSI EXTREME":             "#a855f7",
}

def notify_all(alert_type: str, symbol: str, details: dict):
    now_str = datetime.datetime.now(IST).strftime("%H:%M:%S")
    msg = f"{alert_type}\nStock: {symbol}\nTime: {now_str}"
    for k, v in details.items():
        msg += f"\n{k}: {v}"

    print(msg)

    alerts.insert(0, {
        "type":   alert_type,
        "symbol": symbol,
        "time":   now_str,
        "details": details,
        "color":  ALERT_COLORS.get(alert_type, "#00ffcc"),
    })
    if len(alerts) > 100:
        alerts.pop()

    with watchlist_lock:
        url = watchlist.get(symbol, "")

    push_to_clients("alert", {
        "alertType": alert_type,
        "symbol":    symbol,
        "time":      now_str,
        "details":   details,
        "color":     ALERT_COLORS.get(alert_type, "#00ffcc"),
        "url":       url,
    })

# ================================================================
# SCANNER
# ================================================================

def check_stock(symbol):
    try:
        df = yf.download(symbol, interval="5m", period="2d", progress=False, auto_adjust=True)
    except Exception as e:
        print(f"[{symbol}] download error: {e}")
        return

    if df.empty or len(df) < 50:
        return

    close_series  = df["Close"].squeeze()
    volume_series = df["Volume"].squeeze()

    df["ema20"]   = EMAIndicator(close_series, 20).ema_indicator()
    df["ema50"]   = EMAIndicator(close_series, 50).ema_indicator()
    df["rsi"]     = RSIIndicator(close_series, 14).rsi()
    df["vol_avg"] = volume_series.rolling(20).mean()

    latest = df.iloc[-1]
    prev   = df.iloc[-2]

    close      = latest["Close"].item()
    open_price = latest["Open"].item()
    ema20      = latest["ema20"].item()
    ema50      = latest["ema50"].item()
    prev_ema20 = prev["ema20"].item()
    prev_ema50 = prev["ema50"].item()
    volume     = latest["Volume"].item()
    vol_avg    = latest["vol_avg"].item()
    rsi        = latest["rsi"].item()

    ema_near  = abs(ema20 - ema50) / close < EMA_THRESHOLD
    ema_cross = (
        (prev_ema20 < prev_ema50 and ema20 > ema50) or
        (prev_ema20 > prev_ema50 and ema20 < ema50)
    )
    vol_spike   = volume > vol_avg * VOL_MULTIPLIER
    price_move  = abs(close - open_price) / open_price > PRICE_MOVE_THRESHOLD
    rsi_extreme = rsi > 70 or rsi < 30

    d = {"Price": f"{close:.2f}", "RSI": f"{rsi:.1f}"}

    if ema_near and vol_spike:
        notify_all("EMA NEAR + VOLUME SPIKE", symbol, d)

    if ema_cross:
        notify_all("EMA CROSS", symbol, {"Price": f"{close:.2f}"})

    if ema_cross and vol_spike and price_move:
        notify_all("EMA CROSS + VOLUME + STRONG MOVE", symbol, d)

    if vol_spike and rsi_extreme:
        notify_all("VOLUME + RSI EXTREME", symbol, d)


def scanner():
    global last_scan_time
    while True:
        is_open, now, status = market_status()

        if is_open:
            with watchlist_lock:
                tickers = list(watchlist.keys())

            print(f"[{now.strftime('%H:%M:%S')} IST] Scanning {len(tickers)} stocks...")
            push_to_clients("scan_start", {"count": len(tickers)})

            for ticker in tickers:
                check_stock(ticker)

            last_scan_time = datetime.datetime.now(IST)
            push_to_clients("scan_done", {"time": last_scan_time.strftime("%H:%M:%S")})
            print(f"Scan done. Sleeping 5 min.")
            time.sleep(300)

        else:
            # Outside market hours — check every minute, push status
            push_to_clients("market_closed", {"status": status})
            print(f"Market closed: {status}. Checking again in 60s.")
            time.sleep(60)

# ================================================================
# REST API — stock management
# ================================================================

@app.route("/api/stocks", methods=["GET"])
def api_get_stocks():
    with watchlist_lock:
        data = [{"ticker": t, "url": u} for t, u in watchlist.items()]
    return jsonify(data)

@app.route("/api/stocks", methods=["POST"])
def api_add_stock():
    body   = request.get_json(force=True)
    ticker = body.get("ticker", "").strip().upper()
    url    = body.get("url", "").strip()

    if not ticker:
        return jsonify({"error": "ticker required"}), 400

    with watchlist_lock:
        watchlist[ticker] = url

    save_watchlist()
    push_to_clients("watchlist_update", {"action": "add", "ticker": ticker, "url": url})
    return jsonify({"ok": True, "ticker": ticker})

@app.route("/api/stocks/<ticker>", methods=["DELETE"])
def api_remove_stock(ticker):
    ticker = ticker.upper()
    with watchlist_lock:
        if ticker not in watchlist:
            return jsonify({"error": "not found"}), 404
        del watchlist[ticker]

    save_watchlist()
    push_to_clients("watchlist_update", {"action": "remove", "ticker": ticker})
    return jsonify({"ok": True, "ticker": ticker})

@app.route("/api/status", methods=["GET"])
def api_status():
    is_open, now, status = market_status()
    return jsonify({
        "marketOpen":   is_open,
        "status":       status,
        "istTime":      now.strftime("%H:%M:%S"),
        "lastScan":     last_scan_time.strftime("%H:%M:%S") if last_scan_time else None,
        "stockCount":   len(watchlist),
        "alertCount":   len(alerts),
        "clients":      len(client_queues),
    })

@app.route("/api/alerts", methods=["GET"])
def api_alerts():
    return jsonify(alerts[:50])

# ================================================================
# DASHBOARD
# ================================================================

DASHBOARD = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Alert Engine</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@300;400;500;600&family=IBM+Plex+Sans:wght@300;400;500&display=swap" rel="stylesheet">
<style>
  :root {
    --bg:        #090b0f;
    --bg2:       #0e1218;
    --bg3:       #141920;
    --border:    #1e2632;
    --dim:       #3a4455;
    --muted:     #5a6a82;
    --text:      #c8d6e8;
    --bright:    #e8f0fa;
    --green:     #00e676;
    --green-dim: #00e67622;
    --red:       #ef5350;
    --amber:     #ffb300;
    --blue:      #42a5f5;
    --purple:    #ab47bc;
    --font-mono: 'IBM Plex Mono', monospace;
    --font-sans: 'IBM Plex Sans', sans-serif;
  }

  * { box-sizing: border-box; margin: 0; padding: 0; }

  body {
    background: var(--bg);
    color: var(--text);
    font-family: var(--font-mono);
    font-size: 12px;
    height: 100vh;
    display: flex;
    flex-direction: column;
    overflow: hidden;
  }

  /* ── TOP BAR ── */
  #topbar {
    display: flex;
    align-items: center;
    gap: 24px;
    padding: 10px 20px;
    background: var(--bg2);
    border-bottom: 1px solid var(--border);
    flex-shrink: 0;
  }

  #topbar .logo {
    font-size: 13px;
    font-weight: 600;
    color: var(--bright);
    letter-spacing: 3px;
    text-transform: uppercase;
  }

  #topbar .logo span { color: var(--green); }

  .pill {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    padding: 3px 10px;
    border-radius: 2px;
    font-size: 10px;
    font-weight: 500;
    letter-spacing: 1px;
    text-transform: uppercase;
  }

  .pill.open   { background: #00e67618; color: var(--green); border: 1px solid #00e67640; }
  .pill.closed { background: #ef535018; color: var(--red);   border: 1px solid #ef535040; }
  .pill.scan   { background: #42a5f518; color: var(--blue);  border: 1px solid #42a5f540; }

  .dot {
    width: 6px; height: 6px;
    border-radius: 50%;
    background: currentColor;
    animation: pulse 1.4s infinite;
  }

  @keyframes pulse {
    0%, 100% { opacity: 1; }
    50%       { opacity: 0.3; }
  }

  #ist-clock {
    margin-left: auto;
    color: var(--muted);
    font-size: 11px;
    letter-spacing: 1px;
  }

  #notif-btn {
    padding: 4px 12px;
    background: transparent;
    border: 1px solid var(--dim);
    color: var(--muted);
    font-family: var(--font-mono);
    font-size: 10px;
    letter-spacing: 1px;
    cursor: pointer;
    border-radius: 2px;
    transition: all .2s;
  }
  #notif-btn:hover { border-color: var(--green); color: var(--green); }
  #notif-btn.granted { border-color: var(--green); color: var(--green); }

  /* ── MAIN LAYOUT ── */
  #main {
    display: flex;
    flex: 1;
    overflow: hidden;
  }

  /* ── ALERTS PANEL ── */
  #alerts-panel {
    flex: 1;
    display: flex;
    flex-direction: column;
    border-right: 1px solid var(--border);
    overflow: hidden;
  }

  .panel-header {
    padding: 10px 16px;
    background: var(--bg2);
    border-bottom: 1px solid var(--border);
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-shrink: 0;
  }

  .panel-title {
    font-size: 10px;
    letter-spacing: 2px;
    text-transform: uppercase;
    color: var(--muted);
  }

  #alert-count {
    font-size: 10px;
    color: var(--dim);
  }

  #alerts-list {
    flex: 1;
    overflow-y: auto;
    padding: 8px;
  }

  #alerts-list::-webkit-scrollbar { width: 4px; }
  #alerts-list::-webkit-scrollbar-track { background: var(--bg); }
  #alerts-list::-webkit-scrollbar-thumb { background: var(--border); }

  .alert-card {
    background: var(--bg2);
    border: 1px solid var(--border);
    border-left-width: 3px;
    padding: 10px 14px;
    margin-bottom: 6px;
    display: flex;
    justify-content: space-between;
    align-items: flex-start;
    gap: 12px;
    animation: slideIn .25s ease;
  }

  @keyframes slideIn {
    from { opacity: 0; transform: translateY(-8px); }
    to   { opacity: 1; transform: translateY(0); }
  }

  .alert-left .alert-type {
    font-size: 10px;
    font-weight: 600;
    letter-spacing: 1.5px;
    text-transform: uppercase;
    margin-bottom: 4px;
  }

  .alert-left .alert-ticker {
    font-size: 14px;
    font-weight: 600;
    color: var(--bright);
    margin-bottom: 4px;
  }

  .alert-left .alert-detail {
    color: var(--muted);
    font-size: 10px;
    line-height: 1.8;
  }

  .alert-right {
    display: flex;
    flex-direction: column;
    align-items: flex-end;
    gap: 6px;
    flex-shrink: 0;
  }

  .alert-time {
    font-size: 10px;
    color: var(--dim);
  }

  .alert-link {
    font-size: 10px;
    color: var(--blue);
    text-decoration: none;
    border: 1px solid #42a5f540;
    padding: 2px 8px;
    border-radius: 2px;
    transition: all .2s;
  }
  .alert-link:hover { background: #42a5f518; }

  #empty-state {
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    height: 100%;
    color: var(--dim);
    gap: 8px;
  }

  #empty-state .icon { font-size: 28px; opacity: .4; }
  #empty-state .msg  { font-size: 11px; letter-spacing: 1px; }

  /* ── WATCHLIST PANEL ── */
  #watchlist-panel {
    width: 320px;
    display: flex;
    flex-direction: column;
    overflow: hidden;
    flex-shrink: 0;
  }

  /* ── ADD STOCK FORM ── */
  #add-form {
    padding: 14px;
    border-bottom: 1px solid var(--border);
    background: var(--bg2);
    flex-shrink: 0;
  }

  .form-label {
    font-size: 9px;
    letter-spacing: 2px;
    text-transform: uppercase;
    color: var(--muted);
    margin-bottom: 10px;
    display: block;
  }

  .input-row {
    display: flex;
    flex-direction: column;
    gap: 6px;
    margin-bottom: 8px;
  }

  input[type="text"] {
    width: 100%;
    padding: 7px 10px;
    background: var(--bg3);
    border: 1px solid var(--border);
    color: var(--bright);
    font-family: var(--font-mono);
    font-size: 11px;
    border-radius: 2px;
    outline: none;
    transition: border-color .2s;
  }
  input[type="text"]:focus { border-color: var(--green); }
  input[type="text"]::placeholder { color: var(--dim); }

  #add-btn {
    width: 100%;
    padding: 7px;
    background: var(--green-dim);
    border: 1px solid var(--green);
    color: var(--green);
    font-family: var(--font-mono);
    font-size: 10px;
    font-weight: 500;
    letter-spacing: 2px;
    text-transform: uppercase;
    cursor: pointer;
    border-radius: 2px;
    transition: background .2s;
  }
  #add-btn:hover { background: #00e67630; }

  #form-msg {
    margin-top: 6px;
    font-size: 10px;
    min-height: 14px;
    letter-spacing: .5px;
  }

  /* ── STOCK LIST ── */
  #stock-list {
    flex: 1;
    overflow-y: auto;
    padding: 8px;
  }

  #stock-list::-webkit-scrollbar { width: 4px; }
  #stock-list::-webkit-scrollbar-thumb { background: var(--border); }

  .stock-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 7px 10px;
    margin-bottom: 4px;
    background: var(--bg2);
    border: 1px solid var(--border);
    border-radius: 2px;
    animation: slideIn .2s ease;
  }

  .stock-row:hover { border-color: var(--dim); }

  .stock-ticker {
    font-size: 11px;
    font-weight: 500;
    color: var(--bright);
    letter-spacing: .5px;
  }

  .stock-url-link {
    font-size: 9px;
    color: var(--dim);
    text-decoration: none;
    margin-left: 8px;
  }
  .stock-url-link:hover { color: var(--blue); }

  .remove-btn {
    background: transparent;
    border: none;
    color: var(--dim);
    cursor: pointer;
    font-size: 14px;
    line-height: 1;
    padding: 0 4px;
    transition: color .2s;
  }
  .remove-btn:hover { color: var(--red); }

  /* ── STATUS BAR ── */
  #statusbar {
    padding: 5px 16px;
    background: var(--bg2);
    border-top: 1px solid var(--border);
    display: flex;
    gap: 20px;
    font-size: 10px;
    color: var(--dim);
    flex-shrink: 0;
    letter-spacing: .5px;
  }
  #statusbar span b { color: var(--muted); }

  /* ── SCAN FLASH ── */
  #scan-flash {
    position: fixed;
    top: 44px;
    left: 50%;
    transform: translateX(-50%);
    background: #42a5f5;
    color: #000;
    font-size: 10px;
    letter-spacing: 2px;
    font-weight: 600;
    padding: 4px 16px;
    border-radius: 2px;
    opacity: 0;
    pointer-events: none;
    transition: opacity .3s;
    text-transform: uppercase;
  }
  #scan-flash.show { opacity: 1; }
</style>
</head>
<body>

<!-- TOP BAR -->
<div id="topbar">
  <div class="logo">Alert<span>Engine</span></div>
  <div id="market-pill" class="pill closed"><span class="dot"></span> <span id="market-label">--</span></div>
  <div id="scan-pill" class="pill scan" style="display:none"><span class="dot"></span> SCANNING</div>
  <span id="last-scan" style="font-size:10px;color:var(--muted)"></span>
  <span id="ist-clock">--:--:-- IST</span>
  <button id="notif-btn" onclick="requestNotifications()">🔔 Enable Alerts</button>
</div>

<!-- MAIN -->
<div id="main">

  <!-- ALERTS FEED -->
  <div id="alerts-panel">
    <div class="panel-header">
      <span class="panel-title">Live Alerts</span>
      <span id="alert-count">0 alerts</span>
    </div>
    <div id="alerts-list">
      <div id="empty-state">
        <div class="icon">📡</div>
        <div class="msg">Waiting for market signals...</div>
      </div>
    </div>
  </div>

  <!-- WATCHLIST -->
  <div id="watchlist-panel">
    <div class="panel-header">
      <span class="panel-title">Watchlist</span>
      <span id="stock-count" style="font-size:10px;color:var(--dim)">0 stocks</span>
    </div>

    <div id="add-form">
      <label class="form-label">Add Stock</label>
      <div class="input-row">
        <input type="text" id="inp-ticker" placeholder="Ticker  e.g. TCS.NS" />
        <input type="text" id="inp-url" placeholder="Groww URL (optional)" />
      </div>
      <button id="add-btn" onclick="addStock()">+ Add to Watchlist</button>
      <div id="form-msg"></div>
    </div>

    <div id="stock-list"></div>
  </div>

</div>

<!-- STATUS BAR -->
<div id="statusbar">
  <span>IST <b id="sb-time">--:--</b></span>
  <span>Stocks <b id="sb-stocks">0</b></span>
  <span>Alerts <b id="sb-alerts">0</b></span>
  <span>Clients <b id="sb-clients">1</b></span>
  <span>Last scan <b id="sb-scan">—</b></span>
</div>

<div id="scan-flash">SCANNING</div>

<script>
// ─── STATE ───────────────────────────────────────────────
let alertCount = 0;
let notifGranted = (Notification.permission === "granted");

// ─── CLOCK ───────────────────────────────────────────────
function updateClock() {
  const now = new Date();
  const ist = new Date(now.toLocaleString("en-US", { timeZone: "Asia/Kolkata" }));
  const hh = String(ist.getHours()).padStart(2, "0");
  const mm = String(ist.getMinutes()).padStart(2, "0");
  const ss = String(ist.getSeconds()).padStart(2, "0");
  document.getElementById("ist-clock").textContent = `${hh}:${mm}:${ss} IST`;
  document.getElementById("sb-time").textContent = `${hh}:${mm}`;
}
setInterval(updateClock, 1000);
updateClock();

// ─── NOTIFICATIONS ────────────────────────────────────────
function requestNotifications() {
  if (Notification.permission === "granted") {
    notifGranted = true;
    setNotifBtn(true);
    return;
  }
  Notification.requestPermission().then(p => {
    notifGranted = p === "granted";
    setNotifBtn(notifGranted);
  });
}

function setNotifBtn(granted) {
  const btn = document.getElementById("notif-btn");
  if (granted) {
    btn.textContent = "🔔 Alerts On";
    btn.classList.add("granted");
  }
}

function sendBrowserNotif(type, symbol, details) {
  if (!notifGranted) return;
  const body = Object.entries(details).map(([k,v]) => `${k}: ${v}`).join("  |  ");
  new Notification(`🚨 ${type}`, { body: `${symbol}  ${body}`, icon: "" });
}

if (notifGranted) setNotifBtn(true);

// ─── SSE ─────────────────────────────────────────────────
const es = new EventSource("/stream");

es.onmessage = function(e) {
  const data = JSON.parse(e.data);

  if (data.type === "alert") {
    addAlertCard(data);
    sendBrowserNotif(data.alertType, data.symbol, data.details);
    alertCount++;
    document.getElementById("alert-count").textContent = `${alertCount} alert${alertCount !== 1 ? "s" : ""}`;
    document.getElementById("sb-alerts").textContent = alertCount;
  }

  if (data.type === "scan_start") {
    document.getElementById("scan-pill").style.display = "flex";
    flashScan();
  }

  if (data.type === "scan_done") {
    document.getElementById("scan-pill").style.display = "none";
    document.getElementById("last-scan").textContent = `Last scan ${data.time}`;
    document.getElementById("sb-scan").textContent = data.time;
  }

  if (data.type === "market_closed") {
    updateMarketPill(false, data.status);
  }

  if (data.type === "watchlist_update") {
    fetchWatchlist();
  }
};

es.onerror = function() {
  // auto-reconnects — nothing to do
};

// ─── ALERT CARD ──────────────────────────────────────────
function addAlertCard(d) {
  const empty = document.getElementById("empty-state");
  if (empty) empty.remove();

  const list = document.getElementById("alerts-list");

  const card = document.createElement("div");
  card.className = "alert-card";
  card.style.borderLeftColor = d.color;

  const detailHtml = Object.entries(d.details)
    .map(([k,v]) => `<span>${k}: <b style="color:var(--bright)">${v}</b></span>`)
    .join("  ");

  const linkHtml = d.url
    ? `<a class="alert-link" href="${d.url}" target="_blank">↗ Groww</a>`
    : "";

  card.innerHTML = `
    <div class="alert-left">
      <div class="alert-type" style="color:${d.color}">${d.alertType}</div>
      <div class="alert-ticker">${d.symbol}</div>
      <div class="alert-detail">${detailHtml}</div>
    </div>
    <div class="alert-right">
      <span class="alert-time">${d.time}</span>
      ${linkHtml}
    </div>
  `;

  list.insertBefore(card, list.firstChild);
}

// ─── SCAN FLASH ──────────────────────────────────────────
function flashScan() {
  const el = document.getElementById("scan-flash");
  el.classList.add("show");
  setTimeout(() => el.classList.remove("show"), 2000);
}

// ─── MARKET STATUS ───────────────────────────────────────
function updateMarketPill(isOpen, label) {
  const pill = document.getElementById("market-pill");
  pill.className = "pill " + (isOpen ? "open" : "closed");
  document.getElementById("market-label").textContent = label;
}

// ─── WATCHLIST API ───────────────────────────────────────
async function fetchWatchlist() {
  const res = await fetch("/api/stocks");
  const data = await res.json();
  renderWatchlist(data);
  document.getElementById("stock-count").textContent = `${data.length} stocks`;
  document.getElementById("sb-stocks").textContent = data.length;
}

function renderWatchlist(stocks) {
  const list = document.getElementById("stock-list");
  list.innerHTML = "";
  stocks.forEach(s => {
    const row = document.createElement("div");
    row.className = "stock-row";
    row.id = `stock-${s.ticker}`;
    const linkHtml = s.url
      ? `<a class="stock-url-link" href="${s.url}" target="_blank">↗</a>`
      : "";
    row.innerHTML = `
      <div>
        <span class="stock-ticker">${s.ticker}</span>
        ${linkHtml}
      </div>
      <button class="remove-btn" onclick="removeStock('${s.ticker}')" title="Remove">✕</button>
    `;
    list.appendChild(row);
  });
}

async function addStock() {
  const ticker = document.getElementById("inp-ticker").value.trim().toUpperCase();
  const url    = document.getElementById("inp-url").value.trim();
  const msg    = document.getElementById("form-msg");

  if (!ticker) { showMsg("Ticker is required", "var(--red)"); return; }

  const res = await fetch("/api/stocks", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ ticker, url }),
  });

  if (res.ok) {
    document.getElementById("inp-ticker").value = "";
    document.getElementById("inp-url").value    = "";
    showMsg(`✓ ${ticker} added`, "var(--green)");
    fetchWatchlist();
  } else {
    showMsg("Error adding stock", "var(--red)");
  }
}

async function removeStock(ticker) {
  const res = await fetch(`/api/stocks/${ticker}`, { method: "DELETE" });
  if (res.ok) {
    const el = document.getElementById(`stock-${ticker}`);
    if (el) el.remove();
    fetchWatchlist();
  }
}

function showMsg(text, color) {
  const el = document.getElementById("form-msg");
  el.textContent = text;
  el.style.color = color;
  setTimeout(() => { el.textContent = ""; }, 3000);
}

// ─── ALSO allow Enter key on ticker input ─────────────────
document.getElementById("inp-url").addEventListener("keydown", e => {
  if (e.key === "Enter") addStock();
});
document.getElementById("inp-ticker").addEventListener("keydown", e => {
  if (e.key === "Enter") document.getElementById("inp-url").focus();
});

// ─── INIT ─────────────────────────────────────────────────
async function init() {
  fetchWatchlist();

  // Load existing alerts
  const res = await fetch("/api/alerts");
  const data = await res.json();
  data.reverse().forEach(a => {
    addAlertCard({
      alertType: a.type,
      symbol:    a.symbol,
      time:      a.time,
      details:   a.details,
      color:     a.color,
      url:       "",
    });
  });
  alertCount = data.length;
  document.getElementById("alert-count").textContent = `${alertCount} alert${alertCount !== 1 ? "s" : ""}`;
  document.getElementById("sb-alerts").textContent = alertCount;

  // Status
  const sr = await fetch("/api/status");
  const st = await sr.json();
  updateMarketPill(st.marketOpen, st.status);
  if (st.lastScan) {
    document.getElementById("last-scan").textContent = `Last scan ${st.lastScan}`;
    document.getElementById("sb-scan").textContent = st.lastScan;
  }
  document.getElementById("sb-clients").textContent = st.clients;
}

init();
</script>
</body>
</html>"""

@app.route("/")
def dashboard():
    return render_template_string(DASHBOARD)

# ================================================================
# START
# ================================================================

print("✅ Alert Engine starting...")
threading.Thread(target=scanner, daemon=True).start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
