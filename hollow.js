// ============================================================
//  Bybit Scanner Backend — 12h Hollow Flip (24/7)
// ============================================================

const http = require('http');

const TICKERS_API = 'https://api.bybit.com/v5/market/tickers?category=linear';
const KLINE_API   = 'https://api.bybit.com/v5/market/kline';
const POLL_MS     = 60000;    // scan every 60 seconds (respects rate limits)
const MIN_TURNOVER = 1e6;     // ignore coins under $1M 24h volume
const BATCH_SIZE  = 10;       // concurrent kline requests
const BATCH_DELAY = 200;      // ms between batches

const UPSTASH_URL   = process.env.UPSTASH_REDIS_REST_URL;
const UPSTASH_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;
const PORT          = process.env.PORT || 3000;
const SELF_URL      = process.env.RENDER_EXTERNAL_URL || '';
const MAX_HISTORY   = 500;

const startTime = Date.now();
let lastState   = {};   // sym -> { periodStart, color }
let prevSignals = {};   // sym -> { flags, score, firstSeen, periodStart, open, close, pct }
let scanCount   = 0;
let lastScanTime = null;
let isScanning  = false;

const sgn = n => (n >= 0 ? '+' : '') + n.toFixed(2);
const iso = () => new Date().toISOString();
const sleep = ms => new Promise(r => setTimeout(r, ms));

function get12hPeriodStart(nowMs) {
  const TWELVE_H = 12 * 3600 * 1000;
  return Math.floor(nowMs / TWELVE_H) * TWELVE_H;
}

async function redisPost(path, body) {
  if (!UPSTASH_URL || !UPSTASH_TOKEN) return;
  try {
    const res = await fetch(`${UPSTASH_URL}${path}`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${UPSTASH_TOKEN}`,
        'Content-Type': 'application/json'
      },
      body: JSON.stringify(body)
    });
    return res.json();
  } catch (e) {
    console.error(`[Redis] ${e.message}`);
  }
}

async function logEvents(events) {
  if (!events.length) return;
  const pipeline = [];
  for (const ev of events) {
    pipeline.push(['lpush', 'bybit:signals', JSON.stringify(ev)]);
    pipeline.push(['ltrim', 'bybit:signals', '0', String(MAX_HISTORY - 1)]);
  }
  await redisPost('/pipeline', pipeline);
}

async function fetch1hCandles(sym) {
  const url = `${KLINE_API}?category=linear&symbol=${sym}&interval=60&limit=24`;
  const r = await fetch(url);
  if (!r.ok) return null;
  const j = await r.json();
  if (j.retCode !== 0 || !j.result?.list?.length) return null;
  // Bybit returns newest-first; sort oldest-first
  return j.result.list.slice().sort((a, b) => Number(a[0]) - Number(b[0]));
}

async function tick() {
  if (isScanning) return;
  isScanning = true;
  try {
    const r = await fetch(TICKERS_API);
    const j = await r.json();
    const now = Date.now();
    const periodStart = get12hPeriodStart(now);

    const symbols = [];
    for (const x of (j.result?.list || [])) {
      if (x.symbol.endsWith('USDT') && +x.turnover24h >= MIN_TURNOVER) {
        symbols.push(x.symbol);
      }
    }

    const events = [];

    // Clear any active signals whose 12h period has ended
    for (const sym of Object.keys(prevSignals)) {
      if (prevSignals[sym].periodStart !== periodStart) {
        const dur = Math.round((now - prevSignals[sym].firstSeen) / 60000);
        const ev = {
          time: new Date(now).toISOString(),
          type: 'cleared',
          symbol: sym.replace('USDT', ''),
          price: prevSignals[sym].close,
          flags: [...prevSignals[sym].flags, '12h period ended'],
          score: 0,
          durationMin: dur
        };
        events.push(ev);
        delete prevSignals[sym];
        console.log(`[${iso()}] ✅ CLEARED (period ended): ${sym}`);
      }
    }

    // Fetch 1h candles in rate-limited batches
    for (let i = 0; i < symbols.length; i += BATCH_SIZE) {
      const batch = symbols.slice(i, i + BATCH_SIZE);
      const results = await Promise.all(batch.map(async sym => {
        try {
          return { sym, candles: await fetch1hCandles(sym) };
        } catch {
          return { sym, candles: null };
        }
      }));

      for (const { sym, candles } of results) {
        if (!candles) continue;
        const periodCandles = candles.filter(c => Number(c[0]) >= periodStart);
        if (!periodCandles.length) continue;

        const open  = Number(periodCandles[0][1]);
        const close = Number(periodCandles[periodCandles.length - 1][4]);
        if (!open || !close) continue;

        const color = close >= open ? 'GREEN' : 'RED';
        const pct   = ((close - open) / open) * 100;
        const prev  = lastState[sym];

        // First reading after restart or first reading of a new 12h period: record only, don't fire
        if (!prev || prev.periodStart !== periodStart) {
          lastState[sym] = { periodStart, color };
          continue;
        }

        // Colour changed during the same 12h period!
        if (prev.color !== color) {
          lastState[sym] = { periodStart, color };
          const label = sym.replace('USDT', '');
          const flag  = `12h Hollow → ${color}`;
          const detail = `${sgn(pct)}% (O: ${open} → C: ${close})`;

          // If already active, clear the old flip first
          if (prevSignals[sym]) {
            const dur = Math.round((now - prevSignals[sym].firstSeen) / 60000);
            events.push({
              time: new Date(now).toISOString(),
              type: 'cleared',
              symbol: label,
              price: close,
              flags: [prevSignals[sym].flags[0], detail],
              score: 0,
              durationMin: dur
            });
            console.log(`[${iso()}] ✅ CLEARED (flipped back): ${sym} | ${detail}`);
          }

          prevSignals[sym] = {
            flags: [flag, detail],
            score: 1,
            firstSeen: now,
            periodStart,
            open,
            close,
            pct
          };

          events.push({
            time: new Date(now).toISOString(),
            type: 'appeared',
            symbol: label,
            price: close,
            flags: [flag, detail],
            score: 1
          });
          console.log(`[${iso()}] 🔔 SIGNAL: ${sym} | ${flag} | ${detail}`);
        } else if (prevSignals[sym]) {
          // Update latest close/% on active signal
          prevSignals[sym].close = close;
          prevSignals[sym].pct = pct;
          prevSignals[sym].flags[1] = `${sgn(pct)}% (O: ${open} → C: ${close})`;
        }
      }

      if (i + BATCH_SIZE < symbols.length) await sleep(BATCH_DELAY);
    }

    scanCount++;
    lastScanTime = new Date(now).toISOString();

    await logEvents(events);
    if (UPSTASH_URL && UPSTASH_TOKEN) {
      await redisPost('/pipeline', [
        ['set', 'bybit:active_signals', JSON.stringify(prevSignals)],
        ['expire', 'bybit:active_signals', '86400']
      ]);
    }

    console.log(`[${iso()}] Scan #${scanCount} · ${symbols.length} coins · ${Object.keys(prevSignals).length} active flip(s)`);
  } catch (e) {
    console.error(`[${iso()}] ❌ Scan error: ${e.message}`);
  } finally {
    isScanning = false;
  }
}

const server = http.createServer(async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }

  const url = new URL(req.url, `http://localhost:${PORT}`);

  if (url.pathname === '/health') {
    const uptimeSec = Math.floor((Date.now() - startTime) / 1000);
    const mem = process.memoryUsage();
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok',
      scanCount,
      lastScanTime,
      activeSignals: Object.keys(prevSignals).length,
      activeSymbols: Object.keys(prevSignals).map(s => s.replace('USDT', '')),
      activeDetails: prevSignals,
      uptimeSec,
      uptimeHours: (uptimeSec / 3600).toFixed(2),
      memoryMb: (mem.rss / 1024 / 1024).toFixed(1),
      freeHoursQuota: 750
    }));
    return;
  }

  if (url.pathname === '/api/signals') {
    const limit = Math.min(parseInt(url.searchParams.get('limit') || '100', 10), 500);
    if (!UPSTASH_URL || !UPSTASH_TOKEN) {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [] }));
      return;
    }
    try {
      const r = await fetch(`${UPSTASH_URL}/lrange/bybit:signals/0/${limit - 1}`, {
        headers: { Authorization: `Bearer ${UPSTASH_TOKEN}` }
      });
      const json = await r.json();
      const data = (json.result || []).map(s => JSON.parse(s));
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data, total: data.length }));
    } catch (e) {
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  if (url.pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(`<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Bybit 12h Hollow Flip</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #0b0e14; color: #e6edf3; padding: 16px; line-height: 1.5; }
    .header { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px; background: #151b26; border: 1px solid #283042; border-radius: 12px; padding: 16px 20px; margin-bottom: 16px; }
    h1 { font-size: 1.3rem; color: #58a6ff; }
    .btn { background: #238636; color: #fff; border: none; padding: 8px 16px; border-radius: 6px; cursor: pointer; font-weight: 600; font-size: 0.85rem; }
    .meta { font-size: 0.8rem; color: #8b949e; }
    .usage-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px; margin-bottom: 20px; }
    .usage-card { background: #151b26; border: 1px solid #283042; border-radius: 10px; padding: 14px 16px; }
    .card-label { font-size: 0.75rem; color: #8b949e; text-transform: uppercase; font-weight: 600; margin-bottom: 4px; }
    .card-val { font-size: 1.25rem; font-weight: 700; color: #f0f6fc; }
    .section-title { font-size: 1.05rem; margin: 20px 0 10px; color: #f0f6fc; display: flex; justify-content: space-between; }
    .table-container { background: #151b26; border: 1px solid #283042; border-radius: 10px; overflow-x: auto; }
    table { width: 100%; border-collapse: collapse; text-align: left; font-size: 0.9rem; }
    th { background: #1c2433; padding: 12px 16px; color: #8b949e; font-weight: 600; border-bottom: 1px solid #283042; }
    td { padding: 12px 16px; border-bottom: 1px solid #1c2433; }
    tr:last-child td { border-bottom: none; }
    .coin { font-weight: 700; color: #58a6ff; }
    .tag { display: inline-block; background: #202836; border: 1px solid #2f3b50; color: #c9d1d9; padding: 2px 8px; border-radius: 4px; font-size: 0.75rem; margin: 2px 4px 2px 0; }
    .appeared { color: #3fb950; font-weight: 700; }
    .cleared { color: #8b949e; font-weight: 700; }
  </style>
</head>
<body>
  <div class="header">
    <div>
      <h1>⚡ Bybit 12h Hollow Flip</h1>
      <div class="meta" id="status-info">Loading...</div>
    </div>
    <button class="btn" onclick="fetchData()">Refresh</button>
  </div>

  <div class="usage-grid">
    <div class="usage-card"><div class="card-label">Server Uptime</div><div class="card-val" id="uptime-val">0h 0m</div></div>
    <div class="usage-card"><div class="card-label">Free Hours (Render)</div><div class="card-val" id="hours-val">0 / 750 hrs</div></div>
    <div class="usage-card"><div class="card-label">Memory Usage</div><div class="card-val" id="mem-val">0 MB</div></div>
    <div class="usage-card"><div class="card-label">Total Scans</div><div class="card-val" id="scans-val">0</div></div>
  </div>

  <div class="section-title">
    <span>📌 Active Signals (<span id="active-count">0</span>)</span>
    <span class="meta" id="countdown">Auto-refresh: 15s</span>
  </div>
  <div class="table-container">
    <table>
      <thead><tr><th>Coin</th><th>Signal</th><th>Details</th></tr></thead>
      <tbody id="active-body"><tr><td colspan="3" class="meta">Scanning...</td></tr></tbody>
    </table>
  </div>

  <div class="section-title"><span>🔔 Signal History Log</span></div>
  <div class="table-container">
    <table>
      <thead><tr><th>Time</th><th>Type</th><th>Coin</th><th>Price</th><th>Details</th></tr></thead>
      <tbody id="events-body"><tr><td colspan="5" class="meta">Loading...</td></tr></tbody>
    </table>
  </div>

  <script>
    let timer = 15;
    async function fetchData() {
      try {
        const [hRes, sRes] = await Promise.all([fetch('/health'), fetch('/api/signals?limit=25')]);
        const health = await hRes.json();
        const signals = await sRes.json();

        const sec = health.uptimeSec || 0;
        document.getElementById('uptime-val').textContent = Math.floor(sec/3600) + 'h ' + Math.floor((sec%3600)/60) + 'm';
        document.getElementById('hours-val').textContent = (health.uptimeHours || 0) + ' / 750 hrs';
        document.getElementById('mem-val').textContent = (health.memoryMb || 0) + ' MB';
        document.getElementById('scans-val').textContent = (health.scanCount || 0).toLocaleString();
        document.getElementById('status-info').textContent = health.lastScanTime ? 'Last Scan: ' + new Date(health.lastScanTime).toLocaleTimeString() : 'Starting first scan...';

        const details = health.activeDetails || {};
        const entries = Object.entries(details);
        document.getElementById('active-count').textContent = entries.length;
        const ab = document.getElementById('active-body');
        ab.innerHTML = entries.length
          ? entries.map(([sym, info]) => '<tr><td class="coin">' + sym + '</td><td><span class="tag">' + (info.flags[0] || '') + '</span></td><td class="meta">' + (info.flags[1] || '') + '</td></tr>').join('')
          : '<tr><td colspan="3" class="meta">No 12h Hollow Flips detected yet in this period.</td></tr>';

        const eb = document.getElementById('events-body');
        eb.innerHTML = (signals.data && signals.data.length)
          ? signals.data.map(ev => '<tr><td class="meta">' + new Date(ev.time).toLocaleTimeString() + '</td><td><span class="' + (ev.type === 'appeared' ? 'appeared' : 'cleared') + '">' + ev.type.toUpperCase() + '</span></td><td class="coin">' + ev.symbol + '</td><td>$' + ev.price + '</td><td>' + (ev.flags || []).map(f => '<span class="tag">' + f + '</span>').join('') + '</td></tr>').join('')
          : '<tr><td colspan="5" class="meta">No recent events.</td></tr>';
        timer = 15;
      } catch (e) { console.error(e); }
    }
    setInterval(() => { timer--; if (timer <= 0) fetchData(); else document.getElementById('countdown').textContent = 'Auto-refresh: ' + timer + 's'; }, 1000);
    fetchData();
  </script>
</body>
</html>`);
    return;
  }

  res.writeHead(404); res.end();
});

server.listen(PORT, () => {
  console.log(`[${iso()}] 🚀 Bybit 12h Hollow Flip Scanner started on port ${PORT}`);
  tick();
  setInterval(tick, POLL_MS);
  if (SELF_URL) {
    setInterval(async () => { try { await fetch(`${SELF_URL}/health`); } catch {} }, 10 * 60 * 1000);
  }
});
