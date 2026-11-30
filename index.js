// ============================================================
//  Bybit Scanner Backend — runs 24/7, logs signals to Redis
// ============================================================

const API = 'https://api.bybit.com/v5/market/tickers?category=linear';
const POLL_MS = 30000;      // scan every 30 seconds
const KEEP = 40;            // snapshots kept in memory
const WINDOW_MIN = 5;       // compare against ~5 minutes ago
const MIN_TURNOVER = 1e6;   // ignore coins under $1M 24h volume
const OI_JUMP = 2;          // % OI rise in the window
const OI_FLAT = 1.5;        // price must move less than this %
const VOL_X = 3;            // volume rate vs coin's 24h average
const FUND_LEVEL = 0.05;    // |funding| % considered extreme
const FUND_SHIFT = 0.01;    // funding change % in the window
const PREM_X = 0.5;         // futures vs spot index % gap

const UPSTASH_URL   = process.env.UPSTASH_REDIS_REST_URL;
const UPSTASH_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;
const PORT = process.env.PORT || 3000;
const SELF_URL = process.env.RENDER_EXTERNAL_URL || '';
const MAX_HISTORY = 500;

// Track Uptime & Stats
const startTime = Date.now();
let hist = [];
let prevSignals = {};
let scanCount = 0;
let lastScanTime = null;

const sgn = n => (n >= 0 ? '+' : '') + n.toFixed(2);
const iso = () => new Date().toISOString();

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

async function logEvent(event) {
  await redisPost('/pipeline', [
    ['lpush', 'bybit:signals', JSON.stringify(event)],
    ['ltrim', 'bybit:signals', '0', String(MAX_HISTORY - 1)]
  ]);
}

function baseSnap(now) {
  let pick = null;
  for (const s of hist) if (now - s.t >= WINDOW_MIN * 60000) pick = s;
  if (pick) return pick;
  const o = hist[0];
  return o && now - o.t >= 60000 ? o : null;
}

function analyse(cur, base) {
  const rows = {};
  for (const sym in cur.map) {
    const c = cur.map[sym];
    const row = {
      sym, c,
      flags: [], score: 0, oiChg: 0, ratio: 0,
      prem: c.ix > 0 ? (c.p / c.ix - 1) * 100 : 0
    };
    if (base && base.map[sym] && c.to >= MIN_TURNOVER) {
      const b = base.map[sym];
      const dt = (cur.t - base.t) / 60000;
      const pChg = (c.p / b.p - 1) * 100;
      row.oiChg = b.oi > 0 ? (c.oi / b.oi - 1) * 100 : 0;
      const rate = (c.to - b.to) / dt, avg = c.to / 1440;
      row.ratio = avg > 0 && rate > 0 ? rate / avg : 0;
      const fShift = c.fr - b.fr;
      if (row.oiChg >= OI_JUMP && Math.abs(pChg) < OI_FLAT)
        row.flags.push('OI build ' + sgn(row.oiChg) + '%');
      if (row.ratio >= VOL_X)
        row.flags.push('Volume ' + row.ratio.toFixed(1) + 'x');
      if (Math.abs(c.fr) >= FUND_LEVEL || Math.abs(fShift) >= FUND_SHIFT)
        row.flags.push('Funding ' + sgn(c.fr) + '%');
      row.score = row.flags.length;
    }
    if (Math.abs(row.prem) >= PREM_X) {
      row.flags.push('Premium ' + sgn(row.prem) + '%');
      row.score = row.flags.length;
    }
    rows[sym] = row;
  }
  return rows;
}

async function tick() {
  try {
    const r = await fetch(API);
    const j = await r.json();
    const now = Date.now(), map = {};

    for (const x of j.result.list) {
      if (!x.symbol.endsWith('USDT')) continue;
      map[x.symbol] = {
        p:   +x.lastPrice,
        c24: +x.price24hPcnt * 100,
        to:  +x.turnover24h,
        oi:  +x.openInterestValue,
        fr:  +x.fundingRate * 100,
        p1h: +x.prevPrice1h,
        ix:  +x.indexPrice
      };
    }

    hist.push({ t: now, map });
    if (hist.length > KEEP) hist.shift();
    scanCount++;
    lastScanTime = new Date(now).toISOString();

    const base = baseSnap(now);
    if (!base) {
      console.log(`[${iso()}] Collecting baseline… (${hist.length}/${KEEP} snapshots)`);
      return;
    }

    const rows = analyse({ t: now, map }, base);
    const events = [];

    for (const [sym, row] of Object.entries(rows)) {
      if (row.score >= 2) {
        const label = sym.replace('USDT', '');
        if (!prevSignals[sym]) {
          const ev = {
            time:     new Date(now).toISOString(),
            type:     'appeared',
            symbol:   label,
            price:    row.c.p,
            change24h: row.c.c24,
            flags:    row.flags,
            score:    row.score
          };
          events.push(ev);
          prevSignals[sym] = { flags: row.flags, score: row.score, firstSeen: now };
          console.log(`[${iso()}] 🔔 SIGNAL appeared: ${sym} | ${row.flags.join(' · ')}`);
        }
      }
    }

    for (const sym of Object.keys(prevSignals)) {
      const row = rows[sym];
      if (!row || row.score < 2) {
        const label = sym.replace('USDT', '');
        const dur = Math.round((now - prevSignals[sym].firstSeen) / 60000);
        const ev = {
          time:    new Date(now).toISOString(),
          type:    'cleared',
          symbol:  label,
          price:   row?.c.p || 0,
          flags:   prevSignals[sym].flags,
          score:   0,
          durationMin: dur
        };
        events.push(ev);
        delete prevSignals[sym];
        console.log(`[${iso()}] ✅ CLEARED: ${sym} (lasted ${dur} min)`);
      }
    }

    for (const ev of events) {
      await logEvent(ev);
    }

    if (UPSTASH_URL && UPSTASH_TOKEN) {
      await redisPost('/pipeline', [
        ['set', 'bybit:active_signals', JSON.stringify(prevSignals)],
        ['expire', 'bybit:active_signals', '86400']
      ]);
    }

    const active = Object.keys(prevSignals).length;
    console.log(`[${iso()}] Scan #${scanCount} · ${Object.keys(rows).length} coins · ${active} active signal(s)`);

  } catch (e) {
    console.error(`[${iso()}] ❌ Scan error: ${e.message}`);
  }
}

const http = require('http');

const server = http.createServer(async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }

  const url = new URL(req.url, `http://localhost:${PORT}`);

  if (url.pathname === '/health') {
    const uptimeSec = Math.floor((Date.now() - startTime) / 1000);
    const uptimeHours = (uptimeSec / 3600).toFixed(2);
    const mem = process.memoryUsage();

    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok',
      scanCount,
      lastScanTime,
      activeSignals: Object.keys(prevSignals).length,
      activeSymbols: Object.keys(prevSignals).map(s => s.replace('USDT', '')),
      snapshots: hist.length,
      uptimeSec,
      uptimeHours,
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
  <title>Bybit Scanner Dashboard</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: #0b0e14;
      color: #e6edf3;
      padding: 16px;
      line-height: 1.5;
    }
    .header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 12px;
      background: #151b26;
      border: 1px solid #283042;
      border-radius: 12px;
      padding: 16px 20px;
      margin-bottom: 16px;
    }
    h1 { font-size: 1.3rem; color: #58a6ff; display: flex; align-items: center; gap: 8px; }
    .status-badge {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      font-size: 0.85rem;
      color: #3fb950;
      background: rgba(63, 185, 80, 0.1);
      padding: 4px 10px;
      border-radius: 20px;
      border: 1px solid rgba(63, 185, 80, 0.2);
    }
    .pulse { width: 8px; height: 8px; background: #3fb950; border-radius: 50%; display: inline-block; animation: blink 1.5s infinite; }
    @keyframes blink { 0%, 100% { opacity: 1; } 50% { opacity: 0.3; } }
    .btn {
      background: #238636;
      color: #fff;
      border: none;
      padding: 8px 16px;
      border-radius: 6px;
      cursor: pointer;
      font-weight: 600;
      font-size: 0.85rem;
      transition: 0.2s;
    }
    .btn:hover { background: #2ea043; }
    .meta { font-size: 0.8rem; color: #8b949e; }
    
    /* Usage Cards */
    .usage-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
      gap: 12px;
      margin-bottom: 20px;
    }
    .usage-card {
      background: #151b26;
      border: 1px solid #283042;
      border-radius: 10px;
      padding: 14px 16px;
    }
    .card-label { font-size: 0.75rem; color: #8b949e; text-transform: uppercase; font-weight: 600; margin-bottom: 4px; }
    .card-val { font-size: 1.3rem; font-weight: 700; color: #f0f6fc; }
    .progress-bar-bg {
      background: #212836;
      border-radius: 6px;
      height: 6px;
      width: 100%;
      margin-top: 8px;
      overflow: hidden;
    }
    .progress-bar-fill {
      background: #3fb950;
      height: 100%;
      width: 0%;
      transition: width 0.4s ease;
    }

    .section-title { font-size: 1.05rem; margin: 20px 0 10px; color: #f0f6fc; display: flex; align-items: center; justify-content: space-between; }
    .table-container {
      background: #151b26;
      border: 1px solid #283042;
      border-radius: 10px;
      overflow-x: auto;
    }
    table { width: 100%; border-collapse: collapse; text-align: left; font-size: 0.9rem; }
    th { background: #1c2433; padding: 12px 16px; color: #8b949e; font-weight: 600; border-bottom: 1px solid #283042; }
    td { padding: 12px 16px; border-bottom: 1px solid #1c2433; }
    tr:last-child td { border-bottom: none; }
    .coin { font-weight: 700; color: #58a6ff; font-size: 0.95rem; }
    .badge-score {
      background: #1f6feb;
      color: #fff;
      font-size: 0.75rem;
      padding: 2px 8px;
      border-radius: 12px;
      font-weight: 700;
    }
    .badge-score.s3 { background: #d29922; color: #0b0e14; }
    .tags { display: flex; flex-wrap: wrap; gap: 6px; }
    .tag {
      background: #202836;
      border: 1px solid #2f3b50;
      color: #c9d1d9;
      padding: 2px 8px;
      border-radius: 4px;
      font-size: 0.75rem;
    }
    .appeared { color: #3fb950; font-weight: 700; }
    .cleared { color: #8b949e; font-weight: 700; }
  </style>
</head>
<body>
  <div class="header">
    <div>
      <h1>⚡ Bybit Scanner 24/7</h1>
      <div class="meta" id="status-info">Loading scanner metrics...</div>
    </div>
    <div style="display:flex; align-items:center; gap:12px;">
      <div class="status-badge"><span class="pulse"></span> Active</div>
      <button class="btn" onclick="fetchData()">Refresh</button>
    </div>
  </div>

  <!-- Resource & Usage Tracker -->
  <div class="usage-grid">
    <div class="usage-card">
      <div class="card-label">Server Uptime</div>
      <div class="card-val" id="uptime-val">0h 0m</div>
      <div class="meta" id="uptime-sub">Running continuously</div>
    </div>

    <div class="usage-card">
      <div class="card-label">Free Hours Usage (Render)</div>
      <div class="card-val" id="hours-val">0 / 750 hrs</div>
      <div class="progress-bar-bg">
        <div class="progress-bar-fill" id="hours-bar"></div>
      </div>
      <div class="meta" id="hours-pct" style="margin-top:4px;">0% used this month</div>
    </div>

    <div class="usage-card">
      <div class="card-label">Memory Usage</div>
      <div class="card-val" id="mem-val">0 MB</div>
      <div class="meta">Limit: 512 MB Free</div>
    </div>

    <div class="usage-card">
      <div class="card-label">Total Market Scans</div>
      <div class="card-val" id="scans-val">0</div>
      <div class="meta">Every 30 seconds</div>
    </div>
  </div>

  <div class="section-title">
    <span>📌 Active Signals (<span id="active-count">0</span>)</span>
    <span class="meta" id="countdown">Auto-refresh: 10s</span>
  </div>

  <div class="table-container">
    <table>
      <thead>
        <tr>
          <th>Coin</th>
          <th>Score</th>
          <th>Trigger Flags</th>
          <th>Active Since</th>
        </tr>
      </thead>
      <tbody id="active-body">
        <tr><td colspan="4" style="text-align:center; color:#8b949e;">Scanning Bybit markets...</td></tr>
      </tbody>
    </table>
  </div>

  <div class="section-title">
    <span>🔔 Signal History Log</span>
  </div>

  <div class="table-container">
    <table>
      <thead>
        <tr>
          <th>Time</th>
          <th>Type</th>
          <th>Coin</th>
          <th>Price</th>
          <th>Details</th>
        </tr>
      </thead>
      <tbody id="events-body">
        <tr><td colspan="5" style="text-align:center; color:#8b949e;">Loading history...</td></tr>
      </tbody>
    </table>
  </div>

  <script>
    let timer = 10;
    async function fetchData() {
      try {
        const [hRes, sRes] = await Promise.all([
          fetch('/health'),
          fetch('/api/signals?limit=25')
        ]);
        const health = await hRes.json();
        const signals = await sRes.json();

        // Uptime calculations
        const sec = health.uptimeSec || 0;
        const d = Math.floor(sec / 86400);
        const h = Math.floor((sec % 86400) / 3600);
        const m = Math.floor((sec % 3600) / 60);
        document.getElementById('uptime-val').textContent = (d > 0 ? d + 'd ' : '') + h + 'h ' + m + 'm';

        // Free hours usage
        const hoursUsed = parseFloat(health.uptimeHours || 0);
        const pct = Math.min(100, ((hoursUsed / 750) * 100)).toFixed(1);
        document.getElementById('hours-val').textContent = hoursUsed.toFixed(1) + ' / 750 hrs';
        document.getElementById('hours-bar').style.width = pct + '%';
        document.getElementById('hours-pct').textContent = pct + '% of free monthly quota';

        // Memory & Scans
        document.getElementById('mem-val').textContent = (health.memoryMb || 0) + ' MB';
        document.getElementById('scans-val').textContent = health.scanCount.toLocaleString();

        document.getElementById('status-info').textContent = 
          'Last Scan: ' + new Date(health.lastScanTime).toLocaleTimeString() + ' · Memory Snapshots: ' + health.snapshots + '/40';

        document.getElementById('active-count').textContent = health.activeSymbols.length;

        const ab = document.getElementById('active-body');
        if (!health.activeSymbols.length) {
          ab.innerHTML = '<tr><td colspan="4" style="text-align:center; color:#8b949e; padding:20px;">No coins currently meeting high-confidence threshold (Score >= 2).</td></tr>';
        } else {
          ab.innerHTML = health.activeSymbols.map(sym => {
            return '<tr>' +
              '<td class="coin">' + sym + 'USDT</td>' +
              '<td><span class="badge-score s3">Score 2+</span></td>' +
              '<td><div class="tags"><span class="tag">High Volume & Momentum</span></div></td>' +
              '<td class="meta">' + new Date().toLocaleTimeString() + '</td>' +
            '</tr>';
          }).join('');
        }

        const eb = document.getElementById('events-body');
        if (signals.data && signals.data.length) {
          eb.innerHTML = signals.data.map(ev => {
            const isApp = ev.type === 'appeared';
            return '<tr>' +
              '<td class="meta">' + new Date(ev.time).toLocaleTimeString() + '</td>' +
              '<td><span class="' + (isApp ? 'appeared' : 'cleared') + '">' + ev.type.toUpperCase() + '</span></td>' +
              '<td class="coin">' + ev.symbol + '</td>' +
              '<td>$' + ev.price + '</td>' +
              '<td><div class="tags">' + (ev.flags || []).map(f => '<span class="tag">' + f + '</span>').join('') + '</div></td>' +
            '</tr>';
          }).join('');
        }
        timer = 10;
      } catch (e) {
        console.error(e);
      }
    }

    setInterval(() => {
      timer--;
      if (timer <= 0) {
        fetchData();
      } else {
        document.getElementById('countdown').textContent = 'Auto-refresh: ' + timer + 's';
      }
    }, 1000);

    fetchData();
  </script>
</body>
</html>`);
    return;
  }

  res.writeHead(404); res.end();
});

server.listen(PORT, () => {
  console.log(`[${iso()}] 🚀 Bybit Scanner backend started on port ${PORT}`);
  tick();
  setInterval(tick, POLL_MS);

  if (SELF_URL) {
    setInterval(async () => {
      try {
        await fetch(`${SELF_URL}/health`);
      } catch (e) {}
    }, 10 * 60 * 1000);
  }
});
