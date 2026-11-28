// ============================================================
//  Bybit Scanner Backend — runs 24/7, logs signals to Redis
// ============================================================

// ---- Settings (match your HTML scanner) ----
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
const SELF_URL = process.env.RENDER_EXTERNAL_URL || '';  // set automatically by Render
const MAX_HISTORY = 500;    // max signal events stored in Redis

// ---- State ----
let hist = [];
let prevSignals = {};   // sym → { flags, score, firstSeen }
let scanCount = 0;
let lastScanTime = null;

// ---- Helpers ----
const sgn = n => (n >= 0 ? '+' : '') + n.toFixed(2);
const fmtP = p => p >= 100 ? p.toFixed(2) : p >= 1 ? p.toFixed(3) : p >= 0.01 ? p.toFixed(5) : p.toPrecision(3);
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
  // Pipeline: LPUSH then LTRIM to cap history
  await redisPost('/pipeline', [
    ['lpush', 'bybit:signals', JSON.stringify(event)],
    ['ltrim', 'bybit:signals', '0', String(MAX_HISTORY - 1)]
  ]);
}

// ---- Analysis (same logic as the HTML file) ----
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

// ---- Main scan tick ----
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

    // Detect new and updated signals (score >= 2)
    for (const [sym, row] of Object.entries(rows)) {
      if (row.score >= 2) {
        const label = sym.replace('USDT', '');
        if (!prevSignals[sym]) {
          // Brand-new signal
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

    // Detect cleared signals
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

    // Persist events to Redis
    for (const ev of events) {
      await logEvent(ev);
    }

    const active = Object.keys(prevSignals).length;
    console.log(`[${iso()}] Scan #${scanCount} · ${Object.keys(rows).length} coins · ${active} active signal(s)${events.length ? ` · ${events.length} new event(s)` : ''}`);

  } catch (e) {
    console.error(`[${iso()}] ❌ Scan error: ${e.message}`);
  }
}

// ---- HTTP server (health check + signal history API) ----
const http = require('http');

const server = http.createServer(async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }

  const url = new URL(req.url, `http://localhost:${PORT}`);

  // GET /health
  if (url.pathname === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok',
      scanCount,
      lastScanTime,
      activeSignals: Object.keys(prevSignals).length,
      activeSymbols: Object.keys(prevSignals).map(s => s.replace('USDT', '')),
      snapshots: hist.length
    }));
    return;
  }

  // GET /api/signals?limit=100
  if (url.pathname === '/api/signals') {
    const limit = Math.min(parseInt(url.searchParams.get('limit') || '100', 10), 500);
    if (!UPSTASH_URL || !UPSTASH_TOKEN) {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [], note: 'No Redis configured — set UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN env vars' }));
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

  // Root — simple status page
  if (url.pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/html' });
    res.end(`<!DOCTYPE html><html><body style="font:16px system-ui;padding:24px;background:#0e1420;color:#e8edf6">
      <h2>Bybit Scanner Backend ✅</h2>
      <p>Running since start · Scans every 30 seconds</p>
      <p><a href="/health" style="color:#4f8cff">/health</a> — status JSON<br>
         <a href="/api/signals" style="color:#4f8cff">/api/signals</a> — signal history JSON</p>
    </body></html>`);
    return;
  }

  res.writeHead(404); res.end();
});

server.listen(PORT, () => {
  console.log(`[${iso()}] 🚀 Bybit Scanner backend started on port ${PORT}`);
  if (!UPSTASH_URL) console.warn(`[${iso()}] ⚠️  No UPSTASH_REDIS_REST_URL set — history will not be saved`);

  // Start scanning
  tick();
  setInterval(tick, POLL_MS);

  // Self-ping every 10 minutes to prevent Render's free tier from sleeping
  if (SELF_URL) {
    setInterval(async () => {
      try {
        await fetch(`${SELF_URL}/health`);
        console.log(`[${iso()}] 💓 Self-ping OK`);
      } catch (e) {
        console.warn(`[${iso()}] Self-ping failed: ${e.message}`);
      }
    }, 10 * 60 * 1000); // every 10 minutes
    console.log(`[${iso()}] 💓 Self-ping enabled → ${SELF_URL}/health`);
  }
});
