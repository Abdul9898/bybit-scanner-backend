// ============================================================
//  Bybit Scanner — GitHub Actions edition
//  Runs every 5 minutes on GitHub's servers (free, 24/7)
//  Stores snapshots + signal history in Upstash Redis
// ============================================================

const UPSTASH_URL   = process.env.UPSTASH_REDIS_REST_URL;
const UPSTASH_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;

// Fallback endpoints if one is geoblocked
const ENDPOINTS = [
  'https://bybit-proxy.worker.beacon.host',
  'https://api.bytick.com/v5/market/tickers?category=linear',
  'https://api.bybit.com/v5/market/tickers?category=linear'
];

// ---- Analysis settings ----
const KEEP        = 40;      // snapshots kept in Redis
const WINDOW_MIN  = 5;       // compare with ~5 min ago
const MIN_TURNOVER= 1e6;     // ignore coins under $1M 24h volume
const OI_JUMP     = 2;       // % OI rise in the window
const OI_FLAT     = 1.5;     // price must move less than this %
const VOL_X       = 3;       // volume rate vs coin's 24h average
const FUND_LEVEL  = 0.05;    // |funding| % considered extreme
const FUND_SHIFT  = 0.01;    // funding change % in the window
const PREM_X      = 0.5;     // futures vs spot index % gap
const MAX_SIGNALS = 500;     // max signal events stored

const sgn = n => (n >= 0 ? '+' : '') + n.toFixed(2);
const iso = () => new Date().toISOString();

// ---- Redis helpers ----
async function redisCmd(cmd, ...args) {
  const encoded = args.map(a => encodeURIComponent(a)).join('/');
  const r = await fetch(`${UPSTASH_URL}/${cmd}/${encoded}`, {
    headers: { Authorization: `Bearer ${UPSTASH_TOKEN}` }
  });
  return (await r.json()).result;
}

async function redisPipeline(commands) {
  const r = await fetch(`${UPSTASH_URL}/pipeline`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${UPSTASH_TOKEN}`,
      'Content-Type': 'application/json'
    },
    body: JSON.stringify(commands)
  });
  return r.json();
}

async function fetchBybitData() {
  let lastErr = null;
  for (const url of ENDPOINTS) {
    try {
      const res = await fetch(url, {
        headers: { 'Accept': 'application/json', 'User-Agent': 'Mozilla/5.0' }
      });
      if (!res.ok) {
        throw new Error(`HTTP ${res.status}`);
      }
      const data = await res.json();
      if (data?.result?.list && data.result.list.length > 0) {
        return data;
      }
    } catch (e) {
      lastErr = e;
    }
  }
  throw new Error(`All endpoints failed. Last error: ${lastErr?.message}`);
}

async function main() {
  if (!UPSTASH_URL || !UPSTASH_TOKEN) {
    console.error('❌ Missing UPSTASH_REDIS_REST_URL or UPSTASH_REDIS_REST_TOKEN');
    process.exit(1);
  }

  console.log(`[${iso()}] 🚀 Starting Bybit scan...`);

  // 1. Load previous snapshots from Redis
  const rawSnaps = await redisCmd('lrange', 'bybit:snapshots', '0', String(KEEP - 1));
  const hist = (rawSnaps || []).map(s => JSON.parse(s)).reverse();
  console.log(`[${iso()}] 📦 Loaded ${hist.length} previous snapshots from Redis`);

  // 2. Fetch current Bybit data with fallbacks
  const json = await fetchBybitData();
  const now = Date.now(), map = {};
  for (const x of json.result.list) {
    if (!x.symbol.endsWith('USDT')) continue;
    map[x.symbol] = {
      p:   +x.lastPrice,
      c24: +x.price24hPcnt * 100,
      to:  +x.turnover24h,
      oi:  +x.openInterestValue,
      fr:  +x.fundingRate * 100,
      ix:  +x.indexPrice
    };
  }
  console.log(`[${iso()}] 📊 Fetched ${Object.keys(map).length} coins from Bybit`);

  // 3. Add new snapshot
  const cur = { t: now, map };
  hist.push(cur);
  if (hist.length > KEEP) hist.shift();

  // 4. Find base snapshot
  let base = null;
  for (const s of hist) {
    if (now - s.t >= WINDOW_MIN * 60000) base = s;
  }
  if (!base && hist.length > 1) {
    const oldest = hist[0];
    if (now - oldest.t >= 60000) base = oldest;
  }
  console.log(`[${iso()}] ⏱  Base snapshot: ${base ? Math.round((now - base.t) / 60000) + ' min ago' : 'none yet (collecting baseline)'}`);

  // 5. Analyse signals
  const rows = {};
  for (const sym in map) {
    const c = map[sym];
    const row = {
      sym, c, flags: [], score: 0, oiChg: 0, ratio: 0,
      prem: c.ix > 0 ? (c.p / c.ix - 1) * 100 : 0
    };
    if (base && base.map[sym] && c.to >= MIN_TURNOVER) {
      const b = base.map[sym], dt = (now - base.t) / 60000;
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

  // 6. Load previously active signals
  const prevActiveRaw = await redisCmd('get', 'bybit:active_signals');
  const prevActive = prevActiveRaw ? JSON.parse(prevActiveRaw) : {};

  // 7. Detect new and cleared signal events
  const newActive = {};
  const events = [];

  for (const [sym, row] of Object.entries(rows)) {
    if (row.score >= 2) {
      newActive[sym] = {
        flags:     row.flags,
        score:     row.score,
        firstSeen: prevActive[sym]?.firstSeen || now
      };
      if (!prevActive[sym]) {
        events.push({
          time:      new Date(now).toISOString(),
          type:      'appeared',
          symbol:    sym.replace('USDT', ''),
          price:     row.c.p,
          change24h: row.c.c24,
          flags:     row.flags,
          score:     row.score
        });
        console.log(`[${iso()}] 🔔 SIGNAL appeared: ${sym} | ${row.flags.join(' · ')}`);
      }
    }
  }

  for (const sym of Object.keys(prevActive)) {
    if (!newActive[sym]) {
      const dur = Math.round((now - prevActive[sym].firstSeen) / 60000);
      events.push({
        time:        new Date(now).toISOString(),
        type:        'cleared',
        symbol:      sym.replace('USDT', ''),
        price:       rows[sym]?.c.p || 0,
        flags:       prevActive[sym].flags,
        score:       0,
        durationMin: dur
      });
      console.log(`[${iso()}] ✅ CLEARED: ${sym} (lasted ${dur} min)`);
    }
  }

  // 8. Save everything back to Redis
  const pipeline = [
    ['lpush', 'bybit:snapshots', JSON.stringify(cur)],
    ['ltrim', 'bybit:snapshots', '0', String(KEEP - 1)],
    ['set', 'bybit:active_signals', JSON.stringify(newActive)],
    ['expire', 'bybit:active_signals', '86400']
  ];

  for (const ev of events) {
    pipeline.push(['lpush', 'bybit:signals', JSON.stringify(ev)]);
    pipeline.push(['ltrim', 'bybit:signals', '0', String(MAX_SIGNALS - 1)]);
  }

  await redisPipeline(pipeline);

  // 9. Summary
  const active = Object.keys(newActive).length;
  console.log(`[${iso()}] ✅ Scan complete. ${Object.keys(rows).length} coins · ${active} active signal(s) · ${events.length} new event(s)`);
  if (active > 0) {
    console.log(`[${iso()}] 📌 Active: ${Object.keys(newActive).map(s => s.replace('USDT','')).join(', ')}`);
  }
}

main().catch(e => { console.error(`[${iso()}] ❌`, e); process.exit(1); });
