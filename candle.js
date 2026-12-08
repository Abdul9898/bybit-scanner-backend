// ============================================================
//  Bybit Candle Signal 24/7 + Paper Bot (SCANNER_MODE=candle)
// ============================================================

const http = require('http');

const HOSTS = ['https://api.bybit.com', 'https://api.bytick.com'];
const TFS = [
  { id: '1m',  iv: '1',   ms: 60e3,     ttl: 30e3 },
  { id: '5m',  iv: '5',   ms: 5 * 60e3, ttl: 90e3 },
  { id: '15m', iv: '15',  ms: 15 * 60e3,ttl: 180e3 },
  { id: '1h',  iv: '60',  ms: 3600e3,   ttl: 420e3 },
  { id: '4h',  iv: '240', ms: 4 * 3600e3, ttl: 900e3 },
  { id: '1d',  iv: 'D',   ms: 24 * 3600e3, ttl: 1800e3 }
];

const MIN_TURNOVER  = Number(process.env.MIN_TURNOVER || 1000000);
const NOTIONAL      = Number(process.env.NOTIONAL || 100);
const FEE_PCT       = Number(process.env.FEE_PCT || 0.055);
const MAX_OPEN      = Number(process.env.MAX_OPEN || 20);
const MAX_HOURS     = Number(process.env.MAX_HOURS || 24);
const SCAN_SECONDS  = Number(process.env.SCAN_SECONDS || 60);
const CHECK_SECONDS = Number(process.env.CHECK_SECONDS || 20);
const PROFILES_STR  = process.env.PROFILES || 'A:2:2,B:1:1,C:3:3';

const PROFILES = PROFILES_STR.split(',').map(s => {
  const [name, tp, sl] = s.trim().split(':');
  return { name, tp: Number(tp), sl: Number(sl) };
}).filter(p => p.name && p.tp > 0 && p.sl > 0);

const UPSTASH_URL   = process.env.UPSTASH_REDIS_REST_URL;
const UPSTASH_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;
const PORT          = process.env.PORT || 3000;
const SELF_URL      = process.env.RENDER_EXTERNAL_URL || '';

const KEY_PREV   = 'candle:prev';
const KEY_SINCE  = 'candle:since';
const KEY_TRADES = 'candle:trades';
const KEY_LOG    = 'candle:log';

const startTime = Date.now();
const sleep = ms => new Promise(r => setTimeout(r, ms));
const iso = () => new Date().toISOString();

// ---- Signal Logic (exact port from reference) ----
function swings(c, k) {
  var pts = [];
  for (var i = k; i < c.length - k; i++) {
    var hi = true, lo = true;
    for (var j = i - k; j <= i + k; j++) {
      if (j === i) continue;
      if (!(c[i].h > c[j].h)) hi = false;
      if (!(c[i].l < c[j].l)) lo = false;
    }
    if (hi) pts.push({ i: i, kind: 'h', p: c[i].h });
    if (lo) pts.push({ i: i, kind: 'l', p: c[i].l });
  }
  return pts;
}

function vote(c) {
  var p = swings(c, 2);
  var H = p.filter(x => x.kind === 'h').map(x => x.p);
  var L = p.filter(x => x.kind === 'l').map(x => x.p);
  if (H.length < 2 || L.length < 2) return 'N';
  var a = H.length, b = L.length;
  if (H[a - 1] > H[a - 2] && L[b - 1] > L[b - 2]) return 'LONG';
  if (H[a - 1] < H[a - 2] && L[b - 1] < L[b - 2]) return 'SHORT';
  return 'N';
}

function dropForming(candles, tfMs, nowMs) {
  if (!candles.length) return candles;
  const last = candles[candles.length - 1];
  if (nowMs < last.t + tfMs) return candles.slice(0, -1);
  return candles;
}

// ---- Paper Bot Verdict Logic (exact port from reference) ----
function verdict(t, candles1m, price) {
  var L = t.dir === 'LONG';
  for (var c of candles1m) {
    if (L ? c.l <= t.sl : c.h >= t.sl) return { st: 'SL', exit: t.sl };
    if (L ? c.h >= t.tp : c.l <= t.tp) return { st: 'TP', exit: t.tp };
  }
  if (price) {
    if (L ? price <= t.sl : price >= t.sl) return { st: 'SL', exit: t.sl };
    if (L ? price >= t.tp : price <= t.tp) return { st: 'TP', exit: t.tp };
  }
  return null;
}

function calcPnl(t, st, exitPrice) {
  let gross = 0;
  if (st === 'TP') gross = t.tpUsd;
  else if (st === 'SL') gross = -t.slUsd;
  else {
    const mult = t.dir === 'LONG' ? 1 : -1;
    gross = t.notional * (exitPrice - t.entry) / t.entry * mult;
  }
  const fee = t.fee;
  return Number((gross - fee).toFixed(4));
}

// ---- State ----
let prev = {};          // symbol -> "LONG" | "SHORT"
let since = {};         // symbol -> { dir, at, price }
let trades = [];        // array of trade objects
let sigLog = [];        // array of signal log entries (max 1000)
let prevLoaded = false; // whether candle:prev existed in Redis

const cache = {};       // `${sym}|${tf.id}` -> { at, candles }
const liveCoins = {};   // sym -> { s, price, chg24, t24, votes, dir, count, since }
let syms = [];
let tickMap = {};
let scanStats = { lastScanTime: null, durationMs: 0, coinsScanned: 0, coinsFailed: 0, ready: false };
let ratePauseUntil = 0;
let scanBusy = false;
let checkBusy = false;

// ---- Redis Helpers ----
async function redisGet(key) {
  if (!UPSTASH_URL || !UPSTASH_TOKEN) return null;
  try {
    const r = await fetch(`${UPSTASH_URL}/get/${encodeURIComponent(key)}`, {
      headers: { Authorization: `Bearer ${UPSTASH_TOKEN}` }
    });
    const j = await r.json();
    return j.result ? JSON.parse(j.result) : null;
  } catch (e) {
    console.error(`[${iso()}] [Redis GET ${key}] ${e.message}`);
    return null;
  }
}

async function redisSet(key, val) {
  if (!UPSTASH_URL || !UPSTASH_TOKEN) return;
  try {
    await fetch(`${UPSTASH_URL}/pipeline`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${UPSTASH_TOKEN}`, 'Content-Type': 'application/json' },
      body: JSON.stringify([['set', key, JSON.stringify(val)]])
    });
  } catch (e) {
    console.error(`[${iso()}] [Redis SET ${key}] ${e.message}`);
  }
}

async function loadState() {
  const [p, s, t, l] = await Promise.all([
    redisGet(KEY_PREV),
    redisGet(KEY_SINCE),
    redisGet(KEY_TRADES),
    redisGet(KEY_LOG)
  ]);
  if (p && typeof p === 'object') { prev = p; prevLoaded = true; }
  if (s && typeof s === 'object') since = s;
  if (Array.isArray(t)) trades = t;
  if (Array.isArray(l)) sigLog = l;
  console.log(`[${iso()}] 📦 Loaded from Redis: prev=${Object.keys(prev).length} (existed=${prevLoaded}), trades=${trades.length}, log=${sigLog.length}`);
}

function capClosedTrades() {
  const open = trades.filter(t => t.st === 'open');
  const closed = trades.filter(t => t.st !== 'open').slice(0, 5000);
  trades = [...open, ...closed];
}

// ---- Bybit Fetcher with Rate-Limit & Host Fallback ----
async function bybitGet(path) {
  let hostIdx = 0;
  for (let attempt = 0; attempt < 3; attempt++) {
    const now = Date.now();
    if (now < ratePauseUntil) await sleep(ratePauseUntil - now);
    const url = `${HOSTS[hostIdx]}${path}`;
    try {
      const r = await fetch(url);
      if (r.status === 403 || r.status === 429) {
        console.warn(`[${iso()}] ⚠️ HTTP ${r.status} on ${url}, pausing 4s`);
        ratePauseUntil = Date.now() + 4000;
        await sleep(4000);
        continue;
      }
      const j = await r.json();
      if (j.retCode === 10006) {
        console.warn(`[${iso()}] ⚠️ Bybit 10006 rate limit, pausing 4s`);
        ratePauseUntil = Date.now() + 4000;
        await sleep(4000);
        continue;
      }
      if (j.retCode === 0) return j;
      throw new Error(`retCode ${j.retCode}`);
    } catch (e) {
      if (hostIdx === 0) { hostIdx = 1; continue; }
      if (attempt === 2) throw e;
      await sleep(500);
    }
  }
  throw new Error('Bybit fetch failed');
}

async function fetchTickers() {
  const j = await bybitGet('/v5/market/tickers?category=linear');
  const nextTick = {};
  const nextSyms = [];
  for (const x of (j.result?.list || [])) {
    if (!x.symbol.endsWith('USDT')) continue;
    const t24 = +x.turnover24h || 0;
    const price = +x.lastPrice || 0;
    const chg24 = (+x.price24hPcnt || 0) * 100;
    nextTick[x.symbol] = { price, t24, chg24 };
    if (t24 >= MIN_TURNOVER) nextSyms.push(x.symbol);
  }
  tickMap = nextTick;
  syms = nextSyms;
}

async function getCandles(sym, tf) {
  const k = `${sym}|${tf.id}`;
  const now = Date.now();
  const c = cache[k];
  if (c && now - c.at < tf.ttl) return c.candles;
  const j = await bybitGet(`/v5/market/kline?category=linear&symbol=${sym}&interval=${tf.iv}&limit=120`);
  const raw = (j.result?.list || []).map(r => ({
    t: Number(r[0]), o: Number(r[1]), h: Number(r[2]), l: Number(r[3]), c: Number(r[4])
  })).sort((a, b) => a.t - b.t);
  const closed = dropForming(raw, tf.ms, now);
  cache[k] = { at: now, candles: closed };
  return closed;
}

// ---- Scan Loop ----
async function runScan() {
  if (scanBusy) return;
  scanBusy = true;
  const t0 = Date.now();
  let failed = 0;
  let prevChanged = false, sinceChanged = false, tradesChanged = false, logChanged = false;

  try {
    await fetchTickers();
    const list = syms.slice();
    let idx = 0;

    async function worker() {
      while (idx < list.length) {
        const sym = list[idx++];
        try {
          const votes = {};
          let longC = 0, shortC = 0;
          for (const tf of TFS) {
            const candles = await getCandles(sym, tf);
            const v = vote(candles);
            votes[tf.id] = v;
            if (v === 'LONG') longC++;
            else if (v === 'SHORT') shortC++;
          }
          const dir = longC === 6 ? 'LONG' : shortC === 6 ? 'SHORT' : null;
          const count = Math.max(longC, shortC);
          const tk = tickMap[sym] || { price: 0, t24: 0, chg24: 0 };

          if (dir) {
            if (!since[sym] || since[sym].dir !== dir) {
              since[sym] = { dir, at: Date.now(), price: tk.price };
              sinceChanged = true;
            }
          } else if (since[sym]) {
            delete since[sym];
            sinceChanged = true;
          }

          liveCoins[sym] = {
            s: sym, price: tk.price, chg24: tk.chg24, t24: tk.t24,
            votes, dir: longC >= shortC ? 'LONG' : 'SHORT', fullDir: dir, count,
            since: since[sym] || null
          };

          // NEW detection
          if (dir) {
            if (prev[sym] !== dir) {
              if (!prevLoaded) {
                // First ever run: seed without opening trades
                prev[sym] = dir;
                prevChanged = true;
              } else {
                prev[sym] = dir;
                prevChanged = true;
                sigLog.unshift({ type: 'APPEARED', s: sym, dir, price: tk.price, time: Date.now(), votes });
                if (sigLog.length > 1000) sigLog.length = 1000;
                logChanged = true;

                // Fetch fresh entry price
                let entry = tk.price;
                try {
                  const tr = await bybitGet(`/v5/market/tickers?category=linear&symbol=${sym}`);
                  const lp = +(tr.result?.list?.[0]?.lastPrice || 0);
                  if (lp > 0) entry = lp;
                } catch {}

                for (const p of PROFILES) {
                  const openForProf = trades.filter(t => t.profile === p.name && t.st === 'open');
                  if (openForProf.length >= MAX_OPEN) continue;
                  if (openForProf.some(t => t.s === sym)) continue;
                  const L = dir === 'LONG';
                  const tp = L ? entry * (1 + p.tp / NOTIONAL) : entry * (1 - p.tp / NOTIONAL);
                  const sl = L ? entry * (1 - p.sl / NOTIONAL) : entry * (1 + p.sl / NOTIONAL);
                  const fee = Number((NOTIONAL * (FEE_PCT / 100) * 2).toFixed(4));
                  trades.unshift({
                    id: `${sym}|${p.name}|${Date.now()}`,
                    profile: p.name, s: sym, dir, entry, at: Date.now(),
                    tp, sl, notional: NOTIONAL, tpUsd: p.tp, slUsd: p.sl,
                    feeRate: FEE_PCT, fee, st: 'open', exit: null, closedAt: null, pnl: null, last: entry
                  });
                  tradesChanged = true;
                  console.log(`[${iso()}] 🔔 [${p.name}] NEW 6/6 ${sym} ${dir} @ ${entry}`);
                }
              }
            }
          } else if (prev[sym]) {
            sigLog.unshift({ type: 'CLEARED', s: sym, dir: prev[sym], price: tk.price, time: Date.now(), votes });
            if (sigLog.length > 1000) sigLog.length = 1000;
            logChanged = true;
            delete prev[sym];
            prevChanged = true;
          }
        } catch (e) {
          failed++;
        }
      }
    }

    await Promise.all(Array.from({ length: 10 }, () => worker()));
    prevLoaded = true;
    scanStats = {
      lastScanTime: new Date().toISOString(),
      durationMs: Date.now() - t0,
      coinsScanned: list.length,
      coinsFailed: failed,
      ready: true
    };
    console.log(`[${iso()}] ✅ Candle scan done in ${scanStats.durationMs}ms · ${list.length} coins (${failed} failed)`);

    if (prevChanged) await redisSet(KEY_PREV, prev);
    if (sinceChanged) await redisSet(KEY_SINCE, since);
    if (tradesChanged) { capClosedTrades(); await redisSet(KEY_TRADES, trades); }
    if (logChanged) await redisSet(KEY_LOG, sigLog);
  } catch (e) {
    console.error(`[${iso()}] ❌ Scan error: ${e.message}`);
  } finally {
    scanBusy = false;
  }
}

// ---- Exit Checking Loop ----
async function checkExits() {
  const open = trades.filter(t => t.st === 'open');
  if (!open.length || checkBusy) return;
  checkBusy = true;
  let changed = false;
  try {
    await fetchTickers();
    const now = Date.now();
    for (const t of open) {
      const tk = tickMap[t.s];
      const price = tk ? tk.price : t.last;
      if (price) t.last = price;

      let candles1m = [];
      try {
        const start = Math.floor(t.at / 60000) * 60000 + 60000;
        const j = await bybitGet(`/v5/market/kline?category=linear&symbol=${t.s}&interval=1&start=${start}&limit=1000`);
        candles1m = (j.result?.list || []).map(r => ({
          t: Number(r[0]), h: Number(r[2]), l: Number(r[3])
        })).sort((a, b) => a.t - b.t);
      } catch {}

      const v = verdict(t, candles1m, price);
      if (v) {
        t.st = v.st;
        t.exit = v.exit;
        t.closedAt = now;
        t.pnl = calcPnl(t, v.st, v.exit);
        changed = true;
        console.log(`[${iso()}] 💰 [${t.profile}] ${t.s} ${t.st} @ ${t.exit} | PnL: ${t.pnl}`);
      } else if (now - t.at > MAX_HOURS * 3600e3 && price) {
        t.st = 'TIMEOUT';
        t.exit = price;
        t.closedAt = now;
        t.pnl = calcPnl(t, 'TIMEOUT', price);
        changed = true;
        console.log(`[${iso()}] ⏱️ [${t.profile}] ${t.s} TIMEOUT @ ${t.exit} | PnL: ${t.pnl}`);
      }
    }
    if (changed) {
      capClosedTrades();
      await redisSet(KEY_TRADES, trades);
    }
  } catch (e) {
    console.error(`[${iso()}] ❌ Exit check error: ${e.message}`);
  } finally {
    checkBusy = false;
  }
}

// ---- Stats Helper ----
function computeStats() {
  const out = {};
  for (const p of PROFILES) {
    const pt = trades.filter(t => t.profile === p.name);
    const closed = pt.filter(t => t.st !== 'open');
    const tp = closed.filter(t => t.st === 'TP').length;
    const sl = closed.filter(t => t.st === 'SL').length;
    const to = closed.filter(t => t.st === 'TIMEOUT').length;
    const decided = tp + sl;
    const netPnl = closed.reduce((s, t) => s + (t.pnl || 0), 0);
    const feeUsd = Number((NOTIONAL * (FEE_PCT / 100) * 2).toFixed(4));
    const beWr = ((p.sl + feeUsd) / (p.tp + p.sl)) * 100;

    const split = dir => {
      const dt = closed.filter(t => t.dir === dir);
      const dtp = dt.filter(t => t.st === 'TP').length;
      const dsl = dt.filter(t => t.st === 'SL').length;
      return {
        total: dt.length, tp: dtp, sl: dsl,
        winRate: (dtp + dsl) ? (dtp / (dtp + dsl)) * 100 : null,
        netPnl: dt.reduce((s, t) => s + (t.pnl || 0), 0)
      };
    };

    out[p.name] = {
      profile: p,
      open: pt.filter(t => t.st === 'open').length,
      tp, sl, timeout: to, decided,
      winRate: decided ? (tp / decided) * 100 : null,
      breakEvenWinRate: beWr,
      netPnl: Number(netPnl.toFixed(4)),
      avgPnl: closed.length ? Number((netPnl / closed.length).toFixed(4)) : 0,
      tooFewTrades: decided < 100,
      long: split('LONG'),
      short: split('SHORT')
    };
  }
  return out;
}

// ---- HTTP Server ----
const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }
  const url = new URL(req.url, `http://localhost:${PORT}`);

  if (url.pathname === '/health') {
    const mem = process.memoryUsage();
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok', mode: 'candle', ...scanStats,
      openTrades: trades.filter(t => t.st === 'open').length,
      totalTrades: trades.length,
      uptimeSec: Math.floor((Date.now() - startTime) / 1000),
      memoryMb: (mem.rss / 1024 / 1024).toFixed(1)
    }));
    return;
  }

  if (url.pathname === '/api/candle/live') {
    const minCount = Number(url.searchParams.get('min') || 6);
    const list = Object.values(liveCoins).filter(c => c.count >= minCount)
      .sort((a, b) => b.count - a.count || b.t24 - a.t24);
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ count: list.length, data: list }));
    return;
  }

  if (url.pathname === '/api/candle/trades') {
    const prof = url.searchParams.get('profile') || 'A';
    const st = url.searchParams.get('status') || '';
    let list = trades.filter(t => t.profile === prof);
    if (st === 'open') list = list.filter(t => t.st === 'open');
    else if (st === 'closed') list = list.filter(t => t.st !== 'open');
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ total: list.length, data: list.slice(0, 200) }));
    return;
  }

  if (url.pathname === '/api/candle/stats') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(computeStats()));
    return;
  }

  if (url.pathname === '/api/candle/export.csv') {
    const header = 'profile,symbol,dir,entry,opened_utc,status,exit,closed_utc,notional,fee,pnl_usd';
    const lines = trades.map(t => [
      t.profile, t.s, t.dir, t.entry, new Date(t.at).toISOString(), t.st,
      t.exit ?? '', t.closedAt ? new Date(t.closedAt).toISOString() : '',
      t.notional, t.fee, t.pnl ?? ''
    ].join(','));
    res.writeHead(200, {
      'Content-Type': 'text/csv; charset=utf-8',
      'Content-Disposition': 'attachment; filename="candle_trades.csv"'
    });
    res.end([header, ...lines].join('\n'));
    return;
  }

  if (url.pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(`<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Bybit Candle Signal 24/7</title>
<style>
  *{box-sizing:border-box;margin:0;padding:0}
  body{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;background:#0b0e14;color:#e6edf3;padding:16px;line-height:1.45}
  .header{display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px;background:#151b26;border:1px solid #283042;border-radius:12px;padding:14px 18px;margin-bottom:14px}
  h1{font-size:1.2rem;color:#58a6ff}.meta{font-size:0.78rem;color:#8b949e}
  .tabs{display:flex;gap:8px;margin-bottom:14px;flex-wrap:wrap;align-items:center}
  .tab{background:#151b26;color:#8b949e;border:1px solid #283042;padding:7px 14px;border-radius:8px;cursor:pointer;font-weight:600;font-size:0.85rem}
  .tab.active{background:#1f6feb;color:#fff;border-color:#1f6feb}
  select{background:#151b26;color:#e6edf3;border:1px solid #283042;padding:6px 10px;border-radius:6px;font-size:0.85rem}
  .grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(260px,1fr));gap:10px}
  .card{background:#151b26;border:1px solid #283042;border-radius:10px;padding:12px 14px}
  .top{display:flex;justify-content:space-between;align-items:center;margin-bottom:6px}
  .sym{font-weight:700;font-size:1rem;color:#f0f6fc}
  .tfs{display:grid;grid-template-columns:repeat(6,1fr);gap:4px;margin:8px 0}
  .tf{text-align:center;font-size:0.7rem;padding:3px 2px;border-radius:4px;background:#202836}
  .tf.L{background:#1b4721;color:#3fb950}.tf.S{background:#4c1d24;color:#f85149}
  .up{color:#3fb950}.dn{color:#f85149}
  .table-wrap{background:#151b26;border:1px solid #283042;border-radius:10px;overflow-x:auto;margin-bottom:14px}
  table{width:100%;border-collapse:collapse;font-size:0.82rem;text-align:left}
  th{background:#1c2433;padding:9px 12px;color:#8b949e;border-bottom:1px solid #283042}
  td{padding:8px 12px;border-bottom:1px solid #1c2433}
</style></head><body>
  <div class="header">
    <div><h1>🕯️ Bybit Candle Signal 24/7</h1><div class="meta" id="st">Loading...</div></div>
    <a href="/api/candle/export.csv" style="color:#58a6ff;font-size:0.85rem;text-decoration:none;">Export CSV</a>
  </div>
  <div class="tabs">
    <button class="tab active" id="t-live" onclick="setTab('live')">Live</button>
    <button class="tab" id="t-test" onclick="setTab('test')">Forward test</button>
    <select id="minc" onchange="refresh()" style="margin-left:auto;"><option value="6" selected>6/6 only</option><option value="5">5+</option><option value="4">4+</option></select>
    <select id="prof" onchange="refresh()" style="display:none;">${PROFILES.map(p => `<option value="${p.name}">Profile ${p.name} (+/-$${p.tp})</option>`).join('')}</select>
  </div>
  <div id="view-live" class="grid"></div>
  <div id="view-test" style="display:none;"><div class="table-wrap" id="stats-box"></div><div class="table-wrap" id="trades-box"></div></div>
  <div class="meta" style="margin-top:12px;">Note: Fills are assumed at TP/SL levels (real stops can slip). Entry is live price when scan notices flip. Judge only after 100+ decided trades per profile.</div>
  <script>
    let tab='live';
    function setTab(t){tab=t;document.getElementById('t-live').classList.toggle('active',t==='live');document.getElementById('t-test').classList.toggle('active',t==='test');document.getElementById('view-live').style.display=t==='live'?'grid':'none';document.getElementById('view-test').style.display=t==='test'?'block':'none';document.getElementById('minc').style.display=t==='live'?'inline-block':'none';document.getElementById('prof').style.display=t==='test'?'inline-block':'none';refresh();}
    async function refresh(){
      try{
        const h=await(await fetch('/health')).json();
        document.getElementById('st').textContent=(h.ready?'Ready':'Scanning...')+' · '+h.coinsTracked+' coins ('+h.coinsFailed+' failed) · '+h.durationMs+'ms · '+h.openTrades+' open · '+h.memoryMb+' MB';
        if(tab==='live'){
          const a=await(await fetch('/api/candle/live?min='+document.getElementById('minc').value)).json();
          document.getElementById('view-live').innerHTML=a.data.length?a.data.map(x=>\`<div class="card"><div class="top"><span class="sym">\${x.s.replace('USDT','')}</span><span class="\${x.dir==='LONG'?'up':'dn'}" style="font-weight:700;">\${x.dir} \${x.count}/6</span></div><div class="tfs">\${['1m','5m','15m','1h','4h','1d'].map(tf=>\`<div class="tf \${x.votes[tf]==='LONG'?'L':x.votes[tf]==='SHORT'?'S':''}">\${tf}</div>\`).join('')}</div><div class="meta">Price: \${x.price} · 24h: \${x.chg24.toFixed(1)}% · Vol: $\${(x.t24/1e6).toFixed(1)}M \${x.since?'· since '+new Date(x.since.at).toLocaleTimeString():''}</div></div>\`).join(''):'<div class="card">No matching signals right now.</div>';
        }else{
          const prof=document.getElementById('prof').value;
          const[stAll,tr]=await Promise.all([fetch('/api/candle/stats').then(r=>r.json()),fetch('/api/candle/trades?profile='+prof).then(r=>r.json())]);
          const st=stAll[prof]||{};
          document.getElementById('stats-box').innerHTML=\`<table><tr><th>Profile \${prof}</th><th>Open</th><th>TP</th><th>SL</th><th>Timeout</th><th>Win %</th><th>Break-even %</th><th>Net PnL</th></tr><tr><td>All</td><td>\${st.open||0}</td><td class="up">\${st.tp||0}</td><td class="dn">\${st.sl||0}</td><td>\${st.timeout||0}</td><td>\${st.winRate!==null?st.winRate.toFixed(1)+'%':'-'}</td><td>\${st.breakEvenWinRate?st.breakEvenWinRate.toFixed(1)+'%':'-'}</td><td class="\${(st.netPnl||0)>=0?'up':'dn'}">$\${(st.netPnl||0).toFixed(2)}</td></tr></table>\${st.tooFewTrades?'<div class="meta" style="padding:6px 12px;color:#d29922;">⚠️ Too few trades to judge (need 100+ decided trades)</div>':''}\`;
          document.getElementById('trades-box').innerHTML=\`<table><tr><th>Time</th><th>Sym</th><th>Dir</th><th>Entry</th><th>Status</th><th>Exit / Last</th><th>PnL</th></tr>\${tr.data.map(t=>{const livePnl=t.st==='open'?(t.notional*(t.last-t.entry)/t.entry*(t.dir==='LONG'?1:-1)-t.fee):t.pnl;return \`<tr><td class="meta">\${new Date(t.at).toLocaleTimeString()}</td><td class="sym">\${t.s.replace('USDT','')}</td><td class="\${t.dir==='LONG'?'up':'dn'}">\${t.dir}</td><td>\${t.entry}</td><td>\${t.st}</td><td>\${t.st==='open'?t.last:t.exit}</td><td class="\${livePnl>=0?'up':'dn'}">$\${Number(livePnl).toFixed(2)}</td></tr>\`;}).join('')}</table>\`;
        }
      }catch(e){console.error(e);}
    }
    setInterval(refresh,5000);refresh();
  </script></body></html>`);
    return;
  }
  res.writeHead(404); res.end();
});

// Export pure functions for unit tests when required without running server
if (require.main === module || (require.main && require.main.filename.endsWith('index.js'))) {
  server.listen(PORT, async () => {
    console.log(`[${iso()}] 🕯️ Bybit Candle Signal 24/7 started on port ${PORT}`);
    await loadState();
    await runScan();
    setInterval(runScan, SCAN_SECONDS * 1000);
    setInterval(checkExits, CHECK_SECONDS * 1000);
    if (SELF_URL) setInterval(async () => { try { await fetch(`${SELF_URL}/health`); } catch {} }, 10 * 60000);
  });
} else {
  module.exports = { swings, vote, dropForming, verdict, calcPnl };
}
