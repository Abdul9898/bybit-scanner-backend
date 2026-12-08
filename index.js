// ============================================================
//  Bybit 12h Hollow Flip + 24/7 Forward-Test Log
//  Set SCANNER_MODE=ignition to run Ignition Detector
// ============================================================

if (process.env.SCANNER_MODE === 'ignition') {
  require('./ignition.js');
} else if (process.env.SCANNER_MODE !== 'hollow') {
  require('./candle.js');
} else {
  const http = require('http');

  const TICKERS_API  = 'https://api.bybit.com/v5/market/tickers?category=linear';
  const KLINE_API    = 'https://api.bybit.com/v5/market/kline';
  const BAR          = 15 * 60e3;
  const TWELVE_H     = 12 * 3600e3;
  const DAY          = 24 * 3600e3;
  const MIN_TURNOVER = 1e6;
  const CONC         = 15;

  const UPSTASH_URL   = process.env.UPSTASH_REDIS_REST_URL;
  const UPSTASH_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;
  const PORT          = process.env.PORT || 3000;
  const SELF_URL      = process.env.RENDER_EXTERNAL_URL || '';
  const REDIS_KEY     = 'hollow:rows';
  const REDIS_LIMIT   = 10000;

  const STOCK_SYMS = new Set(['TSLA','MSTU','MU','TQQQ','AMDSTOCK','NVDL','NVD','NVDA','AAPL','MSFT','AMZN','GOOGL','META','COIN','MSTR','ORCL','PLTR','SPY','QQQ','HOOD','IREN','BABA','PANW','AAOI','SNDK','SPCX','EWY','CONL','CRCL','INTC','AMD']);
  function getAssetType(sym) {
    const base = sym.replace('USDT', '');
    return (STOCK_SYMS.has(base) || base.endsWith('STOCK')) ? 'STOCK' : 'CRYPTO';
  }

  const startTime = Date.now();
  let syms = [];
  const tick = {};          // sym -> { last, bid, ask, t24, chg24 }
  const periodOpens = {};   // sym -> { periodStart, open }
  const lastState = {};     // sym -> { periodStart, color }
  const activeFlips = {};   // sym -> { sym, assetType, color, open, close, pct, flipTime, logged }
  const logMap = new Map(); // key -> row
  const dirtyRows = new Set();
  const lastMfeWrite = {};

  let firstDone = false;
  let lastTickTime = null;
  let lastKlineTime = null;
  let lastKlineMs = Date.now();
  let klineBusy = false;

  let redisCmdDay = Math.floor(Date.now() / DAY);
  let redisCmdCount = 0;
  let redisWarned70 = false;

  const iso = () => new Date().toISOString();
  const sleep = ms => new Promise(r => setTimeout(r, ms));
  const get12hPeriodStart = ms => Math.floor(ms / TWELVE_H) * TWELVE_H;

  function trackRedisCmds(n) {
    const today = Math.floor(Date.now() / DAY);
    if (today !== redisCmdDay) { redisCmdDay = today; redisCmdCount = 0; redisWarned70 = false; }
    redisCmdCount += n;
    if (!redisWarned70 && redisCmdCount >= REDIS_LIMIT * 0.7) {
      redisWarned70 = true;
      console.warn(`[${iso()}] ⚠️ WARNING: Daily Redis command count (${redisCmdCount}) passed 70% of ${REDIS_LIMIT}/day!`);
    }
  }

  async function redisPipeline(commands) {
    if (!UPSTASH_URL || !UPSTASH_TOKEN || !commands.length) return null;
    trackRedisCmds(commands.length);
    try {
      const res = await fetch(`${UPSTASH_URL}/pipeline`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${UPSTASH_TOKEN}`, 'Content-Type': 'application/json' },
        body: JSON.stringify(commands)
      });
      return await res.json();
    } catch (e) {
      console.error(`[${iso()}] [Redis] ${e.message}`);
      return null;
    }
  }

  async function loadFromRedis() {
    if (!UPSTASH_URL || !UPSTASH_TOKEN) return;
    trackRedisCmds(1);
    try {
      const res = await fetch(`${UPSTASH_URL}/hgetall/${REDIS_KEY}`, {
        headers: { Authorization: `Bearer ${UPSTASH_TOKEN}` }
      });
      const json = await res.json();
      const arr = json.result || [];
      const now = Date.now();
      let loaded = 0, missedUpdated = 0;
      for (let i = 0; i < arr.length; i += 2) {
        const key = arr[i];
        try {
          const row = JSON.parse(arr[i + 1]);
          if (!row.done) {
            let changed = false;
            for (const k in row.tg) {
              if (row.cp[k] === null && now - row.tg[k] > 120000) { row.cp[k] = 'x'; changed = true; }
            }
            if (Object.values(row.cp).every(v => v !== null)) { row.done = true; changed = true; }
            if (changed) { dirtyRows.add(key); missedUpdated++; }
          }
          logMap.set(key, row);
          loaded++;
        } catch {}
      }
      console.log(`[${iso()}] 📦 Loaded ${loaded} hollow-flip rows from Redis (${missedUpdated} updated with downtime 'missed')`);
      await flushDirty();
    } catch (e) {
      console.error(`[${iso()}] [Redis load] ${e.message}`);
    }
  }

  async function flushDirty() {
    if (!dirtyRows.size) return;
    const cmds = [], flushed = [];
    for (const key of dirtyRows) {
      const row = logMap.get(key);
      if (row) { cmds.push(['hset', REDIS_KEY, key, JSON.stringify(row)]); flushed.push(key); }
    }
    flushed.forEach(k => dirtyRows.delete(k));
    if (cmds.length) await redisPipeline(cmds);
  }

  async function fetchTickers() {
    try {
      const r = await fetch(TICKERS_API);
      if (r.status === 429 || r.status === 403) return false;
      const j = await r.json();
      if (j.retCode !== 0 || !j.result?.list) return false;
      const nextSyms = [];
      for (const x of j.result.list) {
        if (!x.symbol.endsWith('USDT') || x.symbol.includes('-')) continue;
        const t24 = +x.turnover24h || 0;
        if (t24 < MIN_TURNOVER) continue;
        const last = +x.lastPrice || 0;
        tick[x.symbol] = { last, bid: +x.bid1Price || last, ask: +x.ask1Price || last, t24, chg24: (+x.price24hPcnt || 0) * 100 };
        nextSyms.push(x.symbol);
      }
      syms = nextSyms;
      lastTickTime = new Date().toISOString();
      return true;
    } catch { return false; }
  }

  async function fetch12hOpen(sym, periodStart) {
    const url = `${KLINE_API}?category=linear&symbol=${sym}&interval=60&limit=24`;
    try {
      const r = await fetch(url);
      if (!r.ok) return;
      const j = await r.json();
      if (j.retCode !== 0 || !j.result?.list?.length) return;
      const sorted = j.result.list.slice().sort((a, b) => Number(a[0]) - Number(b[0]));
      const inPeriod = sorted.filter(c => Number(c[0]) >= periodStart);
      if (inPeriod.length) {
        periodOpens[sym] = { periodStart, open: Number(inPeriod[0][1]) };
      }
    } catch {}
  }

  async function refreshOpens() {
    if (klineBusy || !syms.length) return;
    klineBusy = true;
    try {
      const periodStart = get12hPeriodStart(Date.now());
      const need = syms.filter(s => !periodOpens[s] || periodOpens[s].periodStart !== periodStart);
      for (let i = 0; i < need.length; i += CONC) {
        await Promise.all(need.slice(i, i + CONC).map(s => fetch12hOpen(s, periodStart)));
        if (i + CONC < need.length) await sleep(60);
      }
      lastKlineMs = Date.now();
      lastKlineTime = new Date(lastKlineMs).toISOString();
    } finally {
      klineBusy = false;
    }
  }

  function detectFlips(markOnly) {
    const now = Date.now();
    const periodStart = get12hPeriodStart(now);

    for (const sym of Object.keys(activeFlips)) {
      if (activeFlips[sym].periodStart !== periodStart) delete activeFlips[sym];
    }

    for (const sym of syms) {
      const po = periodOpens[sym];
      const t = tick[sym];
      if (!po || po.periodStart !== periodStart || !po.open || !t || !t.last) continue;

      const open = po.open;
      const close = t.last;
      const color = close >= open ? 'GREEN' : 'RED';
      const pct = ((close - open) / open) * 100;
      const prev = lastState[sym];

      if (!prev || prev.periodStart !== periodStart) {
        lastState[sym] = { periodStart, color };
        continue;
      }

      if (activeFlips[sym]) {
        activeFlips[sym].close = close;
        activeFlips[sym].pct = pct;
      }

      if (prev.color !== color) {
        lastState[sym] = { periodStart, color };
        if (markOnly) continue;

        const dir = color === 'GREEN' ? 1 : -1;
        const entry = dir === 1 ? t.ask : t.bid;
        const key = `${sym}|${periodStart}|${color}|${now}`;

        activeFlips[sym] = {
          sym, assetType: getAssetType(sym), color, open, close, pct,
          periodStart, flipTime: now, logged: true, t24: t.t24
        };

        const row = {
          key, sym, profile: 'HOLLOW_12H',
          t0: now, side: dir === 1 ? 'LONG' : 'SHORT', dir,
          color, open12h: open, entry, lastPrice: t.last, bid1Price: t.bid, ask1Price: t.ask,
          chg0: pct, rv0: 1, t24: t.t24,
          mfe: 0, mfeAt: now, mae: 0, maeAt: now,
          last: dir === 1 ? t.bid : t.ask,
          candleDelaySec: Math.max(0, (now - periodStart) / 1000),
          refreshDelaySec: Math.max(0, (now - lastKlineMs) / 1000),
          tg: {
            m1: now + 60e3, m5: now + 5 * 60e3, candle: Math.floor(now / BAR) * BAR + BAR,
            m15: now + 15 * 60e3, m30: now + 30 * 60e3, h1: now + 3600e3, h4: now + 4 * 3600e3,
            day: Math.floor(now / DAY) * DAY + DAY
          },
          cp: { m1: null, m5: null, candle: null, m15: null, m30: null, h1: null, h4: null, day: null },
          touches: { p1: null, p2: null, p3: null, p5: null, m1: null, m2: null, m3: null },
          done: false
        };
        logMap.set(key, row);
        dirtyRows.add(key);
        console.log(`[${iso()}] 🔔 HOLLOW FLIP ${sym} → ${color} (${row.side}) @ ${entry} (${pct >= 0 ? '+' : ''}${pct.toFixed(2)}%)`);
      }
    }
  }

  function updateLog() {
    const now = Date.now();
    for (const [key, e] of logMap.entries()) {
      if (e.done) continue;
      const t = tick[e.sym];
      let cpChanged = false, mfeMaeChanged = false;
      if (t) {
        const px = e.dir === 1 ? t.bid : t.ask;
        const r = e.dir * (px / e.entry - 1) * 100;
        e.last = px;
        if (r > e.mfe) { e.mfe = r; e.mfeAt = now; mfeMaeChanged = true; }
        if (r < e.mae) { e.mae = r; e.maeAt = now; mfeMaeChanged = true; }
        if (!e.touches) e.touches = { p1: null, p2: null, p3: null, p5: null, m1: null, m2: null, m3: null };
        for (const [lk, lv] of [['p1',1],['p2',2],['p3',3],['p5',5],['m1',-1],['m2',-2],['m3',-3]]) {
          if (e.touches[lk] === null && (lv > 0 ? r >= lv : r <= lv)) { e.touches[lk] = now; cpChanged = true; }
        }
        for (const k in e.tg) {
          if (e.cp[k] === null && now >= e.tg[k]) { e.cp[k] = (now - e.tg[k] <= 120000) ? r : 'x'; cpChanged = true; }
        }
      }
      for (const k in e.tg) {
        if (e.cp[k] === null && now - e.tg[k] > 120000) { e.cp[k] = 'x'; cpChanged = true; }
      }
      if (Object.values(e.cp).every(v => v !== null)) { e.done = true; cpChanged = true; }
      if (cpChanged) { dirtyRows.add(key); lastMfeWrite[key] = now; }
      else if (mfeMaeChanged && (!lastMfeWrite[key] || now - lastMfeWrite[key] >= 60000)) {
        dirtyRows.add(key); lastMfeWrite[key] = now;
      }
    }
  }

  async function run5sLoop() {
    const ok = await fetchTickers();
    if (!ok || !firstDone) return;
    await refreshOpens();
    detectFlips(false);
    updateLog();
    await flushDirty();
  }

  function median(a) {
    if (!a.length) return 0;
    const v = [...a].sort((x, y) => x - y), h = v.length >> 1;
    return v.length % 2 ? v[h] : (v[h - 1] + v[h]) / 2;
  }

  const CPS = [['m1','+1m'],['m5','+5m'],['candle','Candle close'],['m15','+15m'],['m30','+30m'],['h1','+1h'],['h4','+4h'],['day','Day close']];
  const WIN_MAP = { '1m': { ms: 60e3, cp: 'm1' }, '5m': { ms: 5*60e3, cp: 'm5' }, '15m': { ms: 15*60e3, cp: 'm15' }, '30m': { ms: 30*60e3, cp: 'm30' }, '1h': { ms: 3600e3, cp: 'h1' } };
  const TP_SL_PAIRS = [['p1','m1','+1% / -1%'],['p2','m1','+2% / -1%'],['p2','m2','+2% / -2%'],['p3','m1','+3% / -1%'],['p3','m2','+3% / -2%'],['p5','m2','+5% / -2%'],['p5','m3','+5% / -3%']];

  function evalPair(rows, tpKey, slKey, winKey, cost) {
    const w = WIN_MAP[winKey] || WIN_MAP['15m'];
    const tpLvl = Number(tpKey.slice(1)), slLvl = -Number(slKey.slice(1)), now = Date.now();
    let tpFirst = 0, slFirst = 0, neither = 0, wins = 0;
    const netRets = [], tradeDetails = [];
    for (const r of rows) {
      if (!r.touches) continue;
      const t = r.touches;
      const tpT = t[tpKey] && t[tpKey] <= r.t0 + w.ms ? t[tpKey] : null;
      const slT = t[slKey] && t[slKey] <= r.t0 + w.ms ? t[slKey] : null;
      let gross = null, exitT = null;
      if (tpT && (!slT || tpT <= slT)) { tpFirst++; gross = tpLvl; exitT = tpT; }
      else if (slT && (!tpT || slT < tpT)) { slFirst++; gross = slLvl; exitT = slT; }
      else if (now >= r.t0 + w.ms && typeof r.cp[w.cp] === 'number') { neither++; gross = r.cp[w.cp]; exitT = r.t0 + w.ms; }
      if (gross !== null) {
        const net = gross - cost;
        netRets.push(net);
        if (net > 0) wins++;
        let maeBefore = 0;
        if (r.maeAt && r.maeAt <= exitT) maeBefore = r.mae;
        else for (const [mk, mv] of [['m1',-1],['m2',-2],['m3',-3]]) if (t[mk] && t[mk] <= exitT && mv < maeBefore) maeBefore = mv;
        tradeDetails.push({ gross, net, maeBefore });
      }
    }
    const n = netRets.length;
    return { n, winPct: n ? (wins / n) * 100 : null, avgNet: n ? netRets.reduce((s, x) => s + x, 0) / n : null, tpPct: n ? (tpFirst / n) * 100 : null, slPct: n ? (slFirst / n) * 100 : null, neitherPct: n ? (neither / n) * 100 : null, tradeDetails };
  }

  function simLeverage(tradeDetails, cost) {
    return [3, 5, 10, 20].map(lev => {
      const liqDist = -(100 / lev - 0.5), n = tradeDetails.length;
      if (!n) return { lev, n: 0, liqDist, liqPct: null, avgNet: null };
      let liqCount = 0, sumNet = 0;
      for (const td of tradeDetails) {
        if (td.maeBefore <= liqDist) { liqCount++; sumNet += -100; }
        else sumNet += lev * (td.gross - cost);
      }
      return { lev, n, liqDist, liqPct: (liqCount / n) * 100, avgNet: sumNet / n };
    });
  }

  function computeStats(cost, sideFilter, assetFilter, exitWin) {
    let rows = Array.from(logMap.values());
    if (sideFilter && sideFilter !== 'ALL') rows = rows.filter(r => r.side === sideFilter);
    if (assetFilter && assetFilter !== 'ALL') rows = rows.filter(r => getAssetType(r.sym) === assetFilter);

    const checkpoints = {};
    for (const [k, label] of CPS) {
      const v = rows.map(r => r.cp[k]).filter(x => typeof x === 'number').map(x => x - cost);
      checkpoints[k] = !v.length ? { label, n: 0, winPct: null, avg: null, median: null } : {
        label, n: v.length, winPct: (v.filter(x => x > 0).length / v.length) * 100,
        avg: v.reduce((s, x) => s + x, 0) / v.length, median: median(v)
      };
    }
    const n = rows.length;
    const avgMfe = n ? rows.reduce((s, r) => s + r.mfe, 0) / n : 0;
    const avgMae = n ? rows.reduce((s, r) => s + r.mae, 0) / n : 0;
    const pctEverAboveCost = n ? (rows.filter(r => r.mfe > cost).length / n) * 100 : 0;

    const winKey = WIN_MAP[exitWin] ? exitWin : '15m';
    const exitStrategies = TP_SL_PAIRS.map(([tp, sl, label]) => {
      const ev = evalPair(rows, tp, sl, winKey, cost);
      return { label, n: ev.n, winPct: ev.winPct, avgNet: ev.avgNet, tpPct: ev.tpPct, slPct: ev.slPct, neitherPct: ev.neitherPct, _td: ev.tradeDetails };
    }).sort((a, b) => (b.avgNet ?? -999) - (a.avgNet ?? -999));

    const bestPair = exitStrategies.find(x => x.n > 0) || exitStrategies[0];
    const leverageSim = simLeverage(bestPair ? bestPair._td : [], cost);
    exitStrategies.forEach(x => delete x._td);

    return { side: sideFilter || 'ALL', asset: assetFilter || 'ALL', exitWin: winKey, cost, totalRows: n, checkpoints, avgMfe, avgMae, pctEverAboveCost, exitStrategies, bestPairLabel: bestPair ? bestPair.label : '', leverageSim };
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
        status: 'ok', mode: 'hollow_12h', ready: firstDone,
        coinsTracked: syms.length, lastTickTime, lastKlineTime,
        activeFlips: Object.keys(activeFlips).length,
        totalLoggedRows: logMap.size,
        openRows: Array.from(logMap.values()).filter(r => !r.done).length,
        redisCommandsToday: redisCmdCount, redisDailyLimit: REDIS_LIMIT,
        uptimeSec, uptimeHours: (uptimeSec / 3600).toFixed(2),
        memoryMb: (mem.rss / 1024 / 1024).toFixed(1), freeHoursQuota: 750
      }));
      return;
    }

    if (url.pathname === '/api/active') {
      const assetF = url.searchParams.get('asset') || 'ALL';
      let list = Object.values(activeFlips);
      if (assetF !== 'ALL') list = list.filter(x => x.assetType === assetF);
      list.sort((a, b) => b.flipTime - a.flipTime);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ count: list.length, data: list }));
      return;
    }

    if (url.pathname === '/api/log') {
      const sideF = url.searchParams.get('side') || 'ALL';
      const assetF = url.searchParams.get('asset') || 'ALL';
      const limit = Math.min(Number(url.searchParams.get('limit') || 200), 1000);
      let rows = Array.from(logMap.values());
      if (sideF !== 'ALL') rows = rows.filter(r => r.side === sideF);
      if (assetF !== 'ALL') rows = rows.filter(r => getAssetType(r.sym) === assetF);
      rows.sort((a, b) => b.t0 - a.t0);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ total: rows.length, data: rows.slice(0, limit) }));
      return;
    }

    if (url.pathname === '/api/stats') {
      const sideF = url.searchParams.get('side') || 'ALL';
      const assetF = url.searchParams.get('asset') || 'ALL';
      const exitWin = url.searchParams.get('win') || '15m';
      const cost = Number(url.searchParams.get('cost') ?? 0.2);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(computeStats(cost, sideF, assetF, exitWin)));
      return;
    }

    if (url.pathname === '/api/log.csv') {
      const rows = Array.from(logMap.values()).sort((a, b) => b.t0 - a.t0);
      const header = 'time_utc,mode,symbol,side,color,open12h,entry,lastPrice,bid1Price,ask1Price,chg0,t24,mfe,mfeAt_utc,mae,maeAt_utc,m1,m5,candle,m15,m30,h1,h4,day,status';
      const lines = rows.map(r => [
        new Date(r.t0).toISOString(), 'HOLLOW_12H', r.sym, r.side, r.color || '', r.open12h || '', r.entry, r.lastPrice, r.bid1Price, r.ask1Price,
        r.chg0.toFixed(4), r.t24, r.mfe.toFixed(4), r.mfeAt ? new Date(r.mfeAt).toISOString() : '',
        r.mae.toFixed(4), r.maeAt ? new Date(r.maeAt).toISOString() : '',
        r.cp.m1 ?? '', r.cp.m5 ?? '', r.cp.candle ?? '', r.cp.m15 ?? '', r.cp.m30 ?? '', r.cp.h1 ?? '', r.cp.h4 ?? '', r.cp.day ?? '', r.done ? 'done' : 'open'
      ].join(','));
      res.writeHead(200, { 'Content-Type': 'text/csv; charset=utf-8', 'Content-Disposition': 'attachment; filename="hollow_flip_log.csv"' });
      res.end([header, ...lines].join('\n'));
      return;
    }

    if (url.pathname === '/') {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(`<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Bybit 12h Hollow Flip 24/7</title>
<style>
  *{box-sizing:border-box;margin:0;padding:0}
  body{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;background:#0b0e14;color:#e6edf3;padding:16px;line-height:1.45}
  .header{display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px;background:#151b26;border:1px solid #283042;border-radius:12px;padding:14px 18px;margin-bottom:14px}
  h1{font-size:1.2rem;color:#58a6ff}.meta{font-size:0.78rem;color:#8b949e}
  .tabs{display:flex;gap:8px;margin-bottom:14px;flex-wrap:wrap;align-items:center}
  .tab{background:#151b26;color:#8b949e;border:1px solid #283042;padding:7px 14px;border-radius:8px;cursor:pointer;font-weight:600;font-size:0.85rem}
  .tab.active{background:#1f6feb;color:#fff;border-color:#1f6feb}
  select,input{background:#151b26;color:#e6edf3;border:1px solid #283042;padding:6px 10px;border-radius:6px;font-size:0.85rem}
  .grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(250px,1fr));gap:10px}
  .card{background:#151b26;border:1px solid #283042;border-radius:10px;padding:12px 14px}
  .top{display:flex;justify-content:space-between;align-items:center;margin-bottom:6px}
  .sym{font-weight:700;font-size:1rem;color:#f0f6fc}
  .tag{font-size:0.72rem;padding:2px 8px;border-radius:12px;font-weight:700}
  .up{color:#3fb950}.dn{color:#f85149}
  .row{display:flex;justify-content:space-between;font-size:0.85rem;margin:6px 0}.row b{display:block;font-size:0.95rem}
  .table-wrap{background:#151b26;border:1px solid #283042;border-radius:10px;overflow-x:auto;margin-bottom:16px}
  table{width:100%;border-collapse:collapse;font-size:0.82rem;text-align:left}
  th{background:#1c2433;padding:10px 12px;color:#8b949e;border-bottom:1px solid #283042}
  td{padding:9px 12px;border-bottom:1px solid #1c2433}
</style></head><body>
  <div class="header">
    <div><h1>⚡ Bybit 12h Hollow Flip 24/7</h1><div class="meta" id="st">Loading...</div></div>
    <div style="display:flex;gap:8px;align-items:center;"><label class="meta">Cost % <input id="cost" type="number" step="0.05" value="0.2" style="width:64px;" onchange="refresh()"></label><a href="/api/log.csv" style="color:#58a6ff;font-size:0.82rem;text-decoration:none;">CSV</a></div>
  </div>
  <div class="tabs">
    <button class="tab active" id="t-live" onclick="setTab('live')">Live Flips</button>
    <button class="tab" id="t-test" onclick="setTab('test')">Forward test</button>
    <select id="asset" onchange="refresh()" style="margin-left:auto;"><option value="ALL">All assets</option><option value="CRYPTO">Crypto only</option><option value="STOCK">Stock/ETF only</option></select>
    <select id="win" onchange="refresh()"><option value="1m">1m window</option><option value="5m">5m window</option><option value="15m" selected>15m window</option><option value="30m">30m window</option><option value="1h">1h window</option></select>
    <select id="side" onchange="refresh()"><option value="ALL">All sides</option><option value="LONG">Long only</option><option value="SHORT">Short only</option></select>
  </div>
  <div id="view-live" class="grid"></div>
  <div id="view-test" style="display:none;"><div class="table-wrap" id="stats-box"></div><div class="table-wrap" id="log-box"></div></div>
  <script>
    let tab='live';
    function setTab(t){tab=t;document.getElementById('t-live').classList.toggle('active',t==='live');document.getElementById('t-test').classList.toggle('active',t==='test');document.getElementById('view-live').style.display=t==='live'?'grid':'none';document.getElementById('view-test').style.display=t==='test'?'block':'none';refresh();}
    const fmt=v=>v===null||v===undefined?'-':v==='x'?'missed':(v>=0?'+':'')+Number(v).toFixed(2)+'%';
    const cls=v=>typeof v==='number'?(v>=0?'up':'dn'):'meta';
    async function refresh(){
      try{
        const h=await(await fetch('/health')).json();
        document.getElementById('st').textContent=(h.ready?'Ready':'Booting 12h opens...')+' · '+h.coinsTracked+' coins · '+h.openRows+' open / '+h.totalLoggedRows+' logged · Redis: '+h.redisCommandsToday+'/'+h.redisDailyLimit+' · Server RAM: '+h.memoryMb+' MB / 512 MB';
        const asset=document.getElementById('asset').value, cost=Number(document.getElementById('cost').value||0.2), side=document.getElementById('side').value, win=document.getElementById('win').value;
        if(tab==='live'){
          const a=await(await fetch('/api/active?asset='+asset)).json();
          document.getElementById('view-live').innerHTML=a.data.length?a.data.map(x=>\`<div class="card"><div class="top"><span class="sym">\${x.sym.replace('USDT','')}</span><span class="tag" style="background:\${x.color==='GREEN'?'#238636':'#da3633'};color:#fff;">12h → \${x.color}</span></div><div class="row"><div>Move<b class="\${x.pct>=0?'up':'dn'}">\${x.pct>=0?'+':''}\${x.pct.toFixed(2)}%</b></div><div>Open<b>\${x.open}</b></div><div>Close<b>\${x.close}</b></div></div><div class="meta">Flipped \${new Date(x.flipTime).toLocaleTimeString()} · 24h $\${(x.t24/1e6).toFixed(1)}M</div></div>\`).join(''):'<div class="card">No 12h Hollow Flips yet in this period.</div>';
        }else{
          const[st,lg]=await Promise.all([fetch('/api/stats?side='+side+'&asset='+asset+'&win='+win+'&cost='+cost).then(r=>r.json()),fetch('/api/log?side='+side+'&asset='+asset+'&limit=50').then(r=>r.json())]);
          const cps=Object.values(st.checkpoints);
          document.getElementById('stats-box').innerHTML=\`<div class="meta" style="padding:8px 12px;border-bottom:1px solid #283042;">Stats: net of \${cost}% cost (greyed out when n &lt; 30)</div><table><tr><th>Checkpoint</th><th>n</th><th>Win %</th><th>Avg (net)</th><th>Median (net)</th></tr>\${cps.map(c=>\`<tr style="\${c.n<30?'opacity:0.5;':''}"><td>\${c.label}</td><td>\${c.n}</td><td>\${c.winPct!==null?c.winPct.toFixed(0)+'% (n='+c.n+')':'-'}</td><td class="\${cls(c.avg)}">\${fmt(c.avg)}</td><td class="\${cls(c.median)}">\${fmt(c.median)}</td></tr>\`).join('')}<tr style="\${st.totalRows<30?'opacity:0.5;':''}"><td colspan="5" class="meta">Rows: \${st.totalRows} · Avg MFE: \${st.avgMfe.toFixed(2)}% · Avg MAE: \${st.avgMae.toFixed(2)}% · Ever &gt; cost: \${st.pctEverAboveCost.toFixed(1)}%</td></tr></table><div class="meta" style="padding:8px 12px;border-top:1px solid #283042;border-bottom:1px solid #283042;">Exit-strategy ranked by net expectancy (\${st.exitWin} window, net of \${cost}% cost; 5s sampling)</div><table><tr><th>TP / SL</th><th>n</th><th>Win %</th><th>Avg (net)</th><th>TP / SL / Neither</th></tr>\${(st.exitStrategies||[]).map(x=>\`<tr style="\${x.n<30?'opacity:0.5;':''}"><td>\${x.label}</td><td>\${x.n}</td><td>\${x.winPct!==null?x.winPct.toFixed(0)+'%':'-'}</td><td class="\${cls(x.avgNet)}">\${fmt(x.avgNet)}</td><td class="meta">\${x.tpPct!==null?x.tpPct.toFixed(0)+'% / '+x.slPct.toFixed(0)+'% / '+x.neitherPct.toFixed(0)+'%':'-'}</td></tr>\`).join('')}</table><div class="meta" style="padding:8px 12px;border-top:1px solid #283042;border-bottom:1px solid #283042;">Leverage simulator (\${st.bestPairLabel||'-'}, approx liq = 100/lev - 0.5%)</div><table><tr><th>Lev</th><th>n</th><th>Approx Liq</th><th>Liq %</th><th>Avg Net</th></tr>\${(st.leverageSim||[]).map(l=>\`<tr style="\${l.n<30?'opacity:0.5;':''}"><td>\${l.lev}x</td><td>\${l.n}</td><td class="meta">\${l.liqDist.toFixed(1)}%</td><td class="dn">\${l.liqPct!==null?l.liqPct.toFixed(1)+'%':'-'}</td><td class="\${cls(l.avgNet)}">\${fmt(l.avgNet)}</td></tr>\`).join('')}</table>\`;
          document.getElementById('log-box').innerHTML=\`<div class="meta" style="padding:8px 12px;border-bottom:1px solid #283042;">Log rows: gross returns (before cost)</div><table><tr><th>Time</th><th>Sym</th><th>Side</th><th>Entry</th><th>Live</th><th>MFE</th><th>MAE</th><th>+1m</th><th>+5m</th><th>+15m</th><th>+30m</th><th>+1h</th><th>+4h</th></tr>\${lg.data.map(r=>{const lr=r.dir*(r.last/r.entry-1)*100;return \`<tr><td class="meta">\${new Date(r.t0).toLocaleTimeString()}</td><td class="sym">\${r.sym.replace('USDT','')}</td><td class="\${r.dir===1?'up':'dn'}">\${r.side}</td><td>\${r.entry}</td><td class="\${cls(lr)}">\${fmt(lr)}</td><td class="up">\${fmt(r.mfe)}</td><td class="dn">\${fmt(r.mae)}</td><td class="\${cls(r.cp.m1)}">\${fmt(r.cp.m1)}</td><td class="\${cls(r.cp.m5)}">\${fmt(r.cp.m5)}</td><td class="\${cls(r.cp.m15)}">\${fmt(r.cp.m15)}</td><td class="\${cls(r.cp.m30)}">\${fmt(r.cp.m30)}</td><td class="\${cls(r.cp.h1)}">\${fmt(r.cp.h1)}</td><td class="\${cls(r.cp.h4)}">\${fmt(r.cp.h4)}</td></tr>\`;}).join('')}</table>\`;
        }
      }catch(e){console.error(e);}
    }
    setInterval(refresh,2000);refresh();
  </script></body></html>`);
      return;
    }
    res.writeHead(404); res.end();
  });

  server.listen(PORT, async () => {
    console.log(`[${iso()}] 🚀 Bybit 12h Hollow Flip + Forward-Test Log started on port ${PORT}`);
    await loadFromRedis();
    await fetchTickers();
    await refreshOpens();
    firstDone = true;
    detectFlips(true);
    console.log(`[${iso()}] ✅ Boot complete. ${syms.length} coins.`);
    setInterval(run5sLoop, 5000);
    if (SELF_URL) setInterval(async () => { try { await fetch(`${SELF_URL}/health`); } catch {} }, 10 * 60000);
  });
}
