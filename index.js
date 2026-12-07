// ============================================================
//  Bybit Ignition Detector + 24/7 Forward-Test Log
//  Set SCANNER_MODE=hollow to run legacy 12h Hollow Flip
// ============================================================

if (process.env.SCANNER_MODE === 'hollow') {
  require('./hollow.js');
} else {
  const http = require('http');

  const TICKERS_API = 'https://api.bybit.com/v5/market/tickers?category=linear';
  const KLINE_API   = 'https://api.bybit.com/v5/market/kline';

  const BAR      = 15 * 60e3;
  const DAY      = 24 * 3600e3;
  const BASEDAYS = 7;
  const PRUNE_MS = 9 * DAY;
  const CONC     = 15;

  const UPSTASH_URL   = process.env.UPSTASH_REDIS_REST_URL;
  const UPSTASH_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;
  const PORT          = process.env.PORT || 3000;
  const SELF_URL      = process.env.RENDER_EXTERNAL_URL || '';
  const REDIS_KEY     = 'ignition:rows';
  const REDIS_LIMIT   = 10000;
  const TG_ENABLED    = process.env.TELEGRAM_ENABLED === 'true';
  const TG_TOKEN      = process.env.TELEGRAM_BOT_TOKEN || '';
  const TG_CHAT_ID    = process.env.TELEGRAM_CHAT_ID || '';

  const DEFAULT_PROFILES = [
    { name: 'A', minChg: 3, minRv: 3, minT: 1e6, dir: 'both' },
    { name: 'B', minChg: 5, minRv: 5, minT: 1e6, dir: 'both' },
    { name: 'C', minChg: 2, minRv: 2, minT: 1e6, dir: 'both' }
  ];

  let PROFILES = DEFAULT_PROFILES;
  if (process.env.IGNITION_PROFILES) {
    try { PROFILES = JSON.parse(process.env.IGNITION_PROFILES); } catch {}
  }

  // ---- In-memory state ----
  const startTime = Date.now();
  let syms = [];
  const tick = {};        // sym -> { last, bid, ask, t24, chg24 }
  const data = {};        // sym -> Map(startMs -> [open, close, turnover])
  const seen = new Set(); // `${sym}|${d0}|${profile}`
  const logMap = new Map(); // key -> row object
  const dirtyRows = new Set(); // keys queued for Redis write
  const lastMfeWrite = {};     // key -> timestamp of last MFE/MAE-only write

  let firstDone = false;
  let lastTickTime = null;
  let lastKlineTime = null;
  let lastKlineMs = Date.now();
  let klineBusy = false;

  // Redis command budget tracking
  let redisCmdDay = Math.floor(Date.now() / DAY);
  let redisCmdCount = 0;
  let redisWarned70 = false;

  const iso = () => new Date().toISOString();
  const STOCK_SYMS = new Set(['TSLA','MSTU','MU','TQQQ','AMDSTOCK','NVDL','NVD','NVDA','AAPL','MSFT','AMZN','GOOGL','META','COIN','MSTR','ORCL','PLTR','SPY','QQQ','HOOD','IREN','BABA','PANW','AAOI','SNDK','SPCX','EWY','CONL','CRCL','INTC','AMD']);
  function getAssetType(sym) {
    const base = sym.replace('USDT', '');
    if (STOCK_SYMS.has(base) || base.endsWith('STOCK')) return 'STOCK';
    return 'CRYPTO';
  }
  const sleep = ms => new Promise(r => setTimeout(r, ms));

  async function sendTelegramAlert(row) {
    if (!TG_ENABLED || !TG_TOKEN || !TG_CHAT_ID) return;
    const text = `🔔 [${row.profile}] ${row.sym} ${row.side}\nEntry: ${row.entry}\nMove: ${row.chg0 >= 0 ? '+' : ''}${row.chg0.toFixed(2)}% | Vol: ${row.rv0.toFixed(1)}x`;
    try {
      await fetch(`https://api.telegram.org/bot${TG_TOKEN}/sendMessage`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ chat_id: TG_CHAT_ID, text })
      });
    } catch (e) {
      console.error(`[${iso()}] [Telegram] ${e.message}`);
    }
  }

  function trackRedisCmds(n) {
    const today = Math.floor(Date.now() / DAY);
    if (today !== redisCmdDay) {
      redisCmdDay = today;
      redisCmdCount = 0;
      redisWarned70 = false;
    }
    redisCmdCount += n;
    if (!redisWarned70 && redisCmdCount >= REDIS_LIMIT * 0.7) {
      redisWarned70 = true;
      console.warn(`[${iso()}] ⚠️ WARNING: Daily Redis command count (${redisCmdCount}) passed 70% of ${REDIS_LIMIT}/day free limit!`);
    }
  }

  async function redisPipeline(commands) {
    if (!UPSTASH_URL || !UPSTASH_TOKEN || !commands.length) return null;
    trackRedisCmds(commands.length);
    try {
      const res = await fetch(`${UPSTASH_URL}/pipeline`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${UPSTASH_TOKEN}`,
          'Content-Type': 'application/json'
        },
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
          // Mark any checkpoints that fell in downtime as missed
          if (!row.done) {
            let changed = false;
            for (const k in row.tg) {
              if (row.cp[k] === null && now - row.tg[k] > 120000) {
                row.cp[k] = 'x';
                changed = true;
              }
            }
            if (Object.values(row.cp).every(v => v !== null)) {
              row.done = true;
              changed = true;
            }
            if (changed) {
              dirtyRows.add(key);
              missedUpdated++;
            }
          }
          logMap.set(key, row);
          seen.add(key);
          loaded++;
        } catch {}
      }
      console.log(`[${iso()}] 📦 Loaded ${loaded} rows from Redis (${missedUpdated} updated with downtime 'missed')`);
      await flushDirty();
    } catch (e) {
      console.error(`[${iso()}] [Redis load] ${e.message}`);
    }
  }

  async function flushDirty() {
    if (!dirtyRows.size) return;
    const cmds = [];
    const flushed = [];
    for (const key of dirtyRows) {
      const row = logMap.get(key);
      if (row) {
        cmds.push(['hset', REDIS_KEY, key, JSON.stringify(row)]);
        flushed.push(key);
      }
    }
    flushed.forEach(k => dirtyRows.delete(k));
    if (cmds.length) {
      await redisPipeline(cmds);
    }
  }

  // ---- Bybit Fetchers ----
  async function fetchTickers() {
    try {
      const r = await fetch(TICKERS_API);
      if (r.status === 429 || r.status === 403) {
        console.warn(`[${iso()}] ⚠️ Tickers HTTP ${r.status}, backing off`);
        return false;
      }
      const j = await r.json();
      if (j.retCode !== 0 || !j.result?.list) return false;
      const nextSyms = [];
      for (const x of j.result.list) {
        if (!x.symbol.endsWith('USDT') || x.symbol.includes('-')) continue;
        const t24 = +x.turnover24h || 0;
        if (t24 < 300000) continue;
        const last = +x.lastPrice || 0;
        const bid  = +x.bid1Price || last;
        const ask  = +x.ask1Price || last;
        tick[x.symbol] = { last, bid, ask, t24, chg24: (+x.price24hPcnt || 0) * 100 };
        nextSyms.push(x.symbol);
      }
      syms = nextSyms;
      lastTickTime = new Date().toISOString();
      return true;
    } catch (e) {
      console.error(`[${iso()}] [Tickers] ${e.message}`);
      return false;
    }
  }

  async function fetchKline(sym, limit) {
    const url = `${KLINE_API}?category=linear&symbol=${sym}&interval=15&limit=${limit}`;
    for (let attempt = 0; attempt < 2; attempt++) {
      try {
        const r = await fetch(url);
        if (r.status === 429 || r.status === 403) {
          await sleep(1500 * (attempt + 1));
          continue;
        }
        const j = await r.json();
        if (j.retCode !== 0 || !j.result?.list) return;
        let m = data[sym];
        if (!m) { m = new Map(); data[sym] = m; }
        for (const c of j.result.list) {
          m.set(Number(c[0]), [Number(c[1]), Number(c[4]), Number(c[6])]);
        }
        return;
      } catch {
        await sleep(300);
      }
    }
  }

  function pruneOldCandles() {
    const cutoff = Date.now() - PRUNE_MS;
    for (const sym of Object.keys(data)) {
      const m = data[sym];
      for (const ts of m.keys()) {
        if (ts < cutoff) m.delete(ts);
      }
    }
  }

  async function refreshKlines(onlyHot) {
    if (klineBusy || !syms.length) return;
    klineBusy = true;
    try {
      const now = Date.now();
      const d0 = Math.floor(now / DAY) * DAY;
      const barsToday = Math.floor((now - d0) / BAR) + 1;
      const limit = firstDone ? Math.min(800, barsToday + 3) : 800;

      let list = syms;
      if (onlyHot && firstDone) {
        const minChgThreshold = Math.min(...PROFILES.map(p => p.minChg)) * 0.6;
        list = syms.filter(sym => {
          const m = data[sym];
          const b0 = m && m.get(d0);
          const t = tick[sym];
          if (!b0 || !t || !b0[0]) return true;
          const chg = Math.abs((t.last / b0[0] - 1) * 100);
          return chg >= minChgThreshold;
        });
      }

      for (let i = 0; i < list.length; i += CONC) {
        const batch = list.slice(i, i + CONC);
        await Promise.all(batch.map(s => fetchKline(s, limit)));
        if (i + CONC < list.length) await sleep(60);
      }

      if (!onlyHot) pruneOldCandles();
      lastKlineMs = Date.now();
      lastKlineTime = new Date(lastKlineMs).toISOString();
    } finally {
      klineBusy = false;
    }
  }

  // ---- Ported from bybit_ignition_screener.html ----
  function analyze(sym, p) {
    const m = data[sym]; if (!m) return null;
    const now = Date.now(), d0 = Math.floor(now / DAY) * DAY, k = Math.floor((now - d0) / BAR) + 1;
    if (!m.get(d0)) return null;
    const today = [];
    for (let j = 0; j < k; j++) { const b = m.get(d0 + j * BAR); if (!b) break; today.push(b); }
    const n = today.length; if (n < 1) return null;
    const dayOpen = today[0][0]; if (!dayOpen) return null;
    const live = tick[sym] && tick[sym].last;
    const tb = today.slice();
    if (live && n === k) tb[n - 1] = [tb[n - 1][0], live, tb[n - 1][2]];
    const cum = []; let s = 0; today.forEach(b => { s += b[2]; cum.push(s); });
    const bases = [];
    for (let dd = 1; dd <= BASEDAYS; dd++) {
      const st = d0 - dd * DAY, arr = []; let c = 0, ok = true;
      for (let j = 0; j < n; j++) { const b = m.get(st + j * BAR); if (!b) { ok = false; break; } c += b[2]; arr.push(c); }
      if (ok) bases.push(arr);
    }
    if (bases.length < 3) return null;
    const med = j => { const v = bases.map(a => a[j]).sort((x, y) => x - y), h = v.length >> 1; return v.length % 2 ? v[h] : (v[h - 1] + v[h]) / 2; };
    const okDir = c => p.dir === 'up' ? c >= p.minChg : p.dir === 'down' ? c <= -p.minChg : Math.abs(c) >= p.minChg;
    let ign = -1, ignChg = 0, ignRv = 0, chg = 0, rv = 0;
    for (let j = 0; j < n; j++) {
      chg = (tb[j][1] / dayOpen - 1) * 100;
      const base = med(j); rv = base > 0 ? cum[j] / base : 0;
      if (ign < 0 && okDir(chg) && rv >= p.minRv) { ign = j; ignChg = chg; ignRv = rv; }
    }
    const nowOk = okDir(chg) && rv >= p.minRv;
    const watch = Math.abs(chg) >= p.minChg / 2 && rv >= p.minRv / 2;
    const state = nowOk ? 'IGNITING' : ign >= 0 ? 'IGNITED' : watch ? 'WATCH' : '';
    const t = tick[sym] || {};
    return { sym, chg, rv, ign, ignTime: ign >= 0 ? d0 + ign * BAR : 0, ignChg, ignRv, state, score: Math.abs(chg) * rv, t24: t.t24 || 0, chg24: t.chg24 || 0, last: live || today[n - 1][1], bid: t.bid || live || today[n - 1][1], ask: t.ask || live || today[n - 1][1], dayOpen, d0 };
  }

  function computeProfile(p) {
    return syms.map(s => analyze(s, p)).filter(Boolean).filter(x => x.t24 >= p.minT);
  }

  function detect(res, p, markOnly) {
    const now = Date.now();
    res.forEach(x => {
      const key = `${x.sym}|${x.d0}|${p.name}`;
      if (seen.has(key)) return;
      if (markOnly) {
        if (x.state === 'IGNITING' || x.ign >= 0) seen.add(key);
        return;
      }
      if (x.state !== 'IGNITING') return;
      seen.add(key);

      const dir = x.chg >= 0 ? 1 : -1;
      const t = tick[x.sym] || {};
      const lastPrice = t.last || x.last;
      const bid1Price = t.bid  || lastPrice;
      const ask1Price = t.ask  || lastPrice;
      // Realistic entry: LONG = ask, SHORT = bid
      const entry = dir === 1 ? ask1Price : bid1Price;

      const row = {
        key,
        sym: x.sym,
        profile: p.name,
        thresholds: { minChg: p.minChg, minRv: p.minRv, minT: p.minT, dir: p.dir },
        t0: now,
        side: dir === 1 ? 'LONG' : 'SHORT',
        dir,
        entry,
        lastPrice,
        bid1Price,
        ask1Price,
        chg0: x.chg,
        rv0: x.rv,
        t24: x.t24,
        mfe: 0,
        mfeAt: now,
        mae: 0,
        maeAt: now,
        last: dir === 1 ? bid1Price : ask1Price,
        candleDelaySec: x.ignTime ? Math.max(0, (now - x.ignTime) / 1000) : null,
        refreshDelaySec: Math.max(0, (now - lastKlineMs) / 1000),
        tg: {
          m1:     now + 60e3,
          m5:     now + 5 * 60e3,
          candle: Math.floor(now / BAR) * BAR + BAR,
          m15:    now + 15 * 60e3,
          m30:    now + 30 * 60e3,
          h1:     now + 3600e3,
          h4:     now + 4 * 3600e3,
          day:    Math.floor(now / DAY) * DAY + DAY
        },
        cp: { m1: null, m5: null, candle: null, m15: null, m30: null, h1: null, h4: null, day: null },
        touches: { p1: null, p2: null, p3: null, p5: null, m1: null, m2: null, m3: null },
        done: false
      };
      logMap.set(key, row);
      dirtyRows.add(key);
      sendTelegramAlert(row);
      console.log(`[${iso()}] 🔔 [${p.name}] IGNITING ${x.sym} ${row.side} @ ${entry} (chg ${x.chg.toFixed(2)}%, rv ${x.rv.toFixed(1)}x)`);
    });
  }

  function updateLog() {
    const now = Date.now();
    for (const [key, e] of logMap.entries()) {
      if (e.done) continue;
      const t = tick[e.sym];
      let cpChanged = false;
      let mfeMaeChanged = false;

      if (t) {
        // Exit side: LONG tracks bid, SHORT tracks ask
        const px = e.dir === 1 ? t.bid : t.ask;
        const r = e.dir * (px / e.entry - 1) * 100;
        e.last = px;
        if (r > e.mfe) { e.mfe = r; e.mfeAt = now; mfeMaeChanged = true; }
        if (r < e.mae) { e.mae = r; e.maeAt = now; mfeMaeChanged = true; }
        if (!e.touches) e.touches = { p1: null, p2: null, p3: null, p5: null, m1: null, m2: null, m3: null };
        const lvl = [['p1',1],['p2',2],['p3',3],['p5',5],['m1',-1],['m2',-2],['m3',-3]];
        for (const [lk, lv] of lvl) {
          if (e.touches[lk] === null && (lv > 0 ? r >= lv : r <= lv)) {
            e.touches[lk] = now;
            cpChanged = true;
          }
        }

        for (const k in e.tg) {
          if (e.cp[k] === null && now >= e.tg[k]) {
            e.cp[k] = (now - e.tg[k] <= 120000) ? r : 'x';
            cpChanged = true;
          }
        }
      }

      for (const k in e.tg) {
        if (e.cp[k] === null && now - e.tg[k] > 120000) {
          e.cp[k] = 'x';
          cpChanged = true;
        }
      }

      if (Object.values(e.cp).every(v => v !== null)) {
        e.done = true;
        cpChanged = true;
      }

      if (cpChanged) {
        dirtyRows.add(key);
        lastMfeWrite[key] = now;
      } else if (mfeMaeChanged) {
        if (!lastMfeWrite[key] || now - lastMfeWrite[key] >= 60000) {
          dirtyRows.add(key);
          lastMfeWrite[key] = now;
        }
      }
    }
  }

  async function run5sLoop() {
    const ok = await fetchTickers();
    if (!ok || !firstDone) return;
    for (const p of PROFILES) {
      const res = computeProfile(p);
      detect(res, p, false);
    }
    updateLog();
    await flushDirty();
  }

  // ---- Stats helper ----
  function median(a) {
    if (!a.length) return 0;
    const v = [...a].sort((x, y) => x - y), h = v.length >> 1;
    return v.length % 2 ? v[h] : (v[h - 1] + v[h]) / 2;
  }

  const CPS = [
    ['m1', '+1m'],
    ['m5', '+5m'],
    ['candle', 'Candle close'],
    ['m15', '+15m'],
    ['h1', '+1h'],
    ['h4', '+4h'],
    ['day', 'Day close']
  ];

  const TP_SL_PAIRS = [
    ['p1','m1','+1% / -1%'],
    ['p2','m1','+2% / -1%'],
    ['p2','m2','+2% / -2%'],
    ['p3','m1','+3% / -1%'],
    ['p3','m2','+3% / -2%'],
    ['p5','m2','+5% / -2%'],
    ['p5','m3','+5% / -3%']
  ];

  const WIN_MAP = {
    '1m':  { ms: 60e3,     cp: 'm1' },
    '5m':  { ms: 5 * 60e3, cp: 'm5' },
    '15m': { ms: 15 * 60e3, cp: 'm15' },
    '30m': { ms: 30 * 60e3, cp: 'm30' },
    '1h':  { ms: 3600e3,   cp: 'h1' }
  };

  function evalPair(rows, tpKey, slKey, winKey, cost) {
    const w = WIN_MAP[winKey] || WIN_MAP['15m'];
    const tpLvl = Number(tpKey.slice(1));
    const slLvl = -Number(slKey.slice(1));
    const now = Date.now();
    let tpFirst = 0, slFirst = 0, neither = 0, wins = 0;
    const netRets = [];
    const tradeDetails = [];

    for (const r of rows) {
      if (!r.touches) continue;
      const t = r.touches;
      const tpT = t[tpKey] && t[tpKey] <= r.t0 + w.ms ? t[tpKey] : null;
      const slT = t[slKey] && t[slKey] <= r.t0 + w.ms ? t[slKey] : null;
      let gross = null, exitT = null, outcome = null;

      if (tpT && (!slT || tpT <= slT)) {
        tpFirst++; outcome = 'tp'; gross = tpLvl; exitT = tpT;
      } else if (slT && (!tpT || slT < tpT)) {
        slFirst++; outcome = 'sl'; gross = slLvl; exitT = slT;
      } else if (now >= r.t0 + w.ms && typeof r.cp[w.cp] === 'number') {
        neither++; outcome = 'neither'; gross = r.cp[w.cp]; exitT = r.t0 + w.ms;
      }

      if (gross !== null) {
        const net = gross - cost;
        netRets.push(net);
        if (net > 0) wins++;
        // Worst adverse move before exit
        let maeBefore = 0;
        if (r.maeAt && r.maeAt <= exitT) maeBefore = r.mae;
        else {
          for (const [mk, mv] of [['m1',-1],['m2',-2],['m3',-3]]) {
            if (t[mk] && t[mk] <= exitT && mv < maeBefore) maeBefore = mv;
          }
        }
        tradeDetails.push({ gross, net, maeBefore });
      }
    }

    const n = netRets.length;
    return {
      n,
      winPct: n ? (wins / n) * 100 : null,
      avgNet: n ? netRets.reduce((s, x) => s + x, 0) / n : null,
      tpPct: n ? (tpFirst / n) * 100 : null,
      slPct: n ? (slFirst / n) * 100 : null,
      neitherPct: n ? (neither / n) * 100 : null,
      tradeDetails
    };
  }

  function simLeverage(tradeDetails, cost) {
    const LEVS = [3, 5, 10, 20];
    const MAINT_ALLOWANCE = 0.5; // approximate 0.5% maintenance margin allowance
    return LEVS.map(lev => {
      const liqDist = -(100 / lev - MAINT_ALLOWANCE);
      const n = tradeDetails.length;
      if (!n) return { lev, n: 0, liqDist, liqPct: null, avgNet: null };
      let liqCount = 0, sumNet = 0;
      for (const td of tradeDetails) {
        if (td.maeBefore <= liqDist) {
          liqCount++;
          sumNet += -100;
        } else {
          sumNet += lev * (td.gross - cost);
        }
      }
      return { lev, n, liqDist, liqPct: (liqCount / n) * 100, avgNet: sumNet / n };
    });
  }

  function computeStats(profileName, cost, sideFilter, assetFilter, exitWin) {
    let rows = Array.from(logMap.values());
    if (profileName) rows = rows.filter(r => r.profile === profileName);
    if (sideFilter && sideFilter !== 'ALL') rows = rows.filter(r => r.side === sideFilter);
    if (assetFilter && assetFilter !== 'ALL') rows = rows.filter(r => getAssetType(r.sym) === assetFilter);

    const checkpoints = {};
    for (const [k, label] of CPS) {
      const v = rows.map(r => r.cp[k]).filter(x => typeof x === 'number').map(x => x - cost);
      if (!v.length) {
        checkpoints[k] = { label, n: 0, winPct: null, avg: null, median: null };
      } else {
        const wins = v.filter(x => x > 0).length;
        checkpoints[k] = {
          label, n: v.length,
          winPct: (wins / v.length) * 100,
          avg: v.reduce((s, x) => s + x, 0) / v.length,
          median: median(v)
        };
      }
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

    // Detection latency stats
    const cDelays = rows.map(r => r.candleDelaySec).filter(x => typeof x === 'number');
    const rDelays = rows.map(r => r.refreshDelaySec).filter(x => typeof x === 'number');
    const latency = {
      candleAvgSec: cDelays.length ? cDelays.reduce((s, x) => s + x, 0) / cDelays.length : null,
      candleMaxSec: cDelays.length ? Math.max(...cDelays) : null,
      refreshAvgSec: rDelays.length ? rDelays.reduce((s, x) => s + x, 0) / rDelays.length : null,
      refreshMaxSec: rDelays.length ? Math.max(...rDelays) : null
    };

    // Profile comparison (A, B, C)
    const allRows = Array.from(logMap.values()).filter(r => (!sideFilter || sideFilter === 'ALL' || r.side === sideFilter) && (!assetFilter || assetFilter === 'ALL' || getAssetType(r.sym) === assetFilter));
    const profileComparison = PROFILES.map(p => {
      const pr = allRows.filter(r => r.profile === p.name);
      const med = k => {
        const v = pr.map(r => r.cp[k]).filter(x => typeof x === 'number').map(x => x - cost);
        return v.length ? median(v) : null;
      };
      const hit = evalPair(pr, 'p2', 'm1', winKey, cost);
      return { name: p.name, n: pr.length, med15m: med('m15'), med1h: med('h1'), med4h: med('h4'), hit2b1: hit.tpPct, hitN: hit.n };
    });

    // Daily summary (UTC date)
    const byDay = {};
    for (const r of rows) {
      const d = new Date(r.t0).toISOString().slice(0, 10);
      if (!byDay[d]) byDay[d] = [];
      byDay[d].push(r);
    }
    const dailySummary = Object.keys(byDay).sort().reverse().map(date => {
      const dr = byDay[date];
      const h1 = dr.map(r => r.cp.h1).filter(x => typeof x === 'number').map(x => x - cost);
      return {
        date,
        count: dr.length,
        h1N: h1.length,
        h1WinPct: h1.length ? (h1.filter(x => x > 0).length / h1.length) * 100 : null
      };
    });

    function groupStats(groups) {
      return groups.map(([label, gr]) => {
        const med = k => {
          const v = gr.map(r => r.cp[k]).filter(x => typeof x === 'number').map(x => x - cost);
          return v.length ? median(v) : null;
        };
        const h1 = gr.map(r => r.cp.h1).filter(x => typeof x === 'number').map(x => x - cost);
        return {
          label,
          n: gr.length,
          h1WinPct: h1.length ? (h1.filter(x => x > 0).length / h1.length) * 100 : null,
          med15m: med('m15'),
          med1h: med('h1'),
          med4h: med('h4')
        };
      });
    }

    const moveBuckets = groupStats([
      ['< 3%', rows.filter(r => Math.abs(r.chg0) < 3)],
      ['3 - 5%', rows.filter(r => Math.abs(r.chg0) >= 3 && Math.abs(r.chg0) < 5)],
      ['5 - 10%', rows.filter(r => Math.abs(r.chg0) >= 5 && Math.abs(r.chg0) < 10)],
      ['> 10%', rows.filter(r => Math.abs(r.chg0) >= 10)]
    ]);

    const rvBuckets = groupStats([
      ['2 - 3x', rows.filter(r => r.rv0 >= 2 && r.rv0 < 3)],
      ['3 - 5x', rows.filter(r => r.rv0 >= 3 && r.rv0 < 5)],
      ['5 - 10x', rows.filter(r => r.rv0 >= 5 && r.rv0 < 10)],
      ['> 10x', rows.filter(r => r.rv0 >= 10)]
    ]);

    return { profile: profileName || 'ALL', side: sideFilter || 'ALL', asset: assetFilter || 'ALL', exitWin: winKey, cost, totalRows: n, checkpoints, avgMfe, avgMae, pctEverAboveCost, exitStrategies, bestPairLabel: bestPair ? bestPair.label : '', leverageSim, latency, profileComparison, dailySummary, moveBuckets, rvBuckets };
  }

  // ---- HTTP Server ----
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
        mode: 'ignition',
        ready: firstDone,
        coinsTracked: syms.length,
        lastTickTime,
        lastKlineTime,
        totalLoggedRows: logMap.size,
        openRows: Array.from(logMap.values()).filter(r => !r.done).length,
        profileCounts: PROFILES.reduce((acc, p) => {
          const rows = Array.from(logMap.values()).filter(r => r.profile === p.name);
          acc[p.name] = { open: rows.filter(r => !r.done).length, total: rows.length };
          return acc;
        }, {}),
        profiles: PROFILES,
        redisCommandsToday: redisCmdCount,
        redisDailyLimit: REDIS_LIMIT,
        redisUsagePct: Number(((redisCmdCount / REDIS_LIMIT) * 100).toFixed(2)),
        uptimeSec,
        uptimeHours: (uptimeSec / 3600).toFixed(2),
        memoryMb: (mem.rss / 1024 / 1024).toFixed(1),
        freeHoursQuota: 750
      }));
      return;
    }

    if (url.pathname === '/api/active') {
      const pName = url.searchParams.get('profile') || PROFILES[0].name;
      const p = PROFILES.find(x => x.name === pName) || PROFILES[0];
      const assetF = url.searchParams.get('asset') || 'ALL';
      let list = firstDone ? computeProfile(p).filter(x => x.state) : [];
      if (assetF !== 'ALL') list = list.filter(x => getAssetType(x.sym) === assetF);
      const rank = { IGNITING: 0, IGNITED: 1, WATCH: 2 };
      list.sort((a, b) => rank[a.state] - rank[b.state] || b.ignTime - a.ignTime || b.score - a.score);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        profile: p,
        count: list.length,
        data: list.map(x => {
          const key = `${x.sym}|${x.d0}|${p.name}`;
          const row = logMap.get(key);
          return {
            sym: x.sym,
            assetType: getAssetType(x.sym),
            profile: p.name,
            state: x.state,
            ignTime: x.ignTime,
            firstTriggeredAt: row ? row.t0 : x.ignTime,
            logged: Boolean(row),
            chg: x.chg,
            rv: x.rv,
            price: x.last,
            bid: x.bid,
            ask: x.ask,
            t24: x.t24,
            chg24: x.chg24,
            dayOpen: x.dayOpen
          };
        })
      }));
      return;
    }

    if (url.pathname === '/api/log') {
      const pName = url.searchParams.get('profile') || '';
      const sideF = url.searchParams.get('side') || '';
      const from  = Number(url.searchParams.get('from') || 0);
      const limit = Math.min(Number(url.searchParams.get('limit') || 200), 1000);
      let rows = Array.from(logMap.values());
      if (pName) rows = rows.filter(r => r.profile === pName);
      const assetF = url.searchParams.get('asset') || 'ALL';
      if (sideF && sideF !== 'ALL') rows = rows.filter(r => r.side === sideF);
      if (assetF !== 'ALL') rows = rows.filter(r => getAssetType(r.sym) === assetF);
      if (from)  rows = rows.filter(r => r.t0 >= from);
      rows.sort((a, b) => b.t0 - a.t0);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ total: rows.length, data: rows.slice(0, limit) }));
      return;
    }

    if (url.pathname === '/api/stats') {
      const pName = url.searchParams.get('profile') || '';
      const sideF  = url.searchParams.get('side') || 'ALL';
      const assetF = url.searchParams.get('asset') || 'ALL';
      const cost   = Number(url.searchParams.get('cost') ?? 0.2);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      const exitWin = url.searchParams.get('win') || '15m';
      res.end(JSON.stringify(computeStats(pName, cost, sideF, assetF, exitWin)));
      return;
    }

    if (url.pathname === '/api/log.csv') {
      const rows = Array.from(logMap.values()).sort((a, b) => b.t0 - a.t0);
      const header = 'time_utc,profile,thresholds_used,symbol,side,entry,lastPrice,bid1Price,ask1Price,chg0,rv0,t24,mfe,mfeAt_utc,mae,maeAt_utc,m1,m5,candle,m15,h1,h4,day,status';
      const lines = rows.map(r => {
        const th = r.thresholds ? `${r.thresholds.minChg}%/${r.thresholds.minRv}x/${(r.thresholds.minT/1e6).toFixed(1)}M/${r.thresholds.dir}` : '';
        return [
          new Date(r.t0).toISOString(), r.profile, th, r.sym, r.side, r.entry, r.lastPrice, r.bid1Price, r.ask1Price,
          r.chg0.toFixed(4), r.rv0.toFixed(4), r.t24,
          r.mfe.toFixed(4), r.mfeAt ? new Date(r.mfeAt).toISOString() : '',
          r.mae.toFixed(4), r.maeAt ? new Date(r.maeAt).toISOString() : '',
          r.cp.m1 ?? '', r.cp.m5 ?? '', r.cp.candle ?? '', r.cp.m15 ?? '', r.cp.h1 ?? '', r.cp.h4 ?? '', r.cp.day ?? '',
          r.done ? 'done' : 'open'
        ].join(',');
      });
      res.writeHead(200, {
        'Content-Type': 'text/csv; charset=utf-8',
        'Content-Disposition': 'attachment; filename="ignition_log.csv"'
      });
      res.end([header, ...lines].join('\n'));
      return;
    }

    if (url.pathname === '/') {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(`<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Bybit Ignition Detector 24/7</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #0b0e14; color: #e6edf3; padding: 16px; line-height: 1.45; }
    .header { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 10px; background: #151b26; border: 1px solid #283042; border-radius: 12px; padding: 14px 18px; margin-bottom: 14px; }
    h1 { font-size: 1.2rem; color: #58a6ff; }
    .meta { font-size: 0.78rem; color: #8b949e; }
    .tabs { display: flex; gap: 8px; margin-bottom: 14px; flex-wrap: wrap; align-items: center; }
    .tab { background: #151b26; color: #8b949e; border: 1px solid #283042; padding: 7px 14px; border-radius: 8px; cursor: pointer; font-weight: 600; font-size: 0.85rem; }
    .tab.active { background: #1f6feb; color: #fff; border-color: #1f6feb; }
    select, input { background: #151b26; color: #e6edf3; border: 1px solid #283042; padding: 6px 10px; border-radius: 6px; font-size: 0.85rem; }
    .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(260px, 1fr)); gap: 10px; }
    .card { background: #151b26; border: 1px solid #283042; border-radius: 10px; padding: 12px 14px; }
    .top { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; }
    .sym { font-weight: 700; font-size: 1rem; color: #f0f6fc; }
    .tag { font-size: 0.72rem; padding: 2px 8px; border-radius: 12px; font-weight: 700; }
    .ig { background: #238636; color: #fff; }
    .ed { background: #30363d; color: #c9d1d9; }
    .up { color: #3fb950; }
    .dn { color: #f85149; }
    .row { display: flex; justify-content: space-between; font-size: 0.85rem; margin: 6px 0; }
    .row b { display: block; font-size: 0.95rem; }
    .table-wrap { background: #151b26; border: 1px solid #283042; border-radius: 10px; overflow-x: auto; margin-bottom: 16px; }
    table { width: 100%; border-collapse: collapse; font-size: 0.82rem; text-align: left; }
    th { background: #1c2433; padding: 10px 12px; color: #8b949e; border-bottom: 1px solid #283042; }
    td { padding: 9px 12px; border-bottom: 1px solid #1c2433; }
  </style>
</head>
<body>
  <div class="header">
    <div>
      <h1>⚡ Bybit Ignition Detector 24/7</h1>
      <div class="meta" id="st">Loading...</div>
    </div>
    <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap;">
      <select id="prof" onchange="refresh()">
        ${PROFILES.map(p => `<option value="${p.name}">Profile ${p.name} (${p.minChg}% / ${p.minRv}x)</option>`).join('')}
      </select>
      <label class="meta">Cost % <input id="cost" type="number" step="0.05" value="0.2" style="width:64px;" onchange="refresh()"></label>
      <a href="/api/log.csv" style="color:#58a6ff;font-size:0.82rem;text-decoration:none;">CSV</a>
    </div>
  </div>

  <div class="tabs">
    <button class="tab active" id="t-live" onclick="setTab('live')">Live</button>
    <button class="tab" id="t-test" onclick="setTab('test')">Forward test</button>
    <select id="asset" onchange="refresh()" style="margin-left:auto;">
      <option value="ALL">All assets</option>
      <option value="CRYPTO">Crypto only</option>
      <option value="STOCK">Stock/ETF only</option>
    </select>
    <select id="win" onchange="refresh()">
      <option value="1m">1m window</option>
      <option value="5m">5m window</option>
      <option value="15m" selected>15m window</option>
      <option value="30m">30m window</option>
      <option value="1h">1h window</option>
    </select>
    <select id="side" onchange="refresh()">
      <option value="ALL">All sides</option>
      <option value="LONG">Long only</option>
      <option value="SHORT">Short only</option>
    </select>
  </div>

  <div id="view-live" class="grid"></div>
  <div id="view-test" style="display:none;">
    <div class="table-wrap" id="stats-box"></div>
    <div class="table-wrap" id="log-box"></div>
  </div>

  <script>
    let tab = 'live';
    function setTab(t) {
      tab = t;
      document.getElementById('t-live').classList.toggle('active', t === 'live');
      document.getElementById('t-test').classList.toggle('active', t === 'test');
      document.getElementById('view-live').style.display = t === 'live' ? 'grid' : 'none';
      document.getElementById('view-test').style.display = t === 'test' ? 'block' : 'none';
      refresh();
    }
    const fmt = (v) => v === null || v === undefined ? '-' : v === 'x' ? 'missed' : (v >= 0 ? '+' : '') + Number(v).toFixed(2) + '%';
    const cls = (v) => typeof v === 'number' ? (v >= 0 ? 'up' : 'dn') : 'meta';

    async function refresh() {
      const prof = document.getElementById('prof').value;
      try {
        const h = await (await fetch('/health')).json();
        const pc = h.profileCounts ? Object.entries(h.profileCounts).map(([k, v]) => k + ': ' + v.total + ' (' + v.open + ' open)').join(' · ') : '';
        document.getElementById('st').textContent =
          (h.ready ? 'Ready' : 'Booting klines...') + ' · ' + h.coinsTracked + ' coins · ' + pc + ' · Redis: ' + h.redisCommandsToday + '/' + h.redisDailyLimit + ' · Server RAM: ' + h.memoryMb + ' MB / 512 MB';

        const asset = document.getElementById('asset').value;
        if (tab === 'live') {
          const a = await (await fetch('/api/active?profile=' + encodeURIComponent(prof) + '&asset=' + asset)).json();
          const el = document.getElementById('view-live');
          el.innerHTML = a.data.length ? a.data.map(x => \`
            <div class="card">
              <div class="top">
                <span class="sym">\${x.sym.replace('USDT','')} <span class="meta">(\${x.profile})</span></span>
                <div style="display:flex;gap:4px;">
                  \${x.assetType==='STOCK' ? '<span class="tag" style="background:#6e40c9;color:#fff;">STOCK</span>' : ''}
                  \${x.logged ? '<span class="tag" style="background:#1f6feb;color:#fff;">LOGGED</span>' : ''}
                  <span class="tag \${x.state==='IGNITING'?'ig':'ed'}">\${x.state}</span>
                </div>
              </div>
              <div class="row">
                <div>Since open<b class="\${x.chg>=0?'up':'dn'}">\${x.chg>=0?'+':''}\${x.chg.toFixed(2)}%</b></div>
                <div>Volume<b>\${x.rv.toFixed(1)}x</b></div>
                <div>Price<b>\${x.price}</b></div>
              </div>
              <div class="meta">\${x.firstTriggeredAt ? 'First triggered: ' + new Date(x.firstTriggeredAt).toLocaleTimeString() : 'Watching'} · 24h $\${(x.t24/1e6).toFixed(1)}M</div>
            </div>\`).join('') : '<div class="card">No active signals for Profile ' + prof + '.</div>';
        } else {
          const cost = Number(document.getElementById('cost').value || 0.2);
          const side = document.getElementById('side').value;
          const win = document.getElementById('win').value;
          const [st, lg] = await Promise.all([
            fetch('/api/stats?profile=' + encodeURIComponent(prof) + '&side=' + side + '&asset=' + asset + '&win=' + win + '&cost=' + cost).then(r => r.json()),
            fetch('/api/log?profile=' + encodeURIComponent(prof) + '&side=' + side + '&asset=' + asset + '&limit=50').then(r => r.json())
          ]);
          const cps = Object.values(st.checkpoints);
          document.getElementById('stats-box').innerHTML = \`
            <div class="meta" style="padding:8px 12px;border-bottom:1px solid #283042;">Stats: net of \${cost}% cost (greyed out when n &lt; 30)</div>
            <table>
              <tr><th>Checkpoint</th><th>n</th><th>Win %</th><th>Avg (net)</th><th>Median (net)</th></tr>
              \${cps.map(c => \`<tr style="\${c.n<30?'opacity:0.5;':''}"><td>\${c.label}</td><td>\${c.n}</td><td>\${c.winPct!==null?c.winPct.toFixed(0)+'% (n='+c.n+')':'-'}</td><td class="\${cls(c.avg)}">\${fmt(c.avg)}</td><td class="\${cls(c.median)}">\${fmt(c.median)}</td></tr>\`).join('')}
              <tr style="\${st.totalRows<30?'opacity:0.5;':''}"><td colspan="5" class="meta">Rows: \${st.totalRows} · Avg MFE: \${st.avgMfe.toFixed(2)}% · Avg MAE: \${st.avgMae.toFixed(2)}% · Ever &gt; cost: \${st.pctEverAboveCost.toFixed(1)}% (n=\${st.totalRows})</td></tr>
            </table>
            <div class="meta" style="padding:8px 12px;border-top:1px solid #283042;border-bottom:1px solid #283042;">Exit-strategy ranked by net expectancy (\${st.exitWin} window, net of \${cost}% cost; 5s sampling can miss intra-interval spikes)</div>
            <table>
              <tr><th>TP / SL</th><th>n</th><th>Win %</th><th>Avg (net)</th><th>TP / SL / Neither</th></tr>
              \${(st.exitStrategies||[]).map(x => \`<tr style="\${x.n<30?'opacity:0.5;':''}"><td>\${x.label}</td><td>\${x.n}</td><td>\${x.winPct!==null?x.winPct.toFixed(0)+'%':'-'}</td><td class="\${cls(x.avgNet)}">\${fmt(x.avgNet)}</td><td class="meta">\${x.tpPct!==null?x.tpPct.toFixed(0)+'% / '+x.slPct.toFixed(0)+'% / '+x.neitherPct.toFixed(0)+'%':'-'}</td></tr>\`).join('')}
            </table>
            <div class="meta" style="padding:8px 12px;border-top:1px solid #283042;border-bottom:1px solid #283042;">Leverage simulator for top pair (\${st.bestPairLabel || '-'}, approximate liq = 100/lev - 0.5% maint)</div>
            <table>
              <tr><th>Leverage</th><th>n</th><th>Approx Liq</th><th>Liquidated %</th><th>Avg Net Return</th></tr>
              \${(st.leverageSim||[]).map(l => \`<tr style="\${l.n<30?'opacity:0.5;':''}"><td>\${l.lev}x</td><td>\${l.n}</td><td class="meta">\${l.liqDist.toFixed(1)}%</td><td class="dn">\${l.liqPct!==null?l.liqPct.toFixed(1)+'%':'-'}</td><td class="\${cls(l.avgNet)}">\${fmt(l.avgNet)}</td></tr>\`).join('')}
            </table>
            <div class="meta" style="padding:8px 12px;border-top:1px solid #283042;border-bottom:1px solid #283042;">Detection latency: Candle-to-log avg \${st.latency&&st.latency.candleAvgSec!==null?st.latency.candleAvgSec.toFixed(1)+'s (worst '+st.latency.candleMaxSec.toFixed(1)+'s)':'-'} · Refresh-to-log avg \${st.latency&&st.latency.refreshAvgSec!==null?st.latency.refreshAvgSec.toFixed(1)+'s (worst '+st.latency.refreshMaxSec.toFixed(1)+'s)':'-'}</div>
            <div class="meta" style="padding:8px 12px;border-top:1px solid #283042;border-bottom:1px solid #283042;">Profile comparison (\${side}, net of \${cost}% cost)</div>
            <table>
              <tr><th>Profile</th><th>n</th><th>+15m med</th><th>+1h med</th><th>+4h med</th><th>+2% before -1%</th></tr>
              \${(st.profileComparison||[]).map(p => \`<tr style="\${p.n<30?'opacity:0.5;':''}"><td>\${p.name}</td><td>\${p.n}</td><td class="\${cls(p.med15m)}">\${fmt(p.med15m)}</td><td class="\${cls(p.med1h)}">\${fmt(p.med1h)}</td><td class="\${cls(p.med4h)}">\${fmt(p.med4h)}</td><td>\${p.hit2b1!==null?p.hit2b1.toFixed(0)+'% (n='+p.hitN+')':'-'}</td></tr>\`).join('')}
            </table>
            <div class="meta" style="padding:8px 12px;border-top:1px solid #283042;border-bottom:1px solid #283042;">By move at trigger (net of \${cost}% cost)</div>
            <table>
              <tr><th>Move</th><th>n</th><th>+1h Win %</th><th>+15m med</th><th>+1h med</th><th>+4h med</th></tr>
              \${(st.moveBuckets||[]).map(b => \`<tr style="\${b.n<30?'opacity:0.5;':''}"><td>\${b.label}</td><td>\${b.n}</td><td>\${b.h1WinPct!==null?b.h1WinPct.toFixed(0)+'%':'-'}</td><td class="\${cls(b.med15m)}">\${fmt(b.med15m)}</td><td class="\${cls(b.med1h)}">\${fmt(b.med1h)}</td><td class="\${cls(b.med4h)}">\${fmt(b.med4h)}</td></tr>\`).join('')}
            </table>
            <div class="meta" style="padding:8px 12px;border-top:1px solid #283042;border-bottom:1px solid #283042;">By volume multiple at trigger (net of \${cost}% cost)</div>
            <table>
              <tr><th>Volume</th><th>n</th><th>+1h Win %</th><th>+15m med</th><th>+1h med</th><th>+4h med</th></tr>
              \${(st.rvBuckets||[]).map(b => \`<tr style="\${b.n<30?'opacity:0.5;':''}"><td>\${b.label}</td><td>\${b.n}</td><td>\${b.h1WinPct!==null?b.h1WinPct.toFixed(0)+'%':'-'}</td><td class="\${cls(b.med15m)}">\${fmt(b.med15m)}</td><td class="\${cls(b.med1h)}">\${fmt(b.med1h)}</td><td class="\${cls(b.med4h)}">\${fmt(b.med4h)}</td></tr>\`).join('')}
            </table>
            <div class="meta" style="padding:8px 12px;border-top:1px solid #283042;border-bottom:1px solid #283042;">Daily summary (UTC)</div>
            <table>
              <tr><th>UTC Date</th><th>Signals</th><th>+1h Win % (net)</th></tr>
              \${(st.dailySummary||[]).map(d => \`<tr><td>\${d.date}</td><td>\${d.count}</td><td>\${d.h1WinPct!==null?d.h1WinPct.toFixed(0)+'% (n='+d.h1N+')':'-'}</td></tr>\`).join('')}
            </table>\`;
          document.getElementById('log-box').innerHTML = \`
            <div class="meta" style="padding:8px 12px;border-bottom:1px solid #283042;">Log rows: gross returns (before cost)</div>
            <table>
              <tr><th>Time</th><th>Sym</th><th>Side</th><th>Entry</th><th>Live</th><th>MFE</th><th>MAE</th><th>+1m</th><th>+5m</th><th>Candle</th><th>+15m</th><th>+1h</th><th>+4h</th><th>Day</th></tr>
              \${lg.data.map(r => {
                const liveR = r.dir * (r.last / r.entry - 1) * 100;
                return \`<tr>
                  <td class="meta">\${new Date(r.t0).toLocaleTimeString()}</td>
                  <td class="sym">\${r.sym.replace('USDT','')}</td>
                  <td class="\${r.dir===1?'up':'dn'}">\${r.side}</td>
                  <td>\${r.entry}</td>
                  <td class="\${cls(liveR)}">\${fmt(liveR)}</td>
                  <td class="up">\${fmt(r.mfe)}</td>
                  <td class="dn">\${fmt(r.mae)}</td>
                  <td class="\${cls(r.cp.m1)}">\${fmt(r.cp.m1)}</td>
                  <td class="\${cls(r.cp.m5)}">\${fmt(r.cp.m5)}</td>
                  <td class="\${cls(r.cp.candle)}">\${fmt(r.cp.candle)}</td>
                  <td class="\${cls(r.cp.m15)}">\${fmt(r.cp.m15)}</td>
                  <td class="\${cls(r.cp.h1)}">\${fmt(r.cp.h1)}</td>
                  <td class="\${cls(r.cp.h4)}">\${fmt(r.cp.h4)}</td>
                  <td class="\${cls(r.cp.day)}">\${fmt(r.cp.day)}</td>
                </tr>\`;
              }).join('')}
            </table>\`;
        }
      } catch (e) { console.error(e); }
    }
    setInterval(refresh, 2000);
    refresh();
  </script>
</body>
</html>`);
      return;
    }

    res.writeHead(404); res.end();
  });

  server.listen(PORT, async () => {
    console.log(`[${iso()}] 🚀 Bybit Ignition Detector started on port ${PORT}`);
    await loadFromRedis();
    await fetchTickers();
    await refreshKlines(false);
    firstDone = true;

    // Mark already-ignited coins on boot as seen (never backfill)
    for (const p of PROFILES) {
      detect(computeProfile(p), p, true);
    }
    console.log(`[${iso()}] ✅ Boot complete. ${syms.length} coins, ${seen.size} seen keys.`);

    setInterval(run5sLoop, 5000);
    setInterval(() => refreshKlines(true), 20000);
    setInterval(() => refreshKlines(false), 5 * 60000);

    if (SELF_URL) {
      setInterval(async () => { try { await fetch(`${SELF_URL}/health`); } catch {} }, 10 * 60000);
    }
  });
}
