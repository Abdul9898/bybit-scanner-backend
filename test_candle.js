const assert = require('assert');
const { vote, dropForming, verdict, calcPnl } = require('./candle.js');

const toCandles = arr => arr.map(([h, l], i) => ({ t: i * 60000, h, l }));

// Section 4: Signal test vectors
const longVec = toCandles([[10,8],[11,9],[14,10],[12,9.5],[11.5,9],[12,7],[13,9],[13.5,10],[17,11],[15,10.5],[14.5,10],[15,8],[16,10],[16.5,11]]);
assert.strictEqual(vote(longVec), 'LONG');
console.log('PASS: Section 4 LONG vector -> LONG');

const shortVec = toCandles([[18,15],[19,16],[22,17],[20,16],[19,15],[18,11],[19,14],[19.5,15],[20,16],[18,14],[17,13],[16,8],[17,12],[17.5,13]]);
assert.strictEqual(vote(shortVec), 'SHORT');
console.log('PASS: Section 4 SHORT vector -> SHORT');

const neutralVec = toCandles([[10,8],[11,9],[14,10],[12,9.5],[11.5,9],[12,7],[13,9],[13.5,10],[12,11],[13,10.5],[12.5,10],[13,8.5],[12,10],[12.5,11]]);
assert.strictEqual(vote(neutralVec), 'N');
console.log('PASS: Section 4 NEUTRAL vector -> N');

const fewSwings = toCandles([[10,8],[11,9],[14,10],[12,9.5],[11.5,9]]);
assert.strictEqual(vote(fewSwings), 'N');
console.log('PASS: Fewer than 2 swings -> N');

const dropped = dropForming([{ t: 0, h: 10, l: 8 }, { t: 60000, h: 12, l: 9 }], 60000, 90000);
assert.strictEqual(dropped.length, 1);
console.log('PASS: Still-forming last candle is dropped');

// Section 6: Paper bot test vectors
const fee = 0.11;
const tLong = { dir: 'LONG', entry: 100, tp: 102, sl: 98, notional: 100, tpUsd: 2, slUsd: 2, fee };

const v1 = verdict(tLong, [{ h: 110, l: 100 }], null);
assert.deepStrictEqual(v1, { st: 'TP', exit: 102 });
assert.strictEqual(calcPnl(tLong, v1.st, v1.exit), 1.89);
console.log('PASS: Section 6 LONG TP -> pnl +1.89');

const v2 = verdict(tLong, [{ h: 103, l: 97 }], null);
assert.deepStrictEqual(v2, { st: 'SL', exit: 98 });
assert.strictEqual(calcPnl(tLong, v2.st, v2.exit), -2.11);
console.log('PASS: Section 6 same-candle SL-first -> pnl -2.11');

const tShort = { dir: 'SHORT', entry: 100, tp: 98, sl: 102, notional: 100, tpUsd: 2, slUsd: 2, fee };
const v3 = verdict(tShort, [{ h: 100.5, l: 97 }], null);
assert.deepStrictEqual(v3, { st: 'TP', exit: 98 });
assert.strictEqual(calcPnl(tShort, v3.st, v3.exit), 1.89);
console.log('PASS: Section 6 SHORT TP -> pnl +1.89');

assert.strictEqual(calcPnl(tLong, 'TIMEOUT', 100.5), 0.39);
console.log('PASS: Section 6 TIMEOUT LONG -> pnl +0.39');
