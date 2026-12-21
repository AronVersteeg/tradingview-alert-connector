// Offline only. Generate display geometry, never entry signals or observed evidence.
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const assert = require('node:assert/strict');
require('ts-node/register/transpile-only');
const { IncrementalReplicaReplay } = require('../src/services/openLiquidityV2Replica');
const { PURPLE_LINE_SETUPS } = require('../src/services/purpleLineSetup');
const H = 3600000, warmup = 8760;
const [input, from, until, ...assets] = process.argv.slice(2);
const first = Date.parse(from), end = Date.parse(until), start = first - warmup * H;
assert(first % H === 0 && end % H === 0 && first < end && end <= Date.now() && assets.length);

async function generate(asset) {
  assert(['BTC', 'ETH', 'ZEC', 'DOGE'].includes(asset));
  const market = asset + '-USD';
  const { symbol, priceStepUsd, modelVersion } = PURPLE_LINE_SETUPS[market];
  const saved = JSON.parse(fs.readFileSync(path.join(input, asset === 'DOGE' ? 'offline-input' : 'input', asset + '.json'), 'utf8'));
  assert(saved.ticker === market && saved.symbol === symbol && saved.through >= end);
  const rows = saved.spot.filter(r => r[0] >= start && r[0] < end);
  assert(rows.length && rows.at(-1)[0] === end - H);
  // Fill only the missing prefix, checking the seam against the saved Spot series.
  const endpoint = 'https://api.binance.com/api/v3/klines';
  const prefix = [];
  if (rows[0][0] > start) {
    for (let cursor = start; cursor <= rows[0][0]; cursor += 1000 * H) {
      const url = new URL(endpoint);
      url.search = new URLSearchParams({ symbol, interval: '1h', startTime: cursor, endTime: rows[0][0] + H - 1, limit: 1000 });
      const response = await fetch(url, { signal: AbortSignal.timeout(30000) });
      assert(response.ok, 'Binance ' + response.status);
      for (const r of await response.json()) prefix.push([r[0], r[6], +r[1], +r[2], +r[3], +r[4]]);
    }
    assert.deepEqual(prefix.pop(), rows[0]);
  }
  const candles = prefix.concat(rows).map(([timestampMs, closeTimeMs, open, high, low, close], i) => {
    assert(timestampMs === start + H * i && closeTimeMs === timestampMs + H - 1 &&
      [open, high, low, close].every(n => Number.isFinite(n) && n > 0) && low <= Math.min(open, close) && high >= Math.max(open, close));
    return { timestampMs, closeTimeMs, open, high, low, close };
  });
  const replay = await IncrementalReplicaReplay.create(candles.slice(0, warmup), { priceStepUsd, frameLimit: 1, cohortWindowHours: warmup });
  const runs = [];
  for (const c of candles.slice(warmup)) {
    const { gap } = replay.append(c);
    const lower = gap?.left ?? null, upper = gap?.right ?? null;
    const previous = runs.at(-1);
    if (previous && lower === previous[1] && upper === previous[2]) previous[0]++;
    else runs.push([1, lower, upper]);
  }
  const data = { version: 1, market, symbol, modelVersion, priceStepUsd, venue: 'Binance Spot',
    from: first / 1000, until: end / 1000, accuracy: 'causal-model-replay', warmup,
    sha256: crypto.createHash('sha256').update(JSON.stringify(candles)).digest('hex'), runs };
  fs.writeFileSync(path.join(__dirname, '../research-data', asset.toLowerCase() + '-zone-gaps.json'), JSON.stringify(data) + '\n');
  console.log(asset, candles.length - warmup, 'closed hours;', runs.length, 'runs');
}
(async () => { for (const asset of assets) await generate(asset); })().catch(e => { console.error(e.message); process.exitCode = 1; });
