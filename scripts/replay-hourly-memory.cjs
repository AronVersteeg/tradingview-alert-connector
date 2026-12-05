'use strict';

// Local, synthetic-liquidity replay. No app startup, credentials, exchange writes or network.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const v8 = require('node:v8');
const { performance } = require('node:perf_hooks');
const { setTimeout: sleep } = require('node:timers/promises');
const root = path.resolve(process.argv[2] || path.join(__dirname, '..'));
const profile = process.argv[3] || 'normal';
const baselineTarget = Number(process.argv[4] || (profile === 'slow' ? 240 : 215));
const cycles = Number(process.argv[5] || 3);
assert(['normal', 'slow'].includes(profile) && baselineTarget >= 100 && baselineTarget <= 260 && cycles > 0);
assert(global.gc, 'Use --expose-gc --max-old-space-size=307 --max-semi-space-size=1');

const print = console.log;
let networkAttempts = 0, orderAttempts = 0;
const blocked = () => { networkAttempts++; throw new Error('Offline replay blocked an unexpected network call'); };
for (const name of ['node:http','node:https']) {
  require(name).request = blocked;
  require(name).get = blocked;
}
require('node:net').Socket.prototype.connect = blocked;
require('node:tls').connect = blocked;
global.fetch = blocked;
for (const k of Object.keys(process.env)) {
  if (!['Path', 'PATH', 'SystemRoot', 'WINDIR', 'TEMP', 'TMP', 'USERPROFILE', 'HOME'].includes(k)) delete process.env[k];
}
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'public-v2-hour-replay-'));
process.chdir(tmp);
process.env.DECENTRALIZED_DOM_HISTORY_DIR = path.join(tmp, 'dom');
process.env.OPEN_LIQUIDITY_V2_PURPLE_TRIGGER_EMAIL_ENABLED = 'false';
process.env.DECENTRADER_DELAY_ENTRY_MODEL_ENABLED = 'false';
process.env.COINGLASS_WHALE_LEVELS_ENABLED = 'false';

const H = 3600000, MiB = 1048576, initial = Date.parse('2026-12-04T10:00:02Z');
let clock = initial;
const NativeDate = Date;
global.Date = class extends NativeDate {
  constructor(...args) { super(...(args.length ? args : [clock])); }
  static now() { return clock; }
};
const origTimeout = setTimeout;
global.setTimeout = (cb, ms, ...args) => origTimeout(cb, ms === 10_000 ? 50 : ms, ...args);
let peakHeap = 0, peakRss = 0;
function measure() {
  const m = process.memoryUsage();
  peakHeap = Math.max(peakHeap, m.heapUsed / MiB);
  peakRss = Math.max(peakRss, m.rss / MiB);
  return m.heapUsed / MiB;
}
const maxima = setInterval(measure, 4);
maxima.unref();
console.log = () => { measure(); };
console.warn = () => { measure(); };
const errorLog = console.error;
console.error = (title, fields) => {
  measure();
  if (!String(title).includes('Spot ATR entry check failed')) errorLog(title, fields);
};
const service = p => require(path.join(root, 'dist', 'services', p));
const binance = service('binanceHttp'), dydx = service('decentraderGapMonitor');
const candles = service('binanceSpotChart'), entry = service('greenLineEntry');
const archive = service('liquidityObservationArchive');
const replicas = service('openLiquidityV2Replica'), monitors = service('openLiquidityV2EthTradeMonitor');
const collectors = Object.values(replicas).filter(x => x instanceof replicas.OpenLiquidityV2ReplicaCollector);
const checkers = Object.values(monitors).filter(x => x instanceof monitors.OpenLiquidityV2EthTradeMonitor &&
  x.config.refreshLatestClosedHour);
const selected = new Set(['BTC','ETH','ZEC','CRV']);
const orderClient = { placeOrder() { orderAttempts++; throw new Error('Offline should not reach order placement'); } };
for (const monitor of checkers) {
  const { config } = monitor, active = selected.has(config.asset);
  process.env[config.stateFileEnv] = path.join(tmp, config.asset + '-state.json');
  process.env[`${config.asset}_ENTRY_MODE`] = active ? 'atr' : 'off';
  fs.writeFileSync(process.env[config.stateFileEnv], JSON.stringify({ gapDailyEntry: {
    activatedAt: new Date(clock + 1).toISOString()
  } }));
  monitor.configureTradeExecutor(orderClient);
  // Force a deterministic candidate on the ATR path; the replica and candle guard stay real.
  monitor.latestSpotIntrusions = (payload, close) => {
    assert.equal(payload.frames.at(-1)?.startedAtMs, close - H);
    return [{ timestamp: new Date(close - H).toISOString().slice(0,19).replace('T', ' '), direction:'long' }];
  };
}
const feed = Object.fromEntries(Object.values(candles).filter(x => x instanceof candles.BinanceSpotChartFeed)
  .map(x => [x.symbol, x]));
const selectedReads = { score: 0, stale: 0, indexer: 0 };
const basePrices = {BTCUSDT:80000,ETHUSDT:3000,ZECUSDT:400,SOLUSDT:160,INJUSDT:23,
  WLDUSDT:2,IMXUSDT:1.5,CRVUSDT:.7,ARBUSDT:.8,XAUUSDT:3700,PAXGUSDT:3700,XAGUSDT:34};
const currentHour = () => Math.floor(clock / H) * H;
function rawRow(symbol, t) {
  const i = t / H, base = basePrices[symbol];
  assert(base, 'Unexpected symbol ' + symbol);
  const open = Number((base * (1 + .21 * Math.sin(i / 240) + .015 * Math.sin(i / 11))).toFixed(4));
  const close = +(open + base * .0003).toFixed(4);
  return [t, open, +(close + base * .001).toFixed(4), +(open - base * .001).toFixed(4), close, 12, t + H - 1, 1500];
}
let delayed = new Set(), holdFor = 0;
binance.binanceGet = async (url, opts) => {
  const p = opts.params;
  assert.equal(p.interval, '1h');
  assert(url.includes('binance.com/'));
  const latest = p.startTime === undefined && p.endTime === undefined;
  const cycleHour = currentHour();
  // Delayed provider returns one stale BTC page per cycle. It cannot authorize ATR evaluation.
  const stale = profile === 'slow' && holdFor > 0 && latest && p.symbol === 'BTCUSDT' && !delayed.has(cycleHour);
  if (stale) { delayed.add(cycleHour); selectedReads.stale++; }
  const offset = Object.keys(basePrices).indexOf(p.symbol);
  await sleep(stale ? 125 : holdFor ? 4 * offset : 0);
  const last = stale ? cycleHour - 2*H : Math.floor((p.endTime ?? clock) / H) * H;
  const from = p.startTime ?? last - (p.limit - 1) * H;
  return { data: Array.from({ length: Math.max(0, Math.min(p.limit, (last - from) / H + 1)) },
    (_,i) => rawRow(p.symbol, from + i * H)) };
};
entry.readGreenLineSignal = async (market, payload, intrusions, observe) => {
  selectedReads.score++;
  const page = await feed[market.replace('-USD','USDT')].page();
  const last = payload.frames.at(-1), prior = payload.frames.at(-2);
  const gaps = payload.gaps.slice();
  gaps[gaps.length-2] = { left:.99 * Math.min(prior.close,last.close), right:Math.max(prior.close,last.close)*1.01 };
  // A candidate with the real confirmed-hour identity but a sub-threshold body.
  if (last.close > prior.close) gaps[gaps.length-2].right = (last.close+prior.close)/2;
  else {
    gaps[gaps.length-2].left = (last.close+prior.close)/2;
    intrusions = [{ ...intrusions[0], direction:'short' }];
  }
  const s = entry.evaluateGreenLineSignal(market, {...payload,gaps},intrusions,page,clock);
  observe?.(s);
  return s;
};
dydx.fetchDydxHourlyCandlesForMarket = async market => {
  selectedReads.indexer++;
  await sleep(holdFor ? 25 : 0);
  const last = currentHour()-H;
  return Array.from({length:1000},(_,i) => {
    const hr = last-(999-i)*H;
    const [,o,h,l,c] = rawRow(market.replace('-USD','USDT'),hr);
    return {ticker:market,resolution:'1HOUR',startedAt:new Date(hr).toISOString(),open:o,high:h,low:l,close:c,trades:100};
  });
};
const capture = archive.archiveSourceCandles;
let captures = 0, archiveRows = 0;
archive.archiveSourceCandles = (destination, rows, observedAt) => {
  captures++;
  archiveRows += rows.length;
  const result = capture(destination,rows,observedAt);
  measure();
  return result.finally(measure);
};

async function drain() {
  // Stop only the local test objects, flushing the existing pending persistence timer.
  collectors.forEach(collector => collector.stop());
  await Promise.all(collectors.map(c => c.persistencePromise));
}
async function main() {
  await Promise.all(collectors.map(c=>c.refresh()));
  await drain();
  global.gc();
  const warm = measure(), initialSourceRows = archiveRows;
  const padding = [];
  while (process.memoryUsage().heapUsed / MiB < baselineTarget) padding.push(new Array(65536).fill(0));
  global.gc();
  const atStart = measure(), results = [];
  for (let i=0;i<cycles;i++) {
    clock += H;
    const counters = {...selectedReads, captures, archiveRows};
    peakHeap = peakRss = 0;
    const startHeap = measure(), real = performance.now();
    holdFor = 1;
    const jobs = await Promise.all([
      ...checkers.map(m => m.check()),
      ...collectors.filter(c => !checkers.some(m=>m.collector===c)).map(c=>c.refreshForLatestClosedHour())
    ]);
    assert(jobs.slice(0,checkers.length).every(x=>x.ok && !x.tradePlaced), 'Mocked checks must never place a trade');
    let atrChecks = jobs.filter(x=>x?.gapDailyEntry?.outcome==='ATR_BELOW_THRESHOLD').length;
    if (profile === 'slow') {
      const index = checkers.findIndex(x=>x.config.asset==='BTC');
      assert(jobs[index].gapDailyEntryPending && jobs[index].gapDailyEntry?.outcome==='ERROR', 'BTC stale data must block entry');
      clock += 16_000; // retry within the existing freshness window, after both caches expire
      const retry=await checkers[index].check();
      assert(retry.ok && !retry.tradePlaced && !retry.gapDailyEntryPending, 'Fresh retry must clear pending state');
      if(retry.gapDailyEntry?.outcome==='ATR_BELOW_THRESHOLD')atrChecks++;
    }
    assert(atrChecks > 0, 'Fixture did not exercise the ATR gate');
    const afterChecksMs = Math.round(performance.now()-real);
    await drain();
    const heapBeforeGc = measure();
    global.gc();
    results.push({hour:new Date(currentHour()).toISOString(), before:startHeap, peakHeap, peakRss, heapBeforeGc,
      retainedAfterGc:measure(), afterChecksMs, totalMs:Math.round(performance.now()-real), atrChecks,
      archiveRows:archiveRows-counters.archiveRows, captures:captures-counters.captures,
      providerRowsScored:selectedReads.score-counters.score, indexerCalls:selectedReads.indexer-counters.indexer });
    print(JSON.stringify({ kind:'hour', profile, ...results.at(-1) }));
  }
  assert.equal(networkAttempts,0);
  assert.equal(orderAttempts,0);
  print(JSON.stringify({kind:'done',profile,node:process.version,limit:v8.getHeapStatistics().heap_size_limit/MiB,
    coldSourceRows:initialSourceRows,warm,atStart,paddingSegments:padding.length,networkAttempts,orderAttempts,tmp}));
  checkers.forEach(m=>m.stop());
  collectors.forEach(c=>c.observationArchive().close());
}
main().catch(error=>{ errorLog(error); process.exitCode=1; }).finally(()=>{ clearInterval(maxima); });
