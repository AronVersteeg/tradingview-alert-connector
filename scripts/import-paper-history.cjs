// Offline conversion of the two independently replayed Zone datasets. No exchange requests.
const fs = require('node:fs');
const path = require('node:path');
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const base = path.resolve(process.argv[2]);
const rolling = path.join(base, '_rolling-retest-20261209');
const phases = path.join(base, 'zones-dydx-20261214');
const output = path.resolve(__dirname, '../research-data');
const read = file => JSON.parse(fs.readFileSync(file, 'utf8').replace(/^\uFEFF/, ''));
const write = (file, data) => fs.writeFileSync(file, JSON.stringify(data) + '\n');
const markets = ['DOGE-USD', 'PEPE-USD'];
const H = 3600000;
const temp = fs.mkdtempSync(path.join(require('node:os').tmpdir(), 'paper-zones-'));
execFileSync(process.execPath, [path.join(phases, 'phase-export-zone-button.cjs'), ...markets],
  { env: { ...process.env, ZONE_BTN_OUTPUT: temp }, stdio: 'inherit' });
require(path.join(rolling, 'replay/node_modules/ts-node')).register({
  project: path.join(rolling, 'replay/tsconfig.json'), transpileOnly: true
});
const { offlineSeries } = require(path.join(rolling, 'offline.cjs'));
const { priorSpotAtr } = require(path.join(rolling, 'replay/src/services/atrEntry'));
async function convert(market) {
  const asset = market.split('-')[0];
  const name = asset.toLowerCase();
  const { step, scale, series: [green, purple] } = await offlineSeries(market);
  const { rows, context: { from, through, signals, yellows } } = green;
  const model = 'binance-spot-' + name + '-liquidation-cohorts-v2.1';
  const header = { version: 1, market, model, from, through };
  const zone = read(path.join(temp, name + '.json'));
  assert.equal(zone.market, market);
  assert.equal(zone.from, from);
  assert.equal(zone.through, through);
  const raw = read(path.join(rolling, 'offline-input', asset + '.json'));
  const spot = new Map(raw.spot.map(([startedAtMs,,open,high,low,close]) => [startedAtMs, {startedAtMs,open,high,low,close}]));
  const dydxFrom = Date.parse(rows[0].timestamp);
  const dydx = Array((through - dydxFrom) / H).fill(null);
  for (const row of rows) {
    const i = (Date.parse(row.timestamp) - dydxFrom) / H;
    if (i < dydx.length) dydx[i] = [row.openRef, row.highRef, row.lowRef, row.closeRef];
  }
  const put = (suffix, data) => write(path.join(output, name + '-' + suffix + '.json'), data);
  put('green-retest-history', { ...header, priceStepUsd: step, cohortWindowHours: 8760, dydxFrom, dydx,
    greens: signals.map(s => [s.closedAt*1000,s.direction,s.edge,s.close]), yellows: yellows.map(y => [y.at,y.direction]) });
  put('purple-retest-signals', { ...header, entries: purple.context.signals.map(s => [s.closedAt*1000,s.dailyLevels]) });
  put('atr-retest-ranges', { ...header, ranges: signals.map(s => [s.closedAt*1000, priorSpotAtr(spot,s.time*1000)]) });
  put('retest-funding', read(path.join(rolling, 'offline-funding', market + '.json')));
  write(path.join(output, 'retest-zones', name + '.json'), { ...zone, model });
  console.log(market, step, scale, from, through, dydx.length, signals.length, zone.phases.length);
}
(async () => { for (const market of markets) await convert(market); })().catch(e => { console.error(e); process.exitCode = 1; });
