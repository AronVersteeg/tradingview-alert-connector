import fs from 'fs';
import os from 'os';
import path from 'path';
import { readSpotZoneGeometry } from '../src/services/spotZoneGeometry';
import { ReplicaGapArchive } from '../src/services/replicaGapArchive';

const { buildSpotZones, buildGapBoxes } = require('../public/btc-spot-chart/gap-boxes.js');
const H = 3600, end = Date.parse('2026-12-17T09:00:00Z') / 1000;
let directory: string;
beforeEach(() => { directory = fs.mkdtempSync(path.join(os.tmpdir(), 'spot-geometry-')); });
afterEach(() => { fs.rmSync(directory, { recursive: true, force: true }); });

test.each(['BTC', 'ETH', 'ZEC', 'DOGE'])('%s: pre-November fills without changing the last 500 hours', async asset => {
  const symbol = asset + 'USDT', venue = 'Binance Spot';
  const geometry = await readSpotZoneGeometry(asset + '-USD', directory, end * 1000);
  expect(geometry?.boxes[0][0]).toBe(end - 12000 * H);
  const candles = Array.from({ length: 2400 }, (_, i) => ({ time: end + (i - 2400) * H, closed: true, close: 100 }));
  const gaps = buildGapBoxes({ symbol, venue, modelVersion: geometry?.modelVersion,
    records: candles.slice(-500).map(({ time }) => ({ candleTime: time, availableAt: time + H, lower: 99, upper: 101 }))
  }, end * 1000, symbol);
  const source = { symbol, venue, from: candles[0].time * 1000, through: end * 1000,
    purples: [{ closedAt: candles[1].time, direction: 'short', close: 100 }] };
  const fractals = { symbol, venue, evaluatedThrough: new Date(end * 1000).toISOString(), levels: [] };
  const build = (g?: any) => buildSpotZones({ ...source, geometry: g }, fractals, candles, gaps, end * 1000, symbol);
  const original = build(), extended = build(geometry);
  expect(extended.zones[0].fromTime).toBe(candles[1].time);
  expect(extended.zones.at(-2).toTime).toBe(gaps.coverageFrom);
  expect(extended.zones.at(-1)).toEqual(original.zones[0]);
  expect(extended.phase).toBe(original.phase);
  expect(build({ ...geometry, symbol: 'WRONG' })).toEqual(original);
  expect(build({ ...geometry, modelVersion: 'wrong' })).toEqual(original);
  expect(gaps.boxes).toHaveLength(1);
});

test('verified disk continuation preserves missing hours and refuses a damaged month', async () => {
  const writer = new ReplicaGapArchive();
  const identity = { market: 'BTC-USD', symbol: 'BTCUSDT', modelVersion: 'binance-spot-liquidation-cohorts-v2.4' };
  const since = (i: number) => new Date((end + H * i) * 1000).toISOString();
  const frame = (i: number, right: number) => ({ effectiveAt: since(i), observedAt: since(i + 1), referencePrice: 64000,
    open: 64000, high: 65000, low: 63000, close: 64000, sourceHours: 8760, gap: { left: 61000, right } });
  try {
    await writer.append(directory, identity, [frame(1, 70000), frame(3, 71000)]);
    await writer.append(directory, identity, [frame(1, 77777)]);
    const read = () => readSpotZoneGeometry(identity.market, directory, (end + 700 * H) * 1000);
    expect((await read())?.boxes.slice(-2)).toEqual([[end + H * 2, end + H * 3, 61000, 70000],
      [end + H * 4, end + H * 5, 61000, 71000]]);
    fs.appendFileSync(path.join(directory, 'gap-observations', identity.modelVersion + '-2026-12.jsonl'), '{');
    const invalid = await read();
    expect(invalid?.archiveError).toBe(true);
    expect(invalid?.boxes.at(-1)?.[1]).toBe(end + H);
  } finally { writer.close(); }
});
