import fs from 'fs';
import os from 'os';
import path from 'path';
import { SpotZoneSwitch } from '../src/services/spotZoneSwitch';
import { PURPLE_LINE_SETUPS } from '../src/services/purpleLineSetup';
import { binanceSpotChartFeed } from '../src/services/binanceSpotChart';
import * as daily from '../src/services/ethGapDailyEntry';
import * as green from '../src/services/greenLineEntry';
import * as replay from '../src/research/purpleRetest';
import { spotZoneMarkets } from '../src/services/btcZoneEntryFilter';

const H = 3600000, pivot = Date.UTC(2026, 11, 8), confirmation = pivot + 72 * H;
const t = confirmation - H;
const iso = (time: number) => new Date(time).toISOString();
const candle = (at: number) => ({ time: at / 1000, closed: true, open: 100, close: 100,
  low: 98, high: at === pivot + 6 * H ? 110 : 102, startedAtMs: at, t: iso(at).slice(0, 19).replace('T', ' ') });
function payload(close: number, market = 'BTC-USD') {
  const { symbol, priceStepUsd, modelVersion } = PURPLE_LINE_SETUPS[market];
  return { source: { market, sourceStatuses: [{ name: 'Binance Spot ' + symbol + ' 1H', ok: true }] },
    quality: { priceStepUsd, causalModel: true }, modelVersion,
    frames: [candle(close - 2 * H), candle(close - H)], gaps: [{ left: 80, right: 120 }, { left: 80, right: 120 }],
    zoneSeed: [], zoneDeltas: [[], []] };
}
const makePurple = (close: number) => ({ closedAt: close / 1000, time: (close - H) / 1000,
  direction: 'long', close: 100, setup: 'purple-green-trail', dailyLevels: [], gap: { lower: 80, upper: 95 } } as any);
let dir: string, file: string;
function boot() { return new SpotZoneSwitch('BTC-USD', file); }
beforeEach(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'spot-zone-'));
  file = path.join(dir, 'checkpoint.json');
  jest.spyOn(console, 'log').mockImplementation(() => {});
  jest.spyOn(replay, 'recentPurpleRetest').mockImplementation(async context => ({
    ...context, signals: [makePurple(pivot + H)]
  }));
  jest.spyOn(binanceSpotChartFeed, 'page').mockResolvedValue({ symbol: 'BTCUSDT', venue: 'Binance Spot', interval: '1h',
    candles: Array.from({ length: 100 }, (_, i) => candle(pivot + i * H)) } as any);
  jest.spyOn(daily, 'readSpotDailyFractals').mockResolvedValue({ market: 'BTC-USD', symbol: 'BTCUSDT',
    venue: 'Binance Spot', interval: '1d', latestClosedCandleAt: iso(confirmation - 1),
    records: [{ type: 'HIGH', priceExact: '110', confirmedAt: iso(confirmation - 1), pivotAt: iso(pivot) }] } as any);
});
afterEach(() => {
  jest.useRealTimers();
  jest.restoreAllMocks();
  fs.rmSync(dir, { recursive: true, force: true });
});

test('real Spot evaluator: a closed gap + Daily + intrusion starts impulse without the chart or a second history scan', async () => {
  const zone = boot();
  await zone.advance(confirmation, payload(confirmation), []);
  const close = confirmation + H;
  jest.useFakeTimers().setSystemTime(close + 5000);
  const input = payload(close);
  const last = input.frames[1];
  last.high = 127;
  last.close = 125;
  const alerts = [{ timestamp: last.t, direction: 'long' }];
  const candles = [...Array.from({ length: 998 }, (_, i) => candle(close - (999 - i) * H)), last];
  const page = { symbol: 'BTCUSDT', interval: '1h', venue: 'Binance Spot', candles };
  jest.mocked(binanceSpotChartFeed.page).mockResolvedValueOnce({ ...page, candles: candles.slice(1) } as any)
    .mockResolvedValue(page as any);
  await expect(zone.advance(close, input, alerts)).rejects.toThrow('Incomplete Spot history');
  await expect(zone.advance(close, input, alerts)).resolves.toMatchObject({
    before: 'correction', phase: 'impulse', purple: { direction: 'long', close: 125 }
  });
  expect(replay.recentPurpleRetest).toHaveBeenCalledTimes(1);
});

test('independent Daily confirmation without an intrusion, then Purple retry and restart use the original decision', async () => {
  const zone = boot();
  expect(zone.status(t).phase).toBe('unknown');
  expect((await zone.advance(t, payload(t), [])).phase).toBe('impulse');
  expect(zone.status(confirmation).phase).toBe('unknown');
  expect(await zone.advance(confirmation, payload(confirmation), [])).toMatchObject({
    before: 'correction', phase: 'correction', changedAt: confirmation, foundation: { price: 110 }
  });
  const close = confirmation + H;
  const read = jest.spyOn(green, 'readPurpleGapBreakSignal').mockResolvedValue(makePurple(close));
  const signal = [{ timestamp: candle(confirmation).t, direction: 'long' }];
  for (const monitor of [zone, zone, boot()]) {
    expect(await monitor.advance(close, payload(close), signal)).toMatchObject({
      before: 'correction', phase: 'impulse', changedAt: close, purple: makePurple(close)
    });
    expect(monitor.status(close)).toMatchObject({ phase: 'impulse', decisionPhase: 'correction' });
  }
  expect(read).toHaveBeenCalledTimes(1);
  read.mockResolvedValue(makePurple(close + H));
  const restarted = boot();
  expect(await restarted.advance(close + H, payload(close + H), [{ direction: 'long' }])).toMatchObject({
    before: 'impulse', phase: 'impulse', changedAt: close, anchor: { closedAt: (close + H) / 1000 }
  });
  await restarted.advance(close + 2 * H, payload(close + 2 * H), []);
  expect(replay.recentPurpleRetest).toHaveBeenCalledTimes(1);
  expect(daily.readSpotDailyFractals).toHaveBeenCalledTimes(2);
});

test('no stale carry, no advance through a hole; only verified recovery restores availability', async () => {
  const zone = boot();
  await zone.advance(t, payload(t), []);
  const broken = payload(t + 2 * H);
  broken.frames[0] = candle(t - H);
  await expect(zone.advance(t + 2 * H, broken, [])).rejects.toThrow('consecutive');
  expect(zone.status(t + 2 * H).phase).toBe('unknown');
  jest.mocked(replay.recentPurpleRetest).mockRejectedValueOnce(new Error('missing history'));
  await expect(zone.advance(t + 2 * H, payload(t + 2 * H), [])).rejects.toThrow('missing history');
  expect(zone.status(t + 2 * H).phase).toBe('unknown');
  expect((await zone.advance(t + 2 * H, payload(t + 2 * H), [])).phase).toBe('correction');
  const revision = payload(t + 2 * H);
  revision.frames[1].close++;
  await expect(zone.advance(t + 2 * H, revision, [])).rejects.toThrow('changed');
  expect(zone.status(t + 2 * H).phase).toBe('unknown');
});

test('a stale Daily cannot flip the zone; same hour is retryable', async () => {
  const zone = boot();
  await zone.advance(t, payload(t), []);
  jest.mocked(daily.readSpotDailyFractals).mockResolvedValueOnce({ stale: true } as any);
  await expect(zone.advance(confirmation, payload(confirmation), [])).rejects.toThrow('verified Spot Daily');
  expect(zone.status(confirmation).phase).toBe('unknown');
  expect((await zone.advance(confirmation, payload(confirmation), [])).phase).toBe('correction');
});

test('a short restart bridges midnight, rejects a missing intermediate hour and avoids full Purple replay', async () => {
  await boot().advance(t, payload(t), []);
  const zone = boot();
  const close = t + 3 * H;
  const input = payload(close);
  input.frames.unshift(candle(t - H));
  input.gaps.unshift(input.gaps[0]);
  input.zoneDeltas.unshift([]);
  await expect(zone.advance(close, input, [])).rejects.toThrow('Incomplete');
  input.frames.splice(1, 0, candle(t));
  input.gaps.unshift(input.gaps[0]);
  input.zoneDeltas.unshift([]);
  await expect(zone.advance(close, input, [])).resolves.toMatchObject({
    phase: 'correction', before: 'correction', changedAt: confirmation
  });
  expect(replay.recentPurpleRetest).toHaveBeenCalledTimes(1);
});

test('a Daily confirmed on the Purple close is applied before the new anchor, including on restart', async () => {
  const zone = boot();
  await zone.advance(t, payload(t), []);
  jest.spyOn(green, 'readPurpleGapBreakSignal').mockResolvedValue(makePurple(confirmation));
  const alerts = [{ timestamp: candle(t).t, direction: 'long' }];
  for (const monitor of [zone, boot()]) {
    await expect(monitor.advance(confirmation, payload(confirmation), alerts)).resolves.toMatchObject({
      before: 'correction', phase: 'impulse', changedAt: confirmation
    });
  }
});

test('missing intrusion data does not silently advance the switch', async () => {
  const zone = boot();
  await zone.advance(t, payload(t), []);
  await expect(zone.advance(confirmation, { ...payload(confirmation), zoneDeltas: [] }, [])).rejects.toThrow('Incomplete');
  expect(zone.status(confirmation)).toMatchObject({ through: t, phase: 'unknown' });
});

test('a write failure cannot publish an unpersisted phase', async () => {
  const zone = boot();
  await zone.advance(t, payload(t), []);
  jest.spyOn(fs, 'renameSync').mockImplementationOnce(() => { throw new Error('storage error'); });
  await expect(zone.advance(confirmation, payload(confirmation), [])).rejects.toThrow('storage error');
  expect(zone.status(confirmation).phase).toBe('unknown');
  expect((await boot().advance(confirmation, payload(confirmation), [])).phase).toBe('correction');
});

test('corrupted checkpoint must rebuild and cannot invent an anchor', async () => {
  await boot().advance(t, payload(t), []);
  fs.writeFileSync(file, '{');
  jest.mocked(replay.recentPurpleRetest).mockRejectedValueOnce(new Error('unverified'));
  await expect(boot().advance(t, payload(t), [])).rejects.toThrow('unverified');
});

test.each(spotZoneMarkets)('%s rejects a foreign replica before reading history', async market => {
  const zone = new SpotZoneSwitch(market, file);
  await expect(zone.advance(t, payload(t, market === 'BTC-USD' ? 'ETH-USD' : 'BTC-USD'), [])).rejects.toThrow('matching');
  expect(replay.recentPurpleRetest).not.toHaveBeenCalled();
});
