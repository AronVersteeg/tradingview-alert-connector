import fs from 'fs';
import os from 'os';
import path from 'path';
import {
  buildReplicaSnapshots,
  cohortLevelsForOhlc4,
  detectReplicaGap,
  IncrementalReplicaReplay,
  OpenLiquidityV2ReplicaCollector,
  ReplicaLiquidityZone,
  summarizeGoldConfirmation,
  SpotCandle
} from '../src/services/openLiquidityV2Replica';
import * as binanceHttp from '../src/services/binanceHttp';
import * as observationArchive from '../src/services/liquidityObservationArchive';
import { reconstructReplicaIntrusions } from '../src/services/openLiquidityV2EthTradeMonitor';
import { PURPLE_LINE_SETUPS } from '../src/services/purpleLineSetup';

test('only AVAX extends closed Spot recovery beyond 500 hours and remains bounded on append', async () => {
  const rows = Array.from({ length: 722 }, (_, i) => candle(1704067200000 + i * 3600000, 6, 6.1, 5.9, 6));
  for (const market of ['AVAX-USD', 'LINK-USD'] as const) {
    const { modelVersion, priceStepUsd } = PURPLE_LINE_SETUPS[market];
    const replay = await IncrementalReplicaReplay.create(rows.slice(0, -1), { modelVersion, priceStepUsd, frameLimit: 999 });
    const limit = market === 'AVAX-USD' ? 720 : 500;
    expect(replay.snapshots).toHaveLength(limit);
    replay.append(rows[721]);
    expect(replay.snapshots).toHaveLength(limit);
    expect(Date.parse(replay.snapshots[0].effectiveAt)).toBe(rows[722 - limit].timestampMs);
  }
});

function candle(
  timestampMs: number,
  open: number,
  high: number,
  low: number,
  close: number
): SpotCandle {
  return {
    timestampMs,
    closeTimeMs: timestampMs + 3_599_999,
    open,
    high,
    low,
    close
  };
}

function zone(input: Partial<ReplicaLiquidityZone>): ReplicaLiquidityZone {
  return {
    side: 'L',
    leverage: 10,
    price: 60_000,
    positionCount: 1,
    relativeCount: 1,
    weightedUsd: 1,
    notionalUsd: 0,
    confidence: 1,
    uncertaintyUsd: 50,
    sourceCount: 1,
    sources: ['binance-spot'],
    ...input
  };
}

describe('Public Perp V2 Binance Spot replica', () => {
  const hour = 3_600_000;
  const base = Date.parse('2026-01-01T00:00:00Z');
  test.each([{ symbol: 'BTCUSDT', step: 100, scale: 1 }, { symbol: 'ETHUSDT', step: 5, scale: .05 }])(
    '$symbol later sweeps cannot erase or move either edge or intrusion of an earlier causal snapshot', ({ step, scale }) => {
    const scaled = (time: number, open: number, high: number, low: number, close: number) => candle(time, open * scale, high * scale, low * scale, close * scale);
    const before = [scaled(base, 60000, 60100, 59900, 60000), scaled(base + hour, 61000, 61100, 60900, 61000)];
    const options = { frameLimit: 10, priceStepUsd: step };
    const earlier = buildReplicaSnapshots(before, options);
    const original = JSON.stringify(earlier);
    const after = buildReplicaSnapshots([...before, scaled(base + 2 * hour, 85000, 88000, 58000, 86000)], options);
    expect(comparable(after.slice(0, before.length))).toEqual(comparable(earlier));
    const afterTimestamp = payloadFor(earlier).frames[0].t;
    const originalAlerts = reconstructReplicaIntrusions(payloadFor(earlier), afterTimestamp).alerts;
    expect(originalAlerts.length).toBeGreaterThan(0);
    expect(reconstructReplicaIntrusions(payloadFor(after), afterTimestamp).alerts.filter((row) => row.frameIndex < before.length))
      .toEqual(originalAlerts);
    expect(JSON.stringify(earlier)).toBe(original);
    expect(after.at(-1)?.gap?.right).not.toBe(earlier[0].gap?.right);
  });
  const observations = (count: number, price = 60_000) => Array.from({ length: count }, (_, index) => {
    const current = price * (1 + Math.sin(index / 9) * 0.14);
    return candle(base + index * hour, current, current * 1.012, current * 0.989, current * 1.001);
  });
  const comparable = (snapshots: any[]) => snapshots.map(({ observedAt, displayZoneCount, ...snapshot }) => ({
    ...snapshot,
    zoneSeed: snapshot.zoneSeed?.slice().sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b))),
    zoneDeltas: snapshot.zoneDeltas.slice().sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)))
  }));
  const payloadFor = (snapshots: any[]) => ({
    frames: snapshots.map((snapshot, i) => ({ i, t: snapshot.effectiveAt.slice(0, 19).replace('T', ' '), price: snapshot.referencePrice })),
    gaps: snapshots.map((snapshot) => snapshot.gap),
    zoneSeed: snapshots[0].zoneSeed,
    zoneDeltas: snapshots.map((snapshot) => snapshot.zoneDeltas)
  });

  test('preserves the WLD half-cent gap grid end to end', async () => {
    const priceStepUsd = 0.005;
    const candles = observations(3, .245);
    const full = buildReplicaSnapshots(candles, { priceStepUsd });
    const live = await IncrementalReplicaReplay.create(candles.slice(0, 2), { priceStepUsd });
    live.append(candles[2]);
    expect(comparable(live.snapshots)).toEqual(comparable(full));
    const zones = full[2].zones;
    expect(zones.length).toBeGreaterThan(0);
    expect(zones.some(zone => Math.round(zone.price * 1000) % 10 === 5)).toBe(true);
    for (const zone of zones) {
      expect(zone.price / priceStepUsd).toBeCloseTo(Math.round(zone.price / priceStepUsd));
      expect(zone.uncertaintyUsd).toBe(priceStepUsd / 2);
    }
  });

  test.each([100, 5, 0.01, 0.005, 0.1, 1])('incremental replay matches full replay at bin size %s, including expiry and rolling seeds', async (priceStepUsd) => {
    const candles = observations(130, priceStepUsd * 600);
    const options = { frameLimit: 17, cohortWindowHours: 47, priceStepUsd };
    const live = await IncrementalReplicaReplay.create(candles.slice(0, 60), options);
    for (let index = 60; index < candles.length; index += 1) {
      live.append(candles[index]);
      const full = buildReplicaSnapshots(candles.slice(0, index + 1), options);
      expect(comparable(live.snapshots)).toEqual(comparable(full));
      const after = full[full.length - 2].effectiveAt.slice(0, 19).replace('T', ' ');
      expect(reconstructReplicaIntrusions(payloadFor(live.snapshots), after))
        .toEqual(reconstructReplicaIntrusions(payloadFor(full), after));
    }
  });

  test('rejects duplicate, missing and open live candles without advancing the state', async () => {
    const candles = observations(5);
    const live = await IncrementalReplicaReplay.create(candles.slice(0, 3));
    const before = comparable(live.snapshots);
    expect(() => live.append(candles[2])).toThrow('consecutive');
    expect(() => live.append(candles[4])).toThrow('consecutive');
    expect(() => live.append({ ...candles[3], closeTimeMs: Date.now() + hour })).toThrow('open or invalid');
    expect(comparable(live.snapshots)).toEqual(before);
    live.append(candles[3]);
    expect(comparable(live.snapshots)).toEqual(comparable(buildReplicaSnapshots(candles.slice(0, 4))));
  });

  test('shadow preview matches real append across expiry and does not consume cohorts or close', async () => {
    const candles = observations(58);
    const live = await IncrementalReplicaReplay.create(candles.slice(0, 50), { frameLimit: 7, cohortWindowHours: 31 });
    for (const next of candles.slice(50)) {
      const observed = next.closeTimeMs + 2;
      const before = JSON.stringify(live.snapshots);
      const preview = live.previewNext(next, observed)!;
      expect(live.previewNext(next, observed)).toEqual(preview);
      expect(live.previewNext(next, next.closeTimeMs)).toBeUndefined();
      expect(live.previewNext({ ...next, timestampMs: next.timestampMs + hour }, observed)).toBeUndefined();
      expect(live.lastCandle).toBe(preview.previousCandle);
      expect(JSON.stringify(live.snapshots)).toBe(before);
      const appended = live.append(next, new Date(observed).toISOString());
      expect(appended).toEqual(preview.next);
      const real = payloadFor(live.snapshots);
      const left = real.frames.at(-2)!;
      const simulated = { frames: real.frames.slice(-2), gaps: real.gaps.slice(-2),
        zoneSeed: preview.zoneSeed, zoneDeltas: [[], preview.next.zoneDeltas] };
      const publicResult = reconstructReplicaIntrusions(real, left.t);
      const shadowResult = reconstructReplicaIntrusions(simulated, left.t);
      expect(shadowResult.alerts.map(({ frameIndex, ...alert }) => alert))
        .toEqual(publicResult.alerts.map(({ frameIndex, ...alert }) => alert));
      expect(shadowResult.latestBars.slice().sort((a, b) => a.key.localeCompare(b.key)))
        .toEqual(publicResult.latestBars.slice().sort((a, b) => a.key.localeCompare(b.key)));
      expect(live.previewNext(next, observed)).toBeUndefined();
    }
  });

  test('cold replay yields to timers instead of blocking manual checks', async () => {
    let yielded = false;
    const timer = setImmediate(() => { yielded = true; });
    await IncrementalReplicaReplay.create(observations(300));
    clearImmediate(timer);
    expect(yielded).toBe(true);
  });

  test('a warmed close bypasses another market bootstrap and processes only missing hours', async () => {
    // Exercise queue selection without a one-millisecond wall-clock race.
    const clock = jest.spyOn(Date, 'now').mockReturnValue(Date.now());
    const candles = observations(6);
    const pendingCollector = new OpenLiquidityV2ReplicaCollector() as any;
    let release: () => void;
    pendingCollector.refreshInternal = jest.fn(() => new Promise<void>((resolve) => { release = resolve; }));
    const queued = pendingCollector.refresh();
    await Promise.resolve();
    const collector = new OpenLiquidityV2ReplicaCollector({
      market: 'BTC-USD', symbol: 'BTCUSDT', asset: 'BTC', priceStepUsd: 100,
      modelVersion: 'test', minimumSourceHours: 1, historyDirectoryName: 'test-live-replay'
    } as any) as any;
    collector.loaded = true;
    collector.liveReplay = await IncrementalReplicaReplay.create(candles.slice(0, 4), { modelVersion: 'test' });
    collector.snapshots = collector.liveReplay.snapshots;
    collector.schedulePersistence = jest.fn();
    const fetch = jest.spyOn(binanceHttp, 'binanceGet').mockImplementation(async () => {
      // Simulate a dashboard read of the old replay during the awaited request.
      collector.payloadCache = { at: Date.now(), payload: { frames: [{ t: 'stale' }] } };
      return { data: candles.map((c) => [c.timestampMs, c.open, c.high, c.low, c.close, 0, c.closeTimeMs]) } as any;
    });
    try {
      await collector.refresh();
      expect(collector.getStatus()).toMatchObject({ liveReplayReady: true, lastRefreshTiming: {
        mode: 'incremental', processedCandles: 2, queuedMs: 0
      } });
      expect(collector.schedulePersistence).toHaveBeenCalledTimes(1);
      expect(collector.payloadCache).toBeUndefined();
      expect(comparable(collector.snapshots).map(({ zones, ...snapshot }) => snapshot))
        .toEqual(comparable(buildReplicaSnapshots(candles, { modelVersion: 'test' })).map(({ zones, ...snapshot }) => snapshot));
      await collector.refresh();
      expect(collector.lastRefreshTiming.processedCandles).toBe(0);
      expect(collector.schedulePersistence).toHaveBeenCalledTimes(1);
    } finally {
      fetch.mockRestore();
      release!();
      await queued;
      collector.stop();
      clock.mockRestore();
    }
  });

  test('defers historical disk work until after the close evaluation', () => {
    jest.useFakeTimers();
    const collector = new OpenLiquidityV2ReplicaCollector() as any;
    collector.persistHistoryLater = jest.fn();
    try {
      collector.schedulePersistence();
      collector.schedulePersistence();
      jest.advanceTimersByTime(9_999);
      expect(collector.persistHistoryLater).not.toHaveBeenCalled();
      jest.advanceTimersByTime(1);
      expect(collector.persistHistoryLater).toHaveBeenCalledTimes(1);
    } finally {
      collector.stop();
      jest.useRealTimers();
    }
  });

  test('archives only new and corrected source candles after a durable snapshot', async () => {
    const dir = await fs.promises.mkdtemp(path.join(os.tmpdir(), 'replica-source-candles-'));
    const collector = new OpenLiquidityV2ReplicaCollector() as any;
    collector.historyDirectory = () => dir;
    const append = jest.spyOn(observationArchive, 'archiveSourceCandles');
    const candles = observations(6);
    const revised = { ...candles[2], high: candles[2].high * 1.01 };
    const persist = async (rows: SpotCandle[]) => {
      collector.pendingSourceCandles = rows;
      collector.persistHistoryLater();
      await collector.persistencePromise;
    };
    try {
      await persist(candles.slice(0, 5));
      await persist([candles[1], revised, ...candles.slice(3)]);
      await persist([candles[1], revised, ...candles.slice(3)]);
      expect(append.mock.calls.map(([, rows]) => rows)).toEqual([
        candles.slice(0, 5), [revised, candles[5]]
      ]);
      const month = new Date(candles[0].timestampMs).toISOString().slice(0, 7);
      const stored = await collector.observationArchive().read('source-candles', month);
      expect(stored.rows).toHaveLength(7);
      expect(stored.rows.filter(row => row.kind === 'revision')).toMatchObject([{ data: { high: revised.high } }]);
      append.mockRejectedValueOnce(new Error('simulated archive failure'));
      await persist(candles);
      await persist(candles);
      expect(append.mock.calls.at(-1)?.[1]).toEqual(candles);
    } finally {
      append.mockRestore();
      collector.observationArchive().close();
      collector.stop();
    }
  });

  test('rebuilds corrected raw prices instead of adding the last candle twice', async () => {
    const candles = observations(6);
    const collector = new OpenLiquidityV2ReplicaCollector({
      market: 'BTC-USD', symbol: 'BTCUSDT', asset: 'BTC', priceStepUsd: 100,
      modelVersion: 'test', minimumSourceHours: 1, historyDirectoryName: 'test-live-replay'
    } as any) as any;
    collector.loaded = true;
    collector.liveReplay = await IncrementalReplicaReplay.create(candles, { modelVersion: 'test' });
    collector.snapshots = collector.liveReplay.snapshots;
    collector.schedulePersistence = jest.fn();
    const corrected = candles.map((c, index) => index === 5 ? { ...c, high: c.high * 1.7 } : c);
    const fetch = jest.spyOn(binanceHttp, 'binanceGet').mockResolvedValue({ data: corrected.map((c) => [
      c.timestampMs, c.open, c.high, c.low, c.close, 0, c.closeTimeMs
    ]) } as any);
    try {
      await collector.refresh();
      expect(collector.lastRefreshTiming.mode).toBe('bootstrap');
      expect(comparable(collector.snapshots).map(({ zones, ...snapshot }) => snapshot))
        .toEqual(comparable(buildReplicaSnapshots(corrected, { modelVersion: 'test' })).map(({ zones, ...snapshot }) => snapshot));
    } finally {
      fetch.mockRestore();
      collector.stop();
    }
  });

  test('does not advance any catch-up state when Binance omits an intermediate hour', async () => {
    const candles = observations(8);
    const collector = new OpenLiquidityV2ReplicaCollector({
      market: 'SOL-USD', symbol: 'SOLUSDT', asset: 'SOL', priceStepUsd: 100,
      modelVersion: 'test', minimumSourceHours: 1, historyDirectoryName: 'test-live-replay'
    } as any) as any;
    collector.loaded = true;
    collector.liveReplay = await IncrementalReplicaReplay.create(candles.slice(0, 6));
    collector.snapshots = collector.liveReplay.snapshots;
    const before = comparable(collector.snapshots);
    collector.schedulePersistence = jest.fn();
    const missing = [...candles.slice(0, 6), candles[7]];
    const fetch = jest.spyOn(binanceHttp, 'binanceGet').mockResolvedValue({ data: missing.map((c) => [
      c.timestampMs, c.open, c.high, c.low, c.close, 0, c.closeTimeMs
    ]) } as any);
    try {
      await expect(collector.refresh()).rejects.toThrow('missing a closed 1H candle');
      expect(comparable(collector.snapshots)).toEqual(before);
      expect(collector.schedulePersistence).not.toHaveBeenCalled();
    } finally {
      fetch.mockRestore();
      collector.stop();
    }
  });

  test('DOGE restart with a current disk snapshot requires fresh Spot replay, coalesces retries and then stays warm', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'doge-restart-'));
    const setup = PURPLE_LINE_SETUPS['DOGE-USD'];
    const candles = observations(8, .25);
    const now = candles[7].closeTimeMs + 5000;
    const collector = new OpenLiquidityV2ReplicaCollector({
      ...setup, market: 'DOGE-USD', historyDirectoryName: 'test-doge', minimumSourceHours: 1
    } as any) as any;
    collector.historyDirectory = () => dir;
    collector.schedulePersistence = jest.fn();
    const clock = jest.spyOn(Date, 'now').mockReturnValue(now);
    const fetch = jest.spyOn(binanceHttp, 'binanceGet').mockRejectedValueOnce(new Error('Spot unavailable'))
      .mockResolvedValue({ data: candles.map(c => [
        c.timestampMs, c.open, c.high, c.low, c.close, 0, c.closeTimeMs
      ]) } as any);
    try {
      fs.writeFileSync(collector.historyFile(), JSON.stringify(buildReplicaSnapshots(candles, setup)));
      expect(collector.getStatus()).toMatchObject({ observations: 8, liveReplayReady: false, sources: [{ rows: 0 }] });
      await expect(collector.refreshForLatestClosedHour()).rejects.toThrow('Spot unavailable');
      expect(collector.getStatus().liveReplayReady).toBe(false);
      await Promise.all([collector.refreshForLatestClosedHour(), collector.refreshForLatestClosedHour()]);
      expect(collector.getStatus()).toMatchObject({ liveReplayReady: true, sources: [{ rows: 8 }] });
      expect(collector.schedulePersistence).toHaveBeenCalledTimes(1);
      await expect(collector.refreshForLatestClosedHour()).resolves.toBe(false);
      expect(fetch).toHaveBeenCalledTimes(2);
    } finally {
      fetch.mockRestore();
      clock.mockRestore();
      collector.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  test('refreshes the replica only when a newly closed hour is missing', async () => {
    const collector = new OpenLiquidityV2ReplicaCollector() as any;
    collector.loaded = true;
    collector.snapshots = [{ effectiveAt: '2026-08-20T11:00:00.000Z' }];
    collector.liveReplay = { lastCandle: { timestampMs: Date.parse(collector.snapshots[0].effectiveAt) } };
    collector.refresh = jest.fn().mockResolvedValue(undefined);

    await expect(collector.refreshForLatestClosedHour(Date.parse('2026-08-20T12:30:00.000Z')))
      .resolves.toBe(false);
    expect(collector.refresh).not.toHaveBeenCalled();

    collector.refresh.mockImplementation(async () => {
      collector.snapshots = [{ effectiveAt: '2026-08-20T12:00:00.000Z' }];
      collector.liveReplay.lastCandle.timestampMs = Date.parse(collector.snapshots[0].effectiveAt);
    });
    await expect(collector.refreshForLatestClosedHour(Date.parse('2026-08-20T13:00:10.000Z')))
      .resolves.toBe(true);
    expect(collector.refresh).toHaveBeenCalledTimes(1);
  });

  test.each([[11, 12], [12, 11], [13, 13]])('rejects mismatched or future replay/snapshot hours %i/%i', async (live, disk) => {
    const collector = new OpenLiquidityV2ReplicaCollector() as any;
    collector.loaded = true;
    collector.snapshots = [{ effectiveAt: new Date(Date.UTC(2026, 7, 20, disk)).toISOString() }];
    collector.liveReplay = { lastCandle: { timestampMs: Date.UTC(2026, 7, 20, live) } };
    collector.refresh = jest.fn().mockResolvedValue(undefined);
    await expect(collector.refreshForLatestClosedHour(Date.UTC(2026, 7, 20, 13)))
      .rejects.toThrow('has not published the latest closed 1H candle');
    expect(collector.refresh).toHaveBeenCalledTimes(1);
  });

  test('rejects an incomplete hourly refresh instead of evaluating stale frames', async () => {
    const collector = new OpenLiquidityV2ReplicaCollector() as any;
    collector.loaded = true;
    collector.snapshots = [{ effectiveAt: '2026-08-20T11:00:00.000Z' }];
    collector.refresh = jest.fn().mockResolvedValue(undefined);

    await expect(collector.refreshForLatestClosedHour(Date.parse('2026-08-20T13:00:05.000Z')))
      .rejects.toThrow('has not published the latest closed 1H candle');
  });

  test('reproduces the reconstructed Decentrader multipliers and $100 rounding', () => {
    const levels = cohortLevelsForOhlc4(63_051.6425);
    expect(levels.map((level) => [level.side, level.leverage, level.price])).toEqual([
      ['L', 3, 47_300],
      ['S', 3, 94_600],
      ['L', 5, 52_500],
      ['S', 5, 78_400],
      ['L', 10, 57_600],
      ['S', 10, 69_700]
    ]);
    expect(levels[4].rawPrice).toBeCloseTo(57_584.686785, 6);
    expect(levels[5].rawPrice).toBeCloseTo(69_660.904822, 6);
  });

  test('uses ETH-scale $5 bins without changing the cohort multipliers', () => {
    const levels = cohortLevelsForOhlc4(3_500, 5);
    expect(levels.map((level) => [level.side, level.leverage, level.price])).toEqual([
      ['L', 3, 2_625],
      ['S', 3, 5_250],
      ['L', 5, 2_915],
      ['S', 5, 4_355],
      ['L', 10, 3_195],
      ['S', 10, 3_865]
    ]);
  });

  test('uses INJ-scale $0.01 bins without changing the cohort multipliers', () => {
    const levels = cohortLevelsForOhlc4(5, 0.01);
    expect(levels.map((level) => [level.side, level.leverage, level.price])).toEqual([
      ['L', 3, 3.75],
      ['S', 3, 7.5],
      ['L', 5, 4.17],
      ['S', 5, 6.22],
      ['L', 10, 4.57],
      ['S', 10, 5.52]
    ]);
  });

  test('uses SOL-scale $0.10 bins without changing the cohort multipliers', () => {
    const levels = cohortLevelsForOhlc4(150, 0.1);
    expect(levels.map((level) => [level.side, level.leverage, level.price])).toEqual([
      ['L', 3, 112.5],
      ['S', 3, 225],
      ['L', 5, 125],
      ['S', 5, 186.6],
      ['L', 10, 137],
      ['S', 10, 165.7]
    ]);
  });

  test('uses ZEC-scale $1 bins without changing the cohort multipliers', () => {
    const levels = cohortLevelsForOhlc4(840, 1);
    expect(levels.map((level) => [level.side, level.leverage, level.price])).toEqual([
      ['L', 3, 630],
      ['S', 3, 1_260],
      ['L', 5, 700],
      ['S', 5, 1_045],
      ['L', 10, 767],
      ['S', 10, 928]
    ]);
  });

  test('uses Gold-scale $5 bins without changing the cohort multipliers', () => {
    const levels = cohortLevelsForOhlc4(4_350, 5);
    expect(levels.map((level) => [level.side, level.leverage, level.price])).toEqual([
      ['L', 3, 3_265],
      ['S', 3, 6_525],
      ['L', 5, 3_625],
      ['S', 5, 5_410],
      ['L', 10, 3_975],
      ['S', 10, 4_805]
    ]);
  });

  test('uses Silver-scale $0.10 bins without changing the cohort multipliers', () => {
    const levels = cohortLevelsForOhlc4(69.2, 0.1);
    expect(levels.map((level) => [level.side, level.leverage, level.price])).toEqual([
      ['L', 3, 51.9],
      ['S', 3, 103.8],
      ['L', 5, 57.6],
      ['S', 5, 86.1],
      ['L', 10, 63.2],
      ['S', 10, 76.5]
    ]);
  });

  test('summarizes aligned XAU and PAXG candle confirmation without mixing timestamps', () => {
    const primary = [
      candle(1, 4_300, 4_340, 4_290, 4_330),
      candle(2, 4_330, 4_350, 4_310, 4_320),
      candle(3, 4_320, 4_360, 4_315, 4_350)
    ];
    const confirmation = [
      candle(1, 4_310, 4_350, 4_300, 4_340),
      candle(3, 4_335, 4_350, 4_320, 4_325)
    ];

    const summary = summarizeGoldConfirmation(primary, confirmation);
    expect(summary?.alignedHours).toBe(2);
    expect(summary?.directionAgreementPct).toBe(50);
    expect(summary?.latest.timestamp).toBe(new Date(3).toISOString());
    expect(summary?.latest.directionMatch).toBe(false);
    expect(summary?.latest.basisUsd).toBeCloseTo(-3.75, 4);
  });

  test('does not let a birth candle liquidate its own newly-created cohorts', () => {
    const snapshots = buildReplicaSnapshots([
      candle(1, 60_000, 90_000, 30_000, 60_000)
    ], { frameLimit: 1 });

    expect(snapshots[0].activeCohortCount).toBe(6);
  });

  test('removes only cohorts crossed by a later candle', () => {
    const snapshots = buildReplicaSnapshots([
      candle(1, 60_000, 61_000, 59_000, 60_000),
      candle(2, 60_000, 67_000, 54_000, 60_000)
    ], { frameLimit: 2 });

    expect(snapshots[0].activeCohortCount).toBe(6);
    // L10 at 54,800 and S10 at 66,300 are crossed; four original cohorts
    // survive and six fresh cohorts are added on the second hour.
    expect(snapshots[1].activeCohortCount).toBe(10);
  });

  test('expires cohorts outside the rolling birth window', () => {
    const snapshots = buildReplicaSnapshots([
      candle(1, 60_000, 60_500, 59_500, 60_000),
      candle(2, 60_000, 60_500, 59_500, 60_000),
      candle(3, 60_000, 60_500, 59_500, 60_000)
    ], { cohortWindowHours: 2, frameLimit: 3 });

    expect(snapshots.map((snapshot) => snapshot.activeCohortCount)).toEqual([6, 12, 12]);
  });

  test('encodes the complete histogram as one seed followed by compact deltas', () => {
    const snapshots = buildReplicaSnapshots([
      candle(1, 60_000, 60_500, 59_500, 60_000),
      candle(2, 60_000, 60_500, 59_500, 60_000),
      candle(3, 60_000, 67_000, 54_000, 60_000)
    ], { frameLimit: 3 });
    const state = new Map<string, number>();
    const apply = (tuples: Array<['L' | 'S', 3 | 5 | 10, number, number]>) => {
      for (const [side, leverage, price, count] of tuples) {
        const key = `${side}|${leverage}|${price}`;
        if (count > 0) state.set(key, count);
        else state.delete(key);
      }
    };

    expect(snapshots[0].zoneSeed).toHaveLength(6);
    expect(snapshots[0].zoneDeltas).toEqual([]);
    apply(snapshots[0].zoneSeed || []);
    expect([...state.values()].reduce((sum, count) => sum + count, 0)).toBe(6);
    apply(snapshots[1].zoneDeltas);
    expect([...state.values()].reduce((sum, count) => sum + count, 0)).toBe(12);
    apply(snapshots[2].zoneDeltas);
    expect([...state.values()].reduce((sum, count) => sum + count, 0))
      .toBe(snapshots[2].activeCohortCount);
  });

  test('uses the nearest occupied prices as gap edges regardless of side', () => {
    const gap = detectReplicaGap([
      zone({ side: 'S', leverage: 3, price: 59_000, relativeCount: 4, positionCount: 4 }),
      zone({ side: 'L', leverage: 10, price: 62_000, relativeCount: 2, positionCount: 2 }),
      zone({ side: 'S', leverage: 10, price: 68_000, relativeCount: 3, positionCount: 3 }),
      zone({ side: 'L', leverage: 3, price: 71_000, relativeCount: 5, positionCount: 5 })
    ], 65_000);

    expect(gap?.left).toBe(62_000);
    expect(gap?.right).toBe(68_000);
    expect(gap?.width).toBe(6_000);
    expect(gap?.interiorRelativeCount).toBe(0);
  });
});
