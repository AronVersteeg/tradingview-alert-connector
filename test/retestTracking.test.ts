import { buildTrackedSingleRetest, readTrackingBaseline, resolveTrackingReplay } from '../src/research/retestTracking';
import { readRetestHistory, type RetestSeries, type RetestMode } from '../src/research/greenRetestHistory';
import { readRetestFunding } from '../src/research/retestCosts';
import { ARCHIVED_PURPLE_LINE_SETUPS, type PurpleLineMarket } from '../src/services/purpleLineSetup';
import { retestSizing } from '../src/research/retestSizing';
import type { RetestSignal } from '../src/research/greenRetest';

const HOUR = 3_600_000;
const closedAt = Date.parse('2026-12-11T15:00:00Z');
const archiveThrough = Date.parse('2026-12-11T09:00:00Z');
const market = 'ZEC-USD';
const modes = ['green', 'purple', 'atr', 'atr-purple'] as const;
const candidate: RetestSignal = { time: (closedAt - HOUR) / 1000, closedAt: closedAt / 1000,
  direction: 'short', close: 690.89, edge: 707, setup: 'green-line' };

const row = (at: number, openRef: number, closeRef: number): RetestSeries['rows'][number] => ({
  timestamp: new Date(at).toISOString(), openRef, closeRef, highRef: Math.max(openRef, closeRef), lowRef: Math.min(openRef, closeRef),
  ohlc4: (openRef + closeRef) / 2, fractalCandleSource: 'dydx-1h'
});
const entries = (build: (mode: RetestMode) => RetestSeries) =>
  Object.fromEntries(modes.map(mode => [mode, build(mode)])) as Record<RetestMode, RetestSeries>;
// Public ZEC Indexer book-mid prices, used by the dashboard on zero-fill candles.
const mids = [717.0725, 721.235, 724.365, 719.465, 724.595, 713.9475, 692.17];
const dydx = mids.slice(0, -1).map((open, i) => row(archiveThrough + i * HOUR, open, mids[i + 1]));

test('dashboard history and funding use the correct cutoff without changing the execution archive', () => {
  let extensions = 0;
  for (const ticker of Object.keys(ARCHIVED_PURPLE_LINE_SETUPS) as PurpleLineMarket[]) {
    const execution = readRetestHistory(ticker, 'green')!;
    const { archive, tail } = readTrackingBaseline(ticker);
    if (ticker === 'DOGE-USD' || ticker === 'PEPE-USD') {
      const through = Date.UTC(2026, 11, 14, 9);
      expect(tail).toBeUndefined();
      expect(execution.context.through).toBe(through);
      for (const mode of modes) expect(archive[mode].context.through).toBe(through);
      expect(readRetestFunding(ticker)?.lastHour).toBe(through - HOUR);
      continue;
    }
    extensions++;
    expect(tail?.revision).toMatch(/^[a-f0-9]{20}$/);
    expect(archive.green.context.through).toBe(archiveThrough);
    expect(execution.context.through).toBe(tail!.baseThrough);
    expect(readRetestHistory(ticker, 'green')!.context.through).toBe(execution.context.through);
    expect(readRetestFunding(ticker, tail)?.lastHour).toBe(archiveThrough - HOUR);
    for (const mode of modes) expect(archive[mode].context.through).toBe(archiveThrough);
  }
  expect(extensions).toBe(9);
});

test('does not bridge the original 23-hour gap or accept a conflicting overlap', () => {
  const { archive, tail } = readTrackingBaseline(market);
  const old = Object.fromEntries(modes.map(mode => [mode, readRetestHistory(market, mode)])) as typeof archive;
  const from = old.green.context.through + 23 * HOUR;
  const noOverlap = entries(mode => ({ rows: dydx,
    context: { ...archive[mode].context, from, through: closedAt, signals: [candidate], yellows: [] } }));
  expect(resolveTrackingReplay(old, noOverlap).tracking).toMatchObject({
    issue: 'overlap-unverified', spotThrough: closedAt, verifiedThrough: old.green.context.through
  });
  const mismatch = entries(mode => ({ rows: dydx, context: { ...archive[mode].context, through: closedAt, yellows: [] } }));
  expect(resolveTrackingReplay(archive, mismatch, tail).tracking.verifiedThrough).toBe(archiveThrough);
});

test('ZEC Green 14:00 UTC is pending at the confirmed Spot close, not realized P&L', () => {
  const { archive, tail } = readTrackingBaseline(market);
  const from = archiveThrough - 48 * HOUR;
  const recent = entries(mode => ({ rows: dydx, context: {
    ...archive[mode].context, from, through: closedAt,
    signals: [...archive[mode].context.signals.filter(t => t.closedAt * 1000 > from), ...(mode === 'green' ? [candidate] : [])],
    yellows: [...archive[mode].context.yellows.filter(t => t.at > from), { at: closedAt, direction: 'short' }]
  } }));
  const source = resolveTrackingReplay(archive, recent, tail);
  const policy = retestSizing(market, { initialMarginFraction: .2, stepSize: .1, observedAt: new Date(closedAt).toISOString() }, 15, 150).policy;
  const replay = buildTrackedSingleRetest(source, 'green', policy);
  expect(source.tracking).toMatchObject({ verifiedThrough: closedAt, historyCoverage: 'archive-plus-recent' });
  expect(replay.awaiting).toEqual([candidate]);
  expect(replay.result.trades.some(t => t.openedAt === closedAt)).toBe(false);

  // Synthetic next candle, not an assertion about the not-yet-closed live hour.
  for (const mode of modes) {
    recent[mode].context.through += HOUR;
    recent[mode].rows = [...dydx, row(closedAt, 692.17, 691)];
  }
  const resolved = resolveTrackingReplay(archive, recent, tail);
  const env = jest.replaceProperty(process, 'env', { ...process.env, DECENTRADER_SL_MAX_DISTANCE_PCT: '0.30' });
  let later: ReturnType<typeof buildTrackedSingleRetest>;
  try { later = buildTrackedSingleRetest(resolved, 'green', policy); }
  finally { env.restore(); }
  const trade = later.result.trades.find(t => t.openedAt === closedAt);
  expect(later.awaiting).toEqual([]);
  expect(trade).toMatchObject({ status: 'OPEN', signalAt: candidate.time * 1000 });
  expect(trade?.closedAt).toBeUndefined();
  expect(trade?.grossPnl).toBeUndefined();
  expect(later.result.spotMarkers).toContainEqual(expect.objectContaining({
    time: candidate.time, closedAt: candidate.closedAt, close: candidate.close, direction: candidate.direction
  }));
  const stricter = jest.replaceProperty(process, 'env', { ...process.env, DECENTRADER_SL_MAX_DISTANCE_PCT: '0.05' });
  try {
    expect(buildTrackedSingleRetest(resolved, 'green', policy).skippedSignals).toContainEqual({
      signalAt: candidate.time * 1000, direction: 'short', reason: 'fractal-stop-invalid'
    });
  } finally { stricter.restore(); }
});
