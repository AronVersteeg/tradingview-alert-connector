import { btcRetestSizing, btcRetestSizingBudget, parseBtcRetestSizingQuery } from '../src/research/btcRetestSizing';
import { simulateGreenRetest, type RetestContext } from '../src/research/greenRetest';

const HOUR = 3_600_000;
const close = Date.parse('2026-12-03T06:00:00Z');

function fixture(at = close, entry = 56716) {
  const rows = [59000, 59200, 59544, 59220, 59100, 58712, 57591].map((highRef, i) => ({
    timestamp: new Date(at + (i - 6) * HOUR).toISOString(), highRef,
    openRef: i === 6 ? entry : i === 5 ? 58630 : 58000,
    lowRef: i === 6 ? 56132 : 56763, closeRef: i === 6 ? 56936 : 56765,
    fractalCandleSource: 'dydx-1h'
  }));
  const context: RetestContext = { market: 'BTC-USD', from: at - 6 * HOUR, through: at + HOUR,
    yellows: [], signals: [{ time: (at - HOUR) / 1000, closedAt: at / 1000, direction: 'short',
      close: 56765, edge: 56800, setup: 'green-line' }] };
  return { rows, context };
}

test('recalculates the December BTC size from market data and caps, not the actual fill', () => {
  const { rows, context } = fixture();
  const { scenario, policy } = btcRetestSizing(12);
  expect(scenario).toMatchObject({ equity: 120, freeCollateral: 120, accountHistoryVerified: false, orderBookModeled: false });
  const [trade] = simulateGreenRetest(rows, context, policy).trades;
  expect(trade).toMatchObject({ size: 0.001, initialStop: 58630, sizingStop: 59603.544,
    sizingEvidence: { requestedSize: 0.001, limitedBy: ['equityCappedNotional'],
      referencePrice: 56837.9, referenceSource: 'logged-indexer' } });
  expect(trade.riskUsd).toBeCloseTo(1.914);
  expect(simulateGreenRetest(rows, context, btcRetestSizing(24).policy).trades[0].size).toBe(0.002);
  expect(simulateGreenRetest(rows, context, btcRetestSizing(0.01).policy)).toMatchObject({ trades: [], skippedMinimumSize: 1 });
});

test('only uses logged reference for the exact signal hour and labels other historical proxies', () => {
  const { rows, context } = fixture(close - HOUR, 56837.9);
  const [trade] = simulateGreenRetest(rows, context, btcRetestSizing(12).policy).trades;
  expect(trade.sizingEvidence?.referenceSource).toBe('candle-open');
});

test('alternative uses either budget source with the same caps and existing protective stop', () => {
  const { rows, context } = fixture();
  const run = (budget: number) => simulateGreenRetest(rows, context, btcRetestSizing(budget, 'risk-and-collateral', 120).policy);
  const [fixed] = run(12).trades;
  const [percentage] = run(120 * 0.1).trades;
  expect(fixed).toEqual(percentage);
  expect(fixed).toMatchObject({ size: 0.0043, initialStop: 58630, sizingStop: 59603.544,
    sizingEvidence: { requestedSize: 0.0043, limitedBy: ['riskCappedNotional'] } });
  expect(run(12.27).trades[0].size).toBe(0.0044);
  expect(run(0.01)).toMatchObject({ trades: [], skippedMinimumSize: 1 });

  const widerExecutionStop = rows.map((row, i) => i === 5 ? { ...row, openRef: 59400, highRef: 59410 } : row);
  expect(simulateGreenRetest(widerExecutionStop, context, btcRetestSizing(12, 'risk-and-collateral', 120).policy).trades[0])
    .toMatchObject({ size: 0.004, sizingEvidence: { requestedSize: 0.0043,
      limitedBy: ['riskCappedNotional', 'executionRiskHeadroom'] } });
});

test('alternative keeps the hard collateral cap and remains aligned to the order step', () => {
  const { rows, context } = fixture(close - HOUR);
  const result = btcRetestSizing(12, 'risk-and-collateral', 12).policy.planEntry!({ known: rows.slice(0, -1),
    signal: context.signals[0], entryPrice: 59510 });
  expect(result.limitedBy).toEqual(['hardCollateralCappedNotional']);
  expect(result.size).toBe(0.0085);
});

test('limits scenario budget to explicit bounded decimal inputs', () => {
  expect(btcRetestSizingBudget('12.27')).toBe(12.27);
  for (const bad of [12, '0', '10000.01', '0.001', '1e3', ['12']]) expect(btcRetestSizingBudget(bad)).toBeUndefined();
  expect(parseBtcRetestSizingQuery({})).toBeUndefined();
  expect(parseBtcRetestSizingQuery({ sizingBudget: '12' })).toEqual({ budget: 12, equity: 120, sizingPolicy: 'live' });
  expect(parseBtcRetestSizingQuery({ sizingBudget: '12.27', sizingEquity: '120', sizingPolicy: 'risk-and-collateral' }))
    .toEqual({ budget: 12.27, equity: 120, sizingPolicy: 'risk-and-collateral' });
  for (const query of [{ sizingPolicy: 'risk-and-collateral' }, { sizingBudget: '12', sizingEquity: '11' },
    { sizingBudget: '12', sizingPolicy: ['live'] }, { sizingBudget: '12', sizingEquity: '1e2' }]) {
    expect(parseBtcRetestSizingQuery(query)).toBeNull();
  }
});
