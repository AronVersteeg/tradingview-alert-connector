import { btcRetestSizing, btcRetestSizingBudget } from '../src/research/btcRetestSizing';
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

test('limits scenario budget to explicit bounded decimal inputs', () => {
  expect(btcRetestSizingBudget('12.27')).toBe(12.27);
  for (const bad of [12, '0', '10000.01', '0.001', '1e3', ['12']]) expect(btcRetestSizingBudget(bad)).toBeUndefined();
});
