import axios from 'axios';
import { loadRetestMarketTerms, retestSizing, retestSizingBudget, parseRetestSizingQuery } from '../src/research/retestSizing';
import { simulateGreenRetest, type RetestContext } from '../src/research/greenRetest';
import { buildDirectionalPlan } from '../src/services/decentraderGapMonitor';

const HOUR = 3_600_000;
const close = Date.parse('2026-12-03T06:00:00Z');
const observedAt = '2026-12-08T09:00:00Z';
const btcTerms = { initialMarginFraction: 0.02, stepSize: 0.0001, observedAt };
const btcRetestSizing = (budget: number, equity?: number) => retestSizing('BTC-USD', btcTerms, budget, equity);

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

test('defaults to risk and collateral and recalculates the December BTC size without the actual fill', () => {
  const { rows, context } = fixture();
  const { scenario, policy } = btcRetestSizing(12);
  expect(scenario).toMatchObject({ equity: 120, freeCollateral: 120, accountHistoryVerified: false, orderBookModeled: false,
    sizingPolicy: 'risk-and-collateral' });
  const [trade] = simulateGreenRetest(rows, context, policy).trades;
  expect(trade).toMatchObject({ size: 0.0043, initialStop: 58630, sizingStop: 59603.544,
    sizingEvidence: { requestedSize: 0.0043, limitedBy: ['riskCappedNotional'],
      referencePrice: 56837.9, referenceSource: 'logged-indexer' } });
  expect(trade.riskUsd).toBeCloseTo(8.2302);
  expect(simulateGreenRetest(rows, context, btcRetestSizing(0.01).policy)).toMatchObject({ trades: [], skippedMinimumSize: 1 });
});

test('only uses logged reference for the exact signal hour and labels other historical proxies', () => {
  const { rows, context } = fixture(close - HOUR, 56837.9);
  const [trade] = simulateGreenRetest(rows, context, btcRetestSizing(12).policy).trades;
  expect(trade.sizingEvidence?.referenceSource).toBe('candle-open');
});

test('retest uses either budget input with the same caps and existing protective stop', () => {
  const { rows, context } = fixture();
  const run = (budget: number) => simulateGreenRetest(rows, context, btcRetestSizing(budget, 120).policy);
  const [fixed] = run(12).trades;
  const [percentage] = run(120 * 0.1).trades;
  expect(fixed).toEqual(percentage);
  expect(fixed).toMatchObject({ size: 0.0043, initialStop: 58630, sizingStop: 59603.544,
    sizingEvidence: { requestedSize: 0.0043, limitedBy: ['riskCappedNotional'] } });
  expect(run(12.27).trades[0].size).toBe(0.0044);
  expect(run(0.01)).toMatchObject({ trades: [], skippedMinimumSize: 1 });

  const widerExecutionStop = rows.map((row, i) => i === 5 ? { ...row, openRef: 59400, highRef: 59410 } : row);
  expect(simulateGreenRetest(widerExecutionStop, context, btcRetestSizing(12, 120).policy).trades[0])
    .toMatchObject({ size: 0.004, sizingEvidence: { requestedSize: 0.0043,
      limitedBy: ['riskCappedNotional', 'executionRiskHeadroom'] } });
});

test('retest keeps the hard collateral cap and remains aligned to the order step', () => {
  const { rows, context } = fixture(close - HOUR);
  const result = btcRetestSizing(12, 12).policy.planEntry!({ known: rows.slice(0, -1),
    signal: context.signals[0], entryPrice: 59510 });
  expect(result.limitedBy).toEqual(['hardCollateralCappedNotional']);
  expect(result.size).toBe(0.0085);
});

test('live planner shares the sizing rule regardless of budget source for every market', () => {
  const { rows } = fixture();
  const marketInfo = { oraclePrice: 56837.9, initialMarginFraction: 0.02, stepSize: 0.0001 };
  const known = rows.slice(0, -1);
  const env = jest.replaceProperty(process, 'env', {
    DECENTRADER_TRADE_RISK_PCT: '0.10',
    DECENTRADER_TRADE_RISK_USD_CAP_BY_PCT: 'false'
  });
  const plan = (market: string, freeCollateral = 120) => buildDirectionalPlan('short',
    { equity: 120, freeCollateral, openPositionsCount: 0, markets: { [market]: marketInfo } },
    marketInfo, known, known.length - 1, undefined, undefined, { longTp: [], shortTp: [] }, 56716, 'growth');
  try {
    const percentage = plan('BTC-USD');
    expect(percentage.sizing).toMatchObject({ size: 0.0043, riskBudgetUsd: 12, riskBudgetSource: 'equity-pct',
      sizingPolicy: 'risk-and-collateral', limitedBy: ['riskCappedNotional'] });
    expect(plan('ETH-USD').sizing).toEqual(percentage.sizing);
    expect(plan('BTC-USD', 2).sizing).toMatchObject({ size: 0.0014, limitedBy: ['hardCollateralCappedNotional'] });
    expect(plan('BTC-USD', 0)).toMatchObject({ status: 'invalid-size', sizing: { size: 0 } });
    process.env.DECENTRADER_TRADE_RISK_USD = '12';
    const fixed = plan('BTC-USD');
    expect(fixed.sizing).toMatchObject({ size: percentage.sizing.size, riskBudgetUsd: 12, riskBudgetSource: 'fixed-usd' });
    expect(fixed.stop).toEqual(percentage.stop);
    expect(plan('ETH-USD').sizing).toEqual(fixed.sizing);
  } finally {
    env.restore();
  }
});

test('under-$1 markets use their actual USD price and step in live planning and in Retest', () => {
  const { rows, context } = fixture();
  const market = 'CRV-USD';
  const scale = 0.0000025;
  const known = rows.slice(0, -1).map(row => ({ ...row, openRef: row.openRef * scale, highRef: row.highRef * scale,
    lowRef: row.lowRef * scale, closeRef: row.closeRef * scale }));
  const terms = { initialMarginFraction: 0.1, stepSize: 10, observedAt };
  const entryPrice = 56837.9 * scale;
  const stop = retestSizing(market, terms, 12, 120).policy.planEntry!({ known, signal: context.signals[0], entryPrice });
  expect(stop).toMatchObject({ referenceSource: 'candle-open', referencePrice: entryPrice, stepSize: 10,
    size: 1730, limitedBy: ['riskCappedNotional'] });
  const marketInfo = { ...terms, oraclePrice: entryPrice };
  const plan = (freeCollateral: number) => buildDirectionalPlan('short',
    { equity: 120, freeCollateral, openPositionsCount: 0, markets: { [market]: marketInfo } },
    marketInfo, known, known.length - 1, undefined, undefined, { longTp: [], shortTp: [] }, entryPrice, 'growth',
    { riskBudget: { riskBudgetUsd: 12, riskPct: 0.10, cappedByPct: false, source: 'equity-pct' } });
  expect(plan(120).sizing.size).toBe(stop.size);
  expect(plan(0.1)).toMatchObject({ status: 'invalid-size', sizing: { size: 0, minimumOrderSize: 10,
    limitedBy: ['hardCollateralCappedNotional'] } });
});

test('loads and caches only valid specs for the requested market; never falls back to BTC specs', async () => {
  const request = jest.spyOn(axios, 'get').mockImplementation(async (_url, config) => ({
    data: { markets: {
      'BTC-USD': btcTerms,
      'CRV-USD': { initialMarginFraction: '0.1', stepSize: '10' },
      'SOL-USD': { initialMarginFraction: '0.05', stepSize: '0.1' },
      ...(config?.params?.ticker === 'ZEC-USD' && { 'ZEC-USD': { initialMarginFraction: '0.1', stepSize: 'bad' } })
    } }
  }));
  try {
    const crv = loadRetestMarketTerms('CRV-USD');
    expect(loadRetestMarketTerms('CRV-USD')).toBe(crv);
    await expect(crv).resolves.toMatchObject({ initialMarginFraction: 0.1, stepSize: 10 });
    await expect(loadRetestMarketTerms('SOL-USD')).resolves.toMatchObject({ initialMarginFraction: 0.05, stepSize: 0.1 });
    await expect(loadRetestMarketTerms('ZEC-USD')).rejects.toThrow('Invalid dYdX market terms for ZEC-USD');
    await expect(loadRetestMarketTerms('WLD-USD')).rejects.toThrow('Invalid dYdX market terms for WLD-USD');
    expect(request.mock.calls.map(([, config]) => config?.params?.ticker)).toEqual(['CRV-USD', 'SOL-USD', 'ZEC-USD', 'WLD-USD']);
  } finally {
    request.mockRestore();
  }
});

test('limits scenario budget to explicit bounded decimal inputs', () => {
  expect(retestSizingBudget('12.27')).toBe(12.27);
  for (const bad of [12, '0', '10000.01', '0.001', '1e3', ['12']]) expect(retestSizingBudget(bad)).toBeUndefined();
  expect(parseRetestSizingQuery({})).toBeUndefined();
  expect(parseRetestSizingQuery({ sizingBudget: '12' })).toEqual({ budget: 12, equity: 120, sizingPolicy: 'risk-and-collateral' });
  expect(parseRetestSizingQuery({ sizingBudget: '12.27', sizingEquity: '120', sizingPolicy: 'risk-and-collateral' }))
    .toEqual({ budget: 12.27, equity: 120, sizingPolicy: 'risk-and-collateral' });
  for (const query of [{ sizingPolicy: 'risk-and-collateral' }, { sizingBudget: '12', sizingEquity: '11' },
    { sizingBudget: '12', sizingPolicy: 'live' }, { sizingBudget: '12', sizingPolicy: ['risk-and-collateral'] },
    { sizingBudget: '12', sizingEquity: '1e2' }]) {
    expect(parseRetestSizingQuery(query)).toBeNull();
  }
});
