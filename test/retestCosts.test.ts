import { decodeRetestFunding, estimateRetestCosts, readRetestFunding } from '../src/research/retestCosts';
import { buildGreenRetestWithHistory, readRetestHistory } from '../src/research/greenRetestHistory';
import { ARCHIVED_PURPLE_LINE_SETUPS, type PurpleLineMarket } from '../src/services/purpleLineSetup';

const HOUR = 3_600_000;
const at = (hours: number) => Date.UTC(2025, 0, 1) + hours * HOUR;
const asset = 'BTC-USD' as const;
const funding = decodeRetestFunding(asset, { version: 1, market: asset, from: at(0), lastHour: at(4),
  payments: [400, 1, null, 0, -0.5] });
const trade = { status: 'CLOSED' as const, direction: 'long' as const, size: 2, entryPrice: 100,
  exitPrice: 110, grossPnl: 20, openedAt: at(0), closedAt: at(4), exitReason: 'STOP' as const };

test('charges taker fees on both dYdX notionals and applies signed historical funding', () => {
  const long = estimateRetestCosts(trade, funding)!;
  expect(long).toMatchObject({ entryFeeUsd: 0.1, exitFeeUsd: 0.11, fundingPnlUsd: -1,
    fundingHours: 4, missingFundingHours: 1, exitFeeEstimated: false });
  expect(long.netPnlUsd).toBeCloseTo(18.79, 10);
  const short = estimateRetestCosts({ ...trade, direction: 'short', grossPnl: -20 }, funding)!;
  expect(short.fundingPnlUsd).toBe(1);
  expect(short.netPnlUsd).toBeCloseTo(-19.21, 10);
});

test('does not count the exit-hour funding tick if a stop executes at the open', () => {
  const result = estimateRetestCosts({ ...trade, exitReason: 'GAP_STOP' }, funding)!;
  expect(result).toMatchObject({ fundingHours: 3, missingFundingHours: 1, fundingPnlUsd: -2 });
  const sameHour = estimateRetestCosts({ ...trade, closedAt: at(0) }, funding)!;
  expect(sameHour).toMatchObject({ fundingHours: 0, missingFundingHours: 0 });
  expect(sameHour.netPnlUsd).toBeCloseTo(19.79);
});

test('estimates an exit fee on open positions and never estimates P&L on interrupted trades', () => {
  const result = estimateRetestCosts({ ...trade, status: 'OPEN',
    markToMarket: { at: at(5), price: 105, grossPnl: 10 } }, funding)!;
  expect(result).toMatchObject({ entryFeeUsd: .1, exitFeeUsd: .105, fundingHours: 5, missingFundingHours: 2, exitFeeEstimated: true });
  expect(result.netPnlUsd).toBeCloseTo(8.795);
  expect(estimateRetestCosts({ ...trade, status: 'INCOMPLETE' }, funding)).toBeUndefined();
  expect(estimateRetestCosts(trade)).toMatchObject({ missingFundingHours: 4, fundingHours: 4 });
});

test('fees can flip a small gross win to a net loss without changing the replay trade', () => {
  const before = { ...trade, exitPrice: 100.05, grossPnl: .1, closedAt: at(0) };
  expect(estimateRetestCosts(before, funding)!.netPnlUsd).toBeLessThan(0);
  expect(before.grossPnl).toBe(.1);
});

test('validates identity, bounds and finite funding archive records', () => {
  const source = { version: 1 as const, market: asset, from: at(0), lastHour: at(1), payments: [0, null] };
  expect(() => decodeRetestFunding('ETH-USD', source)).toThrow('coverage');
  expect(() => decodeRetestFunding(asset, { ...source, lastHour: at(2) })).toThrow('coverage');
  expect(() => decodeRetestFunding(asset, { ...source, payments: [NaN, 0] })).toThrow('payment');
});

test.each(Object.keys(ARCHIVED_PURPLE_LINE_SETUPS) as PurpleLineMarket[])('%s ships funding for its own dYdX retest archive', market => {
  const history = readRetestHistory(market, 'purple')!;
  const series = readRetestFunding(market)!;
  expect(series.from).toBe(history.context.from);
  expect(series.lastHour).toBeGreaterThanOrEqual(history.context.through);
  expect(series.available.at(-1)! / (series.available.length - 1)).toBeGreaterThan(.99);
  const replay = buildGreenRetestWithHistory(history, undefined, 'purple');
  const closed = replay.trades.filter(row => row.status === 'CLOSED');
  expect(closed.length).toBeGreaterThan(0);
  for (const row of closed) {
    const costs = estimateRetestCosts(row, series)!;
    expect(costs.netPnlUsd).toBeCloseTo(row.grossPnl! - costs.entryFeeUsd - costs.exitFeeUsd + costs.fundingPnlUsd, 10);
  }
});
