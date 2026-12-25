import { ARCHIVED_PURPLE_LINE_SETUPS, type PurpleLineMarket } from '../src/services/purpleLineSetup';
import { buildPurpleFlexRetest, buildTrackedSingleRetest, readTrackingBaseline, resolveTrackingReplay } from '../src/research/retestTracking';
import { purpleFlexSeries } from '../src/research/purpleFlex';
import { binanceGet } from '../src/services/binanceHttp';
import { retestSizing } from '../src/research/retestSizing';
import { estimateRetestCosts, readRetestFunding } from '../src/research/retestCosts';

jest.mock('../src/services/binanceHttp', () => ({ binanceGet: jest.fn() }));

test.each(Object.keys(ARCHIVED_PURPLE_LINE_SETUPS) as PurpleLineMarket[])('%s: Flex uses the archive without REST and emits only simulated entries', async market => {
  const { archive, tail } = readTrackingBaseline(market);
  const source = resolveTrackingReplay(archive, undefined, tail, true);
  const original = archive.purple.context.signals.slice();
  const { result } = await buildPurpleFlexRetest(source);
  expect(result.strategy).toBe('purple-flex');
  expect(result.trades.length).toBeGreaterThan(0);
  expect(result.candidateCount).toBeLessThan(original.length);
  expect(result.spotMarkers.map(m => [m.time * 1000, m.closedAt * 1000, m.direction]))
    .toEqual(result.trades.map(t => [t.signalAt, t.openedAt, t.direction]));
  expect(archive.purple.context.signals).toEqual(original);
  const funding = readRetestFunding(market, tail);
  for (const trade of result.trades.filter(t => t.status === 'CLOSED')) {
    const costs = estimateRetestCosts(trade, funding)!;
    expect(costs.netPnlUsd).toBeCloseTo(trade.grossPnl! - costs.entryFeeUsd - costs.exitFeeUsd + costs.fundingPnlUsd, 9);
  }
  expect(binanceGet).not.toHaveBeenCalled();
});

test('filtering before simulation releases entries skipped by plain Purple', async () => {
  const { archive, tail } = readTrackingBaseline('DOGE-USD');
  const source = resolveTrackingReplay(archive, undefined, tail, true);
  const plain = buildTrackedSingleRetest(source, 'purple').result;
  const { result } = await buildPurpleFlexRetest(source);
  expect(result.trades.some(t => !plain.trades.some(old => old.signalAt === t.signalAt))).toBe(true);
  for (const [i, trade] of result.trades.entries()) {
    if (i && result.trades[i-1].status === 'CLOSED') expect(trade.openedAt).toBeGreaterThanOrEqual(result.trades[i-1].closedAt!);
  }
});

test('sizing and daily level markers use the same filtered signals', async () => {
  const { archive, tail } = readTrackingBaseline('BTC-USD');
  const source = resolveTrackingReplay(archive, undefined, tail, true);
  const terms = { initialMarginFraction: .02, stepSize: .0001, observedAt: '2026-12-11T09:00:00Z' };
  const sizing = retestSizing('BTC-USD', terms, 15, 150);
  const { result } = await buildPurpleFlexRetest(source, sizing.policy);
  expect(result.trades.length).toBeGreaterThan(0);
  expect(result.spotMarkers.map(m => m.dailyLevels)).toEqual(result.trades.map(t => t.dailyLevels));
  expect(result.spotMarkers.map(m => m.time * 1000)).toEqual(result.trades.map(t => t.signalAt));
});

test('new hours require matching closed Spot price, hour, market and taker volume', async () => {
  const t = Date.UTC(2022, 1, 1);
  const mock = binanceGet as jest.Mock;
  const series = readTrackingBaseline('ETH-USD').archive.purple;
  const signal = { ...series.context.signals[0], direction: 'long' as const, time: t / 1000, closedAt: t / 1000 + 3600, close: 108 };
  const input = { ...series, context: { ...series.context, signals: [signal] } };
  const row = [t,101,110,100,108,100,t+3599999,10600,3,55];
  for (const data of [[], [row.slice(0,9)], [[t-3600000,101,110,100,108,100,t-1,10600,3,55]], [[t,101,110,100,107,100,t+3599999,10600,3,55]]]) {
    mock.mockResolvedValueOnce({ data });
    await expect(purpleFlexSeries(input)).rejects.toThrow('Unverified Purple Flex');
  }
  mock.mockResolvedValueOnce({ data: [row] });
  expect((await purpleFlexSeries(input)).context.signals).toEqual([signal]);
  expect(mock.mock.calls.at(-1)[1].params.symbol).toBe('ETHUSDT');
  expect((await purpleFlexSeries(input)).context.signals).toEqual([signal]);
  expect(mock).toHaveBeenCalledTimes(5);
});
