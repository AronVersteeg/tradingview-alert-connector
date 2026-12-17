import { archivedContinuation } from '../src/research/greenContinuation';
import { buildAtrPurplePlusWithHistory, buildGreenRetestWithHistory, readRetestHistory, type RetestMode } from '../src/research/greenRetestHistory';
import type { PurpleLineMarket } from '../src/services/purpleLineSetup';

const HOUR = 3_600_000;
const modes = ['green', 'purple', 'atr', 'atr-purple', 'atr-purple-plus'] as const;
const earliestMonth: Record<PurpleLineMarket, string> = {
  'BTC-USD': '2023-11', 'ETH-USD': '2023-11', 'PEPE-USD': '2023-11', 'WLD-USD': '2023-12',
  'ARB-USD': '2023-11', 'CRV-USD': '2023-12', 'INJ-USD': '2024-03', 'DOGE-USD': '2023-12', 'ZEC-USD': '2024-11'
};

test.each(Object.entries(earliestMonth))('%s uses aligned Binance signals and dYdX candles in all five archived retests', (key, month) => {
  const market = key as PurpleLineMarket;
  const purple = readRetestHistory(market, 'purple')!;
  const byTime = new Map(purple.rows.map(row => [Date.parse(row.timestamp), row]));
  const yellows = new Set(purple.context.yellows.map(yellow => `${yellow.at}|${yellow.direction}`));
  const purpleSignal = new Set(purple.context.signals.map(signal => signal.time));
  expect(new Date(purple.context.from).toISOString().slice(0, 7)).toBe(month);
  for (const mode of modes) {
    const history = mode === 'atr-purple-plus' ? purple : readRetestHistory(market, mode as RetestMode)!;
    const result = mode === 'atr-purple-plus'
      ? buildAtrPurplePlusWithHistory(purple, readRetestHistory(market, 'atr-purple')!)
      : buildGreenRetestWithHistory(history, undefined, mode, { archive: archivedContinuation(market)!.purple });
    expect(result).toMatchObject({ market, strategy: mode, from: purple.context.from,
      through: purple.context.through, historyCoverage: 'archive-only', incompleteAt: undefined });
    const greenSignals = new Map(history.context.signals.map(signal => [signal.time, signal]));
    const interruptedAt = new Map(result.tradeInterruptions.map(gap => [gap.tradeId, gap.at]));
    expect(result.missingDydxHours).toBe((result.through - result.from) / HOUR -
      history.rows.filter(row => Date.parse(row.timestamp) >= result.from && Date.parse(row.timestamp) < result.through).length);
    result.trades.forEach((trade, i) => {
      const signal = greenSignals.get(trade.signalAt / 1000)!;
      const prev = result.trades[i - 1];
      expect(signal.direction).toBe(trade.direction);
      expect(trade.openedAt).toBe(trade.signalAt + HOUR);
      expect(trade.initialStop).toBe(byTime.get(trade.signalAt)!.openRef);
      expect(trade.entryPrice).toBe(byTime.get(trade.openedAt)!.openRef);
      if (mode.includes('purple')) expect(purpleSignal.has(signal.time)).toBe(true);
      if (prev) expect(trade.openedAt).toBeGreaterThan(prev.closedAt ?? interruptedAt.get(prev.id)!);
      trade.yellows.forEach(entry => {
        expect(yellows.has(`${entry.at}|${trade.direction}`)).toBe(true);
        if (entry.fractal) expect(entry.fractal.confirmedAt).toBeLessThanOrEqual(entry.at);
      });
      if (trade.status === 'INCOMPLETE') {
        expect(byTime.has(interruptedAt.get(trade.id)!)).toBe(false);
        expect(trade.grossPnl).toBeUndefined();
        expect(trade.exitPrice).toBeUndefined();
      }
      if (trade.status === 'CLOSED') {
        expect(byTime.has(trade.closedAt!)).toBe(true);
        expect(trade.grossPnl).toBeCloseTo((trade.direction === 'long' ? 1 : -1) *
          (trade.exitPrice! - trade.entryPrice) * trade.size, 10);
      }
    });
    expect(result.spotMarkers).toHaveLength(result.trades.length);
  }
});
