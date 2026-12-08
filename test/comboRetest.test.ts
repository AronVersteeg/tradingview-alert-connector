import { createHash } from 'node:crypto';
import { buildComboRetest, parseComboRetestModes } from '../src/research/comboRetest';
import { retestSizing } from '../src/research/retestSizing';

const modes = ['atr-purple', 'green', 'atr-purple-plus'] as const;
const closedNet = (result: ReturnType<typeof buildComboRetest>) => result.trades
  .filter(trade => trade.status === 'CLOSED').reduce((sum, trade) => sum + trade.costs!.netPnlUsd, 0);

test('accepts an ordered Excel selection, but not duplicates, standalone modes or Plus without its parent', () => {
  expect(parseComboRetestModes('atr-purple, Green, atr-purple-plus')).toEqual(modes);
  for (const invalid of ['green', 'green,purple,green', 'manual,green', 'green,atr-purple-plus', 'green,invalid', ['green', 'purple']]) {
    expect(parseComboRetestModes(invalid)).toBeUndefined();
  }
});

test('ZEC reproduces the Excel ledger, including mode, exit, net costs and annual totals', () => {
  const result = buildComboRetest('ZEC-USD', modes);
  expect(result.summary).toMatchObject({ market: 'ZEC-USD', modes, historyCoverage: 'archive-only',
    from: 1732672800000, through: 1795118400000, riskBudgetUsd: 15, tradeCount: 156 });
  expect(closedNet(result)).toBeCloseTo(500.7454359738239, 9);
  const rows = result.trades.filter(trade => trade.status === 'CLOSED');
  const ledger = rows.map(trade => [trade.openedAt, trade.closedAt, trade.direction, trade.entryMode, trade.costs!.netPnlUsd.toFixed(7)]);
  expect(createHash('sha256').update(JSON.stringify(ledger)).digest('hex')).toBe('46ca413a04343643f54b83e5a21df338240a9292478b6d13a337271211d93ae5');
  expect(rows.every((trade, i) => i === 0 || trade.openedAt > rows[i - 1].closedAt!)).toBe(true);
  expect(rows.filter(trade => trade.entryMode === 'atr-purple-plus')).toEqual([
    expect.objectContaining({ openedAt: 1793642400000, direction: 'short',
      costs: expect.objectContaining({ netPnlUsd: expect.closeTo(0.5246185019, 8) }) })
  ]);
  const year = new Intl.DateTimeFormat('nl-NL', { year: 'numeric', timeZone: 'Europe/Amsterdam' });
  for (const [label, expected] of [['2024', 16.1392241843], ['2025', 328.0778231342], ['2026', 156.5283886553]] as const) {
    expect(rows.filter(t => year.format(t.closedAt!) === label).reduce((sum, t) => sum + t.costs!.netPnlUsd, 0))
      .toBeCloseTo(expected, 9);
  }
});

test('BTC honors order and keeps open P&L out of the closed Excel total', () => {
  const reference = buildComboRetest('BTC-USD', ['atr-purple-plus', 'atr-purple', 'atr']);
  const reversed = buildComboRetest('BTC-USD', ['atr', 'atr-purple', 'atr-purple-plus']);
  expect(reference.trades.filter(trade => trade.status === 'OPEN')).toHaveLength(1);
  expect(closedNet(reference)).toBeCloseTo(372.79891571266137, 9);
  expect(closedNet(reversed)).toBeCloseTo(358.72, 2);
});

test('ZEC Combi uses the shared sizing scenario and aligns each modeled trade to the ZEC order step', () => {
  const stepSize = 0.1;
  const sizing = retestSizing('ZEC-USD', { initialMarginFraction: 0.2, stepSize, observedAt: '2026-12-08T09:00:00Z' }, 12, 120);
  const { summary, trades } = buildComboRetest('ZEC-USD', modes, sizing);
  expect(summary).toMatchObject({ market: 'ZEC-USD', riskBudgetUsd: 12, sizingScenario: { stepSize, equity: 120 } });
  expect(trades.length).toBeGreaterThan(0);
  for (const trade of trades) {
    expect(trade.sizingEvidence?.referenceSource).toBe('candle-open');
    expect(trade.size).toBeGreaterThanOrEqual(stepSize);
    expect(trade.size / stepSize).toBeCloseTo(Math.round(trade.size / stepSize), 9);
  }
});
