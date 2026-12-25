import { archivedContinuation } from '../src/research/greenContinuation';
import { buildGreenRetestWithHistory, closedRetestLossSignalTimes, readRetestHistory, retestTradeMarkers, type RetestMode } from '../src/research/greenRetestHistory';
import { ARCHIVED_PURPLE_LINE_SETUPS, type PurpleLineMarket } from '../src/services/purpleLineSetup';

const { GapWeeklyBreakoutPrimitive, RetestCandleTimeLabels } = require('../public/btc-spot-chart/gap-weekly-breakouts.js');
const hour = 3600;
const start = Date.UTC(2026, 10, 19) / 1000;

test('returns the entry signal candle only for closed losses, not open losses, breakeven or incomplete trades', () => {
  const trade = (offset: number, status: string, grossPnl: number | undefined) =>
    ({ signalAt: (start + offset * hour) * 1000, status, grossPnl, closedAt: (start + 8 * hour) * 1000 });
  expect(closedRetestLossSignalTimes([
    trade(0, 'CLOSED', -1), trade(1, 'OPEN', -80), trade(2, 'INCOMPLETE', undefined),
    trade(3, 'CLOSED', 0), trade(4, 'CLOSED', 1), trade(5, 'CLOSED', -Infinity), trade(6, 'CLOSED', -2)
  ])).toEqual([start, start + 6 * hour]);
});

test('the BTC ATR Purple example sends the November 8 trade only, not its November 20 and 21 candidates', () => {
  const stamp = (day: number, hour: number) => Date.UTC(2026, 10, day, hour);
  const signal = (day: number, hour: number, close: number, direction: 'long' | 'short' = 'short') =>
    ({ time: stamp(day, hour) / 1000, closedAt: stamp(day, hour + 1) / 1000, close, direction });
  const original = signal(8, 21, 74900);
  const candidates = [original, signal(20, 15, 61500), signal(21, 3, 60000)];
  const trade = { signalAt: stamp(8, 21), openedAt: stamp(8, 22), direction: 'short' as const, status: 'CLOSED', grossPnl: 104.35 };
  const markers = retestTradeMarkers(candidates, [trade]);
  expect(markers).toEqual([{ ...original, loss: false }]);
  expect(markers.some(marker => [stamp(20, 15), stamp(21, 3)].includes(marker.time * 1000))).toBe(false);
  expect(retestTradeMarkers(candidates.slice(1), [trade])).toEqual([]);
  expect(retestTradeMarkers(candidates, [{ ...trade, openedAt: stamp(8, 23) }])).toEqual([]);
  expect(retestTradeMarkers([signal(8, 21, 74900, 'long')], [trade])).toEqual([]);
});

test.each(Object.keys(ARCHIVED_PURPLE_LINE_SETUPS) as PurpleLineMarket[])('%s emits exactly one marker per retest trade in all four strategies', market => {
  for (const mode of ['green', 'purple', 'atr', 'atr-purple'] as RetestMode[]) {
    const series = readRetestHistory(market, mode)!;
    const archive = mode === 'green' || mode === 'atr' ? archivedContinuation(market)?.purple : undefined;
    const { trades, spotMarkers } = buildGreenRetestWithHistory(series, undefined, mode, { archive });
    const marked = new Set(closedRetestLossSignalTimes(trades));
    expect(trades.length).toBeGreaterThan(0);
    for (const trade of trades) {
      expect(marked.has(trade.signalAt / 1000)).toBe(trade.status === 'CLOSED' && trade.grossPnl! < 0);
    }
    expect(spotMarkers).toEqual(trades.map(trade => ({
      time: trade.signalAt / 1000, closedAt: trade.openedAt / 1000,
      direction: trade.direction, close: series.context.signals.find(signal => signal.time === trade.signalAt / 1000)?.close,
      ...((mode === 'purple' || mode === 'atr-purple') && trade.dailyLevels?.length ? { dailyLevels: trade.dailyLevels } : {}),
      loss: marked.has(trade.signalAt / 1000)
    })));
  }
});

test.each(['#00ff00', '#ba68c8', '#238554', '#f18ebc'])('%s replaces only the losing strokes and keeps the strategy color', color => {
  const base = new GapWeeklyBreakoutPrimitive(color, 2);
  const losses = new GapWeeklyBreakoutPrimitive(color, 2, [7, 4, 1, 4]);
  const times = new Set([start + hour, start + 2 * hour]);
  const chart = { timeScale: () => ({ timeToCoordinate: (time: number) => (time - start) / hour * 24 + 8 }) };
  const target = { useMediaCoordinateSpace: (render: (scope: any) => void) => render({ context: ctx, mediaSize: { width: 150, height: 120 } }) };
  const ctx: any = {};
  for (const name of ['save', 'restore', 'beginPath', 'rect', 'clip', 'setLineDash', 'moveTo', 'lineTo', 'stroke']) ctx[name] = jest.fn();
  base.attached({ chart }); losses.attached({ chart });
  base.setData([{ time: start }, { time: start + hour }]);
  base.setOmittedLineTimes(times);
  losses.setData([...times].map(time => ({ time })));

  base.draw(target);
  expect(ctx.setLineDash).toHaveBeenLastCalledWith([]);
  expect(ctx.moveTo.mock.calls).toEqual([[8.5, 0]]);
  expect(base.signals).toHaveLength(2);
  ctx.moveTo.mockClear();
  losses.draw(target);
  expect(ctx.moveTo.mock.calls).toEqual([[32.5, 0], [56.5, 0]]);
  expect(ctx.setLineDash).toHaveBeenLastCalledWith([7, 4, 1, 4]);
  expect(ctx.strokeStyle).toBe(color);
  losses.setVisible(false);
  ctx.stroke.mockClear();
  losses.draw(target);
  expect(ctx.stroke).not.toHaveBeenCalled();
});

test('shows full candle-open dates in the chart timezone and stacks neighboring labels inside the pane', () => {
  const labels = new RetestCandleTimeLabels('Europe/Amsterdam');
  const open = Date.UTC(2026, 10, 8, 21) / 1000;
  const coordinates = new Map([[open, 1], [open + hour, 16], [open + 2 * hour, 149], [open + 3 * hour, -50]]);
  const ctx: any = { measureText: () => ({ width: 89 }) };
  for (const name of ['save', 'restore', 'beginPath', 'rect', 'clip', 'setLineDash', 'fillRect', 'strokeRect', 'fillText']) ctx[name] = jest.fn();
  const requestUpdate = jest.fn();
  labels.attached({ chart: { timeScale: () => ({ timeToCoordinate: (time: number) => coordinates.get(time) }) }, requestUpdate });
  labels.setData([...coordinates.keys()].map(time => ({ time, color: '#f18ebc' })));
  const draw = () => labels.draw({ useMediaCoordinateSpace: (render: (scope: any) => void) =>
    render({ context: ctx, mediaSize: { width: 150, height: 180 } }) });
  draw();
  const visible = labels.getLabels();
  expect(visible).toHaveLength(3);
  expect(visible[0].text).toMatch(/08-11-2026.*22:00$/);
  expect(visible[1].y).toBeLessThan(visible[0].y);
  expect(visible.every((label: any) => label.x >= 0 && label.x + label.width <= 150)).toBe(true);
  labels.setTimeZone('UTC');
  draw();
  expect(labels.getLabels()[0].text).toMatch(/08-11-2026.*21:00$/);
  expect(ctx.fillText).toHaveBeenCalledTimes(6);
  labels.setData([]);
  draw();
  expect(labels.getLabels()).toEqual([]);
  expect(requestUpdate).toHaveBeenCalledTimes(3);
});
