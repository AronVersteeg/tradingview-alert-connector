import { archivedSpotZoneAnchor } from '../src/services/btcZoneEntryFilter';
import type { RetestContext, RetestSignal } from '../src/research/greenRetest';

const H = 3600000;
const start = Date.UTC(2026, 10, 10);
const close = start + 80 * H;
const candle = (hour: number, price = 3) => ({ time: (start + (hour - 1) * H) / 1000, closedAt: (start + hour * H) / 1000, direction: 'short',
  close: price, edge: 3.2, dailyLevels: [2.8], setup: 'green-line' } as RetestSignal);
function context(from: number, through: number, signals: RetestSignal[] = []): RetestContext {
  return { market: 'WLD-USD', from: start + from * H, through: start + through * H, signals, yellows: [] };
}
const anchor = candle(5);
const archive = { green: context(0, 60), purple: context(0, 60, [anchor]) };
const recent = { green: context(20, 80), purple: context(20, 80) };

test('same market and complete agreeing overlap can recover the older Purple candle', () => {
  expect(archivedSpotZoneAnchor('WLD-USD', close, archive, recent)).toEqual(anchor);
});
test('never bridges a missing interval, incorrect market or stale target', () => {
  const gap = { green: context(61, 80), purple: context(61, 80) };
  expect(archivedSpotZoneAnchor('WLD-USD', close, archive, gap)).toBeUndefined();
  expect(archivedSpotZoneAnchor('ARB-USD', close, archive, recent)).toBeUndefined();
  expect(archivedSpotZoneAnchor('WLD-USD', close + H, archive, recent)).toBeUndefined();
});
test('overlap rejects mismatched Purple or Green prices even if signal identifiers agree', () => {
  const old = { green: context(0, 60, [candle(40)]), purple: context(0, 60, [anchor]) };
  expect(archivedSpotZoneAnchor('WLD-USD', close, old, { ...recent, green: context(20, 80, [candle(40, 4)]) })).toBeUndefined();
  expect(archivedSpotZoneAnchor('WLD-USD', close,
    { ...archive, purple: context(0, 60, [anchor, candle(40)]) },
    { ...recent, purple: context(20, 80, [candle(40, 4)]) })).toBeUndefined();
});
test('never invents a Purple candle if the validated archive has none', () => {
  expect(archivedSpotZoneAnchor('WLD-USD', close, { ...archive, purple: context(0,60) }, recent)).toBeUndefined();
});



