import { resolveSpotZoneContext } from '../src/research/spotZoneContext';
import type { RetestContext, RetestSignal } from '../src/research/greenRetest';
const h = (n: number) => Date.UTC(2026, 11, 1) + n * 3_600_000;
const signal = (hour: number, direction: 'long' | 'short' = 'long') =>
  ({ closedAt: h(hour) / 1000, direction, close: 100 } as RetestSignal);
const c = (from: number, through: number, signals: RetestSignal[]) =>
  ({ market: 'BTC-USD', from: h(from), through: h(through), signals, yellows: [] } as RetestContext);

test('extends verified Spot coverage without requiring a dYdX candle', () => {
  const archive = c(0, 60, [signal(12), signal(35), signal(60)]);
  const recent = c(24, 72, [signal(35), signal(60), signal(70)]);
  expect(resolveSpotZoneContext(archive, recent, h(72))).toMatchObject({
    from: h(0), through: h(72), signals: [signal(12), signal(35), signal(60), signal(70)]
  });
});
test('does not carry an archive phase into unverified overlap', () => {
  const archive = c(0, 60, [signal(12), signal(53)]);
  const recent = c(50, 72, [signal(52), signal(53, 'short'), signal(70)]);
  expect(resolveSpotZoneContext(archive, recent, h(72))).toMatchObject({
    from: h(52), through: h(72), signals: [signal(53, 'short'), signal(70)]
  });
});
test('does not advance from a future, older or wrong-market source', () => {
  const archive = c(0, 60, [signal(12)]);
  expect(resolveSpotZoneContext(archive, c(24, 73, []), h(72))).toBe(archive);
  expect(resolveSpotZoneContext(archive, c(24, 59, []), h(72))).toBe(archive);
  expect(resolveSpotZoneContext(archive, { ...c(24, 72, []), market: 'ETH-USD' }, h(72))).toBe(archive);
});
