import { btcZoneFilterEnabled, classifyBtcEntryZone } from '../src/services/btcZoneEntryFilter';

const H = 3600000, D = 24 * H;
const pivot = Date.UTC(2026, 11, 8), confirmed = pivot + 3 * D;
const at = (n: number) => pivot + n * H;
const iso = (ms: number) => new Date(ms).toISOString();
const candles = Array.from({ length: 24 }, (_, i) => ({
  time: at(i) / 1000, closeTime: at(i + 1) - 1, high: i === 6 ? 110 : 102,
  low: i === 6 ? 90 : 98, close: 100, open: 100, volume: 1, quoteVolume: 100, closed: true
}));
const anchor = (n: number, direction: 'long' | 'short' = 'long') => ({ closedAt: at(n) / 1000, direction, close: 100 });
const daily = (type: 'HIGH' | 'LOW' = 'HIGH', close = confirmed) => ({
  market: 'BTC-USD' as const, symbol: 'BTCUSDT', venue: 'Binance Spot' as const,
  interval: '1d' as const, latestClosedCandleAt: iso(Math.floor(close / D) * D - 1),
  records: [{ id: 'pivot', market: 'BTC-USD' as const, symbol: 'BTCUSDT', type,
    price: type === 'HIGH' ? 110 : 90, priceExact: type === 'HIGH' ? '110' : '90',
    pivotAt: iso(pivot), confirmedAt: iso(confirmed - 1), isLatestForType: true }]
});

test('feature is strictly opt-in for BTC', () => {
  expect(btcZoneFilterEnabled('ETH-USD', 'true')).toBe(false);
  expect(btcZoneFilterEnabled('BTC-USD', 'false')).toBe(false);
  expect(btcZoneFilterEnabled('BTC-USD', 'true')).toBe(true);
});
test('uses the confirmed Daily extreme, not the earlier plotted pivot', () => {
  expect(classifyBtcEntryZone(confirmed - H, anchor(7), daily('HIGH', confirmed - H), candles)).toBe('impulse');
  expect(classifyBtcEntryZone(confirmed, anchor(7), daily(), candles)).toBe('correction');
  expect(classifyBtcEntryZone(confirmed, anchor(8), daily(), candles)).toBe('impulse');
  expect(classifyBtcEntryZone(confirmed, anchor(7, 'short'), daily(), candles)).toBe('impulse');
  expect(classifyBtcEntryZone(confirmed, anchor(7, 'short'), daily('LOW'), candles)).toBe('correction');
});
test('rejects stale snapshot, missing hours and inconsistent prices', () => {
  expect(() => classifyBtcEntryZone(confirmed, anchor(7), { ...daily(), stale: true }, candles)).toThrow('verified Spot Daily');
  expect(() => classifyBtcEntryZone(confirmed, anchor(7), daily(), candles.slice(1))).toThrow('reconcile');
  expect(() => classifyBtcEntryZone(confirmed, { ...anchor(7), close: 99 }, daily(), candles)).toThrow('prior Purple');
});
