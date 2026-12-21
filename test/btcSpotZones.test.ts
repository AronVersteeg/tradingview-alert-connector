export {};
const { buildBtcZones, buildGapBoxes, GapBoxPrimitive } = require('../public/btc-spot-chart/gap-boxes.js');
const btc = { symbol: 'BTCUSDT', venue: 'Binance Spot' };
const h = (n: number) => Date.UTC(2026, 11, 1) / 1000 + n * 3600;
const candles = Array.from({ length: 121 }, (_, i) => ({ time: h(i), closed: i < 120, close: 100 }));
const signal = (hour: number, direction = 'short', close = 100) => ({ closedAt: h(hour), direction, close });
const daily = (day: number, hour: number, type = 'LOW') => ({
  timeframe: 'D', type, pivotAt: new Date(h(day) * 1000).toISOString(),
  confirmedAt: new Date(h(day + 72) * 1000 - 1).toISOString(), originTime: h(day + hour)
});
const gaps = buildGapBoxes({ ...btc, records: candles.slice(0, 120).map(({ time }, i) => ({
  availableAt: time + 3600, candleTime: time, lower: i < 59 ? 95 : 90, upper: 105
})) }, h(120) * 1000);
function zones(purples: ReturnType<typeof signal>[], levels: ReturnType<typeof daily>[], through = 120) {
  return buildBtcZones({ ...btc, from: h(0) * 1000, through: h(through) * 1000, purples },
    { ...btc, evaluatedThrough: new Date(h(120) * 1000).toISOString(), levels }, candles, gaps, h(120) * 1000);
}

test('a short fills existing boxes only from the Purple close, splitting on Daily low confirmation', () => {
  expect(zones([signal(5)], [daily(0, 3), daily(0, 12, 'HIGH'), daily(24, 1)]).zones).toEqual([
    { fromTime: h(5), toTime: h(60), lower: 95, upper: 105, phase: 'impulse', openEnded: false },
    { fromTime: h(60), toTime: h(96), lower: 90, upper: 105, phase: 'impulse', openEnded: false },
    { fromTime: h(96), toTime: h(120), lower: 90, upper: 105, phase: 'correction', openEnded: true }
  ]);
});

test('long uses the high, including the signal candle itself; a fresh Purple wins at midnight', () => {
  const levels = [daily(0, 8, 'HIGH')];
  expect(zones([signal(9, 'long')], levels).phase).toBe('correction');
  expect(zones([signal(9, 'long'), signal(72)], levels).phase).toBe('impulse');
  expect(zones([signal(9, 'long'), signal(120)], levels).zones.at(-1)).toMatchObject({
    fromTime: h(120), phase: 'impulse', openEnded: true
  });
});

test('a later Purple resets the pivot window, even if a trade would hide its line', () => {
  expect(zones([signal(5), signal(35)], [daily(24, 1)]).phase).toBe('impulse');
});

test('unknown, inconsistent or stale coverage never produces a projected active fill', () => {
  expect(zones([], []).zones).toEqual([]);
  const invalid = zones([signal(5), signal(10, 'short', 99)], []);
  expect(invalid.phase).toBeUndefined();
  expect(invalid.zones.at(-1)).toMatchObject({ toTime: h(10), openEnded: false });
  const stale = zones([signal(5)], [daily(24, 1)], 95);
  expect(stale.stale).toBe(true);
  expect(stale.zones.at(-1)).toMatchObject({ toTime: h(95), phase: 'impulse', openEnded: false });
});

test('a missing gap frame leaves a hole, not a projection through the missing hour', () => {
  const interrupted = buildGapBoxes({ ...btc, records: [4, 5, 7, 8].map(i => ({
    availableAt: h(i), candleTime: h(i - 1), lower: 90, upper: 105
  })) }, h(8) * 1000);
  const result = buildBtcZones({ ...btc, from: h(0) * 1000, through: h(8) * 1000, purples: [signal(3)] },
    { ...btc, evaluatedThrough: new Date(h(8) * 1000).toISOString(), levels: [] }, candles, interrupted, h(8) * 1000);
  expect(result.zones.map((z: { fromTime: number; toTime: number }) => [z.fromTime, z.toTime]))
    .toEqual([[h(4), h(6)], [h(7), h(8)]]);
});

test('a same-day pivot before loaded history leaves only the uncertain interval blank', () => {
  const loaded = candles.slice(75);
  const first = { ...daily(0, 12), originTime: null };
  const source = { ...btc, from: h(0) * 1000, through: h(120) * 1000, purples: [signal(5)] };
  const chart = (levels: any[]) => buildBtcZones(source, {
    ...btc, evaluatedThrough: new Date(h(120) * 1000).toISOString(), levels
  }, loaded, gaps, h(120) * 1000);
  expect(chart([first]).zones).toEqual([]);
  expect(chart([first, { ...daily(24, 1), originTime: null }]).zones).toEqual([
    { fromTime: h(96), toTime: h(120), lower: 90, upper: 105, phase: 'correction', openEnded: true }
  ]);
});

test('the fill sits behind candles and uses the same adjustable right edge as the box', () => {
  const layer = new GapBoxPrimitive();
  layer.attached({ chart: { timeScale: () => ({ logicalToCoordinate: (i: number) => i }) },
    series: { priceToCoordinate: (price: number) => 120 - price } });
  layer.setData(gaps, candles);
  layer.setOptions({ lead: 16 });
  layer.setZones(zones([signal(65)], []).zones);
  const view = layer.paneViews().find((v: any) => v.zOrder() === 'bottom');
  const context = { save: jest.fn(), restore: jest.fn(), fillRect: jest.fn() };
  view.renderer().draw({ useMediaCoordinateSpace: (draw: Function) => draw({ context, mediaSize: { width: 200 } }) });
  expect(context.fillRect).toHaveBeenCalledWith(65, 15, 71, 15);
  layer.setZones([]);
  expect(layer.paneViews()).toHaveLength(1);
});


const { buildSpotZones } = require('../public/btc-spot-chart/gap-boxes.js');
test.each(['ETHUSDT', 'ZECUSDT', 'WLDUSDT', 'IMXUSDT', 'CRVUSDT', 'ARBUSDT'] as const)(
  '%s uses its own Purple, Daily and gap sources',
  symbol => {
    const source = { symbol, venue: 'Binance Spot', from: h(0) * 1000, through: h(120) * 1000, purples: [signal(5)] };
    const fractals = { symbol, venue: 'Binance Spot', evaluatedThrough: new Date(h(120) * 1000).toISOString(),
      levels: [daily(24, 1)] };
    const chartGaps = buildGapBoxes({ symbol, venue: 'Binance Spot', records: candles.slice(0, 120).map(({ time }) => ({
      availableAt: time + 3600, candleTime: time, lower: 95, upper: 105
    })) }, h(120) * 1000, symbol);
    const result = buildSpotZones(source, fractals, candles, chartGaps, h(120) * 1000, symbol);
    expect(result.zones.map(({ phase }: { phase: string }) => phase)).toEqual(['impulse', 'correction']);
    expect(() => buildSpotZones({ ...source, symbol: 'BTCUSDT' }, fractals, candles, chartGaps, h(120) * 1000, symbol)).toThrow('Spot zone source');
    expect(() => buildSpotZones(source, { ...fractals, symbol: 'BTCUSDT' }, candles, chartGaps, h(120) * 1000, symbol)).toThrow('Spot zone source');
  }
);
