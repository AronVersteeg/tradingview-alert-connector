import { retestTradeMarkers } from '../src/research/greenRetestHistory';
const { purpleCloseTimeframes, RetestCandleTimeLabels } =
  require('../public/btc-spot-chart/gap-weekly-breakouts.js');
const hour = 3600;
const closeAt = (h: number) => Date.UTC(2026, 11, 16, h) / 1000;
const signal = (h: number, close = 99, direction: 'short' | 'long' = 'short') =>
  ({ time: closeAt(h) - hour, closedAt: closeAt(h), close, direction, dailyLevels: [100] });
const candles = (h: number, close = 99) =>
  new Map(Array.from({ length: 12 }, (_, i) => [closeAt(h) - (i + 1) * hour, close]));
const states = (marker: ReturnType<typeof signal>, history = candles(8)) =>
  purpleCloseTimeframes(marker, history).map(({ state }: { state: string }) => state);

test('UTC 08:00 confirms 1/2/4/8 but not 12; 12:00 confirms 1/2/4/12', () => {
  expect(states(signal(8))).toEqual(['confirmed', 'confirmed', 'confirmed', 'confirmed', 'not-closed']);
  expect(states(signal(12), candles(12))).toEqual(['confirmed', 'confirmed', 'confirmed', 'not-closed', 'confirmed']);
  expect(states(signal(9), candles(9))).toEqual(['confirmed', 'not-closed', 'not-closed', 'not-closed', 'not-closed']);
});

test('missing component hours never confirm a higher candle', () => {
  const history = candles(8);
  history.delete(closeAt(8) - 5 * hour);
  expect(states(signal(8), history)).toEqual(['confirmed', 'confirmed', 'confirmed', 'unknown', 'not-closed']);
  expect(states({ ...signal(8), dailyLevels: [] })).toEqual(['unknown', 'unknown', 'unknown', 'unknown', 'not-closed']);
});

test('close must be strictly beyond each broken Daily, using trade direction', () => {
  expect(states(signal(8, 101, 'long'), candles(8, 101))[3]).toBe('confirmed');
  expect(states(signal(8, 100, 'long'), candles(8, 100))[3]).toBe('not-beyond');
  expect(states({ ...signal(8), dailyLevels: [99, 100] })[3]).toBe('not-beyond');
  expect(states(signal(8, 99, 'long'))[3]).toBe('not-beyond');
});

test('Retest marker exposes Daily levels only when requested, not by guessing', () => {
  const s = signal(8);
  const trade = { signalAt:s.time * 1000, openedAt:s.closedAt * 1000, direction:s.direction, status:'CLOSED' };
  expect(retestTradeMarkers([s], [trade], true)[0]?.dailyLevels).toEqual([100]);
  expect(retestTradeMarkers([s], [trade])[0]?.dailyLevels).toBeUndefined();
});

test('overlay preserves timestamp and draws filled, gray and unknown boxes', () => {
  const s = signal(8); const history = candles(8); history.delete(closeAt(8) - 5 * hour);
  const labels = new RetestCandleTimeLabels('Europe/Amsterdam');
  labels.attached({ chart:{ timeScale:()=>({timeToCoordinate:()=>150}) }, requestUpdate:()=>{} });
  labels.setData([{ time:s.time, color:'#ba68c8', cells:purpleCloseTimeframes(s,history) }]);
  const calls: Array<[string,string]> = [];
  const noop=()=>{};
  const ctx={ fillStyle:'', save:noop,restore:noop,beginPath:noop,rect:noop,clip:noop,setLineDash:noop,fillRect:noop,
    strokeRect:noop,measureText:(value:string)=>({width:value.length*6}),fillText(value:string){ calls.push([value,this.fillStyle]); } };
  labels.draw({ useMediaCoordinateSpace:(fn:Function)=>fn({context:ctx,mediaSize:{width:300,height:130}}) });
  expect(calls[0]?.[0]).toMatch(/^16-12-2026,? 08:00$/);
  expect(calls.slice(1).map(([value])=>value)).toEqual(['1','2','4','8?','12']);
  expect(labels.getLabels()[0].cells.map(({state}: {state:string})=>state)).toEqual(states(s,history));
});
