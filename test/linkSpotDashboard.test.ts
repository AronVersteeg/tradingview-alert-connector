import express from 'express';
import type { AddressInfo } from 'node:net';
import { btcSpotChartRouter } from '../src/controllers/btcSpotChart';
import { linkSpotChartFeed } from '../src/services/binanceSpotChart';
import { linkFractalProjectionFeed } from '../src/services/btcFractalProjections';
import { linkIntrusionFuturesDeltaFeed } from '../src/services/intrusionFuturesDelta';
import { linkIntrusionSpotPocFeed } from '../src/services/intrusionSpotPoc';
import { archivedContinuation } from '../src/research/greenContinuation';
import { readRetestHistory } from '../src/research/greenRetestHistory';
import { buildPurpleFlexRetest, readTrackingReplay } from '../src/research/retestTracking';
import { readZoneRetestArchive, readZoneRetestTracking } from '../src/research/zoneRetest';
import { buildComboRetest } from '../src/research/comboRetest';
import { readSpotZoneGeometry } from '../src/services/spotZoneGeometry';
import { readRetestFunding } from '../src/research/retestCosts';

const market = 'LINK-USD', symbol = 'LINKUSDT';
const { streamCandle } = require('../public/btc-spot-chart/data.js');

test('LINK routes dispatch to their own feeds and refuse invalid annotation hours', async () => {
  const hour = Math.floor(Date.now() / 3600000) * 3600 - 3600;
  const server = express().use(btcSpotChartRouter).listen(0, '127.0.0.1');
  try {
    await new Promise<void>(resolve => server.once('listening', resolve));
    const root = 'http://127.0.0.1:' + (server.address() as AddressInfo).port + '/open-liquidity/v2/link-';
    for (const [feed, method, url] of [
      [linkSpotChartFeed, 'page', 'spot-candles'],
      [linkFractalProjectionFeed, 'snapshot', 'spot-fractal-projections'],
      [linkIntrusionSpotPocFeed, 'snapshot', 'intrusion-spot-poc?hour=' + hour],
      [linkIntrusionFuturesDeltaFeed, 'snapshot', 'intrusion-futures-delta?hours=' + hour]
    ] as const) {
      expect(feed).toMatchObject({ symbol });
      const read = jest.spyOn(feed as any, method).mockResolvedValue({ symbol, url });
      const response = await fetch(root + url);
      expect(response.status).toBe(200);
      expect(await response.json()).toEqual({ symbol, url });
      expect(read).toHaveBeenCalledTimes(1);
    }
    expect((await fetch(root + 'intrusion-spot-poc?hour=' + (hour + 3600))).status).toBe(400);
    expect((await fetch(root + 'intrusion-futures-delta?hours=oops')).status).toBe(400);
  } finally {
    jest.restoreAllMocks();
    server.close();
  }
});

test('LINK live candles require matching envelope and kline symbols', () => {
  const t = Date.UTC(2026, 11, 12), T = t + 3599999;
  const msg = { e: 'kline', s: symbol, E: T, k: { s: symbol, i: '1h', x: true, t, T,
    o: '7.2', h: '7.61', l: '7.10', c: '7.3', v: '1', q: '7.3' } };
  expect(streamCandle(msg, symbol)).toMatchObject({ close: 7.3, closed: true });
  expect(streamCandle({ ...msg, s: 'BTCUSDT' }, symbol)).toBeNull();
  expect(streamCandle({ ...msg, k: { ...msg.k, s: 'DOGEUSDT' } }, symbol)).toBeNull();
});

test('LINK archive powers Spot, Flex, Combi and Zone but never live recovery', async () => {
  const zone = readZoneRetestArchive(market);
  const source = readZoneRetestTracking(market, zone);
  expect(zone.through).toBe(Date.UTC(2026, 11, 22, 9));
  const geometry = await readSpotZoneGeometry(market, '', zone.through);
  expect(geometry?.boxes.length).toBeGreaterThan(0);
  const result = buildComboRetest(market, ['atr'], undefined, source, zone);
  expect(result.trades.length).toBe(109);
  for (const t of result.trades) {
    expect(t.entryPhase === 'correction' ? ['atr-purple', 'purple'] : ['atr']).toContain(t.entryMode);
  }
  const load = jest.fn(() => undefined);
  const archived = await readTrackingReplay(market, load, true);
  expect(archived.tail).toBeUndefined();
  expect(readRetestFunding(market)?.lastHour).toBe(zone.through - 3600000);
  expect(load).not.toHaveBeenCalled();
  expect(archived.tracking).toMatchObject({ verifiedThrough: zone.through, issue: 'archive-snapshot' });
  expect(buildComboRetest(market, ['atr', 'purple'], undefined, archived).trades.length).toBeGreaterThan(0);
  expect((await buildPurpleFlexRetest(archived)).result.trades.length).toBe(33);
  expect(readRetestHistory(market, 'green')).toBeUndefined();
  expect(readRetestHistory(market, 'purple')).toBeUndefined();
  expect(archivedContinuation(market)).toBeUndefined();
}, 20000);
