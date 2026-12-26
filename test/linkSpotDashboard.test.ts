import express from 'express';
import type { AddressInfo } from 'node:net';
import { btcSpotChartRouter } from '../src/controllers/btcSpotChart';
import { linkSpotChartFeed, trxSpotChartFeed, avaxSpotChartFeed } from '../src/services/binanceSpotChart';
import { linkFractalProjectionFeed, trxFractalProjectionFeed, avaxFractalProjectionFeed } from '../src/services/btcFractalProjections';
import { linkIntrusionFuturesDeltaFeed, trxIntrusionFuturesDeltaFeed, avaxIntrusionFuturesDeltaFeed } from '../src/services/intrusionFuturesDelta';
import { linkIntrusionSpotPocFeed, trxIntrusionSpotPocFeed, avaxIntrusionSpotPocFeed } from '../src/services/intrusionSpotPoc';
import { archivedContinuation } from '../src/research/greenContinuation';
import { readRetestHistory } from '../src/research/greenRetestHistory';
import { buildPurpleFlexRetest, readTrackingReplay } from '../src/research/retestTracking';
import { readZoneRetestArchive, readZoneRetestTracking } from '../src/research/zoneRetest';
import { buildComboRetest } from '../src/research/comboRetest';
import { readSpotZoneGeometry } from '../src/services/spotZoneGeometry';
import { readRetestFunding } from '../src/research/retestCosts';

import { retestSizing } from '../src/research/retestSizing';
import { optionalZones } from '../src/services/paperMarkets';
const { streamCandle } = require('../public/btc-spot-chart/data.js');

describe.each([
  ['LINK-USD', linkSpotChartFeed, linkFractalProjectionFeed, linkIntrusionSpotPocFeed, linkIntrusionFuturesDeltaFeed],
  ['TRX-USD', trxSpotChartFeed, trxFractalProjectionFeed, trxIntrusionSpotPocFeed, trxIntrusionFuturesDeltaFeed],
  ['AVAX-USD', avaxSpotChartFeed, avaxFractalProjectionFeed, avaxIntrusionSpotPocFeed, avaxIntrusionFuturesDeltaFeed]
] as const)('%s Spot dashboard', (market, spot, fractals, poc, delta) => {
const symbol = market.replace('-USD', 'USDT');
const asset = market.split('-')[0].toLowerCase();

test('routes dispatch to their own feeds and refuse invalid annotation hours', async () => {
  const hour = Math.floor(Date.now() / 3600000) * 3600 - 3600;
  const server = express().use(btcSpotChartRouter).listen(0, '127.0.0.1');
  try {
    await new Promise<void>(resolve => server.once('listening', resolve));
    const root = 'http://127.0.0.1:' + (server.address() as AddressInfo).port + '/open-liquidity/v2/' + asset + '-';
    for (const [feed, method, url] of [
      [spot, 'page', 'spot-candles'],
      [fractals, 'snapshot', 'spot-fractal-projections'],
      [poc, 'snapshot', 'intrusion-spot-poc?hour=' + hour],
      [delta, 'snapshot', 'intrusion-futures-delta?hours=' + hour]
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

test('live candles require matching envelope and kline symbols', () => {
  const t = Date.UTC(2026, 11, 12), T = t + 3599999;
  const msg = { e: 'kline', s: symbol, E: T, k: { s: symbol, i: '1h', x: true, t, T,
    o: '7.2', h: '7.61', l: '7.10', c: '7.3', v: '1', q: '7.3' } };
  expect(streamCandle(msg, symbol)).toMatchObject({ close: 7.3, closed: true });
  expect(streamCandle({ ...msg, s: 'BTCUSDT' }, symbol)).toBeNull();
  expect(streamCandle({ ...msg, k: { ...msg.k, s: 'DOGEUSDT' } }, symbol)).toBeNull();
});

test('archive powers Spot, Flex, Combi and Zone but never live recovery', async () => {
  const zone = readZoneRetestArchive(market);
  const source = readZoneRetestTracking(market, zone);
  expect(zone.through).toBe(Date.UTC(2026, 11, 22, 9));
  const geometry = await readSpotZoneGeometry(market, '', zone.through);
  expect(geometry?.boxes.length).toBeGreaterThan(0);
  const { modes, step } = optionalZones[market];
  const order = modes.split(',') as Parameters<typeof buildComboRetest>[1];
  const sizing = retestSizing(market, {stepSize: step, initialMarginFraction: .1, observedAt: new Date(zone.through).toISOString()}, 15, 150);
  const result = buildComboRetest(market, order, sizing, source, zone);
  const closed = result.trades.filter(t => t.status === 'CLOSED');
  expect(closed).toHaveLength({link:108,trx:90,avax:86}[asset]);
  expect(closed.reduce((n,t) => n + t.costs!.netPnlUsd!, 0)).toBeCloseTo(
    market === 'TRX-USD' ? 229.926629 : market === 'AVAX-USD' ? 196.177924 : 341.776563, 5);
  expect(result.trades.length).toBe(closed.length + (market === 'TRX-USD' ? 0 : 1));
  for (const t of result.trades) {
    expect(t.entryPhase === 'correction' ? ['atr-purple', 'purple'] : order).toContain(t.entryMode);
  }
  const load = jest.fn(() => undefined);
  const archived = await readTrackingReplay(market, load, true);
  expect(archived.tail).toBeUndefined();
  expect(readRetestFunding(market)?.lastHour).toBe(zone.through - 3600000);
  expect(load).not.toHaveBeenCalled();
  expect(archived.tracking).toMatchObject({ verifiedThrough: zone.through, issue: 'archive-snapshot' });
  expect(buildComboRetest(market, ['atr', 'purple'], undefined, archived).trades.length).toBeGreaterThan(0);
  const flex = await buildPurpleFlexRetest(archived);
  expect(flex.result.trades.length).toBeGreaterThan(0);
  if (market === 'LINK-USD') expect(flex.result.trades.length).toBe(33);
  expect(readRetestHistory(market, 'green')).toBeUndefined();
  expect(readRetestHistory(market, 'purple')).toBeUndefined();
  expect(archivedContinuation(market)).toBeUndefined();
}, 20000);
});
