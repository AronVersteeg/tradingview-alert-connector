import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';

test('coincident Purple retains an outline without moving or widening other hours', () => {
  const { GapWeeklyBreakoutPrimitive } = createRequire(import.meta.url)('../public/btc-spot-chart/gap-weekly-breakouts.js');
  const line = new GapWeeklyBreakoutPrimitive('#ba68c8');
  line.attached({ chart: { timeScale: () => ({ timeToCoordinate: time => time }) } });
  line.setData([{ time: 10 }, { time: 20 }]);
  const strokes = [];
  const context = new Proxy({ moveTo(x) { strokes.push([x, this.lineWidth]); } },
    { get: (target, key) => target[key] ?? (() => {}) });
  const target = { useMediaCoordinateSpace: draw => draw({ context, mediaSize: { width: 100, height: 100 } }) };
  line.setOutlineTimes(new Set([10]));
  line.draw(target);
  line.setOutlineTimes(undefined);
  line.draw(target);
  assert.deepEqual(strokes, [[10.5, 5], [20.5, 1], [10.5, 1], [20.5, 1]]);
});

test('main dashboard offers the seven Zone tabs and all Retest modes', () => {
  const page = readFileSync(new URL('../public/decentrader_liquidity_timelapse.html', import.meta.url), 'utf8');
  const nav = page.match(/<nav class="map-nav-tabs"[^>]*>([\s\S]*?)<\/nav>/);
  assert.ok(nav);
  const links = [...nav[1].matchAll(/<a class="map-nav-tab" id="([^"]+)" href="([^"]+)">([^<]+)<\/a>/g)];
  assert.deepEqual(links.map(([, id, href, label]) => [id, href, label]), [
    ['pairTabBtc', '/decentrader/map', 'BTC'],
    ['pairTabEth', '/decentrader/map?source=open-v2-eth', 'ETH'],
    ['pairTabZec', '/decentrader/map?source=open-v2-zec', 'ZEC'],
    ['pairTabDoge', '/decentrader/map?source=open-v2-doge', 'DOGE'],
    ['pairTabLink', '/decentrader/map?source=open-v2-link', 'LINK'],
    ['pairTabTrx', '/decentrader/map?source=open-v2-trx', 'TRX'],
    ['pairTabAvax', '/decentrader/map?source=open-v2-avax', 'AVAX'],
  ]);
  assert.match(page, /trade-replay\.js\?v=zone-7/);
  assert.deepEqual([...page.matchAll(/name="retest-strategy" value="([^"]+)"/g)].map(match => match[1]),
    ['green', 'purple', 'purple-flex', 'atr', 'atr-purple', 'atr-purple-plus', 'combo', 'zone']);
  assert.match(page, /id="btcReplayActual"/);
  assert.match(page, /id="spotChartIntrusionDailyBreaks" checked/);
  assert.match(page, /id="spotChartAtrPurple" checked/);
  assert.doesNotMatch(page, /id="spotChartPurpleFlex" checked/);
});
