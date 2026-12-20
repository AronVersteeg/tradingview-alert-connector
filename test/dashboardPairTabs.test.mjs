import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import assert from 'node:assert/strict';

test('main dashboard offers only the three live pairs and DOGE observation', () => {
  const page = readFileSync(new URL('../public/decentrader_liquidity_timelapse.html', import.meta.url), 'utf8');
  const nav = page.match(/<nav class="map-nav-tabs"[^>]*>([\s\S]*?)<\/nav>/);
  assert.ok(nav);
  const links = [...nav[1].matchAll(/<a class="map-nav-tab" id="([^"]+)" href="([^"]+)">([^<]+)<\/a>/g)];
  assert.deepEqual(links.map(([, id, href, label]) => [id, href, label]), [
    ['pairTabBtc', '/decentrader/map', 'BTC'],
    ['pairTabEth', '/decentrader/map?source=open-v2-eth', 'ETH'],
    ['pairTabZec', '/decentrader/map?source=open-v2-zec', 'ZEC'],
    ['pairTabDoge', '/decentrader/map?source=open-v2-doge', 'DOGE'],
  ]);
  assert.match(page, /trade-replay\.js\?v=actual-1/);
  assert.deepEqual([...page.matchAll(/name="retest-strategy" value="([^"]+)"/g)].map(match => match[1]),
    ['green', 'purple', 'atr', 'atr-purple', 'atr-purple-plus', 'combo', 'zone']);
  assert.match(page, /id="btcReplayActual"/);
});
