// Local browser smoke test after tsc. Historical Spot prices and Purple signals;
// real Daily pivots, mock transport, no exchange or application server.
const assert = require('node:assert/strict');
const path = require('node:path');
const fs = require('node:fs');
const { chromium } = require(process.argv[3] || 'playwright');
const { readSpotZoneGeometry } = require('../dist/services/spotZoneGeometry');
const { readRetestHistory } = require('../dist/research/greenRetestHistory');
const { buildDailyFractalHistory } = require('../dist/services/binanceDailyFractalHistory');
const H = 3600000, end = Date.parse('2026-12-17T09:00:00Z');
const now = end + 180000, iso = t => new Date(t).toISOString();
const venue = 'Binance Spot', root = path.resolve(__dirname, '../public');
async function check(browser, asset, mobile) {
  const name = asset.toLowerCase(), symbol = asset + 'USDT', market = asset + '-USD';
  const geometry = await readSpotZoneGeometry(market, 'dist/no-history-fixture', now);
  const { from, through, signals } = readRetestHistory(market, 'purple').context;
  const raw = JSON.parse(fs.readFileSync(path.join(process.argv[2], asset === 'DOGE' ? 'offline-input' : 'input', asset + '.json')));
  const records = buildDailyFractalHistory(raw.daily.map(([openTime, closeTime, high, low]) =>
    ({ openTime, closeTime, high, low })), market, symbol);
  const rows = raw.spot.filter(r => r[0] < end).slice(-3000).map(([time,,open,high,low,close]) =>
    ({ time: time / 1000, closed: true, open, high, low, close, volume: 1, quoteVolume: close }));
  const frames = rows.slice(-500).map((c, i) => ({ ...c, i, price: c.close, startedAtMs: c.time * 1000,
    t: iso(c.time * 1000).slice(0, 19).replace('T', ' ') }));
  const gaps = frames.map(c => {
    const [,,left,right] = geometry.boxes.find(([a,b]) => a <= c.time + 3600 && b > c.time + 3600) || geometry.boxes.at(-1);
    return { left, right, width: right - left, leftEdge: { leverage: 10, relativeCount: 1 }, rightEdge: { leverage: 10, relativeCount: 1 } };
  });
  const context = await browser.newContext({ viewport: mobile ? { width: 390, height: 844 } : { width: 1440, height: 1000 }, isMobile: mobile, hasTouch: mobile });
  await context.addInitScript(t => { Date.now = () => t; window.WebSocket = class { close() {} }; }, now);
  const errors = [];
  await context.route('**/*', route => {
    const req = route.request(), url = new URL(req.url()), p = url.pathname;
    if (req.method() !== 'GET') { errors.push(req.method()); return route.abort(); }
    if (p === '/decentrader/map') return route.fulfill({ path: path.join(root, 'decentrader_liquidity_timelapse.html') });
    if (p.startsWith('/assets/')) {
      const file = path.resolve(root, p.slice(8));
      if (file.startsWith(root + path.sep) && fs.existsSync(file)) return route.fulfill({ path: file, ...(p.endsWith('.mjs') ? { contentType: 'text/javascript' } : {}) });
    }
    const json = body => route.fulfill({ json: body, headers: { 'Access-Control-Allow-Origin': '*' } });
    if (p.endsWith('/' + name + '-spot-candles')) {
      const before = Number(url.searchParams.get('before')) || end;
      const eligible = rows.filter(r => r.time * 1000 < before);
      return json({ symbol, venue, interval: '1h', fetchedAt: iso(now), candles: eligible.slice(-1000), hasMore: eligible.length > 1000 });
    }
    if (p.endsWith('/' + name + '-spot-zones')) return json({ symbol, venue, from, through, purples: signals, geometry });
    if (p.endsWith('/' + name + '-spot-fractal-projections')) {
      const period = { symbol, venue, latestClosedCandleAt: iso(end-1), records: [] };
      return json({ symbol, venue, evaluatedThrough: iso(end), daily: { ...period,
        latestClosedCandleAt: iso(raw.daily.at(-1)[1]), records }, weekly: period, monthly: period });
    }
    if (p === '/open-liquidity/v2/liquidity-timelapse') return json({ source: { market, sourceStatuses: [{ name: 'Binance Spot ' + symbol + ' 1H', ok: true }] },
      modelVersion: geometry.modelVersion, range: { minPrice: Math.min(...gaps.map(g => g.left)), maxPrice: Math.max(...gaps.map(g => g.right)) },
      frames, gaps, events: [], intrusionBenchmarks: { history: [] }, delayHistory: { records: [] } });
    return route.fulfill({ status: 503, json: { error: 'unavailable in fixture' } });
  });
  const page = await context.newPage();
  page.on('pageerror', e => errors.push(e.message));
  await page.goto('http://127.0.0.1:4318/decentrader/map?source=open-v2' + (asset === 'BTC' ? '' : '-' + name), { waitUntil: 'domcontentloaded' });
  await page.locator('#btcSpotChartPanel').scrollIntoViewIfNeeded();
  await page.waitForFunction(() => window.btcSpotChart?.getCandles().length === 3000, null, { timeout: 18000 })
    .catch(async e => { throw Error([asset, e.message, errors, await page.locator('#spotChartMessage').textContent(), await page.locator('#spotChartZoneStatus').textContent()].join(' ')); });
  for (const phase of ['impulse', 'correction']) {
  const result = await page.evaluate(phase => {
    const api = window.btcSpotChart;
    const t = Date.parse('2026-11-01T00:00:00Z') / 1000;
    const boxes = api.getZones().filter(z => z.toTime < t && z.phase === phase);
    const zone = boxes.sort((a,b) => b.toTime-b.fromTime-(a.toTime-a.fromTime))[0];
    if (!zone) return { count: 0, status: document.querySelector('#spotChartZoneStatus').textContent };
    api.chart.timeScale().setVisibleRange({ from: zone.fromTime - 3600 * 8, to: zone.toTime + 3600 * 8 });
    return { phase, count: boxes.length, date: new Date(zone.fromTime * 1000).toISOString() };
  }, phase);
  assert(result.count > 0, JSON.stringify({ asset, result, errors }));
  const pixels = () => page.evaluate(async phase => {
    await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
    let count = 0;
    for (const canvas of document.querySelectorAll('#spotChartCanvas canvas')) {
      if (!canvas.width || !canvas.height) continue;
      const data = canvas.getContext('2d').getImageData(0,0,canvas.width,canvas.height).data;
      for (let i=0; i<data.length; i+=4) if (phase === 'impulse'
        ? data[i] < 30 && data[i+1] > 68 && data[i+1] < 110 && data[i+2] < 55
        : data[i] > 55 && data[i] < 85 && data[i+1] < 30 && data[i+2] > 65 && data[i+2] < 95) count++;
    }
    return count;
  }, phase);
  const on = await pixels();
  await page.locator('#spotChartZones').uncheck();
  const off = await pixels();
  console.log(asset, mobile ? 'mobile' : 'desktop', result, 'pixels', on, off, errors);
  assert(on > off + 200);
  assert.equal(errors.length, 0);
  await page.locator('#spotChartZones').check();
  }
  await context.close();
}
(async () => {
  const browser = await chromium.launch({ channel: 'msedge', headless: true });
  try { for (const a of ['BTC','ETH','ZEC','DOGE']) await check(browser, a, a === 'ETH' || a === 'DOGE'); }
  finally { await browser.close(); }
})().catch(e => { console.error(e.message); process.exitCode = 1; });
