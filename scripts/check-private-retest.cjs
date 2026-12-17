// Run after tsc. Optional argument: absolute path to the Playwright module.
const fs = require('node:fs');
const path = require('node:path');
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const os = require('node:os');

if (process.argv[2] !== '--fixture') {
  const temp = fs.mkdtempSync(path.join(os.tmpdir(), 'closed-retest-'));
  fs.symlinkSync(path.resolve(__dirname, '../public'), path.join(temp, 'public'), 'junction');
  const env = Object.fromEntries(['PATH', 'SystemRoot', 'TEMP', 'TMP', 'HOME', 'USERPROFILE', 'LOCALAPPDATA',
    'ProgramFiles', 'ProgramFiles(x86)', 'APPDATA'].map(k => [k, process.env[k]]));
  const result = spawnSync(process.execPath, [__filename, '--fixture', process.argv[2] || 'playwright'], {
    cwd: temp, stdio: 'inherit', timeout: 60000,
    env: { ...env, DECENTRADER_API_TOKEN: 'synthetic-only', OPEN_LIQUIDITY_V2_BTC_INTRUSION_STATE_FILE: path.join(temp, 'fixture.json') }
  });
  process.exit(result.status ?? 1);
}

const { chromium } = require(process.argv[3]);
const express = require('express');
const hour = 3600000, market = 'BTC-USD', openedAt = Date.parse('2026-12-15T07:00:00Z');
const signal = { time: (openedAt - hour) / 1000, closedAt: openedAt / 1000, direction: 'short', setup: 'atr-purple-line' };
const position = { createdAt: new Date(openedAt + 5000).toISOString(), createdAtHeight: '123456789' };
const state = JSON.stringify({ gapDailyEntry: {
  intent: { signature: [market, 'GAP_DAILY', signal.time, signal.direction].join('|'), signal, outcome: 'CONFIRMED' },
  atrPurpleParent: { signalClosedAt: openedAt, direction: 'short', position }
} });
fs.writeFileSync('fixture.json', state, { flag: 'wx' });
const official = { ...position, market, subaccountNumber: 0, side: 'SHORT', status: 'CLOSED', id: 'fixture-only',
  size: '0', entryPrice: '56000', exitPrice: '55450', closedAt: new Date(openedAt + 2 * hour).toISOString(),
  sumOpen: '0.007', sumClose: '0.007', maxSize: '0.007', realizedPnl: '3.808871' };
let reads = 0, forbidden = 0;
const block = () => { forbidden++; throw Error('Forbidden in offline fixture'); };
require('axios').defaults.adapter = block;
const { DydxV4Client } = require('../dist/services/dydx_v4/dydxV4Client');
const client = {
  // Do not start background services or construct a wallet.
  init: () => new Promise(() => {}), initialized: true, wallet: { address: 'synthetic-account' },
  getRetestExecutionPositions: DydxV4Client.prototype.getRetestExecutionPositions,
  placeOrder: block, syncTrailingStop: block, syncTakeProfits: block, getAccountSnapshot: block,
  indexer: { account: { getSubaccountPerpetualPositions: async (...args) => {
    assert.deepEqual(args, ['synthetic-account', 0, 'CLOSED', 100]);
    reads++;
    return { positions: [official] };
  } } }
};
const registry = require.resolve('../dist/services/dexRegistry');
require.cache[registry] = { loaded: true, exports: { DexRegistry: class { getDex() { return client; } } } };
const app = express();
app.use(express.json(), require('../dist/controllers').default);
const server = app.listen(0, '127.0.0.1', async () => {
  let browser;
  try {
    const base = 'http://127.0.0.1:' + server.address().port;
    const endpoint = '/open-liquidity/v2/retest-executions';
    for (const suffix of ['', '&token=synthetic-only']) {
      const r = await fetch(base + endpoint + '?market=BTC-USD' + suffix);
      assert.equal(r.status, 401);
      assert.equal(r.headers.get('cache-control'), 'private, no-store');
      assert.doesNotMatch(await r.text(), /3.808871/);
    }
    for (const m of ['DOGE-USD', 'PEPE-USD']) assert.equal((await fetch(base + endpoint + '?market=' + m,
      { headers: { 'X-Webhook-Token': 'synthetic-only' } })).status, 403);
    assert.equal(reads, 0);
    browser = await chromium.launch({ channel: 'msedge', headless: true });
    for (const width of [1440, 390]) {
      const page = await browser.newPage({ viewport: { width, height: 900 } });
      page.setDefaultTimeout(6000);
      const errors = [];
      page.on('pageerror', e => errors.push(e.message));
      await page.routeWebSocket('**/*', socket => socket.close());
      await page.route('**/*', route => {
        const req = route.request(), url = new URL(req.url());
        if (url.origin !== base || req.method() !== 'GET') return route.abort();
        if (req.headers()['x-webhook-token']) assert.equal(url.pathname, endpoint);
        if (url.pathname === endpoint || url.pathname === '/decentrader/map' || url.pathname.startsWith('/assets/')) return route.continue();
        if (!['/open-liquidity/v2/green-retest', '/open-liquidity/v2/zone-retest'].includes(url.pathname)) return route.abort();
        const q = url.searchParams, strategy = q.get('strategy'), zone = strategy === 'zone';
        const trade = { signalAt: openedAt - hour, openedAt, closedAt: openedAt + hour, id: String(openedAt), direction: 'short',
          status: 'CLOSED', size: 0.012, entryPrice: 56000, exitPrice: 55400, sizingStop: 57000, initialStop: 56500,
          riskUsd: 6, grossPnl: 7.2, costs: { netPnlUsd: 6.323084793, missingFundingHours: 1 }, yellows: [] };
        return route.fulfill({ json: { market, strategy, riskBudgetUsd: 15, from: openedAt - 10 * hour,
          through: openedAt + 3 * hour, trades: zone ? [] : [trade], trade, candles: [],
          sizingScenario: { equity: 150, sizingPolicy: 'risk-and-collateral' },
          ...(zone && { zone: { verifiedThrough: openedAt - 2 * hour }, modes: q.get('modes').split(',') }) } });
      });
      await page.goto(base + '/decentrader/map?source=open-v2');
      const choose = value => page.locator('#btcReplayStrategy input[value="' + value + '"]').evaluate(el => el.click());
      const box = page.locator('#btcReplayExecution');
      await choose('atr-purple');
      await page.locator('#btcReplayComparisonStatus').filter({ hasText: 'ontbreekt' }).waitFor();
      const total = await page.locator('#btcReplayTotalPnl').textContent();
      const enter = value => page.locator('#manualOverrideToken').evaluate((el, token) => {
        el.value = token;
        el.dispatchEvent(new Event('input'));
        el.dispatchEvent(new Event('change'));
      }, value);
      await enter('invalid');
      await page.locator('#btcReplayComparisonStatus').filter({ hasText: 'niet geaccepteerd' }).waitFor();
      assert.equal(await box.textContent(), '');
      const reply = page.waitForResponse(r => r.url().includes(endpoint));
      await enter('synthetic-only');
      const payload = await (await reply).text();
      assert.doesNotMatch(payload, /synthetic-account|createdAtHeight|fixture-only|signature/);
      await box.filter({ hasText: '3,808871 USDC' }).waitFor();
      assert.match(await box.textContent(), /6,323084793 USD/);
      assert.match(await box.textContent(), /0,007 BTC/);
      assert.match(await box.textContent(), /Niet berekend/);
      assert.equal(await page.locator('#btcReplayTotalPnl').textContent(), total);
      await choose('zone');
      await box.filter({ hasText: 'buiten Zone-archief' }).waitFor();
      assert.doesNotMatch(await box.textContent(), /6,323084793/);
      await choose('atr-purple');
      await box.filter({ hasText: '6,323084793' }).waitFor();
      await enter('');
      assert.equal(await box.textContent(), '');
      assert.deepEqual(errors, []);
      await page.close();
      console.log(width, 'authorized auto-link, no token, denied, clear, original model, Zone gap passed');
    }
    assert.equal(reads, 6);
    assert.equal(forbidden, 0);
    assert.equal(fs.readFileSync('fixture.json', 'utf8'), state);
  } catch (error) { console.error(error); process.exitCode = 1; }
  finally { await browser?.close(); server.closeAllConnections(); server.close(); }
});
