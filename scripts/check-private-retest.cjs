// Run after tsc. Optional argument: absolute path to the Playwright module.
const fs = require('node:fs');
const { createHash } = require('node:crypto');
const path = require('node:path');
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const os = require('node:os');

if (process.argv[2] !== '--fixture') {
  const temp = fs.mkdtempSync(path.join(os.tmpdir(), 'closed-retest-'));
  fs.symlinkSync(path.resolve(__dirname, '../public'), path.join(temp, 'public'), 'junction');
  const env = Object.fromEntries(['PATH', 'SystemRoot', 'TEMP', 'TMP', 'HOME', 'USERPROFILE', 'LOCALAPPDATA',
    'ProgramFiles', 'ProgramFiles(x86)', 'APPDATA'].map(k => [k, process.env[k]]));
  const result = spawnSync(process.execPath, [...process.execArgv, __filename, '--fixture', process.argv[2] || 'playwright'], {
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
const { rememberRetestEntry } = require('../dist/services/retestExecutionEvidence');
const entry = { intent: { signature: [market, 'GAP_DAILY', signal.time, signal.direction].join('|'), signal,
  outcome: 'CONFIRMED', phase: 'BROADCASTING', broadcastStartedAt: new Date(openedAt).toISOString() } };
rememberRetestEntry(market, entry, { ...position, market, size: -0.007, side: 'SHORT' });
const state = JSON.stringify({ gapDailyEntry: { receipts: entry.receipts } });
fs.writeFileSync('fixture.json', state, { flag: 'wx' });
const official = { ...position, market, subaccountNumber: 0, side: 'SHORT', status: 'CLOSED', id: 'fixture-only',
  size: '0', entryPrice: '56000', exitPrice: '55450', closedAt: new Date(openedAt + 2 * hour).toISOString(),
  sumOpen: '0.007', sumClose: '0.007', maxSize: '0.007', realizedPnl: '3.808871' };
let reads = 0, forbidden = 0, closed = false, outage = false;
const block = () => { forbidden++; throw Error('Forbidden in offline fixture'); };
require('axios').defaults.adapter = block;
const { DydxV4Client } = require('../dist/services/dydx_v4/dydxV4Client');
const client = {
  // Do not start background services or construct a wallet.
  init: () => new Promise(() => {}), initialized: true, wallet: { address: 'synthetic-account' },
  getRetestExecutionPositions: DydxV4Client.prototype.getRetestExecutionPositions,
  placeOrder: block, syncTrailingStop: block, syncTakeProfits: block, getAccountSnapshot: block,
  indexer: { account: { getSubaccountPerpetualPositions: async (...args) => {
    assert.deepEqual(args, ['synthetic-account', 0, 'CLOSED', 100, undefined, undefined]);
    reads++;
    if (outage) throw new Error('simulated outage');
    return { positions: closed ? [official] : [] };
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
      // Mobile covers a legacy placement predating the journal, with proof only on private disk.
      if (width === 390) {
        fs.writeFileSync('fixture.json', JSON.stringify({ gapDailyEntry: {} }));
        fs.mkdirSync('data', { recursive: true });
        fs.writeFileSync('data/retest-entry-proof.json', JSON.stringify({ version: 1,
          account: createHash('sha256').update('retest|0|synthetic-account').digest('hex'),
          receipts: entry.receipts }), { flag: 'wx' });
      }
      closed = false;
      let zoneGap = false, modelOpen = false;
      const page = await browser.newPage({ viewport: { width, height: 900 } });
      // Only accelerate the Retest refresh, leaving page startup and chart timers untouched.
      await page.addInitScript(() => {
        const timeout = window.setTimeout.bind(window);
        window.setTimeout = (fn, delay, ...args) => {
          if (delay === 60000 && String(fn).includes('loadExecutions')) {
            window.nextExecutionRefresh = fn;
            return 0;
          }
          return timeout(fn, delay, ...args);
        };
      });
      page.setDefaultTimeout(6000);
      const errors = [];
      page.on('pageerror', e => errors.push(e.message));
      await page.routeWebSocket('**/*', socket => socket.close());
      await page.route('**/*', route => {
        const req = route.request(), url = new URL(req.url());
        if (url.origin !== base || req.method() !== 'GET') return route.abort();
        if (req.headers()['x-webhook-token']) assert.equal(url.pathname, endpoint);
        if (url.pathname === endpoint || url.pathname === '/decentrader/map' || url.pathname.startsWith('/assets/')) return route.continue();
        if (!['/open-liquidity/v2/green-retest', '/open-liquidity/v2/combo-retest', '/open-liquidity/v2/zone-retest'].includes(url.pathname)) return route.abort();
        const q = url.searchParams, strategy = q.get('strategy'), zone = strategy === 'zone';
        const trade = { signalAt: openedAt - hour, openedAt, closedAt: openedAt + hour, id: String(openedAt), direction: 'short',
          status: 'CLOSED', size: 0.012, entryPrice: 56000, exitPrice: 55400, sizingStop: 57000, initialStop: 56500,
          riskUsd: 6, grossPnl: 7.2, gapEdge: 56100, stops: [{ at: openedAt, price: 56500 }], yellows: [],
          costs: { netPnlUsd: 6.323084793, missingFundingHours: 1, entryFeeUsd: 0.4,
            exitFeeUsd: 0.476915207, fundingHours: 1 },
          ...(q.has('modes') && { entryMode: 'atr-purple' }), ...(zone && { entryPhase: 'correction' }) };
        if (modelOpen) Object.assign(trade, { status: 'OPEN', closedAt: undefined, exitPrice: undefined });
        const oldAt = openedAt - 6 * hour;
        const old = { ...trade, entryPhase: 'impulse', entryMode: 'atr', signalAt: oldAt - hour, openedAt: oldAt,
          closedAt: oldAt + hour, id: String(oldAt), costs: { ...trade.costs, netPnlUsd: 2 } };
        const candles = Array.from({ length: 14 }, (_, i) => ({ time: openedAt / 1000 + (i - 11) * 3600,
          open: 56600 - i * 60, low: 56450 - i * 60, high: 56630 - i * 60, close: 56540 - i * 60 }));
        return route.fulfill({ json: { market, strategy, riskBudgetUsd: Number(q.get('sizingBudget')), from: openedAt - 10 * hour,
          through: openedAt + 3 * hour, trades: zone ? (zoneGap ? [] : [old, trade]) : [trade],
          trade: q.get('id') === old.id ? old : trade, candles,
          sizingScenario: { equity: Number(q.get('sizingEquity')), sizingPolicy: 'risk-and-collateral', riskPct: 0.1 },
          ...(q.has('modes') && { modes: q.get('modes').split(',') }),
          ...(zone && { zone: { verifiedThrough: openedAt + (zoneGap ? -2 : 3) * hour } }) } });
      });
      await page.goto(base + '/decentrader/map?source=open-v2');
      const choose = value => page.locator('#btcReplayStrategy input[value="' + value + '"]').evaluate(el => el.click());
      const box = page.locator('#btcReplayExecution');
      await choose('atr-purple');
      await page.locator('#btcReplayComparisonStatus').filter({ hasText: 'ontbreekt' }).waitFor();
      assert.match(await page.locator('#btcReplayTrade option:checked').textContent(), /6,32.*Model/);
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
      const summary = page.locator('#btcReplaySummary');
      const amount = page.locator('#btcReplayTotalPnl');
      const picker = page.locator('#btcReplayTrade');
      const checkActual = async () => {
        await box.filter({ hasText: '3,808871 USDC' }).waitFor();
        await summary.filter({ hasText: '6,32' }).waitFor();
        assert.match(await box.textContent(), /0,007 BTC/);
        assert.match(await box.textContent(), /Model op echt volume.*3,69.*Actual minus model.*0,12/);
        assert.doesNotMatch(await summary.textContent(), /3,808871|0,007 BTC/);
        assert.match(await picker.locator('option:checked').getAttribute('label'), /6,32.*Model.*\u2713 dYdX/);
      };
      await page.locator('#btcReplayComparisonStatus').filter({ hasText: 'Geen bewezen' }).waitFor();
      assert.match(await page.locator('#btcReplayComparisonStatus').textContent(), /Geen bevestigde sluiting/);
      assert.match(total, /6,32/);
      assert.equal(await amount.textContent(), total);
      closed = true;
      const refresh = () => page.locator('#btcReplayLoadExecution').click();
      await page.evaluate(() => window.nextExecutionRefresh());
      await checkActual();
      assert.equal(await amount.textContent(), total);
      await page.locator('#btcReplayCanvas canvas').first().waitFor();
      await refresh();
      await checkActual();
      assert.equal(await picker.locator('option').count(), 1);
      await choose('combo');
      await page.locator('#btcReplayTitle').filter({ hasText: 'Combi' }).waitFor();
      await checkActual();
      assert.equal(await amount.textContent(), total);
      await choose('zone');
      await checkActual();
      assert.match(await amount.textContent(), /8,32/);
      assert.match(await page.locator('#btcReplayPhasePnl').textContent(), /Correctiestart.*6,32.*Impuls.*2,00/);
      assert.equal(await picker.locator('option').count(), 2);
      assert.equal(await picker.locator('option[label*="\u2713"]').count(), 1);
      await page.locator('#btcReplayYear').selectOption('2026');
      assert.match(await amount.textContent(), /8,32/);
      await page.locator('#btcTradeReplay').screenshot({ path: path.join(__dirname, '../dist/mixed-' + width + '.png') });
      const originalExit = official.closedAt;
      official.closedAt = '2026-12-31T23:05:00Z'; // 1 January in Amsterdam
      official.realizedPnl = '-1.25';
      await refresh();
      await box.filter({ hasText: '-1,25 USDC' }).waitFor();
      assert.match(await amount.textContent(), /8,32/);
      assert.equal(await picker.locator('option').count(), 2);
      assert.equal(await page.locator('#btcReplayYear option[value="2027"]').count(), 0);
      assert.equal(await page.locator('#btcReplayYear').inputValue(), '2026');
      official.realizedPnl = '3.808871';
      official.closedAt = originalExit;
      await page.locator('#btcReplayYear').selectOption('');
      await refresh();
      await checkActual();
      await page.locator('#btcReplayTestRisk').fill('12');
      await page.locator('#btcReplayTestRisk').blur();
      await page.locator('#btcReplayComparisonStatus').filter({ hasText: 'Eigen risicoscenario' }).waitFor();
      assert.equal(await page.locator('#btcReplayActual').isVisible(), false);
      assert.equal(await picker.locator('option[label*="\u2713"]').count(), 0);
      assert.match(await amount.textContent(), /8,32/);
      zoneGap = true;
      await page.locator('#btcReplayTestRisk').fill('');
      await page.locator('#btcReplayTestRisk').blur();
      await box.filter({ hasText: 'buiten Zone-archief' }).waitFor();
      assert.doesNotMatch(await box.textContent(), /6,323084793|3,808871/);
      await choose('atr-purple');
      await checkActual();
      modelOpen = true;
      await choose('combo');
      await page.locator('#btcReplayTitle').filter({ hasText: 'Combi' }).waitFor();
      await box.filter({ hasText: '3,808871 USDC' }).waitFor();
      assert.match(await picker.locator('option:checked').getAttribute('label'), /Geen gerealiseerde.*Model.*open/);
      assert.doesNotMatch(await box.textContent(), /Model op echt volume/);
      assert.match(await amount.textContent(), /0,00/);
      modelOpen = false;
      await choose('atr-purple');
      await checkActual();
      outage = true;
      await refresh();
      await page.locator('#btcReplayComparisonStatus').filter({ hasText: 'tijdelijk niet beschikbaar' }).waitFor();
      assert.match(await picker.locator('option:checked').textContent(), /6,32.*Model/);
      assert.equal(await picker.locator('option[label*="\u2713"]').count(), 0);
      assert.equal(await amount.textContent(), total);
      assert.doesNotMatch(await summary.textContent(), /3,808871/);
      outage = false;
      await refresh();
      await checkActual();
      await enter('');
      assert.equal(await amount.textContent(), total);
      assert.equal(await picker.locator('option[label*="\u2713"]').count(), 0);
      assert.equal(await box.textContent(), '');
      assert.doesNotMatch(await page.locator('#btcTradeReplay').textContent(), /3,808871|0,007 BTC/);
      assert.deepEqual(errors, []);
      await page.close();
      assert.equal(fs.readFileSync('fixture.json', 'utf8'), width === 390 ? '{"gapDailyEntry":{}}' : state);
      console.log(width, 'separate Actual, private reset, Combi, Zone, year boundary, open model, custom risk, Zone gap, outage passed');
    }
    assert.ok(reads >= 16);
    assert.equal(forbidden, 0);
  } catch (error) { console.error(error); process.exitCode = 1; }
  finally { await browser?.close(); server.closeAllConnections(); server.close(); }
});
