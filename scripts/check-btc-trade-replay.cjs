// After tsc: node scripts/check-btc-trade-replay.cjs [Playwright module] [optional private, local positions.json]
// No real client, credentials, background jobs or external requests.
const fs = require('node:fs');
const path = require('node:path');
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const os = require('node:os');

if (process.argv[2] !== '--fixture') {
  const temp = fs.mkdtempSync(path.join(os.tmpdir(), 'closed-indexer-'));
  fs.symlinkSync(path.resolve(__dirname, '../public'), path.join(temp, 'public'), 'junction');
  const env = Object.fromEntries(['PATH', 'SystemRoot', 'TEMP', 'TMP', 'HOME', 'USERPROFILE', 'LOCALAPPDATA',
    'ProgramFiles', 'ProgramFiles(x86)', 'APPDATA'].map(k => [k, process.env[k]]));
  const result = spawnSync(process.execPath, [...process.execArgv, __filename, '--fixture', process.argv[2] || 'playwright',
    process.argv[3] ? path.resolve(process.argv[3]) : ''], {
    cwd: temp, stdio: 'inherit', timeout: 100000,
    env: { ...env, DECENTRADER_API_TOKEN: 'synthetic-only' }
  });
  process.exit(result.status ?? 1);
}

const { chromium } = require(process.argv[3]);
const express = require('express');
const { ClosedAccountHistory } = require('../dist/services/dydx_v4/closedAccountHistory');
const { DydxV4Client } = require('../dist/services/dydx_v4/dydxV4Client');
let reads = 0, forbidden = 0, now = Date.now(), failure = false;
const block = () => { forbidden++; throw Error('Forbidden in offline fixture'); };
require('axios').defaults.adapter = block;
const official = { createdAt: '2026-12-14T23:00:33.881Z', createdAtHeight: '123456789',
  market: 'BTC-USD', subaccountNumber: 0, side: 'SHORT', status: 'CLOSED', id: 'fixture-only',
  size: '0', entryPrice: '45170', exitPrice: '44581', closedAt: '2026-12-17T00:34:51.925Z',
  sumOpen: '0.007', netFunding: '0.09709', realizedPnl: '3.808871' };
let rows;
const client = {
  init: () => new Promise(() => {}), initialized: true, wallet: { address: 'synthetic-account' },
  getRetestExecutionPositions: DydxV4Client.prototype.getRetestExecutionPositions,
  placeOrder: block, cancelOrder: block, syncTakeProfits: block, getAccountSnapshot: block,
  indexer: { account: { getSubaccountPerpetualPositions: async (account, sub, status, limit, height, cursor) => {
    assert.deepEqual([account, sub, status, limit, height], ['synthetic-account', 0, 'CLOSED', 500, undefined]);
    reads++;
    if (failure && cursor) throw Error('private-error');
    return { positions: rows.filter(x => !cursor || x.createdAt <= cursor).slice(0, limit) };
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
    const headers = { 'X-Webhook-Token': 'synthetic-only' };
    for (const suffix of ['', '&token=synthetic-only']) {
      const r = await fetch(base + endpoint + '?market=BTC-USD' + suffix);
      assert.equal(r.status, 401);
      assert.equal(r.headers.get('cache-control'), 'private, no-store');
      assert.doesNotMatch(await r.text(), /3.808871/);
    }
    for (const m of ['DOGE-USD', 'PEPE-USD']) assert.equal((await fetch(base + endpoint + '?market=' + m, { headers })).status, 403);
    assert.equal((await fetch(base + endpoint + '?market=OTHER-USD', { headers })).status, 400);
    assert.equal(reads, 0);
    browser = await chromium.launch({ channel: 'msedge', headless: true });
    const pages = [];
    async function open(width, asset, saved = false) {
      const page = await browser.newPage({ viewport: { width, height: 940 } });
      page.setDefaultTimeout(7500);
      const errors = [];
      pages.push({ page, errors });
      page.on('pageerror', e => errors.push(e.message));
      await page.routeWebSocket('**/*', socket => socket.close());
      await page.route('**/*', route => {
        const req = route.request(), url = new URL(req.url());
        if (url.origin !== base || req.method() !== 'GET') return route.abort();
        if (req.headers()['x-webhook-token']) assert.equal(url.pathname, endpoint);
        if (url.pathname === endpoint || url.pathname === '/decentrader/map' || url.pathname.startsWith('/assets/')) return route.continue();
        if (req.frame() && url.pathname.includes('retest') && url.searchParams.get('view') !== 'trade-markers') {
          errors.push('Unexpected model request: ' + url.pathname);
        }
        return route.abort();
      });
      if (saved) await page.addInitScript(() => sessionStorage.setItem('decentraderManualOverrideToken', 'synthetic-only'));
      await page.addInitScript(() => {
        const schedule = window.setInterval;
        window.setInterval = (fn, delay, ...args) => {
          if (delay === 60000 && fn.name === 'refresh') window.fixtureTick = fn;
          return schedule(fn, delay, ...args);
        };
      });
      await page.goto(base + '/decentrader/map?source=open-v2' + (asset === 'BTC' ? '' : '-' + asset.toLowerCase()));
      await page.locator('#btcTradeReplay').waitFor();
      return page;
    }
    function advance() {
      now += 65000;
      assert(client.closedHistory.reader instanceof ClosedAccountHistory);
      client.closedHistory.reader.now = () => now;
    }
    for (const width of [1440, 390]) {
      client.closedHistory = undefined;
      rows = [official, official, { ...official, market: 'ZEC-USD' },
        { ...official, createdAt: '2024-12-31T22:00:00.000Z', closedAt: '2024-12-31T23:01:00.000Z', realizedPnl: '0' }];
      const page = await open(width, 'BTC');
      const el = key => page.locator('#btcReplay' + key);
      const submit = async token => {
        if (token) await el('Token').fill(token);
        const wait = page.waitForResponse(r => r.url().includes(endpoint));
        await el('Load').click();
        return await wait;
      };
      assert.equal((await submit('invalid')).status(), 401);
      await el('Status').filter({ hasText: 'Geen toegang' }).waitFor();
      assert(await el('History').isHidden());
      const payload = await (await submit('synthetic-only')).text();
      assert.doesNotMatch(payload, /synthetic-account|createdAtHeight|fixture-only|signature|ZEC-USD|strategy/);
      await el('Summary').filter({ hasText: '3,808871' }).waitFor();
      assert.equal(await el('Trade').locator('option').count(), 2);
      assert.match(await el('TotalPnl').textContent(), /3,808871/);
      assert.doesNotMatch(await page.locator('#btcTradeReplay').innerText(), /simulatie|gesimuleerd|modelbudget|Purple|Green/i);
      await el('Year').selectOption('2025');
      assert.equal(await el('Trade').locator('option').count(), 1);
      assert.match(await el('TotalPnl').textContent(), /0,00 USDC/);
      await el('Year').selectOption('');
      advance();
      rows.push({ ...official, createdAt: '2024-01-01T01:00:00.000Z', closedAt: '2026-12-19T13:15:00.000Z', realizedPnl: '-1.000007' });
      const wait = page.waitForResponse(r => r.url().includes(endpoint));
      await page.evaluate(() => window.fixtureTick());
      const update = await (await wait).json();
      assert(update.upsert && update.positions.length === 1);
      await el('Summary').filter({ hasText: '-1,000007' }).waitFor();
      assert.equal(await el('Trade').locator('option').count(), 3);
      assert.match(await el('TotalPnl').textContent(), /2,808864/);
      assert.equal((await (await submit()).json()).positions.length, 0);
      await el('Rows').locator('button').nth(1).click();
      assert.match(await el('Summary').textContent(), /3,808871/);
      assert(await page.locator('#btcTradeReplay').evaluate(panel => panel.scrollWidth <= panel.clientWidth + 1));
      await page.locator('#btcTradeReplay').screenshot({path: path.join(__dirname, '../dist/account-' + width + '.png')});
      failure = true;
      advance();
      const outage = await submit();
      assert.equal(outage.status(), 503);
      const failed = await fetch(base + endpoint + '?market=BTC-USD', {headers});
      assert.equal(failed.status, 503);
      assert.doesNotMatch(await failed.text(), /private-error/);
      await el('Status').filter({ hasText: 'niet beschikbaar' }).waitFor();
      assert(await el('History').isHidden());
      assert.equal(await el('Trade').locator('option').count(), 0);
      failure = false;
      advance();
      rows[0] = rows[1] = { ...official, realizedPnl: null };
      await submit();
      await el('TotalPnl').filter({ hasText: 'onvolledig' }).waitFor();
      await el('Token').fill('');
      assert.equal(await el('Summary').textContent(), '');
      await page.close();
      console.log(width, 'auth, calendar, deduplication, late closure, refresh, no fallback on failure or missing field: OK');
    }
    client.closedHistory = undefined;
    rows = [official];
    const empty = await open(390, 'ETH', true);
    await empty.locator('#btcReplayStatus').filter({ hasText: 'Geen gesloten posities' }).waitFor();
    assert(await empty.locator('#btcReplayHistory').isHidden());
    await empty.close();
    for (const asset of ['PEPE','DOGE']) {
      const blocked = await open(390, asset, true);
      await blocked.locator('#btcReplayStatus').filter({ hasText: 'uitgeschakeld' }).waitFor();
      await blocked.close();
    }
    if (process.argv[4]) {
      // The audited export omits the on-chain height and wallet. Synthetic heights are
      // used for this pagination/UI test only; no private data is part of this fixture.
      const saved = JSON.parse(fs.readFileSync(process.argv[4], 'utf8'));
      rows = saved.map((x, i) => ({...x, createdAtHeight: String(saved.length - i),
        subaccountNumber: 0, size: '0', status: 'CLOSED'})).sort((a,b) => b.createdAt.localeCompare(a.createdAt));
      client.closedHistory = undefined;
      const reader = new ClosedAccountHistory((limit, before) => client.indexer.account
        .getSubaccountPerpetualPositions('synthetic-account', 0, 'CLOSED', limit, undefined, before).then(r => r.positions));
      const key = x => [x.direction, x.openedAt, x.closedAt, x.realizedPnl].join('|');
      const sourceKey = x => key({direction:x.side, openedAt:Date.parse(x.createdAt),
        closedAt:Date.parse(x.closedAt), realizedPnl:x.realizedPnl});
      const markets = new Set(rows.map(r => r.market));
      for (const market of markets) {
        const source = rows.filter(r => r.market === market).map(sourceKey).sort();
        const ingested = (await reader.forMarket(market)).positions.map(key).sort();
        assert(source.length === ingested.length && source.every((v,i) => v === ingested[i]), 'Ingestion mismatch');
      }
      console.log(rows.length, 'rows across', markets.size, 'markets verified before account route restrictions');
      let checked = 0;
      for (const asset of ['BTC','ETH','ZEC','SOL','CRV','INJ','IMX','ARB','WLD']) {
        const page = await open(1280, asset, true);
        await page.locator('#btcReplayStatus').filter({ hasText: 'Gecontroleerd' }).waitFor();
        const expected = rows.filter(x => x.market === asset + '-USD').sort((a,b) => b.closedAt.localeCompare(a.closedAt));
        const count = await page.locator('#btcReplayTrade option').count();
        assert.equal(count, expected.length);
        const info = await page.evaluate(async url => (await fetch(url, {headers: {'X-Webhook-Token':'synthetic-only'}})).json(),
          endpoint + '?market=' + asset + '-USD');
        const byId = new Map(info.positions.map(x => [x.id, x]));
        const ids = await page.locator('#btcReplayTrade option').evaluateAll(nodes => nodes.map(n => n.value));
        assert.equal(new Set(ids).size, expected.length);
        const got = ids.map(id => key(byId.get(id))).sort();
        const want = expected.map(sourceKey).sort();
        assert(got.every((x,i) => x === want[i]), 'Position mismatch');
        if (count > 8) {
          await page.locator('#btcReplayNext').click();
          assert.equal(await page.locator('#btcReplayTrade').inputValue(), ids[8]);
          await page.locator('#btcReplayTrade').selectOption(ids.at(-1));
          assert.match(await page.locator('#btcReplayPage').textContent(), new RegExp('/ ' + count + '$'));
        }
        checked += count;
        console.log(asset, count, 'positions matched');
        await page.close();
      }
      console.log(checked, 'verified in supported windows of', saved.length, 'closed account rows');
    }
    assert.equal(forbidden, 0);
    for (const {errors} of pages) assert.deepEqual(errors, []);
    console.log('All dashboard checks passed; no exchange writes');
  } catch (error) { console.error(error); process.exitCode = 1; }
  finally { await browser?.close(); server.closeAllConnections(); server.close(); }
});
