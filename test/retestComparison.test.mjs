import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { comparableRetestDelta, compareRetestWithExecution } from '../public/btc-spot-chart/retest-comparison.mjs';

const openedAt = Date.parse('2026-12-03T06:00:00Z');
const trade = { status: 'CLOSED', direction: 'short', openedAt, size: 0.00415578, grossPnl: 47.6909209,
  costs: { netPnlUsd: 47.479067145, missingFundingHours: 77 } };
const live = { id: 'closed-fixture', status: 'CLOSED', direction: 'short', openedAt: openedAt + 42_811,
  closedAt: Date.parse('2026-12-06T11:05:18.809Z'), entryPrice: 56828, exitPrice: 45291.9,
  execution: { filledSize: 0.001, reportedPnl: 11.485039, reportedFunding: 0.01035, sizeComparable: true } };

test('only reports a difference for comparable volume and complete model costs', () => {
  const complete = { ...trade, costs: { ...trade.costs, missingFundingHours: 0 } };
  const match = compareRetestWithExecution(complete, [live]);
  assert.equal(comparableRetestDelta(match).modelMinusLive, match.retestPnl - live.execution.reportedPnl);
  assert.equal(comparableRetestDelta(compareRetestWithExecution(trade, [live])), undefined);
  const uncertain = { ...live, execution: { ...live.execution, sizeComparable: undefined } };
  assert.equal(comparableRetestDelta(compareRetestWithExecution(complete, [uncertain])), undefined);
});

test('compares the real BTC position at identical quantity, without presenting absent funding as zero', () => {
  const result = compareRetestWithExecution(trade, [live]);
  assert.equal(result.size, 0.001);
  assert.equal(result.live.execution.reportedPnl, 11.485039);
  assert.equal(result.retestPnl.toFixed(2), '11.42');
  assert.equal(result.retestBasis, 'partial-funding');
  assert.equal(compareRetestWithExecution({ ...trade, costs: undefined }, [live]).retestBasis, 'gross');
});

test('does not imply a match for ambiguous, missing, stale or open evidence', () => {
  for (const positions of [[], [live, live], [{ ...live, execution: undefined }],
    [{ ...live, status: 'OPEN' }], [{ ...live, openedAt: openedAt + 300_001 }], [{ ...live, direction: 'long' }]]) {
    assert.equal(compareRetestWithExecution(trade, positions), undefined);
  }
  assert.equal(compareRetestWithExecution({ ...trade, status: 'OPEN' }, [live]), undefined);
});

async function exerciseDashboard(sourceKey, market) {
  class Element {
    value = '';
    children = [];
    hidden = true;
    handlers = {};
    dataset = {};
    style = { removeProperty() {} };
    setAttribute() {}
    removeAttribute() {}
    addEventListener(type, handler) { this.handlers[type] = handler; }
    querySelector() { return new Element(); }
    append(...children) { this.children.push(...children); }
    get options() { return this.children; }
    replaceChildren(...children) { this.children = children; this.value = children[0]?.value || ''; }
  }
  const html = await readFile(new URL('../public/decentrader_liquidity_timelapse.html', import.meta.url), 'utf8');
  assert.ok(!html.includes('Huidige live-planner'));
  const nodes = new Map(Array.from(html.matchAll(/\bid="(btcTradeReplay|btcReplay\w+|manualOverrideToken)"/g),
    ([, id]) => [id, Object.assign(new Element(), { id })]));
  const model = { ...trade, id: 'fixture', signalAt: openedAt - 3_600_000, entryPrice: 56716, exitPrice: 45240.195,
    closedAt: Date.parse('2026-12-06T11:00:00Z'), sizingStop: 59603.544, initialStop: 58630, riskUsd: 7.95, yellows: [] };
  const requests = [];
  const previous = Object.fromEntries(['document', 'location', 'window', 'Option', 'fetch'].map(key => [key, globalThis[key]]));
  try {
    Object.assign(globalThis, {
      document: { getElementById: id => nodes.get(id), createElement: () => new Element() },
      location: { search: `?source=${sourceKey}` }, window: { addEventListener() {} },
      Option: class { constructor(textContent, value) { Object.assign(this, { textContent, value }); } },
      fetch: async (url, options) => {
        requests.push({ url, options });
        if (url.includes('retest-executions')) {
          if (options.headers['X-Webhook-Token'] !== 'fixture-token') return { ok: false, status: 401 };
          return { ok: true, json: async () => ({ market, signals: [
            { signalAt: model.signalAt, closedAt: openedAt, direction: 'short', setup: 'atr-line', position: live },
            { signalAt: openedAt, closedAt: openedAt + 3_600_000, direction: 'long', setup: 'atr-line', position: { id: 'open-fixture', status: 'OPEN' } }
          ] }) };
        }
        const query = new URL(url, 'https://fixture.invalid').searchParams;
        const sizingBudget = query.get('sizingBudget'), sizingPolicy = query.get('sizingPolicy'), equity = Number(query.get('sizingEquity'));
        const result = sizingPolicy === 'risk-and-collateral'
          ? { ...model, size: 0.0043, costs: { ...model.costs, netPnlUsd: 49.1268 } } : model;
        return { ok: true, json: async () => ({ market, strategy: query.get('strategy'), riskBudgetUsd: 12,
          ...(sizingBudget && { sizingScenario: { equity, sizingPolicy, riskPct: Number(sizingBudget) / equity } }),
          trades: [result], trade: result, candles: [], through: openedAt + 2 * 3_600_000,
          skippedSignals: [{ signalAt: openedAt, direction: 'long', reason: 'position-already-open' }] }) };
      }
    });
    const url = new URL('../public/btc-spot-chart/trade-replay.js', import.meta.url);
    const source = (await readFile(url, 'utf8')).replace(/'(\.\/retest-comparison\.mjs(?:\?[^']*)?)'/,
      (_, specifier) => JSON.stringify(new URL(specifier, url).href));
    await import(`data:text/javascript;base64,${Buffer.from(source).toString('base64')}#${market}`);
    const sizing = nodes.get('btcReplaySizing');
    assert.equal(sizing.value, 'risk-and-collateral');
    assert.equal(nodes.get('btcReplaySizingInputs').hidden, false);
    nodes.get('btcReplayTestRisk').value = '12';
    nodes.get('btcReplayStrategy').handlers.change({ target: { value: 'atr' } });
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(requests.length, 2);
    assert.ok(requests[0].url.includes('sizingPolicy=risk-and-collateral'));
    assert.ok(requests[0].url.includes(`market=${market}`));
    assert.ok(nodes.get('btcReplayTrade').options[0].textContent.includes('49,13'));
    const loadExecution = nodes.get('btcReplayLoadExecution').handlers.click;
    await loadExecution();
    assert.equal(requests.length, 2);
    nodes.get('manualOverrideToken').value = 'wrong-token';
    await loadExecution();
    assert.equal(nodes.get('btcReplayExecution').hidden, true);
    nodes.get('manualOverrideToken').value = 'fixture-token';
    await loadExecution();
    assert.equal(requests.at(-1).options.headers['X-Webhook-Token'], 'fixture-token');
    const cells = nodes.get('btcReplayExecution').children.map(row => row.children[1].textContent);
    assert.ok(cells.some(value => value.includes('11,49')));
    assert.ok(cells.some(value => value.includes('11,42') && value.includes('funding onvolledig')));
    assert.ok(cells.some(value => value.includes('Niet berekend')));
    assert.ok(!cells.some(value => value.includes('funding en fees blijven modelwaarden')));
    assert.ok(cells.some(value => value.includes('al een positie open')));
    assert.equal(nodes.get('btcReplayExecution').hidden, false);

    assert.ok(requests[0].url.includes('sizingBudget=12'));
    assert.ok(requests[1].url.includes('sizingBudget=12'));
    assert.ok(nodes.get('btcReplayStatus').textContent.includes('$120 constant modelkapitaal'));

    nodes.get('btcReplaySizingEquity').value = '120';
    const basis = nodes.get('btcReplaySizingBasis');
    basis.value = 'usd';
    await sizing.handlers.change();
    const usdRequest = requests.at(-2).url;
    assert.ok(usdRequest.includes('sizingPolicy=risk-and-collateral'));
    assert.ok(nodes.get('btcReplayTrade').options[0].textContent.includes('49,13'));
    basis.value = 'percent';
    nodes.get('btcReplaySizingPct').value = '10';
    await basis.handlers.change();
    assert.equal(requests.at(-2).url, usdRequest);
    assert.ok(requests.at(-1).url.includes('sizingPolicy=risk-and-collateral'));
    assert.ok(nodes.get('btcReplayTrade').options[0].textContent.includes('49,13'));

    sizing.value = '';
    await sizing.handlers.change();
    assert.ok(!requests.at(-2).url.includes('sizingBudget'));
    assert.ok(nodes.get('btcReplayTrade').options[0].textContent.includes('47,48'));
  } finally {
    Object.assign(globalThis, previous);
  }
}

for (const [sourceKey, market] of [['open-v2', 'BTC-USD'], ['open-v2-crv', 'CRV-USD']]) {
  test(`${market} dashboard links verified executions and explains missing simulated entries`,
    () => exerciseDashboard(sourceKey, market));
}
