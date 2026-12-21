import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { actualResults, comparableRetestDelta, compareRetestWithExecution, executionLink, sameSizeBeforeFunding } from '../public/btc-spot-chart/retest-comparison.mjs';

const openedAt = Date.parse('2026-12-03T06:00:00Z');
const trade = { signalAt: openedAt - 3600000, id: String(openedAt), closedAt: Date.parse('2026-12-06T11:00:00Z'), status: 'CLOSED', direction: 'short', openedAt, size: 0.00415578, grossPnl: 47.6909209,
  costs: { netPnlUsd: 47.479067145, missingFundingHours: 77 } };
const live = { id: 'closed-fixture', status: 'CLOSED', direction: 'short', openedAt: openedAt + 42_811,
  closedAt: Date.parse('2026-12-06T11:05:18.809Z'), entryPrice: 56828, exitPrice: 45291.9,
  execution: { filledSize: 0.001, reportedPnl: 11.485039, reportedFunding: 0.01035, sizeComparable: true } };

function compare(row, positions, changes = {}) {
  const signals = positions.map(position => ({ position, verification: 'verified', setup: 'atr-purple-line',
    direction: 'short', signalAt: trade.signalAt, closedAt: openedAt }));
  const list = { strategy: 'atr-purple', trades: [row], from: trade.signalAt, through: trade.closedAt + 3600000, ...changes };
  return signals.length ? compareRetestWithExecution(row, list, signals, signals[0]) : undefined;
}

test('only scales for comparable size and complete funding; original rows stay unchanged', () => {
  const complete = { ...trade, costs: { ...trade.costs, missingFundingHours: 0, entryFeeUsd: 0.1, exitFeeUsd: 0.1, fundingPnlUsd: 0.01 } };
  const match = compare(complete, [live]);
  assert.equal(comparableRetestDelta(match).modelMinusLive, match.retestPnl - live.execution.reportedPnl);
  assert.equal(comparableRetestDelta(compare(trade, [live])), undefined);
  for (const patch of [{ sizeComparable: undefined }, { reportedFunding: undefined }]) {
    assert.equal(comparableRetestDelta(compare(complete, [{ ...live, execution: { ...live.execution, ...patch } }])), undefined);
  }
  assert.equal(compare(trade, [live]).retestPnl.toFixed(2), '11.42');
  assert.equal(compare(trade, [live]).retestBasis, 'partial-funding');
  assert.equal(compare({ ...trade, costs: undefined }, [live]).retestBasis, 'gross');
  assert.equal(trade.costs.netPnlUsd, 47.479067145);
});

test('rejects duplicate, missing, stale, open, incomplete, unverified and incoherent evidence', () => {
  for (const positions of [[], [live, live], [{ ...live, execution: undefined }], [{ ...live, status: 'OPEN' }],
    [{ ...live, openedAt: openedAt + 300_001 }], [{ ...live, direction: 'long' }]]) {
    assert.equal(compare(trade, positions), undefined);
  }
  for (const patch of [{ status: 'OPEN' }, { signalAt: openedAt }, { openedAt: openedAt + 1 },
    { entryMode: 'green' }, { id: 'other' }]) assert.equal(compare({ ...trade, ...patch }, [live]), undefined);
  for (const patch of [{ from: undefined }, { through: openedAt }, { trades: [trade, trade] },
    { trades: [{ ...trade, signalAt: undefined, grossPnl: 50 }] },
    { strategy: 'zone', zone: { verifiedThrough: trade.signalAt } }, { tradeInterruptions: [{ tradeId: trade.id }] }])
    assert.equal(compare(trade, [live], patch), undefined);
  const old = { signalAt: trade.signalAt, closedAt: openedAt, direction: 'short', setup: 'atr-purple-line', position: live };
  assert.equal(executionLink({}, [old], old).row, undefined);
  const verified = { ...old, verification: 'verified' };
  const list = { strategy: 'atr-purple', from: trade.signalAt, through: trade.closedAt + 3600000, trades: [{ ...trade, signalAt: undefined }] };
  assert.equal(executionLink(list, [verified], verified, { ...trade, signalAt: openedAt }).row, undefined);
  assert.equal(executionLink(list, [verified], verified, trade).row.id, trade.id);
});

test('equal volume comparison excludes funding on both sides, even with partial coverage', () => {
  const model = { ...trade, size: 2, grossPnl: 12, costs: { ...trade.costs, entryFeeUsd: 1, exitFeeUsd: 2 } };
  const real = { ...live, execution: { ...live.execution, filledSize: 1, reportedPnl: -1 } };
  assert.deepEqual(sameSizeBeforeFunding(model, real), { model: 4.5, delta: -5.5 });
  assert.equal(sameSizeBeforeFunding(trade, real), undefined);
  assert.equal(sameSizeBeforeFunding({ ...model, status: 'OPEN' }, real), undefined);
  assert.equal(sameSizeBeforeFunding(model, { ...real, execution: { ...real.execution, sizeComparable: false } }), undefined);
});

test('only link a unique covered row with the matching mode, even at zero or before simulated exit', () => {
  const signal = { position: { ...live, execution: { ...live.execution, reportedPnl: 0 } },
    verification: 'verified', setup: 'atr-purple-line', direction: 'short', signalAt: trade.signalAt, closedAt: openedAt };
  const row = { ...trade, entryMode: 'atr-purple', entryPhase: 'correction' };
  const list = { strategy: 'zone', from: trade.signalAt, through: live.closedAt + 1,
    zone: { verifiedThrough: live.closedAt + 1 }, trades: [row] };
  const before = JSON.stringify(list);
  for (const strategy of ['atr-purple', 'combo', 'zone']) {
    const mixed = { ...list, strategy };
    assert.equal(actualResults(mixed, [signal]).get(row.id).execution.reportedPnl, 0);
    assert.equal(actualResults({ ...mixed, trades: [{ ...row, status: 'OPEN', closedAt: undefined }] }, [signal]).size, 1);
    assert.equal(actualResults(mixed, [signal, signal]).size, 0);
    assert.equal(actualResults(mixed, [signal], { ...row, direction: 'long' }).size, 0);
    for (const patch of [{ entryMode: 'green' }, { signalAt: undefined }, { direction: 'long' }, { status: 'INCOMPLETE' }]) {
      assert.equal(actualResults({ ...mixed, trades: [{ ...row, ...patch }] }, [signal]).size, 0);
    }
  }
  assert.equal(actualResults({ ...list, trades: [trade] }, [signal]).size, 0);
  assert.equal(actualResults({ ...list, zone: { verifiedThrough: openedAt } }, [signal]).size, 0);
  assert.equal(JSON.stringify(list), before);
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
  const model = { ...trade, id: String(openedAt), signalAt: openedAt - 3_600_000, entryPrice: 56716, exitPrice: 45240.195,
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
            { signalAt: model.signalAt, closedAt: openedAt, direction: 'short', setup: 'atr-line', verification: 'verified', position: live },
            { signalAt: openedAt, closedAt: openedAt + 3_600_000, direction: 'long', setup: 'atr-line', verification: 'verified', position: { ...live, id: 'second', direction: 'long', openedAt: openedAt + 3600000 } }
          ] }) };
        }
        const query = new URL(url, 'https://fixture.invalid').searchParams;
        const sizingBudget = query.get('sizingBudget'), sizingPolicy = query.get('sizingPolicy'), equity = Number(query.get('sizingEquity'));
        const result = sizingPolicy === 'risk-and-collateral'
          ? { ...model, size: 0.0043, costs: { ...model.costs, netPnlUsd: 49.1268 } } : model;
        return { ok: true, json: async () => ({ market, strategy: query.get('strategy'), riskBudgetUsd: Number(sizingBudget) || 12,
          ...(sizingBudget && { sizingScenario: { equity, sizingPolicy, riskPct: Number(sizingBudget) / equity } }),
          trades: [result], trade: result, candles: [], from: model.signalAt, through: model.closedAt + 3_600_000,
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
    const selected = () => nodes.get('btcReplayTrade').options[0];
    assert.doesNotMatch(selected().textContent, /\u2713/);
    nodes.get('manualOverrideToken').value = 'fixture-token';
    await nodes.get('manualOverrideToken').handlers.change();
    assert.equal(requests.at(-1).options.headers['X-Webhook-Token'], 'fixture-token');
    const cells = nodes.get('btcReplayExecution').children.map(row => row.children[1].textContent);
    const summary = () => nodes.get('btcReplaySummary').children.map(row => row.children[1].textContent).join(' ');
    const total = () => nodes.get('btcReplayTotalPnl').value;
    assert.match(cells.join(' '), /11,485039 USDC/);
    assert.doesNotMatch(summary(), /11,485039 USDC/);
    assert.match(summary(), /49,13/);
    assert.match(total(), /49,13/);
    assert.match(selected().label, /49,13.*Model.*\u2713 dYdX/);
    assert.match(selected().title, /dYdX/);
    assert.match(nodes.get('btcReplayActual').textContent, /1 dYdX-koppeling/);
    assert.equal(nodes.get('btcReplayExecution').hidden, false);
    nodes.get('manualOverrideToken').value = '';
    nodes.get('manualOverrideToken').handlers.input();
    assert.equal(nodes.get('btcReplayExecution').hidden, true);
    assert.doesNotMatch(summary(), /11,485039/);
    assert.doesNotMatch(selected().label, /\u2713/);
    assert.match(selected().title, /Simulatie/);
    assert.match(selected().textContent, /Model/);
    assert.match(total(), /49,13/);
    assert.ok(cells.some(value => value.includes('al een positie open')));
    nodes.get('manualOverrideToken').value = 'fixture-token';
    await loadExecution();
    assert.match(total(), /49,13/);
    const count = requests.length;
    nodes.get('btcReplayTestRisk').value = '12';
    nodes.get('btcReplayTestRisk').handlers.change();
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(requests.length, count + 2);
    assert.doesNotMatch(selected().textContent, /\u2713/);
    assert.match(total(), /49,13/);
    assert.ok(requests.at(-2).url.includes('sizingBudget=12'));
    assert.ok(requests.at(-1).url.includes('sizingBudget=12'));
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
