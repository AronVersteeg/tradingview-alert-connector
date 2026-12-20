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

// The comparison helper above is research-only. The dashboard cannot infer
// account results from simulated trade data or a timestamp match.
test('Retest entry point only reads account records, never model fallback on a gap or transport error', async () => {
  const script = await readFile(new URL('../public/btc-spot-chart/trade-replay.js', import.meta.url), 'utf8');
  assert.match(script, /retest-executions/);
  assert.doesNotMatch(script, /retest-comparison|green-retest|zone-retest|combo-retest|sessionStorage|localStorage/);
  const html = await readFile(new URL('../public/decentrader_liquidity_timelapse.html', import.meta.url), 'utf8');
  const panel = html.slice(html.indexOf('id="btcTradeReplay"'), html.indexOf('id="domObserverPanel"'));
  assert.match(panel, /Gesloten accountposities/);
  assert.doesNotMatch(panel, /btcReplayStrategy|btcReplayComparison|btcReplaySizing|Gesimuleerd/);
});

test('the total sums original decimal fields only, including sub-cent values and negative fractions', async () => {
  const script = await readFile(new URL('../public/btc-spot-chart/trade-replay.js', import.meta.url), 'utf8');
  const { runInNewContext } = await import('node:vm');
  const sum = runInNewContext(script + '\ndecimalSum', {
    document: { getElementById: () => null }, URLSearchParams, location: { search: '' }
  });
  assert.equal(sum(['0.1','-0.09','0.000000049','-0.010000000']), '0.000000049');
  assert.equal(sum(['-1.47452399999999999999912','0']), '-1.47452399999999999999912');
});
