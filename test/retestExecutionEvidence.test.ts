import { reconcileRetestExecutions, retestSignals } from '../src/services/retestExecutionEvidence';

const market = 'BTC-USD', time = Date.parse('2026-12-03T05:00:00Z') / 1000, closedAt = time + 3600;
const identity = { createdAt: new Date(closedAt * 1000 + 5000).toISOString(), createdAtHeight: '123456789' };
const position = { ...identity, market, side: 'SHORT', status: 'CLOSED', subaccountNumber: 0, id: 'synthetic-only',
  size: '0', sumOpen: '0.007', sumClose: '0.007', maxSize: '0.007', entryPrice: '56000', exitPrice: '55450',
  realizedPnl: '3.808871', closedAt: new Date((closedAt + 7200) * 1000).toISOString() };
const signal = { time, closedAt, setup: 'atr-purple-line', direction: 'short' };
const intent = { outcome: 'CONFIRMED', signal, signature: [market,'GAP_DAILY',time,'short'].join('|') };
const atrPurpleParent = { position: identity, direction: 'short' as const, signalClosedAt: closedAt * 1000 };
const decision = { outcome: 'PLACED', executionOutcome: 'CONFIRMED', setup: signal.setup, direction: signal.direction,
  candleStartedAt: new Date(time * 1000).toISOString(), candleClosedAt: new Date(closedAt * 1000).toISOString() };
const entry = { intent, atrPurpleParent, decisionHistory: [{ decision }] };
const signals = retestSignals(market, entry);
const report = (rows: any[], evidence = signals) => reconcileRetestExecutions(market, evidence, rows);

test('one proven closed position, intent and decision corroborate, no raw keys leave the private reader', () => {
  const snapshot = JSON.stringify(entry);
  const data = report([position]);
  expect(data.signals).toHaveLength(1);
  expect(data.signals[0]).toMatchObject({ verification: 'verified', position: {
    execution: { reportedPnl: 3.808871, filledSize: 0.007, sizeComparable: true } } });
  expect(data.unlinked).toBe(0);
  expect(JSON.stringify(data)).not.toMatch(/synthetic-only|createdAtHeight|subaccountNumber|GAP_DAILY|123456789|reportedFunding/);
  expect(JSON.stringify(entry)).toEqual(snapshot);
});

test.each([{ createdAtHeight: '999' }, { createdAtHeight: undefined }, { createdAt: '2026-12-03T06:00:04Z' },
  { side: 'LONG' }, { subaccountNumber: 1 }, { market: 'ETH-USD' }, { size: '0.001' }, { size: null },
  { sumClose: '0.006' }, { realizedPnl: '' }, { status: 'OPEN' }, { status: 'LIQUIDATED' }, { closedAt: identity.createdAt }])
('does not link mismatched or incomplete indexer evidence %j', patch => {
  expect(report([{ ...position, ...patch }]).signals[0]).not.toHaveProperty('position');
});

test('same minute without position proof, repeated identities or conflicting decisions never link', () => {
  expect(report([position, { ...position }]).signals[0].verification).toBe('ambiguous');
  for (const data of [{ intent }, { ...entry, decisionHistory: [{ decision }, { decision }] },
    { ...entry, decisionHistory: [{ decision: { ...decision, setup: 'green-line' } }] },
    { intent, atrPurpleParent: { ...atrPurpleParent, signalClosedAt: time * 1000 } },
    { intent, atrPurpleParent: { ...atrPurpleParent, direction: 'long' as const } }]) {
    expect(report([position], retestSignals(market, data)).signals.every(s => !('position' in s))).toBe(true);
  }
  expect(report([position], []).unlinked).toBe(1);
  expect(retestSignals(market, { intent: { ...intent, outcome: 'UNKNOWN' }, atrPurpleParent })).toEqual([]);
  expect(retestSignals('ETH-USD', { intent, atrPurpleParent })).toEqual([]);
  for (const hour of [time + 1, time + 3600]) {
    expect(retestSignals(market, { decisionHistory: [{ decision: { ...decision,
      candleStartedAt: new Date(hour * 1000).toISOString() } }] })).toEqual([]);
  }
});

test('exact timestamp is insufficient when the entry is too early or too late', () => {
  for (const offset of [-1, 300001]) {
    const createdAt = new Date(closedAt * 1000 + offset).toISOString();
    const evidence = retestSignals(market, { intent, atrPurpleParent: { ...atrPurpleParent, position: { ...identity, createdAt } } });
    expect(report([{ ...position, createdAt }], evidence).signals[0]).not.toHaveProperty('position');
  }
});
