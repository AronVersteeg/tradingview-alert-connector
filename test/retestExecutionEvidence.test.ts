import { createHash } from 'crypto';
import { promises as fs } from 'fs';
import { readRetestExecutions, reconcileRetestExecutions, rememberRetestEntry, retestSignals, withHistoricalReceipts,
  type RetestReceipt } from '../src/services/retestExecutionEvidence';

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

const checkpoint = { ...intent, phase: 'BROADCASTING', broadcastStartedAt: new Date(closedAt * 1000).toISOString() };
const opened = { ...identity, market, side: 'SHORT', size: -0.007 };

test('one registration with pending protection then stop sync is not two placements', () => {
  const placed = { ...decision, executionPhase: 'BROADCASTING', at: identity.createdAt };
  const evidence = (at: string) => retestSignals(market, { ...entry, decisionHistory: [
    { decision: { ...placed, protectionOutcome: 'PENDING_VERIFICATION' } },
    { decision: { ...placed, at, protectionOutcome: 'SYNCED' } }
  ] });
  expect(report([position], evidence(placed.at)).signals[0].verification).toBe('verified');
  expect(report([position], evidence(new Date(Date.parse(placed.at) + 1).toISOString())).signals[0].verification).toBe('ambiguous');
});

test('private legacy receipts require this account, do not overwrite conflicts or provide P&L', async () => {
  const receipt = { market, setup: signal.setup, signalAt: time * 1000, closedAt: closedAt * 1000,
    direction: 'short', identity, realizedPnl: 999 };
  const account = createHash('sha256').update('retest|0|fixture').digest('hex');
  const read = jest.spyOn(fs, 'readFile').mockResolvedValue(JSON.stringify({version: 1, account, receipts: [receipt]}));
  try {
    await expect(withHistoricalReceipts(market, 'other', [])).rejects.toThrow('Invalid');
    expect(await withHistoricalReceipts('ETH-USD', 'fixture', [])).toEqual([]);
    const restored = await withHistoricalReceipts(market, 'fixture', []);
    expect(report([], restored).signals[0].verification).toBe('missing-position');
    expect(report([position], restored).signals[0]).toMatchObject({ verification: 'verified',
      position: { execution: { reportedPnl: 3.808871 } } });
    expect(await withHistoricalReceipts(market, 'fixture', signals)).toEqual(signals);
    const other = [{ ...signals[0], identity: { ...identity, createdAtHeight: '9876' } }];
    const conflict = await withHistoricalReceipts(market, 'fixture', other);
    expect(report([position], conflict).signals[0].verification).toBe('ambiguous');
    expect(other[0].ambiguous).toBeUndefined();
    read.mockResolvedValueOnce(JSON.stringify({version: 1, account, receipts: [receipt, receipt]}));
    await expect(withHistoricalReceipts(market, 'fixture', [])).rejects.toThrow('Invalid');
  } finally { read.mockRestore(); }
});

test.each(['green-line', 'purple-green-trail', 'purple-flex-line', 'atr-line', 'atr-purple-line', 'atr-purple-plus-line'])
('confirmed %s keeps one private identity after decisions and intent rotate', setup => {
  const state = { intent: { ...checkpoint, signal: { ...signal, setup } }, receipts: [] as RetestReceipt[] };
  rememberRetestEntry(market, state, opened);
  const evidence = retestSignals(market, { receipts: state.receipts });
  const data = report([{ ...position, realizedPnl: '0' }], evidence);
  expect(data.signals).toEqual([expect.objectContaining({ setup, verification: 'verified',
    position: expect.objectContaining({ execution: expect.objectContaining({ reportedPnl: 0 }) }) })]);
  expect(JSON.stringify(data)).not.toMatch(/createdAtHeight|123456789|synthetic-only/);
  const duplicates = retestSignals(market, { receipts: [...state.receipts, ...state.receipts] });
  expect(report([position], duplicates).signals[0].verification).toBe('ambiguous');
});

test('no proof from recovery, missing checkpoint, wrong side, mismatched or pre-submission position', () => {
  for (const patch of [{ phase: 'PREPARING' }, { outcome: 'UNKNOWN' }, { signature: 'other' },
    { broadcastStartedAt: new Date(closedAt * 1000 + 6000).toISOString() }]) {
    const state = { intent: { ...checkpoint, ...patch } };
    rememberRetestEntry(market, state, opened);
    expect(state).not.toHaveProperty('receipts');
  }
  for (const patch of [{ market: 'ETH-USD' }, { side: 'LONG' }, { size: 0.007 }, { createdAtHeight: '' }]) {
    const state = { intent: checkpoint };
    rememberRetestEntry(market, state, { ...opened, ...patch });
    expect(state).not.toHaveProperty('receipts');
  }
  for (const decisionHistory of [[], [{ decision: { ...decision, outcome: 'RECOVERED_AFTER_PARTIAL_EXECUTION' } }]]) {
    const evidence = retestSignals(market, { ...entry, decisionHistory });
    expect(report([position], evidence).signals[0].verification).toBe('missing-identity');
  }
});

test('read back to the earliest retained evidence, preserving complete boundary groups', async () => {
  const page = Array.from({ length: 99 }, (_, i) => ({ ...position, market: 'ETH-USD',
    createdAt: new Date(Date.parse(identity.createdAt) + 100 - i).toISOString() }));
  const first = [...page, position];
  for (const next of [[position], [position, { ...position }]]) {
    const get = jest.fn().mockResolvedValueOnce(first).mockResolvedValueOnce(next);
    const result = await readRetestExecutions(market, signals, get);
    expect(get.mock.calls).toEqual([[100, undefined], [100, identity.createdAt]]);
    expect(result.signals[0].verification).toBe(next.length === 1 ? 'verified' : 'ambiguous');
  }
  await expect(readRetestExecutions(market, signals, jest.fn().mockResolvedValueOnce(first)
    .mockRejectedValueOnce(new Error('offline')))).rejects.toThrow('offline');
  await expect(readRetestExecutions(market, signals, jest.fn().mockResolvedValueOnce(first)
    .mockResolvedValueOnce([]))).rejects.toThrow('Missing Indexer overlap');
  await expect(readRetestExecutions(market, signals, async () => Array(100).fill(position))).rejects.toThrow('stalled');
  const unused = jest.fn();
  await readRetestExecutions(market, [], unused);
  expect(unused).not.toHaveBeenCalled();
});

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
