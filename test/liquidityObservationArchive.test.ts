import fs from 'fs';
import os from 'os';
import path from 'path';
import { LiquidityObservationArchive, archiveSourceCandles, archiveIntrusionEvidence } from '../src/services/liquidityObservationArchive';
import { ReplicaGapArchive, readGapArchiveMonth } from '../src/services/replicaGapArchive';
import { openLiquidityV2BtcCollector, openLiquidityV2EthCollector, openLiquidityV2InjCollector, openLiquidityV2SolCollector,
  openLiquidityV2ZecCollector, openLiquidityV2WldCollector, openLiquidityV2GoldCollector, openLiquidityV2SilverCollector, buildReplicaSnapshots } from '../src/services/openLiquidityV2Replica';

const base = Date.parse('2026-08-19T00:00:00Z'), hour = 3_600_000;
const identity = { market: 'BTC-USD', symbol: 'BTCUSDT', source: 'binance-spot', modelVersion: 'archive-test' };
const candle = (index: number) => ({ timestampMs: base + index * hour, closeTimeMs: base + (index + 1) * hour - 1,
  open: 64000, high: 65000, low: 63000, close: 64500 });
const intrusion = (right = 67000) => ({ signature: 'example|L|10|61000:1', timestamp: '2026-08-19 00:00:00',
  observedAt: '2026-08-19T02:10:00Z', sideCounts: '1 left edge', gap: { left: 61000, right, width: right - 61000 },
  entrants: [{ side: 'L', leverage: 10, price: 61000, count: 1 }], normalEmailSentAt: '2026-08-19T02:10:02Z' });

describe('Durable, independent liquidity evidence archive', () => {
  let directory: string, archive: LiquidityObservationArchive;
  beforeEach(() => {
    directory = fs.mkdtempSync(path.join(os.tmpdir(), 'liquidity-observations-'));
    archive = new LiquidityObservationArchive(directory, identity);
    jest.spyOn(console, 'error').mockImplementation(() => undefined);
  });
  afterEach(async () => {
    await archive.flush().catch(() => undefined); archive.close();
    jest.restoreAllMocks(); fs.rmSync(directory, { recursive: true, force: true });
  });

  test.each([30, 52, 694])('isolates an EOF interruption at byte %i exactly once and preserves the original', async cut => {
    await archiveIntrusionEvidence(archive, [intrusion(), intrusion(87400)]);
    const folder = path.join(directory, 'liquidity-observations', 'intrusions');
    const file = path.join(folder, 'archive-test-2026-08.jsonl');
    const [first, second] = fs.readFileSync(file, 'utf8').trim().split('\n');
    const original = first + '\n' + second.slice(0, cut);
    fs.writeFileSync(file, original);
    await expect(archive.read('intrusions', '2026-08')).rejects.toThrow();
    expect(fs.readdirSync(folder)).toHaveLength(1);
    const restarted = new LiquidityObservationArchive(directory, identity);
    try {
      await archiveIntrusionEvidence(restarted, [intrusion(87400)]);
      await archiveIntrusionEvidence(restarted, [intrusion(87400)]);
      expect(restarted.status()).toMatchObject({ isolatedTails: 1, pendingRecords: 0, lastIsolatedTail: { bytes: cut } });
      expect((await restarted.read('intrusions', '2026-08')).rows.map(r => r.kind)).toEqual(['first-seen', 'revision']);
      expect(fs.readFileSync(file, 'utf8').split('\n')[0]).toBe(first);
      const saved = fs.readdirSync(folder).filter(n => n.includes('.interrupted-'));
      expect(saved).toHaveLength(1);
      expect(fs.readFileSync(path.join(folder, saved[0]), 'utf8')).toBe(original);
    } finally { restarted.close(); }
  });

  test.each(['middle', 'terminated', 'tamper', 'foreign', 'invalid'])('never repairs %s corruption', async mode => {
    await archiveSourceCandles(archive, [candle(0)]);
    const folder = path.join(directory, 'liquidity-observations', 'source-candles');
    const file = path.join(folder, 'archive-test-2026-08.jsonl');
    const row = fs.readFileSync(file, 'utf8').trim();
    const part = row.slice(0, 52);
    const broken = mode === 'middle' ? part + '\n' + row : mode === 'terminated' ? part + '\n' :
      mode === 'tamper' ? row.replace('64500', '64501') : mode === 'foreign' ? part.replace('BTC', 'ZEC') :
        row.slice(0, row.indexOf('"data":') + 7) + '!broken';
    fs.writeFileSync(file, broken);
    await expect(archiveSourceCandles(archive, [candle(1)])).rejects.toThrow();
    expect(fs.readFileSync(file, 'utf8')).toBe(broken);
    expect(fs.readdirSync(folder)).toHaveLength(1);
    expect(archive.status().pendingRecords).toBe(1);
    fs.writeFileSync(file, row);
    await archiveSourceCandles(archive, [candle(1)]);
    expect((await archive.read('source-candles', '2026-08')).rows).toHaveLength(2);
  });

  test('backup failure keeps the damaged bytes and retries the queued observation', async () => {
    await archiveSourceCandles(archive, [candle(0)]);
    const file = path.join(directory, 'liquidity-observations', 'source-candles', 'archive-test-2026-08.jsonl');
    const original = fs.readFileSync(file, 'utf8').slice(0, 30);
    fs.writeFileSync(file, original);
    const link = jest.spyOn(fs.promises, 'link').mockRejectedValueOnce(new Error('Cannot preserve original'));
    await expect(archiveSourceCandles(archive, [candle(0)])).rejects.toThrow('Cannot preserve original');
    link.mockRestore();
    expect(fs.readFileSync(file, 'utf8')).toBe(original);
    expect(archive.status().pendingRecords).toBe(1);
    await archiveSourceCandles(archive, []);
    expect((await archive.read('source-candles', '2026-08')).rows).toHaveLength(1);
    expect(archive.status().pendingRecords).toBe(0);
  });

  test('keeps source candles across restarts, duplicates and a rolling display eviction', async () => {
    await archiveSourceCandles(archive, [candle(0), candle(1)]);
    const fresh = new LiquidityObservationArchive(directory, identity);
    await archiveSourceCandles(fresh, [candle(1), candle(2)]);
    const result = await archive.read('source-candles', '2026-08');
    expect(result.rows).toHaveLength(3);
    expect(result.rows[0]).toMatchObject({ kind: 'first-seen', evidenceType: 'source-candle', data: candle(0) });
    expect(Date.parse(result.rows[0].observedAt)).toBeGreaterThan(base + hour);
    fresh.close();
  });

  test('retains original candle and intrusion evidence, appending only explicit corrections', async () => {
    await archiveSourceCandles(archive, [candle(0)]);
    await archiveSourceCandles(archive, [{ ...candle(0), high: 66000 }]);
    await archiveIntrusionEvidence(archive, [intrusion()]);
    await archiveIntrusionEvidence(archive, [intrusion(87400)]);
    const rows = (await archive.read('intrusions', '2026-08')).rows;
    expect(rows.map(row => [row.kind, row.data.gap.right])).toEqual([['first-seen', 67000], ['revision', 87400]]);
    expect(rows[1].previousFingerprint).toBe(rows[0].fingerprint);
    expect(rows[0].data.normalEmailSentAt).toBe('2026-08-19T02:10:02Z');
    expect((await archive.read('source-candles', '2026-08')).rows.map(row => row.data.high)).toEqual([65000, 66000]);
  });

  test('copies queued evidence before callers change or prune their state', async () => {
    const record = intrusion();
    const pending = archiveIntrusionEvidence(archive, [record]);
    record.gap.right = 87400; record.entrants[0].price = 62000;
    await pending;
    const row = (await archive.read('intrusions', '2026-08')).rows[0];
    expect(row.data.gap.right).toBe(67000); expect(row.data.entrants[0].price).toBe(61000);
  });

  test('disk failure retains deduplicated original evidence and retries even without another intrusion', async () => {
    jest.useFakeTimers({ doNotFake: ['setImmediate', 'nextTick'] });
    try {
      const open = jest.spyOn(fs.promises, 'open').mockRejectedValue(new Error('disk full'));
      await expect(archiveIntrusionEvidence(archive, [intrusion()])).rejects.toThrow('disk full');
      await expect(archiveIntrusionEvidence(archive, [intrusion()])).rejects.toThrow('disk full');
      expect(archive.status()).toMatchObject({ pendingRecords: 1, lastError: 'disk full' });
      open.mockRestore();
      await jest.advanceTimersByTimeAsync(60_000);
      await archive.flush();
      expect(archive.status()).toMatchObject({ pendingRecords: 0, lastError: undefined });
      expect((await archive.read('intrusions', '2026-08')).rows).toHaveLength(1);
    } finally { jest.useRealTimers(); }
  });

  test('audits actual coverage without filling missing hours or claiming a full provider month', async () => {
    await archiveSourceCandles(archive, [candle(0), candle(2)]);
    const gaps = new ReplicaGapArchive();
    await gaps.append(directory, identity, [0, 2].map(index => ({ effectiveAt: new Date(base + index * hour).toISOString(),
      observedAt: new Date().toISOString(), referencePrice: 64000, open: 64000, high: 65000, low: 63000, close: 64500,
      sourceHours: 8760, gap: { left: 61000, right: 67000 } })));
    const audit = await archive.audit('2026-08');
    expect(audit.candles).toMatchObject({ recordedHours: 2, missingHoursInsideRecordedSpan: 1, fullMonthCoverageProven: false });
    expect(audit.gaps.missingHoursInsideRecordedSpan).toBe(1);
    expect(audit.intrusions.missing).toBe(true);
    expect(audit.freeBytes).toBeGreaterThan(0); gaps.close();
  });

  test('detects corruption and a broken revision chain without replacing evidence', async () => {
    await archiveIntrusionEvidence(archive, [intrusion()]);
    const file = path.join(directory, 'liquidity-observations/intrusions/archive-test-2026-08.jsonl');
    const original = fs.readFileSync(file, 'utf8'), corrupt = original.replace('67000', '87400');
    fs.writeFileSync(file, corrupt);
    await expect(archive.audit('2026-08')).rejects.toThrow('integrity');
    expect(fs.readFileSync(file, 'utf8')).toBe(corrupt);
    fs.writeFileSync(file, original);
  });

  test('streams monthly verification and resumed indexes without whole-file reads or retaining audit rows', async () => {
    const records = Array.from({ length: 300 }, (_, i) => candle(i));
    await archiveSourceCandles(archive, records);
    const gaps = new ReplicaGapArchive();
    await gaps.append(directory, identity, records.map(row => ({ effectiveAt: new Date(row.timestampMs).toISOString(),
      observedAt: new Date().toISOString(), referencePrice: 64000, open: 64000, high: 65000, low: 63000, close: 64500,
      sourceHours: 8760, gap: { left: 61000, right: 67000 } })));
    const read = jest.spyOn(fs.promises, 'readFile').mockRejectedValue(new Error('Whole-file read forbidden'));
    const syncRead = jest.spyOn(fs, 'readFileSync').mockImplementation(() => { throw new Error('Whole-file read forbidden'); });
    const fresh = new LiquidityObservationArchive(directory, identity), freshGaps = new ReplicaGapArchive();
    try {
      await archiveSourceCandles(fresh, [candle(300)]);
      await freshGaps.append(directory, identity, [{ effectiveAt: new Date(base + 300 * hour).toISOString(),
        observedAt: new Date().toISOString(), referencePrice: 64000, open: 64000, high: 65000, low: 63000, close: 64500,
        sourceHours: 8760, gap: { left: 61000, right: 67000 } }]);
      const audit = await fresh.audit('2026-08');
      expect(audit.candles.records).toBe(301); expect(audit.gaps.records).toBe(301);
      const visit = jest.fn();
      expect((await fresh.read('source-candles', '2026-08', visit)).rows).toEqual([]);
      expect(visit).toHaveBeenCalledTimes(301);
      expect(read).not.toHaveBeenCalled(); expect(syncRead).not.toHaveBeenCalled();
    } finally { fresh.close(); gaps.close(); freshGaps.close(); }
  });

  test('rejects open/invalid candles, other identities and unsafe month paths', async () => {
    await expect(archiveSourceCandles(archive, [{ ...candle(0), closeTimeMs: Date.now() + hour }])).rejects.toThrow('closed');
    await expect(archiveSourceCandles(archive, [{ ...candle(0), high: 1 }])).rejects.toThrow('closed');
    await archiveIntrusionEvidence(archive, [intrusion()], true);
    expect((await archive.read('intrusions', '2026-08')).rows[0].evidenceType).toBe('stored-record-import');
    const wrong = new LiquidityObservationArchive(directory, { ...identity, market: 'ETH-USD' });
    await expect(wrong.read('intrusions', '2026-08')).rejects.toThrow('integrity'); wrong.close();
    await expect(archive.read('intrusions', '../2026-08')).rejects.toThrow('YYYY-MM');
  });

  test('reproduces archived gap edges from original archived candles after a restart', async () => {
    const source = Array.from({ length: 20 }, (_, index) => candle(index));
    const options = { frameLimit: 10, cohortWindowHours: 12, modelVersion: identity.modelVersion };
    const snapshots = buildReplicaSnapshots(source, options);
    const gaps = new ReplicaGapArchive();
    await gaps.append(directory, identity, snapshots);
    await archiveSourceCandles(archive, source);
    const restarted = new LiquidityObservationArchive(directory, identity);
    const original = (await restarted.read('source-candles', '2026-08')).rows.filter(row => row.kind === 'first-seen').map(row => row.data);
    const replayed = buildReplicaSnapshots(original, options);
    const saved = (await readGapArchiveMonth(directory, identity, '2026-08')).rows;
    expect(replayed.map(row => [row.effectiveAt, row.gap?.left, row.gap?.right]))
      .toEqual(saved.map(row => [row.candleStartedAt, row.gap?.left, row.gap?.right]));
    await archiveSourceCandles(restarted, [{ ...candle(20), high: 88000, low: 58000 }]);
    expect((await readGapArchiveMonth(directory, identity, '2026-08')).rows).toEqual(saved);
    restarted.close(); gaps.close();
  });

  test('bounds outage memory explicitly without silently deleting queued originals', async () => {
    await archiveIntrusionEvidence(archive, [intrusion()]);
    const byteLength = jest.spyOn(Buffer, 'byteLength').mockReturnValueOnce(65 * 1024 * 1024);
    await expect(archiveIntrusionEvidence(archive, [intrusion(87400)])).rejects.toThrow('memory limit');
    byteLength.mockRestore();
    expect((await archive.read('intrusions', '2026-08')).rows).toHaveLength(1);
    expect(archive.status().rejectedRecords).toBe(1);
    await archiveIntrusionEvidence(archive, [intrusion(87400)]);
    expect((await archive.read('intrusions', '2026-08')).rows[0].data.gap.right).toBe(67000);
    expect(archive.status().lastError).toBeUndefined();
  });

  test('every pair has its own source identity, model parameters and archive regardless of auto trading', () => {
    const collectors = [openLiquidityV2BtcCollector, openLiquidityV2EthCollector, openLiquidityV2InjCollector,
      openLiquidityV2SolCollector, openLiquidityV2ZecCollector, openLiquidityV2WldCollector, openLiquidityV2GoldCollector, openLiquidityV2SilverCollector];
    const locations = collectors.map(collector => collector.observationArchive());
    expect(new Set(locations.map(location => location.directory)).size).toBe(collectors.length);
    expect(locations.map(location => location.identity.market)).toEqual(['BTC-USD', 'ETH-USD', 'INJ-USD', 'SOL-USD', 'ZEC-USD', 'WLD-USD', 'PAXG-USD', 'XAG-USD']);
    expect(locations.every(location => location.identity.cohortWindowHours === 8760 && location.identity.priceStepUsd! > 0)).toBe(true);
    expect(locations.slice(-2).every(location => location.identity.source === 'binance-futures')).toBe(true);
  });
});
