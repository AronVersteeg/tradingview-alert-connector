import { btcZoneAllowsNonPurple, btcZoneFilterLight } from '../src/services/btcZoneEntryFilter';
import { readRecentContinuation } from '../src/research/greenContinuation';
jest.mock('../src/research/greenContinuation', () => ({ readRecentContinuation: jest.fn() }));

const close = Date.UTC(2026, 11, 14, 11);
const raw = {};
const reads = jest.mocked(readRecentContinuation);
const previousFlag = process.env.BTC_ZONE_FILTER_ENABLED;
afterEach(() => {
  reads.mockReset();
  if (previousFlag === undefined) delete process.env.BTC_ZONE_FILTER_ENABLED;
  else process.env.BTC_ZONE_FILTER_ENABLED = previousFlag;
});

test('same closed Purple permits the live gate and makes the light green', async () => {
  process.env.BTC_ZONE_FILTER_ENABLED = 'true';
  reads.mockResolvedValue({ purple: { through: close, signals: [{ closedAt: close / 1000 }] } } as any);
  await expect(btcZoneAllowsNonPurple(close, raw)).resolves.toBe(true);
  await expect(btcZoneFilterLight(close, raw)).resolves.toEqual({ enabled: true, through: close, phase: 'impulse' });
});

test('a stale Spot hour never shows green and cannot pass the live gate', async () => {
  process.env.BTC_ZONE_FILTER_ENABLED = 'true';
  reads.mockResolvedValue({ purple: { through: close - 3600000, signals: [] } } as any);
  await expect(btcZoneAllowsNonPurple(close, raw)).rejects.toThrow('matching closed Spot hour');
  await expect(btcZoneFilterLight(close, raw)).resolves.toEqual({ enabled: true, through: close, phase: 'unknown' });
});

test('a disabled filter never claims to enforce an entry rule', async () => {
  process.env.BTC_ZONE_FILTER_ENABLED = 'false';
  await expect(btcZoneFilterLight(close, raw)).resolves.toEqual({ enabled: false, through: close, phase: 'unknown' });
  expect(reads).not.toHaveBeenCalled();
});
