import { btcZoneAllowsNonPurple, btcZoneFilterLight, readSpotEntryZone, spotZoneAllowsNonPurple, spotZoneFilterLight, spotZoneFilterEnabled } from '../src/services/btcZoneEntryFilter';
import { readRecentContinuation } from '../src/research/greenContinuation';
jest.mock('../src/research/greenContinuation', () => ({ readRecentContinuation: jest.fn(), archivedContinuation: jest.fn() }));

const close = Date.UTC(2026, 11, 14, 11);
const raw = {};
const reads = jest.mocked(readRecentContinuation);
const previousList = process.env.SPOT_ZONE_FILTER_MARKETS;
const previousFlag = process.env.BTC_ZONE_FILTER_ENABLED;
afterEach(() => {
  reads.mockReset();
  if (previousList === undefined) delete process.env.SPOT_ZONE_FILTER_MARKETS;
  else process.env.SPOT_ZONE_FILTER_MARKETS = previousList;
  if (previousFlag === undefined) delete process.env.BTC_ZONE_FILTER_ENABLED;
  else process.env.BTC_ZONE_FILTER_ENABLED = previousFlag;
});

test('same closed Purple permits the live gate and makes the light green', async () => {
  process.env.BTC_ZONE_FILTER_ENABLED = 'true';
  reads.mockResolvedValue({ purple: { market: 'BTC-USD', through: close, signals: [{ closedAt: close / 1000 }] } } as any);
  await expect(btcZoneAllowsNonPurple(close, raw)).resolves.toBe(true);
  await expect(btcZoneFilterLight(close, raw)).resolves.toEqual({ enabled: true, through: close, phase: 'impulse' });
});

test('a stale Spot hour never shows green and cannot pass the live gate', async () => {
  process.env.BTC_ZONE_FILTER_ENABLED = 'true';
  reads.mockResolvedValue({ purple: { market: 'BTC-USD', through: close - 3600000, signals: [] } } as any);
  await expect(btcZoneAllowsNonPurple(close, raw)).rejects.toThrow('matching closed Spot hour');
  await expect(btcZoneFilterLight(close, raw)).resolves.toEqual({ enabled: true, through: close, phase: 'unknown' });
});

test('a disabled filter never claims to enforce an entry rule', async () => {
  process.env.BTC_ZONE_FILTER_ENABLED = 'false';
  await expect(btcZoneFilterLight(close, raw)).resolves.toEqual({ enabled: false, through: close, phase: 'unknown' });
  expect(reads).not.toHaveBeenCalled();
});

test('only explicitly requested supported Spot markets may enable', () => {
  expect(spotZoneFilterEnabled('ETH-USD', 'ETH-USD, ARB-USD')).toBe(true);
  expect(spotZoneFilterEnabled('ARB-USD', 'ETH-USD, ARB-USD')).toBe(true);
  expect(spotZoneFilterEnabled('IMX-USD', 'ETH-USD, ARB-USD')).toBe(false);
  expect(spotZoneFilterEnabled('SOL-USD', 'SOL-USD')).toBe(false);
  expect(spotZoneFilterEnabled('INJ-USD', 'INJ-USD')).toBe(false);
});
test('ZEC checks a Purple from ZEC, and the light uses the identical live rule', async () => {
  process.env.SPOT_ZONE_FILTER_MARKETS = 'ZEC-USD';
  reads.mockResolvedValue({ purple: { market: 'ZEC-USD', through: close, signals: [{ closedAt: close / 1000 }] } } as any);
  await expect(spotZoneAllowsNonPurple('ZEC-USD', close, raw)).resolves.toBe(true);
  await expect(spotZoneFilterLight('ZEC-USD', close, raw)).resolves.toEqual({ enabled: true, through: close, phase: 'impulse' });
  expect(reads).toHaveBeenLastCalledWith('ZEC-USD', raw, expect.any(Number));
  reads.mockResolvedValue({ purple: { market: 'BTC-USD', through: close, signals: [{ closedAt: close / 1000 }] } } as any);
  await expect(spotZoneFilterLight('ZEC-USD', close, raw)).resolves.toEqual({ enabled: true, through: close, phase: 'unknown' });
  await expect(spotZoneAllowsNonPurple('ZEC-USD', close, raw)).rejects.toThrow('matching closed Spot hour');
});

test('current Purple is not itself proof the entry candle was already in impulse', async () => {
  reads.mockResolvedValue({ purple: { market: 'BTC-USD', through: close, signals: [{ closedAt: close / 1000 }] } } as any);
  await expect(readSpotEntryZone('BTC-USD', close, raw, false)).rejects.toThrow('prior Purple anchor');
  await expect(readSpotEntryZone('BTC-USD', close, raw)).resolves.toBe('impulse');
});
