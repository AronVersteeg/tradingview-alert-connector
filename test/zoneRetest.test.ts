import type { AddressInfo } from 'node:net';
import express from 'express';
import { createComboRetestRouter } from '../src/controllers/comboRetest';
import { buildComboRetest, parseComboRetestModes } from '../src/research/comboRetest';
import { readZoneRetestArchive, readZoneRetestTracking } from '../src/research/zoneRetest';
import { ARCHIVED_PURPLE_LINE_SETUPS, type PurpleLineMarket } from '../src/services/purpleLineSetup';

describe('Zone Retest', () => {
  jest.setTimeout(30_000);
  test('uses the same verified dYdX cutoff across the nine dashboard pairs', () => {
    for (const key of Object.keys(ARCHIVED_PURPLE_LINE_SETUPS) as PurpleLineMarket[]) {
      const z = readZoneRetestArchive(key);
      const tracking = readZoneRetestTracking(key, z);
      expect(z.through).toBe(Date.UTC(2026, 11, 14, 9));
      expect(tracking.tracking.verifiedThrough).toBe(z.through);
    }
  });
  test('allows one impulse mode, keeps fixed Purple-start independent, and refuses false phase coverage', () => {
    const z = readZoneRetestArchive('BTC-USD');
    const t = readZoneRetestTracking('BTC-USD', z);
    const modes = parseComboRetestModes('atr', 1)!;
    expect(parseComboRetestModes('atr')).toBeUndefined();
    expect(parseComboRetestModes('atr-purple-plus', 1)).toBeUndefined();
    const result = buildComboRetest('BTC-USD', modes, undefined, t, z);
    expect(result.summary.strategy).toBe('zone');
    expect(result.trades.some(row => row.entryPhase === 'correction')).toBe(true);
    expect(result.trades.some(row => row.entryPhase === 'impulse')).toBe(true);
    for (const row of result.trades) {
      expect(row.entryPhase === 'correction' ? ['atr-purple', 'purple'] : ['atr']).toContain(row.entryMode);
    }
    expect(() => buildComboRetest('BTC-USD', modes, undefined, t, { ...z, phases: z.phases.slice(1) }))
      .toThrow('Unverified Zone history.');
  });
  test('serves the same Zone configuration for the list and selected detail', async () => {
    const regular = jest.fn(async () => readZoneRetestTracking('BTC-USD', readZoneRetestArchive('BTC-USD')));
    const server = express().use(createComboRetestRouter(regular)).listen(0, '127.0.0.1');
    try {
      await new Promise<void>(resolve => server.once('listening', resolve));
      const port = (server.address() as AddressInfo).port;
      const root = `http://127.0.0.1:${port}/open-liquidity/v2`;
      const q = 'market=BTC-USD&modes=atr';
      const response = await fetch(`${root}/zone-retest?${q}`);
      expect(response.status).toBe(200);
      const data = await response.json() as any;
      expect(data.zone.correctionModes).toEqual(['atr-purple', 'purple']);
      expect(data.modes).toEqual(['atr']);
      const trade = data.trades.find((x: any) => x.entryPhase === 'correction');
      const detail = await fetch(`${root}/zone-retest?${q}&id=${trade.id}`);
      expect(detail.status).toBe(200);
      expect((await detail.json() as any).trade.entryPhase).toBe('correction');
      expect((await fetch(`${root}/combo-retest?${q}`)).status).toBe(400);
      expect(regular).not.toHaveBeenCalled();
    } finally { server.close(); }
  });
});
