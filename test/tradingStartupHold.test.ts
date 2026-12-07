import fs from 'fs';
import os from 'os';
import path from 'path';
import { TradingStartupHold } from '../src/services/tradingStartupHold';

function request(handler: any) {
  const res = { status: jest.fn().mockReturnThis(), json: jest.fn(), setHeader: jest.fn() };
  const next = jest.fn();
  handler({}, res, next);
  return { res, next };
}

describe('trading startup write hold', () => {
  beforeEach(() => jest.useFakeTimers({ now: new Date('2026-12-07T08:01:00Z') }));
  afterEach(() => { jest.useRealTimers(); jest.restoreAllMocks(); });

  test('unset preserves immediate startup, invalid configuration stays closed', async () => {
    const normal = new TradingStartupHold();
    await expect(normal.wait()).resolves.toBe(true);
    expect(normal.status()).toBeUndefined();
    expect(request(normal.rejectWrites).next).toHaveBeenCalled();

    jest.spyOn(console, 'error').mockImplementation(() => {});
    const invalid = new TradingStartupHold('901');
    await expect(invalid.wait()).resolves.toBe(false);
    await jest.advanceTimersByTimeAsync(1_000_000);
    expect(invalid.status()).toEqual({ phase: 'invalid' });
    expect(request(invalid.rejectWrites).res.status).toHaveBeenCalledWith(503);
  });

  test('real controller defers stop sync and interrupted-entry recovery and rejects trading POSTs', async () => {
    const oldEnv = process.env;
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'trading-startup-hold-'));
    const file = path.join(directory, 'crv.json');
    process.env = { ...oldEnv, DYDX_STARTUP_READ_ONLY_SECONDS: '60',
      DECENTRADER_GAP_ALERT_STATE_FILE: path.join(directory, 'btc.json'),
      OPEN_LIQUIDITY_V2_CRV_TRADE_STATE_FILE: file, OPEN_LIQUIDITY_V2_CRV_AUTO_TRADE_ENABLED: 'true',
      OPEN_LIQUIDITY_V2_CRV_INTRUSION_MONITOR_ENABLED: 'true', CRV_ENTRY_MODE: 'atr',
      DECENTRADER_DYNAMIC_SL_ENABLED: 'true', DECENTRADER_DYNAMIC_SL_LIVE_UPDATES_ENABLED: 'true',
      DECENTRADER_DYNAMIC_SL_COVERAGE_SYNC_ENABLED: 'false' };
    const state = { gapDailyEntry: { intent: { signature: 'fixture', outcome: 'UNKNOWN', phase: 'BROADCAST_STARTED',
      attemptedAt: new Date().toISOString(), signal: { direction: 'short', closedAt: Date.now() / 1000 - 60 },
      orderAlert: { price: 100, size: 2 }, plan: { activePlan: { stop: { price: 110 } } } } } };
    fs.writeFileSync(file, JSON.stringify(state));
    const client = {
      init: jest.fn(() => Promise.resolve()),
      getAccountSnapshot: jest.fn().mockResolvedValue({ markets: { 'CRV-USD': { oraclePrice: 99, stepSize: 1 } },
        openPositions: [{ market: 'CRV-USD', size: -2, entryPrice: 100 }] }),
      placeOrder: jest.fn(), syncTakeProfits: jest.fn(),
      syncTrailingStop: jest.fn().mockResolvedValue({ outcome: 'UNCHANGED', verified: true })
    };
    try {
      await jest.isolateModulesAsync(async () => {
        const registry = require('../src/services/dexRegistry');
        jest.spyOn(registry.DexRegistry.prototype, 'getDex').mockReturnValue(client);
        const legacy = require('../src/services/decentraderGapMonitor').decentraderGapMonitor;
        const legacyStart = jest.spyOn(legacy, 'start').mockImplementation(() => {});
        const allMonitors = require('../src/services/openLiquidityV2EthTradeMonitor');
        const crv = allMonitors.openLiquidityV2CrvTradeMonitor;
        for (const [name, monitor] of Object.entries<any>(allMonitors)) {
          if (name.startsWith('openLiquidityV2') && monitor !== crv && typeof monitor.start === 'function') {
            jest.spyOn(monitor, 'start').mockImplementation(() => {});
          }
        }
        jest.spyOn(allMonitors.openLiquidityV2BtcIntrusionMonitor, 'startBtcSpotCloseShadow').mockImplementation(() => {});
        const scan = jest.spyOn(crv, 'check').mockResolvedValue(undefined);
        jest.spyOn(crv, 'flushPurpleTriggerEmails').mockResolvedValue(undefined);
        const manuals = require('../src/services/btcManualTradeOverride').manualTradeOverrideMonitors;
        const manualStarts: ReturnType<typeof jest.spyOn>[] = [];
        for (const monitor of manuals.values()) manualStarts.push(jest.spyOn(monitor, 'start').mockImplementation(() => {}));
        const prototypes: Array<[string, string, string?]> = [
          ['decentralizedDomCollector', 'DecentralizedDomCollector'],
          ['openLiquidityV2Replica', 'OpenLiquidityV2ReplicaCollector'],
          ['coinGlassEthWhaleCollector', 'CoinGlassEthWhaleCollector'],
          ['shadowFractalMonitor', 'shadowFractalMonitor', 'instance'],
          ['binanceHourlyCloseFeed', 'binanceHourlyCloseFeed', 'instance']
        ];
        for (const [module, key, instance] of prototypes) {
          const target = require(`../src/services/${module}`)[key];
          jest.spyOn(instance ? target : target.prototype, 'start').mockImplementation(() => {});
        }
        const write = fs.writeFileSync;
        jest.spyOn(fs, 'writeFileSync').mockImplementation((target, data, options) => {
          if (typeof target === 'string' && target.endsWith('executed-alerts.json')) return;
          return write(target, data, options);
        });
        jest.spyOn(console, 'log').mockImplementation(() => {});
        const { default: router, tradingStartupHold } = require('../src/controllers/index');
        try {
          expect(tradingStartupHold.status().phase).toBe('initializing');
          await jest.advanceTimersByTimeAsync(59_999);
          expect(tradingStartupHold.status().phase).toBe('holding');
          for (const route of ['/', '/decentrader/live-test-edge', '/decentrader/gap-check']) {
            const handler = router.stack.find((layer: any) => layer.route?.path === route && layer.route.methods.post).route.stack[0].handle;
            const { res, next } = request(handler);
            expect(res.status).toHaveBeenCalledWith(503);
            expect(next).not.toHaveBeenCalled();
          }
          expect(legacyStart).not.toHaveBeenCalled();
          for (const start of manualStarts) expect(start).not.toHaveBeenCalled();
          expect(scan).not.toHaveBeenCalled();
          expect(client.getAccountSnapshot).not.toHaveBeenCalled();
          expect(client.placeOrder).not.toHaveBeenCalled();
          expect(client.syncTrailingStop).not.toHaveBeenCalled();
          expect(client.syncTakeProfits).not.toHaveBeenCalled();
          expect(JSON.parse(fs.readFileSync(file, 'utf8'))).toEqual(state);

          await jest.advanceTimersByTimeAsync(2);
          expect(tradingStartupHold.status().phase).toBe('released');
          expect(legacyStart).toHaveBeenCalledTimes(1);
          for (const start of manualStarts) expect(start).toHaveBeenCalledTimes(1);
          expect(scan).toHaveBeenCalledTimes(1);
          expect(client.syncTrailingStop).toHaveBeenCalledWith(expect.objectContaining({ trail_stop: 110 }),
            { requireVisibleReplacement: true });
          expect(client.placeOrder).not.toHaveBeenCalled();
          expect(client.syncTakeProfits).not.toHaveBeenCalled();
          const saved = JSON.parse(fs.readFileSync(file, 'utf8'));
          expect(saved.gapDailyEntry.intent.outcome).toBe('CONFIRMED');
          expect(saved.managedPosition.currentStop).toBe(110);
          expect(request(tradingStartupHold.rejectWrites).next).toHaveBeenCalled();
        } finally { crv.stop(); }
      });
    } finally {
      process.env = oldEnv;
      fs.rmSync(directory, { recursive: true, force: true });
    }
  }, 45_000);
});
