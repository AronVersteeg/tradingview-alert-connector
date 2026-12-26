import { liveZonePairs, paperDashboard } from '../services/paperDashboard';
import { readSpotZoneGeometry } from '../services/spotZoneGeometry';
import { isOptionalZoneMarket, optionalZones, optionalZoneInstrument } from '../services/paperMarkets';
import fs from 'fs';
import path from 'path';
import zlib from 'zlib';

import express, { Router } from 'express';
import { validateAlert } from '../services';
import { DexRegistry } from '../services/dexRegistry';
import {
  decentralizedDomCollectorForMarket,
  decentralizedDomCollectorsByMarket
} from '../services/decentralizedDomCollector';
import {
  btcCoinGlassWhaleSnapshot,
  decentraderGapMonitor,
} from '../services/decentraderGapMonitor';
import { loadRetestMarketTerms, parseRetestSizingQuery, retestSizing } from '../research/retestSizing';
import { DYDX_RETEST_TAKER_RATE, estimateRetestCosts, readRetestFunding } from '../research/retestCosts';
import { greenContinuationMarkers, readRecentContinuation } from '../research/greenContinuation';
import { buildPurpleFlexRetest, buildTrackedSingleRetest, expectedClosedThrough, readTrackingReplay } from '../research/retestTracking';
import { resolveSpotZoneContext } from '../research/spotZoneContext';
import { readDashboardRetestHistory } from '../research/greenRetestHistory';
import { readTrackingArchive } from '../research/retestTrackingArchive';
import { spotZoneMarkets, type SpotZoneMarket } from '../services/btcZoneEntryFilter';
import { PURPLE_LINE_SETUPS, purpleLineSetupForMarket, type PurpleLineMarket } from '../services/purpleLineSetup';
import {
  coinGlassEthWhaleCollector,
  coinGlassInjWhaleCollector,
  coinGlassWldWhaleCollector,
  coinGlassImxWhaleCollector,
  coinGlassCrvWhaleCollector,
  coinGlassArbWhaleCollector,
  coinGlassSolWhaleCollector,
  coinGlassZecWhaleCollector
} from '../services/coinGlassEthWhaleCollector';
import {
  openLiquidityV2BtcCollector,
  openLiquidityV2EthCollector,
  openLiquidityV2GoldCollector,
  openLiquidityV2InjCollector,
  openLiquidityV2WldCollector,
  openLiquidityV2ImxCollector,
  openLiquidityV2CrvCollector,
  openLiquidityV2ArbCollector,
  openLiquidityV2SolCollector,
  openLiquidityV2SilverCollector,
  openLiquidityV2ZecCollector
} from '../services/openLiquidityV2Replica';
import {
  openLiquidityV2BtcIntrusionMonitor,
  openLiquidityV2EthTradeMonitor,
  openLiquidityV2GoldIntrusionMonitor,
  openLiquidityV2InjTradeMonitor,
  openLiquidityV2WldTradeMonitor,
  openLiquidityV2ImxTradeMonitor,
  openLiquidityV2CrvTradeMonitor,
  openLiquidityV2ArbTradeMonitor,
  openLiquidityV2SolTradeMonitor,
  openLiquidityV2SilverIntrusionMonitor,
  openLiquidityV2ZecTradeMonitor
} from '../services/openLiquidityV2EthTradeMonitor';
import { buildSnoekScout } from '../services/snoekScout';
import { getSnoekCurrent } from '../services/snoekCurrent';
import { getSnoekRijnland } from '../services/snoekRijnland';
import { getSnoekRwsTemperature } from '../services/snoekRwsTemperature';
import { getSnoekStructures } from '../services/snoekStructures';
import { getSnoekWeather } from '../services/snoekWeather';
import { intrusionTheListSnapshot } from '../services/intrusionTheList';
import {
  binanceDailyFractalHistory,
  binanceWeeklyFractalHistory,
  isDailyFractalMarket
} from '../services/binanceDailyFractalHistory';
import { shadowFractalMonitor } from '../services/shadowFractalMonitor';
import { binanceCooldownHttpResponse, binanceHttpStatus } from '../services/binanceHttp';
import { binanceHourlyCloseFeed } from '../services/binanceHourlyCloseFeed';
import { TradingStartupHold } from '../services/tradingStartupHold';
import { btcSpotChartRouter } from './btcSpotChart';
import { createComboRetestRouter } from './comboRetest';
import { createBtcGapProjectionHistoryRouter } from './btcGapProjectionHistory';
import { BtcGapProjectionRecovery } from '../services/btcGapProjectionRecovery';
import { binanceMonthlyFractalsRouter } from './binanceMonthlyFractals';
import {
  btcManualTradeOverrideMonitor,
  manualTradeOverrideMonitorForMarket,
  manualTradeOverrideMonitors
} from '../services/btcManualTradeOverride';

const STORE_PATH = path.join(process.cwd(), 'data', 'executed-alerts.json');

// ================= STORE HELPERS =================

function loadStore(): Record<string, boolean> {
  try {
    return JSON.parse(fs.readFileSync(STORE_PATH, 'utf8'));
  } catch {
    return {};
  }
}

function saveStore(store: Record<string, boolean>) {
  fs.mkdirSync(path.dirname(STORE_PATH), { recursive: true });
  fs.writeFileSync(STORE_PATH, JSON.stringify(store, null, 2));
}

// Only hash VALID alerts
function alertHash(body: any): string {
  return `${body.strategy}_${body.market}_${body.time}`;
}

function isMonitorRequestAuthorized(req: express.Request): boolean {
  const expected = String(
    process.env.DECENTRADER_API_TOKEN ||
    process.env.TRADINGVIEW_PASSPHRASE ||
    ''
  ).trim();
  if (!expected) return false;

  const headerToken = req.header('X-Webhook-Token');
  const received =
    headerToken ||
    req.body?.passphrase ||
    req.body?.token ||
    req.query?.passphrase ||
    req.query?.token;

  return String(received || '').trim() === expected;
}

function isDecentraderLiveTestAuthorized(req: express.Request): boolean {
  const expected = String(process.env.DECENTRADER_LIVE_TEST_TOKEN || '').trim();
  if (!expected) return false;

  const received =
    req.header('X-Decentrader-Live-Test-Token') ||
    req.body?.liveTestToken ||
    req.body?.token;

  return String(received || '').trim() === expected;
}

// ================= GLOBAL REGISTRY =================

const dexRegistry = new DexRegistry();
export const tradingStartupHold = new TradingStartupHold(process.env.DYDX_STARTUP_READ_ONLY_SECONDS);

// ================= INITIALIZATION =================

function configureDecentraderTradeExecutor() {
  const client = dexRegistry.getDex('dydxv4') as any;

  if (
    !client ||
    typeof client.getAccountSnapshot !== 'function' ||
    typeof client.placeOrder !== 'function'
  ) {
    console.warn('Decentrader auto-trade executor not configured: dYdX v4 client is unavailable.');
    return;
  }

  decentraderGapMonitor.configureTradeExecutor({
    getAccountSnapshot: (markets: string[]) => client.getAccountSnapshot(markets),
    getStatefulOrderCapacity: (market: string) => client.getStatefulOrderCapacity(market),
    placeOrder: (alert: any) => client.placeOrder(alert),
    syncTakeProfits: (alert: any) => client.syncTakeProfits(alert),
    syncTrailingStop: (alert: any) => client.syncTrailingStop(alert)
  });
  openLiquidityV2BtcIntrusionMonitor.configureTradeExecutor({
    supportsEntrySubmissionCheckpoint: client.supportsEntrySubmissionCheckpoint === true,
    getClosedPositionResult: (market, direction, identity) => client.getClosedPositionResult(market, direction, identity),
    getAccountSnapshot: (markets: string[]) => client.getAccountSnapshot(markets),
    getStatefulOrderCapacity: (market: string) => client.getStatefulOrderCapacity(market),
    placeOrder: (alert: any, execution?: any) => client.placeOrder(alert, execution),
    syncTakeProfits: (alert: any) => client.syncTakeProfits(alert),
    syncTrailingStop: (alert, options) => client.syncTrailingStop(alert, options)
  });
  decentraderGapMonitor.configureManualBtcPlanProvider((account, direction) =>
    openLiquidityV2BtcIntrusionMonitor.getTradePlan(account, undefined, direction));
  openLiquidityV2EthTradeMonitor.configureTradeExecutor({
    supportsEntrySubmissionCheckpoint: client.supportsEntrySubmissionCheckpoint === true,
    getClosedPositionResult: (market, direction, identity) => client.getClosedPositionResult(market, direction, identity),
    getAccountSnapshot: (markets: string[]) => client.getAccountSnapshot(markets),
    getStatefulOrderCapacity: (market: string) => client.getStatefulOrderCapacity(market),
    placeOrder: (alert: any, execution?: any) => client.placeOrder(alert, execution),
    syncTakeProfits: (alert: any) => client.syncTakeProfits(alert),
    syncTrailingStop: (alert, options) => client.syncTrailingStop(alert, options)
  });
  openLiquidityV2InjTradeMonitor.configureTradeExecutor({
    supportsEntrySubmissionCheckpoint: client.supportsEntrySubmissionCheckpoint === true,
    getClosedPositionResult: (market, direction, identity) => client.getClosedPositionResult(market, direction, identity),
    getAccountSnapshot: (markets: string[]) => client.getAccountSnapshot(markets),
    getStatefulOrderCapacity: (market: string) => client.getStatefulOrderCapacity(market),
    placeOrder: (alert: any, execution?: any) => client.placeOrder(alert, execution),
    syncTakeProfits: (alert: any) => client.syncTakeProfits(alert),
    syncTrailingStop: (alert, options) => client.syncTrailingStop(alert, options)
  });
  openLiquidityV2WldTradeMonitor.configureTradeExecutor({
    supportsEntrySubmissionCheckpoint: client.supportsEntrySubmissionCheckpoint === true,
    getClosedPositionResult: (market, direction, identity) => client.getClosedPositionResult(market, direction, identity),
    getAccountSnapshot: (markets: string[]) => client.getAccountSnapshot(markets),
    getStatefulOrderCapacity: (market: string) => client.getStatefulOrderCapacity(market),
    placeOrder: (alert: any, execution?: any) => client.placeOrder(alert, execution),
    syncTakeProfits: (alert: any) => client.syncTakeProfits(alert),
    syncTrailingStop: (alert, options) => client.syncTrailingStop(alert, options)
  });
  for (const monitor of [openLiquidityV2ImxTradeMonitor, openLiquidityV2CrvTradeMonitor, openLiquidityV2ArbTradeMonitor,
    ...Array.from(liveZonePairs.values(), pair => pair.monitor)]) {
    monitor.configureTradeExecutor({
      supportsEntrySubmissionCheckpoint: client.supportsEntrySubmissionCheckpoint === true,
      getClosedPositionResult: (market, direction, identity) => client.getClosedPositionResult(market, direction, identity),
      getAccountSnapshot: (markets: string[]) => client.getAccountSnapshot(markets),
      getStatefulOrderCapacity: (market: string) => client.getStatefulOrderCapacity(market),
      placeOrder: (alert: any, execution?: any) => client.placeOrder(alert, execution),
      syncTakeProfits: (alert: any) => client.syncTakeProfits(alert),
      syncTrailingStop: (alert, options) => client.syncTrailingStop(alert, options)
    });
  }
  openLiquidityV2SolTradeMonitor.configureTradeExecutor({
    supportsEntrySubmissionCheckpoint: client.supportsEntrySubmissionCheckpoint === true,
    getClosedPositionResult: (market, direction, identity) => client.getClosedPositionResult(market, direction, identity),
    getAccountSnapshot: (markets: string[]) => client.getAccountSnapshot(markets),
    getStatefulOrderCapacity: (market: string) => client.getStatefulOrderCapacity(market),
    placeOrder: (alert: any, execution?: any) => client.placeOrder(alert, execution),
    syncTakeProfits: (alert: any) => client.syncTakeProfits(alert),
    syncTrailingStop: (alert, options) => client.syncTrailingStop(alert, options)
  });
  openLiquidityV2ZecTradeMonitor.configureTradeExecutor({
    supportsEntrySubmissionCheckpoint: client.supportsEntrySubmissionCheckpoint === true,
    getClosedPositionResult: (market, direction, identity) => client.getClosedPositionResult(market, direction, identity),
    getAccountSnapshot: (markets: string[]) => client.getAccountSnapshot(markets),
    getStatefulOrderCapacity: (market: string) => client.getStatefulOrderCapacity(market),
    placeOrder: (alert: any, execution?: any) => client.placeOrder(alert, execution),
    syncTakeProfits: (alert: any) => client.syncTakeProfits(alert),
    syncTrailingStop: (alert, options) => client.syncTrailingStop(alert, options)
  });
  openLiquidityV2GoldIntrusionMonitor.configureTradeExecutor({
    getAccountSnapshot: (markets: string[]) => client.getAccountSnapshot(markets),
    getStatefulOrderCapacity: (market: string) => client.getStatefulOrderCapacity(market),
    placeOrder: (alert: any) => client.placeOrder(alert),
    syncTakeProfits: (alert: any) => client.syncTakeProfits(alert),
    syncTrailingStop: (alert: any) => client.syncTrailingStop(alert)
  });
  openLiquidityV2SilverIntrusionMonitor.configureTradeExecutor({
    getAccountSnapshot: (markets: string[]) => client.getAccountSnapshot(markets),
    getStatefulOrderCapacity: (market: string) => client.getStatefulOrderCapacity(market),
    placeOrder: (alert: any) => client.placeOrder(alert),
    syncTakeProfits: (alert: any) => client.syncTakeProfits(alert),
    syncTrailingStop: (alert: any) => client.syncTrailingStop(alert)
  });
  shadowFractalMonitor.configureEntryHandler('BTC-USD', decentraderGapMonitor);
  shadowFractalMonitor.configureEntryHandler('ETH-USD', openLiquidityV2EthTradeMonitor);
  shadowFractalMonitor.configureEntryHandler('INJ-USD', openLiquidityV2InjTradeMonitor);
  shadowFractalMonitor.configureEntryHandler('WLD-USD', openLiquidityV2WldTradeMonitor);
  shadowFractalMonitor.configureEntryHandler('IMX-USD', openLiquidityV2ImxTradeMonitor);
  shadowFractalMonitor.configureEntryHandler('CRV-USD', openLiquidityV2CrvTradeMonitor);
  shadowFractalMonitor.configureEntryHandler('ARB-USD', openLiquidityV2ArbTradeMonitor);
  shadowFractalMonitor.configureEntryHandler('SOL-USD', openLiquidityV2SolTradeMonitor);
  shadowFractalMonitor.configureEntryHandler('ZEC-USD', openLiquidityV2ZecTradeMonitor);
  shadowFractalMonitor.configureEntryHandler('PAXG-USD', openLiquidityV2GoldIntrusionMonitor);
  shadowFractalMonitor.configureEntryHandler('XAG-USD', openLiquidityV2SilverIntrusionMonitor);
  btcManualTradeOverrideMonitor.configureEntryHandler(decentraderGapMonitor);
  manualTradeOverrideMonitorForMarket('ETH-USD')?.configureEntryHandler(openLiquidityV2EthTradeMonitor);
  manualTradeOverrideMonitorForMarket('INJ-USD')?.configureEntryHandler(openLiquidityV2InjTradeMonitor);
  manualTradeOverrideMonitorForMarket('WLD-USD')?.configureEntryHandler(openLiquidityV2WldTradeMonitor);
  manualTradeOverrideMonitorForMarket('IMX-USD')?.configureEntryHandler(openLiquidityV2ImxTradeMonitor);
  manualTradeOverrideMonitorForMarket('CRV-USD')?.configureEntryHandler(openLiquidityV2CrvTradeMonitor);
  manualTradeOverrideMonitorForMarket('ARB-USD')?.configureEntryHandler(openLiquidityV2ArbTradeMonitor);
  manualTradeOverrideMonitorForMarket('SOL-USD')?.configureEntryHandler(openLiquidityV2SolTradeMonitor);
  manualTradeOverrideMonitorForMarket('ZEC-USD')?.configureEntryHandler(openLiquidityV2ZecTradeMonitor);
  manualTradeOverrideMonitorForMarket('PAXG-USD')?.configureEntryHandler(openLiquidityV2GoldIntrusionMonitor);
  manualTradeOverrideMonitorForMarket('XAG-USD')?.configureEntryHandler(openLiquidityV2SilverIntrusionMonitor);
}

async function initializeExchanges() {
  console.log("Initializing exchanges...");

  saveStore({});
  console.log("Idempotency store reset.");

  const exchanges = ['dydxv4'];
 
  for (const name of exchanges) {
    const client = dexRegistry.getDex(name);

    if (!client) {
      console.warn(`Exchange ${name} not found in registry.`);
      continue;
    }

    if (typeof (client as any).init === 'function') {
      console.log(`Initializing ${name}...`);
      await (client as any).init();
      console.log(`${name} initialized.`);
    }
  }

  configureDecentraderTradeExecutor();
  console.log("All exchanges initialized.");
}

initializeExchanges()
  .then(() => tradingStartupHold.wait())
  .then((startAllowed) => {
    if (!startAllowed) return;
    decentraderGapMonitor.start();
    for (const collector of new Set(Object.values(decentralizedDomCollectorsByMarket))) {
      collector.start();
    }
    openLiquidityV2BtcCollector.start();
    openLiquidityV2BtcIntrusionMonitor.startBtcSpotCloseShadow();
    openLiquidityV2EthCollector.start(30_000);
    openLiquidityV2InjCollector.start(60_000);
    openLiquidityV2SolCollector.start(120_000);
    openLiquidityV2GoldCollector.start(135_000);
    openLiquidityV2SilverCollector.start(195_000);
    openLiquidityV2ZecCollector.start(285_000);
    openLiquidityV2WldCollector.start(420_000);
    openLiquidityV2ImxCollector.start(510_000);
    openLiquidityV2CrvCollector.start(585_000);
    openLiquidityV2ArbCollector.start(675_000);
    coinGlassEthWhaleCollector.configureObservationProvider(async () => {
      const payload = await openLiquidityV2EthCollector.getPayload();
      const frame = payload.frames?.[payload.frames.length - 1];
      return {
        frameTimestamp: frame?.t,
        currentPrice: Number(frame?.price),
        gap: payload.gaps?.[payload.gaps.length - 1]
      };
    });
    coinGlassEthWhaleCollector.start(45_000);
    coinGlassInjWhaleCollector.configureObservationProvider(async () => {
      const payload = await openLiquidityV2InjCollector.getPayload();
      const frame = payload.frames?.[payload.frames.length - 1];
      return {
        frameTimestamp: frame?.t,
        currentPrice: Number(frame?.price),
        gap: payload.gaps?.[payload.gaps.length - 1]
      };
    });
    coinGlassInjWhaleCollector.start(90_000);
    coinGlassSolWhaleCollector.configureObservationProvider(async () => {
      const payload = await openLiquidityV2SolCollector.getPayload();
      const frame = payload.frames?.[payload.frames.length - 1];
      return {
        frameTimestamp: frame?.t,
        currentPrice: Number(frame?.price),
        gap: payload.gaps?.[payload.gaps.length - 1]
      };
    });
    coinGlassSolWhaleCollector.start(150_000);
    coinGlassZecWhaleCollector.configureObservationProvider(async () => {
      const payload = await openLiquidityV2ZecCollector.getPayload();
      const frame = payload.frames?.[payload.frames.length - 1];
      return {
        frameTimestamp: frame?.t,
        currentPrice: Number(frame?.price),
        gap: payload.gaps?.[payload.gaps.length - 1]
      };
    });
    coinGlassZecWhaleCollector.start(315_000);
    coinGlassWldWhaleCollector.configureObservationProvider(async () => {
      const payload = await openLiquidityV2WldCollector.getPayload();
      const frame = payload.frames?.[payload.frames.length - 1];
      return { frameTimestamp: frame?.t, currentPrice: Number(frame?.price), gap: payload.gaps?.[payload.gaps.length - 1] };
    });
    coinGlassWldWhaleCollector.start(450_000);
    coinGlassImxWhaleCollector.configureObservationProvider(async () => {
      const payload = await openLiquidityV2ImxCollector.getPayload();
      const frame = payload.frames?.[payload.frames.length - 1];
      return { frameTimestamp: frame?.t, currentPrice: Number(frame?.price), gap: payload.gaps?.[payload.gaps.length - 1] };
    });
    coinGlassCrvWhaleCollector.configureObservationProvider(async () => {
      const payload = await openLiquidityV2CrvCollector.getPayload();
      const frame = payload.frames?.[payload.frames.length - 1];
      return { frameTimestamp: frame?.t, currentPrice: Number(frame?.price), gap: payload.gaps?.[payload.gaps.length - 1] };
    });
    coinGlassArbWhaleCollector.configureObservationProvider(async () => {
      const payload = await openLiquidityV2ArbCollector.getPayload();
      const frame = payload.frames?.[payload.frames.length - 1];
      return { frameTimestamp: frame?.t, currentPrice: Number(frame?.price), gap: payload.gaps?.[payload.gaps.length - 1] };
    });
    coinGlassImxWhaleCollector.start(540_000);
    coinGlassCrvWhaleCollector.start(615_000);
    coinGlassArbWhaleCollector.start(705_000);
    openLiquidityV2BtcIntrusionMonitor.start(15_000);
    openLiquidityV2EthTradeMonitor.start(75_000);
    openLiquidityV2InjTradeMonitor.start(105_000);
    openLiquidityV2GoldIntrusionMonitor.start(165_000);
    openLiquidityV2SilverIntrusionMonitor.start(225_000);
    openLiquidityV2SolTradeMonitor.start(255_000);
    openLiquidityV2ZecTradeMonitor.start(345_000);
    openLiquidityV2WldTradeMonitor.start(465_000);
    openLiquidityV2ImxTradeMonitor.start(555_000);
    openLiquidityV2CrvTradeMonitor.start(630_000);
    openLiquidityV2ArbTradeMonitor.start(720_000);
    for (const [market, pair] of liveZonePairs) pair.monitor.start(optionalZones[market].delayMs);
    binanceHourlyCloseFeed.start();
    [...manualTradeOverrideMonitors.values()].forEach((monitor, index) => monitor.start(30_000 + index * 5_000));
    shadowFractalMonitor.start(390_000);
  })
  .catch((err) => {
    console.error("Exchange initialization failed:", err);
    process.exit(1);
  });

// ================= ROUTER =================

const router: Router = express.Router();
router.use((req, res, next) => {
  if ([req.query.market, req.body?.market, req.body?.symbol].some(optionalZoneInstrument)) {
    const market = String(req.query.market || req.body?.market || req.body?.symbol).toUpperCase();
    res.setHeader('X-Observe-Only', String(!isOptionalZoneMarket(market) || !liveZonePairs.has(market)));
    if (!['GET', 'HEAD', 'OPTIONS'].includes(req.method) ||
        /^\/(?:decentrader\/(?:manual-override|trade-plan)|open-liquidity\/v2\/retest-executions)\/?$/i.test(req.path)) {
      return res.status(403).send({ error: 'Manual orders and account access disabled for this market.' });
    }
  }
  next();
});
router.use(btcSpotChartRouter);
const btcGapRecovery = new BtcGapProjectionRecovery(() => openLiquidityV2BtcCollector.historyDirectory());
router.use(createBtcGapProjectionHistoryRouter(() => decentraderGapMonitor.getGapProjectionHistory(), () => btcGapRecovery.read()));
router.use(binanceMonthlyFractalsRouter);

// Health check
router.get('/', async (req, res) => {
  res.send('OK');
});

// ================= SNOEK AI TOOLS =================

router.get('/snoek', async (req, res) => {
  // PDOK tiles are cross-origin images and do not opt into Helmet's COEP policy.
  res.removeHeader('Cross-Origin-Embedder-Policy');
  res.setHeader(
    'Content-Security-Policy',
    [
      "default-src 'self'",
      "base-uri 'self'",
      "object-src 'none'",
      "script-src 'self' 'unsafe-inline' https://unpkg.com",
      "script-src-attr 'none'",
      "style-src 'self' 'unsafe-inline' https://unpkg.com",
      "img-src 'self' data: blob: https://service.pdok.nl https://geo.rijkswaterstaat.nl",
      "connect-src 'self'",
      "font-src 'self' https: data:",
      "form-action 'self'",
      "frame-ancestors 'self'",
      'upgrade-insecure-requests'
    ].join('; ')
  );
  res.setHeader('Cache-Control', 'no-store');
  res.sendFile(path.join(process.cwd(), 'public', 'snoek', 'index.html'));
});

router.get('/snoek/imwa-kunstwerken-visgids.svg', async (_req, res) => {
  res.setHeader('Cache-Control', 'public, max-age=86400');
  res.sendFile(path.join(process.cwd(), 'public', 'snoek', 'imwa-kunstwerken-visgids.svg'));
});

router.get('/snoek/api/scout', async (req, res) => {
  res.send(buildSnoekScout(req.query as any));
});

router.post('/snoek/api/scout', async (req, res) => {
  res.send(buildSnoekScout(req.body || {}));
});

router.get('/snoek/api/weather', async (req, res) => {
  try {
    const location = String(req.query.location || 'Velsen-Zuid').trim();
    res.setHeader('Cache-Control', 'public, max-age=600');
    res.send(await getSnoekWeather(location));
  } catch (error) {
    console.error('Snoek weather lookup failed:', error);
    res.status(502).send({
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

router.get('/snoek/api/structures', async (req, res) => {
  try {
    res.setHeader('Cache-Control', 'public, max-age=3600');
    res.send(await getSnoekStructures(req.query));
  } catch (error) {
    console.error('Snoek structures lookup failed:', error);
    res.status(502).send({
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

router.get('/snoek/api/current', async (_req, res) => {
  try {
    res.setHeader('Cache-Control', 'public, max-age=300');
    res.send(await getSnoekCurrent());
  } catch (error) {
    console.error('Snoek current lookup failed:', error);
    res.status(502).send({
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

router.get('/snoek/api/rijnland', async (_req, res) => {
  try {
    // The service already caches upstream data; HTTP caches can otherwise keep an old response shape after deploys.
    res.setHeader('Cache-Control', 'no-store');
    res.send(await getSnoekRijnland());
  } catch (error) {
    console.error('Snoek Rijnland lookup failed:', error);
    res.status(502).send({
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

router.get('/snoek/api/rws-temperature', async (_req, res) => {
  try {
    res.setHeader('Cache-Control', 'public, max-age=300');
    res.send(await getSnoekRwsTemperature());
  } catch (error) {
    console.error('Snoek RWS temperature lookup failed:', error);
    res.status(502).send({
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

// ================= ACCOUNTS =================

router.get('/accounts', async (req, res) => {
  console.log('Received GET /accounts request.');

  try {
    const client = dexRegistry.getDex('dydxv4');

    if (!client) {
      return res.status(500).send({ dydxv4: false, error: 'Client not found' });
    }

    const ready = await client.getIsAccountReady();

    res.send({ dydxv4: ready });

  } catch (error) {
    console.error('Failed to get account readiness:', error);
    res.status(500).send('Internal server error');
  }
});

// ================= ALERT HANDLER =================

router.post('/', tradingStartupHold.rejectWrites, async (req, res) => {
  console.log('Received TradingView strategy alert:', {
    exchange: req.body?.exchange,
    strategy: req.body?.strategy,
    market: req.body?.market,
    desiredPosition: req.body?.desired_position,
    signal: req.body?.signal,
    time: req.body?.time
  });

  // ---------- VALIDATION FIRST ----------
  const validated = await validateAlert(req.body);

  if (!validated) {
    console.log('❌ Invalid alert received');
    return res.send('Error. alert message is not valid');
  }

  // ---------- IDEMPOTENCY AFTER VALIDATION ----------
  const store = loadStore();
  const hash = alertHash(req.body);

  if (store[hash]) {
    console.log('⏭ Duplicate TradingView alert genegeerd');
    return res.send('duplicate');
  }

  store[hash] = true;
  saveStore(store);

  const exchange = req.body['exchange']?.toLowerCase() || 'dydxv4';
  const dexClient = dexRegistry.getDex(exchange);

  if (!dexClient) {
    return res.send(`Error. Exchange: ${exchange} is not supported`);
  }

  res.send('OK');

  dexClient.placeOrder(req.body).catch((error) => {
    console.error('Order placement failed after webhook acknowledgement:', error);
  });
});

// ================= DECENTRADER GAP MONITOR =================

router.get('/decentrader/gap-status', async (req, res) => {
  res.send(decentraderGapMonitor.getStatus());
});

router.get('/decentrader/map', async (req, res) => {
  res.setHeader(
    'Content-Security-Policy',
    [
      "default-src 'self'",
      "base-uri 'self'",
      "object-src 'none'",
      "script-src 'self' 'unsafe-inline'",
      "script-src-attr 'none'",
      "style-src 'self' 'unsafe-inline'",
      "img-src 'self' data:",
      "connect-src 'self' https://arons-tradingview-alert-connector.onrender.com wss://stream.binance.com:9443 wss://stream.binance.com:443",
      "frame-src 'self'",
      "font-src 'self' https: data:",
      "form-action 'self'",
      "frame-ancestors 'self'",
      'upgrade-insecure-requests'
    ].join('; ')
  );
  res.setHeader('Cache-Control', 'no-store');
  res.sendFile(path.join(process.cwd(), 'public', 'decentrader_liquidity_timelapse.html'));
});

router.get('/decentrader/liquidity-timelapse', async (req, res) => {
  try {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Cache-Control', 'no-store');
    const json = JSON.stringify(await decentraderGapMonitor.getTimelapsePayload());
    if (String(req.headers['accept-encoding'] || '').includes('gzip')) {
      const compressed = await new Promise<Buffer>((resolve, reject) => {
        zlib.gzip(json, { level: 6 }, (error, result) => error ? reject(error) : resolve(result));
      });
      res.setHeader('Content-Type', 'application/json; charset=utf-8');
      res.setHeader('Content-Encoding', 'gzip');
      res.setHeader('Vary', 'Accept-Encoding');
      res.send(compressed);
      return;
    }
    res.type('json').send(json);
  } catch (error) {
    console.error('Decentrader timelapse payload request failed:', error);
    res.status(500).send({
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

router.get('/research/binance/status', (_req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  res.send({ hosts: binanceHttpStatus(), hourlyCloseStream: binanceHourlyCloseFeed.status() });
});

router.get('/research/dom-collector/status', async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('Access-Control-Allow-Origin', '*');
  const market = String(req.query.market || 'BTC-USD').replace(/_/g, '-').toUpperCase();
  const collector = decentralizedDomCollectorForMarket(market);
  if (!collector) return res.status(400).send({ ok: false, error: `Unsupported DOM market: ${market}` });
  res.send(collector.getStatus());
});

router.get('/research/dom-collector/history', async (req, res) => {
  try {
    res.setHeader('Cache-Control', 'no-store');
    res.setHeader('Access-Control-Allow-Origin', '*');
    const market = String(req.query.market || 'BTC-USD').replace(/_/g, '-').toUpperCase();
    const collector = decentralizedDomCollectorForMarket(market);
    if (!collector) return res.status(400).send({ ok: false, error: `Unsupported DOM market: ${market}` });
    res.send(collector.getHistory({
      from: typeof req.query.from === 'string' ? req.query.from : undefined,
      to: typeof req.query.to === 'string' ? req.query.to : undefined,
      maxPoints: Number(req.query.maxPoints || 720)
    }));
  } catch (error) {
    console.error('Decentralized DOM collector history request failed:', error);
    res.status(500).send({
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

router.get('/research/intrusion-the-list', async (_req, res) => {
  try {
    res.setHeader('Cache-Control', 'no-store');
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.send(intrusionTheListSnapshot());
  } catch (error) {
    console.error('The List snapshot request failed:', error);
    res.status(500).send({
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

router.get('/research/binance-daily-fractals', async (req, res) => {
  try {
    const market = String(req.query.market || 'BTC-USD').replace(/_/g, '-').toUpperCase();
    if (!isDailyFractalMarket(market)) {
      return res.status(400).send({
        ok: false,
        error: 'Daily fractal history supports BTC-USD, ETH-USD, INJ-USD, SOL-USD, ZEC-USD, WLD-USD, IMX-USD, CRV-USD, ARB-USD, PAXG-USD and XAG-USD.'
      });
    }
    res.setHeader('Cache-Control', 'no-store');
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.send(await binanceDailyFractalHistory(market, req.query.refresh === '1'));
  } catch (error) {
    const cooldown = binanceCooldownHttpResponse(error);
    if (cooldown) {
      res.setHeader('Retry-After', cooldown.retryAfter);
      return res.status(cooldown.status).send(cooldown.body);
    }
    console.error('Binance daily fractal history request failed:', error);
    res.status(502).send({
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

router.get('/research/binance-weekly-fractals', async (req, res) => {
  try {
    const market = String(req.query.market || 'BTC-USD').replace(/_/g, '-').toUpperCase();
    if (!isDailyFractalMarket(market)) {
      return res.status(400).send({
        ok: false,
        error: 'Weekly fractal history supports BTC-USD, ETH-USD, INJ-USD, SOL-USD, ZEC-USD, WLD-USD, IMX-USD, CRV-USD, ARB-USD, PAXG-USD and XAG-USD.'
      });
    }
    res.setHeader('Cache-Control', 'no-store');
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.send(await binanceWeeklyFractalHistory(market, req.query.refresh === '1'));
  } catch (error) {
    const cooldown = binanceCooldownHttpResponse(error);
    if (cooldown) {
      res.setHeader('Retry-After', cooldown.retryAfter);
      return res.status(cooldown.status).send(cooldown.body);
    }
    console.error('Binance weekly fractal history request failed:', error);
    res.status(502).send({
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

router.get('/research/shadow-fractal/status', async (_req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.send(shadowFractalMonitor.getStatus());
});

function requestedManualOverrideMonitor(req: express.Request) {
  const market = req.body?.market || req.query?.market || 'BTC-USD';
  return manualTradeOverrideMonitorForMarket(market);
}

router.get('/decentrader/manual-override', async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('Access-Control-Allow-Origin', '*');
  const monitor = requestedManualOverrideMonitor(req);
  if (!monitor) return res.status(400).send({ ok: false, error: `Unsupported manual override market ${req.query?.market}.` });
  res.send(monitor.getStatus());
});

router.options('/decentrader/manual-override', (_req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, PATCH, DELETE, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, X-Webhook-Token');
  res.sendStatus(204);
});

router.post('/decentrader/manual-override', async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  if (!isMonitorRequestAuthorized(req)) {
    return res.status(401).send({ ok: false, error: 'Unauthorized' });
  }
  try {
    res.setHeader('Cache-Control', 'no-store');
    const monitor = requestedManualOverrideMonitor(req);
    if (!monitor) return res.status(400).send({ ok: false, error: `Unsupported manual override market ${req.body?.market || req.query?.market}.` });
    res.send({ ok: true, override: monitor.arm(req.body) });
  } catch (error) {
    res.status(400).send({ ok: false, error: error instanceof Error ? error.message : String(error) });
  }
});

router.patch('/decentrader/manual-override', async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  if (!isMonitorRequestAuthorized(req)) {
    return res.status(401).send({ ok: false, error: 'Unauthorized' });
  }
  try {
    res.setHeader('Cache-Control', 'no-store');
    const monitor = requestedManualOverrideMonitor(req);
    if (!monitor) return res.status(400).send({ ok: false, error: `Unsupported manual override market ${req.body?.market || req.query?.market}.` });
    const planId = req.body?.id || req.query?.id;
    res.send({ ok: true, override: monitor.update(planId, req.body) });
  } catch (error) {
    res.status(409).send({ ok: false, error: error instanceof Error ? error.message : String(error) });
  }
});

router.delete('/decentrader/manual-override', async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  if (!isMonitorRequestAuthorized(req)) {
    return res.status(401).send({ ok: false, error: 'Unauthorized' });
  }
  try {
    res.setHeader('Cache-Control', 'no-store');
    const monitor = requestedManualOverrideMonitor(req);
    if (!monitor) return res.status(400).send({ ok: false, error: `Unsupported manual override market ${req.body?.market || req.query?.market}.` });
    const planId = req.body?.id || req.query?.id || req.body?.direction || req.query?.direction;
    res.send({ ok: true, override: monitor.cancel(planId) });
  } catch (error) {
    res.status(409).send({ ok: false, error: error instanceof Error ? error.message : String(error) });
  }
});

function openLiquidityV2CollectorForMarket(market: string) {
  if (isOptionalZoneMarket(market) && liveZonePairs.has(market)) return liveZonePairs.get(market)!.collector;
  const paper = paperDashboard(market);
  if (paper) return paper;
  if (market === 'BTC-USD') return openLiquidityV2BtcCollector;
  if (market === 'ETH-USD') return openLiquidityV2EthCollector;
  if (market === 'INJ-USD') return openLiquidityV2InjCollector;
  if (market === 'WLD-USD') return openLiquidityV2WldCollector;
  if (market === 'IMX-USD') return openLiquidityV2ImxCollector;
  if (market === 'CRV-USD') return openLiquidityV2CrvCollector;
  if (market === 'ARB-USD') return openLiquidityV2ArbCollector;
  if (market === 'SOL-USD') return openLiquidityV2SolCollector;
  if (market === 'ZEC-USD') return openLiquidityV2ZecCollector;
  if (market === 'PAXG-USD') return openLiquidityV2GoldCollector;
  if (market === 'XAG-USD') return openLiquidityV2SilverCollector;
  return undefined;
}

function openLiquidityV2MonitorForMarket(market: string) {
  if (isOptionalZoneMarket(market)) return liveZonePairs.get(market)?.monitor;
  if (market === 'BTC-USD') return openLiquidityV2BtcIntrusionMonitor;
  if (market === 'ETH-USD') return openLiquidityV2EthTradeMonitor;
  if (market === 'INJ-USD') return openLiquidityV2InjTradeMonitor;
  if (market === 'WLD-USD') return openLiquidityV2WldTradeMonitor;
  if (market === 'IMX-USD') return openLiquidityV2ImxTradeMonitor;
  if (market === 'CRV-USD') return openLiquidityV2CrvTradeMonitor;
  if (market === 'ARB-USD') return openLiquidityV2ArbTradeMonitor;
  if (market === 'SOL-USD') return openLiquidityV2SolTradeMonitor;
  if (market === 'ZEC-USD') return openLiquidityV2ZecTradeMonitor;
  if (market === 'PAXG-USD') return openLiquidityV2GoldIntrusionMonitor;
  if (market === 'XAG-USD') return openLiquidityV2SilverIntrusionMonitor;
  return undefined;
}

function openLiquidityV2CoinGlassForMarket(market: string) {
  if (market === 'ETH-USD') return coinGlassEthWhaleCollector;
  if (market === 'INJ-USD') return coinGlassInjWhaleCollector;
  if (market === 'WLD-USD') return coinGlassWldWhaleCollector;
  if (market === 'IMX-USD') return coinGlassImxWhaleCollector;
  if (market === 'CRV-USD') return coinGlassCrvWhaleCollector;
  if (market === 'ARB-USD') return coinGlassArbWhaleCollector;
  if (market === 'SOL-USD') return coinGlassSolWhaleCollector;
  if (market === 'ZEC-USD') return coinGlassZecWhaleCollector;
  return undefined;
}

function emptyCoinGlassWhaleSnapshot() {
  return {
    enabled: false,
    symbol: '',
    minUsd: 0,
    levels: [],
    history: [],
    observations: [],
    fetchedAt: undefined,
    error: undefined
  };
}

function coinGlassWhaleSnapshotForMarket(market: string) {
  const collector = openLiquidityV2CoinGlassForMarket(market);
  if (collector) return collector.snapshot();
  if (market === 'BTC-USD') return btcCoinGlassWhaleSnapshot();
  return emptyCoinGlassWhaleSnapshot();
}

router.get('/open-liquidity/v2/status', async (req, res) => {
  const market = String(req.query.market || 'BTC-USD').replace(/_/g, '-').toUpperCase();
  const collector = openLiquidityV2CollectorForMarket(market);
  if (!collector) {
    return res.status(400).send({
      ok: false,
      error: 'Open Liquidity V2 supports BTC-USD, ETH-USD, INJ-USD, SOL-USD, ZEC-USD, WLD-USD, IMX-USD, CRV-USD, ARB-USD, PAXG-USD and XAG-USD.'
    });
  }
  const monitor = openLiquidityV2MonitorForMarket(market);
  const coinGlass = coinGlassWhaleSnapshotForMarket(market);
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.send({
    ...collector.getStatus(),
    execution: paperDashboard(market)?.execution ?? monitor?.getStatus(),
    coinGlass: {
      enabled: coinGlass.enabled,
      symbol: coinGlass.symbol,
      levels: coinGlass.levels.length,
      history: coinGlass.history.length,
      observations: coinGlass.observations.length,
      fetchedAt: coinGlass.fetchedAt,
      error: coinGlass.error
    }
  });
});

router.get('/open-liquidity/v2/liquidity-timelapse', async (req, res) => {
  try {
    const market = String(req.query.market || 'BTC-USD').replace(/_/g, '-').toUpperCase();
    const collector = openLiquidityV2CollectorForMarket(market);
    if (!collector) {
      return res.status(400).send({
        ok: false,
        error: 'Open Liquidity V2 supports BTC-USD, ETH-USD, INJ-USD, SOL-USD, ZEC-USD, WLD-USD, IMX-USD, CRV-USD, ARB-USD, PAXG-USD and XAG-USD.'
      });
    }
    const payload = await collector.getPayload();
    const latestFrame = payload.frames?.[payload.frames.length - 1];
    const latestGap = payload.gaps?.[payload.gaps.length - 1];
    const monitor = openLiquidityV2MonitorForMarket(market);
    const coinGlassCollector = openLiquidityV2CoinGlassForMarket(market);
    if (coinGlassCollector) {
      coinGlassCollector.recordObservation(
        latestFrame?.t,
        Number(latestFrame?.price),
        latestGap
      );
    }
    const coinGlassWhaleLevels = coinGlassWhaleSnapshotForMarket(market);
    const asset = market.split('-')[0];
    const configuredAssetMinUsd = Number(process.env[`COINGLASS_WHALE_${asset}_LEVEL_MIN_USD`]);
    const configuredMinUsd = market === 'BTC-USD'
      ? Number(process.env.COINGLASS_TP_CONFLUENCE_MIN_USD)
      : configuredAssetMinUsd;
    const configuredMaxDistanceUsd = Number(
      process.env[`COINGLASS_TP_CONFLUENCE_${asset}_MAX_DISTANCE_USD`] ||
      process.env.COINGLASS_TP_CONFLUENCE_MAX_DISTANCE_USD
    );
    const configuredLongDurationHours = Number(process.env.COINGLASS_TP_CONFLUENCE_LONG_DURATION_HOURS);

    res.setHeader('Cache-Control', 'no-store');
    res.setHeader('Access-Control-Allow-Origin', '*');
    const execution = paperDashboard(market)?.snapshot() ?? monitor?.snapshot();
    res.send({
      ...payload,
      ...(execution || {}),
      source: monitor
        ? {
            ...payload.source,
            note:
              market === 'BTC-USD'
                ? 'BTC_ENTRY_MODE accepts a comma-separated list of automatic modes (e.g. atr-purple,atr-purple-plus); manual and off are standalone. Green uses a Spot intrusion and gap break; Purple adds a Daily break. ATR requires a directional dYdX body >= 2x prior 14-hour Spot ATR. ATR Purple+ requires the first regular Purple after a confirmed same-direction ATR Purple loss. Automatic entries keep the dYdX signal-open SL, Yellow-gated trailing and no TPs.'
                : market === 'PAXG-USD'
                ? 'GOLD Public Perp V2 uses a causal Binance XAUUSDT Futures liquidation-cohort reconstruction with PAXG confirmation. Visual intrusions, filtered confirmations and SMTP Delay history are monitored identically to the crypto pairs. When explicitly enabled, filtered Gold intrusions are independently managed on dYdX PAXG-USD with the shared risk, fractal SL and TP settings.'
                : market === 'XAG-USD'
                  ? 'SILVER Public Perp V2 uses a causal Binance XAGUSDT Futures liquidation-cohort reconstruction. Filtered intrusions and SMTP Delay history use the shared candle and taker-delta rules; live execution is independently managed on dYdX XAG-USD with the shared dollar-risk, Williams-fractal SL and TP settings.'
                  : purpleLineSetupForMarket(market)
                  ? `${asset}_ENTRY_MODE accepts a comma-separated list of automatic modes (e.g. atr-purple,atr-purple-plus); manual and off are standalone. The first matching mode wins. Automatic entries use dYdX signal-open SL, fractal sizing and Yellow-gated trailing without TPs.`
                  : `${asset} Public Perp V2 uses a causal Binance Spot liquidation-cohort reconstruction. Visual intrusions are monitored with the shared Delay filter and, when enabled, managed independently on dYdX ${market} with the shared risk, fractal SL and TP environment settings.`
          }
        : payload.source,
      coinGlassWhaleLevels,
      coinGlassTpConfluence: {
        enabled:
          coinGlassWhaleLevels.enabled !== false &&
          String(process.env.COINGLASS_TP_CONFLUENCE_ENABLED || 'true').toLowerCase() !== 'false',
        minUsd: Number.isFinite(configuredMinUsd) && configuredMinUsd > 0
          ? configuredMinUsd
          : coinGlassWhaleLevels.minUsd,
        maxDistanceUsd: Number.isFinite(configuredMaxDistanceUsd) && configuredMaxDistanceUsd > 0
          ? configuredMaxDistanceUsd
          : market === 'ETH-USD' ? 15 : market === 'INJ-USD' ? 0.05 : market === 'SOL-USD' ? 1 : market === 'ZEC-USD' ? 5 : market === 'WLD-USD' ? 0.025 : market === 'IMX-USD' ? 0.01 : market === 'CRV-USD' ? 0.005 : market === 'ARB-USD' ? 0.01 : market === 'XAG-USD' ? 0.5 : 200,
        longDurationHours: Number.isFinite(configuredLongDurationHours) && configuredLongDurationHours > 0
          ? configuredLongDurationHours
          : 14 * 24
      }
    });
  } catch (error) {
    console.error('Open Liquidity V2 payload request failed:', error);
    res.status(500).send({
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

type TrackedRetest = ReturnType<typeof buildTrackedSingleRetest> | Awaited<ReturnType<typeof buildPurpleFlexRetest>>;
type GreenRetestCache = { expires: number; retryAt: number; data?: TrackedRetest; pending?: Promise<TrackedRetest> };
const greenRetestCaches = new Map<string, GreenRetestCache>();
const sizingRetestCaches = new Map<string, GreenRetestCache>();
const GREEN_RETEST_CACHE_LIMIT = 8;
const dashboardTracking = (market: PurpleLineMarket, archivedOnly = false) =>
  readTrackingReplay(market, () => {
    const collector = openLiquidityV2CollectorForMarket(market);
    if (collector?.getStatus().liveReplayReady) return collector.getPayload();
  }, archivedOnly);

// Chart shading uses Spot alone. dYdX candles/funding remain required by Retest, never by this visualization.
type SpotZoneResult = { symbol: string; venue: 'Binance Spot'; from: number; through: number;
  geometry?: Awaited<ReturnType<typeof readSpotZoneGeometry>>;
  purples: { closedAt: number; direction: string; close: number }[] };
const spotZoneCache = new Map<SpotZoneMarket, { until: number; result: SpotZoneResult }>();
const spotZonePending = new Map<SpotZoneMarket, Promise<SpotZoneResult>>();
function getSpotZoneResult(market: SpotZoneMarket, symbol: string): Promise<SpotZoneResult> {
  const now = Date.now(), cached = spotZoneCache.get(market);
  if (cached && now < cached.until) return Promise.resolve(cached.result);
  const pending = spotZonePending.get(market);
  if (pending) return pending;
  if (spotZonePending.size >= 2) {
    if (cached) return Promise.resolve(cached.result);
    return Promise.reject(new Error('Spot zone source busy.'));
  }
  const task = Promise.resolve().then(async () => {
    const tail = readTrackingArchive(market);
    const archive = (tail && readDashboardRetestHistory(market, 'purple', tail) || readDashboardRetestHistory(market, 'purple'))?.context;
    if (!archive || archive.market !== market) throw new Error('Verified Spot zone archive unavailable.');
    let recent: typeof archive | undefined;
    try {
      const collector = openLiquidityV2CollectorForMarket(market);
      // Do not bootstrap cold collectors from a UI request. Persisted observations are sufficient if the same Spot checks pass.
      if (collector?.getStatus().observations) {
        const payload = await collector.getPayload();
        if (payload?.frames?.at(-1)?.startedAtMs + 3_600_000 > archive.through) {
          recent = (await readRecentContinuation(market, payload, now)).purple;
        }
      }
    } catch { /* Leave unknown chart hours unshaded. */ }
    const { from, through, signals } = resolveSpotZoneContext(archive, recent, now);
    const close = expectedClosedThrough(now);
    const directory = openLiquidityV2CollectorForMarket(market)?.historyDirectory();
    const geometry = directory ? await readSpotZoneGeometry(market, directory, now).catch(() => undefined) : undefined;
    const result: SpotZoneResult = { symbol, venue: 'Binance Spot', from, through, geometry,
      purples: signals.map(({ closedAt, direction, close }) => ({ closedAt, direction, close })) };
    spotZoneCache.set(market, { until: through === close ? close + 3_600_000 : Date.now() + 30_000, result });
    return result;
  }).finally(() => spotZonePending.delete(market));
  spotZonePending.set(market, task);
  return task;
}

for (const market of spotZoneMarkets) {
  const symbol = market.replace('-USD', 'USDT');
  const status = () => paperDashboard(market)?.getZoneStatus() ?? openLiquidityV2MonitorForMarket(market)!.getZoneStatus();
  router.get(`/open-liquidity/v2/${market.slice(0, -4).toLowerCase()}-spot-zone-status`, (_req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.send(status());
  });
  router.get(`/open-liquidity/v2/${market.slice(0, -4).toLowerCase()}-spot-zones`, async (_req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    try { return res.send({ ...await getSpotZoneResult(market, symbol), filter: status() }); }
    catch { return res.status(503).send({ error: `${symbol} zone signals temporarily unavailable.` }); }
  });
}

router.get('/open-liquidity/v2/green-continuation', async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const market = String(req.query.market ?? '').toUpperCase() as PurpleLineMarket;
  if (!purpleLineSetupForMarket(market)) return res.status(400).send({ error: 'Unknown Spot market.' });
  try {
    const { series, tracking } = await dashboardTracking(market);
    const { signals, ...coverage } = greenContinuationMarkers({ green: series.green.context, purple: series.purple.context });
    return res.send({ market, ...coverage, archivedThrough: tracking.archivedThrough, tracking, markers: signals.map(({ time, closedAt, direction, close, edge }) =>
      ({ time, closedAt, direction, close, edge })) });
  } catch {
    return res.status(503).send({ error: `${market} Green direction history temporarily unavailable.` });
  }
});

router.use(createComboRetestRouter(dashboardTracking));

router.get('/open-liquidity/v2/retest-coverage', async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const market = String(req.query.market ?? '').toUpperCase() as PurpleLineMarket;
  if (!purpleLineSetupForMarket(market)) return res.status(400).send({ error: 'Unknown Spot market.' });
  try {
    const { series, tracking } = await dashboardTracking(market, req.query.window === 'archive');
    return res.send({ market, from: series.green.context.from, ...tracking,
      expectedThrough: expectedClosedThrough(), current: tracking.verifiedThrough >= expectedClosedThrough() && !tracking.issue });
  } catch {
    return res.status(503).send({ error: 'Verified replay coverage unavailable.' });
  }
});

router.get(['/open-liquidity/v2/green-retest', '/open-liquidity/v2/btc-green-retest'], async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const legacyBtc = req.path.endsWith('/btc-green-retest');
  const rawMarket = legacyBtc ? 'BTC-USD' : req.query.market;
  if (typeof rawMarket !== 'string' || !purpleLineSetupForMarket(rawMarket.toUpperCase())) {
    return res.status(400).send({ error: 'Retest supports ' + Object.keys(PURPLE_LINE_SETUPS).join(', ') + '.' });
  }
  const market = rawMarket.toUpperCase() as PurpleLineMarket;
  const strategy = legacyBtc ? 'green' : req.query.strategy ?? 'green';
  if (strategy !== 'green' && strategy !== 'purple' && strategy !== 'purple-flex' && strategy !== 'atr' && strategy !== 'atr-purple' && strategy !== 'atr-purple-plus') {
    return res.status(400).send({ error: 'Invalid retest strategy.' });
  }
  const mode = strategy;
  const usesAtr = mode === 'atr' || mode === 'atr-purple';
  const id = req.query.id;
  if (id !== undefined && (typeof id !== 'string' || !/^\d{13}$/.test(id))) return res.status(400).send({ error: 'Invalid trade.' });
  const view = req.query.view;
  if (view !== undefined && (id !== undefined || !(view === 'trade-markers' || view === 'loss-markers' || view === 'markers' && usesAtr))) {
    return res.status(400).send({ error: 'Invalid retest view.' });
  }
  const inputs = parseRetestSizingQuery(req.query);
  const window = req.query.window;
  if (inputs === null || (inputs && legacyBtc) || (window !== undefined && window !== 'archive')) {
    return res.status(400).send({ error: 'Invalid sizing scenario.' });
  }
  let sizing;
  if (inputs) {
    try {
      sizing = retestSizing(market, await loadRetestMarketTerms(market), inputs.budget, inputs.equity);
    } catch {
      return res.status(503).send({ error: `${market} dYdX margin and order step unavailable.` });
    }
  }
  const cacheKey = `${market}|${mode}|${window ?? 'recent'}|${sizing?.cacheKey ?? 'model'}`;
  const caches = sizing ? sizingRetestCaches : greenRetestCaches;
  const cacheLimit = sizing ? 2 : GREEN_RETEST_CACHE_LIMIT;
  const now = Date.now();
  for (const group of [greenRetestCaches, sizingRetestCaches]) {
    for (const [key, cache] of group) {
      if (!cache.pending && Math.max(cache.expires, cache.retryAt) <= now) group.delete(key);
    }
  }
  let cache = caches.get(cacheKey);
  if (!cache) {
    const evictIdle = (group: Map<string, GreenRetestCache>) => {
      const key = [...group].find(([, value]) => !value.pending)?.[0];
      return key !== undefined && group.delete(key);
    };
    if (caches.size >= cacheLimit && !evictIdle(caches) ||
        greenRetestCaches.size + sizingRetestCaches.size >= GREEN_RETEST_CACHE_LIMIT &&
        !evictIdle(sizingRetestCaches) && !evictIdle(greenRetestCaches)) {
      return res.status(503).send({ error: 'Retest is busy. Retry shortly.' });
    }
    caches.set(cacheKey, cache = { expires: 0, retryAt: 0 });
  }
  try {
    if (!cache.data || cache.expires <= now) {
      if (now < cache.retryAt) throw new Error('Replay source cooling down.');
      cache.pending ??= (async () => {
        const source = await dashboardTracking(market, window === 'archive');
        return mode === 'purple-flex' ? buildPurpleFlexRetest(source, sizing?.policy)
          : buildTrackedSingleRetest(source, mode, sizing?.policy);
      })().then(data => {
        cache.expires = Date.now() + 60_000;
        cache.data = data;
        return data;
      }).catch(error => {
        cache.retryAt = Date.now() + 30_000;
        throw error;
      }).finally(() => { cache.pending = undefined; });
      await cache.pending;
    }
    const { result, tracking, tail, awaiting, skippedSignals } = cache.data!;
    const { candles, trades, atrMarkers, spotMarkers, ...coverage } = result;
    const funding = readRetestFunding(market, tail);
    const settled = trades.map(trade => ({ ...trade, costs: estimateRetestCosts(trade, funding) }));
    const losses = new Set(settled.filter(trade => trade.status === 'CLOSED' && trade.costs && trade.costs.netPnlUsd < 0)
      .map(trade => trade.signalAt / 1000));
    if (view === 'trade-markers') return res.send({ market, strategy: mode, from: coverage.from,
      through: coverage.through, incompleteAt: coverage.incompleteAt, symbol: PURPLE_LINE_SETUPS[market].symbol, tracking,
      venue: 'Binance Spot', interval: '1h', markers: [...spotMarkers.map(marker => ({ ...marker, loss: losses.has(marker.time) })),
        ...awaiting.map(({ time, closedAt, direction, close, dailyLevels }) => ({ time, closedAt, direction, close,
          ...((mode === 'purple' || mode === 'atr-purple' || mode === 'purple-flex') && dailyLevels?.length ? { dailyLevels } : {}), loss: false, pending: true }))] });
    if (view === 'markers' || view === 'loss-markers') return res.send({ market, strategy: mode,
      from: coverage.from, through: coverage.through, historyCoverage: coverage.historyCoverage,
      lossTimes: [...losses], ...(view === 'markers' && { markers: atrMarkers ?? [] }) });
    const summary = { ...coverage, historyCoverage: tracking.historyCoverage, tracking,
      pendingSignals: awaiting.map(({ time, closedAt, direction, close }) => ({ time, closedAt, direction, close })),
      skippedSignals, ...(sizing && { sizingScenario: sizing.scenario, riskBudgetUsd: sizing.riskBudgetUsd }),
      tradeCount: trades.length, costModel: { takerFeeRate: DYDX_RETEST_TAKER_RATE,
      fundingThrough: funding?.lastHour,
      partialFundingTrades: settled.filter(trade => trade.costs && trade.costs.missingFundingHours > 0).length } };
    if (!id) return res.send({ trades: settled.map(({ id, direction, signalAt, openedAt, closedAt, status, grossPnl, markToMarket, costs }) =>
      ({ id, direction, signalAt, openedAt, closedAt, status, grossPnl, markToMarket, costs })), ...summary });
    const trade = settled.find(row => row.id === id);
    if (!trade) return res.status(404).send({ error: 'Trade not found in this retest.' });
    const from = trade.signalAt - 12 * 3_600_000;
    const through = trade.closedAt === undefined
      ? summary.tradeInterruptions.find(row => row.tradeId === id)?.at ?? summary.incompleteAt ?? summary.through
      : Math.min(summary.through, trade.closedAt + 9 * 3_600_000);
    return res.send({ trade, candles: candles.filter(row => row.time * 1000 >= from && row.time * 1000 < through), ...summary });
  } catch {
    return res.status(503).send({ error: `${market} ${mode} retest temporarily unavailable.` });
  }
});

router.get('/open-liquidity/v2/btc-trade-replay', async (req, res) => {
  res.setHeader('Cache-Control', 'private, no-store');
  if (!req.header('X-Webhook-Token') || !isMonitorRequestAuthorized(req)) {
    return res.status(401).send({ error: 'Unauthorized' });
  }
  const id = req.query.id;
  const window = req.query.window;
  if ((id !== undefined && (typeof id !== 'string' || !/^[a-f0-9]{24}$/.test(id))) ||
      (window !== undefined && window !== 'entry' && window !== 'latest')) {
    return res.status(400).send({ error: 'Invalid replay selection.' });
  }
  try {
    const client = dexRegistry.getDex('dydxv4') as any;
    const snapshot = await client?.getBtcTradeReplay(id, window);
    if (!snapshot) return res.status(id ? 404 : 503).send({ error: id ? 'Position not found.' : 'dYdX replay unavailable.' });
    res.send(snapshot);
  } catch {
    res.status(503).send({ error: 'dYdX replay temporarily unavailable.' });
  }
});

router.get('/open-liquidity/v2/retest-executions', async (req, res) => {
  res.setHeader('Cache-Control', 'private, no-store');
  if (!req.header('X-Webhook-Token') || !isMonitorRequestAuthorized(req)) {
    return res.status(401).send({ error: 'Unauthorized' });
  }
  const market = String(req.query.market ?? '').toUpperCase() as PurpleLineMarket;
  if (!purpleLineSetupForMarket(market)) return res.status(400).send({ error: 'Unknown Spot market.' });
  try {
    const monitor = openLiquidityV2MonitorForMarket(market);
    const client = dexRegistry.getDex('dydxv4') as any;
    const signals = monitor?.retestExecutionSignals() ?? [];
    const report = await client?.getRetestExecutionPositions(market, signals);
    if (report?.market !== market || !Array.isArray(report.signals)) throw new Error('Missing execution history.');
    return res.send(report);
  } catch {
    return res.status(503).send({ error: 'dYdX execution temporarily unavailable.' });
  }
});

router.get('/decentrader/trade-plan', async (req, res) => {
  try {
    const market = String(req.query.market || 'BTC-USD').replace(/_/g, '-').toUpperCase();
    const client = dexRegistry.getDex('dydxv4') as any;

    if (!client || typeof client.getAccountSnapshot !== 'function') {
      return res.status(503).send({
        ok: false,
        error: 'dYdX v4 account snapshot is unavailable.'
      });
    }

    const account = await client.getAccountSnapshot([market]);
    const monitor = openLiquidityV2MonitorForMarket(market);
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.send(
      monitor
        ? await monitor.getTradePlan(account)
        : await decentraderGapMonitor.getTradePlan(account, market)
    );
  } catch (error) {
    console.error('Decentrader trade plan request failed:', error);
    res.status(500).send({
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

router.get('/decentrader/tp-backtest', async (req, res) => {
  try {
    const lookaheadBars = Number(req.query.lookaheadBars || 48);
    const maxTrades = Number(req.query.maxTrades || 300);

    res.setHeader('Access-Control-Allow-Origin', '*');
    res.send(await decentraderGapMonitor.getTpBacktest({
      lookaheadBars,
      maxTrades
    }));
  } catch (error) {
    console.error('Decentrader TP backtest request failed:', error);
    res.status(500).send({
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

router.post('/decentrader/simulate-edge', async (req, res) => {
  if (!isMonitorRequestAuthorized(req)) {
    return res.status(401).send({ ok: false, error: 'Unauthorized' });
  }

  const requestedEdge = String(
    req.body?.edge ||
    req.body?.direction ||
    req.query?.edge ||
    req.query?.direction ||
    ''
  ).trim().toLowerCase();
  const edge = requestedEdge === 'left' || requestedEdge === 'long'
    ? 'left'
    : requestedEdge === 'right' || requestedEdge === 'short'
      ? 'right'
      : undefined;

  if (!edge) {
    return res.status(400).send({
      ok: false,
      error: 'edge must be left/long or right/short.'
    });
  }

  try {
    res.send(await decentraderGapMonitor.simulateEdge(edge));
  } catch (error) {
    console.error('Decentrader edge simulation failed:', error);
    res.status(500).send({
      ok: false,
      dryRun: true,
      orderPlacementAttempted: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

router.post('/decentrader/live-test-edge', tradingStartupHold.rejectWrites, async (req, res) => {
  if (!isDecentraderLiveTestAuthorized(req)) {
    return res.status(401).send({
      ok: false,
      error: 'Live test is disabled or DECENTRADER_LIVE_TEST_TOKEN is invalid.'
    });
  }

  if (String(req.body?.confirm || '').trim().toUpperCase() !== 'PLACE_AND_FLAT') {
    return res.status(400).send({
      ok: false,
      error: 'confirm must be PLACE_AND_FLAT.'
    });
  }

  const requestedEdge = String(req.body?.edge || '').trim().toLowerCase();
  const edge = requestedEdge === 'left' || requestedEdge === 'long'
    ? 'left'
    : requestedEdge === 'right' || requestedEdge === 'short'
      ? 'right'
      : undefined;

  if (!edge) {
    return res.status(400).send({
      ok: false,
      error: 'edge must be left/long or right/short.'
    });
  }

  const requestedHoldSeconds = Number(req.body?.holdSeconds ?? 20);
  const holdSeconds = Number.isFinite(requestedHoldSeconds)
    ? Math.max(5, Math.min(60, Math.floor(requestedHoldSeconds)))
    : 20;

  try {
    res.send(await decentraderGapMonitor.runLiveEdgeTest(edge, holdSeconds));
  } catch (error) {
    console.error('Decentrader live edge test failed:', error);
    res.status(500).send({
      ok: false,
      liveTest: true,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

router.post('/decentrader/gap-check', tradingStartupHold.rejectWrites, async (req, res) => {
  if (!isMonitorRequestAuthorized(req)) {
    return res.status(401).send({ ok: false, error: 'Unauthorized' });
  }

  try {
    const result = await decentraderGapMonitor.checkOnce();
    res.send(result);
  } catch (error) {
    console.error('Manual Decentrader gap check failed:', error);
    res.status(500).send({
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    });
  }
});

// ================= DEBUG =================

router.get('/debug-sentry', function mainHandler(req, res) {
  throw new Error('My first Sentry error!');
});

export default router;


