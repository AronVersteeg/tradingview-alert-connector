import fs from 'fs';
import path from 'path';
import { isOptionalZoneMarket, managedExit, optionalZones, zoneOptedIn } from './paperMarkets';
import { ManagedPositionCoordinator } from './managedPositionCoordinator';
import { BtcSpotCloseShadow, btcGreenObservation } from './btcSpotCloseShadow';
import { EMAIL_NOTIFICATION_POLICY, informationalEmailsEnabled } from './emailNotificationPolicy';
import { ManualStopCandlePendingError, withManualDydxBodyQuarterPlan } from './dydxSignalBodyStop';
import { btcCompanionEntryBlockReason } from './btcEntryMode';
import { spotZoneCorrectionStartEnabled, spotZoneFilterEnabled } from './btcZoneEntryFilter';
import { SpotZoneSwitch } from './spotZoneSwitch';
import { spotEntryModeExplicit, spotEntryModeStatus, spotManualEntryEnabled } from './spotEntryMode';
import { SpotEntrySignal, EthEntryFuturesDelta,
  freshEthGapDailySignal, isBtcPurpleTrailSignal, withPurpleDydxBodyOpenStop, PURPLE_BODY_STOP_FRACTION } from './ethGapDailyEntry';
import { evaluateGreenLineSignal, evaluateYellowIntrusionSignal, passesCorrectionFlex, readPurpleGapBreakSignal, readGreenLineSignal } from './greenLineEntry';
import { ATR_ENTRY_MULTIPLIER, ATR_ENTRY_PERIOD, atrEntryPasses, atrEntryReading, priorSpotAtr } from './atrEntry';
import { correctionStartSetups, PurpleLineMarket, automaticSpotEntryEnabled, purpleLineSetupForMarket, selectSpotEntrySetups, spotEntrySetups,
  spotSetupLabel, spotSetupUsesAtr, spotSetupUsesPurple } from './purpleLineSetup';
import { rememberRetestEntry, retestSignals, type RetestReceipt } from './retestExecutionEvidence';
import { atrPurpleParentLostBy, atrPurpleParentMatches, dydxPositionIdentity, noteUnverifiedAtrPurpleCandidate,
  priorUnverifiedAtrPurpleCandidate, type AtrPurpleParent } from './atrPurplePlusLive';
import { PurpleLineContinuity } from './purpleLineContinuity';
import { PurpleTriggerEmail, purpleTriggerEmail } from './purpleTriggerEmail';
import { archiveIntrusionEvidence } from './liquidityObservationArchive';
import {
  FractalEntryRequest,
  delayEntryModelEnabled,
  fractalEntryModelEnabled
} from './entryModelSwitches';
import {
  BtcManualEntryRequest,
  btcManualTradeOverrideEnabled,
  btcManualTriggerEmailSubject,
  btcManualTriggerTimestampNl,
  buildManualTakeProfitOrderLevels,
  manualTradeOverrideIsArmed,
  manualTradeOverrideExecutionBlockReason
} from './btcManualTradeOverride';

import { AlertObject } from '../types';

import {
  coinGlassEthWhaleCollector,
  coinGlassInjWhaleCollector,
  coinGlassWldWhaleCollector,
  coinGlassImxWhaleCollector,
  coinGlassCrvWhaleCollector,
  coinGlassArbWhaleCollector,
  coinGlassSolWhaleCollector,
  coinGlassZecWhaleCollector
} from './coinGlassEthWhaleCollector';
import { decentralizedDomCollectorForMarket } from './decentralizedDomCollector';
import {
  IntrusionImpulseQuality,
  IntrusionIqTradeDecision,
  evaluateIntrusionImpulseQuality,
  intrusionIqTradeDecision,
  intrusionIqTradeFilterEnabled
} from './intrusionImpulseQuality';
import { observeBinanceOpenInterestWindow } from './binanceOpenInterestHistory';
import { recordIntrusionTheList } from './intrusionTheList';
import {
  IntrusionForwardHurdle,
  evaluateIntrusionForwardHurdle,
  forwardHurdleBody
} from './intrusionForwardHurdle';
import {
  AlertState,
  DecentraderRow,
  DecentraderTradeExecutor,
  DydxOpenPosition,
  DydxSizingAccountSnapshot,
  Gap,
  GapAlert,
  LiquidityBar,
  TradePlanDirection,
  TradeZone,
  buildDecentraderDynamicSlAlert,
  buildDecentraderDynamicTpAlert,
  buildDecentraderFlatCleanupAlert,
  buildDecentraderOrderAlert,
  buildDecentraderStopBreachFlatAlert,
  buildDirectionalPlan,
  buildFractalStop,
  decentraderRegularIntrusionEmailEnabled,
  dydxTargetFailedAndFlattened,
  dydxHourlyCandlesToFractalRows,
  fetchBinanceFuturesHourlyCandlesForSymbol,
  fetchDydxHourlyCandlesForMarket,
  filteredAlertBody,
  gapFibonacciConfluenceForZone,
  intrusionCandleReview,
  mapDirectionFromAlert,
  nlTime,
  nowNlIso,
  sendEmailBestEffort,
  stabilizeManagedTakeProfits,
  smtpSettingsFromEnv
} from './decentraderGapMonitor';
import {
  CompactReplicaZone,
  OpenLiquidityV2ReplicaCollector,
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
} from './openLiquidityV2Replica';

const MARKET = 'ETH-USD';
const SYMBOL = 'ETHUSDT';
const PRICE_STEP = 5;
const HOUR_MS = 3_600_000;
const TRAILING_CLOSE_DELAY_MS = 2_000;
const TRAILING_CLOSE_RETRY_WINDOW_MS = 5 * 60_000;

type StopCoverageStatus = {
  state: 'VERIFIED' | 'UNVERIFIED' | 'BLOCKED' | 'DISABLED';
  checkedAt: string;
  unverifiedSince?: string;
  nextCheckAt?: string;
  reason?: string;
};

type WhaleSnapshotProvider = {
  snapshot(): any;
};

export type OpenLiquidityV2TradeMonitorConfig = {
  market: string;
  symbol: string;
  asset: 'BTC' | 'ETH' | 'INJ' | 'SOL' | 'ZEC' | 'WLD' | 'IMX' | 'CRV' | 'ARB' | 'LINK' | 'TRX' | 'AVAX' | 'DOGE' | 'PEPE' | 'GOLD' | 'SILVER';
  priceStep: number;
  tradeCapable: boolean;
  informationalOnly?: boolean;
  informationalEmailEnv?: string;
  pollMinutesEnv?: string;
  refreshLatestClosedHour?: boolean;
  enabledEnv: string;
  autoTradeEnv: string;
  inheritDecentraderAutoTrade: boolean;
  stateFileEnv: string;
  stateFileName: string;
  strategyPrefix: string;
  edgeBufferEnv: string;
  coinGlassMinUsdEnv: string;
  coinGlassMaxDistanceEnv: string;
  coinGlassMaxDistanceUsd: number;
  coinGlass?: WhaleSnapshotProvider;
};

const BTC_MONITOR_CONFIG: OpenLiquidityV2TradeMonitorConfig = {
  market: 'BTC-USD',
  symbol: 'BTCUSDT',
  asset: 'BTC',
  priceStep: 100,
  tradeCapable: true,
  informationalOnly: true,
  informationalEmailEnv: 'DECENTRADER_BTC_GAP_INTRUSION_EMAIL_ENABLED',
  pollMinutesEnv: 'OPEN_LIQUIDITY_V2_BTC_INTRUSION_POLL_MINUTES',
  refreshLatestClosedHour: true,
  enabledEnv: 'OPEN_LIQUIDITY_V2_BTC_INTRUSION_MONITOR_ENABLED',
  autoTradeEnv: 'OPEN_LIQUIDITY_V2_BTC_AUTO_TRADE_ENABLED',
  inheritDecentraderAutoTrade: false,
  stateFileEnv: 'OPEN_LIQUIDITY_V2_BTC_INTRUSION_STATE_FILE',
  stateFileName: 'open-liquidity-v2-btc-intrusion-state.json',
  strategyPrefix: 'open_liquidity_v2_btc',
  edgeBufferEnv: 'DECENTRADER_TP1_EDGE_FRONT_RUN_USD',
  coinGlassMinUsdEnv: 'COINGLASS_TP_CONFLUENCE_MIN_USD',
  coinGlassMaxDistanceEnv: 'COINGLASS_TP_CONFLUENCE_MAX_DISTANCE_USD',
  coinGlassMaxDistanceUsd: 200
};

const ETH_MONITOR_CONFIG: OpenLiquidityV2TradeMonitorConfig = {
  market: MARKET,
  symbol: SYMBOL,
  asset: 'ETH',
  priceStep: PRICE_STEP,
  tradeCapable: true,
  refreshLatestClosedHour: true,
  enabledEnv: 'OPEN_LIQUIDITY_V2_ETH_INTRUSION_MONITOR_ENABLED',
  autoTradeEnv: 'OPEN_LIQUIDITY_V2_ETH_AUTO_TRADE_ENABLED',
  inheritDecentraderAutoTrade: true,
  stateFileEnv: 'OPEN_LIQUIDITY_V2_ETH_TRADE_STATE_FILE',
  stateFileName: 'open-liquidity-v2-eth-trade-state.json',
  strategyPrefix: 'open_liquidity_v2_eth',
  edgeBufferEnv: 'DECENTRADER_TP1_EDGE_FRONT_RUN_USD',
  coinGlassMinUsdEnv: 'COINGLASS_WHALE_ETH_LEVEL_MIN_USD',
  coinGlassMaxDistanceEnv: 'COINGLASS_TP_CONFLUENCE_ETH_MAX_DISTANCE_USD',
  coinGlassMaxDistanceUsd: 15,
  coinGlass: coinGlassEthWhaleCollector
};

const INJ_MONITOR_CONFIG: OpenLiquidityV2TradeMonitorConfig = {
  market: 'INJ-USD',
  symbol: 'INJUSDT',
  asset: 'INJ',
  priceStep: 0.01,
  tradeCapable: true,
  refreshLatestClosedHour: true,
  enabledEnv: 'OPEN_LIQUIDITY_V2_INJ_INTRUSION_MONITOR_ENABLED',
  autoTradeEnv: 'OPEN_LIQUIDITY_V2_INJ_AUTO_TRADE_ENABLED',
  inheritDecentraderAutoTrade: false,
  stateFileEnv: 'OPEN_LIQUIDITY_V2_INJ_TRADE_STATE_FILE',
  stateFileName: 'open-liquidity-v2-inj-trade-state.json',
  strategyPrefix: 'open_liquidity_v2_inj',
  edgeBufferEnv: 'OPEN_LIQUIDITY_V2_INJ_TP1_EDGE_FRONT_RUN_USD',
  coinGlassMinUsdEnv: 'COINGLASS_WHALE_INJ_LEVEL_MIN_USD',
  coinGlassMaxDistanceEnv: 'COINGLASS_TP_CONFLUENCE_INJ_MAX_DISTANCE_USD',
  coinGlassMaxDistanceUsd: 0.05,
  coinGlass: coinGlassInjWhaleCollector
};

const WLD_MONITOR_CONFIG: OpenLiquidityV2TradeMonitorConfig = {
  market: 'WLD-USD',
  symbol: 'WLDUSDT',
  asset: 'WLD',
  priceStep: 0.005,
  tradeCapable: true,
  refreshLatestClosedHour: true,
  enabledEnv: 'OPEN_LIQUIDITY_V2_WLD_INTRUSION_MONITOR_ENABLED',
  autoTradeEnv: 'OPEN_LIQUIDITY_V2_WLD_AUTO_TRADE_ENABLED',
  inheritDecentraderAutoTrade: false,
  stateFileEnv: 'OPEN_LIQUIDITY_V2_WLD_TRADE_STATE_FILE',
  stateFileName: 'open-liquidity-v2-wld-trade-state.json',
  strategyPrefix: 'open_liquidity_v2_wld',
  edgeBufferEnv: 'OPEN_LIQUIDITY_V2_WLD_TP1_EDGE_FRONT_RUN_USD',
  coinGlassMinUsdEnv: 'COINGLASS_WHALE_WLD_LEVEL_MIN_USD',
  coinGlassMaxDistanceEnv: 'COINGLASS_TP_CONFLUENCE_WLD_MAX_DISTANCE_USD',
  coinGlassMaxDistanceUsd: 0.025,
  coinGlass: coinGlassWldWhaleCollector
};

const IMX_MONITOR_CONFIG: OpenLiquidityV2TradeMonitorConfig = {
  market: 'IMX-USD',
  symbol: 'IMXUSDT',
  asset: 'IMX',
  priceStep: 0.002,
  tradeCapable: true,
  refreshLatestClosedHour: true,
  enabledEnv: 'OPEN_LIQUIDITY_V2_IMX_INTRUSION_MONITOR_ENABLED',
  autoTradeEnv: 'OPEN_LIQUIDITY_V2_IMX_AUTO_TRADE_ENABLED',
  inheritDecentraderAutoTrade: false,
  stateFileEnv: 'OPEN_LIQUIDITY_V2_IMX_TRADE_STATE_FILE',
  stateFileName: 'open-liquidity-v2-imx-trade-state.json',
  strategyPrefix: 'open_liquidity_v2_imx',
  edgeBufferEnv: 'OPEN_LIQUIDITY_V2_IMX_TP1_EDGE_FRONT_RUN_USD',
  coinGlassMinUsdEnv: 'COINGLASS_WHALE_IMX_LEVEL_MIN_USD',
  coinGlassMaxDistanceEnv: 'COINGLASS_TP_CONFLUENCE_IMX_MAX_DISTANCE_USD',
  coinGlassMaxDistanceUsd: 0.01,
  coinGlass: coinGlassImxWhaleCollector
};
const CRV_MONITOR_CONFIG: OpenLiquidityV2TradeMonitorConfig = {
  market: 'CRV-USD',
  symbol: 'CRVUSDT',
  asset: 'CRV',
  priceStep: 0.001,
  tradeCapable: true,
  refreshLatestClosedHour: true,
  enabledEnv: 'OPEN_LIQUIDITY_V2_CRV_INTRUSION_MONITOR_ENABLED',
  autoTradeEnv: 'OPEN_LIQUIDITY_V2_CRV_AUTO_TRADE_ENABLED',
  inheritDecentraderAutoTrade: false,
  stateFileEnv: 'OPEN_LIQUIDITY_V2_CRV_TRADE_STATE_FILE',
  stateFileName: 'open-liquidity-v2-crv-trade-state.json',
  strategyPrefix: 'open_liquidity_v2_crv',
  edgeBufferEnv: 'OPEN_LIQUIDITY_V2_CRV_TP1_EDGE_FRONT_RUN_USD',
  coinGlassMinUsdEnv: 'COINGLASS_WHALE_CRV_LEVEL_MIN_USD',
  coinGlassMaxDistanceEnv: 'COINGLASS_TP_CONFLUENCE_CRV_MAX_DISTANCE_USD',
  coinGlassMaxDistanceUsd: 0.005,
  coinGlass: coinGlassCrvWhaleCollector
};
const ARB_MONITOR_CONFIG: OpenLiquidityV2TradeMonitorConfig = {
  market: 'ARB-USD',
  symbol: 'ARBUSDT',
  asset: 'ARB',
  priceStep: 0.002,
  tradeCapable: true,
  refreshLatestClosedHour: true,
  enabledEnv: 'OPEN_LIQUIDITY_V2_ARB_INTRUSION_MONITOR_ENABLED',
  autoTradeEnv: 'OPEN_LIQUIDITY_V2_ARB_AUTO_TRADE_ENABLED',
  inheritDecentraderAutoTrade: false,
  stateFileEnv: 'OPEN_LIQUIDITY_V2_ARB_TRADE_STATE_FILE',
  stateFileName: 'open-liquidity-v2-arb-trade-state.json',
  strategyPrefix: 'open_liquidity_v2_arb',
  edgeBufferEnv: 'OPEN_LIQUIDITY_V2_ARB_TP1_EDGE_FRONT_RUN_USD',
  coinGlassMinUsdEnv: 'COINGLASS_WHALE_ARB_LEVEL_MIN_USD',
  coinGlassMaxDistanceEnv: 'COINGLASS_TP_CONFLUENCE_ARB_MAX_DISTANCE_USD',
  coinGlassMaxDistanceUsd: 0.01,
  coinGlass: coinGlassArbWhaleCollector
};

const SOL_MONITOR_CONFIG: OpenLiquidityV2TradeMonitorConfig = {
  market: 'SOL-USD',
  symbol: 'SOLUSDT',
  asset: 'SOL',
  priceStep: 0.1,
  tradeCapable: true,
  refreshLatestClosedHour: true,
  enabledEnv: 'OPEN_LIQUIDITY_V2_SOL_INTRUSION_MONITOR_ENABLED',
  autoTradeEnv: 'OPEN_LIQUIDITY_V2_SOL_AUTO_TRADE_ENABLED',
  inheritDecentraderAutoTrade: false,
  stateFileEnv: 'OPEN_LIQUIDITY_V2_SOL_TRADE_STATE_FILE',
  stateFileName: 'open-liquidity-v2-sol-trade-state.json',
  strategyPrefix: 'open_liquidity_v2_sol',
  edgeBufferEnv: 'OPEN_LIQUIDITY_V2_SOL_TP1_EDGE_FRONT_RUN_USD',
  coinGlassMinUsdEnv: 'COINGLASS_WHALE_SOL_LEVEL_MIN_USD',
  coinGlassMaxDistanceEnv: 'COINGLASS_TP_CONFLUENCE_SOL_MAX_DISTANCE_USD',
  coinGlassMaxDistanceUsd: 1,
  coinGlass: coinGlassSolWhaleCollector
};

const ZEC_MONITOR_CONFIG: OpenLiquidityV2TradeMonitorConfig = {
  market: 'ZEC-USD',
  symbol: 'ZECUSDT',
  asset: 'ZEC',
  priceStep: 1,
  tradeCapable: true,
  refreshLatestClosedHour: true,
  enabledEnv: 'OPEN_LIQUIDITY_V2_ZEC_INTRUSION_MONITOR_ENABLED',
  autoTradeEnv: 'OPEN_LIQUIDITY_V2_ZEC_AUTO_TRADE_ENABLED',
  inheritDecentraderAutoTrade: false,
  stateFileEnv: 'OPEN_LIQUIDITY_V2_ZEC_TRADE_STATE_FILE',
  stateFileName: 'open-liquidity-v2-zec-trade-state.json',
  strategyPrefix: 'open_liquidity_v2_zec',
  edgeBufferEnv: 'OPEN_LIQUIDITY_V2_ZEC_TP1_EDGE_FRONT_RUN_USD',
  coinGlassMinUsdEnv: 'COINGLASS_WHALE_ZEC_LEVEL_MIN_USD',
  coinGlassMaxDistanceEnv: 'COINGLASS_TP_CONFLUENCE_ZEC_MAX_DISTANCE_USD',
  coinGlassMaxDistanceUsd: 5,
  coinGlass: coinGlassZecWhaleCollector
};

const GOLD_MONITOR_CONFIG: OpenLiquidityV2TradeMonitorConfig = {
  market: 'PAXG-USD',
  symbol: 'XAUUSDT',
  asset: 'GOLD',
  priceStep: 1,
  tradeCapable: true,
  refreshLatestClosedHour: true,
  enabledEnv: 'OPEN_LIQUIDITY_V2_GOLD_INTRUSION_MONITOR_ENABLED',
  autoTradeEnv: 'OPEN_LIQUIDITY_V2_GOLD_AUTO_TRADE_ENABLED',
  inheritDecentraderAutoTrade: false,
  stateFileEnv: 'OPEN_LIQUIDITY_V2_GOLD_TRADE_STATE_FILE',
  stateFileName: 'open-liquidity-v2-gold-intrusion-state.json',
  strategyPrefix: 'open_liquidity_v2_gold',
  edgeBufferEnv: 'DECENTRADER_TP1_EDGE_FRONT_RUN_USD',
  coinGlassMinUsdEnv: 'COINGLASS_WHALE_GOLD_LEVEL_MIN_USD',
  coinGlassMaxDistanceEnv: 'COINGLASS_TP_CONFLUENCE_GOLD_MAX_DISTANCE_USD',
  coinGlassMaxDistanceUsd: 25
};

const SILVER_MONITOR_CONFIG: OpenLiquidityV2TradeMonitorConfig = {
  market: 'XAG-USD',
  symbol: 'XAGUSDT',
  asset: 'SILVER',
  priceStep: 0.1,
  tradeCapable: true,
  refreshLatestClosedHour: true,
  enabledEnv: 'OPEN_LIQUIDITY_V2_SILVER_INTRUSION_MONITOR_ENABLED',
  autoTradeEnv: 'OPEN_LIQUIDITY_V2_SILVER_AUTO_TRADE_ENABLED',
  // Silver joins the live portfolio when the shared Decentrader switch is on,
  // while retaining a dedicated per-market kill switch.
  inheritDecentraderAutoTrade: true,
  stateFileEnv: 'OPEN_LIQUIDITY_V2_SILVER_TRADE_STATE_FILE',
  stateFileName: 'open-liquidity-v2-silver-intrusion-state.json',
  strategyPrefix: 'open_liquidity_v2_silver',
  edgeBufferEnv: 'OPEN_LIQUIDITY_V2_SILVER_TP1_EDGE_FRONT_RUN_USD',
  coinGlassMinUsdEnv: 'COINGLASS_WHALE_SILVER_LEVEL_MIN_USD',
  coinGlassMaxDistanceEnv: 'COINGLASS_TP_CONFLUENCE_SILVER_MAX_DISTANCE_USD',
  coinGlassMaxDistanceUsd: 0.5
};

type PendingEthAlert = {
  alert: GapAlert;
  firstObservedAt: string;
  normalSmtpSentAt?: string;
};

type EthDelayRecord = {
  signature: string;
  emailType: 'normal' | 'filtered';
  sideCounts: string;
  intrusionTimestamp: string;
  smtpSentAt: string;
  delayMinutes: number;
  completedCandles1h: number;
  candleClosedAt?: string;
  firstObservedAt?: string;
  afterCloseDelayMinutes?: number;
  detectionDelayMinutes?: number;
  processingDelayMinutes?: number;
};

type EthBenchmarkRecord = {
  signature: string;
  timestamp: string;
  timestampNl: string;
  sideCounts: string;
  direction: TradePlanDirection | 'mixed';
  alertPrice?: number;
  gap?: { left: number; right: number; width: number };
  gapRevisions?: Array<{ observedAt: string; gap: { left: number; right: number; width: number } }>;
  filtered: boolean;
  candleReview?: any;
  impulseQuality?: IntrusionImpulseQuality;
  impulseTradeGate?: IntrusionIqTradeDecision;
  forwardHurdle?: IntrusionForwardHurdle;
  coinGlass: any;
  tradeOutcome?: string;
  observedAt: string;
};

type BtcPurpleTrailState = {
  entryClosedAt: number;
  fractalAfter?: number;
  lastScannedClosedAt?: number;
  lastGreenClosedAt?: number;
  evaluatedGreenClosedAt?: number;
  pending?: { greenClosedAt: number; stop: ReturnType<typeof buildFractalStop> };
};

type IntrusionTrailState = {
  entryClosedAt: number;
  lastScannedClosedAt?: number;
  lastIntrusionClosedAt?: number;
  evaluatedIntrusionClosedAt?: number;
  pending?: { intrusionClosedAt: number; stop: ReturnType<typeof buildFractalStop> };
};

type EthMonitorState = AlertState & {
  managedPosition?: NonNullable<AlertState['managedPosition']> & { btcPurpleTrail?: BtcPurpleTrailState; intrusionTrail?: IntrusionTrailState };
  gapDailyEntry?: {
    activatedAt?: string;
    handledCandle?: number;
    atrPurpleParent?: AtrPurpleParent;
    receipts?: RetestReceipt[];
    futuresDelta?: EthEntryFuturesDelta;
    decision?: any;
    decisionHistory?: any[];
    triggerEmails?: PurpleTriggerEmail[];
    intent?: { signature: string; attemptedAt: string; signal: SpotEntrySignal; plan: any;
      futuresDelta?: EthEntryFuturesDelta; orderAlert: AlertObject; phase?: 'PREPARING' | 'BROADCASTING'; broadcastStartedAt?: string;
      error?: string; outcome: 'SUBMITTING' | 'UNKNOWN' | 'CONFIRMED' | 'FLATTENED' | 'NO_POSITION' | 'NOT_SUBMITTED' };
  };
  pendingAlerts?: Record<string, PendingEthAlert>;
  normalSentSignatures?: string[];
  filteredSentSignatures?: string[];
  delayRecords?: EthDelayRecord[];
  benchmarkRecords?: EthBenchmarkRecord[];
  historyBackfilledAt?: string;
};

function boolEnv(name: string, fallback: boolean): boolean {
  const raw = process.env[name];
  if (raw === undefined || String(raw).trim() === '') return fallback;
  return ['1', 'true', 'yes', 'on'].includes(String(raw).trim().toLowerCase());
}

function numberEnv(name: string, fallback: number): number {
  const parsed = Number(process.env[name]);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function positiveIntegerEnv(name: string, fallback: number, min: number, max: number): number {
  const parsed = Number(process.env[name]);
  return Number.isFinite(parsed) && parsed > 0
    ? Math.max(min, Math.min(max, Math.floor(parsed)))
    : fallback;
}

function contiguousDydxTail(rows: DecentraderRow[], frame: number): DecentraderRow[] {
  let start = frame;
  while (start > 0 && Date.parse(rows[start].timestamp) - Date.parse(rows[start - 1].timestamp) === HOUR_MS) start--;
  return rows.slice(start, frame + 1);
}

function fractionEnv(name: string, fallback: number): number {
  const value = numberEnv(name, fallback);
  return value > 1 ? value / 100 : value;
}

function finite(value: unknown): number {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : 0;
}

function roundedToStep(value: number, step: number): number {
  const inverse = 1 / step;
  if (Number.isInteger(inverse)) return Math.round(value * inverse) / inverse;
  return Number((Math.round(value / step) * step).toFixed(8));
}

function normalizedMarket(value: unknown): string {
  return String(value || '').replace(/_/g, '-').toUpperCase();
}

function existingPosition(account: DydxSizingAccountSnapshot, market = MARKET): DydxOpenPosition | undefined {
  return account.openPositions?.find((position) =>
    normalizedMarket(position.market) === market && Math.abs(finite(position.size)) > 0
  );
}

function directionForPosition(position: DydxOpenPosition | undefined): TradePlanDirection | undefined {
  if (finite(position?.size) > 0) return 'long';
  if (finite(position?.size) < 0) return 'short';
  return undefined;
}

export function capTakeProfitsForStatefulOrderCapacity(
  takeProfits: any[],
  capacity: {
    limit: number;
    openOrders: number;
    marketOpenOrders: number;
    marketTakeProfitLimit?: number;
    marketReservedStopSlots?: number;
  }
): { takeProfits: any[]; requested: number; allowed: number; reservedStopSlots: number } {
  const requested = Array.isArray(takeProfits) ? takeProfits.length : 0;
  const otherMarketOrders = Math.max(0, capacity.openOrders - capacity.marketOpenOrders);
  const reservedStopSlots = Number.isFinite(capacity.marketReservedStopSlots)
    ? Math.max(0, Number(capacity.marketReservedStopSlots))
    : 1;
  const allowed = Number.isFinite(capacity.marketTakeProfitLimit)
    ? Math.max(0, Math.floor(Number(capacity.marketTakeProfitLimit)))
    : Math.max(0, capacity.limit - otherMarketOrders - reservedStopSlots);

  return {
    takeProfits: (takeProfits || []).slice(0, allowed),
    requested,
    allowed,
    reservedStopSlots
  };
}

function priceKey(price: number): string {
  if (price > 0 && price < .0001) return price.toFixed(11).replace(/0+$/, '');
  return price.toFixed(8).replace(/0+$/, '').replace(/\.$/, '');
}

export function sideCounts(alert: GapAlert): string {
  const parts: string[] = [];
  if (alert.left.length) parts.push(`${alert.left.length} left edge`);
  if (alert.right.length) parts.push(`${alert.right.length} right edge`);
  return parts.join(' + ') || `${alert.entrants.length} inside gap`;
}

export function signatureForAlert(alert: GapAlert, market = MARKET): string {
  return `${market}|${alert.timestamp}|${alert.entrants
    .map((bar) => `${bar.key}:${bar.count}`)
    .sort()
    .join('|')}`;
}

function timestampMs(timestamp: string): number {
  return Date.parse(`${String(timestamp).replace(' ', 'T')}Z`);
}

function replicaRows(payload: any): DecentraderRow[] {
  return (payload?.frames || []).map((frame: any) => ({
    timestamp: frame.t,
    ohlc4: finite(frame.price),
    openRef: finite(frame.open) || finite(frame.price),
    closeRef: finite(frame.close) || finite(frame.price),
    highRef: finite(frame.high) || finite(frame.price),
    lowRef: finite(frame.low) || finite(frame.price)
  }));
}

function replicaBar(zone: CompactReplicaZone): LiquidityBar {
  return {
    key: `${zone[0]}|${zone[1]}|${priceKey(zone[2])}`,
    side: zone[0],
    leverage: zone[1],
    price: zone[2],
    count: zone[3]
  };
}

function normalizedGap(raw: any, referencePrice: number): Gap | undefined {
  const left = finite(raw?.left);
  const right = finite(raw?.right);
  if (!(left > 0 && right > left)) return undefined;
  const leftEdge: LiquidityBar = {
    key: `L|${finite(raw?.leftEdge?.leverage) || 10}|${priceKey(left)}`,
    side: 'L',
    leverage: finite(raw?.leftEdge?.leverage) || 10,
    price: left,
    count: finite(raw?.leftEdge?.positionCount ?? raw?.leftEdge?.relativeCount) || 1
  };
  const rightEdge: LiquidityBar = {
    key: `S|${finite(raw?.rightEdge?.leverage) || 10}|${priceKey(right)}`,
    side: 'S',
    leverage: finite(raw?.rightEdge?.leverage) || 10,
    price: right,
    count: finite(raw?.rightEdge?.positionCount ?? raw?.rightEdge?.relativeCount) || 1
  };
  return {
    left,
    right,
    width: right - left,
    price: referencePrice,
    leftEdge,
    rightEdge,
    leftToPrice: referencePrice - left,
    rightToPrice: right - referencePrice
  };
}

export function reconstructReplicaIntrusions(payload: any, afterTimestamp?: string): {
  alerts: GapAlert[];
  latestBars: LiquidityBar[];
} {
  const frames = Array.isArray(payload?.frames) ? payload.frames : [];
  const deltas: CompactReplicaZone[][] = Array.isArray(payload?.zoneDeltas) ? payload.zoneDeltas : [];
  const active = new Map<string, CompactReplicaZone>();
  for (const zone of (payload?.zoneSeed || []) as CompactReplicaZone[]) {
    active.set(`${zone[0]}|${zone[1]}|${priceKey(zone[2])}`, zone);
  }
  const afterIndex = afterTimestamp
    ? frames.findIndex((frame: any) => String(frame.t) === afterTimestamp)
    : frames.length - 1;
  const detectionStart = afterIndex >= 0 ? afterIndex + 1 : Math.max(1, frames.length - 1);
  const alerts: GapAlert[] = [];

  for (let frameIndex = 0; frameIndex < frames.length; frameIndex += 1) {
    const evaluating = frameIndex >= detectionStart && frameIndex > 0;
    const previousCounts = evaluating
      ? new Map([...active.entries()].map(([key, zone]) => [key, zone[3]]))
      : undefined;
    for (const zone of deltas[frameIndex] || []) {
      const key = `${zone[0]}|${zone[1]}|${priceKey(zone[2])}`;
      if (zone[3] > 0) active.set(key, zone);
      else active.delete(key);
    }
    if (!evaluating) continue;
    const frame = frames[frameIndex];
    const previousFrame = frames[frameIndex - 1];
    const previousGap = normalizedGap(payload?.gaps?.[frameIndex - 1], finite(previousFrame?.price));
    if (!previousGap) continue;
    const currentPrice = finite(frame?.price);
    const entrants = [...active.entries()]
      .filter(([key, zone]) => zone[3] > (previousCounts!.get(key) || 0))
      .map(([, zone]) => replicaBar(zone))
      .filter((bar) => bar.price > previousGap.left && bar.price < previousGap.right)
      .map((bar) => ({
        ...bar,
        newCount: bar.count - (previousCounts!.get(bar.key) || 0),
        gapSide: bar.price - previousGap.left <= previousGap.right - bar.price ? 'left' : 'right',
        sideOfPrice: bar.price < currentPrice ? 'left' : bar.price > currentPrice ? 'right' : 'price'
      } as LiquidityBar));
    if (!entrants.length) continue;
    alerts.push({
      frameIndex,
      timestamp: String(frame.t || ''),
      timestampNl: nlTime(frame.t),
      price: currentPrice,
      previousGap,
      entrants,
      left: entrants.filter((bar) => bar.gapSide === 'left'),
      right: entrants.filter((bar) => bar.gapSide === 'right')
    });
  }
  return { alerts, latestBars: [...active.values()].map(replicaBar) };
}

function clusterStep(bars: LiquidityBar[], price: number, minimumStep = PRICE_STEP): number {
  const prices = [price, ...bars.map((bar) => bar.price)];
  const span = Math.max(...prices) - Math.min(...prices);
  if (price < 100) return Math.max(minimumStep, span > 20 ? 0.1 : span > 5 ? 0.05 : minimumStep);
  if (span > 6_000) return 100;
  if (span > 3_000) return 50;
  if (span > 1_200) return 25;
  if (span > 600) return 10;
  return minimumStep;
}

function coinGlassConfluence(
  direction: TradePlanDirection,
  price: number,
  gap: Gap | undefined,
  options: {
    coinGlass?: WhaleSnapshotProvider;
    minUsdEnv?: string;
    maxDistanceEnv?: string;
    maxDistanceUsd?: number;
  } = {}
): any {
  if (!boolEnv('COINGLASS_TP_CONFLUENCE_ENABLED', true)) return undefined;
  const snapshot = options.coinGlass?.snapshot();
  if (!snapshot) return undefined;
  const minUsd = numberEnv(
    options.minUsdEnv || 'COINGLASS_TP_CONFLUENCE_MIN_USD',
    snapshot.minUsd || 10_000_000
  );
  const maxDistance = numberEnv(options.maxDistanceEnv || 'COINGLASS_TP_CONFLUENCE_ETH_MAX_DISTANCE_USD', options.maxDistanceUsd ?? 15);
  const longDurationHours = numberEnv('COINGLASS_TP_CONFLUENCE_LONG_DURATION_HOURS', 14 * 24);
  const expectedSide = direction === 'long' ? 'sell' : 'buy';
  let best: any;
  for (const level of snapshot.levels || []) {
    if (level.side !== expectedSide || finite(level.volumeUsd) < minUsd) continue;
    if (gap && level.price > gap.left && level.price < gap.right) continue;
    const distance = Math.abs(finite(level.price) - price);
    if (distance > maxDistance) continue;
    const startedAt = finite(level.startedAt);
    const startMs = startedAt > 0 ? (startedAt < 1e12 ? startedAt * 1000 : startedAt) : Date.now();
    const durationHours = Math.max(0, (Date.now() - startMs) / HOUR_MS);
    const volumeMultiplier = Math.min(0.3, Math.max(0, finite(level.volumeUsd) - minUsd) / 50_000_000);
    const durationMultiplier = durationHours >= longDurationHours ? 0.15 : 0;
    const candidate = {
      price: level.price,
      distance,
      volumeUsd: level.volumeUsd,
      durationHours,
      durationDays: durationHours / 24,
      side: level.side,
      multiplier: 1 + volumeMultiplier + durationMultiplier,
      longDuration: durationHours >= longDurationHours
    };
    if (!best || candidate.multiplier > best.multiplier || candidate.volumeUsd > best.volumeUsd) best = candidate;
  }
  return best;
}

export function buildReplicaTradeZones(
  bars: LiquidityBar[],
  price: number,
  gap: Gap | undefined,
  options: {
    priceStep?: number;
    edgeBufferEnv?: string;
    coinGlass?: WhaleSnapshotProvider;
    coinGlassMinUsdEnv?: string;
    coinGlassMaxDistanceEnv?: string;
    coinGlassMaxDistanceUsd?: number;
  } = {}
): { longTp: TradeZone[]; shortTp: TradeZone[] } {
  const priceStep = options.priceStep || PRICE_STEP;
  const step = clusterStep(bars, price, priceStep);
  const leverageWeight = new Map([[3, 1], [5, 1.35], [10, 1.7]]);
  const clusters = new Map<string, any>();
  for (const direction of ['long', 'short'] as TradePlanDirection[]) {
    for (const bar of bars) {
      const correct = direction === 'long'
        ? bar.side === 'S' && bar.price > price
        : bar.side === 'L' && bar.price < price;
      if (!correct) continue;
      const bucket = roundedToStep(bar.price, step);
      const key = `${direction}|${bucket}`;
      const cluster = clusters.get(key) || {
        direction, priceSum: 0, weightSum: 0, weighted: 0, count: 0, leverages: new Set<number>()
      };
      const weight = leverageWeight.get(bar.leverage) || 1;
      cluster.priceSum += bar.price * weight;
      cluster.weightSum += weight;
      cluster.weighted += bar.count * weight;
      cluster.count += bar.count;
      cluster.leverages.add(bar.leverage);
      clusters.set(key, cluster);
    }
  }
  const candidates = [...clusters.values()].map((cluster) => {
    const zonePrice = roundedToStep(cluster.priceSum / cluster.weightSum, priceStep);
    const distance = Math.abs(zonePrice - price);
    const distanceFactor = Math.max(0.35, 1 - Math.min(distance / Math.max(1, price * 0.22), 1) * 0.65);
    const overlapFactor = 1 + Math.max(0, cluster.leverages.size - 1) * 0.22;
    const score = Math.max(1, Math.round(cluster.weighted * overlapFactor * distanceFactor));
    return {
      direction: cluster.direction,
      rank: 0,
      price: zonePrice,
      count: cluster.count,
      score,
      distance,
      leverages: [...cluster.leverages].sort((a, b) => a - b),
      fresh: 0
    } as TradeZone;
  });
  const maxLevels = positiveIntegerEnv('DECENTRADER_TP_MAX_LEVELS', 6, 1, 6);
  const minimumSpacing = Math.max(step * 2, price * fractionEnv('DECENTRADER_TP_MIN_SPACING_PCT', 0.025));

  function edgeTp(direction: TradePlanDirection): TradeZone | undefined {
    if (!gap) return undefined;
    const edge = direction === 'long' ? gap.rightEdge : gap.leftEdge;
    const edgePrice = direction === 'long' ? gap.right : gap.left;
    const configuredBuffer = Number(process.env[options.edgeBufferEnv || 'DECENTRADER_TP1_EDGE_FRONT_RUN_USD']);
    const buffer = Number.isFinite(configuredBuffer) && configuredBuffer >= 0
      ? configuredBuffer
      : Math.max(priceStep, price * fractionEnv('DECENTRADER_TP1_EDGE_FRONT_RUN_PCT', 0.0005));
    const tpPrice = direction === 'long'
      ? roundedToStep(Math.floor((edgePrice - buffer) / priceStep) * priceStep, priceStep)
      : roundedToStep(Math.ceil((edgePrice + buffer) / priceStep) * priceStep, priceStep);
    if (direction === 'long' ? tpPrice <= price : tpPrice >= price) return undefined;
    return {
      direction,
      rank: 1,
      price: tpPrice,
      count: edge.count,
      score: Math.max(1, edge.count),
      selectionScore: Math.max(1, edge.count),
      peak: false,
      edge: true,
      edgePrice,
      frontRunBuffer: buffer,
      continuation: false,
      distance: Math.abs(tpPrice - price),
      leverages: [edge.leverage],
      fresh: 0
    };
  }

  function ranked(direction: TradePlanDirection): TradeZone[] {
    const ordered = candidates
      .filter((zone) => zone.direction === direction)
      .sort((a, b) => direction === 'long' ? a.price - b.price : b.price - a.price);
    const eligible = ordered.map((zone, index) => {
      const previous = ordered[index - 1];
      const next = ordered[index + 1];
      const peak = (!previous || zone.score >= previous.score) && (!next || zone.score >= next.score);
      const cgConfluence = coinGlassConfluence(direction, zone.price, gap, {
        coinGlass: options.coinGlass,
        minUsdEnv: options.coinGlassMinUsdEnv,
        maxDistanceEnv: options.coinGlassMaxDistanceEnv,
        maxDistanceUsd: options.coinGlassMaxDistanceUsd
      });
      const fibConfluence = gapFibonacciConfluenceForZone(direction, zone.price, gap, step);
      const overlapBoost = 1 + Math.max(0, zone.leverages.length - 1) * 0.08;
      const peakBoost = peak ? 1.18 : 1;
      const fibBoost = fibConfluence ? 1 + 0.12 * fibConfluence.proximity : 1;
      return {
        ...zone,
        peak,
        cgConfluence,
        fibConfluence,
        selectionScore: Math.round(zone.score * overlapBoost * peakBoost * fibBoost * (cgConfluence?.multiplier || 1))
      } as TradeZone;
    });
    const edge = edgeTp(direction);
    const selected: TradeZone[] = [];
    for (const zone of eligible.sort((a, b) =>
      finite(b.selectionScore) - finite(a.selectionScore) || a.distance - b.distance
    )) {
      if (edge && boolEnv('DECENTRADER_TP_BEYOND_EDGE_ONLY', true)) {
        if (direction === 'long' ? zone.price <= finite(edge.edgePrice) : zone.price >= finite(edge.edgePrice)) continue;
      }
      if (edge && Math.abs(zone.price - edge.price) < minimumSpacing) continue;
      if (selected.some((other) => Math.abs(other.price - zone.price) < minimumSpacing)) continue;
      selected.push({ ...zone, continuation: Boolean(edge) });
      if (selected.length >= maxLevels - (edge ? 1 : 0)) break;
    }
    const result = [...(edge ? [edge] : []), ...selected]
      .sort((a, b) => direction === 'long' ? a.price - b.price : b.price - a.price)
      .slice(0, maxLevels);
    return result.map((zone, index) => ({ ...zone, rank: index + 1 }));
  }
  return { longTp: ranked('long'), shortTp: ranked('short') };
}

function coinGlassBenchmark(alert: GapAlert, provider?: WhaleSnapshotProvider): any {
  const snapshot = provider?.snapshot();
  if (!snapshot) return { source: null, levelsInsideGap: 0, buyUsd: 0, sellUsd: 0, bias: 'UNAVAILABLE' };
  const inside = (snapshot.levels || []).filter((level) =>
    finite(level.volumeUsd) >= snapshot.minUsd &&
    finite(level.price) > alert.previousGap.left &&
    finite(level.price) < alert.previousGap.right
  );
  const buyUsd = inside.filter((level) => level.side === 'buy').reduce((sum, level) => sum + finite(level.volumeUsd), 0);
  const sellUsd = inside.filter((level) => level.side === 'sell').reduce((sum, level) => sum + finite(level.volumeUsd), 0);
  return {
    source: snapshot.symbol,
    minUsd: snapshot.minUsd,
    levelsInsideGap: inside.length,
    buyUsd,
    sellUsd,
    bias: buyUsd > sellUsd * 1.08 ? 'BUY_SUPPORT' : sellUsd > buyUsd * 1.08 ? 'SELL_FRICTION' : 'BALANCED',
    fetchedAt: snapshot.fetchedAt || null
  };
}

function rawAlertBody(alert: GapAlert, asset = 'ETH', symbol = 'ETHUSDT'): string {
  const bars = alert.entrants.map((bar) =>
    `- ${bar.side === 'L' ? 'Long' : 'Short'} ${bar.leverage}x $${bar.price.toLocaleString('en-US')} (${bar.gapSide} edge)`
  );
  return [
    `Public Perp V2 ${symbol} liquidity gap alert`,
    '',
    `Time: ${alert.timestampNl} (${alert.timestamp} UTC)`,
    `Price: $${alert.price.toLocaleString('en-US')}`,
    `Previous clean gap: $${alert.previousGap.left.toLocaleString('en-US')} -> $${alert.previousGap.right.toLocaleString('en-US')}`,
    `Gap width: $${alert.previousGap.width.toLocaleString('en-US')}`,
    '',
    `New or expanded histos inside previous gap: ${sideCounts(alert)}`,
    ...bars,
    '',
    `Source: Public Perp V2 ${asset} replica (Binance ${asset === 'GOLD' || asset === 'SILVER' ? 'Futures' : 'Spot'} causal liquidation cohorts).`
  ].join('\n');
}

function trimList(values: string[] | undefined, max = 500): string[] {
  return [...new Set(values || [])].slice(-max);
}

function intrusionHistoryMaxRecords(): number {
  return positiveIntegerEnv('OPEN_LIQUIDITY_V2_INTRUSION_HISTORY_MAX_RECORDS', 10_000, 500, 50_000);
}

function intrusionHistoryPayloadMaxRecords(): number {
  return positiveIntegerEnv('OPEN_LIQUIDITY_V2_INTRUSION_HISTORY_PAYLOAD_MAX_RECORDS', 1_000, 100, 5_000);
}

function stateFile(config: OpenLiquidityV2TradeMonitorConfig = ETH_MONITOR_CONFIG): string {
  const explicit = String(process.env[config.stateFileEnv] || '').trim();
  if (explicit) return explicit;
  const btcState = String(process.env.DECENTRADER_GAP_ALERT_STATE_FILE || '').trim();
  if (btcState) return path.join(path.dirname(btcState), config.stateFileName);
  const renderDisk = path.join(path.parse(process.cwd()).root, 'app', 'data');
  const base = fs.existsSync(renderDisk) ? renderDisk : path.join(process.cwd(), 'data');
  return path.join(base, config.stateFileName);
}

function readState(config: OpenLiquidityV2TradeMonitorConfig = ETH_MONITOR_CONFIG): EthMonitorState {
  try {
    const state = JSON.parse(fs.readFileSync(stateFile(config), 'utf8'));
    if (!state || typeof state !== 'object' || Array.isArray(state)) throw new Error('Invalid trade state.');
    return state;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return {};
    throw new Error(`${config.asset} trade state cannot be read safely; refusing to assume there was no prior order.`);
  }
}

function writeState(state: EthMonitorState, config: OpenLiquidityV2TradeMonitorConfig = ETH_MONITOR_CONFIG): void {
  const entry = state.gapDailyEntry, decision = entry?.decision;
  if (entry && decision) {
    const signal = decision.signal;
    const record = { outcome: decision.outcome, at: decision.at, reason: decision.reason,
      candleStartedAt: signal ? new Date(signal.time * 1000).toISOString() : undefined,
      candleClosedAt: signal ? new Date(signal.closedAt * 1000).toISOString() : decision.candleClosedAt,
      direction: signal?.direction, setup: signal?.setup ?? decision.setup,
      executionOutcome: entry.intent?.outcome, executionPhase: entry.intent?.phase,
      protectionOutcome: decision.protection?.outcome };
    const records = entry.decisionHistory ||= [];
    if (JSON.stringify(records.at(-1)?.decision) !== JSON.stringify(record)) {
      records.push({ recordedAt: new Date().toISOString(), decision: record });
      entry.decisionHistory = records.slice(-200);
    }
  }
  const file = stateFile(config);
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const temporary = `${file}.${process.pid}.tmp`;
  const fd = fs.openSync(temporary, 'w');
  try { fs.writeFileSync(fd, JSON.stringify(state)); fs.fsyncSync(fd); }
  finally { fs.closeSync(fd); }
  fs.renameSync(temporary, file);
}

export class OpenLiquidityV2EthTradeMonitor {
  private interval: NodeJS.Timeout | undefined;
  private closedHourTimer: NodeJS.Timeout | undefined;
  private closedHourChecksActive = false;
  private managementInterval: NodeJS.Timeout | undefined;
  private managementClosedHourTimer: NodeJS.Timeout | undefined;
  private managementClosedHourActive = false;
  private nextManagementCloseCheckAt: string | undefined;
  private managementPromise: Promise<any> | undefined;
  private gapDailyRecoveryTimer: NodeJS.Timeout | undefined;
  private gapDailyRecoveryActive = true;
  private stopCoverageTimer?: NodeJS.Timeout;
  private stopCoverage?: StopCoverageStatus;
  private stopCoverageSignature?: string;
  private takeProfitPromise: Promise<void> | undefined;
  private managementStatus: any = { running: false };
  private readonly coordinator = new ManagedPositionCoordinator<EthMonitorState>(
    () => readState(this.config),
    (state) => writeState(state, this.config)
  );
  private initialTimer: NodeJS.Timeout | undefined;
  private running = false;
  private executor: DecentraderTradeExecutor | undefined;
  private lastResult: any;
  private lastStartedAt: string | undefined;
  private lastFinishedAt: string | undefined;
  private archiveSeeded = false;
  private readonly processStartedAt = Date.now();
  private entryContinuity?: PurpleLineContinuity;
  private zoneSwitch?: SpotZoneSwitch;
  private purpleEmailPromise?: Promise<void>;
  private btcSpotCloseShadow?: BtcSpotCloseShadow;

  constructor(
    private readonly collector: OpenLiquidityV2ReplicaCollector,
    private readonly config: OpenLiquidityV2TradeMonitorConfig = ETH_MONITOR_CONFIG
  ) {}

  configureTradeExecutor(executor: DecentraderTradeExecutor): void {
    this.executor = executor;
  }

  startBtcSpotCloseShadow(): void {
    if (this.config.market !== 'BTC-USD' || !this.enabled() ||
        !boolEnv('OPEN_LIQUIDITY_V2_BTC_SPOT_CLOSE_SHADOW_ENABLED', true)) return;
    this.btcSpotCloseShadow ??= new BtcSpotCloseShadow((candle, now) => {
      const preview = this.collector.previewBtcSpotClose(candle, now);
      if (!preview) return undefined;
      const { payload, candles } = preview;
      const intrusions = this.latestSpotIntrusions(payload, candle.closeTimeMs + 1);
      const signal = intrusions.length ? evaluateGreenLineSignal('BTC-USD', payload, intrusions, {
        symbol: 'BTCUSDT', venue: 'Binance Spot', interval: '1h', fetchedAt: new Date(now).toISOString(), hasMore: false,
        candles: candles.map(row => ({ ...row, time: row.timestampMs / 1000, closeTime: row.closeTimeMs,
          volume: 0, quoteVolume: 0, closed: true }))
      }, now) : undefined;
      return btcGreenObservation(payload, intrusions, signal);
    });
    this.btcSpotCloseShadow.start();
  }

  private observeBtcRestGreen(close: number, payload: any, intrusions: ReturnType<OpenLiquidityV2EthTradeMonitor['latestSpotIntrusions']>,
    signal?: Awaited<ReturnType<typeof readGreenLineSignal>>): void {
    if (!this.btcSpotCloseShadow) return;
    try {
      this.btcSpotCloseShadow.observeRest(close, btcGreenObservation(payload, intrusions, signal));
    } catch (error) {
      console.warn('BTC Spot shadow comparison failed; live REST decision unchanged:', String(error));
    }
  }

  private enabled(): boolean {
    if (isOptionalZoneMarket(this.config.market)) return zoneOptedIn(this.config.market);
    return boolEnv(this.config.enabledEnv, true);
  }

  private gapDailyEnabled(): boolean {
    return this.config.tradeCapable && automaticSpotEntryEnabled(this.config.market);
  }

  private autoTradeEnabled(): boolean {
    if (!this.config.tradeCapable) return false;
    if (isOptionalZoneMarket(this.config.market)) return zoneOptedIn(this.config.market);
    if (this.config.market === 'BTC-USD') return this.gapDailyEnabled() && boolEnv('DECENTRADER_AUTO_TRADE_ENABLED', false);
    if (spotEntryModeExplicit(this.config.market) && spotEntryModeStatus(this.config.market)?.mode === 'off') return false;
    return boolEnv(
      this.config.autoTradeEnv,
      this.config.inheritDecentraderAutoTrade
        ? boolEnv('DECENTRADER_AUTO_TRADE_ENABLED', false)
        : false
    );
  }

  private pollMinutes(): number {
    if (this.config.pollMinutesEnv) {
      return positiveIntegerEnv(this.config.pollMinutesEnv, 1, 1, 60);
    }
    return positiveIntegerEnv('DECENTRADER_GAP_POLL_MINUTES', 10, 1, 1_440);
  }

  private scheduleClosedHourCheck(retryAt?: number): void {
    if (!this.closedHourChecksActive) return;
    const now = Date.now();
    const closeCheckAt = Math.floor(now / HOUR_MS) * HOUR_MS +
      (isOptionalZoneMarket(this.config.market) ? optionalZones[this.config.market].delayMs : 5_000);
    const nextAt = retryAt ?? (closeCheckAt > now ? closeCheckAt : closeCheckAt + HOUR_MS);
    this.closedHourTimer = setTimeout(async () => {
      this.closedHourTimer = undefined;
      let retry = this.running;
      try {
        if (!this.running) {
          const result = await this.check();
          retry = !result?.ok || result?.gapDailyEntryPending || Number(result.pendingAlertCount) > 0 || Boolean(result.emailErrors?.length);
        }
      } catch (error) {
        retry = true;
        console.error(`${this.config.asset} V2 closed-hour check failed:`, error);
      } finally {
        // Keep retries bounded; the normal poll remains the outage fallback.
        const retryAt = Date.now() + (Date.now() % HOUR_MS < 30_000 ? 5_000 : 60_000);
        const withinRetryWindow = Math.floor(retryAt / HOUR_MS) === Math.floor(Date.now() / HOUR_MS) &&
          retryAt % HOUR_MS < 5 * 60_000;
        this.scheduleClosedHourCheck(retry && withinRetryWindow ? retryAt : undefined);
      }
    }, Math.max(0, nextAt - now));
  }

  private scheduleClosedHourStopCheck(retryAt?: number, targetClose?: number): void {
    if (!this.managementClosedHourActive) return;
    const now = Date.now();
    const hour = Math.floor(now / HOUR_MS) * HOUR_MS;
    const nextAt = retryAt ?? (hour + TRAILING_CLOSE_DELAY_MS > now
      ? hour + TRAILING_CLOSE_DELAY_MS : hour + HOUR_MS + TRAILING_CLOSE_DELAY_MS);
    const expectedClose = targetClose ?? Math.floor(nextAt / HOUR_MS) * HOUR_MS;
    this.nextManagementCloseCheckAt = new Date(nextAt).toISOString();
    this.managementClosedHourTimer = setTimeout(async () => {
      this.managementClosedHourTimer = undefined;
      this.nextManagementCloseCheckAt = undefined;
      let retry = false;
      try {
        // This path shares the position lock, never the slower map/entry scan.
        const result = await this.checkManagedPosition();
        const readThrough = Date.parse(result?.trailingCandle?.closedAt || '');
        retry = result?.ok === false || Boolean(result?.trailingCandle?.pending) ||
          result?.trailingCandle?.required !== false && readThrough < expectedClose;
      } catch (error) {
        retry = true;
        console.error(`${this.config.asset} V2 closed-hour protective check failed:`, error);
      } finally {
        const nextRetry = Date.now() + (Date.now() - expectedClose < 30_000 ? 5_000 : 30_000);
        const withinWindow = nextRetry < expectedClose + TRAILING_CLOSE_RETRY_WINDOW_MS;
        this.scheduleClosedHourStopCheck(retry && withinWindow ? nextRetry : undefined,
          retry && withinWindow ? expectedClose : undefined);
      }
    }, Math.max(0, nextAt - now));
  }

  start(initialDelayMs = 75_000): void {
    if (isOptionalZoneMarket(this.config.market) && !this.autoTradeEnabled()) return;
    if (this.interval || this.initialTimer || this.managementInterval) return;
    this.gapDailyRecoveryActive = true;
    const continuityFile = `${stateFile(this.config)}.entry-lease.json`;
    if (purpleLineSetupForMarket(this.config.market) && (this.gapDailyEnabled() || fs.existsSync(continuityFile))) {
      const policy = spotEntrySetups(this.config.market).join(',') +
        (spotZoneCorrectionStartEnabled(this.config.market) ? '|correction:' + correctionStartSetups(this.config.market).join(',') : '');
      this.entryContinuity = new PurpleLineContinuity(this.config.market as PurpleLineMarket, continuityFile,
        () => this.gapDailyEnabled() && this.enabled() && this.autoTradeEnabled(), policy);
      this.entryContinuity.start();
    }
    const begin = () => {
      this.initialTimer = undefined;
      void this.flushPurpleTriggerEmails();
      if (!this.config.informationalOnly || this.config.market === 'BTC-USD') {
        const manage = () => this.checkManagedPosition().catch((error) =>
          console.error(`${this.config.asset} V2 position management failed:`, error));
        void manage();
        this.managementInterval = setInterval(manage, this.pollMinutes() * 60_000);
        this.managementClosedHourActive = true;
        this.scheduleClosedHourStopCheck();
      }
      if (this.enabled()) {
        if (this.config.refreshLatestClosedHour) {
          this.closedHourChecksActive = true;
          this.scheduleClosedHourCheck();
        }
        this.check().catch((error) => console.error(`${this.config.asset} V2 intrusion monitor initial check failed:`, error));
        this.interval = setInterval(() => {
          // During close processing the staggered hourly callback owns all entry retries.
          if (isOptionalZoneMarket(this.config.market) && Date.now() % HOUR_MS < 5 * 60_000) return;
          this.check().catch((error) => console.error(`${this.config.asset} V2 intrusion monitor check failed:`, error));
        }, this.pollMinutes() * 60_000);
      }
    };
    // Active execution must not wait behind informational collectors' startup offsets.
    this.initialTimer = setTimeout(begin, isOptionalZoneMarket(this.config.market) ? initialDelayMs :
      this.gapDailyEnabled() && this.autoTradeEnabled() ? 0 : initialDelayMs);
    console.log(`${this.config.asset} Public Perp V2 intrusion/trade monitor scheduled:`, {
      market: this.config.market,
      pollMinutes: this.pollMinutes(),
      closedHourRefreshEnabled: Boolean(this.config.refreshLatestClosedHour),
      autoTradeEnabled: this.autoTradeEnabled(),
      gapDailyEntryEnabled: this.gapDailyEnabled(),
      delayEntryModelEnabled: delayEntryModelEnabled() && !spotEntryModeExplicit(this.config.market),
      observeOnly: !this.config.tradeCapable || spotEntryModeExplicit(this.config.market) && !this.gapDailyEnabled(),
      informationalOnly: Boolean(this.config.informationalOnly),
      informationalEmailEnabled: informationalEmailsEnabled() && this.config.informationalEmailEnv
        ? boolEnv(this.config.informationalEmailEnv, false)
        : false,
      stateFile: stateFile(this.config),
      inheritsDecentraderRiskAndOrderEnvs: true
    });
  }

  retestExecutionSignals() {
    return retestSignals(this.config.market, readState(this.config).gapDailyEntry);
  }

  getZoneStatus(close = Math.floor(Date.now() / HOUR_MS) * HOUR_MS) {
    const market = this.config.market;
    const enabled = spotZoneFilterEnabled(market);
    const active = enabled && this.enabled() && this.gapDailyEnabled();
    return { market, enabled, expectedThrough: close, ...(active && this.zoneSwitch
      ? this.zoneSwitch.status(close)
      : { through: null, phase: 'unknown' as const, reason: active ? 'starting' : 'inactive' }) };
  }

  getStatus(): any {
    let state: EthMonitorState;
    try { state = readState(this.config); }
    catch (error) {
      return { market: this.config.market, enabled: this.enabled(), autoTradeEnabled: this.autoTradeEnabled(),
        operational: false, tradeBlocked: 'STATE_UNREADABLE', error: error instanceof Error ? error.message : String(error),
        stateFile: stateFile(this.config), hasTradeExecutor: Boolean(this.executor) };
    }
    const setups = spotEntrySetups(this.config.market);
    const setup = setups[0] ?? 'green-line';
    const purple = spotSetupUsesPurple(setup), usesAtr = setups.some(spotSetupUsesAtr);
    return {
      enabled: this.enabled(),
      running: this.running,
      positionManagement: this.managementStatus,
      btcSpotCloseShadow: this.btcSpotCloseShadow?.status(),
      stopCoverage: this.stopCoverageSignature === state.managedPosition?.entrySignature ? this.stopCoverage : undefined,
      trailingCloseCheck: { enabled: this.managementClosedHourActive, delaySeconds: TRAILING_CLOSE_DELAY_MS / 1000,
        maxRetrySeconds: TRAILING_CLOSE_RETRY_WINDOW_MS / 1000, nextCheckAt: this.nextManagementCloseCheckAt },
      market: this.config.market,
      ...(spotEntryModeStatus(this.config.market) ? { entryMode: spotEntryModeStatus(this.config.market) } : {}),
      autoTradeEnabled: this.autoTradeEnabled(),
      emailNotificationPolicy: EMAIL_NOTIFICATION_POLICY,
      gapDailyEntry: purpleLineSetupForMarket(this.config.market) ? {
        setup, setups, enabled: this.gapDailyEnabled(), env: spotEntryModeStatus(this.config.market)!.env,
        ...(spotZoneFilterEnabled(this.config.market) && { zone: this.getZoneStatus() }),
        ...(spotZoneCorrectionStartEnabled(this.config.market) && { zoneEntryPolicy: {
          correctionStart: selectSpotEntrySetups(this.config.market, setups, 'correction'), impulse: setups, unverified: 'wait', priorityAtBoundary: 'correction'
        } }),
        source: `Binance Spot ${this.config.symbol} 1H`, rule: setups.length > 1
          ? 'First matching configured mode wins; at most one entry per candle.' + (setups.includes('atr-purple-plus-line')
            ? ' ATR Purple+ requires a confirmed loss of the latest ATR Purple position.' : '')
          : (purple
          ? 'Same-hour directional intrusion, previous gap edge close break and fresh confirmed Daily fractal close break.'
          : 'Same-hour intrusion and fresh close beyond the previous gap edge.') + (usesAtr
          ? ' Also requires a directional dYdX break body at least 2x the prior 14-hour Binance Spot ATR.' : ''),
        atrFilter: usesAtr ? { period: ATR_ENTRY_PERIOD, multiplier: ATR_ENTRY_MULTIPLIER,
          rangeSource: 'binance-spot-1h', bodySource: 'dydx-1h', excludesSignalHour: true } : undefined,
        executionMarket: this.config.market, takeProfitMode: 'trailing-only', maxEntryAgeSeconds: 300,
        initialStop: { mode: 'signal-body-open', bodyFraction: PURPLE_BODY_STOP_FRACTION, bufferPct: 0,
          trailingGate: 'later-same-direction-intrusion', trailingSignals: ['yellow'], candleSource: 'dydx-1h', sameSignalHour: true,
          sizingSource: 'dydx-fractal', trailingSource: 'dydx-fractal', tightenOnly: true },
        futuresDeltaFilter: { enabled: false, reason: 'Futures delta is observe-only, not an entry requirement.' },
        activatedAt: state.gapDailyEntry?.activatedAt, decision: state.gapDailyEntry?.decision,
        executionOutcome: state.gapDailyEntry?.intent?.outcome,
        latestExecutionAttempt: state.gapDailyEntry?.intent ? {
          signature: state.gapDailyEntry.intent.signature, attemptedAt: state.gapDailyEntry.intent.attemptedAt,
          signal: state.gapDailyEntry.intent.signal, phase: state.gapDailyEntry.intent.phase,
          outcome: state.gapDailyEntry.intent.outcome, error: state.gapDailyEntry.intent.error,
          broadcastStartedAt: state.gapDailyEntry.intent.broadcastStartedAt
        } : undefined,
        recentDecisions: state.gapDailyEntry?.decisionHistory?.slice(-20),
        continuity: this.entryContinuity?.snapshot(),
        triggerEmail: { enabled: boolEnv('OPEN_LIQUIDITY_V2_PURPLE_TRIGGER_EMAIL_ENABLED', true),
          configured: Boolean(smtpSettingsFromEnv()),
          recent: (state.gapDailyEntry?.triggerEmails || []).slice(-5).map(({ signature, outcome, attempts, sentAt, error, retryAt }) =>
            ({ signature, outcome, attempts, smtpSentAt: sentAt, error, retryAt })) }
      } : undefined,
      delayEntryModelEnabled: delayEntryModelEnabled() && !spotEntryModeExplicit(this.config.market),
      intrusionIqTradeFilterEnabled: intrusionIqTradeFilterEnabled(),
      observeOnly: !this.config.tradeCapable || spotEntryModeExplicit(this.config.market) && !this.gapDailyEnabled(),
      informationalOnly: Boolean(this.config.informationalOnly),
      informationalEmailEnabled: informationalEmailsEnabled() && this.config.informationalEmailEnv
        ? boolEnv(this.config.informationalEmailEnv, false)
        : false,
      hasTradeExecutor: Boolean(this.executor),
      pollMinutes: this.pollMinutes(),
      closedHourRefreshEnabled: Boolean(this.config.refreshLatestClosedHour),
      stateFile: stateFile(this.config),
      lastStartedAt: this.lastStartedAt,
      lastFinishedAt: this.lastFinishedAt,
      lastResult: this.lastResult,
      lastTradeDecision: state.lastTradeDecision,
      managedPosition: state.managedPosition || null,
      pendingAlerts: Object.keys(state.pendingAlerts || {}).length,
      intrusionCandleFilter: this.config.informationalOnly
        ? {
            enabled: false,
            regularEmailEnabled: this.config.informationalEmailEnv
              ? boolEnv(this.config.informationalEmailEnv, false)
              : false,
            source: 'binance-spot',
            symbol: this.config.symbol,
            volumeDeltaEnabled: false,
            rule: 'observe-only Public V2 gap intrusion on each newly closed Binance 1H candle'
          }
        : {
            enabled: boolEnv('DECENTRADER_INTRUSION_CANDLE_FILTER_ENABLED', false),
            regularEmailEnabled: decentraderRegularIntrusionEmailEnabled(),
            source: 'binance-futures',
            symbol: this.config.symbol,
            volumeDeltaEnabled: boolEnv('DECENTRADER_INTRUSION_VOLUME_DELTA_ENABLED', true),
            rule: 'all fully closed 1H Delay candles: price color and taker delta must match direction'
          }
    };
  }

  snapshot(): any {
    const state = readState(this.config);
    const payloadMaxRecords = intrusionHistoryPayloadMaxRecords();
    const storedDelayRecords = state.delayRecords || [];
    const storedBenchmarkRecords = state.benchmarkRecords || [];
    const records = storedDelayRecords.slice(-payloadMaxRecords).reverse();
    const completed = records.map((record) => record.completedCandles1h);
    const average = completed.length ? completed.reduce((sum, value) => sum + value, 0) / completed.length : 0;
    return {
      status: this.getStatus(),
      delayHistory: {
        totalRecords: storedDelayRecords.length,
        records,
        recent: records.slice(0, 12),
        stats: {
          all: {
            count: records.length,
            minCompletedCandles1h: completed.length ? Math.min(...completed) : null,
            averageCompletedCandles1h: completed.length ? average : null,
            maxCompletedCandles1h: completed.length ? Math.max(...completed) : null
          }
        }
      },
      intrusionBenchmarks: {
        totalRecords: storedBenchmarkRecords.length,
        history: storedBenchmarkRecords.slice(-payloadMaxRecords).reverse(),
        recent: storedBenchmarkRecords.slice(-12).reverse()
      },
      tradePlan: this.lastResult?.tradePlan || null
    };
  }

  private addDelayRecord(state: EthMonitorState, alert: GapAlert, signature: string, emailType: 'normal' | 'filtered', sentAt: string): void {
    const sentAtMs = Date.parse(sentAt);
    const candleClosedAtMs = timestampMs(alert.timestamp) + HOUR_MS;
    const firstObservedAt = state.pendingAlerts?.[signature]?.firstObservedAt;
    const observedAtMs = firstObservedAt ? Date.parse(firstObservedAt) : NaN;
    const delayMinutes = Math.max(0, (sentAtMs - timestampMs(alert.timestamp)) / 60_000);
    const record: EthDelayRecord = {
      signature,
      emailType,
      sideCounts: sideCounts(alert),
      intrusionTimestamp: alert.timestamp,
      smtpSentAt: sentAt,
      delayMinutes,
      completedCandles1h: Math.floor(delayMinutes / 60 + 1e-9),
      candleClosedAt: new Date(candleClosedAtMs).toISOString(),
      firstObservedAt,
      afterCloseDelayMinutes: Math.max(0, (sentAtMs - candleClosedAtMs) / 60_000),
      detectionDelayMinutes: Number.isFinite(observedAtMs)
        ? Math.max(0, (observedAtMs - candleClosedAtMs) / 60_000) : undefined,
      processingDelayMinutes: Number.isFinite(observedAtMs)
        ? Math.max(0, (sentAtMs - observedAtMs) / 60_000) : undefined
    };
    state.delayRecords = [...(state.delayRecords || []), record].slice(-intrusionHistoryMaxRecords());
    void archiveIntrusionEvidence(this.collector.observationArchive(), [record]).catch(() => undefined);
  }

  private addBenchmark(state: EthMonitorState, alert: GapAlert, signature: string, details: Partial<EthBenchmarkRecord>): void {
    const existing = (state.benchmarkRecords || []).findIndex((record) => record.signature === signature);
    const existingRecord = existing >= 0 ? (state.benchmarkRecords || [])[existing] : undefined;
    const base: EthBenchmarkRecord = {
      signature,
      timestamp: alert.timestamp,
      timestampNl: alert.timestampNl,
      sideCounts: sideCounts(alert),
      direction: mapDirectionFromAlert(alert) || 'mixed',
      alertPrice: finite(alert.price),
      gap: {
        left: finite(alert.previousGap?.left),
        right: finite(alert.previousGap?.right),
        width: finite(alert.previousGap?.width)
      },
      filtered: false,
      coinGlass: existingRecord?.coinGlass || coinGlassBenchmark(alert, this.config.coinGlass),
      observedAt: nowNlIso(),
      ...details
    };
    const records = [...(state.benchmarkRecords || [])];
    if (existingRecord) {
      base.observedAt = existingRecord.observedAt;
      if (existingRecord.gap) {
        const incoming = base.gap;
        base.gap = existingRecord.gap;
        base.gapRevisions = [...(existingRecord.gapRevisions || [])];
        if (incoming && (incoming.left !== base.gap.left || incoming.right !== base.gap.right) &&
            !base.gapRevisions.some(revision => revision.gap.left === incoming.left && revision.gap.right === incoming.right)) {
          base.gapRevisions.push({ observedAt: nowNlIso(), gap: incoming });
        }
      }
    }
    if (existing >= 0) records[existing] = { ...records[existing], ...base };
    else records.push(base);
    state.benchmarkRecords = records.slice(-intrusionHistoryMaxRecords());
    void archiveIntrusionEvidence(this.collector.observationArchive(), [records[existing >= 0 ? existing : records.length - 1]])
      .catch(() => undefined);
  }

  private async impulseQuality(
    alert: GapAlert,
    review: any,
    coinGlass: any
  ): Promise<IntrusionImpulseQuality> {
    const collector = decentralizedDomCollectorForMarket(this.config.market);
    const from = new Date(timestampMs(alert.timestamp)).toISOString();
    const to = String(review?.delayCutoffAt || nowNlIso());
    const domRecords = collector
      ? collector.getHistory({ from, to, maxPoints: 5_000 }).records
      : [];
    const openInterest = review?.status === 'PENDING'
      ? undefined
      : await observeBinanceOpenInterestWindow({
          symbol: this.config.symbol,
          from: alert.timestamp,
          to
        });
    return evaluateIntrusionImpulseQuality({
      direction: mapDirectionFromAlert(alert),
      alertTimestamp: alert.timestamp,
      gapWidth: alert.previousGap?.width,
      review,
      domRecords,
      coinGlass,
      openInterest,
      evaluatedAt: to
    });
  }

  private async getGapDailyStopPlan(account: DydxSizingAccountSnapshot, signal: SpotEntrySignal,
    closedRows?: ReturnType<typeof dydxHourlyCandlesToFractalRows>): Promise<any> {
    const marketInfo = account.markets?.[this.config.market];
    if (!marketInfo || String(marketInfo.status).toUpperCase() !== 'ACTIVE') {
      throw new Error(`${this.config.market} must be ACTIVE with current dYdX market information.`);
    }
    const price = finite(marketInfo.oraclePrice);
    if (isOptionalZoneMarket(this.config.market) && (!('zoneTermsVerified' in marketInfo) || marketInfo.zoneTermsVerified !== true)) {
      throw new Error('Unverified Zone market terms; cannot size new entry.');
    }
    if (!(price > 0)) throw new Error(`No current ${this.config.market} oracle price for SL sizing.`);
    const rows = closedRows ?? dydxHourlyCandlesToFractalRows(await fetchDydxHourlyCandlesForMarket(this.config.market));
    if (rows.length < 5) throw new Error(`Not enough closed dYdX ${this.config.asset} 1H candles for the initial fractal stop.`);
    if (Date.parse(rows[rows.length - 1].timestamp) !== signal.time * 1000) {
      throw new Error(`Awaiting the signal hour in dYdX ${this.config.asset} candles before choosing the initial SL.`);
    }
    const purple = isBtcPurpleTrailSignal(signal);
    const stopRows = purple ? contiguousDydxTail(rows, rows.length - 1) : rows;
    const fractalPlan = buildDirectionalPlan(signal.direction, account, marketInfo, stopRows, stopRows.length - 1,
      undefined, undefined, { longTp: [], shortTp: [] }, price,
      String(process.env.DECENTRADER_TRADE_SIZING_MODE || 'growth').trim().toLowerCase());
    if (purple && (!fractalPlan.stop?.valid || fractalPlan.stop.fractal?.source !== (signal.direction === 'long' ? 'lowRef' : 'highRef'))) {
      throw new Error(fractalPlan.stop?.reason || `${this.config.asset} Purple requires a confirmed dYdX high/low fractal stop.`);
    }
    const activePlan = withPurpleDydxBodyOpenStop(fractalPlan, rows[rows.length - 1], signal, price, this.config.asset);
    if (isOptionalZoneMarket(this.config.market)) {
      const { step } = optionalZones[this.config.market];
      const size = activePlan.sizing.size;
      // Check fractional lots in integer units (0.3 / 0.1 is not an integer in JS).
      const lots = step < 1 ? size * (1 / step) : size / step;
      if (marketInfo.stepSize !== step || !Number.isSafeInteger(lots) || size < step ||
          !(marketInfo.initialMarginFraction > 0) || !(size * price * marketInfo.initialMarginFraction <= account.freeCollateral)) {
        throw new Error('Zone sizing below minimum or outside current dYdX market limits.');
      }
      // The generic distance display uses a $1 denominator floor. Check actual sub-dollar ratios too.
      if (!(Math.max(fractalPlan.stop.distance, Math.abs(price - activePlan.stop.price)) / price <= fractalPlan.stop.maxDistancePct)) {
        throw new Error('Zone stop exceeds the configured maximum distance.');
      }
    }
    activePlan.initialStopPolicy.trailingGate = 'later-same-direction-intrusion';
    return { market: this.config.market, marketInfo, price, activePlan, fractalCandleSource: 'dydx-1h',
      timestamp: new Date(signal.time * 1000).toISOString().slice(0, 19).replace('T', ' ') };
  }

  private async recoverGapDailyIntent(state: EthMonitorState, result: any): Promise<void> {
    const intent = state.gapDailyEntry?.intent;
    if (!this.executor || state.managedPosition || !intent || !['SUBMITTING', 'UNKNOWN'].includes(intent.outcome)) return;
    const account = await this.executor.getAccountSnapshot([this.config.market]);
    const position = existingPosition(account, this.config.market);
    const age = Date.now() - Date.parse(intent.attemptedAt);
    if (intent.phase === 'PREPARING') {
      // Only checkpoint-capable executors write PREPARING. No entry send was possible yet.
      intent.outcome = 'NOT_SUBMITTED';
      const fresh = freshEthGapDailySignal(intent.signal, state.gapDailyEntry!.activatedAt || '');
      if (!position && fresh && this.gapDailyEnabled() && this.autoTradeEnabled()) {
        delete state.gapDailyEntry!.handledCandle;
        state.gapDailyEntry!.decision = { outcome: 'RETRY_SAFE_BEFORE_BROADCAST', signal: intent.signal,
          reason: 'No entry broadcast started; fresh Spot signal and risk must be revalidated before any new attempt.' };
      } else {
        state.gapDailyEntry!.decision = { outcome: 'SKIPPED', signal: intent.signal,
          reason: position ? 'A position exists; the interrupted unsent entry will not add to it.'
            : 'Interrupted entry was not broadcast and is now expired or disabled; no late entry.' };
      }
      writeState(state, this.config);
      return;
    }
    if (!position) {
      if (age > 300_000) intent.outcome = 'NO_POSITION';
      result.gapDailyEntryRecovery = { outcome: intent.outcome, reason: 'No confirmed position; the entry will not be resubmitted.' };
      return;
    }
    const reference = finite(intent.orderAlert.price);
    if (age > 300_000 || directionForPosition(position) !== intent.signal.direction ||
      Math.abs(position.size) > finite(intent.orderAlert.size) + 1e-9 ||
      !(finite(position.entryPrice) > 0) || Math.abs(position.entryPrice! - reference) / reference > 0.05) {
      throw new Error(`Uncertain ${this.config.asset} Spot entry cannot be safely attributed; inspect the live position and its SL.`);
    }
    this.registerManagedPosition(state, intent.signature, intent.signal.direction, position, reference,
      intent.plan, intent.orderAlert, 'RECOVERED_AFTER_PARTIAL_EXECUTION',
      { model: 'GAP_DAILY', takeProfitMode: 'trailing-only', signal: intent.signal });
    intent.outcome = 'CONFIRMED';
    writeState(state, this.config);
    await this.syncManagedOrders(state, result, { stopOnly: true });
    result.gapDailyEntryRecovery = { outcome: 'RECOVERED_AFTER_PARTIAL_EXECUTION' };
  }

  private scheduleGapDailyRecovery(state: EthMonitorState): void {
    const intent = state.gapDailyEntry?.intent;
    if (!this.gapDailyRecoveryActive || this.gapDailyRecoveryTimer || !intent ||
      Date.now() - Date.parse(intent.attemptedAt) >= 300_000) return;
    const unknownEntry = !state.managedPosition && ['SUBMITTING', 'UNKNOWN'].includes(intent.outcome);
    if (!unknownEntry) return;
    this.gapDailyRecoveryTimer = setTimeout(() => {
      this.gapDailyRecoveryTimer = undefined;
      void this.checkManagedPosition().catch(error => console.error(`${this.config.asset} gap/Daily reconciliation failed:`, error));
    }, 5_000);
  }

  private clearStopCoverageTimer(): void {
    if (this.stopCoverageTimer) clearTimeout(this.stopCoverageTimer);
    this.stopCoverageTimer = undefined;
    if (this.stopCoverage) delete this.stopCoverage.nextCheckAt;
  }

  private checkStopCoverageRecovery(state: EthMonitorState, result: any): void {
    if (!this.gapDailyRecoveryActive) return;
    const managed = state.managedPosition;
    if (managed?.takeProfitMode !== 'trailing-only' || !purpleLineSetupForMarket(this.config.market)) {
      this.clearStopCoverageTimer();
      this.stopCoverage = undefined;
      this.stopCoverageSignature = undefined;
      return;
    }
    if (this.stopCoverageSignature !== managed.entrySignature) {
      this.clearStopCoverageTimer();
      this.stopCoverage = undefined;
      this.stopCoverageSignature = managed.entrySignature;
    }
    const checkedAt = nowNlIso();
    const sync = result.dynamicSlSync;
    const blocked = result.managedOrderSync?.outcome === 'SKIPPED';
    const disabled = !this.executor?.syncTrailingStop || !boolEnv('DECENTRADER_DYNAMIC_SL_ENABLED', true);
    const verified = ['UPDATED', 'UNCHANGED', 'UNCHANGED_WITH_DUPLICATES', 'TIGHTER_STOP_RETAINED'].includes(sync?.outcome) &&
      sync?.verified !== false && (sync?.verified === true || ['DYDX_OPEN_ORDER', 'DYDX_OPEN_ORDER_AGGREGATE'].includes(sync?.visibility));
    if (disabled || blocked || verified) {
      this.clearStopCoverageTimer();
      this.stopCoverage = { state: disabled ? 'DISABLED' : blocked ? 'BLOCKED' : 'VERIFIED', checkedAt,
        ...(blocked ? { reason: result.managedOrderSync.reason } : {}) };
      return;
    }

    const unverifiedSince = this.stopCoverage?.unverifiedSince ?? checkedAt;
    this.stopCoverage = { state: 'UNVERIFIED', checkedAt, unverifiedSince, nextCheckAt: this.stopCoverage?.nextCheckAt,
      reason: result.error || sync?.reason || sync?.outcome || 'No exchange-visible stop coverage confirmed.' };
    this.scheduleStopCoverageRecovery();
  }

  private scheduleStopCoverageRecovery(): void {
    const coverage = this.stopCoverage;
    if (!this.gapDailyRecoveryActive || this.stopCoverageTimer || coverage?.state !== 'UNVERIFIED' || !coverage.unverifiedSince) return;
    // Open-position protection has no entry expiry. Back off during sustained exchange delays.
    const elapsed = Date.now() - Date.parse(coverage.unverifiedSince);
    const delay = elapsed < 30_000 ? 5_000 : elapsed < 120_000 ? 15_000 : 30_000;
    coverage.nextCheckAt = new Date(Date.now() + delay).toISOString();
    this.stopCoverageTimer = setTimeout(() => {
      this.clearStopCoverageTimer();
      void this.checkManagedPosition().catch(error => {
        console.error(`${this.config.asset} stop coverage recovery failed:`, error);
        this.scheduleStopCoverageRecovery();
      });
    }, delay);
    this.stopCoverageTimer.unref();
  }

  private latestSpotIntrusions(payload: any, closedAt: number) {
    const frames = payload.frames || [];
    if (frames.length < 2 || frames.at(-2)?.startedAtMs !== closedAt - 2 * HOUR_MS || frames.at(-1)?.startedAtMs !== closedAt - HOUR_MS) {
      throw new Error(`Awaiting consecutive closed ${this.config.asset} Spot replica hours.`);
    }
    return reconstructReplicaIntrusions(payload, String(frames.at(-2).t)).alerts.map(alert => ({
      timestamp: alert.timestamp, direction: mapDirectionFromAlert(alert) || 'mixed',
      sideCounts: sideCounts(alert), signature: signatureForAlert(alert, this.config.market)
    }));
  }

  private intrusionTrail(state: EthMonitorState): IntrusionTrailState | undefined {
    const managed = state.managedPosition;
    if (!managed || !purpleLineSetupForMarket(this.config.market) || managed.takeProfitMode !== 'trailing-only') return;
    if (managed.intrusionTrail) return managed.intrusionTrail;
    const parts = managed.entrySignature?.split('|');
    if (parts?.length !== 4 || parts[0] !== this.config.market || parts[1] !== 'GAP_DAILY' || parts[3] !== managed.direction) return;
    const startedAt = Number(parts[2]);
    if (!Number.isSafeInteger(startedAt) || startedAt <= 0 || startedAt % 3600) return;
    // Adopt only our automatic position's trailing policy; never reset its live stop or size.
    managed.intrusionTrail = { entryClosedAt: startedAt + 3600,
      lastScannedClosedAt: managed.btcPurpleTrail?.lastScannedClosedAt };
    delete managed.btcPurpleTrail;
    return managed.intrusionTrail;
  }

  private async checkIntrusionTrail(state: EthMonitorState, payload: any, result: any): Promise<void> {
    const managed = state.managedPosition;
    const trail = this.intrusionTrail(state);
    if (!managed || !trail) return;
    const closedAt = Math.floor(Date.now() / HOUR_MS) * HOUR_MS;
    if (closedAt / 1000 <= Math.max(trail.entryClosedAt, trail.lastScannedClosedAt ?? 0) || Date.now() - closedAt >= TRAILING_CLOSE_RETRY_WINDOW_MS) return;
    try {
      const intrusions = this.latestSpotIntrusions(payload, closedAt);
      const signal = evaluateYellowIntrusionSignal(this.config.market as PurpleLineMarket, payload, intrusions, managed.direction);
      const accepted = await this.coordinator.exclusive(async () => {
        if (state.managedPosition !== managed) return false;
        trail.lastScannedClosedAt = closedAt / 1000;
        if (!signal || signal.closedAt !== trail.lastScannedClosedAt || signal.direction !== managed.direction) return false;
        trail.lastIntrusionClosedAt = signal.closedAt;
        writeState(state, this.config);
        return true;
      });
      if (accepted) await this.checkManagedPosition();
    } catch (error) {
      result.gapDailyEntryPending = true;
      result.intrusionTrailScanError = error instanceof Error ? error.message : String(error);
      console.warn(`${this.config.asset} Yellow trail scan pending; existing SL remains active:`, result.intrusionTrailScanError);
    }
  }

  private async checkGapDailyEntry(state: EthMonitorState, payload: any, result: any): Promise<void> {
    if (!purpleLineSetupForMarket(this.config.market)) return;
    if (!this.gapDailyEnabled()) {
      this.entryContinuity?.heartbeat();
      if (state.gapDailyEntry) delete state.gapDailyEntry.activatedAt;
      return;
    }
    const entry = state.gapDailyEntry ||= {};
    const continuityActivation = this.entryContinuity?.activation();
    if (continuityActivation) entry.activatedAt = continuityActivation;
    const arming = !entry.activatedAt || !continuityActivation && Date.parse(entry.activatedAt) < this.processStartedAt;
    if (arming) {
      entry.activatedAt = new Date().toISOString();
      entry.decision = { outcome: 'ARMED', at: entry.activatedAt, reason: 'Only candles closing after activation are eligible.' };
    }
    const close = Math.floor(Date.now() / HOUR_MS) * HOUR_MS;
    const optional = isOptionalZoneMarket(this.config.market) ? optionalZones[this.config.market] : undefined;
    const eligible = () => !arming && close > Date.parse(entry.activatedAt!) && Date.now() - close <= 300_000 && entry.handledCandle !== close &&
      (!optional || Boolean(continuityActivation) && close > this.processStartedAt && Date.now() - close >= optional.delayMs);
    const market = this.config.market as PurpleLineMarket;
    const useZone = spotZoneFilterEnabled(market);
    if (!eligible() && (!useZone || this.zoneSwitch && this.zoneSwitch.status(close).phase !== 'unknown')) return;
    let signal: SpotEntrySignal | undefined;
    const setups = spotEntrySetups(this.config.market);
    const label = setups.map(spotSetupLabel).join(' / ');
    try {
      const intrusions = this.latestSpotIntrusions(payload, close);
      // Advance the switch even when flat entries are unavailable or no intrusion
      // occurred. A retry of the boundary candle must use the same pre-Purple phase.
      const zone = useZone ? await (this.zoneSwitch ??= new SpotZoneSwitch(market, stateFile(this.config) + '.zone.json'))
        .advance(close, payload, intrusions) : undefined;
      if (zone) result.zone = this.getZoneStatus(close);
      if (!eligible()) return;
      if (!intrusions.length) {
        if (setups.some(setup => !spotSetupUsesPurple(setup))) this.observeBtcRestGreen(close, payload, intrusions);
        entry.decision = { outcome: 'NO_INTRUSION', candleClosedAt: new Date(close).toISOString() };
        return;
      }
      // Use the phase before a possible Purple on this candle starts the next impulse.
      const splitByZone = useZone && spotZoneCorrectionStartEnabled(market);
      const decisionZone = splitByZone ? zone!.before : undefined;
      const selectedSetups = selectSpotEntrySetups(market, setups, decisionZone);
      let hadGreenCandidate = false;
      let green: ReturnType<typeof readGreenLineSignal> | undefined;
      let purple: ReturnType<typeof readPurpleGapBreakSignal> | undefined = zone ? Promise.resolve(zone.purple) : undefined;
      let rows: Promise<ReturnType<typeof dydxHourlyCandlesToFractalRows>> | undefined;
      const loadRows = async () => {
        const candles = await fetchDydxHourlyCandlesForMarket(this.config.market);
        if (candles?.some(c => !('ticker' in c) || c.ticker !== this.config.market || c.resolution !== '1HOUR')) {
          throw new Error('ATR received an unexpected dYdX market or candle interval.');
        }
        return dydxHourlyCandlesToFractalRows(candles);
      };
      let closedRows: ReturnType<typeof dydxHourlyCandlesToFractalRows> | undefined;
      let retryError: unknown;
      let rejection: { outcome: string; reason?: string; atr?: ReturnType<typeof atrEntryReading>; setup?: string } | undefined;
      for (const setup of selectedSetups) {
        try {
          const usesPurple = spotSetupUsesPurple(setup);
          const candidate = usesPurple ? await (purple ||= readPurpleGapBreakSignal(market, payload, intrusions))
            : await (green ||= readGreenLineSignal(market, payload, intrusions, raw => {
              hadGreenCandidate = Boolean(raw);
              this.observeBtcRestGreen(close, payload, intrusions, raw);
            }));
          if (!candidate) {
            rejection ||= { outcome: usesPurple ? 'NO_PURPLE_CONFLUENCE' : hadGreenCandidate ? 'NO_GREEN_CONTINUATION' : 'NO_GAP_BREAK',
              reason: !usesPurple && hadGreenCandidate ? 'No earlier matching Purple direction was verified.' : undefined };
            continue;
          }
          if (!splitByZone && !usesPurple && zone && zone.phase !== 'impulse') {
            rejection = { outcome: 'SPOT_ZONE_CORRECTION', reason: market + ' correction: entry requires a Purple signal candle.', setup };
            continue;
          }
          if (setup === 'purple-flex-line') {
            if (!('gap' in candidate) || candidate.setup !== 'purple-green-trail') throw new Error('Missing Zone Purple.');
            if (!await passesCorrectionFlex(market, candidate, payload, close)) {
              rejection = { outcome: 'PURPLE_FLEX_REJECTED', setup, reason: 'Purple started the impulse but failed Spot Flex.' };
              break;
            }
            signal = { ...candidate, setup };
            break;
          }
          const plus = setup === 'atr-purple-plus-line';
          if (!plus && !spotSetupUsesAtr(setup)) { signal = candidate; break; }
          const parent = entry.atrPurpleParent;
          if (plus && !atrPurpleParentMatches(parent, candidate.direction, close)) {
            rejection = { outcome: 'NO_ATR_PURPLE_PLUS_PARENT', setup };
            continue;
          }
          const at = candidate.time * 1000;
          const spotAtr = priorSpotAtr(new Map(payload.frames.slice(-16).map((frame: any) => [frame.startedAtMs, frame])), at);
          if (spotAtr === undefined) throw new Error('ATR is awaiting 14 contiguous pre-signal Binance Spot ranges.');
          closedRows = await (rows ||= loadRows());
          const atr = atrEntryReading(at, candidate.direction, spotAtr, closedRows.at(-1));
          if (!atr) throw new Error('ATR is awaiting the matching closed dYdX signal hour.');
          const passes = atrEntryPasses(atr);
          if (plus ? passes : !passes) {
            rejection = { outcome: plus ? 'ATR_PURPLE_PLUS_REQUIRES_REGULAR_PURPLE' : 'ATR_BELOW_THRESHOLD', atr, setup };
            continue;
          }
          if (plus) {
            if (!('gap' in candidate) || !atrPurpleParentMatches(parent, candidate.direction, close)) continue;
            if (!freshEthGapDailySignal(candidate, entry.activatedAt)) continue;
            if (!parent.result) {
              try {
                if (entry.intent && state.managedPosition?.entrySignature === entry.intent.signature &&
                    entry.intent.signal.closedAt * 1000 === parent.signalClosedAt) {
                  throw new Error('ATR Purple+ is awaiting reconciliation of the managed ATR Purple parent.');
                }
                if (!this.executor?.getClosedPositionResult) throw new Error('ATR Purple+ cannot verify dYdX closed-position P&L.');
                parent.result = await this.executor.getClosedPositionResult(market, parent.direction, parent.position);
                if (!parent.result) throw new Error('ATR Purple+ is awaiting a verified dYdX parent close and P&L.');
              } catch (error) {
                if (noteUnverifiedAtrPurpleCandidate(parent, close)) writeState(state, this.config);
                throw error;
              }
            }
            const missed = priorUnverifiedAtrPurpleCandidate(parent, close);
            if (missed !== undefined) {
              parent.consumedAt = missed;
              writeState(state, this.config);
              rejection = { outcome: 'ATR_PURPLE_PLUS_FIRST_CANDLE_EXPIRED', setup };
              continue;
            }
            if (!atrPurpleParentLostBy(parent, close)) {
              rejection = { outcome: 'ATR_PURPLE_PARENT_NOT_CLOSED_AT_A_LOSS_BEFORE_SIGNAL', setup };
              continue;
            }
            parent.consumedAt = close;
            writeState(state, this.config);
            if (!freshEthGapDailySignal(candidate, entry.activatedAt)) continue;
            signal = { ...candidate, setup: 'atr-purple-plus-line', atr };
          } else {
            signal = 'gap' in candidate ? { ...candidate, setup: 'atr-purple-line', atr } : { ...candidate, setup: 'atr-line', atr };
          }
          break;
        } catch (error) {
          // Only a verified below-threshold ATR may fall through to ordinary Purple.
          if (decisionZone === 'correction') throw error;
          retryError ??= error;
        }
      }
      if (!signal) {
        if (retryError) throw retryError;
        if (rejection?.outcome === 'ATR_BELOW_THRESHOLD' || rejection?.outcome === 'PURPLE_FLEX_REJECTED') {
          entry.handledCandle = close;
        }
        entry.decision = result.gapDailyEntry = { ...rejection, candleClosedAt: new Date(close).toISOString() };
        return;
      }
      entry.decision = { outcome: 'DETECTED', signal,
        reason: `${'setup' in signal ? spotSetupLabel(signal.setup) : label} signal detected; execution is not yet confirmed.` };
      this.capturePurpleTriggerEmail(state, signal, result);
      const accepted = signal;
      await this.coordinator.exclusive(() => this.executeGapDailyEntry(state, accepted, result, closedRows, decisionZone));
    } catch (error) {
      result.gapDailyEntryPending = true;
      if (!eligible() && !signal) {
        result.zoneError = error instanceof Error ? error.message : String(error);
        console.warn(this.config.market, 'Spot zone pending:', close, result.zoneError);
        return;
      }
      entry.decision = { outcome: 'ERROR', at: nowNlIso(), candleClosedAt: new Date(close).toISOString(),
        reason: error instanceof Error ? error.message : String(error) };
      console.error(`${this.config.asset} Spot ${label} entry check failed:`, entry.decision);
    }
    if (signal) this.capturePurpleTriggerEmail(state, signal, result);
    result.gapDailyEntry = entry.decision;
  }

  private capturePurpleTriggerEmail(state: EthMonitorState, signal: SpotEntrySignal, result: any): void {
    const entry = state.gapDailyEntry!;
    if (boolEnv('OPEN_LIQUIDITY_V2_PURPLE_TRIGGER_EMAIL_ENABLED', true)) {
      const message = purpleTriggerEmail(this.config.market, signal, entry, result);
      const messages = entry.triggerEmails ||= [];
      const previous = messages.find(row => row.signature === message.signature);
      if (!previous || !previous.sentAt) {
        if (previous) Object.assign(previous, { subject: message.subject, body: message.body, outcome: message.outcome });
        else messages.push(message);
        entry.triggerEmails = messages.slice(-250);
        writeState(state, this.config);
      }
    }
  }

  private async flushPurpleTriggerEmails(): Promise<void> {
    if (this.purpleEmailPromise) return this.purpleEmailPromise;
    if (!this.gapDailyEnabled() || !boolEnv('OPEN_LIQUIDITY_V2_PURPLE_TRIGGER_EMAIL_ENABLED', true)) return;
    this.purpleEmailPromise = this.coordinator.withState(async state => {
      const intent = state.gapDailyEntry?.intent;
      // A restart can occur after fill confirmation but before the queued signal is updated.
      if (intent?.outcome === 'CONFIRMED' && state.gapDailyEntry?.triggerEmails?.some(message =>
        message.signature === intent.signature && !message.sentAt && message.outcome !== 'PLACED')) {
        this.capturePurpleTriggerEmail(state, intent.signal, {});
      }
      const pending = (state.gapDailyEntry?.triggerEmails || []).filter(row => row.outcome === 'PLACED' && !row.sentAt && row.attempts < 5 &&
        Date.now() - Date.parse(row.createdAt) <= 86_400_000 && (!row.retryAt || Date.parse(row.retryAt) <= Date.now()));
      for (const message of pending.slice(0, 4)) {
        message.attempts++;
        message.lastAttemptAt = new Date().toISOString();
        writeState(state, this.config);
        try {
          const smtp = smtpSettingsFromEnv();
          const response = smtp ? await sendEmailBestEffort(smtp, message.subject, message.body, {
            kind: 'entry', market: this.config.market, signature: message.signature, outcome: message.outcome
          })
            : { sent: false, error: 'SMTP is not configured.' };
          if (response.sent) { message.sentAt = new Date().toISOString(); delete message.error; delete message.retryAt; }
          else { message.error = response.error || 'SMTP did not accept the message.';
            message.retryAt = new Date(Date.now() + Math.min(900_000, 60_000 * 2 ** (message.attempts - 1))).toISOString(); }
        } catch (error) {
          message.error = error instanceof Error ? error.message : String(error);
          message.retryAt = new Date(Date.now() + 60_000).toISOString();
        }
        writeState(state, this.config);
        console.log(`${this.config.asset} Spot entry trigger email result:`, {
          signature: message.signature, sent: Boolean(message.sentAt), attempts: message.attempts, error: message.error });
      }
    }).catch(error => console.error(`${this.config.asset} Spot entry email processing failed; trading unchanged:`, String(error)))
      .finally(() => { this.purpleEmailPromise = undefined; });
    return this.purpleEmailPromise;
  }

  private async executeGapDailyEntry(state: EthMonitorState, signal: SpotEntrySignal, result: any,
    closedRows?: ReturnType<typeof dydxHourlyCandlesToFractalRows>, decisionZone?: 'impulse' | 'correction'): Promise<void> {
    const entry = state.gapDailyEntry!;
    const skip = (reason: string) => { entry.decision = { outcome: 'SKIPPED', at: nowNlIso(), reason, signal }; };
    const purple = isBtcPurpleTrailSignal(signal);
    const setup = 'setup' in signal ? signal.setup : 'green-line';
    const setupMatches = () => {
      if (spotZoneCorrectionStartEnabled(this.config.market)) {
        if (decisionZone === 'correction') return correctionStartSetups(this.config.market).includes(setup);
        if (decisionZone !== 'impulse') return false;
      }
      if (!spotEntrySetups(this.config.market).includes(setup)) return false;
      if (setup !== 'atr-purple-plus-line') return true;
      const close = signal.closedAt * 1000, parent = entry.atrPurpleParent;
      return atrPurpleParentMatches(parent, signal.direction, close) && parent.consumedAt === close && atrPurpleParentLostBy(parent, close);
    };
    const label = spotSetupLabel(setup);
    if (!this.gapDailyEnabled() || !this.enabled() || !this.autoTradeEnabled()) return skip(`${this.config.asset} entry model, monitor or pair auto-trading is disabled.`);
    if (!setupMatches() || purple && this.executor?.supportsEntrySubmissionCheckpoint !== true) return skip(`Signal setup or protected execution checkpoint does not match the ${this.config.asset} entry mode.`);
    // dYdX defaults to trailing disabled. Require the exact client setting before opting into new markets.
    if (isOptionalZoneMarket(this.config.market) && String(process.env.DYDX_V4_FRACTAL_TRAIL_ENABLED).toLowerCase() !== 'true') {
      return skip('Zone entry requires confirmed dYdX trailing support.');
    }
    if (!this.executor?.syncTrailingStop || !boolEnv('DECENTRADER_DYNAMIC_SL_ENABLED', true) ||
      !boolEnv('DECENTRADER_DYNAMIC_SL_LIVE_UPDATES_ENABLED', !purple) || !boolEnv('DYDX_V4_FRACTAL_TRAIL_ENABLED', true)) {
      return skip('The initial SL and live fractal trailing executor must be enabled.');
    }
    if (!freshEthGapDailySignal(signal, entry.activatedAt!) || entry.handledCandle === signal.closedAt * 1000) return skip('Signal is expired, historical or already handled.');
    if (entry.intent && ['SUBMITTING', 'UNKNOWN'].includes(entry.intent.outcome)) return skip(`An earlier ${this.config.asset} execution remains unconfirmed; no duplicate order will be sent.`);
    if (this.config.market === 'BTC-USD') {
      const blocked = btcCompanionEntryBlockReason('purple');
      if (blocked) return skip(blocked);
    } else if (spotEntryModeExplicit(this.config.market)) {
      const blocked = manualTradeOverrideExecutionBlockReason(this.config.market);
      if (blocked) return skip(blocked);
    }
    const account = await this.executor.getAccountSnapshot([this.config.market]);
    if (state.managedPosition || existingPosition(account, this.config.market)) {
      entry.handledCandle = signal.closedAt * 1000;
      return skip(`Existing ${this.config.asset} position; no addition or reversal.`);
    }
    const plan = await this.getGapDailyStopPlan(account, signal, closedRows);
    const signature = `${this.config.market}|GAP_DAILY|${signal.time}|${signal.direction}`;
    const orderAlert = buildDecentraderOrderAlert(plan, signature);
    Object.assign(orderAlert, { strategy: `${this.config.strategyPrefix}_gap_daily_entry`, profile: 'NO_TP',
      take_profits: [], gap_daily_entry: signal });
    (orderAlert as any).decentrader = { ...(orderAlert as any).decentrader,
      sizingStop: plan.activePlan.sizingStop, initialStopPolicy: plan.activePlan.initialStopPolicy,
      note: `Binance Spot ${label} entry; dYdX fractal sizing; initial SL at the dYdX signal candle open; tighten only on later same-direction Yellow intrusions; no TPs.` };
    await this.applyStatefulOrderCapacity(orderAlert, result);
    if (!freshEthGapDailySignal(signal, entry.activatedAt!)) return skip('Signal expired during order preparation.');
    entry.handledCandle = signal.closedAt * 1000;
    entry.intent = { signature, attemptedAt: new Date().toISOString(), signal, plan, orderAlert, outcome: 'SUBMITTING',
      ...(this.executor.supportsEntrySubmissionCheckpoint ? { phase: 'PREPARING' as const } : {}) };
    state.lastTradeAttemptedSignature = signature;
    state.lastTradeAttemptedAt = entry.intent.attemptedAt;
    // Persist the order intent before any exchange mutation, including its no-TP policy.
    writeState(state, this.config);
    try {
      const beforeEntrySubmit = async () => {
        if (!freshEthGapDailySignal(signal, entry.activatedAt!) || !this.gapDailyEnabled() || !this.autoTradeEnabled() || !setupMatches()) {
          throw new Error(`${label} entry expired or disabled before broadcast; no entry order sent.`);
        }
        if (this.config.market === 'BTC-USD') {
          const blocked = btcCompanionEntryBlockReason('purple');
          if (blocked) throw new Error(blocked);
        } else if (spotEntryModeExplicit(this.config.market)) {
          const blocked = manualTradeOverrideExecutionBlockReason(this.config.market);
          if (blocked) throw new Error(blocked);
        }
        entry.intent!.phase = 'BROADCASTING';
        entry.intent!.broadcastStartedAt = new Date().toISOString();
        writeState(state, this.config);
        console.log(`${this.config.asset} ${label} entry broadcast checkpoint:`, { signature, phase: entry.intent!.phase });
      };
      const placement = this.executor.supportsEntrySubmissionCheckpoint
        ? await this.executor.placeOrder(orderAlert, { beforeEntrySubmit, requireFlat: true })
        : await this.executor.placeOrder(orderAlert);
      if (dydxTargetFailedAndFlattened(placement)) {
        entry.intent.outcome = 'FLATTENED';
        entry.decision = { outcome: 'FLATTENED', reason: placement.reason, signal };
        return;
      }
      const position = await this.waitForExpectedPosition(signal.direction);
      if (!position) throw new Error(`${this.config.asset} entry is not yet confirmed by the dYdX indexer.`);
      this.registerManagedPosition(state, signature, signal.direction, position, plan.price, plan, orderAlert,
        'PLACED', { model: 'GAP_DAILY', takeProfitMode: 'trailing-only', signal });
      entry.intent.outcome = 'CONFIRMED';
      rememberRetestEntry(this.config.market, entry, position);
      writeState(state, this.config);
      result.tradePlaced = true;
      if (placement?.outcome === 'STOP_VERIFICATION_PENDING') {
        result.dynamicSlSync = { outcome: 'PENDING_VERIFICATION', verified: false,
          clientId: placement.stop?.clientId, trailStop: placement.stop?.triggerPrice };
        entry.decision = { ...state.lastTradeDecision, protection: result.dynamicSlSync };
        writeState(state, this.config);
      }
      await this.syncManagedOrders(state, result, { stopOnly: true });
      entry.decision = { ...state.lastTradeDecision, protection: result.dynamicSlSync };
    } catch (error) {
      entry.intent.error = error instanceof Error ? error.message : String(error);
      if (entry.intent.outcome === 'SUBMITTING') entry.intent.outcome = 'UNKNOWN';
      writeState(state, this.config);
      await this.recoverGapDailyIntent(state, result);
      if (result.gapDailyEntryRecovery?.outcome === 'RECOVERED_AFTER_PARTIAL_EXECUTION') {
        result.tradePlaced = true;
        result.tradeRecovered = true;
        entry.decision = { ...state.lastTradeDecision, warning: error instanceof Error ? error.message : String(error) };
        return;
      }
      throw error;
    } finally {
      this.scheduleGapDailyRecovery(state);
      this.checkStopCoverageRecovery(state, { ...result, error: entry.intent?.error });
    }
  }

  async getTradePlan(
    account: DydxSizingAccountSnapshot,
    signalAlert?: GapAlert,
    directionOverride?: TradePlanDirection
  ): Promise<any> {
    const payload = await this.collector.getPayload();
    const rows = replicaRows(payload);
    const frameIndex = rows.length - 1;
    const frame = payload.frames?.[frameIndex];
    if (!frame || frameIndex < 0) throw new Error(`No ${this.config.asset} V2 replica frame available for trade planning.`);
    const reconstructed = reconstructReplicaIntrusions(payload, frame.t);
    const bars = reconstructed.latestBars;
    const gap = normalizedGap(payload.gaps?.[frameIndex], finite(frame.price));
    const zones = buildReplicaTradeZones(bars, finite(frame.price), gap, {
      priceStep: this.config.priceStep,
      edgeBufferEnv: this.config.edgeBufferEnv,
      coinGlass: this.config.coinGlass,
      coinGlassMinUsdEnv: this.config.coinGlassMinUsdEnv,
      coinGlassMaxDistanceEnv: this.config.coinGlassMaxDistanceEnv,
      coinGlassMaxDistanceUsd: this.config.coinGlassMaxDistanceUsd
    });
    const marketInfo = account.markets?.[this.config.market] || account.markets?.[this.config.market.replace('-', '_')];
    if (!marketInfo) throw new Error(`No dYdX market info available for ${this.config.market}.`);
    const mode = String(process.env.DECENTRADER_TRADE_SIZING_MODE || 'growth').trim().toLowerCase();
    const fractalRows = dydxHourlyCandlesToFractalRows(
      await fetchDydxHourlyCandlesForMarket(this.config.market)
    );
    const fractalFrameIndex = fractalRows.length - 1;
    if (fractalFrameIndex < 4) {
      throw new Error(`Not enough closed dYdX 1H candles available for ${this.config.market} fractal stops.`);
    }
    const longPlan = buildDirectionalPlan('long', account, marketInfo, fractalRows, fractalFrameIndex, gap, signalAlert, zones, finite(frame.price), mode);
    const shortPlan = buildDirectionalPlan('short', account, marketInfo, fractalRows, fractalFrameIndex, gap, signalAlert, zones, finite(frame.price), mode);
    const activeDirection = directionOverride || mapDirectionFromAlert(signalAlert);
    return {
      ok: true,
      symbol: this.config.symbol,
      market: this.config.market,
      fractalCandleSource: 'dydx-1h',
      ...(this.config.market === 'BTC-USD' ? { planningSource: 'binance-spot-public-v2' } : {}),
      stopReferenceCandle: fractalRows[fractalFrameIndex],
      timestamp: frame.t,
      timestampNl: nlTime(frame.t),
      price: finite(frame.price),
      signal: {
        direction: activeDirection || 'none',
        reason: activeDirection
          ? directionOverride
            ? `${activeDirection} bias from confirmed 1H + Daily Williams fractal breakout`
            : `${activeDirection} bias from ${this.config.asset} V2 gap intrusion`
          : `No fresh ${this.config.asset} intrusion`
      },
      account: {
        equity: account.equity,
        freeCollateral: account.freeCollateral,
        openPositionsCount: account.openPositionsCount,
        updatedAt: account.updatedAt
      },
      gap: gap || null,
      marketInfo,
      activePlan: activeDirection === 'long' ? longPlan : activeDirection === 'short' ? shortPlan : null,
      plans: { long: longPlan, short: shortPlan },
      note: `${this.config.asset} V2 planning uses the shared Decentrader risk, fractal SL, managed TP and dYdX execution rules.`
    };
  }

  private async applyStatefulOrderCapacity(orderAlert: AlertObject, result: any): Promise<void> {
    if (!this.executor?.getStatefulOrderCapacity) return;

    const capacity = await this.executor.getStatefulOrderCapacity(this.config.market);
    const requestedLevels = Array.isArray((orderAlert as any).take_profits)
      ? (orderAlert as any).take_profits
      : [];
    const capped = capTakeProfitsForStatefulOrderCapacity(requestedLevels, capacity);
    const otherMarketOrders = Math.max(0, capacity.openOrders - capacity.marketOpenOrders);
    const slotsForMarket = Number.isFinite(capacity.marketOrderLimit)
      ? Math.max(0, Number(capacity.marketOrderLimit))
      : Math.max(0, capacity.limit - otherMarketOrders);

    if (slotsForMarket < capped.reservedStopSlots) {
      throw new Error(
        `No dYdX stateful-order slot is available for the required ${this.config.market} protective stop. ` +
        `Open=${capacity.openOrders}/${capacity.limit}, existing ${this.config.market} orders=${capacity.marketOpenOrders}.`
      );
    }

    (orderAlert as any).take_profits = capped.takeProfits;
    result.statefulOrderCapacity = {
      ...capacity,
      requestedTakeProfits: capped.requested,
      allowedTakeProfits: capped.takeProfits.length,
      reservedStopSlots: capped.reservedStopSlots
    };

    if (capped.takeProfits.length < capped.requested) {
      console.warn(`${this.config.asset} V2 TP ladder reduced to fit the dYdX stateful-order limit:`, {
        market: this.config.market,
        ...result.statefulOrderCapacity
      });
    }
  }

  private registerManagedPosition(
    state: EthMonitorState,
    signature: string,
    direction: TradePlanDirection,
    position: DydxOpenPosition,
    oraclePrice: number,
    plan: any,
    orderAlert: AlertObject,
    outcome: 'PLACED' | 'ADOPTED' | 'RECOVERED_AFTER_PARTIAL_EXECUTION',
    options: {
      model?: 'SHADOW_FRACTAL' | 'MANUAL_OVERRIDE' | 'GAP_DAILY';
      takeProfitMode?: 'dynamic' | 'manual-locked' | 'trailing-only';
      signal?: any;
    } = {}
  ): void {
    const stop = plan.activePlan?.stop;
    const registeredAt = nowNlIso();
    const takeProfits = Array.isArray((orderAlert as any).take_profits)
      ? (orderAlert as any).take_profits.map((level: any) => ({ ...level }))
      : [];

    state.lastTradeExecutedSignature = signature;
    state.lastTradeExecutedAt = registeredAt;
    state.lastTradeAttemptedSignature = signature;
    state.lastTradeAttemptedAt = registeredAt;
    if (options.model === 'GAP_DAILY' && options.signal?.setup === 'atr-purple-line') {
      const signalClosedAt = options.signal.closedAt * 1000;
      const identity = dydxPositionIdentity(position);
      const created = identity ? Date.parse(identity.createdAt) : NaN;
      const entry = state.gapDailyEntry ||= {};
      entry.atrPurpleParent = { direction, signalClosedAt,
        position: created >= signalClosedAt && created <= Date.now() ? identity : undefined };
    }
    state.managedPosition = {
      market: this.config.market,
      direction,
      openedAt: registeredAt,
      entrySignature: signature,
      initialSize: Math.abs(finite(position.size)),
      entryPrice: finite(position.entryPrice) || oraclePrice,
      currentStop: finite(stop?.price),
      currentStopUpdatedAt: registeredAt,
      currentStopFractalIndex: stop?.fractal?.index,
      currentStopFractalTimestamp: stop?.fractal?.timestamp,
      currentStopFractalPrice: stop?.fractal?.price,
      currentStopFractalSource: stop?.fractal?.source,
      currentStopFractalCandleSource: 'dydx-1h',
      takeProfitMode: options.takeProfitMode || 'dynamic',
      ...(purpleLineSetupForMarket(this.config.market) && options.model === 'GAP_DAILY' && options.signal
        ? { intrusionTrail: { entryClosedAt: options.signal.closedAt } } : {}),
      takeProfits
    };
    if (state.managedPosition.takeProfitMode === 'dynamic') {
      stabilizeManagedTakeProfits(
        state.managedPosition,
        takeProfits,
        Math.abs(finite(position.size)),
        registeredAt,
        [],
        0,
        { currentPrice: finite(position.entryPrice) || oraclePrice }
      );
    }
    state.lastTradeDecision = {
      at: registeredAt,
      outcome,
      model: options.model || 'SHADOW_FRACTAL',
      market: this.config.market,
      direction,
      signature,
      size: Math.abs(finite(position.size)),
      entryPrice: finite(position.entryPrice) || oraclePrice,
      stop: finite(stop?.price),
      takeProfitMode: state.managedPosition.takeProfitMode,
      takeProfits,
      signal: options.signal
    };
  }

  async executeFractalEntry(request: FractalEntryRequest): Promise<any> {
    const result: any = {
      model: 'SHADOW_FRACTAL',
      market: this.config.market,
      direction: request.direction,
      signature: request.signature,
      tradePlaced: false
    };

    if (normalizedMarket(request.market) !== this.config.market) {
      return { ...result, tradeSkipped: `Fractal entry market ${request.market} does not match ${this.config.market}.` };
    }

    try {
      return await this.coordinator.withState((state) => this.coordinator.exclusive(async () => {
        if (this.gapDailyEnabled() || spotEntryModeExplicit(this.config.market)) return { ...result, tradeSkipped: `${this.config.asset} entry selector owns entries; legacy Shadow entry disabled.` };
        if (!fractalEntryModelEnabled()) {
          result.tradeSkipped = 'SHADOW_FRACTAL_ENTRY_MODEL_ENABLED is false.';
          return result;
        }
        if (manualTradeOverrideIsArmed(this.config.market)) {
          result.tradeSkipped = `An armed ${this.config.asset} manual entry/TP override has priority over Shadow entries.`;
          return result;
        }
        if (!this.autoTradeEnabled()) {
          result.tradeSkipped = `${this.config.asset} auto-trading is disabled by ${this.config.autoTradeEnv}.`;
          return result;
        }
        if (!this.executor) {
          result.tradeSkipped = `No dYdX executor is configured for ${this.config.asset}.`;
          return result;
        }
        if (
          state.lastTradeExecutedSignature === request.signature ||
          state.lastTradeAttemptedSignature === request.signature
        ) {
          result.tradeSkipped = `Duplicate ${this.config.asset} fractal entry signature.`;
          result.duplicate = true;
          return result;
        }

        const account = await this.executor.getAccountSnapshot([this.config.market]);
        const openPosition = existingPosition(account, this.config.market);
        if (openPosition) {
          result.tradeSkipped = `Existing ${this.config.market} position detected; fractal entry skipped.`;
          return result;
        }

        const plan = await this.getTradePlan(account, undefined, request.direction);
        const marketStatus = String(plan.marketInfo?.status || '').trim().toUpperCase();
        if (marketStatus && marketStatus !== 'ACTIVE') {
          result.tradeSkipped = `${this.config.market} is ${marketStatus}; no live order was submitted.`;
          return result;
        }
        if (
          !plan.activePlan ||
          plan.activePlan.direction !== request.direction ||
          plan.activePlan.status === 'invalid-stop' ||
          plan.activePlan.status === 'invalid-size' ||
          plan.activePlan.stop?.valid === false
        ) {
          result.tradeSkipped =
            plan.activePlan?.statusReason ||
            plan.activePlan?.stop?.reason ||
            'Fractal entry skipped because the shared SL/TP trade plan is invalid.';
          result.tradePlan = plan;
          return result;
        }

        const orderAlert = buildDecentraderOrderAlert(plan, request.signature);
        (orderAlert as any).strategy = `${this.config.strategyPrefix}_shadow_fractal_entry`;
        (orderAlert as any).fractal_entry = { ...request };
        await this.applyStatefulOrderCapacity(orderAlert, result);
        state.lastTradeAttemptedSignature = request.signature;
        state.lastTradeAttemptedAt = nowNlIso();
        result.tradePlan = plan;

        try {
          const placement = await this.executor.placeOrder(orderAlert);
          if (dydxTargetFailedAndFlattened(placement)) {
            result.tradeSkipped = placement.reason;
            result.tradePlacement = placement;
            return result;
          }
        } catch (error) {
          const partialPosition = await this.waitForExpectedPosition(request.direction);
          if (!partialPosition || directionForPosition(partialPosition) !== request.direction) throw error;
          const oraclePrice = finite(plan.marketInfo?.oraclePrice) || finite(plan.price);
          this.registerManagedPosition(
            state,
            request.signature,
            request.direction,
            partialPosition,
            oraclePrice,
            plan,
            orderAlert,
            'RECOVERED_AFTER_PARTIAL_EXECUTION'
          );
          result.tradePlaced = true;
          result.tradeRecovered = true;
          result.tradeWarning = error instanceof Error ? error.message : String(error);
          await this.syncManagedOrders(state, result);
          return result;
        }

        const placedPosition = await this.waitForExpectedPosition(request.direction);
        if (!placedPosition || directionForPosition(placedPosition) !== request.direction) {
          throw new Error(`dYdX did not report the requested ${this.config.market} ${request.direction} position.`);
        }
        const oraclePrice = finite(plan.marketInfo?.oraclePrice) || finite(plan.price);
        this.registerManagedPosition(
          state,
          request.signature,
          request.direction,
          placedPosition,
          oraclePrice,
          plan,
          orderAlert,
          'PLACED'
        );
        result.tradePlaced = true;
        console.log(`${this.config.asset} Shadow fractal entry placed:`, state.lastTradeDecision);
        return result;
      }));
    } catch (error) {
      result.tradeError = error instanceof Error ? error.message : String(error);
      console.error(`${this.config.asset} Shadow fractal entry failed:`, error);
      return result;
    }
  }

  async executeManualEntry(request: BtcManualEntryRequest): Promise<any> {
    const result: any = {
      model: 'MANUAL_OVERRIDE',
      market: this.config.market,
      direction: request.direction,
      signature: request.signature,
      tradePlaced: false
    };

    if (normalizedMarket(request.market) !== this.config.market) {
      return { ...result, tradeSkipped: `Manual entry market ${request.market} does not match ${this.config.market}.` };
    }

    try {
      return await this.coordinator.withState((state) => this.coordinator.exclusive(async () => {
        if (this.gapDailyEnabled() || !spotManualEntryEnabled(this.config.market)) return { ...result, tradeDeferred: true,
          tradeSkipped: `${this.config.asset} entry selector pauses manual entries; manual plan remains armed.` };
        if (['SUBMITTING', 'UNKNOWN'].includes(state.gapDailyEntry?.intent?.outcome || '')) return { ...result, tradeDeferred: true,
          tradeSkipped: `An earlier ${this.config.asset} automatic submission is uncertain; manual plan remains armed.` };
        if (!btcManualTradeOverrideEnabled()) {
          result.tradeSkipped = 'MANUAL_ENTRY_TP_OVERRIDE_ENABLED is false.';
          return result;
        }
        if (!this.autoTradeEnabled()) {
          result.tradeSkipped = `${this.config.asset} auto-trading is disabled by ${this.config.autoTradeEnv}.`;
          return result;
        }
        if (!this.executor) {
          result.tradeSkipped = `No dYdX executor is configured for ${this.config.asset}.`;
          return result;
        }
        if (state.lastTradeExecutedSignature === request.signature) {
          result.tradeSkipped = `Duplicate ${this.config.asset} manual override signature.`;
          result.duplicate = true;
          return result;
        }

        const account = await this.executor.getAccountSnapshot([this.config.market]);
        const openPosition = existingPosition(account, this.config.market);
        if (openPosition) {
          result.tradeSkipped = `Existing ${this.config.market} position detected; manual plan remains armed.`;
          result.tradeDeferred = true;
          return result;
        }
        if (state.lastTradeAttemptedSignature === request.signature && !request.recovery) {
          result.tradeSkipped = `Duplicate ${this.config.asset} manual override signature.`;
          result.duplicate = true;
          return result;
        }
        if (state.lastTradeAttemptedSignature === request.signature && request.recovery) {
          console.warn(`Retrying interrupted ${this.config.asset} manual entry after confirming the dYdX account is flat.`, {
            market: this.config.market,
            direction: request.direction,
            signature: request.signature
          });
        }

        let plan = await this.getTradePlan(account, undefined, request.direction);
        const marketStatus = String(plan.marketInfo?.status || '').trim().toUpperCase();
        if (marketStatus && marketStatus !== 'ACTIVE') {
          result.tradeSkipped = `${this.config.market} is ${marketStatus}; no live order was submitted.`;
          return result;
        }
        if (
          !plan.activePlan ||
          plan.activePlan.direction !== request.direction ||
          plan.activePlan.status === 'invalid-stop' ||
          plan.activePlan.status === 'invalid-size' ||
          plan.activePlan.stop?.valid === false
        ) {
          result.tradeSkipped =
            plan.activePlan?.statusReason ||
            plan.activePlan?.stop?.reason ||
            `Manual ${this.config.asset} entry skipped because the shared Williams SL/risk plan is invalid.`;
          result.tradePlan = plan;
          return result;
        }

        plan = withManualDydxBodyQuarterPlan(plan, request, this.config.asset);
        const orderAlert = buildDecentraderOrderAlert(plan, request.signature);
        const manualTpLocked = request.takeProfits.length > 0;
        if (manualTpLocked) {
          (orderAlert as any).take_profits = buildManualTakeProfitOrderLevels(
            request.direction,
            request.takeProfits,
            finite(plan.activePlan.sizing?.size),
            finite(plan.activePlan.sizing?.minimumOrderSize) || finite(plan.marketInfo?.stepSize),
            finite(plan.marketInfo?.oraclePrice) || finite(plan.price)
          );
        }
        (orderAlert as any).strategy = `${this.config.strategyPrefix}_manual_entry_tp_override`;
        (orderAlert as any).manual_entry_override = { ...request, manualTpLocked };
        (orderAlert as any).decentrader = {
          ...(orderAlert as any).decentrader,
          sizingStop: plan.activePlan.sizingStop,
          initialStopPolicy: plan.activePlan.initialStopPolicy,
          note: manualTpLocked
            ? `Manual ${this.config.asset} entry with locked TPs; dYdX fractal sizing, same-hour dYdX quarter-body initial SL and Williams trailing.`
            : `Manual ${this.config.asset} entry with map TPs; dYdX fractal sizing, same-hour dYdX quarter-body initial SL and Williams trailing.`
        };
        if (!spotManualEntryEnabled(this.config.market) || this.gapDailyEnabled()) return { ...result, tradeDeferred: true,
          tradeSkipped: `${this.config.asset} entry mode changed during preparation; manual plan remains armed.` };
        state.lastTradeAttemptedSignature = request.signature;
        state.lastTradeAttemptedAt = nowNlIso();
        result.tradePlan = plan;
        result.tradeAlert = {
          strategy: (orderAlert as any).strategy,
          market: orderAlert.market,
          desired_position: (orderAlert as any).desired_position,
          size: (orderAlert as any).size,
          static_sl: (orderAlert as any).static_sl,
          take_profits: (orderAlert as any).take_profits
        };

        let placedPosition: DydxOpenPosition | undefined;
        let outcome: 'PLACED' | 'RECOVERED_AFTER_PARTIAL_EXECUTION' = 'PLACED';
        try {
          const placement = await this.executor.placeOrder(orderAlert);
          if (dydxTargetFailedAndFlattened(placement)) {
            result.tradeSkipped = placement.reason;
            result.tradePlacement = placement;
            return result;
          }
          placedPosition = await this.waitForExpectedPosition(request.direction);
        } catch (error) {
          placedPosition = await this.waitForExpectedPosition(request.direction);
          if (!placedPosition || directionForPosition(placedPosition) !== request.direction) throw error;
          outcome = 'RECOVERED_AFTER_PARTIAL_EXECUTION';
          result.tradeRecovered = true;
          result.tradeWarning = error instanceof Error ? error.message : String(error);
        }
        if (!placedPosition || directionForPosition(placedPosition) !== request.direction) {
          throw new Error(`dYdX did not report the requested manual ${this.config.market} ${request.direction} position.`);
        }

        const oraclePrice = finite(plan.marketInfo?.oraclePrice) || finite(plan.price);
        this.registerManagedPosition(
          state,
          request.signature,
          request.direction,
          placedPosition,
          oraclePrice,
          plan,
          orderAlert,
          outcome,
          {
            model: 'MANUAL_OVERRIDE',
            takeProfitMode: manualTpLocked ? 'manual-locked' : 'dynamic',
            signal: request
          }
        );
        state.lastTradeDecision.initialStopPolicy = plan.activePlan.initialStopPolicy;
        result.tradePlaced = true;
        result.tradeDecision = state.lastTradeDecision;
        if (outcome === 'RECOVERED_AFTER_PARTIAL_EXECUTION') {
          await this.syncManagedOrders(state, result);
        }
        console.log(`${this.config.asset} manual entry/TP override placed:`, state.lastTradeDecision);
        return result;
      }));
    } catch (error) {
      if (error instanceof ManualStopCandlePendingError) return { ...result, tradeDeferred: true,
        tradePendingData: true, tradeSkipped: error.message };
      result.tradeError = error instanceof Error ? error.message : String(error);
      console.error(`${this.config.asset} manual entry/TP override failed:`, error);
      return result;
    }
  }

  async sendManualTriggerEmail(
    request: BtcManualEntryRequest,
    result: any
  ): Promise<{ sent: boolean; error?: string }> {
    if (result?.tradePlaced !== true) return { sent: false };
    const smtp = smtpSettingsFromEnv();
    if (!smtp) return { sent: false, error: 'SMTP is not configured.' };
    const decision = result?.tradeDecision || {};
    const outcome = result?.tradePlaced
      ? 'PLACED'
      : result?.tradeSkipped
        ? `SKIPPED: ${result.tradeSkipped}`
        : `ERROR: ${result?.tradeError || 'Unknown execution result'}`;
    const takeProfits = Array.isArray(decision.takeProfits)
      ? decision.takeProfits
      : Array.isArray(result?.tradeAlert?.take_profits)
        ? result.tradeAlert.take_profits
        : [];
    const tpLines = takeProfits.length
      ? takeProfits.map((level: any, index: number) => `TP${index + 1}: ${finite(level.price)} | size ${finite(level.size)}`)
      : ['TPs: dynamic liquidity-map ladder'];
    const body = [
      `${this.config.asset} MANUAL ${request.direction.toUpperCase()} TRIGGERED`,
      `Signal candle: ${btcManualTriggerTimestampNl(request.signalCandleStartedAt)}`,
      `Binance 1H close: ${request.signalClose}`,
      `Configured close trigger: ${request.direction === 'long' ? 'above' : 'below'} ${request.closeTrigger}`,
      `Order result: ${outcome}`,
      decision.entryPrice ? `dYdX entry: ${decision.entryPrice}` : '',
      decision.size ? `Position size: ${decision.size}` : '',
      decision.stop ? `${decision.initialStopPolicy?.mode === 'signal-body-quarter'
        ? 'Initial SL (dYdX body 25% from open)' : 'Williams SL'}: ${decision.stop}` : '',
      ...tpLines
    ].filter(Boolean).join('\n');
    const subject = btcManualTriggerEmailSubject(request);
    const email = await sendEmailBestEffort(smtp, subject, body, {
      kind: 'entry', market: request.market, signature: request.signature, outcome: 'PLACED'
    });
    console.log(`${this.config.asset} manual entry trigger email result:`, {
      subject,
      sent: email.sent,
      error: email.error,
      signature: request.signature
    });
    return email;
  }

  private async executeAlert(state: EthMonitorState, alert: GapAlert, signature: string, result: any): Promise<void> {
    return this.coordinator.exclusive(() => this.executeAlertExclusive(state, alert, signature, result));
  }

  private async executeAlertExclusive(state: EthMonitorState, alert: GapAlert, signature: string, result: any): Promise<void> {
    if (this.gapDailyEnabled() || spotEntryModeExplicit(this.config.market)) {
      result.tradeSkipped = `${this.config.asset} entry selector owns entries; legacy Delay entry disabled.`;
      return;
    }
    if (!delayEntryModelEnabled()) {
      result.tradeSkipped = 'DECENTRADER_DELAY_ENTRY_MODEL_ENABLED is false; Delay entries and entry emails are disabled.';
      return;
    }
    if (manualTradeOverrideIsArmed(this.config.market)) {
      result.tradeSkipped = `An armed ${this.config.asset} manual entry/TP override has priority over Delay entries.`;
      return;
    }
    if (!this.autoTradeEnabled()) {
      result.tradeSkipped = `${this.config.asset} V2 auto-trading is disabled.`;
      return;
    }
    if (!this.executor) {
      result.tradeSkipped = `No dYdX executor is configured for ${this.config.asset} V2.`;
      return;
    }
    if (state.lastTradeExecutedSignature === signature) {
      result.tradeSkipped = `Duplicate ${this.config.asset} V2 trade signature.`;
      return;
    }
    const direction = mapDirectionFromAlert(alert);
    if (!direction) {
      result.tradeSkipped = `Mixed ${this.config.asset} V2 intrusion has no trade direction.`;
      return;
    }
    const delayHours = (Date.now() - timestampMs(alert.timestamp)) / HOUR_MS;
    const maxDelayHours = numberEnv('DECENTRADER_INTRUSION_MAX_EXECUTION_DELAY_HOURS', 8);
    if (delayHours > maxDelayHours) {
      result.tradeSkipped = `${this.config.asset} V2 Delay ${delayHours.toFixed(2)}h exceeds ${maxDelayHours}h.`;
      return;
    }
    const account = await this.executor.getAccountSnapshot([this.config.market]);
    const openPosition = existingPosition(account, this.config.market);
    if (openPosition && directionForPosition(openPosition) === direction) {
      if (state.managedPosition) {
        result.tradeSkipped = `Existing ${this.config.market} ${direction} position detected; new intrusion skipped.`;
        return;
      }

      const recoveryPlan = await this.getTradePlan(account, alert);
      const recoveryAlert = buildDecentraderOrderAlert(recoveryPlan, signature);
      (recoveryAlert as any).strategy = this.config.strategyPrefix;
      await this.applyStatefulOrderCapacity(recoveryAlert, result);
      const recoveryOraclePrice = finite(recoveryPlan.marketInfo?.oraclePrice) || finite(recoveryPlan.price);
      this.registerManagedPosition(
        state,
        signature,
        direction,
        openPosition,
        recoveryOraclePrice,
        recoveryPlan,
        recoveryAlert,
        'ADOPTED'
      );
      result.tradePlaced = true;
      result.tradeRecovered = true;
      result.tradePlan = recoveryPlan;
      result.tradeDecision = state.lastTradeDecision;
      await this.syncManagedOrders(state, result);
      console.warn(`${this.config.asset} V2 adopted an existing matching position after an interrupted entry flow:`, state.lastTradeDecision);
      return;
    }
    if (state.lastTradeAttemptedSignature === signature) {
      result.tradeSkipped = `${this.config.asset} V2 live execution was already attempted for this intrusion; duplicate re-entry blocked.`;
      return;
    }
    const plan = await this.getTradePlan(account, alert);
    const marketStatus = String(plan.marketInfo?.status || '').trim().toUpperCase();
    if (marketStatus && marketStatus !== 'ACTIVE') {
      result.tradeSkipped = `${this.config.market} is ${marketStatus}; no live order was submitted.`;
      return;
    }
    const oraclePrice = finite(plan.marketInfo?.oraclePrice) || finite(plan.price);
    const drift = Math.abs(oraclePrice - alert.price) / Math.max(1, alert.price);
    const maxDrift = fractionEnv('DECENTRADER_INTRUSION_MAX_PRICE_DRIFT_PCT', 0.04);
    if (drift > maxDrift) {
      result.tradeSkipped = `${this.config.asset} price drift ${(drift * 100).toFixed(2)}% exceeds ${(maxDrift * 100).toFixed(2)}%.`;
      return;
    }
    const orderAlert = buildDecentraderOrderAlert(plan, signature);
    (orderAlert as any).strategy = this.config.strategyPrefix;
    await this.applyStatefulOrderCapacity(orderAlert, result);
    state.lastTradeAttemptedSignature = signature;
    state.lastTradeAttemptedAt = nowNlIso();
    try {
      const placement = await this.executor.placeOrder(orderAlert);
      if (dydxTargetFailedAndFlattened(placement)) {
        result.tradeSkipped = placement.reason;
        result.tradePlacement = placement;
        return;
      }
    } catch (error) {
      const partialPosition = await this.waitForExpectedPosition(direction);
      if (!partialPosition || directionForPosition(partialPosition) !== direction) throw error;

      this.registerManagedPosition(
        state,
        signature,
        direction,
        partialPosition,
        oraclePrice,
        plan,
        orderAlert,
        'RECOVERED_AFTER_PARTIAL_EXECUTION'
      );
      result.tradePlaced = true;
      result.tradeRecovered = true;
      result.tradeWarning = error instanceof Error ? error.message : String(error);
      result.tradePlan = plan;
      result.tradeDecision = state.lastTradeDecision;
      await this.syncManagedOrders(state, result);
      console.warn(`${this.config.asset} V2 recovered a position after partial dYdX order execution:`, {
        decision: state.lastTradeDecision,
        warning: result.tradeWarning
      });
      return;
    }
    const placedPosition = await this.waitForExpectedPosition(direction);
    if (!placedPosition || directionForPosition(placedPosition) !== direction) {
      throw new Error(`dYdX did not report the requested ${this.config.market} ${direction} position after execution.`);
    }
    this.registerManagedPosition(state, signature, direction, placedPosition, oraclePrice, plan, orderAlert, 'PLACED');
    result.tradePlaced = true;
    result.tradePlan = plan;
    result.tradeDecision = state.lastTradeDecision;
    console.log(`${this.config.asset} V2 filtered intrusion trade placed:`, state.lastTradeDecision);
  }

  private async waitForExpectedPosition(direction: TradePlanDirection): Promise<DydxOpenPosition | undefined> {
    if (!this.executor) return undefined;

    const timeoutSeconds = positiveIntegerEnv(
      'DYDX_V4_ENTRY_CONFIRMATION_TIMEOUT_SECONDS',
      90,
      5,
      300
    );
    const pollMs = 2_000;
    const deadline = Date.now() + timeoutSeconds * 1_000;

    do {
      const snapshot = await this.executor.getAccountSnapshot([this.config.market]);
      const position = existingPosition(snapshot, this.config.market);
      if (position && directionForPosition(position) === direction) return position;
      await new Promise((resolve) => setTimeout(resolve, pollMs));
    } while (Date.now() < deadline);

    return undefined;
  }

  private async recoverUnmanagedFilteredPosition(state: EthMonitorState, payload: any, result: any): Promise<void> {
    const uncertainGapDailyEntry = ['SUBMITTING', 'UNKNOWN'].includes(state.gapDailyEntry?.intent?.outcome || '');
    if (this.gapDailyEnabled() || spotEntryModeExplicit(this.config.market) || uncertainGapDailyEntry || !delayEntryModelEnabled() || !this.executor || !this.autoTradeEnabled() || state.managedPosition) return;

    const account = await this.executor.getAccountSnapshot([this.config.market]);
    const position = existingPosition(account, this.config.market);
    if (!position) return;

    const positionDirection = directionForPosition(position);
    const filteredSignatures = new Set(state.filteredSentSignatures || []);
    if (!filteredSignatures.size) return;

    const firstTimestamp = String(payload?.frames?.[0]?.t || '');
    const historicalAlerts = reconstructReplicaIntrusions(payload, firstTimestamp).alerts;
    const candidate = historicalAlerts
      .slice()
      .reverse()
      .find((alert) => {
        const signature = signatureForAlert(alert, this.config.market);
        return filteredSignatures.has(signature) && mapDirectionFromAlert(alert) === positionDirection;
      });
    if (!candidate) return;

    const signature = signatureForAlert(candidate, this.config.market);
    const maxDelayHours = numberEnv('DECENTRADER_INTRUSION_MAX_EXECUTION_DELAY_HOURS', 8);
    const ageHours = (Date.now() - timestampMs(candidate.timestamp)) / HOUR_MS;
    if (ageHours > maxDelayHours) return;

    await this.executeAlert(state, candidate, signature, result);
    if (result.tradeRecovered) {
      console.warn(`${this.config.asset} V2 recovered persisted filtered execution state:`, {
        market: this.config.market,
        signature,
        direction: positionDirection,
        positionSize: position.size,
        ageHours
      });
    }
  }

  private async syncManagedOrders(
    state: EthMonitorState,
    result: any,
    options: { stopOnly?: boolean; skipStop?: boolean; preparedPlan?: any } = {}
  ): Promise<void> {
    const executor = this.executor;
    const managed = state.managedPosition;
    if (!executor || !managed) return;
    const account = await executor.getAccountSnapshot([this.config.market]);
    const position = existingPosition(account, this.config.market);
    if (!position) {
      await executor.placeOrder(managedExit(buildDecentraderFlatCleanupAlert(this.config.market, managed)));
      delete state.managedPosition;
      result.managedOrderSync = { outcome: 'FLAT_CLEANED_UP', market: this.config.market };
      return;
    }
    const direction = directionForPosition(position);
    const grew = Math.abs(position.size) > managed.initialSize + 1e-9;
    const entryMismatch = Boolean(
      managed.entryPrice && position.entryPrice &&
      Math.abs(position.entryPrice - managed.entryPrice) / managed.entryPrice > 0.005
    );
    if (direction !== managed.direction || grew || entryMismatch) {
      result.managedOrderSync = { outcome: 'SKIPPED', reason: `${this.config.asset} position no longer matches the monitor-owned entry.` };
      return;
    }
    const marketInfo = account.markets[this.config.market];
    const currentPrice = finite(marketInfo?.oraclePrice);
    if (!(currentPrice > 0)) throw new Error(`No current dYdX price for ${this.config.market} stop management.`);
    const stopPlan = { market: this.config.market, marketInfo, price: currentPrice };
    if (options.skipStop && (direction === 'long' ? currentPrice <= managed.currentStop : currentPrice >= managed.currentStop)) {
      result.dynamicTpSync = { outcome: 'SKIPPED', reason: 'Stop breached; awaiting protective management.' };
      return;
    }
    // Protective orders must not depend on the map, TP capacity or TP submissions.
    if (!options.skipStop) await this.syncManagedStop(state, result, position, stopPlan);
    if (!state.managedPosition || result.dynamicSlSync?.outcome === 'FLATTENED_AFTER_STOP_BREACH') return;
    const confirmedStopOutcomes = managed.takeProfitMode === 'trailing-only'
      ? ['UPDATED', 'UNCHANGED', 'UNCHANGED_WITH_DUPLICATES', 'TIGHTER_STOP_RETAINED']
      : ['UPDATED', 'UNCHANGED', 'READY'];
    if (confirmedStopOutcomes.includes(result.dynamicSlSync?.outcome)) {
      result.lastSuccessfulStopCheckAt = nowNlIso();
    }
    if (options.stopOnly) return;
    if (managed.takeProfitMode === 'trailing-only') {
      result.dynamicTpSync = { outcome: 'DISABLED', reason: 'This position is managed by initial SL and trailing only.' };
      return;
    }
    if (boolEnv('DECENTRADER_DYNAMIC_TP_ENABLED', true) && executor.syncTakeProfits) {
      if (managed.takeProfitMode === 'manual-locked') {
        result.dynamicTpSync = {
          outcome: 'LOCKED',
          reason: 'Manual take-profit ladder remains fixed for this position.',
          takeProfits: managed.takeProfits || []
        };
        return;
      }
      try {
        const plan = options.preparedPlan || await this.getTradePlan(account);
        plan.marketInfo = marketInfo;
        result.tradePlan = plan;
        const tpAlert = buildDecentraderDynamicTpAlert(plan, position);
        (tpAlert as any).strategy = `${this.config.strategyPrefix}_dynamic_tps`;
        await this.applyStatefulOrderCapacity(tpAlert, result);
        const directionalPlan = plan?.plans?.[direction];
        const minimumOrderSize =
          finite(directionalPlan?.sizing?.minimumOrderSize) ||
          finite(plan?.marketInfo?.stepSize);
        const stabilized = stabilizeManagedTakeProfits(
          managed,
          (tpAlert as any).take_profits || [],
          Math.abs(finite(position.size)),
          nowNlIso(),
          Array.isArray(state.lastTradeDecision?.takeProfits)
            ? state.lastTradeDecision.takeProfits
            : [],
          minimumOrderSize,
          { currentPrice: finite(plan.marketInfo?.oraclePrice) || finite(plan.price) }
        );
        (tpAlert as any).take_profits = stabilized.takeProfits;
        if (stabilized.takeProfits.length) {
          result.dynamicTpSync = await executor.syncTakeProfits(tpAlert);
          result.dynamicTpSync = {
            ...result.dynamicTpSync,
            tp1Lifecycle: stabilized.lifecycle || null,
            tpRatchetLifecycle: stabilized.ratchetLifecycle,
            tp1ConsumedNow: stabilized.consumedNow,
            takeProfits: stabilized.takeProfits
          };
        }
      } catch (error) {
        result.dynamicTpSync = { outcome: 'ERROR', reason: error instanceof Error ? error.message : String(error) };
        console.warn(`${this.config.asset} V2 TP sync failed after stop management:`, result.dynamicTpSync);
      }
    }
  }

  private async syncManagedStop(state: EthMonitorState, result: any, position: DydxOpenPosition, plan: any): Promise<void> {
    const executor = this.executor!;
    const managed = state.managedPosition!;
    const direction = directionForPosition(position);
    const syncStop = (alert: AlertObject) => managed.takeProfitMode === 'trailing-only'
      ? executor.syncTrailingStop!(alert, { requireVisibleReplacement: true })
      : executor.syncTrailingStop!(alert);
    if (!boolEnv('DECENTRADER_DYNAMIC_SL_ENABLED', true)) {
      result.dynamicSlSync = { outcome: 'DISABLED' };
      return;
    }
    if (!executor.syncTrailingStop || !(managed.currentStop > 0)) {
      throw new Error(`Cannot manage ${this.config.market} protection: missing stop or stop executor.`);
    }
    const currentPrice = finite(plan.marketInfo?.oraclePrice) || finite(plan.price);
    const breached = direction === 'long'
      ? currentPrice <= finite(managed.currentStop)
      : currentPrice >= finite(managed.currentStop);
    if (breached) {
      await executor.placeOrder(managedExit(buildDecentraderStopBreachFlatAlert(this.config.market, currentPrice, position, managed.currentStop)));
      const after = await executor.getAccountSnapshot([this.config.market]);
      if (!existingPosition(after, this.config.market)) delete state.managedPosition;
      result.dynamicSlSync = { outcome: 'FLATTENED_AFTER_STOP_BREACH', currentPrice, stop: managed.currentStop, remainingPosition: existingPosition(after, this.config.market) || null };
      return;
    }
    if (this.intrusionTrail(state)) {
      await this.syncIntrusionStop(state, result, position, plan);
      return;
    }
    const rows = dydxHourlyCandlesToFractalRows(
      await fetchDydxHourlyCandlesForMarket(this.config.market)
    );
    const observedAt = Date.now();
    const expectedClose = Math.floor(observedAt / HOUR_MS) * HOUR_MS;
    const latestStart = Date.parse(rows[rows.length - 1]?.timestamp || '');
    const readThrough = latestStart + HOUR_MS;
    result.trailingCandle = { source: 'dydx-1h', observedAt: new Date(observedAt).toISOString(),
      startedAt: Number.isFinite(latestStart) ? new Date(latestStart).toISOString() : null,
      closedAt: Number.isFinite(readThrough) ? new Date(readThrough).toISOString() : null,
      expectedClosedAt: new Date(expectedClose).toISOString(),
      pending: !Number.isFinite(readThrough) || readThrough < expectedClose };
    const fractalDelay = Math.max(0, Math.min(10, Math.floor(numberEnv(
      'DECENTRADER_DYNAMIC_SL_FRACTAL_DELAY',
      numberEnv('DECENTRADER_TRAIL_FRACTAL_DELAY', 0)
    ))));
    // Existing V2 positions may still carry a pre-dYdX or OHLC4 pivot anchor.
    const needsDydxFractalRebase =
      managed.currentStopFractalCandleSource !== 'dydx-1h' ||
      managed.currentStopFractalSource === 'ohlc4';
    const candidate = buildFractalStop(
      rows,
      rows.length - 1,
      direction,
      currentPrice,
      needsDydxFractalRebase
        ? {
            fractalDelay,
            enforceMinDistance: false,
            missingReason: `Waiting for a confirmed dYdX fractal before rebasing the legacy ${this.config.asset} trailing stop.`
          }
        : {
            afterFractalIndex: managed.currentStopFractalIndex,
            afterFractalTimestamp: managed.currentStopFractalTimestamp,
            fractalDelay,
            enforceMinDistance: false,
            missingReason: `Waiting for ${fractalDelay + 1} confirmed newer ${this.config.asset} fractal(s).`
          }
    );
    const candidateStop = finite(candidate.price);
    const correctSide = candidateStop > 0 && (direction === 'long' ? candidateStop < currentPrice : candidateStop > currentPrice);
    const improves = needsDydxFractalRebase || (direction === 'long'
      ? candidateStop > managed.currentStop
      : candidateStop < managed.currentStop);
    if (!candidate.valid || !correctSide || !improves) {
      const coverageSyncEnabled = boolEnv('DECENTRADER_DYNAMIC_SL_COVERAGE_SYNC_ENABLED', true);
      if (!coverageSyncEnabled) {
        result.dynamicSlSync = {
          outcome: 'UNCHANGED',
          currentStop: managed.currentStop,
          candidateStop: candidateStop || null,
          needsDydxFractalRebase,
          fractalDelay,
          coverageSyncEnabled: false
        };
        return;
      }

      const coverageAlert = buildDecentraderDynamicSlAlert(plan, position, managed.currentStop);
      (coverageAlert as any).strategy = `${this.config.strategyPrefix}_dynamic_sl_coverage`;
      const coverageSync = await syncStop(coverageAlert);
      result.dynamicSlSync = {
        ...coverageSync,
        currentStop: managed.currentStop,
        candidateStop: candidateStop || null,
        needsDydxFractalRebase,
        fractalDelay,
        coverageSyncEnabled: true
      };
      if (coverageSync?.outcome === 'UPDATED') managed.currentStopUpdatedAt = nowNlIso();
      return;
    }
    if (!boolEnv('DECENTRADER_DYNAMIC_SL_LIVE_UPDATES_ENABLED', false)) {
      result.dynamicSlSync = {
        outcome: 'READY',
        currentStop: managed.currentStop,
        candidateStop,
        needsDydxFractalRebase
      };
      return;
    }
    const slAlert = buildDecentraderDynamicSlAlert(plan, position, candidateStop, candidate);
    (slAlert as any).strategy = `${this.config.strategyPrefix}_dynamic_sl`;
    const sync = await syncStop(slAlert);
    result.dynamicSlSync = { ...sync, needsDydxFractalRebase };
    if ((managed.takeProfitMode !== 'trailing-only' || sync?.verified !== false) &&
        (sync?.outcome === 'UPDATED' || sync?.outcome === 'UNCHANGED' ||
          (managed.takeProfitMode === 'trailing-only' && sync?.outcome === 'UNCHANGED_WITH_DUPLICATES'))) {
      managed.currentStop = candidateStop;
      managed.currentStopUpdatedAt = nowNlIso();
      managed.currentStopFractalIndex = candidate.fractal?.index;
      managed.currentStopFractalTimestamp = candidate.fractal?.timestamp;
      managed.currentStopFractalPrice = candidate.fractal?.price;
      managed.currentStopFractalSource = candidate.fractal?.source;
      managed.currentStopFractalCandleSource = 'dydx-1h';
    }
  }

  private async syncIntrusionStop(state: EthMonitorState, result: any, position: DydxOpenPosition, plan: any): Promise<void> {
    const managed = state.managedPosition!;
    const trail = managed.intrusionTrail!;
    const direction = managed.direction, currentPrice = finite(plan.marketInfo?.oraclePrice) || finite(plan.price);
    const liveTrail = boolEnv('DECENTRADER_DYNAMIC_SL_LIVE_UPDATES_ENABLED', false);
    const sync = (price: number, stop?: ReturnType<typeof buildFractalStop>) => this.executor!.syncTrailingStop!(
      buildDecentraderDynamicSlAlert(plan, position, price, stop), { requireVisibleReplacement: true });
    const favorable = (price: number) => direction === 'long'
      ? price > finite(managed.currentStop) && price < currentPrice
      : price < finite(managed.currentStop) && price > currentPrice;

    const gate = trail.lastIntrusionClosedAt;
    let gateStatus = gate ? 'YELLOW_EVALUATED' : 'AWAITING_FIRST_YELLOW';
    result.trailingCandle = { source: 'dydx-1h', required: false, pending: false, gatedBy: 'same-direction-intrusion' };
    if (liveTrail && !trail.pending && gate && gate > trail.entryClosedAt && gate > (trail.evaluatedIntrusionClosedAt ?? 0)) {
      const rows = dydxHourlyCandlesToFractalRows(await fetchDydxHourlyCandlesForMarket(this.config.market).catch(error => {
        result.intrusionTrailReadError = error instanceof Error ? error.message : String(error);
        return undefined;
      }));
      const frame = rows.findIndex(row => Date.parse(row.timestamp) === (gate - 3600) * 1000);
      const readThrough = frame >= 0 ? gate * 1000 : Date.parse(rows.at(-1)?.timestamp || '') + HOUR_MS;
      result.trailingCandle = { source: 'dydx-1h', required: true, gatedBy: 'same-direction-intrusion',
        observedAt: new Date().toISOString(), expectedClosedAt: new Date(gate * 1000).toISOString(),
        closedAt: Number.isFinite(readThrough) ? new Date(readThrough).toISOString() : null, pending: frame < 0 };
      if (frame >= 0) {
        // Freeze confirmation at the intrusion close, including during retries and after restart.
        const stopRows = contiguousDydxTail(rows, frame);
        const candidate = buildFractalStop(stopRows, stopRows.length - 1, direction, finite(stopRows.at(-1)?.closeRef), { enforceMinDistance: false });
        trail.evaluatedIntrusionClosedAt = gate;
        if (candidate.valid && candidate.fractal?.source === (direction === 'long' ? 'lowRef' : 'highRef') && favorable(finite(candidate.price))) {
          trail.pending = { intrusionClosedAt: gate, stop: candidate };
        } else gateStatus = 'YELLOW_NO_BETTER_CONFIRMED_FRACTAL';
        writeState(state, this.config);
      } else {
        gateStatus = 'AWAITING_YELLOW_DYDX_CANDLE';
      }
    }

    const candidate = trail.pending?.stop;
    if (liveTrail && candidate && favorable(finite(candidate.price))) {
      const stop = finite(candidate.price);
      const response = await sync(stop, candidate);
      result.dynamicSlSync = response;
      if (response?.verified !== false && ['UPDATED', 'UNCHANGED', 'UNCHANGED_WITH_DUPLICATES'].includes(response?.outcome)) {
        managed.currentStop = stop;
        managed.currentStopUpdatedAt = nowNlIso();
        managed.currentStopFractalIndex = candidate.fractal?.index;
        managed.currentStopFractalTimestamp = candidate.fractal?.timestamp;
        managed.currentStopFractalPrice = candidate.fractal?.price;
        managed.currentStopFractalSource = candidate.fractal?.source;
        managed.currentStopFractalCandleSource = 'dydx-1h';
        delete trail.pending;
        gateStatus = 'YELLOW_STOP_VERIFIED';
      } else if (response?.outcome === 'TIGHTER_STOP_RETAINED') {
        delete trail.pending;
        gateStatus = 'TIGHTER_STOP_RETAINED';
      } else gateStatus = 'YELLOW_STOP_PENDING';
    } else {
      if (liveTrail && candidate) {
        delete trail.pending;
        gateStatus = 'YELLOW_STOP_NO_LONGER_VALID';
      }
      result.dynamicSlSync = await sync(finite(managed.currentStop));
    }
    result.intrusionTrail = { outcome: liveTrail ? gateStatus : 'TRAIL_UPDATES_DISABLED', lastIntrusionClosedAt: gate, currentStop: managed.currentStop };
  }

  async check(): Promise<any> {
    if (this.running) return this.lastResult;
    this.running = true;
    this.lastStartedAt = nowNlIso();
    try {
      return await this.coordinator.withState((state) => this.checkWithState(state));
    } finally {
      this.running = false;
      // SMTP is not part of the entry/stop critical path or position lock.
      void this.flushPurpleTriggerEmails();
    }
  }

  private async checkWithState(state: EthMonitorState): Promise<any> {
    const result: any = {
      ok: true,
      market: this.config.market,
      alerts: [],
      emailSentCount: 0,
      tradePlaced: false
    };
    try {
      this.entryContinuity?.heartbeat();
      const activation = this.entryContinuity?.activation();
      if (this.gapDailyEnabled() && activation) {
        const entry = state.gapDailyEntry ||= {};
        if (entry.activatedAt !== activation) {
          entry.activatedAt = activation;
          entry.decision = { outcome: 'ARMED', at: activation, continuity: this.entryContinuity!.snapshot().reason };
          writeState(state, this.config);
        }
      }
      if (this.config.refreshLatestClosedHour) {
        result.publicV2Refreshed = await this.collector.refreshForLatestClosedHour();
      }
      const payload = await this.collector.getPayload();
      await this.checkIntrusionTrail(state, payload, result);
      await this.checkGapDailyEntry(state, payload, result);
      // Notify after entry/protection, without waiting for slower research panels.
      void this.flushPurpleTriggerEmails();
      if (!this.archiveSeeded) {
        this.archiveSeeded = true;
        void archiveIntrusionEvidence(this.collector.observationArchive(),
          [...(state.benchmarkRecords || []), ...(state.delayRecords || [])], true)
          .catch(() => { this.archiveSeeded = false; });
      }
      const frames = payload.frames || [];
      const latestTimestamp = String(frames[frames.length - 1]?.t || '');
      if (this.config.informationalOnly && !state.historyBackfilledAt && frames.length > 1) {
        const historical = reconstructReplicaIntrusions(payload, String(frames[0]?.t || '')).alerts
          .filter((alert) => alert.timestamp !== latestTimestamp);
        for (const alert of historical) {
          this.addBenchmark(state, alert, signatureForAlert(alert, this.config.market), {
            tradeOutcome: 'HISTORICAL OBSERVATION'
          });
        }
        result.historyBackfilled = historical.length;
        state.historyBackfilledAt = nowNlIso();
      }
      if (!state.lastDataTimestamp) {
        state.lastDataTimestamp = String(frames[Math.max(0, frames.length - 2)]?.t || latestTimestamp);
        result.initializedAtLatestFrame = latestTimestamp;
      }
      {
        const reconstructed = reconstructReplicaIntrusions(payload, state.lastDataTimestamp);
        result.alerts = reconstructed.alerts;
        const smtp = informationalEmailsEnabled() ? smtpSettingsFromEnv() : undefined;
        const delayModelEnabled = delayEntryModelEnabled() && !spotEntryModeExplicit(this.config.market);
        const regularIntrusionEmailEnabled = decentraderRegularIntrusionEmailEnabled();
        const informationalEmailEnabled = informationalEmailsEnabled() && this.config.informationalEmailEnv
          ? boolEnv(this.config.informationalEmailEnv, false)
          : false;
        state.pendingAlerts = state.pendingAlerts || {};
        const normalSent = new Set(state.normalSentSignatures || []);
        const filteredSent = new Set(state.filteredSentSignatures || []);

        for (const alert of reconstructed.alerts) {
          const signature = signatureForAlert(alert, this.config.market);
          if (!state.pendingAlerts[signature]) {
            state.pendingAlerts[signature] = { alert, firstObservedAt: nowNlIso() };
            this.addBenchmark(state, alert, signature, {});
          }
        }

        let intrusionCandles: any[] | undefined;
        const filterEnabled = boolEnv('DECENTRADER_INTRUSION_CANDLE_FILTER_ENABLED', false);
        for (const [signature, pending] of Object.entries(state.pendingAlerts)) {
          const currentFrameIndex = frames.findIndex((frame: any) => String(frame.t) === pending.alert.timestamp);
          const alert = currentFrameIndex >= 0
            ? { ...pending.alert, frameIndex: currentFrameIndex }
            : pending.alert;
          pending.alert = alert;
          const rawEmailEnabled = this.config.informationalOnly
            ? informationalEmailEnabled
            : delayModelEnabled && regularIntrusionEmailEnabled;
          if (!normalSent.has(signature) && rawEmailEnabled && smtp) {
            const sent = await sendEmailBestEffort(
              smtp,
              `${this.config.asset} ${sideCounts(alert)} | ${alert.timestampNl}`,
              rawAlertBody(alert, this.config.asset, this.config.symbol)
            );
            if (sent.sent) {
              pending.normalSmtpSentAt = nowNlIso();
              normalSent.add(signature);
              this.addDelayRecord(state, alert, signature, 'normal', pending.normalSmtpSentAt);
              result.emailSentCount += 1;
            } else {
              result.emailErrors = [...(result.emailErrors || []), {
                signature,
                error: sent.error || 'SMTP send failed.'
              }];
            }
          }
          if (this.config.informationalOnly) {
            const waitingForEmailRetry = informationalEmailEnabled && !normalSent.has(signature);
            if (!waitingForEmailRetry) delete state.pendingAlerts[signature];
            continue;
          }
          if (filterEnabled && (!regularIntrusionEmailEnabled || !delayModelEnabled) && !pending.normalSmtpSentAt) {
            // Keep a stable Delay cutoff while suppressing the raw intrusion
            // email. Only a passing FILTERED alert is delivered.
            pending.normalSmtpSentAt = nowNlIso();
            console.log(`${this.config.asset} V2 regular intrusion email suppressed; Delay cutoff fixed internally:`, {
              signature,
              timestamp: alert.timestamp,
              timestampNl: alert.timestampNl,
              delayCutoffAt: pending.normalSmtpSentAt
            });
          }
          if (!filterEnabled) {
            if (intrusionIqTradeFilterEnabled()) {
              result.tradeSkipped = 'Trade blocked: IQ-gated entries require DECENTRADER_INTRUSION_CANDLE_FILTER_ENABLED=true and a passing FILTERED IQ STRONG alert.';
              console.log(`${this.config.asset} IQ trade filter blocked unfiltered entry:`, {
                signature,
                timestamp: alert.timestamp,
                timestampNl: alert.timestampNl,
                reason: result.tradeSkipped
              });
              delete state.pendingAlerts[signature];
              this.addBenchmark(state, alert, signature, { tradeOutcome: result.tradeSkipped });
              continue;
            }
            await this.executeAlert(state, alert, signature, result);
            delete state.pendingAlerts[signature];
            this.addBenchmark(state, alert, signature, { tradeOutcome: result.tradePlaced ? 'PLACED' : result.tradeSkipped || 'SKIPPED' });
            continue;
          }
          if (!pending.normalSmtpSentAt) continue;
          if (!intrusionCandles) {
            intrusionCandles = await fetchBinanceFuturesHourlyCandlesForSymbol(
              this.config.symbol,
              String(frames[0]?.t || alert.timestamp)
            );
          }
          const review = intrusionCandleReview(
            replicaRows(payload),
            alert,
            true,
            intrusionCandles,
            pending.normalSmtpSentAt,
            boolEnv('DECENTRADER_INTRUSION_VOLUME_DELTA_ENABLED', true)
          );
          const storedBenchmark = (state.benchmarkRecords || []).find((record) => record.signature === signature);
          const causalCoinGlass = storedBenchmark?.coinGlass || coinGlassBenchmark(alert, this.config.coinGlass);
          const impulseQuality = await this.impulseQuality(alert, review, causalCoinGlass);
          const impulseTradeGate = intrusionIqTradeDecision(impulseQuality, review.status === 'PASS');
          let forwardHurdle: IntrusionForwardHurdle | undefined;
          if (review.status !== 'PENDING') {
            const closedPrices = Array.isArray(review.candleCloses)
              ? review.candleCloses.map(Number).filter(Number.isFinite)
              : [];
            forwardHurdle = await evaluateIntrusionForwardHurdle({
              symbol: this.config.symbol,
              direction: mapDirectionFromAlert(alert),
              referencePrice: closedPrices[closedPrices.length - 1] || Number(alert.price),
              review,
              coinGlassSnapshot: this.config.coinGlass?.snapshot(),
              dataCutoffAt: String(review.delayCutoffAt || nowNlIso())
            });
          }
          if (review.status !== 'PENDING') {
            try {
              recordIntrusionTheList({
                market: this.config.market,
                symbol: this.config.symbol,
                asset: this.config.asset,
                alertTimestamp: alert.timestamp,
                timestampNl: alert.timestampNl,
                direction: mapDirectionFromAlert(alert),
                delayCutoffAt: String(review.delayCutoffAt || nowNlIso()),
                filteredStatus: review.status,
                impulseQuality,
                forwardHurdle,
                candleReview: review,
                coinGlass: causalCoinGlass
              });
            } catch (error) {
              console.warn(`${this.config.asset} intrusion could not be persisted to The List.`, {
                signature,
                error: error instanceof Error ? error.message : String(error)
              });
            }
          }
          this.addBenchmark(state, alert, signature, {
            filtered: review.status === 'PASS',
            candleReview: review,
            coinGlass: causalCoinGlass,
            impulseQuality,
            impulseTradeGate,
            forwardHurdle
          });
          if (review.status === 'PENDING') continue;
          if (review.status === 'PASS') {
            if (delayModelEnabled && !filteredSent.has(signature) && smtp) {
              const sent = await sendEmailBestEffort(
                smtp,
                `FILTERED ${this.config.asset} ${sideCounts(alert)} | ${forwardHurdle?.headline || 'HURDLE DATA GAP'} | ${impulseQuality.headline} | ${alert.timestampNl}`,
                `${filteredAlertBody(alert, this.config.symbol, review).replace(
                  /^FILTERED Decentrader/,
                  `FILTERED ${this.config.asset} Public Perp V2`
                )}\n\nIQ trade gate: ${impulseTradeGate.allowed ? 'ALLOWED' : 'BLOCKED'} - ${impulseTradeGate.reason}\n\n${forwardHurdle ? forwardHurdleBody(forwardHurdle) : 'Forward hurdle scan unavailable.'}`
              );
              if (sent.sent) {
                const sentAt = nowNlIso();
                filteredSent.add(signature);
                this.addDelayRecord(state, alert, signature, 'filtered', sentAt);
                result.emailSentCount += 1;
              }
            }
            if (!impulseTradeGate.allowed) {
              result.tradeSkipped = impulseTradeGate.reason;
              console.log(`${this.config.asset} IQ trade filter blocked entry:`, {
                signature,
                timestamp: alert.timestamp,
                timestampNl: alert.timestampNl,
                impulseQuality,
                impulseTradeGate
              });
              this.addBenchmark(state, alert, signature, {
                filtered: true,
                candleReview: review,
                coinGlass: causalCoinGlass,
                impulseQuality,
                impulseTradeGate,
                forwardHurdle,
                tradeOutcome: result.tradeSkipped
              });
              delete state.pendingAlerts[signature];
              continue;
            }
            await this.executeAlert(state, alert, signature, result);
            this.addBenchmark(state, alert, signature, {
              filtered: true,
              candleReview: review,
              coinGlass: causalCoinGlass,
              impulseQuality,
              impulseTradeGate,
              forwardHurdle,
              tradeOutcome: result.tradePlaced ? 'PLACED' : result.tradeSkipped || 'SKIPPED'
            });
          }
          delete state.pendingAlerts[signature];
        }
        state.normalSentSignatures = trimList([...normalSent]);
        state.filteredSentSignatures = trimList([...filteredSent]);
        state.lastDataTimestamp = latestTimestamp;
      }
      if (!state.managedPosition && !result.tradePlaced) {
        await this.recoverUnmanagedFilteredPosition(state, payload, result);
      }
      result.pendingAlertCount = Object.keys(state.pendingAlerts || {}).length;
      this.lastResult = result;
      return result;
    } catch (error) {
      result.ok = false;
      result.error = error instanceof Error ? error.message : String(error);
      this.lastResult = result;
      console.error(`${this.config.asset} Public Perp V2 intrusion monitor failed:`, error);
      return result;
    } finally {
      state.lastCheckedAt = nowNlIso();
      this.lastFinishedAt = nowNlIso();
      this.running = false;
    }
  }

  stop(): void {
    this.btcSpotCloseShadow?.stop();
    this.entryContinuity?.stop();
    this.gapDailyRecoveryActive = false;
    if (this.gapDailyRecoveryTimer) clearTimeout(this.gapDailyRecoveryTimer);
    this.gapDailyRecoveryTimer = undefined;
    this.clearStopCoverageTimer();
    this.stopCoverage = undefined;
    this.stopCoverageSignature = undefined;
    this.closedHourChecksActive = false;
    if (this.closedHourTimer) clearTimeout(this.closedHourTimer);
    this.closedHourTimer = undefined;
    this.managementClosedHourActive = false;
    if (this.managementClosedHourTimer) clearTimeout(this.managementClosedHourTimer);
    this.managementClosedHourTimer = undefined;
    this.nextManagementCloseCheckAt = undefined;
    if (this.initialTimer) clearTimeout(this.initialTimer);
    if (this.interval) clearInterval(this.interval);
    if (this.managementInterval) clearInterval(this.managementInterval);
    this.initialTimer = this.interval = this.managementInterval = undefined;
  }

  async checkManagedPosition(): Promise<any> {
    if (this.managementPromise) return this.managementPromise;
    this.managementPromise = this.coordinator.exclusive(() => this.coordinator.withState(async (state) => {
      const result: any = { running: true, lastStartedAt: nowNlIso(), trailingCandle: undefined };
      this.managementStatus = { ...this.managementStatus, ...result, error: undefined };
      try {
        await this.recoverGapDailyIntent(state, result);
        await this.syncManagedOrders(state, result, { stopOnly: true });
        result.ok = result.dynamicTpSync?.outcome !== 'ERROR' &&
          (state.managedPosition?.takeProfitMode !== 'trailing-only' || result.dynamicSlSync?.verified !== false);
        if (state.managedPosition && state.managedPosition.takeProfitMode !== 'trailing-only' && result.dynamicSlSync?.outcome !== 'FLATTENED_AFTER_STOP_BREACH') {
          this.scheduleTakeProfitSync();
        }
      } catch (error) {
        result.ok = false;
        result.error = error instanceof Error ? error.message : String(error);
        console.error(`${this.config.asset} V2 protective order check failed:`, result.error);
      } finally {
        const entry = state.gapDailyEntry;
        if (entry?.decision?.signature && entry.decision.signature === state.managedPosition?.entrySignature && result.dynamicSlSync) {
          entry.decision = { ...entry.decision, protection: result.dynamicSlSync };
        }
        this.scheduleGapDailyRecovery(state);
        this.checkStopCoverageRecovery(state, result);
        this.managementStatus = { ...this.managementStatus, ...result, running: false, lastFinishedAt: nowNlIso() };
      }
      return this.managementStatus;
    }));
    try {
      return await this.managementPromise;
    } finally {
      this.managementPromise = undefined;
    }
  }

  private scheduleTakeProfitSync(): void {
    if (this.takeProfitPromise || !this.executor?.syncTakeProfits || !boolEnv('DECENTRADER_DYNAMIC_TP_ENABLED', true)) return;
    this.takeProfitPromise = this.coordinator.withState(async (state) => {
      const managed = state.managedPosition;
      if (!managed) return;
      if (managed.takeProfitMode === 'trailing-only') return;
      if (managed.takeProfitMode === 'manual-locked') {
        this.managementStatus.dynamicTpSync = {
          outcome: 'LOCKED',
          reason: 'Manual take-profit ladder remains fixed for this position.',
          takeProfits: managed.takeProfits || []
        };
        return;
      }
      // Map preparation is read-only and must not hold the position lock.
      const preparedAt = Date.now();
      const account = await this.executor!.getAccountSnapshot([this.config.market]);
      const plan = await this.getTradePlan(account);
      await this.coordinator.exclusive(async () => {
        if (state.managedPosition !== managed) return;
        if (Date.now() - preparedAt > this.pollMinutes() * 60_000) {
          this.managementStatus.dynamicTpSync = { outcome: 'SKIPPED', reason: 'TP preparation exceeded one management interval.' };
          return;
        }
        const result: any = {};
        await this.syncManagedOrders(state, result, { skipStop: true, preparedPlan: plan });
        this.managementStatus.dynamicTpSync = result.dynamicTpSync;
      });
    }).catch((error) => {
      this.managementStatus.dynamicTpSync = { outcome: 'ERROR', reason: error instanceof Error ? error.message : String(error) };
      console.warn(`${this.config.asset} V2 TP preparation failed; independent stop management continues:`, this.managementStatus.dynamicTpSync);
    }).finally(() => { this.takeProfitPromise = undefined; });
  }
}

export const openLiquidityV2BtcIntrusionMonitor = new OpenLiquidityV2EthTradeMonitor(
  openLiquidityV2BtcCollector,
  BTC_MONITOR_CONFIG
);

export const openLiquidityV2EthTradeMonitor = new OpenLiquidityV2EthTradeMonitor(
  openLiquidityV2EthCollector,
  ETH_MONITOR_CONFIG
);

export const openLiquidityV2InjTradeMonitor = new OpenLiquidityV2EthTradeMonitor(
  openLiquidityV2InjCollector,
  INJ_MONITOR_CONFIG
);

export const openLiquidityV2WldTradeMonitor = new OpenLiquidityV2EthTradeMonitor(
  openLiquidityV2WldCollector,
  WLD_MONITOR_CONFIG
);
export const openLiquidityV2ImxTradeMonitor = new OpenLiquidityV2EthTradeMonitor(
  openLiquidityV2ImxCollector,
  IMX_MONITOR_CONFIG
);
export const openLiquidityV2CrvTradeMonitor = new OpenLiquidityV2EthTradeMonitor(
  openLiquidityV2CrvCollector,
  CRV_MONITOR_CONFIG
);
export const openLiquidityV2ArbTradeMonitor = new OpenLiquidityV2EthTradeMonitor(
  openLiquidityV2ArbCollector,
  ARB_MONITOR_CONFIG
);

export const openLiquidityV2SolTradeMonitor = new OpenLiquidityV2EthTradeMonitor(
  openLiquidityV2SolCollector,
  SOL_MONITOR_CONFIG
);

export const openLiquidityV2ZecTradeMonitor = new OpenLiquidityV2EthTradeMonitor(
  openLiquidityV2ZecCollector,
  ZEC_MONITOR_CONFIG
);

export const openLiquidityV2GoldIntrusionMonitor = new OpenLiquidityV2EthTradeMonitor(
  openLiquidityV2GoldCollector,
  GOLD_MONITOR_CONFIG
);
export const openLiquidityV2SilverIntrusionMonitor = new OpenLiquidityV2EthTradeMonitor(
  openLiquidityV2SilverCollector,
  SILVER_MONITOR_CONFIG
);
