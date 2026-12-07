import axios from 'axios';
import fs from 'fs';
import net from 'net';
import path from 'path';
import { ManagedPositionCoordinator } from './managedPositionCoordinator';
import { EmailNotificationContext, emailNotificationAllowed, informationalEmailsEnabled } from './emailNotificationPolicy';
import { ManualStopCandlePendingError, withManualDydxBodyQuarterPlan } from './dydxSignalBodyStop';
import { btcCompanionEntryBlockReason, btcEntryMode } from './btcEntryMode';
import { GapProjectionHistory } from './decentraderGapProjectionHistory';
import { ReplicaGapArchive } from './replicaGapArchive';
import { decentraderObservationArchive } from './liquidityObservationArchive';
import {
  BtcManualEntryRequest,
  btcManualTriggerEmailSubject,
  btcManualTriggerTimestampNl,
  btcManualTradeOverrideEnabled,
  btcManualTradeOverrideIsArmed,
  buildManualTakeProfitOrderLevels
} from './btcManualTradeOverride';
import {
  FractalEntryRequest,
  delayEntryModelEnabled,
  fractalEntryModelEnabled
} from './entryModelSwitches';
import {
  allocateStepSizes,
  selectDelayedNewest,
  evaluateEntryNotional
} from './decentraderExecutionPolicy';
import { binanceGet } from './binanceHttp';
import {
  appendDecentraderDelayRecord,
  buildDecentraderDelayRecord,
  decentraderDelaySnapshot,
  DecentraderDelayEmailType,
  readDecentraderDelayHistory
} from './decentraderDelayHistory';
import {
  intrusionDomStudyHistoryStartTimestamp,
  intrusionDomStudySnapshot,
  intrusionDomStudyResumeTimestamp,
  refreshIntrusionDomStudy
} from './decentraderIntrusionDomStudy';
import { decentralizedDomCollector } from './decentralizedDomCollector';
import {
  IntrusionImpulseQuality,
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
import { coinGlassFreshness, coinGlassRefreshWaitMs } from './coinGlassRefreshPolicy';
import { coinGlassSnapshotTimeoutMs, fetchCoinGlassWhaleMessage } from './coinGlassWhaleSocket';
import tls from 'tls';
import { AlertObject, EntryExecutionOptions, TrailingStopOptions } from '../types';

const API_URL = 'https://www.decentrader.com/api';
const LEVERAGES = [3, 5, 10];
const COINGLASS_WHALE_URL = 'https://www.coinglass.com/large-orderbook-statistics';
const DYDX_INDEXER_URL = 'https://indexer.dydx.trade/v4';
const BINANCE_FUTURES_URL = 'https://fapi.binance.com';
const HOUR_MS = 60 * 60 * 1000;
const BINANCE_KLINE_PAGE_SIZE = 1500;
const binanceHourlyCandleCache = new Map<string, DydxRsiCandle[]>();

export type DecentraderRow = Record<string, any>;

export type LiquidityBar = {
  key: string;
  side: 'L' | 'S';
  leverage: number;
  price: number;
  count: number;
  newCount?: number;
  gapSide?: 'left' | 'right';
  sideOfPrice?: 'left' | 'right' | 'price';
};

export type Gap = {
  left: number;
  right: number;
  width: number;
  price: number;
  leftEdge: LiquidityBar;
  rightEdge: LiquidityBar;
  leftToPrice: number;
  rightToPrice: number;
};

export type GapAlert = {
  frameIndex: number;
  timestamp: string;
  timestampNl: string;
  price: number;
  previousGap: Gap;
  entrants: LiquidityBar[];
  left: LiquidityBar[];
  right: LiquidityBar[];
};

type CandleColor = 'green' | 'red' | 'flat' | 'unknown';

export type IntrusionCandleReview = {
  enabled: boolean;
  status: 'DISABLED' | 'PASS' | 'FAIL' | 'PENDING';
  direction?: TradePlanDirection;
  expectedColor?: CandleColor;
  intrusionColor: CandleColor;
  nextColor: CandleColor;
  candleColors?: CandleColor[];
  volumeDeltaEnabled?: boolean;
  volumeDeltaColors?: CandleColor[];
  volumeDeltaQuote?: number[];
  candleOpens?: number[];
  candleCloses?: number[];
  quoteVolume?: number[];
  candleTimestamps?: string[];
  closedCandlesChecked?: number;
  delayCutoffAt?: string;
  firstMismatchTimestamp?: string;
  firstVolumeDeltaMismatchTimestamp?: string;
  intrusionTimestamp: string;
  nextTimestamp?: string;
  source: 'binance-futures' | 'dydx' | 'ohlc' | 'price-delta' | 'unknown';
  reason: string;
};

type CandleOpenClose = {
  open: number;
  close: number;
  source: 'binance-futures' | 'dydx' | 'ohlc' | 'price-delta';
};

export type TradeZone = {
  direction: 'long' | 'short';
  rank: number;
  price: number;
  count: number;
  score: number;
  selectionScore?: number;
  cgConfluence?: CoinGlassTpConfluence;
  fibConfluence?: FibonacciTpConfluence;
  peak?: boolean;
  edge?: boolean;
  edgePrice?: number;
  frontRunBuffer?: number;
  continuation?: boolean;
  distance: number;
  leverages: number[];
  fresh: number;
};

export type CoinGlassWhaleSide = 'buy' | 'sell' | 'unknown';

export type CoinGlassWhaleLevel = {
  source: 'coinglass';
  symbol: string;
  instrument?: string;
  id?: string;
  key?: string;
  side: CoinGlassWhaleSide;
  price: number;
  volumeUsd: number;
  startUsd?: number;
  currentUsd?: number;
  startedAt?: number;
  updatedAt: string;
};

export type CoinGlassWhaleHistoryLevel = CoinGlassWhaleLevel & {
  key: string;
  firstSeenAt: string;
  firstObservedAt: string;
  lastSeenAt: string;
  maxVolumeUsd: number;
  active: boolean;
};

export type CoinGlassWhaleObservationLevel = {
  key: string;
  side: CoinGlassWhaleSide;
  price: number;
  volumeUsd: number;
  startedAt?: number;
};

export type CoinGlassWhaleObservation = {
  observedAt: string;
  frameTimestamp: string;
  currentPrice: number;
  gap?: { left: number; right: number; width: number };
  levels: CoinGlassWhaleObservationLevel[];
};

type CoinGlassTpConfluence = {
  price: number;
  distance: number;
  volumeUsd: number;
  durationHours: number;
  durationDays: number;
  side: CoinGlassWhaleSide;
  multiplier: number;
  longDuration: boolean;
};

type FibonacciTpConfluence = {
  source: 'gap-extension';
  ratio: number;
  price: number;
  distance: number;
  tolerance: number;
  proximity: number;
};

type DelayCoinGlassLevel = {
  key: string;
  side: CoinGlassWhaleSide;
  price: number;
  volumeUsd: number;
  durationHours: number;
};

type DelayCoinGlassReview = {
  enabled: boolean;
  minUsd: number;
  gap: { left: number; right: number } | null;
  currentPrice: number;
  initialLevelCount: number;
  currentLevelCount: number;
  addedLevels: DelayCoinGlassLevel[];
  removedLevels: DelayCoinGlassLevel[];
  persistentLevels: DelayCoinGlassLevel[];
  supportLevels: DelayCoinGlassLevel[];
  frictionLevels: DelayCoinGlassLevel[];
  otherLevels: DelayCoinGlassLevel[];
  supportUsd: number;
  frictionUsd: number;
  addedUsd: number;
  removedUsd: number;
  bias: 'SUPPORTIVE' | 'FRICTION' | 'BALANCED' | 'EMPTY';
};

export type CoinGlassWhaleSnapshot = {
  enabled: boolean;
  source: 'coinglass';
  url: string;
  symbol: string;
  interval: string;
  minUsd: number;
  strongUsd: number;
  fetchedAt?: string;
  lastAttemptAt?: string;
  freshness?: 'MISSING' | 'FRESH' | 'STALE';
  ageSeconds?: number;
  consecutiveFailures?: number;
  nextAttemptAt?: string;
  error?: string;
  levels: CoinGlassWhaleLevel[];
  history: CoinGlassWhaleHistoryLevel[];
  observations: CoinGlassWhaleObservation[];
  historyUpdatedAt?: string;
  historyRetentionHours: number;
};

export type DydxRsiCandle = {
  startedAt: string;
  resolution: string;
  open?: string;
  high?: string;
  low?: string;
  close: string;
  trades?: number | string;
  orderbookMidPriceOpen?: string;
  orderbookMidPriceClose?: string;
  source?: 'binance-futures' | 'dydx';
  volumeDeltaQuote?: number;
  quoteVolume?: number;
};

type RsiPoint = {
  startedAt: string;
  startedAtMs: number;
  close: number;
  rsi?: number;
  previousRsi?: number;
  near50?: boolean;
  cross50?: boolean;
  crossDirection?: 'up' | 'down';
  slope?: number;
};

type RsiFramePoint = Pick<RsiPoint, 'rsi'>;

type RsiFrameContext = {
  i: number;
  t: string;
  h4?: RsiFramePoint;
  d1?: RsiFramePoint;
  bothNearOrCross: boolean;
  anyNearOrCross: boolean;
  h4FreshCross?: 'up' | 'down';
  d1FreshCross?: 'up' | 'down';
  freshCrossDirection?: 'up' | 'down';
  h4Regime?: 'bullish' | 'bearish' | 'neutral';
  h4RegimeStartedAt?: string;
  h4RegimeAgeHours?: number;
  d1Regime?: 'bullish' | 'bearish' | 'neutral';
  d1RegimeStartedAt?: string;
  d1RegimeAgeHours?: number;
  longImpulseCandidate: boolean;
  shortImpulseCandidate: boolean;
  bias: 'long' | 'short' | 'neutral';
  score: number;
};

type RsiStudyPayload = {
  enabled: boolean;
  masterScannerEnabled: boolean;
  source: 'dydx';
  market: string;
  period: number;
  zoneLow: number;
  zoneHigh: number;
  masterZoneLow: number;
  masterZoneHigh: number;
  masterMaxIntrusions: number;
  fetchedAt: string;
  coverage: {
    h4?: { from: string; to: string; count: number };
    d1?: { from: string; to: string; count: number };
  };
  frames: RsiFrameContext[];
};

type TpHit = {
  timestamp: string;
  timestampNl: string;
  price: number;
  previousPrice: number;
  direction: 'long' | 'short';
  label: string;
  zone: TradeZone;
};

type LiquidityBalanceDirection = 'long' | 'short' | 'balanced';

type LiquidityBalanceStats = {
  timestamp: string;
  timestampNl: string;
  price: number;
  windowHours: number;
  splitMode: 'gap edges' | 'current price';
  longUsd: number;
  shortUsd: number;
  totalUsd: number;
  longShare: number;
  shortShare: number;
  netUsd: number;
  direction: LiquidityBalanceDirection;
  previousDirection?: 'long' | 'short';
  gap?: {
    left: number;
    right: number;
    width: number;
  };
};

type TpBacktestOptions = {
  lookaheadBars?: number;
  maxTrades?: number;
};

export type DydxOpenPosition = {
  market: string;
  side?: string;
  size: number;
  entryPrice?: number;
  createdAt?: string;
  createdAtHeight?: string;
};

export type DydxSizingAccountSnapshot = {
  equity: number;
  freeCollateral: number;
  openPositionsCount: number;
  openPositions?: DydxOpenPosition[];
  markets: Record<
    string,
    {
      oraclePrice?: number;
      initialMarginFraction: number;
      maintenanceMarginFraction?: number;
      stepSize: number;
      status?: string;
    }
  >;
  updatedAt?: string;
};

export type TradePlanDirection = 'long' | 'short';
type TradeDecisionOutcome = 'PLACED' | 'SKIPPED' | 'ERROR' | 'READY';

type TradeEvaluationOptions = {
  dryRun?: boolean;
  simulatedDirection?: TradePlanDirection;
  liveTestHoldSeconds?: number;
  allowDelayedSignal?: boolean;
  signalFirstObservedAt?: string;
  intrusionCandleReview?: IntrusionCandleReview;
  initialCoinGlassGapLevels?: DelayCoinGlassLevel[];
};

type FractalLevel = {
  kind: 'top' | 'bottom';
  price: number;
  timestamp: string;
  index: number;
  window: number;
  source: 'highRef' | 'lowRef' | 'ohlc4';
};

type FractalStop = {
  price?: number;
  rawFractalPrice?: number;
  wickGuardPrice?: number;
  wickGuardSource?: 'highRef' | 'lowRef';
  buffer?: number;
  source: 'confirmed-top-fractal' | 'confirmed-bottom-fractal' | 'missing-fractal' | 'invalid-distance';
  fractal?: FractalLevel;
  distance?: number;
  riskPct?: number;
  minDistancePct: number;
  maxDistancePct: number;
  valid: boolean;
  adjustedToMinDistance?: boolean;
  anchorFractalIndex?: number;
  anchorFractalTimestamp?: string;
  newerFractalCount?: number;
  fractalDelay?: number;
  reason?: string;
};

export type FractalStopOptions = {
  afterFractalIndex?: number;
  afterFractalTimestamp?: string;
  fractalDelay?: number;
  enforceMinDistance?: boolean;
  missingReason?: string;
  parameters?: { window: number; lookback: number; bufferPct: number; minDistancePct: number; maxDistancePct: number };
};

export type DecentraderTradeExecutor = {
  getAccountSnapshot: (markets: string[]) => Promise<DydxSizingAccountSnapshot>;
  getClosedPositionResult?: (market: string, direction: 'long' | 'short', identity: import('./atrPurplePlusLive').DydxPositionIdentity) =>
    Promise<import('./atrPurplePlusLive').ClosedPositionResult | undefined>;
  getStatefulOrderCapacity?: (market: string) => Promise<{
    limit: number;
    openOrders: number;
    marketOpenOrders: number;
    availableSlots: number;
    openPositionCount: number;
    openPositionMarkets: string[];
    allocationMarkets: string[];
    totalReservedStopSlots: number;
    marketReservedStopSlots: number;
    marketTakeProfitLimit: number;
    marketOrderLimit: number;
    marketTakeProfitOrders: number;
    marketProtectiveStops: number;
    marketAvailableTakeProfitSlots: number;
    allocations: Array<{
      market: string;
      reservedStopSlots: number;
      takeProfitSlots: number;
      orderSlots: number;
    }>;
  }>;
  supportsEntrySubmissionCheckpoint?: boolean;
  placeOrder: (alert: AlertObject, execution?: EntryExecutionOptions) => Promise<any>;
  syncTakeProfits?: (alert: AlertObject) => Promise<any>;
  syncTrailingStop?: (alert: AlertObject, options?: TrailingStopOptions) => Promise<any>;
};

export function dydxTargetFailedAndFlattened(result: any): boolean {
  return result?.outcome === 'TARGET_FAILED_FLATTENED';
}

type MonitorStatus = {
  gapArchive?: ReturnType<ReplicaGapArchive['status']>;
  observationArchive?: ReturnType<ReturnType<typeof decentraderObservationArchive>['status']>;
  positionManagement?: any;
  enabled: boolean;
  running: boolean;
  symbol: string;
  pollMinutes: number;
  hasSmtp: boolean;
  autoTradeEnabled?: boolean;
  delayEntryModelEnabled?: boolean;
  hasTradeExecutor?: boolean;
  tradeRiskPct?: number;
  tradeRiskUsd?: number;
  tradeRiskUsdCapByPct?: boolean;
  slMaxDistancePct?: number;
  tpMaxLevels?: number;
  tpAllocation?: 'fixed-fractions' | 'map-weighted';
  dynamicTpEnabled?: boolean;
  hasDynamicTpExecutor?: boolean;
  dynamicSlEnabled?: boolean;
  dynamicSlLiveUpdatesEnabled?: boolean;
  dynamicSlFractalDelay?: number;
  hasDynamicSlExecutor?: boolean;
  coinGlassWhaleLevelsEnabled?: boolean;
  coinGlassWhaleLevels?: number;
  coinGlassWhaleHistoryLevels?: number;
  coinGlassWhaleObservations?: number;
  coinGlassWhaleError?: string;
  delayHistoryRecords?: number;
  intrusionCandleFilterEnabled?: boolean;
  intrusionIqTradeFilterEnabled?: boolean;
  regularIntrusionEmailEnabled?: boolean;
  intrusionCandleSource?: 'binance-futures' | 'dydx';
  intrusionVolumeDeltaEnabled?: boolean;
  lastStartedAt?: string;
  lastFinishedAt?: string;
  lastError?: string;
  lastResult?: any;
  lastTradeDecision?: any;
};

export type SmtpSettings = {
  host: string;
  port: number;
  username: string;
  password: string;
  sender: string;
  recipients: string[];
  useTls: boolean;
  useSsl: boolean;
  timeoutMs: number;
  jobName: string;
};

export type AlertState = {
  lastAlertObservedSignature?: string | null;
  lastAlertSentSignature?: string;
  lastFilteredAlertSentSignature?: string;
  pendingIntrusionCandleAlertSignatures?: string[];
  pendingIntrusionCandleAlerts?: Record<string, {
    firstObservedAt: string;
    normalSmtpSentAt?: string;
    coinGlassGapLevels?: DelayCoinGlassLevel[];
  }>;
  lastAlertSentAt?: string;
  lastTpHitObservedSignature?: string | null;
  lastTpHitSentSignature?: string;
  lastTpHitSentSignatures?: string[];
  lastTpHitSentAt?: string;
  lastLiquidityBalanceDirection?: LiquidityBalanceDirection;
  lastLiquidityBalanceNonNeutralDirection?: 'long' | 'short';
  lastLiquidityBalanceTimestamp?: string;
  lastLiquidityBalanceFlipSentSignature?: string;
  lastLiquidityBalanceFlipSentAt?: string;
  masterScannerActive?: boolean;
  masterScannerActivatedAt?: string;
  masterScannerArmed?: boolean;
  masterScannerArmedAt?: string;
  masterScannerGapLeft?: number;
  masterScannerGapRight?: number;
  masterScannerActivatedSignature?: string;
  masterScannerDeactivatedSignature?: string;
  masterScannerFertileCount?: number;
  masterScannerFertileSentSignatures?: string[];
  lastTradeExecutedSignature?: string;
  lastTradeExecutedAt?: string;
  lastTradeAttemptedSignature?: string;
  lastTradeAttemptedAt?: string;
  lastTradeExecutionError?: string;
  lastTradeDecision?: any;
  managedPosition?: {
    planSource?: 'binance-spot-public-v2';
    market: string;
    direction: TradePlanDirection;
    openedAt: string;
    entrySignature: string;
    initialSize: number;
    entryPrice?: number;
    currentStop?: number;
    currentStopUpdatedAt?: string;
    currentStopFractalIndex?: number;
    currentStopFractalTimestamp?: string;
    currentStopFractalPrice?: number;
    currentStopFractalSource?: 'highRef' | 'lowRef' | 'ohlc4';
    currentStopFractalCandleSource?: 'dydx-1h';
    takeProfits?: any[];
    takeProfitMode?: 'dynamic' | 'manual-locked' | 'trailing-only';
    tp1Lifecycle?: ManagedTp1Lifecycle;
    tpRatchetLifecycle?: ManagedTpRatchetLifecycle;
  };
  lastCheckedAt?: string;
  lastDataTimestamp?: string;
};

export type ManagedTp1Lifecycle = {
  lockedLevel: Record<string, any>;
  lockedAt: string;
  initialPositionSize: number;
  lastObservedPositionSize: number;
  consumedAt?: string;
};

export type ManagedTpRatchetLifecycle = {
  levels: Record<string, any>[];
  initializedAt: string;
  updatedAt: string;
  targetSize: number;
  stepSize: number;
  retiredKeys: string[];
  blockedMoveCount: number;
  lastBlockedMoves?: Array<{
    label: string;
    currentPrice: number;
    proposedPrice: number;
  }>;
};

type ManagedTpRatchetContext = {
  currentPrice?: number;
};

function takeProfitLabel(level: any): string {
  return String(level?.label || level?.name || '').trim().toUpperCase();
}

function isTp1Level(level: any): boolean {
  return /(?:^|\s)TP\s*1(?:\s|$)/i.test(takeProfitLabel(level));
}

function takeProfitLevelCopy(level: any): Record<string, any> {
  return level && typeof level === 'object' ? { ...level } : {};
}

function tp1FromLevels(levels: any[]): Record<string, any> | undefined {
  if (!Array.isArray(levels) || !levels.length) return undefined;
  const labelled = levels.find((level) => isTp1Level(level));
  if (labelled) return takeProfitLevelCopy(labelled);
  const hasLabels = levels.some((level) => takeProfitLabel(level).length > 0);
  return hasLabels ? undefined : takeProfitLevelCopy(levels[0]);
}

function levelsWithoutTp1(levels: any[]): Record<string, any>[] {
  if (!Array.isArray(levels) || !levels.length) return [];
  const labelledTp1 = levels.some((level) => isTp1Level(level));
  const hasLabels = levels.some((level) => takeProfitLabel(level).length > 0);
  return levels
    .filter((level, index) => labelledTp1 ? !isTp1Level(level) : hasLabels || index !== 0)
    .map(takeProfitLevelCopy);
}

function resizeTakeProfitLevels(
  levels: Record<string, any>[],
  targetSize: number,
  stepSize = 0
): Record<string, any>[] {
  if (!levels.length || targetSize <= 0) return [];
  const hasSelectionScores = levels.some((level) =>
    Number(level.zone_selection_score) > 0 || Number(level.zone_score) > 0
  );
  const weights = levels.map((level) => {
    if (hasSelectionScores) {
      const score = Math.max(
        1,
        Number(level.zone_selection_score) || Number(level.zone_score) || 0
      );
      return Math.sqrt(score);
    }
    const explicitSize = Number(level.size);
    if (Number.isFinite(explicitSize) && explicitSize > 0) return explicitSize;
    const fraction = Number(level.size_fraction);
    return Number.isFinite(fraction) && fraction > 0 ? fraction : 1;
  });
  const weightTotal = weights.reduce((total, value) => total + value, 0);

  if (Number.isFinite(stepSize) && stepSize > 0) {
    const sizes = allocateStepSizes(
      targetSize,
      stepSize,
      weights,
      levels.map((_level, index) => index)
    );
    return levels
      .map((level, index) => ({
        ...level,
        size: sizes[index] || 0
      }))
      .filter((level) => Number(level.size) > 0);
  }

  return levels.map((level, index) => ({
    ...level,
    size: targetSize * weights[index] / Math.max(weightTotal, Number.EPSILON)
  }));
}

function takeProfitRank(level: any, fallbackIndex: number): number {
  const match = takeProfitLabel(level).match(/TP\s*(\d+)/i);
  return match ? Number(match[1]) : 100 + fallbackIndex;
}

function takeProfitKey(level: any, fallbackIndex: number): string {
  const label = takeProfitLabel(level);
  return label || `INDEX_${fallbackIndex}`;
}

function isTakeProfitAhead(
  direction: TradePlanDirection,
  levelPrice: number,
  currentPrice?: number
): boolean {
  if (!(Number(currentPrice) > 0)) return true;
  const tolerance = Math.max(1e-10, Number(currentPrice) * 1e-10);
  return direction === 'long'
    ? levelPrice > Number(currentPrice) + tolerance
    : levelPrice < Number(currentPrice) - tolerance;
}

function ratchetManagedTakeProfitLevels(
  managedPosition: NonNullable<AlertState['managedPosition']>,
  proposedLevels: Record<string, any>[],
  targetSize: number,
  observedAt: string,
  fallbackEntryLevels: any[],
  stepSize: number,
  context: ManagedTpRatchetContext
): {
  levels: Record<string, any>[];
  lifecycle: ManagedTpRatchetLifecycle;
} {
  const previousLifecycle = managedPosition.tpRatchetLifecycle;
  const entryLevels = Array.isArray(managedPosition.takeProfits) && managedPosition.takeProfits.length
    ? managedPosition.takeProfits
    : Array.isArray(fallbackEntryLevels) && fallbackEntryLevels.length
      ? fallbackEntryLevels
      : proposedLevels;
  const previousLevels = (previousLifecycle
    ? previousLifecycle.levels || []
    : levelsWithoutTp1(entryLevels)
  ).map(takeProfitLevelCopy);
  const proposed = proposedLevels.map(takeProfitLevelCopy);
  const proposedByKey = new Map<string, Record<string, any>>();
  proposed.forEach((level, index) => proposedByKey.set(takeProfitKey(level, index), level));

  const accepted: Record<string, any>[] = [];
  const historicalKeys = new Set<string>();
  const retiredKeys = new Set<string>(previousLifecycle?.retiredKeys || []);
  const blockedMoves: ManagedTpRatchetLifecycle['lastBlockedMoves'] = [];

  previousLevels.forEach((currentLevel, index) => {
    const key = takeProfitKey(currentLevel, index);
    historicalKeys.add(key);
    const proposal = proposedByKey.get(key);
    proposedByKey.delete(key);

    const currentLevelPrice = Number(currentLevel.price);
    if (!(currentLevelPrice > 0) || !isTakeProfitAhead(
      managedPosition.direction,
      currentLevelPrice,
      context.currentPrice
    )) {
      retiredKeys.add(key);
      return;
    }

    const proposedPrice = Number(proposal?.price);
    if (!(proposedPrice > 0) || !isTakeProfitAhead(
      managedPosition.direction,
      proposedPrice,
      context.currentPrice
    )) {
      accepted.push(currentLevel);
      return;
    }

    const improves = managedPosition.direction === 'long'
      ? proposedPrice < currentLevelPrice
      : proposedPrice > currentLevelPrice;
    const movesAway = managedPosition.direction === 'long'
      ? proposedPrice > currentLevelPrice
      : proposedPrice < currentLevelPrice;

    if (improves) {
      accepted.push(proposal as Record<string, any>);
    } else {
      accepted.push(currentLevel);
      if (movesAway) {
        blockedMoves.push({
          label: takeProfitLabel(currentLevel) || key,
          currentPrice: currentLevelPrice,
          proposedPrice
        });
      }
    }
  });

  proposed.forEach((level, index) => {
    const key = takeProfitKey(level, index);
    if (historicalKeys.has(key) || retiredKeys.has(key)) return;
    const price = Number(level.price);
    if (price > 0 && isTakeProfitAhead(managedPosition.direction, price, context.currentPrice)) {
      accepted.push(level);
    }
  });

  accepted.sort((a, b) => takeProfitRank(a, 0) - takeProfitRank(b, 0));
  const previousPrices = previousLevels.map((level) => `${takeProfitLabel(level)}:${Number(level.price)}`);
  const acceptedPrices = accepted.map((level) => `${takeProfitLabel(level)}:${Number(level.price)}`);
  const priceStructureChanged = previousPrices.join('|') !== acceptedPrices.join('|');
  const sizingChanged = !previousLifecycle ||
    Math.abs(Number(previousLifecycle.targetSize) - targetSize) > 1e-10 ||
    Math.abs(Number(previousLifecycle.stepSize) - stepSize) > 1e-10;
  const levels = priceStructureChanged || sizingChanged
    ? resizeTakeProfitLevels(accepted, targetSize, stepSize)
    : accepted;
  const lifecycle: ManagedTpRatchetLifecycle = {
    levels: levels.map(takeProfitLevelCopy),
    initializedAt: previousLifecycle?.initializedAt || managedPosition.openedAt || observedAt,
    updatedAt: priceStructureChanged || sizingChanged
      ? observedAt
      : previousLifecycle?.updatedAt || observedAt,
    targetSize,
    stepSize,
    retiredKeys: [...retiredKeys],
    blockedMoveCount: Number(previousLifecycle?.blockedMoveCount || 0) + blockedMoves.length,
    lastBlockedMoves: blockedMoves.length ? blockedMoves : undefined
  };
  managedPosition.tpRatchetLifecycle = lifecycle;

  return { levels, lifecycle };
}

export function stabilizeManagedTakeProfits(
  managedPosition: NonNullable<AlertState['managedPosition']>,
  proposedLevels: any[],
  currentPositionSize: number,
  observedAt = nowNlIso(),
  fallbackEntryLevels: any[] = [],
  stepSize = 0,
  context: ManagedTpRatchetContext = {}
): {
  takeProfits: Record<string, any>[];
  lifecycle: ManagedTp1Lifecycle | undefined;
  ratchetLifecycle: ManagedTpRatchetLifecycle;
  consumedNow: boolean;
} {
  const currentSize = Math.abs(Number(currentPositionSize) || 0);
  const initialSize = Math.abs(Number(managedPosition.initialSize) || currentSize);
  let lifecycle = managedPosition.tp1Lifecycle;

  if (!lifecycle) {
    const entryLevels = Array.isArray(managedPosition.takeProfits) && managedPosition.takeProfits.length
      ? managedPosition.takeProfits
      : Array.isArray(fallbackEntryLevels) && fallbackEntryLevels.length
        ? fallbackEntryLevels
        : proposedLevels;
    const lockedLevel = tp1FromLevels(entryLevels);
    if (lockedLevel && Number(lockedLevel.price) > 0) {
      lifecycle = {
        lockedLevel,
        lockedAt: managedPosition.openedAt || observedAt,
        initialPositionSize: initialSize,
        lastObservedPositionSize: currentSize
      };
      managedPosition.tp1Lifecycle = lifecycle;
    }
  }

  if (!lifecycle) {
    const ratcheted = ratchetManagedTakeProfitLevels(
      managedPosition,
      Array.isArray(proposedLevels) ? proposedLevels.map(takeProfitLevelCopy) : [],
      currentSize,
      observedAt,
      fallbackEntryLevels,
      stepSize,
      context
    );
    return {
      takeProfits: ratcheted.levels,
      lifecycle: undefined,
      ratchetLifecycle: ratcheted.lifecycle,
      consumedNow: false
    };
  }

  const comparisonSize = Math.max(initialSize, Math.abs(Number(lifecycle.initialPositionSize) || 0));
  const reductionTolerance = Math.max(1e-10, comparisonSize * 1e-7);
  const consumedNow = !lifecycle.consumedAt && currentSize < comparisonSize - reductionTolerance;
  if (consumedNow) lifecycle.consumedAt = observedAt;
  lifecycle.lastObservedPositionSize = currentSize;

  const dynamicLevels = levelsWithoutTp1(proposedLevels);
  if (lifecycle.consumedAt) {
    const ratcheted = ratchetManagedTakeProfitLevels(
      managedPosition,
      dynamicLevels,
      currentSize,
      observedAt,
      fallbackEntryLevels,
      stepSize,
      context
    );
    return {
      takeProfits: ratcheted.levels,
      lifecycle,
      ratchetLifecycle: ratcheted.lifecycle,
      consumedNow
    };
  }

  const lockedSize = Math.min(currentSize, Math.max(0, Number(lifecycle.lockedLevel.size) || 0));
  const lockedLevel = {
    ...lifecycle.lockedLevel,
    size: lockedSize
  };
  const remainingSize = Math.max(0, currentSize - lockedSize);
  const ratcheted = ratchetManagedTakeProfitLevels(
    managedPosition,
    dynamicLevels,
    remainingSize,
    observedAt,
    fallbackEntryLevels,
    stepSize,
    context
  );

  return {
    takeProfits: [lockedLevel, ...ratcheted.levels]
      .filter((level) => Number(level.size) > 0),
    lifecycle,
    ratchetLifecycle: ratcheted.lifecycle,
    consumedNow
  };
}

function parseBool(value: string | undefined, fallback = false): boolean {
  if (value === undefined || value.trim() === '') return fallback;
  return ['1', 'true', 'yes', 'y', 'on'].includes(value.trim().toLowerCase());
}

function parseRecipients(value: string | undefined): string[] {
  return String(value || '')
    .replace(/;/g, ',')
    .split(',')
    .map((item) => item.trim())
    .filter(Boolean);
}

function parseNumber(value: any): number | undefined {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function numberOrZero(value: any): number {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : 0;
}

function existingMarketPosition(
  account: DydxSizingAccountSnapshot,
  market: string
): DydxOpenPosition | undefined {
  const normalizedMarket = market.replace(/_/g, '-').toUpperCase();

  return account.openPositions?.find(
    (position) =>
      String(position.market || '').replace(/_/g, '-').toUpperCase() === normalizedMarket &&
      Math.abs(numberOrZero(position.size)) > 0
  );
}

function positionDirection(position: DydxOpenPosition | undefined): TradePlanDirection | undefined {
  const size = numberOrZero(position?.size);
  if (size > 0) return 'long';
  if (size < 0) return 'short';
  return undefined;
}

function clamp(value: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, value));
}

export function floorToStep(value: number, step: number): number {
  if (!Number.isFinite(value) || value <= 0) return 0;
  if (!Number.isFinite(step) || step <= 0) return value;

  const decimals = Math.max(0, (String(step).split('.')[1] || '').length);
  return Number((Math.floor(value / step) * step).toFixed(decimals));
}

function money(value: number | undefined): string {
  if (!Number.isFinite(value)) return '-';
  return '$' + Math.round(value as number).toLocaleString('en-US');
}

function signedCompactUsd(value: number): string {
  const absolute = Math.abs(value);
  const scaled = absolute >= 1_000_000
    ? `${(absolute / 1_000_000).toFixed(2)}M`
    : absolute >= 1_000
      ? `${(absolute / 1_000).toFixed(1)}K`
      : absolute.toFixed(0);
  return `${value > 0 ? '+' : value < 0 ? '-' : ''}$${scaled}`;
}

const coinGlassWhaleCache: {
  enabled: boolean;
  levels: CoinGlassWhaleLevel[];
  fetchedAt?: number;
  lastAttemptAt?: number;
  consecutiveFailures: number;
  error?: string;
  symbol?: string;
  interval?: string;
  minUsd?: number;
} = {
  enabled: false,
  levels: [],
  consecutiveFailures: 0
};
let coinGlassWhaleFetchPromise: Promise<CoinGlassWhaleLevel[]> | null = null;
const rsiStudyCache: {
  market?: string;
  fetchedAt?: number;
  payload?: RsiStudyPayload;
  error?: string;
} = {};
let rsiStudyFetchPromise: Promise<RsiStudyPayload | undefined> | null = null;

function priceKey(price: number): string {
  return price.toFixed(8).replace(/0+$/, '').replace(/\.$/, '');
}

function coinglassWhaleLevelsEnabled(): boolean {
  return parseBool(process.env.COINGLASS_WHALE_LEVELS_ENABLED, true);
}

function coinglassWhaleSymbol(): string {
  return String(process.env.COINGLASS_WHALE_SYMBOL || 'Binance_BTCUSDT').trim() || 'Binance_BTCUSDT';
}

function coinglassWhaleInterval(): string {
  return String(process.env.COINGLASS_WHALE_INTERVAL || 'm1').trim() || 'm1';
}

function coinglassWhaleMinUsd(): number {
  const parsed = Number(process.env.COINGLASS_WHALE_LEVEL_MIN_USD || 10_000_000);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : 10_000_000;
}

function coinglassWhaleStrongUsd(): number {
  const minUsd = coinglassWhaleMinUsd();
  const parsed = Number(process.env.COINGLASS_WHALE_LEVEL_STRONG_USD || 20_000_000);
  return Number.isFinite(parsed) && parsed >= minUsd ? parsed : Math.max(20_000_000, minUsd);
}

function coinglassWhaleMaxLevels(): number {
  const parsed = Number(process.env.COINGLASS_WHALE_LEVEL_MAX || 80);
  return Number.isFinite(parsed) && parsed > 0 ? Math.floor(clamp(parsed, 5, 200)) : 80;
}

function coinglassWhaleTimeoutMs(): number {
  return coinGlassSnapshotTimeoutMs(Number(process.env.COINGLASS_WHALE_TIMEOUT_MS));
}

function coinglassWhalePollMs(): number {
  const parsed = Number(process.env.COINGLASS_WHALE_POLL_MINUTES || process.env.DECENTRADER_GAP_POLL_MINUTES || 10);
  const minutes = Number.isFinite(parsed) && parsed > 0 ? parsed : 10;
  return Math.max(60_000, minutes * 60_000);
}

function coinglassWhaleFailureBackoffBaseMs(): number {
  const parsed = Number(process.env.COINGLASS_WHALE_FAILURE_BACKOFF_SECONDS || 60);
  const seconds = Number.isFinite(parsed) && parsed > 0 ? parsed : 60;
  return Math.floor(clamp(seconds, 15, 600) * 1_000);
}

function coinglassWhaleFailureBackoffMaxMs(): number {
  const parsed = Number(process.env.COINGLASS_WHALE_FAILURE_BACKOFF_MAX_MINUTES || 10);
  const minutes = Number.isFinite(parsed) && parsed > 0 ? parsed : 10;
  return Math.floor(clamp(minutes, 1, 60) * 60_000);
}

function coinglassWhaleRefreshWaitMs(now = Date.now()): number {
  return coinGlassRefreshWaitMs({
    now,
    fetchedAt: coinGlassWhaleCache.fetchedAt,
    lastAttemptAt: coinGlassWhaleCache.lastAttemptAt,
    consecutiveFailures: coinGlassWhaleCache.consecutiveFailures,
    pollMs: coinglassWhalePollMs(),
    failureBackoffBaseMs: coinglassWhaleFailureBackoffBaseMs(),
    failureBackoffMaxMs: coinglassWhaleFailureBackoffMaxMs()
  });
}

function coinglassWhaleHistoryRetentionHours(): number {
  const parsed = Number(process.env.COINGLASS_WHALE_HISTORY_RETENTION_HOURS || 720);
  return Number.isFinite(parsed) && parsed > 0 ? Math.floor(clamp(parsed, 24, 2160)) : 720;
}

function coinglassWhaleHistoryMaxRecords(): number {
  const parsed = Number(process.env.COINGLASS_WHALE_HISTORY_MAX_RECORDS || 1500);
  return Number.isFinite(parsed) && parsed > 0 ? Math.floor(clamp(parsed, 100, 5000)) : 1500;
}

function coinglassWhaleObservationMaxRecords(): number {
  const parsed = Number(process.env.COINGLASS_WHALE_OBSERVATION_MAX_RECORDS || 1000);
  return Number.isFinite(parsed) && parsed > 0 ? Math.floor(clamp(parsed, 100, 2500)) : 1000;
}

function coinglassWhaleHistoryFile(): string {
  const monitorStateFile = String(process.env.DECENTRADER_GAP_ALERT_STATE_FILE || '').trim();
  return (
    String(process.env.COINGLASS_WHALE_HISTORY_FILE || '').trim() ||
    (monitorStateFile ? path.join(path.dirname(monitorStateFile), 'coinglass-whale-history.json') : '') ||
    path.join(process.cwd(), 'data', 'coinglass-whale-history.json')
  );
}

function normalizeCoinGlassTimestampMs(value: number | undefined, fallbackMs: number): number {
  if (!Number.isFinite(value) || (value as number) <= 0) return fallbackMs;
  return (value as number) < 1_000_000_000_000 ? (value as number) * 1000 : (value as number);
}

function coinGlassWhaleLevelKey(level: Pick<CoinGlassWhaleLevel, 'id' | 'instrument' | 'side' | 'price'>): string {
  if (level.id) return String(level.id);
  return `${level.instrument || 'unknown'}|${level.side}|${priceKey(Number(level.price) || 0)}`;
}

function readCoinGlassWhaleHistory(): {
  updatedAt?: string;
  levels: CoinGlassWhaleHistoryLevel[];
  observations: CoinGlassWhaleObservation[];
} {
  try {
    const parsed = JSON.parse(fs.readFileSync(coinglassWhaleHistoryFile(), 'utf8'));
    const levels = Array.isArray(parsed?.levels) ? parsed.levels : [];
    const observations = Array.isArray(parsed?.observations) ? parsed.observations : [];
    return {
      updatedAt: typeof parsed?.updatedAt === 'string' ? parsed.updatedAt : undefined,
      levels: levels.filter(
        (level: any) =>
          level &&
          typeof level.key === 'string' &&
          Number.isFinite(Number(level.price)) &&
          Number.isFinite(Number(level.volumeUsd))
      ),
      observations: observations.filter(
        (observation: any) =>
          observation &&
          typeof observation.observedAt === 'string' &&
          typeof observation.frameTimestamp === 'string' &&
          Number.isFinite(Number(observation.currentPrice)) &&
          Array.isArray(observation.levels)
      )
    };
  } catch {
    return { levels: [], observations: [] };
  }
}

function writeCoinGlassWhaleHistory(
  levels: CoinGlassWhaleHistoryLevel[],
  observations: CoinGlassWhaleObservation[],
  updatedAt: string
): void {
  const file = coinglassWhaleHistoryFile();
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const temporaryFile = `${file}.${process.pid}.tmp`;
  fs.writeFileSync(temporaryFile, JSON.stringify({ updatedAt, levels, observations }));
  fs.renameSync(temporaryFile, file);
}

function coinglassWhaleSnapshot(): CoinGlassWhaleSnapshot {
  const enabled = coinglassWhaleLevelsEnabled();
  const history = enabled
    ? readCoinGlassWhaleHistory()
    : { levels: [] as CoinGlassWhaleHistoryLevel[], observations: [] as CoinGlassWhaleObservation[] };
  const refreshWaitMs = coinglassWhaleRefreshWaitMs();
  const freshness = coinGlassFreshness(coinGlassWhaleCache.fetchedAt);
  return {
    enabled,
    source: 'coinglass',
    url: COINGLASS_WHALE_URL,
    symbol: coinglassWhaleSymbol(),
    interval: coinglassWhaleInterval(),
    minUsd: coinglassWhaleMinUsd(),
    strongUsd: coinglassWhaleStrongUsd(),
    fetchedAt: coinGlassWhaleCache.fetchedAt
      ? new Date(coinGlassWhaleCache.fetchedAt).toISOString()
      : undefined,
    lastAttemptAt: coinGlassWhaleCache.lastAttemptAt
      ? new Date(coinGlassWhaleCache.lastAttemptAt).toISOString()
      : undefined,
    consecutiveFailures: coinGlassWhaleCache.consecutiveFailures,
    nextAttemptAt: refreshWaitMs > 0
      ? new Date(Date.now() + refreshWaitMs).toISOString()
      : undefined,
    error: coinGlassWhaleCache.error,
    ...freshness,
    levels: enabled && freshness.freshness === 'FRESH' ? coinGlassWhaleCache.levels : [],
    history: history.levels,
    observations: history.observations,
    historyUpdatedAt: history.updatedAt,
    historyRetentionHours: coinglassWhaleHistoryRetentionHours()
  };
}

function normalizeCoinGlassWhaleLevels(
  message: any,
  symbol: string,
  minUsd: number
): CoinGlassWhaleLevel[] | undefined {
  const data =
    Array.isArray(message?.data)
      ? message.data
      : Array.isArray(message?.result)
        ? message.result
        : Array.isArray(message)
          ? message
          : undefined;

  if (!data) return undefined;

  const deduped = new Map<string, CoinGlassWhaleLevel>();
  const updatedAt = new Date().toISOString();

  for (const group of data) {
    const rawInstrument = group?.instrument;
    const instrument = (
      typeof rawInstrument === 'string'
        ? rawInstrument
        : rawInstrument && typeof rawInstrument === 'object'
          ? rawInstrument.symbol || rawInstrument.instrument || rawInstrument.name
          : group?.symbol
    );
    const normalizedInstrument = String(instrument || symbol || '').trim() || symbol;
    const list = Array.isArray(group?.list)
      ? group.list
      : Array.isArray(group?.data)
        ? group.data
        : group?.price !== undefined
          ? [group]
          : [];

    for (const item of list) {
      if (item?.endTime) continue;
      const price = parseNumber(item?.price);
      const currentUsd = parseNumber(item?.currentUsd);
      const startUsd = parseNumber(item?.startUsd);
      const volumeUsd =
        currentUsd ||
        startUsd ||
        parseNumber(item?.volUsd) ||
        parseNumber(item?.usd) ||
        parseNumber(item?.amountUsd);
      if (price === undefined || volumeUsd === undefined || volumeUsd < minUsd) continue;

      const side: CoinGlassWhaleSide =
        Number(item?.side) === 1
          ? 'sell'
          : Number(item?.side) === 2
            ? 'buy'
            : 'unknown';
      const id = item?.id !== undefined ? String(item.id) : undefined;
      const key = id || `${normalizedInstrument}|${side}|${priceKey(price)}`;
      const level: CoinGlassWhaleLevel = {
        source: 'coinglass',
        symbol,
        instrument: normalizedInstrument,
        id,
        key,
        side,
        price,
        volumeUsd,
        startUsd,
        currentUsd,
        startedAt: parseNumber(item?.startTime),
        updatedAt
      };
      const existing = deduped.get(key);
      if (!existing || existing.volumeUsd < level.volumeUsd) {
        deduped.set(key, level);
      }
    }
  }

  return Array.from(deduped.values())
    .sort((a, b) => b.volumeUsd - a.volumeUsd || a.price - b.price)
    .slice(0, coinglassWhaleMaxLevels());
}

function mergeCoinGlassWhaleHistory(levels: CoinGlassWhaleLevel[]): CoinGlassWhaleHistoryLevel[] {
  if (!coinglassWhaleLevelsEnabled()) return [];

  const nowMs = Date.now();
  const nowIso = new Date(nowMs).toISOString();
  const retentionMs = coinglassWhaleHistoryRetentionHours() * 60 * 60 * 1000;
  const existing = readCoinGlassWhaleHistory();
  const byKey = new Map<string, CoinGlassWhaleHistoryLevel>();

  for (const level of existing.levels) {
    byKey.set(level.key, {
      ...level,
      active: false
    });
  }

  for (const level of levels) {
    const key = level.key || coinGlassWhaleLevelKey(level);
    const previous = byKey.get(key);
    const firstSeenMs = normalizeCoinGlassTimestampMs(level.startedAt, previous?.firstSeenAt ? Date.parse(previous.firstSeenAt) : nowMs);
    const firstSeenAt = Number.isFinite(firstSeenMs) ? new Date(firstSeenMs).toISOString() : previous?.firstSeenAt || nowIso;
    const firstObservedAt = previous?.firstObservedAt || nowIso;
    const volumeUsd = numberOrZero(level.volumeUsd);
    const maxVolumeUsd = Math.max(volumeUsd, numberOrZero(previous?.maxVolumeUsd), numberOrZero(previous?.volumeUsd));

    byKey.set(key, {
      ...previous,
      ...level,
      key,
      firstSeenAt,
      firstObservedAt,
      lastSeenAt: nowIso,
      maxVolumeUsd,
      active: true
    });
  }

  const cutoffMs = nowMs - retentionMs;
  const merged = Array.from(byKey.values())
    .filter((level) => {
      const lastSeenMs = Date.parse(level.lastSeenAt);
      return Number.isFinite(lastSeenMs) && lastSeenMs >= cutoffMs;
    })
    .sort((a, b) => Date.parse(b.lastSeenAt) - Date.parse(a.lastSeenAt) || b.maxVolumeUsd - a.maxVolumeUsd)
    .slice(0, coinglassWhaleHistoryMaxRecords());

  writeCoinGlassWhaleHistory(merged, existing.observations, nowIso);
  return merged;
}

function coinGlassObservationLevelsMateriallyChanged(
  previous: CoinGlassWhaleObservation | undefined,
  levels: CoinGlassWhaleObservationLevel[]
): boolean {
  if (!previous || previous.levels.length !== levels.length) return true;
  const previousByKey = new Map(previous.levels.map((level) => [level.key, level]));

  return levels.some((level) => {
    const earlier = previousByKey.get(level.key);
    if (!earlier) return true;
    const threshold = Math.max(1_000_000, Math.abs(earlier.volumeUsd) * 0.02);
    return (
      earlier.side !== level.side ||
      Math.abs(earlier.price - level.price) >= 0.01 ||
      Math.abs(earlier.volumeUsd - level.volumeUsd) >= threshold
    );
  });
}

function recordCoinGlassWhaleObservation(rows: DecentraderRow[]): CoinGlassWhaleObservation | undefined {
  if (!coinglassWhaleLevelsEnabled() || !coinGlassWhaleCache.fetchedAt || !rows.length) return undefined;
  if (coinGlassWhaleCache.error || coinGlassFreshness(coinGlassWhaleCache.fetchedAt).freshness !== 'FRESH') return undefined;
  const frameIndex = rows.length - 1;
  const frame = rows[frameIndex];
  const frameTimestamp = String(frame?.timestamp || '').trim();
  const currentPrice = parseNumber(frame?.ohlc4);
  if (!frameTimestamp || currentPrice === undefined) return undefined;

  const gap = cleanGapForBars(frame, activeBarsForFrame(rows, frameIndex));
  const observedAt = new Date(coinGlassWhaleCache.fetchedAt).toISOString();
  const levels = coinGlassWhaleCache.levels
    .map((level): CoinGlassWhaleObservationLevel | undefined => {
      const price = parseNumber(level.price);
      const volumeUsd = parseNumber(level.volumeUsd);
      if (price === undefined || volumeUsd === undefined) return undefined;
      return {
        key: level.key || coinGlassWhaleLevelKey(level),
        side: level.side,
        price,
        volumeUsd,
        startedAt: parseNumber(level.startedAt)
      };
    })
    .filter((level): level is CoinGlassWhaleObservationLevel => level !== undefined)
    .sort((a, b) => a.price - b.price || b.volumeUsd - a.volumeUsd);
  const observation: CoinGlassWhaleObservation = {
    observedAt,
    frameTimestamp,
    currentPrice,
    gap: gap ? { left: gap.left, right: gap.right, width: gap.width } : undefined,
    levels
  };

  const store = readCoinGlassWhaleHistory();
  const previous = store.observations[store.observations.length - 1];
  if (previous?.observedAt === observedAt) return previous;
  if (
    previous?.frameTimestamp === frameTimestamp &&
    !coinGlassObservationLevelsMateriallyChanged(previous, levels)
  ) {
    return previous;
  }

  const retentionCutoff = Date.now() - coinglassWhaleHistoryRetentionHours() * 60 * 60 * 1000;
  const observations = [...store.observations, observation]
    .filter((item) => {
      const observedMs = Date.parse(item.observedAt);
      return Number.isFinite(observedMs) && observedMs >= retentionCutoff;
    })
    .sort((a, b) => Date.parse(a.observedAt) - Date.parse(b.observedAt))
    .slice(-coinglassWhaleObservationMaxRecords());
  writeCoinGlassWhaleHistory(store.levels, observations, observedAt);
  const insideGap = gap
    ? levels.filter((level) => level.price >= gap.left && level.price <= gap.right)
    : [];
  console.log('CoinGlass whale timelapse observation stored:', {
    observedAt,
    frameTimestamp,
    currentPrice,
    gap: observation.gap || null,
    levels: levels.length,
    insideGapLevels: insideGap.length,
    insideGapUsd: insideGap.reduce((sum, level) => sum + level.volumeUsd, 0),
    observations: observations.length
  });
  return observation;
}

export async function fetchCoinGlassWhaleLevelsViaWebSocket(
  symbol: string,
  interval: string,
  minUsd: number,
  timeoutMs: number
): Promise<CoinGlassWhaleLevel[]> {
  const message = await fetchCoinGlassWhaleMessage(symbol, interval, timeoutMs);
  const levels = normalizeCoinGlassWhaleLevels(message, symbol, minUsd);
  if (levels === undefined) throw new Error('CoinGlass whale snapshot has no valid level list.');
  return levels;
}

async function refreshCoinGlassWhaleLevels(
  reason: string,
  observationRows?: () => DecentraderRow[] | undefined
): Promise<CoinGlassWhaleLevel[]> {
  if (!coinglassWhaleLevelsEnabled()) {
    coinGlassWhaleCache.enabled = false;
    coinGlassWhaleCache.levels = [];
    coinGlassWhaleCache.error = undefined;
    return [];
  }

  const symbol = coinglassWhaleSymbol();
  const interval = coinglassWhaleInterval();
  const minUsd = coinglassWhaleMinUsd();
  const now = Date.now();
  const cacheMatches =
    coinGlassWhaleCache.symbol === symbol &&
    coinGlassWhaleCache.interval === interval &&
    coinGlassWhaleCache.minUsd === minUsd;

  if (cacheMatches && coinglassWhaleRefreshWaitMs(now) > 0) {
    return coinGlassWhaleCache.levels;
  }

  if (coinGlassWhaleFetchPromise) return coinGlassWhaleFetchPromise;

  coinGlassWhaleCache.enabled = true;
  coinGlassWhaleCache.lastAttemptAt = now;
  coinGlassWhaleCache.symbol = symbol;
  coinGlassWhaleCache.interval = interval;
  coinGlassWhaleCache.minUsd = minUsd;
  if (!cacheMatches) coinGlassWhaleCache.consecutiveFailures = 0;

  const refreshPromise = fetchCoinGlassWhaleLevelsViaWebSocket(
    symbol,
    interval,
    minUsd,
    coinglassWhaleTimeoutMs()
  )
    .then((levels) => {
      coinGlassWhaleCache.levels = levels;
      coinGlassWhaleCache.fetchedAt = Date.now();
      coinGlassWhaleCache.consecutiveFailures = 0;
      coinGlassWhaleCache.error = undefined;
      const history = mergeCoinGlassWhaleHistory(levels);
      if (observationRows) recordCoinGlassWhaleObservation(observationRows() || []);
      console.log('CoinGlass whale levels refreshed:', {
        reason,
        symbol,
        interval,
        minUsd,
        levels: levels.length,
        history: history.length
      });
      return levels;
    })
    .catch((error) => {
      const message = error instanceof Error ? error.message : String(error);
      coinGlassWhaleCache.lastAttemptAt = Date.now();
      coinGlassWhaleCache.consecutiveFailures += 1;
      coinGlassWhaleCache.error = message;
      console.warn('CoinGlass whale levels refresh failed; using cached levels if available.', {
        reason,
        symbol,
        interval,
        minUsd,
        consecutiveFailures: coinGlassWhaleCache.consecutiveFailures,
        retryInSeconds: Math.ceil(coinglassWhaleRefreshWaitMs() / 1_000),
        error: message
      });
      return coinGlassWhaleCache.levels;
    });

  coinGlassWhaleFetchPromise = refreshPromise.then(
    (levels) => {
      coinGlassWhaleFetchPromise = null;
      return levels;
    },
    (error) => {
      coinGlassWhaleFetchPromise = null;
      throw error;
    }
  );

  return coinGlassWhaleFetchPromise;
}

export function nlTime(timestamp: string | undefined): string {
  if (!timestamp) return '-';
  const normalized = timestamp.trim().replace(' ', 'T');
  const date = new Date(
    /(?:Z|[+-]\d{2}:?\d{2})$/i.test(normalized) ? normalized : `${normalized}Z`
  );
  return new Intl.DateTimeFormat('nl-NL', {
    timeZone: 'Europe/Amsterdam',
    day: '2-digit',
    month: '2-digit',
    year: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    hour12: false
  })
    .format(date)
    .replace(',', '') + ' NL';
}

export function nowNlIso(): string {
  return new Date().toISOString();
}

export function smtpSettingsFromEnv(): SmtpSettings | undefined {
  const host = String(process.env.SMTP_HOST || '').trim();
  const recipients = parseRecipients(process.env.SMTP_TO || process.env.NOTIFY_EMAIL);
  if (!host || !recipients.length) return undefined;

  const username = String(process.env.SMTP_USERNAME || process.env.SMTP_USER || '').trim();
  const password = String(process.env.SMTP_PASSWORD || process.env.SMTP_APP_PASSWORD || '');
  const sender = String(process.env.SMTP_FROM || process.env.NOTIFY_FROM || '').trim() || username;
  if (!sender) return undefined;

  const useSsl = parseBool(process.env.SMTP_USE_SSL, false);
  const defaultPort = useSsl ? 465 : 587;
  return {
    host,
    port: Number(process.env.SMTP_PORT || defaultPort),
    username,
    password,
    sender,
    recipients,
    useTls: parseBool(process.env.SMTP_USE_TLS, !useSsl),
    useSsl,
    timeoutMs: smtpTimeoutMs(),
    jobName:
      String(process.env.DECENTRADER_GAP_ALERT_JOB_NAME || 'Decentrader BTC gap monitor').trim() ||
      'Decentrader BTC gap monitor'
  };
}

function smtpTimeoutMs(): number {
  const timeoutMs = Number(process.env.SMTP_TIMEOUT_MS || '');
  if (Number.isFinite(timeoutMs) && timeoutMs > 0) return timeoutMs;

  const timeoutSeconds = Number(process.env.SMTP_TIMEOUT_SECONDS || '');
  if (Number.isFinite(timeoutSeconds) && timeoutSeconds > 0) {
    return timeoutSeconds * 1000;
  }

  return 20000;
}

function escapeEmailHeader(value: string): string {
  return value.replace(/[\r\n]/g, ' ').trim();
}

function dotEscape(body: string): string {
  return body.replace(/\r?\n/g, '\r\n').replace(/^\./gm, '..');
}

class SmtpSession {
  private socket: net.Socket | tls.TLSSocket | undefined;
  private buffer = '';

  constructor(private settings: SmtpSettings) {}

  async send(subject: string, body: string): Promise<void> {
    await this.connect();
    await this.readResponse();
    await this.command(`EHLO ${this.localName()}`);

    if (this.settings.useTls && !this.settings.useSsl) {
      await this.command('STARTTLS');
      this.socket = await new Promise<tls.TLSSocket>((resolve, reject) => {
        const secureSocket = tls.connect({
          socket: this.socket as net.Socket,
          servername: this.settings.host
        });
        secureSocket.once('secureConnect', () => resolve(secureSocket));
        secureSocket.once('error', reject);
        secureSocket.on('data', (chunk) => {
          this.buffer += chunk.toString('utf8');
        });
      });
      this.buffer = '';
      await this.command(`EHLO ${this.localName()}`);
    }

    if (this.settings.username || this.settings.password) {
      await this.command('AUTH LOGIN');
      await this.command(Buffer.from(this.settings.username).toString('base64'));
      await this.command(Buffer.from(this.settings.password).toString('base64'));
    }

    await this.command(`MAIL FROM:<${this.settings.sender}>`);
    for (const recipient of this.settings.recipients) {
      await this.command(`RCPT TO:<${recipient}>`);
    }

    await this.command('DATA');
    await this.writeRaw(this.buildMessage(subject, body) + '\r\n.');
    await this.readResponse();
    await this.command('QUIT', false);
    this.socket?.end();
  }

  private connect(): Promise<void> {
    return new Promise((resolve, reject) => {
      const onError = (error: Error) => reject(error);
      const socket = this.settings.useSsl
        ? tls.connect(
            {
              port: this.settings.port,
              host: this.settings.host,
              servername: this.settings.host
            },
            resolve
          )
        : net.connect(
            {
              port: this.settings.port,
              host: this.settings.host
            },
            resolve
          );
      socket.setTimeout(this.settings.timeoutMs, () => {
        socket.destroy(new Error('SMTP timeout'));
      });
      socket.once('error', onError);
      socket.on('data', (chunk) => {
        this.buffer += chunk.toString('utf8');
      });
      this.socket = socket;
    });
  }

  private localName(): string {
    return 'render-decentrader-gap-monitor.local';
  }

  private buildMessage(subject: string, body: string): string {
    return [
      `From: ${escapeEmailHeader(this.settings.sender)}`,
      `To: ${escapeEmailHeader(this.settings.recipients.join(', '))}`,
      `Subject: ${escapeEmailHeader(subject)}`,
      `Date: ${new Date().toUTCString()}`,
      'Content-Type: text/plain; charset=utf-8',
      '',
      dotEscape(body)
    ].join('\r\n');
  }

  private async command(command: string, expectOk = true): Promise<string> {
    await this.writeRaw(command);
    const response = await this.readResponse();
    if (expectOk && !/^[23]/.test(response)) {
      throw new Error(`SMTP command failed (${command}): ${response.trim()}`);
    }
    return response;
  }

  private writeRaw(value: string): Promise<void> {
    return new Promise((resolve, reject) => {
      if (!this.socket) return reject(new Error('SMTP socket is not connected'));
      this.socket.write(value + '\r\n', (error) => {
        if (error) reject(error);
        else resolve();
      });
    });
  }

  private readResponse(): Promise<string> {
    return new Promise((resolve, reject) => {
      const startedAt = Date.now();
      const tick = () => {
        const lines = this.buffer.split(/\r?\n/).filter(Boolean);
        const lastLine = lines[lines.length - 1] || '';
        if (/^\d{3} /.test(lastLine)) {
          const response = this.buffer;
          this.buffer = '';
          resolve(response);
          return;
        }
        if (Date.now() - startedAt > this.settings.timeoutMs) {
          reject(new Error('SMTP response timeout'));
          return;
        }
        setTimeout(tick, 25);
      };
      tick();
    });
  }
}

async function sendEmail(settings: SmtpSettings, subject: string, body: string): Promise<void> {
  await new SmtpSession(settings).send(subject, body);
}

export async function sendEmailBestEffort(
  settings: SmtpSettings,
  subject: string,
  body: string,
  context?: EmailNotificationContext
): Promise<{ sent: boolean; suppressed?: boolean; error?: string }> {
  if (!emailNotificationAllowed(context)) return { sent: false, suppressed: true };
  try {
    await sendEmail(settings, subject, body);
    return { sent: true };
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);

    console.error('Decentrader email send failed; monitor/trading will continue:', {
      subject,
      error: message
    });

    return {
      sent: false,
      error: message
    };
  }
}

export function btcCoinGlassWhaleSnapshot(): CoinGlassWhaleSnapshot {
  return coinglassWhaleSnapshot();
}

function impulseQualityCoinGlass(
  levels: DelayCoinGlassLevel[],
  fetchedAt?: string
): { source: string; buyUsd: number; sellUsd: number; fetchedAt?: string } {
  return {
    source: 'Binance_BTCUSDT',
    buyUsd: levels
      .filter((level) => level.side === 'buy')
      .reduce((sum, level) => sum + level.volumeUsd, 0),
    sellUsd: levels
      .filter((level) => level.side === 'sell')
      .reduce((sum, level) => sum + level.volumeUsd, 0),
    fetchedAt
  };
}

function recordDelayHistoryBestEffort(
  alert: GapAlert,
  signature: string,
  emailType: DecentraderDelayEmailType,
  smtpSentAt: string
): void {
  try {
    const record = buildDecentraderDelayRecord({
      signature,
      emailType,
      sideCounts: sideCounts(alert),
      intrusionTimestamp: alert.timestamp,
      intrusionTimestampNl: alert.timestampNl,
      smtpSentAt
    });
    if (!record) {
      console.warn('Decentrader SMTP delay history skipped an invalid timestamp pair.', {
        signature,
        emailType,
        intrusionTimestamp: alert.timestamp,
        smtpSentAt
      });
      return;
    }

    appendDecentraderDelayRecord(record);
    console.log('Decentrader SMTP delay recorded:', {
      signature,
      emailType,
      intrusionTimestamp: alert.timestamp,
      smtpSentAt,
      delayMinutes: Number(record.delayMinutes.toFixed(1)),
      completedCandles1h: record.completedCandles1h
    });
  } catch (error) {
    console.error('Decentrader SMTP delay history write failed; monitoring/trading will continue:', {
      signature,
      emailType,
      error: error instanceof Error ? error.message : String(error)
    });
  }
}

function eventForRow(row: DecentraderRow, rowIndex: number, side: 'long' | 'short', leverage: number) {
  const prefix = `${side}${leverage}`;
  return {
    rowIndex,
    side,
    leverage,
    roundedPrice: parseNumber(row[`${prefix}Rounded`]),
    active: Number(row[`${prefix}Active`] || 0)
  };
}

function activeBarsForFrame(rows: DecentraderRow[], frameIndex: number): LiquidityBar[] {
  const bars = new Map<string, LiquidityBar>();
  for (let rowIndex = 0; rowIndex <= frameIndex; rowIndex++) {
    const row = rows[rowIndex];
    for (const side of ['long', 'short'] as const) {
      for (const leverage of LEVERAGES) {
        const event = eventForRow(row, rowIndex, side, leverage);
        if (!event.active || event.roundedPrice === undefined) continue;

        const compactSide = side === 'long' ? 'L' : 'S';
        const key = `${compactSide}|${leverage}|${priceKey(event.roundedPrice)}`;
        const existing =
          bars.get(key) ||
          ({
            key,
            side: compactSide,
            leverage,
            price: event.roundedPrice,
            count: 0
          } as LiquidityBar);
        existing.count += 1;
        bars.set(key, existing);
      }
    }
  }
  return Array.from(bars.values());
}

function firstSeenKeysForFrame(rows: DecentraderRow[], frameIndex: number): Set<string> {
  const seen = new Set<string>();
  const firstSeen = new Set<string>();

  for (let rowIndex = 0; rowIndex <= frameIndex; rowIndex++) {
    const row = rows[rowIndex];
    for (const side of ['long', 'short'] as const) {
      for (const leverage of LEVERAGES) {
        const event = eventForRow(row, rowIndex, side, leverage);
        if (!event.active || event.roundedPrice === undefined) continue;

        const compactSide = side === 'long' ? 'L' : 'S';
        const key = `${compactSide}|${leverage}|${priceKey(event.roundedPrice)}`;
        if (!seen.has(key) && rowIndex === frameIndex) {
          firstSeen.add(key);
        }
        seen.add(key);
      }
    }
  }

  return firstSeen;
}

function cleanGapForBars(frame: DecentraderRow, bars: LiquidityBar[]): Gap | undefined {
  const price = parseNumber(frame.ohlc4);
  if (price === undefined) return undefined;

  const leftBars = bars.filter((bar) => bar.price < price);
  const rightBars = bars.filter((bar) => bar.price > price);
  if (!leftBars.length || !rightBars.length) return undefined;

  const leftEdge = leftBars.reduce((best, bar) => (bar.price > best.price ? bar : best));
  const rightEdge = rightBars.reduce((best, bar) => (bar.price < best.price ? bar : best));
  if (leftEdge.price >= rightEdge.price) return undefined;

  return {
    left: leftEdge.price,
    right: rightEdge.price,
    width: rightEdge.price - leftEdge.price,
    price,
    leftEdge,
    rightEdge,
    leftToPrice: price - leftEdge.price,
    rightToPrice: rightEdge.price - price
  };
}

function detectGapIntrusion(rows: DecentraderRow[], frameIndex: number): GapAlert | undefined {
  if (frameIndex <= 0) return undefined;

  const previousFrame = rows[frameIndex - 1];
  const currentFrame = rows[frameIndex];
  const currentPrice = parseNumber(currentFrame.ohlc4);
  if (currentPrice === undefined) return undefined;

  const previousBars = activeBarsForFrame(rows, frameIndex - 1);
  const currentBars = activeBarsForFrame(rows, frameIndex);
  const previousGap = cleanGapForBars(previousFrame, previousBars);
  if (!previousGap) return undefined;

  const previousCounts = new Map(previousBars.map((bar) => [bar.key, bar.count]));
  const entrants = currentBars
    .filter((bar) => bar.count > (previousCounts.get(bar.key) || 0))
    .filter((bar) => bar.price > previousGap.left && bar.price < previousGap.right)
    .map((bar) => ({
      ...bar,
      newCount: bar.count - (previousCounts.get(bar.key) || 0),
      gapSide:
        bar.price - previousGap.left <= previousGap.right - bar.price
          ? 'left'
          : 'right',
      sideOfPrice: bar.price < currentPrice ? 'left' : bar.price > currentPrice ? 'right' : 'price'
    })) as LiquidityBar[];

  return {
    frameIndex,
    timestamp: String(currentFrame.timestamp || ''),
    timestampNl: nlTime(currentFrame.timestamp),
    price: currentPrice,
    previousGap,
    entrants,
    left: entrants.filter((bar) => bar.gapSide === 'left'),
    right: entrants.filter((bar) => bar.gapSide === 'right')
  };
}

function buildSimulatedGapAlert(
  rows: DecentraderRow[],
  frameIndex: number,
  direction: TradePlanDirection,
  gap: Gap | undefined
): GapAlert {
  const frame = rows[frameIndex];
  const price = parseNumber(frame?.ohlc4);

  if (!frame || price === undefined) {
    throw new Error('Cannot simulate edge: latest Decentrader frame has no price.');
  }

  if (!gap) {
    throw new Error('Cannot simulate edge: latest Decentrader frame has no clean gap.');
  }

  const gapSide = direction === 'long' ? 'left' : 'right';
  const sourceBar = direction === 'long' ? gap.leftEdge : gap.rightEdge;
  const entrant: LiquidityBar = {
    ...sourceBar,
    key: `SIMULATED_${gapSide.toUpperCase()}_${sourceBar.key}`,
    count: sourceBar.count + 1,
    newCount: 1,
    gapSide,
    sideOfPrice: sourceBar.price < price ? 'left' : sourceBar.price > price ? 'right' : 'price'
  };

  return {
    frameIndex,
    timestamp: String(frame.timestamp || ''),
    timestampNl: nlTime(frame.timestamp),
    price,
    previousGap: gap,
    entrants: [entrant],
    left: direction === 'long' ? [entrant] : [],
    right: direction === 'short' ? [entrant] : []
  };
}

function gapIntrusionsSince(rows: DecentraderRow[], lastDataTimestamp?: string): GapAlert[] {
  if (rows.length < 2) return [];

  let startIndex = rows.length - 1;
  if (lastDataTimestamp) {
    const lastIndex = rows.findIndex((row) => String(row.timestamp || '') === lastDataTimestamp);
    startIndex = lastIndex >= 0 ? lastIndex : rows.length - 1;
  }

  const alerts: GapAlert[] = [];
  for (let frameIndex = Math.max(1, startIndex); frameIndex < rows.length; frameIndex += 1) {
    const alert = detectGapIntrusion(rows, frameIndex);
    if (alert?.entrants.length) alerts.push(alert);
  }

  return alerts;
}

function gapIntrusionsFromTimestamp(rows: DecentraderRow[], fromIso: string | undefined): GapAlert[] {
  if (!fromIso || rows.length < 2) return [];
  const fromMs = Date.parse(fromIso);
  if (!Number.isFinite(fromMs)) return [];

  const alerts: GapAlert[] = [];
  const bars = new Map<string, LiquidityBar>();
  const applyRow = (row: DecentraderRow, rowIndex: number): LiquidityBar[] => {
    const changed: LiquidityBar[] = [];
    for (const side of ['long', 'short'] as const) {
      for (const leverage of LEVERAGES) {
        const event = eventForRow(row, rowIndex, side, leverage);
        if (!event.active || event.roundedPrice === undefined) continue;
        const compactSide = side === 'long' ? 'L' : 'S';
        const key = `${compactSide}|${leverage}|${priceKey(event.roundedPrice)}`;
        const existing = bars.get(key) || {
          key,
          side: compactSide,
          leverage,
          price: event.roundedPrice,
          count: 0
        } as LiquidityBar;
        existing.count += 1;
        bars.set(key, existing);
        changed.push({ ...existing, newCount: 1 });
      }
    }
    return changed;
  };

  applyRow(rows[0], 0);
  for (let frameIndex = 1; frameIndex < rows.length; frameIndex += 1) {
    const previousFrame = rows[frameIndex - 1];
    const currentFrame = rows[frameIndex];
    const currentPrice = parseNumber(currentFrame.ohlc4);
    const previousGap = cleanGapForBars(previousFrame, Array.from(bars.values()));
    const changed = applyRow(currentFrame, frameIndex);
    const frameMs = Date.parse(String(rows[frameIndex]?.timestamp || '').replace(' ', 'T') + 'Z');
    if (!Number.isFinite(frameMs) || frameMs < fromMs || currentPrice === undefined || !previousGap) continue;
    const entrants = changed
      .filter((bar) => bar.price > previousGap.left && bar.price < previousGap.right)
      .map((bar) => ({
        ...bar,
        gapSide: bar.price - previousGap.left <= previousGap.right - bar.price ? 'left' : 'right',
        sideOfPrice: bar.price < currentPrice ? 'left' : bar.price > currentPrice ? 'right' : 'price'
      })) as LiquidityBar[];
    if (!entrants.length) continue;
    alerts.push({
      frameIndex,
      timestamp: String(currentFrame.timestamp || ''),
      timestampNl: nlTime(currentFrame.timestamp),
      price: currentPrice,
      previousGap,
      entrants,
      left: entrants.filter((bar) => bar.gapSide === 'left'),
      right: entrants.filter((bar) => bar.gapSide === 'right')
    });
  }
  return alerts;
}

function pendingIntrusionCandleAlerts(rows: DecentraderRow[], signatures: string[] | undefined): GapAlert[] {
  const pending = new Set(signatures || []);
  if (!pending.size) return [];

  const alerts: GapAlert[] = [];
  const pendingTimestamps = new Set(
    Array.from(pending).map((signature) => signature.split('|')[0])
  );
  for (let frameIndex = 1; frameIndex < rows.length; frameIndex += 1) {
    if (!pendingTimestamps.has(String(rows[frameIndex]?.timestamp || ''))) continue;
    const alert = detectGapIntrusion(rows, frameIndex);
    if (alert?.entrants.length && pending.has(gapAlertSignature(alert))) {
      alerts.push(alert);
    }
  }
  return alerts;
}

function uniqueGapAlerts(alerts: GapAlert[]): GapAlert[] {
  const seen = new Set<string>();
  const unique: GapAlert[] = [];

  for (const alert of alerts) {
    const signature = gapAlertSignature(alert);
    if (seen.has(signature)) continue;
    seen.add(signature);
    unique.push(alert);
  }

  return unique;
}

function alertDirection(alert: GapAlert): TradePlanDirection | undefined {
  if (alert.left.length && !alert.right.length) return 'long';
  if (alert.right.length && !alert.left.length) return 'short';
  return undefined;
}

function decentraderIntrusionCandleFilterEnabled(): boolean {
  return parseBool(process.env.DECENTRADER_INTRUSION_CANDLE_FILTER_ENABLED, false);
}

export function decentraderRegularIntrusionEmailEnabled(): boolean {
  return informationalEmailsEnabled() && parseBool(process.env.DECENTRADER_REGULAR_INTRUSION_EMAIL_ENABLED, false);
}

function decentraderIntrusionCandleSource(): 'binance-futures' | 'dydx' {
  const configured = String(process.env.DECENTRADER_INTRUSION_CANDLE_SOURCE || 'binance-futures')
    .trim()
    .toLowerCase();
  return configured === 'dydx' ? 'dydx' : 'binance-futures';
}

function decentraderIntrusionVolumeDeltaEnabled(): boolean {
  return parseBool(process.env.DECENTRADER_INTRUSION_VOLUME_DELTA_ENABLED, true);
}

function decentraderIntrusionMaxExecutionDelayHours(): number {
  return envPositiveNumber('DECENTRADER_INTRUSION_MAX_EXECUTION_DELAY_HOURS', 8);
}

function decentraderIntrusionMaxPriceDriftPct(): number {
  return envFraction('DECENTRADER_INTRUSION_MAX_PRICE_DRIFT_PCT', 0.04);
}

function intrusionHourlyCandleForTimestamp(
  candles: DydxRsiCandle[] | undefined,
  timestamp: string,
  offsetHours = 0
): DydxRsiCandle | undefined {
  if (!candles?.length) return undefined;
  const timestampMs = coinGlassFrameTimeMs(timestamp);
  if (timestampMs === undefined) return undefined;
  const targetMs = timestampMs + offsetHours * 60 * 60 * 1000;
  return candles.find((candle) => Date.parse(candle.startedAt) === targetMs);
}

function intrusionCandleOpenClose(candle: DydxRsiCandle | undefined): CandleOpenClose | undefined {
  if (!candle) return undefined;
  const open = parseNumber(candle.open);
  const close = parseNumber(candle.close);
  if (open === undefined || close === undefined) return undefined;
  return { open, close, source: candle.source || 'dydx' };
}

export function intrusionCandleReview(
  rows: DecentraderRow[],
  alert: GapAlert,
  enabled = decentraderIntrusionCandleFilterEnabled(),
  hourlyCandles?: DydxRsiCandle[],
  delayCutoffAt?: string,
  requireVolumeDelta = false
): IntrusionCandleReview {
  const direction = alertDirection(alert);
  const frameIndex =
    Number.isFinite(alert.frameIndex)
      ? alert.frameIndex
      : rows.findIndex((row) => String(row.timestamp || '') === alert.timestamp);
  const intrusionCandle = intrusionHourlyCandleForTimestamp(hourlyCandles, alert.timestamp, 0);
  const nextCandle = intrusionHourlyCandleForTimestamp(hourlyCandles, alert.timestamp, 1);
  const authoritativeIntrusionOpenClose = intrusionCandleOpenClose(intrusionCandle);
  const authoritativeNextOpenClose = intrusionCandleOpenClose(nextCandle);
  const intrusionOpenClose = authoritativeIntrusionOpenClose || rowOpenClose(rows[frameIndex], rows[frameIndex - 1]);
  const nextOpenClose = authoritativeNextOpenClose || rowOpenClose(rows[frameIndex + 1], rows[frameIndex]);
  const intrusionColor = candleColor(intrusionOpenClose);
  const nextColor = candleColor(nextOpenClose);
  const nextTimestamp = nextCandle?.startedAt || rows[frameIndex + 1]?.timestamp;
  const source =
    intrusionOpenClose?.source || nextOpenClose?.source || 'unknown';

  if (!enabled) {
    return {
      enabled,
      status: 'DISABLED',
      direction,
      intrusionColor,
      nextColor,
      delayCutoffAt,
      intrusionTimestamp: alert.timestamp,
      nextTimestamp,
      source,
      reason: 'Intrusion candle filter is disabled.'
    };
  }

  if (!direction) {
    return {
      enabled,
      status: 'FAIL',
      direction,
      intrusionColor,
      nextColor,
      delayCutoffAt,
      intrusionTimestamp: alert.timestamp,
      nextTimestamp,
      source,
      reason: 'Mixed left/right intrusion; candle confirmation needs a one-sided direction.'
    };
  }

  const expectedColor: CandleColor = direction === 'long' ? 'green' : 'red';
  if (!hourlyCandles?.length) {
    return {
      enabled,
      status: 'PENDING',
      direction,
      expectedColor,
      intrusionColor,
      nextColor,
      delayCutoffAt,
      intrusionTimestamp: alert.timestamp,
      nextTimestamp,
      source,
      volumeDeltaEnabled: requireVolumeDelta,
      reason: 'Waiting for authoritative 1H candle data to confirm the intrusion.'
    };
  }

  const intrusionStartMs = coinGlassFrameTimeMs(alert.timestamp);
  const delayCutoffMs = Date.parse(String(delayCutoffAt || ''));
  if (intrusionStartMs === undefined || !Number.isFinite(delayCutoffMs)) {
    return {
      enabled,
      status: 'PENDING',
      direction,
      expectedColor,
      intrusionColor,
      nextColor,
      delayCutoffAt,
      intrusionTimestamp: alert.timestamp,
      nextTimestamp,
      source,
      reason: 'Waiting for The Delay cutoff to be fixed before reviewing closed candles.'
    };
  }

  if (frameIndex < 1 || !rows[frameIndex]) {
    return {
      enabled,
      status: 'PENDING',
      direction,
      expectedColor,
      intrusionColor,
      nextColor,
      delayCutoffAt,
      intrusionTimestamp: alert.timestamp,
      nextTimestamp,
      source,
      reason: 'Intrusion frame is not available yet.'
    };
  }

  const hourMs = 60 * 60 * 1000;
  const expectedClosedCandles = Math.floor(
    Math.max(0, (delayCutoffMs - intrusionStartMs) / hourMs) + 1e-9
  );
  if (expectedClosedCandles < 1) {
    return {
      enabled,
      status: 'FAIL',
      direction,
      expectedColor,
      intrusionColor,
      nextColor,
      closedCandlesChecked: expectedClosedCandles,
      delayCutoffAt,
      intrusionTimestamp: alert.timestamp,
      nextTimestamp,
      source,
      reason: 'The Delay contained no fully closed 1H candles; at least 1 is required.'
    };
  }

  const candlesByStartedAt = new Map(
    hourlyCandles.map((candle) => [Date.parse(candle.startedAt), candle])
  );
  const closedCandles: DydxRsiCandle[] = [];
  for (let offset = 0; offset < expectedClosedCandles; offset += 1) {
    const expectedStartedAt = intrusionStartMs + offset * hourMs;
    const candle = candlesByStartedAt.get(expectedStartedAt);
    if (!candle || !intrusionCandleOpenClose(candle)) {
      return {
        enabled,
        status: 'PENDING',
        direction,
        expectedColor,
        intrusionColor,
        nextColor,
        closedCandlesChecked: closedCandles.length,
        delayCutoffAt,
        intrusionTimestamp: alert.timestamp,
        nextTimestamp,
        source: hourlyCandles[0]?.source || 'dydx',
        volumeDeltaEnabled: requireVolumeDelta,
        reason: `Waiting for complete authoritative 1H candle data for The Delay window (${closedCandles.length}/${expectedClosedCandles} available).`
      };
    }
    closedCandles.push(candle);
  }

  const reviewSource = closedCandles[0]?.source || 'dydx';
  const candleColors = closedCandles.map((candle) => candleColor(intrusionCandleOpenClose(candle)));
  const candleTimestamps = closedCandles.map((candle) => candle.startedAt);
  const candleOpens = closedCandles.map((candle) => parseNumber(candle.open));
  const candleCloses = closedCandles.map((candle) => parseNumber(candle.close));
  const quoteVolume = closedCandles.map((candle) => parseNumber(candle.quoteVolume));
  const volumeDeltaQuote = closedCandles.map((candle) => parseNumber(candle.volumeDeltaQuote));
  if (requireVolumeDelta && volumeDeltaQuote.some((value) => value === undefined)) {
    return {
      enabled,
      status: 'PENDING',
      direction,
      expectedColor,
      intrusionColor: candleColors[0],
      nextColor: candleColors[1],
      candleColors,
      candleTimestamps,
      candleOpens: candleOpens.filter((value): value is number => value !== undefined),
      candleCloses: candleCloses.filter((value): value is number => value !== undefined),
      quoteVolume: quoteVolume.filter((value): value is number => value !== undefined),
      closedCandlesChecked: closedCandles.length,
      delayCutoffAt,
      intrusionTimestamp: alert.timestamp,
      nextTimestamp: candleTimestamps[1],
      source: reviewSource,
      volumeDeltaEnabled: true,
      reason: 'Waiting for complete Binance taker-volume delta data for every closed candle in The Delay.'
    };
  }
  const completeVolumeDeltaQuote = volumeDeltaQuote.filter((value): value is number => value !== undefined);
  const volumeDeltaColors = requireVolumeDelta
    ? completeVolumeDeltaQuote.map((value) => (value > 0 ? 'green' : value < 0 ? 'red' : 'flat')) as CandleColor[]
    : undefined;
  const firstMismatchIndex = candleColors.findIndex((color) => color !== expectedColor);
  const firstMismatchTimestamp =
    firstMismatchIndex >= 0 ? candleTimestamps[firstMismatchIndex] : undefined;
  const firstVolumeDeltaMismatchIndex = volumeDeltaColors?.findIndex((color) => color !== expectedColor) ?? -1;
  const firstVolumeDeltaMismatchTimestamp =
    firstVolumeDeltaMismatchIndex >= 0 ? candleTimestamps[firstVolumeDeltaMismatchIndex] : undefined;

  if (firstMismatchIndex < 0 && firstVolumeDeltaMismatchIndex < 0) {
    return {
      enabled,
      status: 'PASS',
      direction,
      expectedColor,
      intrusionColor: candleColors[0],
      nextColor: candleColors[1],
      candleColors,
      volumeDeltaEnabled: requireVolumeDelta,
      volumeDeltaColors,
      volumeDeltaQuote: requireVolumeDelta ? completeVolumeDeltaQuote : undefined,
      candleOpens: candleOpens.filter((value): value is number => value !== undefined),
      candleCloses: candleCloses.filter((value): value is number => value !== undefined),
      quoteVolume: quoteVolume.filter((value): value is number => value !== undefined),
      candleTimestamps,
      closedCandlesChecked: closedCandles.length,
      delayCutoffAt,
      intrusionTimestamp: alert.timestamp,
      nextTimestamp: candleTimestamps[1],
      source: reviewSource,
      reason: requireVolumeDelta
        ? `All ${closedCandles.length} fully closed 1H candles and Binance taker-volume deltas in The Delay are ${expectedColor}.`
        : `All ${closedCandles.length} fully closed 1H candles in The Delay are ${expectedColor}.`
    };
  }

  return {
    enabled,
    status: 'FAIL',
    direction,
    expectedColor,
    intrusionColor: candleColors[0],
    nextColor: candleColors[1],
    candleColors,
    volumeDeltaEnabled: requireVolumeDelta,
    volumeDeltaColors,
    volumeDeltaQuote: requireVolumeDelta ? completeVolumeDeltaQuote : undefined,
    candleOpens: candleOpens.filter((value): value is number => value !== undefined),
    candleCloses: candleCloses.filter((value): value is number => value !== undefined),
    quoteVolume: quoteVolume.filter((value): value is number => value !== undefined),
    candleTimestamps,
    closedCandlesChecked: closedCandles.length,
    delayCutoffAt,
    firstMismatchTimestamp,
    firstVolumeDeltaMismatchTimestamp,
    intrusionTimestamp: alert.timestamp,
    nextTimestamp: candleTimestamps[1],
    source: reviewSource,
    reason: firstMismatchIndex >= 0
      ? `Expected every closed candle in The Delay to be ${expectedColor}; got ${candleColors.join(' / ')}.`
      : `Expected every Binance taker-volume delta in The Delay to be ${expectedColor}; got ${volumeDeltaColors?.join(' / ')}.`
  };
}

function tradeClusterStep(span: number): number {
  if (span > 60000) return 1000;
  if (span > 30000) return 500;
  if (span > 12000) return 250;
  return 100;
}

function coinGlassTpConfluenceEnabled(): boolean {
  return parseBool(process.env.COINGLASS_TP_CONFLUENCE_ENABLED, true);
}

function coinGlassTpConfluenceMaxDistanceUsd(): number {
  return envPositiveNumber('COINGLASS_TP_CONFLUENCE_MAX_DISTANCE_USD', 200);
}

function coinGlassTpConfluenceMinUsd(): number {
  return envPositiveNumber('COINGLASS_TP_CONFLUENCE_MIN_USD', coinglassWhaleMinUsd());
}

function coinGlassTpConfluenceLongDurationHours(): number {
  return envPositiveNumber('COINGLASS_TP_CONFLUENCE_LONG_DURATION_HOURS', 14 * 24);
}

const GAP_FIBONACCI_EXTENSION_RATIOS = [1.272, 1.618, 2, 2.618] as const;
const GAP_FIBONACCI_TOLERANCE_PCT = 0.015;

export function gapFibonacciConfluenceForZone(
  direction: 'long' | 'short',
  zonePrice: number,
  gap: Pick<Gap, 'left' | 'right' | 'width'> | undefined,
  priceStep = 50
): FibonacciTpConfluence | undefined {
  if (!gap || !Number.isFinite(zonePrice) || zonePrice <= 0 || gap.width <= 0) return undefined;
  if (direction === 'long' ? zonePrice <= gap.right : zonePrice >= gap.left) return undefined;

  const tolerance = Math.max(priceStep, gap.width * GAP_FIBONACCI_TOLERANCE_PCT);
  let best: FibonacciTpConfluence | undefined;

  for (const ratio of GAP_FIBONACCI_EXTENSION_RATIOS) {
    const fibonacciPrice = direction === 'long'
      ? gap.left + gap.width * ratio
      : gap.right - gap.width * ratio;
    const distance = Math.abs(zonePrice - fibonacciPrice);
    if (distance > tolerance) continue;

    const candidate: FibonacciTpConfluence = {
      source: 'gap-extension',
      ratio,
      price: fibonacciPrice,
      distance,
      tolerance,
      proximity: Math.max(0, 1 - distance / Math.max(1, tolerance))
    };
    if (!best || candidate.distance < best.distance) best = candidate;
  }

  return best;
}

function coinGlassFrameTimeMs(timestamp: any): number | undefined {
  if (!timestamp) return undefined;
  const parsed = Date.parse(String(timestamp).replace(' ', 'T') + 'Z');
  return Number.isFinite(parsed) ? parsed : undefined;
}

function coinGlassLevelVolumeUsd(level: CoinGlassWhaleLevel | CoinGlassWhaleHistoryLevel): number {
  return Math.max(
    numberOrZero(level.volumeUsd),
    numberOrZero((level as CoinGlassWhaleHistoryLevel).maxVolumeUsd)
  );
}

function coinGlassLevelStartMs(level: CoinGlassWhaleLevel | CoinGlassWhaleHistoryLevel): number | undefined {
  const startedAt = normalizeCoinGlassTimestampMs(parseNumber(level.startedAt), NaN);
  if (Number.isFinite(startedAt)) return startedAt;

  const firstSeenAt = Date.parse(String((level as CoinGlassWhaleHistoryLevel).firstSeenAt || ''));
  if (Number.isFinite(firstSeenAt)) return firstSeenAt;

  const updatedAt = Date.parse(String(level.updatedAt || ''));
  return Number.isFinite(updatedAt) ? updatedAt : undefined;
}

function decentraderDelayCoinGlassReviewEnabled(): boolean {
  return parseBool(process.env.DECENTRADER_DELAY_CG_REVIEW_ENABLED, true);
}

function decentraderDelayCoinGlassMinUsd(): number {
  return envPositiveNumber('DECENTRADER_DELAY_CG_MIN_USD', 10_000_000);
}

function delayCoinGlassLevelsInsideGap(
  levels: (CoinGlassWhaleLevel | CoinGlassWhaleHistoryLevel)[],
  gap: Pick<Gap, 'left' | 'right'> | undefined,
  observedAtMs = Date.now()
): DelayCoinGlassLevel[] {
  if (!decentraderDelayCoinGlassReviewEnabled() || !gap) return [];
  const minUsd = decentraderDelayCoinGlassMinUsd();
  const deduped = new Map<string, DelayCoinGlassLevel>();

  for (const level of levels) {
    const price = numberOrZero(level.price);
    const volumeUsd = coinGlassLevelVolumeUsd(level);
    if (price < gap.left || price > gap.right || volumeUsd < minUsd) continue;
    const startedAtMs = coinGlassLevelStartMs(level);
    const durationHours = startedAtMs === undefined
      ? 0
      : Math.max(0, (observedAtMs - startedAtMs) / 3_600_000);
    const key = level.key || coinGlassWhaleLevelKey(level);
    const candidate: DelayCoinGlassLevel = {
      key,
      side: level.side,
      price,
      volumeUsd,
      durationHours
    };
    const previous = deduped.get(key);
    if (!previous || candidate.volumeUsd > previous.volumeUsd) deduped.set(key, candidate);
  }

  return Array.from(deduped.values())
    .sort((a, b) => b.volumeUsd - a.volumeUsd || a.price - b.price);
}

function buildDelayCoinGlassReview(
  direction: TradePlanDirection,
  gap: Pick<Gap, 'left' | 'right'> | undefined,
  currentPrice: number,
  initialLevels: DelayCoinGlassLevel[],
  currentLevels: DelayCoinGlassLevel[]
): DelayCoinGlassReview {
  const initialByKey = new Map(initialLevels.map((level) => [level.key, level]));
  const currentByKey = new Map(currentLevels.map((level) => [level.key, level]));
  const addedLevels = currentLevels.filter((level) => !initialByKey.has(level.key));
  const removedLevels = initialLevels.filter((level) => !currentByKey.has(level.key));
  const persistentLevels = currentLevels.filter((level) => initialByKey.has(level.key));
  const supportLevels: DelayCoinGlassLevel[] = [];
  const frictionLevels: DelayCoinGlassLevel[] = [];
  const otherLevels: DelayCoinGlassLevel[] = [];

  for (const level of currentLevels) {
    const supports = direction === 'long'
      ? level.side === 'buy' && level.price <= currentPrice
      : level.side === 'sell' && level.price >= currentPrice;
    const createsFriction = direction === 'long'
      ? level.side === 'sell' && level.price >= currentPrice
      : level.side === 'buy' && level.price <= currentPrice;
    if (supports) supportLevels.push(level);
    else if (createsFriction) frictionLevels.push(level);
    else otherLevels.push(level);
  }

  const totalUsd = (levels: DelayCoinGlassLevel[]) =>
    levels.reduce((total, level) => total + level.volumeUsd, 0);
  const supportUsd = totalUsd(supportLevels);
  const frictionUsd = totalUsd(frictionLevels);
  const bias: DelayCoinGlassReview['bias'] =
    !currentLevels.length
      ? 'EMPTY'
      : supportUsd > frictionUsd * 1.25
        ? 'SUPPORTIVE'
        : frictionUsd > supportUsd * 1.25
          ? 'FRICTION'
          : 'BALANCED';

  return {
    enabled: decentraderDelayCoinGlassReviewEnabled(),
    minUsd: decentraderDelayCoinGlassMinUsd(),
    gap: gap ? { left: gap.left, right: gap.right } : null,
    currentPrice,
    initialLevelCount: initialLevels.length,
    currentLevelCount: currentLevels.length,
    addedLevels,
    removedLevels,
    persistentLevels,
    supportLevels,
    frictionLevels,
    otherLevels,
    supportUsd,
    frictionUsd,
    addedUsd: totalUsd(addedLevels),
    removedUsd: totalUsd(removedLevels),
    bias
  };
}

function coinGlassLevelsForFrame(
  snapshot: CoinGlassWhaleSnapshot,
  frameTimestamp: any
): (CoinGlassWhaleLevel | CoinGlassWhaleHistoryLevel)[] {
  const frameMs = coinGlassFrameTimeMs(frameTimestamp);
  const graceMs = 70 * 60 * 1000;

  if (frameMs && Array.isArray(snapshot.history) && snapshot.history.length) {
    return snapshot.history.filter((level) => {
      const firstSeenMs = Date.parse(level.firstObservedAt || level.updatedAt);
      const lastSeenMs = Date.parse(level.lastSeenAt || level.updatedAt);
      if (!Number.isFinite(firstSeenMs) || !Number.isFinite(lastSeenMs)) return false;
      return firstSeenMs <= frameMs && frameMs <= lastSeenMs + graceMs;
    });
  }

  return Array.isArray(snapshot.levels) ? snapshot.levels : [];
}

function coinGlassTpConfluenceForZone(
  direction: 'long' | 'short',
  zonePrice: number,
  frameTimestamp: any,
  gap: Gap | undefined,
  levels: (CoinGlassWhaleLevel | CoinGlassWhaleHistoryLevel)[]
): CoinGlassTpConfluence | undefined {
  if (!coinGlassTpConfluenceEnabled()) return undefined;

  const frameMs = coinGlassFrameTimeMs(frameTimestamp) || Date.now();
  const maxDistance = coinGlassTpConfluenceMaxDistanceUsd();
  const minUsd = coinGlassTpConfluenceMinUsd();
  const longDurationHours = coinGlassTpConfluenceLongDurationHours();
  const wantedSide: CoinGlassWhaleSide = direction === 'long' ? 'sell' : 'buy';
  let best: CoinGlassTpConfluence | undefined;

  for (const level of levels) {
    const price = numberOrZero(level.price);
    if (!Number.isFinite(price) || price <= 0) continue;
    if (gap && price > gap.left && price < gap.right) continue;
    if (level.side !== wantedSide) continue;

    const distance = Math.abs(price - zonePrice);
    if (distance > maxDistance) continue;

    const volumeUsd = coinGlassLevelVolumeUsd(level);
    if (volumeUsd < minUsd) continue;

    const startedAtMs = coinGlassLevelStartMs(level);
    const durationHours = startedAtMs && Number.isFinite(startedAtMs)
      ? Math.max(0, (frameMs - startedAtMs) / (60 * 60 * 1000))
      : 0;
    const longDuration = durationHours >= longDurationHours;
    const volumeBoost =
      volumeUsd >= 50_000_000 ? 0.35 :
      volumeUsd >= 35_000_000 ? 0.28 :
      volumeUsd >= 20_000_000 ? 0.2 :
      volumeUsd >= 10_000_000 ? 0.12 :
      0.06;
    const durationBoost =
      longDuration ? 0.35 :
      durationHours >= longDurationHours / 2 ? 0.18 :
      durationHours >= 24 ? 0.08 :
      0;
    const distanceBoost = (1 - distance / Math.max(1, maxDistance)) * 0.1;
    const multiplier = Math.min(1.75, 1 + volumeBoost + durationBoost + Math.max(0, distanceBoost));
    const candidate: CoinGlassTpConfluence = {
      price,
      distance,
      volumeUsd,
      durationHours,
      durationDays: durationHours / 24,
      side: level.side,
      multiplier,
      longDuration
    };

    if (
      !best ||
      candidate.multiplier > best.multiplier ||
      (candidate.multiplier === best.multiplier && candidate.volumeUsd > best.volumeUsd) ||
      (candidate.multiplier === best.multiplier && candidate.volumeUsd === best.volumeUsd && candidate.distance < best.distance)
    ) {
      best = candidate;
    }
  }

  return best;
}

function tradeZonesForFrame(rows: DecentraderRow[], frameIndex: number): { longTp: TradeZone[]; shortTp: TradeZone[] } {
  const frame = rows[frameIndex];
  const price = parseNumber(frame?.ohlc4);
  if (price === undefined) return { longTp: [], shortTp: [] };

  const bars = activeBarsForFrame(rows, frameIndex);
  const firstSeenKeys = firstSeenKeysForFrame(rows, frameIndex);
  const gap = cleanGapForBars(frame, bars);
  const coinGlassSnapshot = coinglassWhaleSnapshot();
  const coinGlassLevels = coinGlassLevelsForFrame(coinGlassSnapshot, frame?.timestamp);
  const prices = [price, ...bars.map((bar) => bar.price)];
  const minPrice = Math.min(...prices);
  const maxPrice = Math.max(...prices);
  const step = tradeClusterStep(maxPrice - minPrice);
  const minDistance = Math.max(100, step * 0.5);
  const leverageWeight = new Map<number, number>([
    [3, 1],
    [5, 1.35],
    [10, 1.7]
  ]);
  const clusters = new Map<
    string,
    {
      direction: 'long' | 'short';
      priceSum: number;
      weightSum: number;
      weighted: number;
      count: number;
      fresh: number;
      leverages: Set<number>;
    }
  >();

  function addCandidate(direction: 'long' | 'short', bar: LiquidityBar): void {
    const isLongTarget = direction === 'long';
    const isCorrectSide = isLongTarget ? bar.side === 'S' && bar.price > price : bar.side === 'L' && bar.price < price;
    if (!isCorrectSide || Math.abs(bar.price - price) < minDistance) return;

    const bucket = Math.round(bar.price / step) * step;
    const key = `${direction}|${bucket}`;
    const weight = leverageWeight.get(bar.leverage) || 1;
    const cluster =
      clusters.get(key) ||
      ({
        direction,
        priceSum: 0,
        weightSum: 0,
        weighted: 0,
        count: 0,
        fresh: 0,
        leverages: new Set<number>()
      } as {
        direction: 'long' | 'short';
        priceSum: number;
        weightSum: number;
        weighted: number;
        count: number;
        fresh: number;
        leverages: Set<number>;
      });

    cluster.priceSum += bar.price * weight;
    cluster.weightSum += weight;
    cluster.weighted += bar.count * weight;
    cluster.count += bar.count;
    cluster.fresh += firstSeenKeys.has(bar.key) ? 1 : 0;
    cluster.leverages.add(bar.leverage);
    clusters.set(key, cluster);
  }

  for (const bar of bars) {
    addCandidate('long', bar);
    addCandidate('short', bar);
  }

  const zones = Array.from(clusters.values()).map((cluster) => {
    const zonePrice = Math.round(cluster.priceSum / cluster.weightSum / 50) * 50;
    const distance = Math.abs(zonePrice - price);
    const distancePct = distance / Math.max(1, price);
    const distanceFactor = Math.max(0.35, 1 - Math.min(distancePct / 0.22, 1) * 0.65);
    const overlapFactor = 1 + Math.max(0, cluster.leverages.size - 1) * 0.22;
    const freshFactor = 1 + Math.min(cluster.fresh, 3) * 0.12;
    let gapFactor = 1;

    if (gap) {
      const edge = cluster.direction === 'long' ? gap.right : gap.left;
      const edgeDistance = Math.abs(zonePrice - edge);
      gapFactor += Math.max(0, 1 - edgeDistance / (step * 6)) * 0.25;
    }

    return {
      direction: cluster.direction,
      rank: 0,
      price: zonePrice,
      count: cluster.count,
      score: Math.max(1, Math.round(cluster.weighted * overlapFactor * distanceFactor * freshFactor * gapFactor)),
      distance,
      leverages: Array.from(cluster.leverages).sort((a, b) => a - b),
      fresh: cluster.fresh
    } as TradeZone;
  });

  function gapEdgeTakeProfit(direction: 'long' | 'short'): TradeZone | undefined {
    if (!gap) return undefined;

    const edge = direction === 'long' ? gap.rightEdge : gap.leftEdge;
    const edgePrice = direction === 'long' ? gap.right : gap.left;
    const frontRunBuffer = Math.max(
      decentraderTp1EdgeFrontRunUsd(),
      price * decentraderTp1EdgeFrontRunPct()
    );
    const frontRunPrice = direction === 'long'
      ? Math.floor((edgePrice - frontRunBuffer) / 50) * 50
      : Math.ceil((edgePrice + frontRunBuffer) / 50) * 50;
    const isStillAhead = direction === 'long'
      ? frontRunPrice > price
      : frontRunPrice < price;
    if (!isStillAhead) return undefined;

    return {
      direction,
      rank: 0,
      price: frontRunPrice,
      count: edge.count,
      score: Math.max(1, edge.count),
      selectionScore: Math.max(1, edge.count),
      peak: false,
      edge: true,
      edgePrice,
      frontRunBuffer,
      continuation: false,
      distance: Math.abs(frontRunPrice - price),
      leverages: [edge.leverage],
      fresh: firstSeenKeys.has(edge.key) ? 1 : 0
    };
  }

  function ranked(direction: 'long' | 'short'): TradeZone[] {
    const priceOrdered = zones
      .filter((zone) => zone.direction === direction)
      .sort((a, b) => a.price - b.price || b.score - a.score);
    const strongestScore = Math.max(0, ...priceOrdered.map((zone) => zone.score));
    const minimumRelativeScore = Math.max(2, strongestScore * 0.2);

    const eligible = priceOrdered
      .filter((zone) =>
        zone.score >= minimumRelativeScore ||
        zone.leverages.length >= 2 ||
        (zone.fresh > 0 && zone.count >= 2)
      )
      .map((zone) => {
        const index = priceOrdered.findIndex((candidate) => candidate.price === zone.price);
        const previous = index > 0 ? priceOrdered[index - 1] : undefined;
        const next = index >= 0 && index < priceOrdered.length - 1 ? priceOrdered[index + 1] : undefined;
        const peak =
          (!previous || zone.score >= previous.score) &&
          (!next || zone.score >= next.score) &&
          Boolean(previous || next);
        const overlapBoost = 1 + Math.max(0, zone.leverages.length - 1) * 0.08;
        const freshBoost = 1 + Math.min(zone.fresh, 3) * 0.05;
        const peakBoost = peak ? 1.18 : 1;
        const baseSelectionScore = zone.score * overlapBoost * freshBoost * peakBoost;
        const cgConfluence = coinGlassTpConfluenceForZone(
          direction,
          zone.price,
          frame?.timestamp,
          gap,
          coinGlassLevels
        );
        const fibConfluence = gapFibonacciConfluenceForZone(direction, zone.price, gap, step);

        return {
          ...zone,
          peak,
          cgConfluence,
          fibConfluence,
          selectionScore: Math.round(baseSelectionScore * (cgConfluence?.multiplier || 1))
        };
      });

    const maxLevels = decentraderMaxTpLevels();
    const edgeTp = gapEdgeTakeProfit(direction);
    const beyondEdgeEligible = edgeTp && decentraderTpBeyondEdgeOnly()
      ? eligible.filter((zone) =>
          direction === 'long'
            ? zone.price > edgeTp.edgePrice!
            : zone.price < edgeTp.edgePrice!
        )
      : eligible;
    const fallbackEligible = edgeTp && decentraderTpBeyondEdgeOnly()
      ? eligible.filter((zone) =>
          direction === 'long'
            ? zone.price <= edgeTp.edgePrice!
            : zone.price >= edgeTp.edgePrice!
        )
      : [];
    const usingBeyondEdgeZones = beyondEdgeEligible.length > 0;
    const continuationEligible = usingBeyondEdgeZones ? beyondEdgeEligible : eligible;
    const selected = new Map<number, TradeZone>();
    const minSpacing = Math.max(step * 2, price * decentraderTpMinSpacingPct());

    function analyticalPriority(zone: TradeZone): number {
      const cg = zone.cgConfluence;
      const cgVolumeScore = cg ? Math.min(350, Math.log10(Math.max(1, cg.volumeUsd / 1_000_000)) * 85) : 0;
      const cgDurationScore = cg ? Math.min(220, cg.durationDays * 8) : 0;
      const cgDistanceScore = cg ? Math.max(0, 80 - cg.distance * 0.25) : 0;
      const peakScore = zone.peak ? 120 : 0;
      const overlapScore = Math.max(0, zone.leverages.length - 1) * 90;
      const leverage10Score = zone.leverages.includes(10) ? 70 : 0;
      const freshScore = Math.min(zone.fresh, 3) * 25;
      return (
        (zone.selectionScore || zone.score) +
        cgVolumeScore +
        cgDurationScore +
        cgDistanceScore +
        peakScore +
        overlapScore +
        leverage10Score +
        freshScore
      );
    }

    function hasEnoughSpacing(zone: TradeZone): boolean {
      if (edgeTp && Math.abs(edgeTp.price - zone.price) < minSpacing) return false;
      return Array.from(selected.values()).every((selectedZone) =>
        Math.abs(selectedZone.price - zone.price) >= minSpacing ||
        Boolean(zone.cgConfluence && selectedZone.cgConfluence && Math.abs(selectedZone.price - zone.price) >= step)
      );
    }

    for (const zone of continuationEligible
      .sort((a, b) =>
        analyticalPriority(b) - analyticalPriority(a) ||
        Number(Boolean(b.cgConfluence)) - Number(Boolean(a.cgConfluence)) ||
        (b.cgConfluence?.volumeUsd || 0) - (a.cgConfluence?.volumeUsd || 0) ||
        (b.cgConfluence?.durationHours || 0) - (a.cgConfluence?.durationHours || 0) ||
        b.score - a.score ||
        a.distance - b.distance
      )) {
      if (!hasEnoughSpacing(zone)) continue;
      selected.set(zone.price, { ...zone, continuation: Boolean(edgeTp && usingBeyondEdgeZones) });
      if (selected.size >= maxLevels) break;
    }

    if (edgeTp && selected.size < maxLevels) {
      for (const zone of fallbackEligible
        .sort((a, b) =>
          (b.selectionScore || b.score) - (a.selectionScore || a.score) ||
          b.score - a.score ||
          a.distance - b.distance
        )) {
        if (!hasEnoughSpacing(zone)) continue;
        selected.set(zone.price, { ...zone, continuation: false });
        if (selected.size >= maxLevels) break;
      }
    }

    const rankedZones = Array.from(selected.values())
      .sort((a, b) => {
        if (direction === 'long') return a.price - b.price || b.score - a.score;
        return b.price - a.price || b.score - a.score;
      });
    const withGapEdgeTp = edgeTp
      ? [
          edgeTp,
          ...rankedZones.filter((zone) =>
            Math.abs(zone.price - edgeTp.price) > 1e-9 &&
            Math.abs(zone.price - edgeTp.edgePrice!) > 1e-9
          )
        ].slice(0, maxLevels)
      : rankedZones;

    return withGapEdgeTp.map((zone, index) => ({ ...zone, rank: index + 1 }));
  }

  return {
    longTp: ranked('long'),
    shortTp: ranked('short')
  };
}

function detectTpHits(rows: DecentraderRow[], frameIndex: number): TpHit[] {
  if (frameIndex <= 0) return [];

  const previousFrame = rows[frameIndex - 1];
  const currentFrame = rows[frameIndex];
  const previousPrice = parseNumber(previousFrame?.ohlc4);
  const currentPrice = parseNumber(currentFrame?.ohlc4);
  if (previousPrice === undefined || currentPrice === undefined) return [];

  const previousZones = tradeZonesForFrame(rows, frameIndex - 1);
  const hits: TpHit[] = [];
  const timestamp = String(currentFrame.timestamp || '');

  for (const zone of previousZones.longTp) {
    if (previousPrice < zone.price && currentPrice >= zone.price) {
      hits.push({
        timestamp,
        timestampNl: nlTime(currentFrame.timestamp),
        price: currentPrice,
        previousPrice,
        direction: 'long',
        label: `L TP${zone.rank}`,
        zone
      });
    }
  }

  for (const zone of previousZones.shortTp) {
    if (previousPrice > zone.price && currentPrice <= zone.price) {
      hits.push({
        timestamp,
        timestampNl: nlTime(currentFrame.timestamp),
        price: currentPrice,
        previousPrice,
        direction: 'short',
        label: `S TP${zone.rank}`,
        zone
      });
    }
  }

  return hits;
}

function tpHitsSince(rows: DecentraderRow[], lastDataTimestamp?: string): TpHit[] {
  if (rows.length < 2) return [];

  let startIndex = rows.length - 1;
  if (lastDataTimestamp) {
    const lastIndex = rows.findIndex((row) => String(row.timestamp || '') === lastDataTimestamp);
    startIndex = lastIndex >= 0 ? lastIndex : rows.length - 1;
  }

  const hits: TpHit[] = [];
  for (let frameIndex = Math.max(1, startIndex); frameIndex < rows.length; frameIndex += 1) {
    hits.push(...detectTpHits(rows, frameIndex));
  }

  return hits;
}

function compactMoney(value: number | undefined): string {
  const parsed = Number(value);
  if (!Number.isFinite(parsed) || parsed <= 0) return '$0';
  if (parsed >= 1_000_000_000) {
    return '$' + (parsed / 1_000_000_000).toFixed(parsed >= 10_000_000_000 ? 0 : 1) + 'B';
  }
  if (parsed >= 1_000_000) {
    return '$' + (parsed / 1_000_000).toFixed(parsed >= 10_000_000 ? 0 : 1) + 'M';
  }
  if (parsed >= 1_000) {
    return '$' + (parsed / 1_000).toFixed(parsed >= 10_000 ? 0 : 1) + 'K';
  }
  return '$' + parsed.toFixed(2);
}

function liquidityShare(value: number, total: number): number {
  if (!Number.isFinite(value) || !Number.isFinite(total) || total <= 0) return 0;
  return value / total;
}

function liquidityBalanceSignature(stats: LiquidityBalanceStats): string {
  return [
    stats.timestamp,
    stats.previousDirection || '-',
    stats.direction,
    Math.round(stats.longUsd),
    Math.round(stats.shortUsd),
    stats.splitMode
  ].join('|');
}

function liquidityFlipLabel(previous: 'long' | 'short' | undefined, current: LiquidityBalanceDirection): string {
  if (!previous || current === 'balanced') return 'FLIP';
  return `FLIP ${previous.toUpperCase()}-${current.toUpperCase()}`;
}

function latestOneHourLiquidityBalance(rows: DecentraderRow[]): LiquidityBalanceStats | undefined {
  const frameIndex = rows.length - 1;
  if (frameIndex <= 0) return undefined;

  const previousFrame = rows[frameIndex - 1];
  const currentFrame = rows[frameIndex];
  const price = parseNumber(currentFrame?.ohlc4);
  if (price === undefined) return undefined;

  const previousBars = activeBarsForFrame(rows, frameIndex - 1);
  const currentBars = activeBarsForFrame(rows, frameIndex);
  const gap = cleanGapForBars(currentFrame, currentBars);
  const split = gap
    ? { mode: 'gap edges' as const, longMax: gap.left, shortMin: gap.right }
    : { mode: 'current price' as const, longMax: price, shortMin: price };
  const previousCounts = new Map(previousBars.map((bar) => [bar.key, bar.count || 0]));

  let longUsd = 0;
  let shortUsd = 0;

  for (const bar of currentBars) {
    const newCount = Math.max(0, (bar.count || 0) - (previousCounts.get(bar.key) || 0));
    if (!newCount) continue;

    const estimatedUsd = bar.price * newCount;
    if (bar.side === 'L' && bar.price <= split.longMax) {
      longUsd += estimatedUsd;
    } else if (bar.side === 'S' && bar.price >= split.shortMin) {
      shortUsd += estimatedUsd;
    }
  }

  const totalUsd = longUsd + shortUsd;
  const longShare = liquidityShare(longUsd, totalUsd);
  const shortShare = liquidityShare(shortUsd, totalUsd);
  const dominanceBuffer = 1.08;
  const direction: LiquidityBalanceDirection =
    longUsd > shortUsd * dominanceBuffer
      ? 'long'
      : shortUsd > longUsd * dominanceBuffer
        ? 'short'
        : 'balanced';

  return {
    timestamp: String(currentFrame.timestamp || ''),
    timestampNl: nlTime(currentFrame.timestamp),
    price,
    windowHours: 1,
    splitMode: split.mode,
    longUsd,
    shortUsd,
    totalUsd,
    longShare,
    shortShare,
    netUsd: Math.abs(longUsd - shortUsd),
    direction,
    gap: gap
      ? {
          left: gap.left,
          right: gap.right,
          width: gap.width
        }
      : undefined
  };
}

function liquidityBalanceFlipBody(stats: LiquidityBalanceStats, symbol: string): string {
  const flipLabel = liquidityFlipLabel(stats.previousDirection, stats.direction);
  const lines = [
    flipLabel,
    '',
    `Decentrader ${symbol.toUpperCase()} 1H liquidity balance flip`,
    `Time: ${stats.timestampNl} (${stats.timestamp} UTC)`,
    `Flip: ${stats.previousDirection?.toUpperCase()} -> ${stats.direction.toUpperCase()}`,
    `Price: ${money(stats.price)}`,
    `Long side: ${compactMoney(stats.longUsd)} (${Math.round(stats.longShare * 100)}% share)`,
    `Short side: ${compactMoney(stats.shortUsd)} (${Math.round(stats.shortShare * 100)}% share)`,
    `Net difference: ${compactMoney(stats.netUsd)}`,
    `Window: ${stats.windowHours}H`,
    `Split: ${stats.splitMode}`
  ];

  if (stats.gap) {
    lines.push(
      `Gap: ${money(stats.gap.left)} -> ${money(stats.gap.right)} (${money(stats.gap.width)})`
    );
  }

  lines.push('', 'Bron: https://www.decentrader.com/liquidity-maps/?coin=btc');
  lines.push('Let op: dit is een liquidity-balance event, geen automatisch trade-advies.');
  return lines.join('\n');
}

function rowHighLow(row: DecentraderRow): { high: number; low: number; price: number } | undefined {
  const price = parseNumber(row?.ohlc4);
  if (price === undefined) return undefined;

  const high = Math.max(
    price,
    parseNumber(row?.highRef) ?? price,
    parseNumber(row?.high) ?? price,
    parseNumber(row?.h) ?? price
  );
  const low = Math.min(
    price,
    parseNumber(row?.lowRef) ?? price,
    parseNumber(row?.low) ?? price,
    parseNumber(row?.l) ?? price
  );

  return { high, low, price };
}

function rowCandleHighLow(row: DecentraderRow): { high: number; low: number; price: number } | undefined {
  const price = parseNumber(row?.ohlc4);
  if (price === undefined) return undefined;

  const high = Math.max(
    price,
    parseNumber(row?.high) ?? price,
    parseNumber(row?.h) ?? price
  );
  const low = Math.min(
    price,
    parseNumber(row?.low) ?? price,
    parseNumber(row?.l) ?? price
  );

  return { high, low, price };
}

function rowOpenClose(
  row: DecentraderRow | undefined,
  previousRow?: DecentraderRow
): CandleOpenClose | undefined {
  const close =
    parseNumber(row?.close) ??
    parseNumber(row?.c) ??
    parseNumber(row?.ohlc4);
  if (close === undefined) return undefined;

  const explicitOpen =
    parseNumber(row?.open) ??
    parseNumber(row?.o);
  if (explicitOpen !== undefined) {
    return { open: explicitOpen, close, source: 'ohlc' };
  }

  const previousClose =
    parseNumber(previousRow?.close) ??
    parseNumber(previousRow?.c) ??
    parseNumber(previousRow?.ohlc4);
  if (previousClose !== undefined) {
    return { open: previousClose, close, source: 'price-delta' };
  }

  return undefined;
}

function candleColor(openClose: CandleOpenClose | undefined): CandleColor {
  if (!openClose) return 'unknown';
  if (openClose.close > openClose.open) return 'green';
  if (openClose.close < openClose.open) return 'red';
  return 'flat';
}

function backtestTpZones(rows: DecentraderRow[], options: TpBacktestOptions = {}): any {
  const lookaheadBars = Math.max(1, Math.min(240, Math.floor(options.lookaheadBars || 48)));
  const maxTrades = Math.max(1, Math.min(1000, Math.floor(options.maxTrades || 300)));
  const trades: any[] = [];
  const byRank = new Map<number, any>();
  const byFeature = {
    peak: { candidates: 0, hitsBeforeStop: 0 },
    overlap2Plus: { candidates: 0, hitsBeforeStop: 0 },
    fresh: { candidates: 0, hitsBeforeStop: 0 },
    fibGapExtensionTp2Plus: { candidates: 0, hitsBeforeStop: 0 },
    noFibGapExtensionTp2Plus: { candidates: 0, hitsBeforeStop: 0 }
  };
  const byFibRatio = new Map<number, { ratio: number; candidates: number; hitsBeforeStop: number }>();

  function rankStats(rank: number): any {
    const existing =
      byRank.get(rank) ||
      {
        rank,
        candidates: 0,
        hitsBeforeStop: 0,
        ambiguousSameBar: 0,
        avgBarsToHit: 0,
        avgSelectionScore: 0,
        avgDistancePct: 0
      };
    byRank.set(rank, existing);
    return existing;
  }

  for (
    let frameIndex = rows.length - 1 - lookaheadBars;
    frameIndex >= 1 && trades.length < maxTrades;
    frameIndex -= 1
  ) {
    const alert = detectGapIntrusion(rows, frameIndex);
    const direction = mapDirectionFromAlert(alert);
    if (!alert || !direction) continue;

    const entry = rowHighLow(rows[frameIndex]);
    if (!entry) continue;

    const stop = buildFractalStop(rows, frameIndex, direction, entry.price);
    if (!stop.valid || !stop.price) continue;

    const zones = tradeZonesForFrame(rows, frameIndex);
    const takeProfits = direction === 'long' ? zones.longTp : zones.shortTp;
    if (!takeProfits.length) continue;

    const tpResults = takeProfits.map((zone) => ({
      label: `${direction === 'long' ? 'L' : 'S'} TP${zone.rank}`,
      rank: zone.rank,
      price: zone.price,
      score: zone.score,
      selectionScore: zone.selectionScore || zone.score,
      peak: Boolean(zone.peak),
      fresh: zone.fresh,
      leverages: zone.leverages,
      fibConfluence: zone.fibConfluence,
      distancePct: Math.abs(zone.price - entry.price) / Math.max(1, entry.price),
      hit: false,
      hitBeforeStop: false,
      ambiguousSameBar: false,
      barsToHit: null as number | null
    }));

    let stopHitAt: number | null = null;
    let stopped = false;

    for (
      let offset = 1;
      offset <= lookaheadBars && frameIndex + offset < rows.length;
      offset += 1
    ) {
      const future = rowHighLow(rows[frameIndex + offset]);
      if (!future) continue;

      const stopTouched = direction === 'long'
        ? future.low <= stop.price
        : future.high >= stop.price;

      for (const tp of tpResults) {
        if (tp.hit) continue;

        const tpTouched = direction === 'long'
          ? future.high >= tp.price
          : future.low <= tp.price;

        if (!tpTouched) continue;

        tp.hit = true;
        tp.barsToHit = offset;
        tp.ambiguousSameBar = stopTouched;
        tp.hitBeforeStop = !stopped && !stopTouched;
      }

      if (stopTouched) {
        stopHitAt = offset;
        stopped = true;
        break;
      }
    }

    for (const tp of tpResults) {
      const stats = rankStats(tp.rank);
      stats.candidates += 1;
      stats.hitsBeforeStop += tp.hitBeforeStop ? 1 : 0;
      stats.ambiguousSameBar += tp.ambiguousSameBar ? 1 : 0;
      stats.avgSelectionScore += tp.selectionScore;
      stats.avgDistancePct += tp.distancePct;
      stats.avgBarsToHit += tp.hitBeforeStop && tp.barsToHit ? tp.barsToHit : 0;

      if (tp.peak) {
        byFeature.peak.candidates += 1;
        byFeature.peak.hitsBeforeStop += tp.hitBeforeStop ? 1 : 0;
      }
      if (tp.leverages.length >= 2) {
        byFeature.overlap2Plus.candidates += 1;
        byFeature.overlap2Plus.hitsBeforeStop += tp.hitBeforeStop ? 1 : 0;
      }
      if (tp.fresh > 0) {
        byFeature.fresh.candidates += 1;
        byFeature.fresh.hitsBeforeStop += tp.hitBeforeStop ? 1 : 0;
      }
      if (tp.rank > 1) {
        const fibFeature = tp.fibConfluence
          ? byFeature.fibGapExtensionTp2Plus
          : byFeature.noFibGapExtensionTp2Plus;
        fibFeature.candidates += 1;
        fibFeature.hitsBeforeStop += tp.hitBeforeStop ? 1 : 0;
      }
      if (tp.fibConfluence) {
        const ratio = tp.fibConfluence.ratio;
        const ratioStats =
          byFibRatio.get(ratio) ||
          { ratio, candidates: 0, hitsBeforeStop: 0 };
        ratioStats.candidates += 1;
        ratioStats.hitsBeforeStop += tp.hitBeforeStop ? 1 : 0;
        byFibRatio.set(ratio, ratioStats);
      }
    }

    trades.push({
      timestamp: alert.timestamp,
      timestampNl: alert.timestampNl,
      direction,
      entryPrice: entry.price,
      stopPrice: stop.price,
      stopHitAt,
      lookaheadBars,
      gap: {
        left: alert.previousGap.left,
        right: alert.previousGap.right,
        width: alert.previousGap.width
      },
      takeProfits: tpResults
    });
  }

  trades.reverse();

  const rankSummary = Array.from(byRank.values()).map((stats) => ({
    ...stats,
    hitRateBeforeStop: stats.candidates ? stats.hitsBeforeStop / stats.candidates : 0,
    ambiguousRate: stats.candidates ? stats.ambiguousSameBar / stats.candidates : 0,
    avgSelectionScore: stats.candidates ? stats.avgSelectionScore / stats.candidates : 0,
    avgDistancePct: stats.candidates ? stats.avgDistancePct / stats.candidates : 0,
    avgBarsToHit: stats.hitsBeforeStop ? stats.avgBarsToHit / stats.hitsBeforeStop : null
  }));

  const featureSummary = Object.fromEntries(
    Object.entries(byFeature).map(([key, stats]) => [
      key,
      {
        ...stats,
        hitRateBeforeStop: stats.candidates ? stats.hitsBeforeStop / stats.candidates : 0
      }
    ])
  );
  const fibonacciSummary = Array.from(byFibRatio.values())
    .sort((a, b) => a.ratio - b.ratio)
    .map((stats) => ({
      ...stats,
      hitRateBeforeStop: stats.candidates ? stats.hitsBeforeStop / stats.candidates : 0
    }));

  return {
    ok: true,
    methodology:
      'Historical Decentrader edge replay. For each edge alert, the current TP selector is frozen, then future candles are scanned for TP touches before the fractal SL. Same-candle TP+SL is treated as ambiguous, not a clean hit. Gap Fibonacci extensions are observe-only features and do not influence TP selection.',
    lookaheadBars,
    maxTrades,
    tradeCount: trades.length,
    rankSummary,
    featureSummary,
    fibonacciSummary,
    trades: trades.slice(-50)
  };
}

function decentraderRsiStudyEnabled(): boolean {
  return parseBool(process.env.DECENTRADER_RSI_STUDY_ENABLED, true);
}

function decentraderMasterRsiScannerEnabled(): boolean {
  return parseBool(process.env.DECENTRADER_MASTER_RSI_SCANNER_ENABLED, true);
}

function decentraderRsiPeriod(): number {
  return Math.max(2, Math.min(50, Math.floor(envPositiveNumber('DECENTRADER_RSI_PERIOD', 14))));
}

function decentraderRsiZoneLow(): number {
  return clamp(envPositiveNumber('DECENTRADER_RSI_ZONE_LOW', 45), 1, 99);
}

function decentraderRsiZoneHigh(): number {
  return clamp(envPositiveNumber('DECENTRADER_RSI_ZONE_HIGH', 55), 1, 99);
}

function decentraderMasterRsiZoneLow(): number {
  return clamp(envPositiveNumber('DECENTRADER_MASTER_RSI_ZONE_LOW', 48), 1, 99);
}

function decentraderMasterRsiZoneHigh(): number {
  return clamp(envPositiveNumber('DECENTRADER_MASTER_RSI_ZONE_HIGH', 52), 1, 99);
}

function decentraderMasterRsiMaxIntrusions(): number {
  return Math.max(1, Math.min(25, Math.floor(envPositiveNumber('DECENTRADER_MASTER_RSI_MAX_INTRUSIONS', 3))));
}

function decentraderRsiStudyCacheMs(): number {
  return envPositiveNumber('DECENTRADER_RSI_STUDY_CACHE_SECONDS', 600) * 1000;
}

function decentraderRsiMarket(): string {
  return String(process.env.DECENTRADER_RSI_MARKET || decentraderTradeMarket() || 'BTC-USD')
    .replace(/_/g, '-')
    .toUpperCase();
}

async function fetchDydxRsiCandles(market: string, resolution: '1HOUR' | '4HOURS' | '1DAY', limit: number): Promise<DydxRsiCandle[]> {
  const response = await axios.get(`${DYDX_INDEXER_URL}/candles/perpetualMarkets/${encodeURIComponent(market)}`, {
    timeout: 30000,
    params: { resolution, limit }
  });
  const candles = response.data?.candles;
  if (!Array.isArray(candles)) {
    throw new Error(`dYdX ${resolution} candle response did not contain candles.`);
  }

  return candles
    .slice()
    .sort((a: DydxRsiCandle, b: DydxRsiCandle) => Date.parse(a.startedAt) - Date.parse(b.startedAt));
}

function decentraderIntrusionCandleMarket(): string {
  return String(
    process.env.DECENTRADER_INTRUSION_CANDLE_MARKET ||
      decentraderTradeMarket() ||
      decentraderRsiMarket() ||
      'BTC-USD'
  )
    .replace(/_/g, '-')
    .toUpperCase();
}

async function fetchDydxHourlyCandlesForIntrusionFilter(): Promise<DydxRsiCandle[] | undefined> {
  const market = decentraderIntrusionCandleMarket();
  const candles = await fetchDydxRsiCandles(market, '1HOUR', 1000);
  return candles.map((candle) => ({ ...candle, source: 'dydx' as const }));
}

function decentraderIntrusionBinanceSymbol(): string {
  return String(process.env.DECENTRADER_INTRUSION_BINANCE_SYMBOL || 'BTCUSDT')
    .replace(/[^a-z0-9]/gi, '')
    .toUpperCase();
}

export function binanceFuturesKlineToIntrusionCandle(kline: any[]): DydxRsiCandle | undefined {
  const startedAtMs = parseNumber(kline?.[0]);
  const open = parseNumber(kline?.[1]);
  const close = parseNumber(kline?.[4]);
  const quoteVolume = parseNumber(kline?.[7]);
  const takerBuyQuoteVolume = parseNumber(kline?.[10]);
  if (
    startedAtMs === undefined ||
    open === undefined ||
    close === undefined ||
    quoteVolume === undefined ||
    takerBuyQuoteVolume === undefined
  ) {
    return undefined;
  }

  return {
    startedAt: new Date(startedAtMs).toISOString(),
    resolution: '1HOUR',
    open: String(open),
    close: String(close),
    source: 'binance-futures',
    quoteVolume,
    volumeDeltaQuote: 2 * takerBuyQuoteVolume - quoteVolume
  };
}

function utcTimestampMs(value: string | undefined): number | undefined {
  if (!value) return undefined;
  const parsed = Date.parse(value.includes('T') ? value : `${value.replace(' ', 'T')}Z`);
  return Number.isFinite(parsed) ? parsed : undefined;
}

export async function fetchBinanceFuturesHourlyCandlesForSymbol(
  rawSymbol: string,
  fromTimestamp?: string
): Promise<DydxRsiCandle[]> {
  const symbol = String(rawSymbol || '')
    .replace(/[^a-z0-9]/gi, '')
    .toUpperCase();
  if (!symbol) throw new Error('Binance Futures intrusion candle symbol is empty.');

  const requestedFromMs = utcTimestampMs(fromTimestamp) ?? Date.now() - 1000 * HOUR_MS;
  const cached = binanceHourlyCandleCache.get(symbol) || [];
  const cachedFirstMs = cached.length ? Date.parse(cached[0].startedAt) : undefined;
  const cachedLastMs = cached.length ? Date.parse(cached[cached.length - 1].startedAt) : undefined;
  const cacheCoversStart = cachedFirstMs !== undefined && cachedFirstMs <= requestedFromMs;
  let fetchFromMs = cacheCoversStart && cachedLastMs !== undefined
    ? Math.max(requestedFromMs, cachedLastMs - HOUR_MS)
    : requestedFromMs;
  const targetMs = Date.now();
  const merged = new Map<number, DydxRsiCandle>();
  for (const candle of cached) merged.set(Date.parse(candle.startedAt), candle);
  let pagesFetched = 0;

  for (let page = 0; page < 12 && fetchFromMs <= targetMs; page += 1) {
    const pageLimit = Math.min(BINANCE_KLINE_PAGE_SIZE, Math.max(1, Math.ceil((targetMs - fetchFromMs) / HOUR_MS) + 1));
    const response = await binanceGet(`${BINANCE_FUTURES_URL}/fapi/v1/klines`, {
      timeout: 30000,
      params: {
        symbol,
        interval: '1h',
        startTime: fetchFromMs,
        endTime: targetMs,
        limit: pageLimit
      }
    });
    if (!Array.isArray(response.data)) {
      throw new Error('Binance Futures 1H kline response was not an array.');
    }
    pagesFetched += 1;

    const pageCandles = response.data
      .map((kline: any[]) => binanceFuturesKlineToIntrusionCandle(kline))
      .filter((candle: DydxRsiCandle | undefined): candle is DydxRsiCandle => candle !== undefined)
      .sort((a: DydxRsiCandle, b: DydxRsiCandle) => Date.parse(a.startedAt) - Date.parse(b.startedAt));
    for (const candle of pageCandles) merged.set(Date.parse(candle.startedAt), candle);
    if (!pageCandles.length || pageCandles.length < pageLimit) break;
    const nextFromMs = Date.parse(pageCandles[pageCandles.length - 1].startedAt) + HOUR_MS;
    if (nextFromMs <= fetchFromMs) break;
    fetchFromMs = nextFromMs;
  }

  const allCandles = [...merged.values()]
    .sort((a, b) => Date.parse(a.startedAt) - Date.parse(b.startedAt));
  binanceHourlyCandleCache.set(symbol, allCandles);
  const requestedCandles = allCandles.filter((candle) => Date.parse(candle.startedAt) >= requestedFromMs);
  console.log('Binance Futures intrusion candle history refreshed:', {
    symbol,
    requestedFrom: new Date(requestedFromMs).toISOString(),
    from: requestedCandles[0]?.startedAt,
    to: requestedCandles[requestedCandles.length - 1]?.startedAt,
    candles: requestedCandles.length,
    pagesFetched,
    cached: cached.length
  });
  return requestedCandles;
}

async function fetchHourlyCandlesForIntrusionFilter(fromTimestamp?: string): Promise<DydxRsiCandle[] | undefined> {
  return decentraderIntrusionCandleSource() === 'dydx'
    ? fetchDydxHourlyCandlesForIntrusionFilter()
    : fetchBinanceFuturesHourlyCandlesForSymbol(decentraderIntrusionBinanceSymbol(), fromTimestamp);
}

function applyIntrusionHourlyCandleColorsToPayload(payload: any, candles: DydxRsiCandle[] | undefined): void {
  if (!payload?.frames || !candles?.length) return;
  const byTime = new Map(candles.map((candle) => [Date.parse(candle.startedAt), candle]));

  for (const frame of payload.frames) {
    const timestampMs = coinGlassFrameTimeMs(frame?.t);
    if (timestampMs === undefined) continue;
    const candle = byTime.get(timestampMs);
    const openClose = intrusionCandleOpenClose(candle);
    if (!openClose) continue;
    frame.open = openClose.open;
    frame.close = openClose.close;
    frame.candleColor = candleColor(openClose);
    frame.candleColorSource = openClose.source;
    frame.volumeDeltaQuote = candle?.volumeDeltaQuote;
    frame.volumeDeltaColor = candle?.volumeDeltaQuote === undefined
      ? undefined
      : candle.volumeDeltaQuote > 0
        ? 'green'
        : candle.volumeDeltaQuote < 0
          ? 'red'
          : 'flat';
  }
}

function calculateRsiPoints(candles: DydxRsiCandle[], period: number, zoneLow: number, zoneHigh: number): RsiPoint[] {
  const closes = candles.map((candle) => parseNumber(candle.close));
  const points = candles.map((candle, index) => ({
    startedAt: candle.startedAt,
    startedAtMs: Date.parse(candle.startedAt),
    close: closes[index] || 0
  })) as RsiPoint[];

  if (candles.length <= period) return points;

  let avgGain = 0;
  let avgLoss = 0;
  for (let index = 1; index <= period; index += 1) {
    const change = numberOrZero(closes[index]) - numberOrZero(closes[index - 1]);
    avgGain += Math.max(0, change);
    avgLoss += Math.max(0, -change);
  }
  avgGain /= period;
  avgLoss /= period;

  function rsiFromAverages(): number {
    if (avgLoss === 0) return 100;
    const rs = avgGain / avgLoss;
    return 100 - 100 / (1 + rs);
  }

  for (let index = period; index < candles.length; index += 1) {
    if (index > period) {
      const change = numberOrZero(closes[index]) - numberOrZero(closes[index - 1]);
      avgGain = (avgGain * (period - 1) + Math.max(0, change)) / period;
      avgLoss = (avgLoss * (period - 1) + Math.max(0, -change)) / period;
    }

    const rsi = rsiFromAverages();
    const previousRsi = points[index - 1]?.rsi;
    const cross50 = previousRsi !== undefined && ((previousRsi < 50 && rsi >= 50) || (previousRsi > 50 && rsi <= 50));
    points[index] = {
      ...points[index],
      rsi: Number(rsi.toFixed(2)),
      previousRsi,
      near50: rsi >= zoneLow && rsi <= zoneHigh,
      cross50,
      crossDirection: cross50 ? (rsi >= 50 ? 'up' : 'down') : undefined,
      slope: previousRsi !== undefined ? Number((rsi - previousRsi).toFixed(2)) : undefined
    };
  }

  return points;
}

function rsiPointAtOrBefore(points: RsiPoint[], timestampMs: number): RsiPoint | undefined {
  let low = 0;
  let high = points.length - 1;
  let best: RsiPoint | undefined;

  while (low <= high) {
    const mid = Math.floor((low + high) / 2);
    const point = points[mid];
    if (point.startedAtMs <= timestampMs) {
      best = point;
      low = mid + 1;
    } else {
      high = mid - 1;
    }
  }

  return best?.rsi !== undefined ? best : undefined;
}

function compactRsiPoint(point: RsiPoint | undefined): RsiFramePoint | undefined {
  if (!point) return undefined;
  return {
    rsi: point.rsi
  };
}

export async function fetchDydxHourlyCandlesForMarket(
  market: string
): Promise<DydxRsiCandle[] | undefined> {
  return fetchDydxRsiCandles(String(market).replace(/_/g, '-').toUpperCase(), '1HOUR', 1000);
}

export function dydxHourlyCandlesToFractalRows(
  candles: DydxRsiCandle[] | undefined,
  observedAtMs = Date.now()
): DecentraderRow[] {
  const rows: DecentraderRow[] = [];

  for (const candle of candles || []) {
    const startedAtMs = Date.parse(candle.startedAt);
    if (!Number.isFinite(startedAtMs) || startedAtMs + HOUR_MS > observedAtMs) continue;

    const tradeOpen = parseNumber(candle.open);
    const tradeHigh = parseNumber(candle.high);
    const tradeLow = parseNumber(candle.low);
    const tradeClose = parseNumber(candle.close);
    if (tradeOpen === undefined || tradeHigh === undefined || tradeLow === undefined || tradeClose === undefined) continue;

    // Match dYdX v4-web's chart mapping. Thin markets can have zero or one
    // trade in an hour, while their visible candles still move with the book.
    const trades = parseNumber(candle.trades) ?? 2;
    const orderbookOpen = parseNumber(candle.orderbookMidPriceOpen);
    const orderbookClose = parseNumber(candle.orderbookMidPriceClose);
    const useOrderbook = trades <= 1 && orderbookOpen !== undefined && orderbookClose !== undefined;
    const includeTradeExtremes = trades >= 1;
    const open = useOrderbook ? orderbookOpen : tradeOpen;
    const close = useOrderbook ? orderbookClose : tradeClose;
    const high = useOrderbook
      ? Math.max(orderbookOpen, orderbookClose, ...(includeTradeExtremes ? [tradeHigh] : []))
      : tradeHigh;
    const low = useOrderbook
      ? Math.min(orderbookOpen, orderbookClose, ...(includeTradeExtremes ? [tradeLow] : []))
      : tradeLow;

    rows.push({
      timestamp: candle.startedAt,
      ohlc4: (open + high + low + close) / 4,
      openRef: open,
      closeRef: close,
      highRef: high,
      lowRef: low,
      fractalCandleSource: 'dydx-1h'
    });
  }

  return rows.sort((a, b) => utcTimestampMs(a.timestamp)! - utcTimestampMs(b.timestamp)!);
}

function rsiFrameBias(h4: RsiPoint | undefined, d1: RsiPoint | undefined): 'long' | 'short' | 'neutral' {
  const slopes = [h4?.slope, d1?.slope].filter((value): value is number => Number.isFinite(value));
  if (slopes.length < 2) return 'neutral';
  if (slopes.every((value) => value > 0)) return 'long';
  if (slopes.every((value) => value < 0)) return 'short';
  return 'neutral';
}

function freshRsiCrossDirection(
  point: RsiPoint | undefined,
  timestampMs: number,
  resolutionMs: number
): 'up' | 'down' | undefined {
  if (!point?.cross50 || !point.crossDirection) return undefined;
  return timestampMs >= point.startedAtMs && timestampMs < point.startedAtMs + resolutionMs
    ? point.crossDirection
    : undefined;
}

function rsiRegimeFromPoint(point: RsiPoint | undefined): 'bullish' | 'bearish' | 'neutral' {
  if (!Number.isFinite(Number(point?.rsi))) return 'neutral';
  if (Number(point?.rsi) > 50) return 'bullish';
  if (Number(point?.rsi) < 50) return 'bearish';
  return 'neutral';
}

function latestRsiCrossForRegime(
  points: RsiPoint[],
  timestampMs: number,
  regime: 'bullish' | 'bearish' | 'neutral'
): RsiPoint | undefined {
  if (regime === 'neutral') return undefined;
  const wantedDirection = regime === 'bullish' ? 'up' : 'down';

  for (let index = points.length - 1; index >= 0; index -= 1) {
    const point = points[index];
    if (point.startedAtMs > timestampMs) continue;
    if (point.cross50 && point.crossDirection === wantedDirection) return point;
  }

  return undefined;
}

async function buildRsiStudyPayload(rows: DecentraderRow[], market: string): Promise<RsiStudyPayload | undefined> {
  if (!decentraderRsiStudyEnabled()) return undefined;

  const period = decentraderRsiPeriod();
  const zoneLow = decentraderRsiZoneLow();
  const zoneHigh = Math.max(zoneLow, decentraderRsiZoneHigh());
  const masterZoneLow = decentraderMasterRsiZoneLow();
  const masterZoneHigh = Math.max(masterZoneLow, decentraderMasterRsiZoneHigh());
  const masterMaxIntrusions = decentraderMasterRsiMaxIntrusions();
  const [h4Candles, d1Candles] = await Promise.all([
    fetchDydxRsiCandles(market, '4HOURS', 1000),
    fetchDydxRsiCandles(market, '1DAY', 500)
  ]);
  const h4Points = calculateRsiPoints(h4Candles, period, zoneLow, zoneHigh);
  const d1Points = calculateRsiPoints(d1Candles, period, zoneLow, zoneHigh);
  const frames: RsiFrameContext[] = [];

  for (let index = 0; index < rows.length; index += 1) {
    const timestampMs = coinGlassFrameTimeMs(rows[index]?.timestamp);
    if (!timestampMs) continue;

    const h4 = rsiPointAtOrBefore(h4Points, timestampMs);
    const d1 = rsiPointAtOrBefore(d1Points, timestampMs);
    const h4Match = Boolean(h4?.near50 || h4?.cross50);
    const d1Match = Boolean(d1?.near50 || d1?.cross50);
    const bothNearOrCross = h4Match && d1Match;
    const anyNearOrCross = h4Match || d1Match;
    const h4FreshCross = freshRsiCrossDirection(h4, timestampMs, 4 * 60 * 60 * 1000);
    const d1FreshCross = freshRsiCrossDirection(d1, timestampMs, 24 * 60 * 60 * 1000);
    const h4Regime = rsiRegimeFromPoint(h4);
    const h4RegimeStart = latestRsiCrossForRegime(h4Points, timestampMs, h4Regime);
    const h4RegimeAgeHours = h4RegimeStart
      ? Math.max(0, (timestampMs - h4RegimeStart.startedAtMs) / (60 * 60 * 1000))
      : undefined;
    const d1Regime = rsiRegimeFromPoint(d1);
    const d1RegimeStart = latestRsiCrossForRegime(d1Points, timestampMs, d1Regime);
    const d1RegimeAgeHours = d1RegimeStart
      ? Math.max(0, (timestampMs - d1RegimeStart.startedAtMs) / (60 * 60 * 1000))
      : undefined;
    const hasFreshCrossUp = h4FreshCross === 'up' || d1FreshCross === 'up';
    const hasFreshCrossDown = h4FreshCross === 'down' || d1FreshCross === 'down';
    const longImpulseCandidate = hasFreshCrossUp && (h4Match || d1Match);
    const shortImpulseCandidate = hasFreshCrossDown && (h4Match || d1Match);
    frames.push({
      i: index,
      t: String(rows[index]?.timestamp || ''),
      h4: compactRsiPoint(h4),
      d1: compactRsiPoint(d1),
      bothNearOrCross,
      anyNearOrCross,
      h4FreshCross,
      d1FreshCross,
      freshCrossDirection: hasFreshCrossUp ? 'up' : hasFreshCrossDown ? 'down' : undefined,
      h4Regime,
      h4RegimeStartedAt: h4RegimeStart?.startedAt,
      h4RegimeAgeHours: h4RegimeAgeHours !== undefined ? Number(h4RegimeAgeHours.toFixed(1)) : undefined,
      d1Regime,
      d1RegimeStartedAt: d1RegimeStart?.startedAt,
      d1RegimeAgeHours: d1RegimeAgeHours !== undefined ? Number(d1RegimeAgeHours.toFixed(1)) : undefined,
      longImpulseCandidate,
      shortImpulseCandidate,
      bias: rsiFrameBias(h4, d1),
      score:
        (h4Match ? 1 : 0) +
        (d1Match ? 1 : 0) +
        (bothNearOrCross ? 1 : 0) +
        (h4FreshCross ? 2 : 0) +
        (d1FreshCross ? 2 : 0)
    });
  }

  return {
    enabled: true,
    masterScannerEnabled: decentraderMasterRsiScannerEnabled(),
    source: 'dydx',
    market,
    period,
    zoneLow,
    zoneHigh,
    masterZoneLow,
    masterZoneHigh,
    masterMaxIntrusions,
    fetchedAt: new Date().toISOString(),
    coverage: {
      h4: h4Candles.length
        ? { from: h4Candles[0].startedAt, to: h4Candles[h4Candles.length - 1].startedAt, count: h4Candles.length }
        : undefined,
      d1: d1Candles.length
        ? { from: d1Candles[0].startedAt, to: d1Candles[d1Candles.length - 1].startedAt, count: d1Candles.length }
        : undefined
    },
    frames
  };
}

async function rsiStudyForRows(rows: DecentraderRow[] | undefined): Promise<RsiStudyPayload | undefined> {
  if (!decentraderRsiStudyEnabled()) return undefined;
  if (!rows?.length) return undefined;

  const market = decentraderRsiMarket();
  const now = Date.now();
  if (
    rsiStudyCache.payload &&
    rsiStudyCache.market === market &&
    rsiStudyCache.fetchedAt &&
    now - rsiStudyCache.fetchedAt < decentraderRsiStudyCacheMs()
  ) {
    return rsiStudyCache.payload;
  }

  if (rsiStudyFetchPromise) return rsiStudyFetchPromise;

  rsiStudyFetchPromise = buildRsiStudyPayload(rows, market)
    .then((payload) => {
      rsiStudyCache.market = market;
      rsiStudyCache.fetchedAt = Date.now();
      rsiStudyCache.payload = payload;
      rsiStudyCache.error = undefined;
      return payload;
    })
    .catch((error) => {
      const message = error instanceof Error ? error.message : String(error);
      rsiStudyCache.error = message;
      console.warn('dYdX RSI study refresh failed; map will continue without RSI annotations.', { market, error: message });
      return rsiStudyCache.payload;
    })
    .finally(() => {
      rsiStudyFetchPromise = null;
    });

  return rsiStudyFetchPromise;
}

function rsiFrameForIndex(study: RsiStudyPayload | undefined, frameIndex: number): RsiFrameContext | undefined {
  if (!study?.frames?.length) return undefined;
  return study.frames.find((frame) => frame.i === frameIndex);
}

function dailyRsiValueForFrame(study: RsiStudyPayload | undefined, frameIndex: number): number | undefined {
  const value = Number(rsiFrameForIndex(study, frameIndex)?.d1?.rsi);
  return Number.isFinite(value) ? value : undefined;
}

function dailyMasterScannerStatus(study: RsiStudyPayload | undefined, frameIndex: number) {
  const dRsi = dailyRsiValueForFrame(study, frameIndex);
  const low = Number(study?.masterZoneLow ?? decentraderMasterRsiZoneLow());
  const high = Number(study?.masterZoneHigh ?? decentraderMasterRsiZoneHigh());
  const zoneLow = Math.min(low, high);
  const zoneHigh = Math.max(low, high);
  const maxIntrusions = Math.max(1, Math.floor(Number(study?.masterMaxIntrusions ?? decentraderMasterRsiMaxIntrusions())));

  return {
    active: dRsi !== undefined && dRsi >= zoneLow && dRsi <= zoneHigh,
    dRsi,
    zoneLow,
    zoneHigh,
    maxIntrusions
  };
}

function masterScannerProcessStartIndex(rows: DecentraderRow[], lastDataTimestamp?: string): number {
  if (!rows.length) return 0;
  if (!lastDataTimestamp) return Math.max(0, rows.length - 1);

  const lastIndex = rows.findIndex((row) => String(row.timestamp || '') === lastDataTimestamp);
  if (lastIndex < 0) return Math.max(0, rows.length - 1);
  return Math.min(rows.length - 1, lastIndex + 1);
}

function masterScannerActivationSignature(timestamp: string | undefined, zoneLow: number, zoneHigh: number): string {
  return `master-active|${timestamp || '-'}|${zoneLow}-${zoneHigh}`;
}

function masterScannerDeactivationSignature(timestamp: string | undefined): string {
  return `master-deactive|${timestamp || '-'}`;
}

function masterScannerFertileSignature(timestamp: string | undefined, bar: LiquidityBar): string {
  return `master-fertile|${timestamp || '-'}|${bar.key}|${bar.newCount || 0}`;
}

function normalizeMasterScannerFertileSignature(signature: string): string {
  const parts = String(signature || '').split('|');
  if (parts[0] === 'master-fertile' && parts.length >= 5 && /^\d+$/.test(parts[2])) {
    return ['master-fertile', parts[1], ...parts.slice(3)].join('|');
  }
  return signature;
}

function masterScannerBody(
  title: string,
  row: DecentraderRow | undefined,
  status: ReturnType<typeof dailyMasterScannerStatus>,
  symbol: string,
  extra: string[] = []
): string {
  return [
    title,
    '',
    `Symbol: ${symbol.toUpperCase()}`,
    `Time: ${nlTime(String(row?.timestamp || ''))}`,
    `Price: ${money(parseNumber(row?.ohlc4) || 0)}`,
    `Daily RSI: ${status.dRsi !== undefined ? status.dRsi.toFixed(2) : '-'}`,
    `Master zone: ${status.zoneLow}-${status.zoneHigh}`,
    ...extra
  ].join('\n');
}

function masterScannerActionLines(
  usedIntrusions: number,
  maxIntrusions: number,
  armed: boolean,
  zoneActive: boolean
): string[] {
  const used = Math.max(0, Math.min(maxIntrusions, Math.floor(usedIntrusions || 0)));
  const remaining = Math.max(0, maxIntrusions - used);
  const zoneState = zoneActive ? 'active' : 'inactive';
  const scannerState = armed ? 'armed' : 'disarmed';

  if (armed && remaining > 0) {
    return [
      `State: RSI zone ${zoneState}; fertile scanner ${scannerState}.`,
      `Current action: waiting for ${remaining} fertile intrusion histo${remaining === 1 ? '' : 's'}.`,
      'Next action: send an Intrusion Histo mail when the next qualifying intrusion appears.'
    ];
  }

  if (remaining > 0) {
    return [
      `State: RSI zone ${zoneState}; fertile scanner ${scannerState}.`,
      `Current action: scanner stopped before all fertile slots were used (${used}/${maxIntrusions}).`,
      'Next action: wait for the next Daily RSI master-zone touch to arm a fresh scanner cycle.'
    ];
  }

  return [
    `State: RSI zone ${zoneState}; fertile scanner ${scannerState}.`,
    `Current action: fertile slots complete (${used}/${maxIntrusions}).`,
    'Next action: wait for the next Daily RSI master-zone touch to arm a fresh scanner cycle.'
  ];
}

function masterScannerGapForFrame(rows: DecentraderRow[], frameIndex: number): Gap | undefined {
  const row = rows[frameIndex];
  if (!row) return undefined;
  return cleanGapForBars(row, activeBarsForFrame(rows, frameIndex));
}

function masterScannerEdgeTouch(
  row: DecentraderRow,
  state: AlertState
): { edge: 'left' | 'right'; edgePrice: number; high: number; low: number; price: number } | undefined {
  const range = rowCandleHighLow(row);
  if (!range) return undefined;

  const left = Number(state.masterScannerGapLeft);
  const right = Number(state.masterScannerGapRight);
  const touchedLeft = Number.isFinite(left) && range.low <= left;
  const touchedRight = Number.isFinite(right) && range.high >= right;
  if (!touchedLeft && !touchedRight) return undefined;

  if (touchedLeft && touchedRight) {
    return range.price - left <= right - range.price
      ? { edge: 'left', edgePrice: left, ...range }
      : { edge: 'right', edgePrice: right, ...range };
  }

  return touchedLeft
    ? { edge: 'left', edgePrice: left, ...range }
    : { edge: 'right', edgePrice: right, ...range };
}

function buildTimelapsePayload(rows: DecentraderRow[], symbol: string): any {
  const events: any[] = [];
  const prices: number[] = [];
  const firstSeen = new Set<string>();
  const currentZoneCounts = new Map<string, { s: 'L' | 'S'; l: number; p: number; c: number }>();

  rows.forEach((row, rowIndex) => {
    const framePrice = parseNumber(row.ohlc4);
    if (framePrice !== undefined) prices.push(framePrice);

    for (const side of ['long', 'short'] as const) {
      for (const leverage of LEVERAGES) {
        const event = eventForRow(row, rowIndex, side, leverage);
        if (event.roundedPrice === undefined) continue;

        const compactSide = side === 'long' ? 'L' : 'S';
        const zoneKey = `${compactSide}|${leverage}|${priceKey(event.roundedPrice)}`;
        const isFirstSeen = !firstSeen.has(zoneKey);
        firstSeen.add(zoneKey);
        prices.push(event.roundedPrice);

        events.push({
          i: rowIndex,
          s: compactSide,
          l: leverage,
          p: event.roundedPrice,
          a: event.active ? 1 : 0,
          n: isFirstSeen ? 1 : 0
        });

        if (event.active) {
          const existing =
            currentZoneCounts.get(zoneKey) ||
            ({ s: compactSide, l: leverage, p: event.roundedPrice, c: 0 } as {
              s: 'L' | 'S';
              l: number;
              p: number;
              c: number;
            });
          existing.c += 1;
          currentZoneCounts.set(zoneKey, existing);
        }
      }
    }
  });

  return {
    source: {
      url: 'https://www.decentrader.com/liquidity-maps/?coin=btc',
      api: API_URL,
      method: 'getOHLCHourlyCalculations',
      params: [symbol],
      historicalStateAvailable: false,
      historicalReplayAccuracy: 'current-active-reconstruction',
      historicalReplayWarning: 'Active flags describe the latest fetched snapshot, not the active state at each past frame. Use saved observations for historical gap/intrusion evidence.',
      note:
        'Live cloud payload served by the Render Decentrader gap monitor. Times are Decentrader UTC and shown in the chart as Europe/Amsterdam.'
    },
    range: {
      minPrice: Math.min(...prices),
      maxPrice: Math.max(...prices)
    },
    frames: rows.map((row, index) => ({
      i: index,
      t: row.timestamp,
      price: parseNumber(row.ohlc4),
      open: rowOpenClose(row, rows[index - 1])?.open,
      close: rowOpenClose(row, rows[index - 1])?.close,
      candleColor: candleColor(rowOpenClose(row, rows[index - 1])),
      candleColorSource: rowOpenClose(row, rows[index - 1])?.source,
      high: rowCandleHighLow(row)?.high,
      low: rowCandleHighLow(row)?.low
    })),
    events,
    intrusionCandleFilter: {
      enabled: decentraderIntrusionCandleFilterEnabled(),
      source: decentraderIntrusionCandleSource(),
      symbol: decentraderIntrusionCandleSource() === 'binance-futures'
        ? decentraderIntrusionBinanceSymbol()
        : decentraderIntrusionCandleMarket(),
      volumeDeltaEnabled: decentraderIntrusionVolumeDeltaEnabled(),
      note: 'When enabled, one-sided gap intrusions require every fully closed authoritative 1H candle in The Delay to match the trade direction. Binance taker-volume delta must match as well when enabled.'
    },
    delayHistory: decentraderDelaySnapshot(),
    intrusionDomStudy: intrusionDomStudySnapshot(),
    coinGlassWhaleLevels: coinglassWhaleSnapshot(),
    coinGlassTpConfluence: {
      enabled: coinGlassTpConfluenceEnabled(),
      minUsd: coinGlassTpConfluenceMinUsd(),
      maxDistanceUsd: coinGlassTpConfluenceMaxDistanceUsd(),
      longDurationHours: coinGlassTpConfluenceLongDurationHours()
    },
    fibonacciTpConfluence: {
      enabled: true,
      observeOnly: true,
      source: 'gap-extension',
      ratios: [...GAP_FIBONACCI_EXTENSION_RATIOS],
      toleranceGapPct: GAP_FIBONACCI_TOLERANCE_PCT
    },
    topCurrentZones: Array.from(currentZoneCounts.values())
      .sort((a, b) => b.c - a.c || a.p - b.p)
      .slice(0, 40)
  };
}

function sizingModeConfig(mode: string) {
  return (
    {
      conservative: { targetMultiplier: 0.45, collateralUse: 0.45, equityLeverage: 3.0, minWeight: 0.04 },
      balanced: { targetMultiplier: 0.75, collateralUse: 0.6, equityLeverage: 5.0, minWeight: 0.05 },
      growth: { targetMultiplier: 1.0, collateralUse: 0.85, equityLeverage: 8.0, minWeight: 0.06 }
    } as Record<
      string,
      { targetMultiplier: number; collateralUse: number; equityLeverage: number; minWeight: number }
    >
  )[mode] || { targetMultiplier: 1.0, collateralUse: 0.85, equityLeverage: 8.0, minWeight: 0.06 };
}

function effectiveTargetNotional(equity: number, mode: string): number {
  const baseTarget = Math.max(50, Number(process.env.DECENTRADER_TRADE_BASE_NOTIONAL || 1000));
  if (mode !== 'growth') return baseTarget;

  const referenceEquity = Math.max(
    1,
    Number(process.env.DECENTRADER_TRADE_REFERENCE_EQUITY || equity || 1)
  );
  const compoundFactor = Math.pow(clamp(Math.max(0, equity) / referenceEquity, 0.25, 12), 0.35);
  return baseTarget * compoundFactor;
}

function confidenceMultiplier(score: number): number {
  if (score >= 85) return 1.25;
  if (score >= 75) return 1;
  if (score >= 65) return 0.75;
  return 0.5;
}

function decentraderAutoTradeEnabled(): boolean {
  return parseBool(process.env.DECENTRADER_AUTO_TRADE_ENABLED, false);
}

function decentraderTradeMarket(): string {
  return String(process.env.DECENTRADER_TRADE_MARKET || 'BTC-USD')
    .replace(/_/g, '-')
    .trim()
    .toUpperCase();
}

function decentraderMaxTpLevels(): number {
  const parsed = Number(process.env.DECENTRADER_TP_MAX_LEVELS || 6);
  return Number.isFinite(parsed) && parsed > 0
    ? clamp(Math.floor(parsed), 1, 6)
    : 6;
}

function decentraderTp1EdgeFrontRunUsd(): number {
  const parsed = Number(process.env.DECENTRADER_TP1_EDGE_FRONT_RUN_USD);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : 50;
}

function decentraderTp1EdgeFrontRunPct(): number {
  return envFraction('DECENTRADER_TP1_EDGE_FRONT_RUN_PCT', 0.0005);
}

function decentraderTpMinSpacingPct(): number {
  return envFraction('DECENTRADER_TP_MIN_SPACING_PCT', 0.025);
}

function decentraderTpBeyondEdgeOnly(): boolean {
  return parseBool(process.env.DECENTRADER_TP_BEYOND_EDGE_ONLY, true);
}

function decentraderTpAllocationMode(): 'fixed-fractions' | 'map-weighted' {
  return String(process.env.DECENTRADER_TP_SIZE_FRACTIONS || '').trim()
    ? 'fixed-fractions'
    : 'map-weighted';
}

function decentraderDynamicTpEnabled(): boolean {
  return parseBool(process.env.DECENTRADER_DYNAMIC_TP_ENABLED, true);
}

function decentraderDynamicSlEnabled(): boolean {
  return parseBool(process.env.DECENTRADER_DYNAMIC_SL_ENABLED, true);
}

function decentraderDynamicSlCoverageSyncEnabled(): boolean {
  return parseBool(process.env.DECENTRADER_DYNAMIC_SL_COVERAGE_SYNC_ENABLED, true);
}

function decentraderDynamicSlLiveUpdatesEnabled(): boolean {
  return parseBool(process.env.DECENTRADER_DYNAMIC_SL_LIVE_UPDATES_ENABLED, false);
}

function decentraderDynamicSlFractalDelay(): number {
  const parsed = Number(
    process.env.DECENTRADER_DYNAMIC_SL_FRACTAL_DELAY ||
    process.env.DECENTRADER_TRAIL_FRACTAL_DELAY ||
    0
  );

  return Number.isFinite(parsed) && parsed >= 0
    ? Math.floor(clamp(parsed, 0, 10))
    : 0;
}

function decentraderTpFractions(takeProfits: any[]): number[] {
  if (!takeProfits.length) return [];

  const configured = String(process.env.DECENTRADER_TP_SIZE_FRACTIONS || '')
    .split(',')
    .map((item) => Number(item.trim()))
    .filter((value) => Number.isFinite(value) && value > 0)
    .map((value) => (value > 1 ? value / 100 : value));
  const rawFractions = takeProfits.map((tp, index) => {
    if (configured[index]) return configured[index];

    const score = Math.max(
      1,
      numberOrZero(tp?.selectionScore) ||
      numberOrZero(tp?.score)
    );
    const rankDecay = 1 / Math.sqrt(index + 1);
    return Math.sqrt(score) * rankDecay;
  });
  const sum = rawFractions.reduce((total, value) => total + value, 0);

  return rawFractions.map((value) => value / Math.max(sum, Number.EPSILON));
}

function allocateTakeProfitSizes(
  size: number,
  stepSize: number,
  fractions: number[],
  reservedIndices: number[] = []
): number[] {
  return allocateStepSizes(size, stepSize, fractions, reservedIndices);
}

function envPositiveNumber(name: string, fallback: number): number {
  const parsed = Number(process.env[name]);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function envFraction(name: string, fallback: number): number {
  const parsed = Number(process.env[name]);
  const value = Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
  return value > 1 ? value / 100 : value;
}

function decentraderTradeRiskPct(): number {
  return envFraction('DECENTRADER_TRADE_RISK_PCT', 0.0075);
}

function decentraderTradeRiskUsd(): number | undefined {
  const parsed = Number(process.env.DECENTRADER_TRADE_RISK_USD);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : undefined;
}

function decentraderTradeRiskUsdCapByPct(): boolean {
  return parseBool(process.env.DECENTRADER_TRADE_RISK_USD_CAP_BY_PCT, false);
}

function decentraderTradeRiskBudget(equity: number): {
  riskBudgetUsd: number;
  riskPct: number;
  configuredRiskUsd?: number;
  cappedByPct: boolean;
  source: 'fixed-usd' | 'equity-pct';
} {
  const pct = decentraderTradeRiskPct();
  const pctBudget = Math.max(0, numberOrZero(equity) * pct);
  const configuredRiskUsd = decentraderTradeRiskUsd();

  if (configuredRiskUsd !== undefined) {
    const capByPct = decentraderTradeRiskUsdCapByPct();
    const riskBudgetUsd = capByPct
      ? Math.min(configuredRiskUsd, pctBudget)
      : configuredRiskUsd;
    return {
      riskBudgetUsd,
      riskPct: pct,
      configuredRiskUsd,
      cappedByPct: capByPct && riskBudgetUsd < configuredRiskUsd,
      source: 'fixed-usd'
    };
  }

  return {
    riskBudgetUsd: pctBudget,
    riskPct: pct,
    cappedByPct: false,
    source: 'equity-pct'
  };
}

function decentraderSlFractalWindow(): number {
  return Math.max(1, Math.floor(envPositiveNumber('DECENTRADER_SL_FRACTAL_WINDOW', 2)));
}

function decentraderSlLookbackBars(): number {
  return Math.max(8, Math.floor(envPositiveNumber('DECENTRADER_SL_LOOKBACK_BARS', 72)));
}

function decentraderSlBufferPct(): number {
  return envFraction('DECENTRADER_SL_BUFFER_PCT', 0.001);
}

function decentraderSlMinDistancePct(): number {
  return envFraction('DECENTRADER_SL_MIN_DISTANCE_PCT', 0.0025);
}

function decentraderSlMaxDistancePct(): number {
  return envFraction('DECENTRADER_SL_MAX_DISTANCE_PCT', 0.05);
}

function decentraderSkipTradeWithoutSl(): boolean {
  return parseBool(process.env.DECENTRADER_SKIP_TRADE_WITHOUT_SL, true);
}

function confirmedFractals(
  rows: DecentraderRow[],
  frameIndex: number,
  kind: 'top' | 'bottom',
  window: number,
  lookback: number,
  source?: 'highRef' | 'lowRef' | 'ohlc4'
): FractalLevel[] {
  const key = source || (kind === 'top' ? 'highRef' : 'lowRef');
  const firstIndex = Math.max(window, frameIndex - lookback);
  const lastIndex = frameIndex - window;
  const fractals: FractalLevel[] = [];

  for (let index = firstIndex; index <= lastIndex; index += 1) {
    const price = parseNumber(rows[index]?.[key]);
    if (price === undefined) continue;

    let confirmed = true;
    for (let offset = -window; offset <= window; offset += 1) {
      if (offset === 0) continue;

      const neighborPrice = parseNumber(rows[index + offset]?.[key]);
      if (neighborPrice === undefined) {
        confirmed = false;
        break;
      }

      // Williams Fractals resolves an equal-price plateau to its newest
      // candle. Equality is allowed against older candles, while newer
      // candles must be strictly lower/higher so only one marker survives.
      const invalid = offset < 0
        ? (kind === 'top' ? price < neighborPrice : price > neighborPrice)
        : (kind === 'top' ? price <= neighborPrice : price >= neighborPrice);
      if (invalid) {
        confirmed = false;
        break;
      }
    }

    if (confirmed) {
      fractals.push({
        kind,
        price,
        timestamp: String(rows[index]?.timestamp || ''),
        index,
        window,
        source: key as 'highRef' | 'lowRef' | 'ohlc4'
      });
    }
  }

  return fractals;
}

function latestValidFractal(
  rows: DecentraderRow[],
  frameIndex: number,
  direction: TradePlanDirection,
  entryPrice: number,
  options: FractalStopOptions = {}
): FractalLevel | undefined {
  const kind = direction === 'long' ? 'bottom' : 'top';
  const anchorTimestampMs = utcTimestampMs(options.afterFractalTimestamp);
  const isNewerThanAnchor = (fractal: FractalLevel): boolean => {
    if (anchorTimestampMs !== undefined) {
      const fractalTimestampMs = utcTimestampMs(fractal.timestamp);

      if (fractalTimestampMs !== undefined) {
        return fractalTimestampMs > anchorTimestampMs;
      }
    }

    return options.afterFractalIndex === undefined ||
      fractal.index > Number(options.afterFractalIndex);
  };
  const selectLatest = (fractals: FractalLevel[]): FractalLevel | undefined => {
    const validFractals = fractals.filter((fractal) =>
      direction === 'long' ? fractal.price < entryPrice : fractal.price > entryPrice
    );
    const hasAnchor = anchorTimestampMs !== undefined || options.afterFractalIndex !== undefined;
    const newerFractals = !hasAnchor
      ? validFractals
      : validFractals.filter(isNewerThanAnchor);
    const delay = Math.max(0, Math.floor(numberOrZero(options.fractalDelay)));

    if (!newerFractals.length || newerFractals.length <= delay) {
      return undefined;
    }

    return selectDelayedNewest(newerFractals, delay);
  };

  const validRefFractal = selectLatest(
    confirmedFractals(
      rows,
      frameIndex,
      kind,
      options.parameters?.window ?? decentraderSlFractalWindow(),
      options.parameters?.lookback ?? decentraderSlLookbackBars()
    )
  );

  if (validRefFractal) {
    return validRefFractal;
  }

  // A Williams fractal is defined by candle highs/lows. An OHLC4 pivot can
  // occur without a swing low/high and must never move a protective stop.
  return undefined;
}

function newerValidFractalCount(
  rows: DecentraderRow[],
  frameIndex: number,
  direction: TradePlanDirection,
  entryPrice: number,
  options: FractalStopOptions
): number | undefined {
  const anchorTimestampMs = utcTimestampMs(options.afterFractalTimestamp);
  const hasAnchor = anchorTimestampMs !== undefined || options.afterFractalIndex !== undefined;
  if (!hasAnchor) return undefined;

  const kind = direction === 'long' ? 'bottom' : 'top';
  return confirmedFractals(
    rows,
    frameIndex,
    kind,
    options.parameters?.window ?? decentraderSlFractalWindow(),
    options.parameters?.lookback ?? decentraderSlLookbackBars()
  )
    .filter((fractal) => {
      const fractalTimestampMs = utcTimestampMs(fractal.timestamp);
      const isNewer = anchorTimestampMs !== undefined && fractalTimestampMs !== undefined
        ? fractalTimestampMs > anchorTimestampMs
        : fractal.index > Number(options.afterFractalIndex);

      return isNewer &&
        (direction === 'long' ? fractal.price < entryPrice : fractal.price > entryPrice);
    }).length;
}

function wickGuardForFractal(
  rows: DecentraderRow[],
  fractal: FractalLevel,
  direction: TradePlanDirection
): { price: number; source: 'highRef' | 'lowRef' } {
  const key = direction === 'long' ? 'lowRef' : 'highRef';
  const start = Math.max(0, fractal.index - fractal.window);
  const end = Math.min(rows.length - 1, fractal.index + fractal.window);
  const candidates: number[] = [];

  for (let index = start; index <= end; index += 1) {
    const value = parseNumber(rows[index]?.[key]);

    if (value !== undefined) {
      candidates.push(value);
    }
  }

  if (!candidates.length) {
    return {
      price: fractal.price,
      source: direction === 'long' ? 'lowRef' : 'highRef'
    };
  }

  return {
    price: direction === 'long'
      ? Math.min(fractal.price, ...candidates)
      : Math.max(fractal.price, ...candidates),
    source: key
  };
}

export function buildFractalStop(
  rows: DecentraderRow[],
  frameIndex: number,
  direction: TradePlanDirection,
  entryPrice: number,
  options: FractalStopOptions = {}
): FractalStop {
  const minDistancePct = options.parameters?.minDistancePct ?? decentraderSlMinDistancePct();
  const maxDistancePct = options.parameters?.maxDistancePct ?? decentraderSlMaxDistancePct();
  const fractal = latestValidFractal(rows, frameIndex, direction, entryPrice, options);
  const newerFractalCount = newerValidFractalCount(
    rows,
    frameIndex,
    direction,
    entryPrice,
    options
  );
  if (!fractal) {
    return {
      source: 'missing-fractal',
      minDistancePct,
      maxDistancePct,
      valid: false,
      anchorFractalIndex: options.afterFractalIndex,
      anchorFractalTimestamp: options.afterFractalTimestamp,
      newerFractalCount,
      fractalDelay: options.fractalDelay,
      reason: decentraderSkipTradeWithoutSl()
        ? (options.missingReason || 'No confirmed fractal stop found; trade will be skipped.')
        : (options.missingReason || 'No confirmed fractal stop found.')
    };
  }

  const wickGuard = wickGuardForFractal(rows, fractal, direction);
  const buffer = wickGuard.price * (options.parameters?.bufferPct ?? decentraderSlBufferPct());
  let price = direction === 'long'
    ? wickGuard.price - buffer
    : wickGuard.price + buffer;
  let distance = Math.abs(entryPrice - price);
  let riskPct = distance / Math.max(1, entryPrice);
  let adjustedToMinDistance = false;

  if (options.enforceMinDistance !== false && riskPct < minDistancePct) {
    price = direction === 'long'
      ? entryPrice * (1 - minDistancePct)
      : entryPrice * (1 + minDistancePct);
    distance = Math.abs(entryPrice - price);
    riskPct = distance / Math.max(1, entryPrice);
    adjustedToMinDistance = true;
  }

  if (riskPct > maxDistancePct) {
    return {
      price,
      rawFractalPrice: fractal.price,
      wickGuardPrice: wickGuard.price,
      wickGuardSource: wickGuard.source,
      buffer,
      source: 'invalid-distance',
      fractal,
      distance,
      riskPct,
      minDistancePct,
      maxDistancePct,
      valid: false,
      anchorFractalIndex: options.afterFractalIndex,
      anchorFractalTimestamp: options.afterFractalTimestamp,
      newerFractalCount,
      fractalDelay: options.fractalDelay,
      reason: `Fractal stop distance ${riskPct} is above maximum ${maxDistancePct}.`
    };
  }

  return {
    price,
    rawFractalPrice: fractal.price,
    wickGuardPrice: wickGuard.price,
    wickGuardSource: wickGuard.source,
    buffer,
    source: direction === 'long' ? 'confirmed-bottom-fractal' : 'confirmed-top-fractal',
    fractal,
    distance,
    riskPct,
    minDistancePct,
    maxDistancePct,
    valid: true,
    adjustedToMinDistance,
    anchorFractalIndex: options.afterFractalIndex,
    anchorFractalTimestamp: options.afterFractalTimestamp,
    newerFractalCount,
    fractalDelay: options.fractalDelay,
    reason: adjustedToMinDistance
      ? `Fractal stop was widened to minimum distance ${minDistancePct}.`
      : undefined
  };
}

export function mapDirectionFromAlert(alert: GapAlert | undefined): TradePlanDirection | undefined {
  if (!alert?.entrants.length) return undefined;
  const leftWeight = alert.left.reduce((sum, bar) => sum + (bar.newCount || 1) * bar.leverage, 0);
  const rightWeight = alert.right.reduce((sum, bar) => sum + (bar.newCount || 1) * bar.leverage, 0);

  if (leftWeight > rightWeight) return 'long';
  if (rightWeight > leftWeight) return 'short';
  return undefined;
}

function mapScoreForDirection(
  direction: TradePlanDirection,
  gap: Gap | undefined,
  alert: GapAlert | undefined,
  zone: TradeZone | undefined,
  entryPrice: number,
  stopPrice: number
): number {
  const tpScore = zone ? clamp(zone.score / 2, 0, 38) : 0;
  const overlapScore = zone ? clamp(zone.leverages.length * 7, 0, 21) : 0;
  const freshScore = zone ? clamp(zone.fresh * 4, 0, 12) : 0;
  const alertDirection = mapDirectionFromAlert(alert);
  const alertScore = alertDirection === direction ? 24 : alert?.entrants.length ? 8 : 0;
  const stopRiskPct = Math.abs(entryPrice - stopPrice) / Math.max(1, entryPrice);
  const stopScore = clamp(18 - stopRiskPct * 100, 0, 18);
  const gapScore = gap ? clamp(12 - (gap.width / Math.max(1, entryPrice)) * 50, 0, 12) : 0;

  return Math.round(clamp(tpScore + overlapScore + freshScore + alertScore + stopScore + gapScore, 0, 100));
}

export function buildDirectionalPlan(
  direction: TradePlanDirection,
  account: DydxSizingAccountSnapshot,
  marketInfo: DydxSizingAccountSnapshot['markets'][string],
  rows: DecentraderRow[],
  frameIndex: number,
  gap: Gap | undefined,
  alert: GapAlert | undefined,
  zones: { longTp: TradeZone[]; shortTp: TradeZone[] },
  fallbackPrice: number,
  mode: string,
  replayInputs?: { riskBudget: ReturnType<typeof decentraderTradeRiskBudget>; stopParameters?: FractalStopOptions['parameters'] }
) {
  const isLong = direction === 'long';
  const rawTpZones = isLong ? zones.longTp : zones.shortTp;
  const triggerPrice = gap ? (isLong ? gap.left : gap.right) : fallbackPrice;
  const marketPrice = marketInfo.oraclePrice || fallbackPrice;
  const tpZones = rawTpZones
    .filter((zone) => isLong ? zone.price > marketPrice : zone.price < marketPrice);
  const stop = buildFractalStop(rows, frameIndex, direction, marketPrice, { enforceMinDistance: false, parameters: replayInputs?.stopParameters });
  const stopPrice = stop.valid ? stop.price : undefined;
  const equity = numberOrZero(account.equity);
  const freeCollateral = numberOrZero(account.freeCollateral);
  const marginFraction = Math.max(0.01, numberOrZero(marketInfo.initialMarginFraction) || 0.1);
  const stepSize = numberOrZero(marketInfo.stepSize) || 0.0001;
  const targetNotional = effectiveTargetNotional(equity, mode);
  const modeConfig = sizingModeConfig(mode);
  const mapScore = stopPrice
    ? mapScoreForDirection(direction, gap, alert, tpZones[0], marketPrice, stopPrice)
    : 0;
  const weight = clamp((mapScore / 100) * 0.12, 0.04, 0.16);
  const confidence = confidenceMultiplier(mapScore);
  const stopDistance = stopPrice ? Math.abs(marketPrice - stopPrice) : 0;
  const stopRiskPct = stopDistance / Math.max(1, marketPrice);
  const stopBrake = clamp(1 - Math.max(0, stopRiskPct - 0.035) / 0.16, 0.35, 1);
  const desiredNotional = targetNotional * modeConfig.targetMultiplier * confidence * stopBrake;
  const flatCollateral = Math.max(freeCollateral, equity * 0.8);
  const collateralBudget = flatCollateral * modeConfig.collateralUse * Math.max(weight, modeConfig.minWeight);
  const collateralCappedNotional = collateralBudget / marginFraction;
  const equityCappedNotional = equity * modeConfig.equityLeverage * Math.max(weight, modeConfig.minWeight);
  const riskBudget = replayInputs?.riskBudget ?? decentraderTradeRiskBudget(equity);
  const riskBudgetUsd = riskBudget.riskBudgetUsd;
  const riskCappedNotional =
    stop.valid && stopDistance > 0
      ? (riskBudgetUsd / stopDistance) * marketPrice
      : 0;
  const hardCollateralBudget = Math.max(0, freeCollateral) * modeConfig.collateralUse;
  const hardCollateralCappedNotional = hardCollateralBudget / marginFraction;
  const fixedUsdRiskSizing = riskBudget.source === 'fixed-usd';
  const { notional, limitedBy } = evaluateEntryNotional({
    fixedUsdRisk: fixedUsdRiskSizing,
    desiredNotional,
    collateralCappedNotional,
    equityCappedNotional,
    riskCappedNotional,
    hardCollateralCappedNotional
  });
  const rawSize = notional / Math.max(1, marketPrice);
  const size = floorToStep(rawSize, stepSize);
  const plannedStopRiskUsd = size * stopDistance;
  const minimumOrderRiskUsd = stop.valid ? stopDistance * stepSize : 0;
  const minimumOrderRiskPctOfEquity =
    equity > 0
      ? minimumOrderRiskUsd / equity
      : 0;
  const invalidSize = stop.valid && size < stepSize;

  return {
    direction,
    status: !stop.valid
      ? 'invalid-stop'
      : invalidSize
        ? 'invalid-size'
        : mapDirectionFromAlert(alert) === direction
          ? 'alert-active'
          : 'watch',
    statusReason: !stop.valid
      ? stop.reason
      : invalidSize
        ? `Calculated size ${rawSize} rounds to ${size}, below dYdX minimum ${stepSize}. ` +
          `Binding sizing cap(s): ${limitedBy.join(', ')} (notional ${notional} USD; ` +
          `risk budget ${riskBudgetUsd} USD; minimum size risk ${minimumOrderRiskUsd} USD).`
        : undefined,
    trigger: {
      type: gap ? (isLong ? 'gap-left-edge' : 'gap-right-edge') : 'no-clean-gap',
      price: triggerPrice
    },
    entryReference: {
      price: marketPrice,
      source: marketInfo.oraclePrice ? 'dydx-oracle' : 'decentrader-frame'
    },
    stop: stopPrice
      ? {
          valid: true,
          price: stopPrice,
          distance: stopDistance,
          riskPct: stopRiskPct,
          source: stop.source,
          rawFractalPrice: stop.rawFractalPrice,
          wickGuardPrice: stop.wickGuardPrice,
          wickGuardSource: stop.wickGuardSource,
          buffer: stop.buffer,
          fractal: stop.fractal,
          minDistancePct: stop.minDistancePct,
          maxDistancePct: stop.maxDistancePct,
          adjustedToMinDistance: stop.adjustedToMinDistance,
          reason: stop.reason
        }
      : {
          source: stop.source,
          valid: false,
          reason: stop.reason,
          minDistancePct: stop.minDistancePct,
          maxDistancePct: stop.maxDistancePct,
          fractal: stop.fractal || null
        },
    takeProfits: tpZones.map((zone) => ({
      label: `${isLong ? 'L' : 'S'} TP${zone.rank}`,
      price: zone.price,
      score: zone.score,
      selectionScore: zone.selectionScore,
      peak: zone.peak,
      count: zone.count,
      fresh: zone.fresh,
      leverages: zone.leverages,
      edge: zone.edge,
      edgePrice: zone.edgePrice,
      frontRunBuffer: zone.frontRunBuffer,
      continuation: zone.continuation,
      cgConfluence: zone.cgConfluence,
      fibConfluence: zone.fibConfluence,
      distance: Math.abs(zone.price - marketPrice)
    })),
    sizing: {
      mode,
      baseTargetNotional: Math.max(50, Number(process.env.DECENTRADER_TRADE_BASE_NOTIONAL || 1000)),
      effectiveTargetNotional: targetNotional,
      desiredNotional,
      notional: size * marketPrice,
      size,
      rawSize,
      ...(replayInputs && { limitedBy }),
      minimumOrderSize: stepSize,
      minimumOrderRiskUsd,
      minimumOrderRiskPctOfEquity,
      equityFraction: weight,
      riskPct: riskBudget.riskPct,
      riskBudgetUsd,
      configuredRiskUsd: riskBudget.configuredRiskUsd,
      riskBudgetSource: riskBudget.source,
      riskBudgetCappedByPct: riskBudget.cappedByPct,
      sizingPolicy: fixedUsdRiskSizing ? 'fixed-usd-risk' : 'legacy-capped',
      plannedStopRiskUsd,
      riskBudgetUtilization: riskBudgetUsd > 0 ? plannedStopRiskUsd / riskBudgetUsd : 0,
      confidenceScore: mapScore,
      confidenceMultiplier: confidence,
      stopBrake,
      caps: {
        collateralBudget,
        collateralCappedNotional,
        equityCappedNotional,
        riskCappedNotional,
        hardCollateralBudget,
        hardCollateralCappedNotional,
        marginFraction,
        stepSize
      }
    }
  };
}

export function buildDecentraderOrderAlert(plan: any, signature: string): AlertObject {
  const activePlan = plan.activePlan;
  const direction = activePlan?.direction as TradePlanDirection | undefined;
  const maxTpLevels = decentraderMaxTpLevels();
  const takeProfits = Array.isArray(activePlan?.takeProfits)
    ? activePlan.takeProfits.slice(0, maxTpLevels)
    : [];
  const fractions = decentraderTpFractions(takeProfits);
  const referencePrice =
    numberOrZero(activePlan?.entryReference?.price) ||
    numberOrZero(plan.price) ||
    numberOrZero(activePlan?.trigger?.price);
  const size = numberOrZero(activePlan?.sizing?.size);
  const minimumOrderSize = numberOrZero(activePlan?.sizing?.minimumOrderSize);
  const edgeIndices = takeProfits
    .map((tp: any, index: number) => tp?.edge ? index : -1)
    .filter((index: number) => index >= 0);
  const takeProfitSizes = allocateTakeProfitSizes(
    size,
    minimumOrderSize,
    fractions,
    takeProfits.length ? [0, ...edgeIndices] : []
  );
  const stopPrice = numberOrZero(activePlan?.stop?.price);

  if (direction !== 'long' && direction !== 'short') {
    throw new Error('Decentrader trade execution skipped: no active long/short plan.');
  }

  if (activePlan?.status === 'invalid-stop' || (!activePlan?.stop?.valid && !stopPrice)) {
    throw new Error(activePlan?.stop?.reason || 'Decentrader trade execution skipped: no valid fractal stop.');
  }

  if (!Number.isFinite(size) || size <= 0) {
    throw new Error(`${plan.market || decentraderTradeMarket()} entry not sent: ` +
      (activePlan?.status === 'invalid-size' && activePlan?.statusReason
        ? activePlan.statusReason
        : 'Active plan has no positive dYdX size and provided no sizing rejection reason.'));
  }

  if (!Number.isFinite(referencePrice) || referencePrice <= 0) {
    throw new Error('Decentrader trade execution skipped: active plan has no valid reference price.');
  }

  if (!Number.isFinite(stopPrice) || stopPrice <= 0) {
    throw new Error('Decentrader trade execution skipped: active plan has no positive static SL.');
  }

  return {
    exchange: 'dydxv4',
    strategy: 'decentrader_liquidity_map',
    market: plan.market || decentraderTradeMarket(),
    price: referencePrice,
    entry_price: referencePrice,
    size,
    sizeUsd: numberOrZero(activePlan?.sizing?.notional),
    desired_position: direction === 'long' ? 'LONG' : 'SHORT',
    time: Date.parse(String(plan.timestamp || '').replace(' ', 'T') + 'Z') || Date.now(),
    signal: direction === 'long' ? 'LONG_ENTRY' : 'SHORT_ENTRY',
    profile: 'MANAGED',
    static_sl: stopPrice,
    take_profits: takeProfits
      .map((tp: any, index: number) => ({
        label: tp.label || `${direction === 'long' ? 'L' : 'S'} TP${index + 1}`,
        price: tp.price,
        size: takeProfitSizes[index] || 0,
        zone_score: numberOrZero(tp.score),
        zone_selection_score: numberOrZero(tp.selectionScore),
        zone_peak: Boolean(tp.peak),
        zone_count: numberOrZero(tp.count),
        zone_fresh: numberOrZero(tp.fresh),
        zone_leverages: Array.isArray(tp.leverages) ? tp.leverages : [],
        zone_edge: Boolean(tp.edge),
        zone_edge_price: numberOrZero(tp.edgePrice),
        zone_front_run_buffer: numberOrZero(tp.frontRunBuffer),
        zone_continuation: Boolean(tp.continuation),
        zone_cg_price: numberOrZero(tp.cgConfluence?.price),
        zone_cg_distance: numberOrZero(tp.cgConfluence?.distance),
        zone_cg_volume_usd: numberOrZero(tp.cgConfluence?.volumeUsd),
        zone_cg_duration_hours: numberOrZero(tp.cgConfluence?.durationHours),
        zone_cg_boost_multiplier: numberOrZero(tp.cgConfluence?.multiplier),
        zone_cg_long_duration: Boolean(tp.cgConfluence?.longDuration),
        zone_fib_source: tp.fibConfluence?.source || '',
        zone_fib_ratio: numberOrZero(tp.fibConfluence?.ratio),
        zone_fib_price: numberOrZero(tp.fibConfluence?.price),
        zone_fib_distance: numberOrZero(tp.fibConfluence?.distance),
        zone_fib_tolerance: numberOrZero(tp.fibConfluence?.tolerance),
        zone_fib_proximity: numberOrZero(tp.fibConfluence?.proximity),
        distance: numberOrZero(tp.distance)
      }))
      .filter((tp: any) => tp.size > 0),
    decentrader: {
      signature,
      timestamp: plan.timestamp,
      timestampNl: plan.timestampNl,
      direction,
      confidenceScore: activePlan?.sizing?.confidenceScore,
      riskBudgetUsd: activePlan?.sizing?.riskBudgetUsd,
      riskBasis: 'entry-fill-to-stop-trigger-excludes-costs',
      equityFraction: activePlan?.sizing?.equityFraction,
      notional: activePlan?.sizing?.notional,
      stop: activePlan?.stop,
      note: 'Generated by Decentrader edge trigger with confirmed fractal SL and map-derived TP levels.'
    }
  } as AlertObject;
}

export function buildDecentraderDynamicTpAlert(plan: any, position: DydxOpenPosition): AlertObject {
  const direction: TradePlanDirection = position.size > 0 ? 'long' : 'short';
  const directionalPlan = plan?.plans?.[direction];
  const maxTpLevels = decentraderMaxTpLevels();
  const takeProfits = Array.isArray(directionalPlan?.takeProfits)
    ? directionalPlan.takeProfits.slice(0, maxTpLevels)
    : [];
  const fractions = decentraderTpFractions(takeProfits);
  const size = Math.abs(numberOrZero(position.size));
  const minimumOrderSize =
    numberOrZero(directionalPlan?.sizing?.minimumOrderSize) ||
    numberOrZero(plan?.marketInfo?.stepSize);
  const edgeIndices = takeProfits
    .map((tp: any, index: number) => tp?.edge ? index : -1)
    .filter((index: number) => index >= 0);
  const takeProfitSizes = allocateTakeProfitSizes(
    size,
    minimumOrderSize,
    fractions,
    takeProfits.length ? [0, ...edgeIndices] : []
  );
  const referencePrice =
    numberOrZero(directionalPlan?.entryReference?.price) ||
    numberOrZero(plan?.marketInfo?.oraclePrice) ||
    numberOrZero(plan?.price);

  return {
    exchange: 'dydxv4',
    strategy: 'decentrader_dynamic_liquidity_tps',
    market: plan.market || decentraderTradeMarket(),
    price: referencePrice,
    entry_price: referencePrice,
    size,
    desired_position: direction === 'long' ? 'LONG' : 'SHORT',
    time: Date.now(),
    signal: 'SYNC_TAKE_PROFITS',
    profile: 'MANAGED',
    take_profits: takeProfits
      .map((tp: any, index: number) => ({
        label: tp.label || `${direction === 'long' ? 'L' : 'S'} TP${index + 1}`,
        price: tp.price,
        size: takeProfitSizes[index] || 0,
        zone_score: numberOrZero(tp.score),
        zone_selection_score: numberOrZero(tp.selectionScore),
        zone_peak: Boolean(tp.peak),
        zone_count: numberOrZero(tp.count),
        zone_fresh: numberOrZero(tp.fresh),
        zone_leverages: Array.isArray(tp.leverages) ? tp.leverages : [],
        zone_edge: Boolean(tp.edge),
        zone_edge_price: numberOrZero(tp.edgePrice),
        zone_front_run_buffer: numberOrZero(tp.frontRunBuffer),
        zone_continuation: Boolean(tp.continuation),
        zone_cg_price: numberOrZero(tp.cgConfluence?.price),
        zone_cg_distance: numberOrZero(tp.cgConfluence?.distance),
        zone_cg_volume_usd: numberOrZero(tp.cgConfluence?.volumeUsd),
        zone_cg_duration_hours: numberOrZero(tp.cgConfluence?.durationHours),
        zone_cg_boost_multiplier: numberOrZero(tp.cgConfluence?.multiplier),
        zone_cg_long_duration: Boolean(tp.cgConfluence?.longDuration),
        zone_fib_source: tp.fibConfluence?.source || '',
        zone_fib_ratio: numberOrZero(tp.fibConfluence?.ratio),
        zone_fib_price: numberOrZero(tp.fibConfluence?.price),
        zone_fib_distance: numberOrZero(tp.fibConfluence?.distance),
        zone_fib_tolerance: numberOrZero(tp.fibConfluence?.tolerance),
        zone_fib_proximity: numberOrZero(tp.fibConfluence?.proximity),
        distance: numberOrZero(tp.distance)
      })),
    decentrader: {
      timestamp: plan.timestamp,
      timestampNl: plan.timestampNl,
      direction,
      dynamicTpSync: true,
      note: 'TP-only sync from latest Decentrader liquidity zones; position and SL must remain unchanged.'
    }
  } as AlertObject;
}

export function buildDecentraderDynamicSlAlert(
  plan: any,
  position: DydxOpenPosition,
  trailStop: number,
  stop: any = undefined
): AlertObject {
  const direction: TradePlanDirection = position.size > 0 ? 'long' : 'short';
  const directionalPlan = plan?.plans?.[direction];
  const referencePrice =
    numberOrZero(directionalPlan?.entryReference?.price) ||
    numberOrZero(plan?.marketInfo?.oraclePrice) ||
    numberOrZero(plan?.price);

  return {
    exchange: 'dydxv4',
    strategy: 'decentrader_dynamic_fractal_sl',
    market: plan.market || decentraderTradeMarket(),
    price: referencePrice,
    entry_price: referencePrice,
    size: Math.abs(numberOrZero(position.size)),
    desired_position: direction === 'long' ? 'LONG' : 'SHORT',
    time: Date.now(),
    signal: 'DECENTRADER_TRAILING_STOP_SYNC',
    profile: 'MANAGED',
    trail_stop: trailStop,
    static_sl: trailStop,
    decentrader: {
      timestamp: plan.timestamp,
      timestampNl: plan.timestampNl,
      direction,
      dynamicSlSync: true,
      stop: stop || directionalPlan?.stop,
      note: 'Delayed fractal trailing SL replacement; older managed stops are cancelled best-effort after the replacement is submitted.'
    }
  } as AlertObject;
}

function buildDecentraderLiveTestOrderAlert(
  plan: any,
  signature: string,
  direction: TradePlanDirection
): AlertObject {
  const market = String(plan.market || decentraderTradeMarket()).replace(/_/g, '-').toUpperCase();
  const referencePrice =
    numberOrZero(plan.marketInfo?.oraclePrice) ||
    numberOrZero(plan.activePlan?.entryReference?.price) ||
    numberOrZero(plan.price);
  const size = Math.max(0.001, numberOrZero(plan.marketInfo?.stepSize));
  const isLong = direction === 'long';

  if (!Number.isFinite(referencePrice) || referencePrice <= 0) {
    throw new Error('Decentrader live test cannot start without a valid dYdX reference price.');
  }

  return {
    exchange: 'dydxv4',
    strategy: 'decentrader_liquidity_map_live_test',
    market,
    price: referencePrice,
    entry_price: referencePrice,
    size,
    sizeUsd: size * referencePrice,
    desired_position: isLong ? 'LONG' : 'SHORT',
    time: Date.now(),
    signal: isLong ? 'LONG_ENTRY' : 'SHORT_ENTRY',
    profile: 'MANAGED',
    static_sl: isLong ? referencePrice * 0.99 : referencePrice * 1.01,
    take_profits: [
      {
        label: 'LIVE TEST TP',
        price: isLong ? referencePrice * 1.01 : referencePrice * 0.99,
        size_fraction: 1
      }
    ],
    decentrader: {
      signature,
      timestamp: plan.timestamp,
      timestampNl: plan.timestampNl,
      direction,
      liveTest: true,
      note: 'Temporary live end-to-end test order. Automatically flattened after the configured hold.'
    }
  } as AlertObject;
}

function buildDecentraderLiveTestFlatAlert(orderAlert: AlertObject): AlertObject {
  return {
    exchange: 'dydxv4',
    strategy: 'decentrader_liquidity_map_live_test',
    market: orderAlert.market,
    price: orderAlert.price,
    desired_position: 'FLAT',
    time: Date.now(),
    signal: 'FLAT',
    profile: 'MANAGED',
    decentrader: {
      liveTest: true,
      note: 'Automatic flatten after temporary live end-to-end test.'
    }
  } as AlertObject;
}

export function buildDecentraderStopBreachFlatAlert(
  market: string,
  price: number,
  position: DydxOpenPosition,
  stopPrice: number
): AlertObject {
  const direction: TradePlanDirection = position.size > 0 ? 'long' : 'short';

  return {
    exchange: 'dydxv4',
    strategy: 'decentrader_stop_breach_residual_flat',
    market,
    price,
    entry_price: price,
    size: Math.abs(numberOrZero(position.size)),
    desired_position: 'FLAT',
    time: Date.now(),
    signal: 'FLAT',
    profile: 'MANAGED',
    decentrader: {
      direction,
      stopPrice,
      residualSize: position.size,
      stopBreachResidualFlat: true,
      note: 'Automatic residual flatten after managed Decentrader SL was already breached.'
    }
  } as AlertObject;
}

export function buildDecentraderFlatCleanupAlert(
  market: string,
  managedPosition: NonNullable<AlertState['managedPosition']>
): AlertObject {
  return {
    exchange: 'dydxv4',
    strategy: 'decentrader_flat_order_cleanup',
    market,
    price: managedPosition.entryPrice || 1,
    entry_price: managedPosition.entryPrice || 1,
    desired_position: 'FLAT',
    time: Date.now(),
    signal: 'FLAT',
    profile: 'MANAGED',
    decentrader: {
      direction: managedPosition.direction,
      entrySignature: managedPosition.entrySignature,
      flatOrderCleanup: true,
      note: 'Position is already flat; run dYdX FLAT target flow to cancel remaining managed TP/SL orders.'
    }
  } as AlertObject;
}

function gapAlertSignature(alert: GapAlert): string {
  return `${alert.timestamp}|${alert.entrants
    .map((bar) => `${bar.key}:${bar.count}`)
    .sort()
    .join('|')}`;
}

function sideCounts(alert: GapAlert): string {
  const parts: string[] = [];
  if (alert.left.length) parts.push(`${alert.left.length} left edge`);
  if (alert.right.length) parts.push(`${alert.right.length} right edge`);
  if (!parts.length && alert.entrants.length) parts.push(`${alert.entrants.length} around price`);
  return parts.join(' + ') || 'no intrusions';
}

export function alertBody(alert: GapAlert, symbol: string): string {
  const gap = alert.previousGap;
  const lines = [
    `Decentrader ${symbol.toUpperCase()} liquidity gap alert`,
    '',
    `Time: ${alert.timestampNl} (${alert.timestamp} UTC)`,
    `Price: ${money(alert.price)}`,
    `Previous clean gap: ${money(gap.left)} -> ${money(gap.right)}`,
    `Gap width: ${money(gap.width)}`,
    `Distance to price: L ${money(gap.leftToPrice)} / R ${money(gap.rightToPrice)}`,
    '',
    `New or expanded histos inside previous gap: ${sideCounts(alert)}`
  ];

  for (const bar of alert.entrants) {
    const gapSide = bar.gapSide ? `${bar.gapSide} edge` : 'inside gap';
    const priceSide =
      bar.sideOfPrice === 'price' ? 'at price' : `${bar.sideOfPrice || 'unknown'} of price`;
    const added = bar.newCount && bar.newCount > 1 ? ` +${bar.newCount}` : '';
    lines.push(
      `- ${bar.side === 'L' ? 'Long' : 'Short'} ${bar.leverage}x ${money(bar.price)}${added} (${gapSide}, ${priceSide})`
    );
  }

  lines.push('', 'Bron: https://www.decentrader.com/liquidity-maps/?coin=btc');
  lines.push('Let op: dit is een liquidity-gap event, geen automatisch trade-advies.');
  return lines.join('\n');
}

export function filteredAlertBody(alert: GapAlert, symbol: string, review: IntrusionCandleReview): string {
  const candleSequence = review.candleColors?.length
    ? review.candleColors.join(' / ')
    : `${review.intrusionColor} / ${review.nextColor}`;
  const deltaSequence = review.volumeDeltaColors?.length
    ? review.volumeDeltaColors.join(' / ')
    : '-';
  const deltaValues = review.volumeDeltaQuote?.length
    ? review.volumeDeltaQuote.map(signedCompactUsd).join(' / ')
    : '-';
  const auditRows = review.candleTimestamps?.map((timestamp, index) => {
    const priceColor = review.candleColors?.[index] || '-';
    const deltaColor = review.volumeDeltaColors?.[index] || '-';
    const deltaValue = review.volumeDeltaQuote?.[index];
    return `- ${timestamp}: price ${priceColor} | taker delta ${deltaColor}${deltaValue === undefined ? '' : ` ${signedCompactUsd(deltaValue)}`}`;
  }) || [];
  return [
    `FILTERED Decentrader ${symbol.toUpperCase()} liquidity gap alert`,
    '',
    `Time: ${alert.timestampNl} (${alert.timestamp} UTC)`,
    `Signal: ${sideCounts(alert)}`,
    `Direction: ${review.direction ? review.direction.toUpperCase() : 'UNKNOWN'}`,
    `Candle filter: ${review.status}`,
    `Closed candles checked: ${review.closedCandlesChecked || 0}`,
    `Price candle sequence: ${candleSequence}`,
    `Taker delta sequence: ${deltaSequence}`,
    `Taker delta quote: ${deltaValues}`,
    `Expected: all ${review.expectedColor || '-'}`,
    `Delay cutoff (SMTP): ${review.delayCutoffAt || '-'}`,
    `Source: ${review.source}`,
    `Reason: ${review.reason}`,
    ...(auditRows.length ? ['', 'Delay audit:', ...auditRows] : []),
    '',
    alertBody(alert, symbol)
  ].join('\n');
}

function tpHitSignature(hit: TpHit): string {
  return `${hit.timestamp}|${hit.label}|${hit.zone.price}|${hit.zone.score}`;
}

function tpHitBody(hit: TpHit, symbol: string): string {
  const lines = [
    `Decentrader ${symbol.toUpperCase()} liquidity TP hit`,
    '',
    `Time: ${hit.timestampNl} (${hit.timestamp} UTC)`,
    `Hit: ${hit.label} ${money(hit.zone.price)}`,
    `Price move: ${money(hit.previousPrice)} -> ${money(hit.price)}`,
    `Zone score: ${hit.zone.score}`,
    `Zone side: ${hit.direction === 'long' ? 'long target above price' : 'short target below price'}`,
    `Leverages: ${hit.zone.leverages.map((leverage) => `${leverage}x`).join(' + ') || '-'}`,
    `Zone count: ${hit.zone.count}`,
    '',
    'Bron: https://www.decentrader.com/liquidity-maps/?coin=btc',
    'Let op: dit is een liquidity TP-hit event, geen automatisch trade-advies.'
  ];

  return lines.join('\n');
}

function readState(stateFile: string): AlertState {
  try {
    return JSON.parse(fs.readFileSync(stateFile, 'utf8'));
  } catch {
    return {};
  }
}

function writeState(stateFile: string, state: AlertState): void {
  fs.mkdirSync(path.dirname(stateFile), { recursive: true });
  const temporaryFile = `${stateFile}.${process.pid}.tmp`;
  fs.writeFileSync(temporaryFile, JSON.stringify(state, null, 2));
  fs.renameSync(temporaryFile, stateFile);
}

async function fetchSnapshot(symbol: string): Promise<DecentraderRow[]> {
  const response = await axios.post(
    API_URL,
    {
      jsonrpc: '2.0',
      id: '0',
      method: 'getOHLCHourlyCalculations',
      params: [symbol]
    },
    {
      timeout: 45000,
      headers: {
        Accept: 'application/json',
        'Content-Type': 'application/json',
        Origin: 'https://www.decentrader.com',
        Referer: 'https://www.decentrader.com/liquidity-maps/?coin=btc',
        'User-Agent':
          'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0 Safari/537.36'
      }
    }
  );

  const result = response.data?.result;
  if (!Array.isArray(result)) {
    throw new Error('Decentrader response did not contain a result array');
  }
  return result;
}

export class DecentraderGapMonitor {
  private managementInterval: NodeJS.Timeout | undefined;
  private managementPromise: Promise<any> | undefined;
  private takeProfitPromise: Promise<void> | undefined;
  private managementStatus: any = { running: false };
  private readonly coordinator = new ManagedPositionCoordinator<AlertState>(
    () => readState(this.config().stateFile),
    (state) => writeState(this.config().stateFile, state)
  );
  private interval: NodeJS.Timeout | undefined;
  private checkPromise: Promise<any> | undefined;
  private latestRows: DecentraderRow[] | undefined;
  private latestTimelapsePayload: any | undefined;
  private readonly gapObservationArchive = new ReplicaGapArchive();
  private tradeExecutor: DecentraderTradeExecutor | undefined;
  private manualBtcPlanProvider?: (account: DydxSizingAccountSnapshot, direction: TradePlanDirection) => Promise<any>;
  private status: MonitorStatus = {
    enabled: false,
    running: false,
    symbol: 'btcusdt',
    pollMinutes: 10,
    hasSmtp: false,
    autoTradeEnabled: false,
    hasTradeExecutor: false
  };

  configureTradeExecutor(executor: DecentraderTradeExecutor): void {
    this.tradeExecutor = executor;
    this.status = {
      ...this.status,
      hasTradeExecutor: true,
      autoTradeEnabled: decentraderAutoTradeEnabled(),
      delayEntryModelEnabled: delayEntryModelEnabled(),
      intrusionCandleFilterEnabled: decentraderIntrusionCandleFilterEnabled(),
      intrusionIqTradeFilterEnabled: intrusionIqTradeFilterEnabled(),
      regularIntrusionEmailEnabled: decentraderRegularIntrusionEmailEnabled(),
      intrusionCandleSource: decentraderIntrusionCandleSource(),
      intrusionVolumeDeltaEnabled: decentraderIntrusionVolumeDeltaEnabled()
    };
  }

  configureManualBtcPlanProvider(provider: (account: DydxSizingAccountSnapshot, direction: TradePlanDirection) => Promise<any>): void {
    this.manualBtcPlanProvider = provider;
  }

  start(): void {
    const config = this.config();
    this.status = {
      ...this.status,
      enabled: config.enabled,
      symbol: config.symbol,
      pollMinutes: config.pollMinutes,
      hasSmtp: smtpSettingsFromEnv() !== undefined,
      autoTradeEnabled: decentraderAutoTradeEnabled(),
      delayEntryModelEnabled: delayEntryModelEnabled(),
      intrusionCandleFilterEnabled: decentraderIntrusionCandleFilterEnabled(),
      intrusionIqTradeFilterEnabled: intrusionIqTradeFilterEnabled(),
      regularIntrusionEmailEnabled: decentraderRegularIntrusionEmailEnabled(),
      intrusionCandleSource: decentraderIntrusionCandleSource(),
      intrusionVolumeDeltaEnabled: decentraderIntrusionVolumeDeltaEnabled(),
      hasTradeExecutor: this.tradeExecutor !== undefined
    };

    if (this.interval || this.managementInterval) return;
    const manage = () => this.checkManagedPosition().catch((error) =>
      console.error('Decentrader position management failed:', error));
    void manage();
    this.managementInterval = setInterval(manage, config.pollMinutes * 60_000);
    if (!config.enabled) return;

    this.checkOnce().catch((error) => {
      console.error('Initial Decentrader gap check failed:', error);
    });
    this.interval = setInterval(() => {
      this.checkOnce().catch((error) => {
        console.error('Decentrader gap monitor failed:', error);
      });
    }, config.pollMinutes * 60 * 1000);
  }

  stop(): void {
    if (this.managementInterval) clearInterval(this.managementInterval);
    this.managementInterval = undefined;
    if (this.interval) {
      clearInterval(this.interval);
      this.interval = undefined;
    }
  }

  getStatus(): MonitorStatus {
    const config = this.config();
    const state = readState(config.stateFile);
    const coinGlassSnapshot = coinglassWhaleSnapshot();
    const rawLastResult = this.status.lastResult;
    const lastResult = rawLastResult
      ? {
          ...rawLastResult,
          coinGlassWhaleLevels: rawLastResult.coinGlassWhaleLevels
            ? {
                enabled: rawLastResult.coinGlassWhaleLevels.enabled,
                levels: rawLastResult.coinGlassWhaleLevels.levels?.length || 0,
                history: rawLastResult.coinGlassWhaleLevels.history?.length || 0,
                observations: rawLastResult.coinGlassWhaleLevels.observations?.length || 0,
                fetchedAt: rawLastResult.coinGlassWhaleLevels.fetchedAt,
                error: rawLastResult.coinGlassWhaleLevels.error
              }
            : undefined,
          intrusionDomStudy: rawLastResult.intrusionDomStudy
            ? {
                enabled: rawLastResult.intrusionDomStudy.enabled,
                updatedAt: rawLastResult.intrusionDomStudy.updatedAt,
                totalRecords: rawLastResult.intrusionDomStudy.totalRecords,
                classifiedRecords: rawLastResult.intrusionDomStudy.classifiedRecords,
                comparison: rawLastResult.intrusionDomStudy.comparison
              }
            : undefined
        }
      : undefined;

    return {
      ...this.status,
      gapArchive: this.gapObservationArchive.status(),
      observationArchive: this.observationArchive().status(),
      positionManagement: this.managementStatus,
      lastResult,
      enabled: config.enabled,
      symbol: config.symbol,
      pollMinutes: config.pollMinutes,
      hasSmtp: smtpSettingsFromEnv() !== undefined,
      autoTradeEnabled: decentraderAutoTradeEnabled(),
      delayEntryModelEnabled: delayEntryModelEnabled(),
      intrusionCandleFilterEnabled: decentraderIntrusionCandleFilterEnabled(),
      intrusionIqTradeFilterEnabled: intrusionIqTradeFilterEnabled(),
      intrusionCandleSource: decentraderIntrusionCandleSource(),
      intrusionVolumeDeltaEnabled: decentraderIntrusionVolumeDeltaEnabled(),
      hasTradeExecutor: this.tradeExecutor !== undefined,
      tradeRiskPct: decentraderTradeRiskPct(),
      tradeRiskUsd: decentraderTradeRiskUsd(),
      tradeRiskUsdCapByPct: decentraderTradeRiskUsdCapByPct(),
      slMaxDistancePct: decentraderSlMaxDistancePct(),
      tpMaxLevels: decentraderMaxTpLevels(),
      tpAllocation: decentraderTpAllocationMode(),
      dynamicTpEnabled: decentraderDynamicTpEnabled(),
      hasDynamicTpExecutor: typeof this.tradeExecutor?.syncTakeProfits === 'function',
      dynamicSlEnabled: decentraderDynamicSlEnabled(),
      dynamicSlLiveUpdatesEnabled: decentraderDynamicSlLiveUpdatesEnabled(),
      dynamicSlFractalDelay: decentraderDynamicSlFractalDelay(),
      hasDynamicSlExecutor: typeof this.tradeExecutor?.syncTrailingStop === 'function',
      coinGlassWhaleLevelsEnabled: coinglassWhaleLevelsEnabled(),
      coinGlassWhaleLevels: coinGlassSnapshot.levels.length,
      coinGlassWhaleHistoryLevels: coinGlassSnapshot.history.length,
      coinGlassWhaleObservations: coinGlassSnapshot.observations.length,
      coinGlassWhaleError: coinGlassSnapshot.error,
      delayHistoryRecords: decentraderDelaySnapshot().totalRecords,
      lastTradeDecision: state.lastTradeDecision
    };
  }

  async checkManagedPosition(): Promise<any> {
    if (this.managementPromise) return this.managementPromise;
    this.managementPromise = this.coordinator.exclusive(() => this.coordinator.withState(async (state) => {
      const result: any = { running: true, lastStartedAt: nowNlIso() };
      this.managementStatus = { ...this.managementStatus, ...result, error: undefined };
      try {
        if (state.managedPosition) {
          await this.maybeSyncDynamicStopLoss(state, result);
          if (result.dynamicSlSync?.outcome === 'ERROR') throw new Error(result.dynamicSlSync.reason);
          if (['UPDATED', 'UNCHANGED', 'READY', 'FLATTENED', 'FLAT_CLEANED_UP'].includes(result.dynamicSlSync?.outcome)) {
            result.lastSuccessfulStopCheckAt = nowNlIso();
          }
          if (state.managedPosition && !['FLATTEN_ATTEMPTED', 'FLATTENED'].includes(result.dynamicSlSync?.outcome)) {
            this.scheduleTakeProfitSync();
          }
        }
        result.ok = result.dynamicTpSync?.outcome !== 'ERROR';
      } catch (error) {
        result.ok = false;
        result.error = error instanceof Error ? error.message : String(error);
        console.error('Decentrader protective order check failed:', result.error);
      } finally {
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
    const executor = this.tradeExecutor;
    if (this.takeProfitPromise || !executor?.syncTakeProfits || !decentraderDynamicTpEnabled()) return;
    this.takeProfitPromise = this.coordinator.withState(async (state) => {
      const managed = state.managedPosition;
      if (!managed) return;
      if (managed.takeProfitMode === 'manual-locked') {
        this.managementStatus.dynamicTpSync = {
          outcome: 'LOCKED',
          reason: 'Manual BTC TP ladder is locked; dynamic map TP refresh was skipped.',
          market: managed.market,
          takeProfits: managed.takeProfits || []
        };
        return;
      }
      const preparedAt = Date.now();
      const market = decentraderTradeMarket();
      const account = await executor.getAccountSnapshot([market]);
      const plan = managed.planSource === 'binance-spot-public-v2'
        ? await this.getTradePlan(account, market, managed.direction, 'manual-override')
        : await this.getTradePlan(account, market);
      await this.coordinator.exclusive(async () => {
        if (state.managedPosition !== managed) return;
        if (Date.now() - preparedAt > this.config().pollMinutes * 60_000) {
          this.managementStatus.dynamicTpSync = { outcome: 'SKIPPED', reason: 'TP preparation exceeded one management interval.' };
          return;
        }
        const result: any = {};
        await this.maybeSyncDynamicTakeProfits(state, result, plan);
        this.managementStatus.dynamicTpSync = result.dynamicTpSync;
      });
    }).catch((error) => {
      this.managementStatus.dynamicTpSync = { outcome: 'ERROR', reason: error instanceof Error ? error.message : String(error) };
      console.warn('Decentrader TP preparation failed; independent stop management continues:', this.managementStatus.dynamicTpSync);
    }).finally(() => { this.takeProfitPromise = undefined; });
  }

  async checkOnce(): Promise<any> {
    if (this.checkPromise) {
      console.log('Decentrader gap check joined the already running single-flight check.');
      return this.checkPromise;
    }

    this.checkPromise = this.coordinator.withState((state) => this.runCheckOnce(state));
    try {
      return await this.checkPromise;
    } finally {
      this.checkPromise = undefined;
    }
  }

  private async runCheckOnce(state: AlertState): Promise<any> {
    const config = this.config();
    this.status = {
      ...this.status,
      enabled: config.enabled,
      symbol: config.symbol,
      pollMinutes: config.pollMinutes,
      hasSmtp: smtpSettingsFromEnv() !== undefined,
      autoTradeEnabled: decentraderAutoTradeEnabled(),
      intrusionCandleFilterEnabled: decentraderIntrusionCandleFilterEnabled(),
      intrusionIqTradeFilterEnabled: intrusionIqTradeFilterEnabled(),
      intrusionCandleSource: decentraderIntrusionCandleSource(),
      intrusionVolumeDeltaEnabled: decentraderIntrusionVolumeDeltaEnabled(),
      hasTradeExecutor: this.tradeExecutor !== undefined,
      running: true,
      lastStartedAt: nowNlIso(),
      lastError: undefined
    };

    try {
      const rows = await fetchSnapshot(config.symbol);
      this.latestRows = rows;
      this.archiveObservedGap(rows);
      void refreshCoinGlassWhaleLevels('gap-check', () => this.latestRows);
      const intrusionCandleCandles = await fetchHourlyCandlesForIntrusionFilter(rows[0]?.timestamp).catch((error) => {
        console.warn('Authoritative intrusion candle filter refresh failed; filtered alerts will remain pending if enabled.', {
          source: decentraderIntrusionCandleSource(),
          symbol: decentraderIntrusionCandleSource() === 'binance-futures'
            ? decentraderIntrusionBinanceSymbol()
            : decentraderIntrusionCandleMarket(),
          error: String(error?.message || error)
        });
        return undefined;
      });
      this.latestTimelapsePayload = buildTimelapsePayload(rows, config.symbol);
      recordCoinGlassWhaleObservation(rows);
      this.latestTimelapsePayload.coinGlassWhaleLevels = coinglassWhaleSnapshot();
      applyIntrusionHourlyCandleColorsToPayload(this.latestTimelapsePayload, intrusionCandleCandles);
      const rsiStudy = await rsiStudyForRows(rows);
      this.latestTimelapsePayload.rsiStudy = rsiStudy;
      const previousDataTimestamp = state.lastDataTimestamp;
      const intrusionCandleFilterEnabled = decentraderIntrusionCandleFilterEnabled();
      const delayModelEnabled = delayEntryModelEnabled();
      const regularIntrusionEmailEnabled = decentraderRegularIntrusionEmailEnabled();
      const pendingCandleSignatures = new Set(
        intrusionCandleFilterEnabled ? state.pendingIntrusionCandleAlertSignatures || [] : []
      );
      const pendingCandleAlerts = intrusionCandleFilterEnabled
        ? { ...(state.pendingIntrusionCandleAlerts || {}) }
        : {};
      const normalDelaySentAtBySignature = new Map<string, string>();
      for (const record of readDecentraderDelayHistory().records) {
        if (record.emailType === 'normal') {
          normalDelaySentAtBySignature.set(record.signature, record.smtpSentAt);
        }
      }
      for (const signature of pendingCandleSignatures) {
        pendingCandleAlerts[signature] = pendingCandleAlerts[signature] || {
          firstObservedAt: nowNlIso(),
          coinGlassGapLevels: []
        };
      }
      const alerts = uniqueGapAlerts([
        ...gapIntrusionsSince(rows, previousDataTimestamp),
        ...(intrusionCandleFilterEnabled
          ? pendingIntrusionCandleAlerts(rows, state.pendingIntrusionCandleAlertSignatures)
          : [])
      ]);
      const domCoverageFrom = decentralizedDomCollector.getCoverage().from;
      const historyStartTimestamp = rows[1]?.timestamp || rows[0]?.timestamp;
      const storedHistoryStart = intrusionDomStudyHistoryStartTimestamp();
      const needsHistoricalBackfill = Boolean(
        historyStartTimestamp && (!storedHistoryStart || storedHistoryStart > historyStartTimestamp)
      );
      const domStudyFrom = needsHistoricalBackfill && historyStartTimestamp
        ? `${historyStartTimestamp.replace(' ', 'T')}Z`
        : intrusionDomStudyResumeTimestamp() || domCoverageFrom;
      const domStudyAlerts = uniqueGapAlerts([
        ...gapIntrusionsFromTimestamp(rows, domStudyFrom),
        ...alerts
      ]).map((alert) => ({
        signature: gapAlertSignature(alert),
        timestamp: alert.timestamp,
        timestampNl: alert.timestampNl,
        price: alert.price,
        sideCounts: sideCounts(alert),
        gap: alert.previousGap
      }));
      const tpHits = tpHitsSince(rows, previousDataTimestamp);
      state.lastCheckedAt = nowNlIso();
      state.lastDataTimestamp = rows[rows.length - 1]?.timestamp;

      const result: any = {
        ok: true,
        symbol: config.symbol,
        rows: rows.length,
        latestTimestamp: state.lastDataTimestamp,
        latestTimestampNl: nlTime(state.lastDataTimestamp),
        alert: null,
        alerts: [],
        alertCount: alerts.length + tpHits.length,
        gapAlertCount: alerts.length,
        tpHit: null,
        tpHits: [],
        tpHitCount: tpHits.length,
        emailConfigured: smtpSettingsFromEnv() !== undefined,
        emailSent: false,
        emailSentCount: 0,
        emailErrors: [],
        autoTradeEnabled: decentraderAutoTradeEnabled(),
        tradeExecutorConfigured: this.tradeExecutor !== undefined,
        tradeAttempted: false,
        tradePlaced: false,
        tradeSkipped: null,
        tradeError: null,
        tradeAlert: null,
        tradePlan: null,
        tradeDecision: null,
        intrusionCandleFilterEnabled,
        regularIntrusionEmailEnabled,
        intrusionCandleReviews: [],
        dynamicSlSync: null,
        dynamicTpSync: null,
        liquidityBalance: null,
        liquidityBalanceFlip: null,
        liquidityBalanceFlipCount: 0,
        masterScanner: null,
        masterScannerEventCount: 0,
        coinGlassWhaleLevels: coinglassWhaleSnapshot(),
        lastTradeDecision: state.lastTradeDecision || null,
        duplicate: false
      };


      const smtpSettings = informationalEmailsEnabled() ? smtpSettingsFromEnv() : undefined;
      await this.processDailyMasterScanner(rows, rsiStudy, previousDataTimestamp, state, result, smtpSettings);
      const liquidityBalance = latestOneHourLiquidityBalance(rows);
      if (liquidityBalance) {
        const previousNonNeutral = state.lastLiquidityBalanceNonNeutralDirection;
        liquidityBalance.previousDirection = previousNonNeutral;
        const flipped =
          liquidityBalance.direction !== 'balanced' &&
          previousNonNeutral !== undefined &&
          liquidityBalance.direction !== previousNonNeutral;
        const signature = liquidityBalanceSignature(liquidityBalance);
        const balanceSummary = {
          ...liquidityBalance,
          signature,
          longSharePct: Math.round(liquidityBalance.longShare * 100),
          shortSharePct: Math.round(liquidityBalance.shortShare * 100)
        };

        result.liquidityBalance = balanceSummary;
        state.lastLiquidityBalanceDirection = liquidityBalance.direction;
        state.lastLiquidityBalanceTimestamp = liquidityBalance.timestamp;

        if (flipped && signature !== state.lastLiquidityBalanceFlipSentSignature) {
          result.liquidityBalanceFlip = balanceSummary;
          result.liquidityBalanceFlipCount = 1;
          result.alertCount += 1;
          console.log('Decentrader 1H liquidity balance flip detected:', balanceSummary);

          if (smtpSettings) {
            const flipLabel = liquidityFlipLabel(previousNonNeutral, liquidityBalance.direction);
            const emailResult = await sendEmailBestEffort(
              smtpSettings,
              `[${smtpSettings.jobName}] ${flipLabel} | ${liquidityBalance.timestampNl}`,
              liquidityBalanceFlipBody(liquidityBalance, config.symbol)
            );

            if (emailResult.sent) {
              state.lastLiquidityBalanceFlipSentSignature = signature;
              state.lastLiquidityBalanceFlipSentAt = nowNlIso();
              result.emailSent = true;
              result.emailSentCount += 1;
            } else {
              result.emailErrors.push({
                type: 'liquidity-balance-flip',
                signature,
                timestamp: liquidityBalance.timestamp,
                timestampNl: liquidityBalance.timestampNl,
                error: emailResult.error
              });
            }
          }
        }

        if (liquidityBalance.direction !== 'balanced') {
          state.lastLiquidityBalanceNonNeutralDirection = liquidityBalance.direction;
        }
      }

      if (!alerts.length) {
        state.lastAlertObservedSignature = null;
      }
      if (!tpHits.length) {
        state.lastTpHitObservedSignature = null;
      }

      if (!alerts.length && !tpHits.length) {
        state.pendingIntrusionCandleAlertSignatures = intrusionCandleFilterEnabled
          ? Array.from(pendingCandleSignatures).slice(-50)
          : [];
        state.pendingIntrusionCandleAlerts = intrusionCandleFilterEnabled
          ? Object.fromEntries(
              state.pendingIntrusionCandleAlertSignatures.map((signature) => [
                signature,
                pendingCandleAlerts[signature] || { firstObservedAt: nowNlIso(), coinGlassGapLevels: [] }
              ])
            )
          : {};
        refreshIntrusionDomStudy({
          alerts: domStudyAlerts,
          delayRecords: readDecentraderDelayHistory().records,
          frames: this.latestTimelapsePayload?.frames || [],
          events: this.latestTimelapsePayload?.events || [],
          rsiFrames: this.latestTimelapsePayload?.rsiStudy?.frames || [],
          coinGlassObservations: coinglassWhaleSnapshot().observations,
          historyStartTimestamp,
          now: nowNlIso()
        });
        result.intrusionDomStudy = intrusionDomStudySnapshot();
        this.latestTimelapsePayload.intrusionDomStudy = result.intrusionDomStudy;
        writeState(config.stateFile, state);
        this.status = {
          ...this.status,
          running: false,
          lastFinishedAt: nowNlIso(),
          lastResult: result
        };
        return result;
      }

      for (const alert of alerts) {
        const signature = gapAlertSignature(alert);
        const existingPendingAlert = pendingCandleAlerts[signature];
        const signalFirstObservedAt = existingPendingAlert?.firstObservedAt || nowNlIso();
        let normalSmtpSentAt =
          existingPendingAlert?.normalSmtpSentAt ||
          normalDelaySentAtBySignature.get(signature);
        if (
          !normalSmtpSentAt &&
          signature === state.lastAlertSentSignature &&
          state.lastAlertSentAt
        ) {
          normalSmtpSentAt = state.lastAlertSentAt;
        }
        const initialCoinGlassGapLevels = existingPendingAlert?.coinGlassGapLevels ||
          delayCoinGlassLevelsInsideGap(coinglassWhaleSnapshot().levels, alert.previousGap);
        pendingCandleAlerts[signature] = {
          firstObservedAt: signalFirstObservedAt,
          normalSmtpSentAt,
          coinGlassGapLevels: initialCoinGlassGapLevels
        };
        const alertSummary = {
          signature,
          timestamp: alert.timestamp,
          timestampNl: alert.timestampNl,
          price: alert.price,
          sideCounts: sideCounts(alert),
          gap: alert.previousGap,
          entrants: alert.entrants
        };
        state.lastAlertObservedSignature = signature;

        const pendingCandleReview = pendingCandleSignatures.has(signature);
        const emailDuplicate = signature === state.lastAlertSentSignature;
        if (normalSmtpSentAt) {
          if (pendingCandleReview || emailDuplicate) {
            result.duplicate = true;
          }
        } else if (delayModelEnabled && regularIntrusionEmailEnabled && smtpSettings) {
          const emailResult = await sendEmailBestEffort(
            smtpSettings,
            `${sideCounts(alert)} | ${alert.timestampNl}`,
            alertBody(alert, config.symbol)
          );

          if (emailResult.sent) {
            normalSmtpSentAt = nowNlIso();
            normalDelaySentAtBySignature.set(signature, normalSmtpSentAt);
            pendingCandleAlerts[signature] = {
              ...pendingCandleAlerts[signature],
              normalSmtpSentAt
            };
            state.lastAlertSentSignature = signature;
            state.lastAlertSentAt = normalSmtpSentAt;
            recordDelayHistoryBestEffort(alert, signature, 'normal', normalSmtpSentAt);
            result.emailSent = true;
            result.emailSentCount += 1;
          } else {
            result.emailErrors.push({
              type: 'gap-alert',
              signature,
              timestamp: alert.timestamp,
              timestampNl: alert.timestampNl,
              error: emailResult.error
            });
          }
        } else if ((!regularIntrusionEmailEnabled || !delayModelEnabled) && intrusionCandleFilterEnabled) {
          // Preserve the original Delay boundary without delivering the raw
          // intrusion email. Filtered mail still follows the Delay model switch.
          normalSmtpSentAt = nowNlIso();
          pendingCandleAlerts[signature] = {
            ...pendingCandleAlerts[signature],
            normalSmtpSentAt
          };
          console.log('Decentrader regular intrusion email suppressed; Delay cutoff fixed internally:', {
            signature,
            timestamp: alert.timestamp,
            timestampNl: alert.timestampNl,
            delayCutoffAt: normalSmtpSentAt
          });
        } else if (pendingCandleReview || emailDuplicate) {
          result.duplicate = true;
        }

        const candleReview = intrusionCandleReview(
          rows,
          alert,
          intrusionCandleFilterEnabled,
          intrusionCandleCandles,
          normalSmtpSentAt,
          decentraderIntrusionVolumeDeltaEnabled()
        );
        const impulseQualityCutoff = candleReview.delayCutoffAt || nowNlIso();
        const openInterest = candleReview.status === 'PENDING'
          ? undefined
          : await observeBinanceOpenInterestWindow({
              symbol: 'BTCUSDT',
              from: alert.timestamp,
              to: impulseQualityCutoff
            });
        const causalCoinGlass = impulseQualityCoinGlass(
          initialCoinGlassGapLevels,
          signalFirstObservedAt
        );
        const impulseQuality: IntrusionImpulseQuality = evaluateIntrusionImpulseQuality({
          direction: mapDirectionFromAlert(alert),
          alertTimestamp: alert.timestamp,
          gapWidth: alert.previousGap?.width,
          review: candleReview,
          domRecords: decentralizedDomCollector.getHistory({
            from: `${alert.timestamp.replace(' ', 'T')}Z`,
            to: candleReview.delayCutoffAt || nowNlIso(),
            maxPoints: 5_000
          }).records,
          coinGlass: causalCoinGlass,
          openInterest,
          evaluatedAt: impulseQualityCutoff
        });
        const impulseTradeGate = intrusionIqTradeDecision(
          impulseQuality,
          candleReview.enabled && candleReview.status === 'PASS'
        );
        let forwardHurdle: IntrusionForwardHurdle | undefined;
        if (candleReview.status !== 'PENDING') {
          const closedPrices = Array.isArray(candleReview.candleCloses)
            ? candleReview.candleCloses.map(Number).filter(Number.isFinite)
            : [];
          forwardHurdle = await evaluateIntrusionForwardHurdle({
            symbol: 'BTCUSDT',
            direction: mapDirectionFromAlert(alert),
            referencePrice: closedPrices[closedPrices.length - 1] || Number(alert.price),
            review: candleReview,
            coinGlassSnapshot: btcCoinGlassWhaleSnapshot(),
            dataCutoffAt: impulseQualityCutoff
          });
        }
        if (candleReview.status !== 'PENDING') {
          try {
            recordIntrusionTheList({
              market: 'BTC-USD',
              symbol: 'BTCUSDT',
              asset: 'BTC',
              alertTimestamp: alert.timestamp,
              timestampNl: alert.timestampNl,
              direction: mapDirectionFromAlert(alert),
              delayCutoffAt: impulseQualityCutoff,
              filteredStatus: candleReview.status,
              impulseQuality,
              forwardHurdle,
              candleReview,
              coinGlass: causalCoinGlass
            });
          } catch (error) {
            console.warn('BTC intrusion could not be persisted to The List.', {
              signature,
              error: error instanceof Error ? error.message : String(error)
            });
          }
        }
        (alertSummary as any).intrusionCandleReview = candleReview;
        (alertSummary as any).impulseQuality = impulseQuality;
        (alertSummary as any).impulseTradeGate = impulseTradeGate;
        (alertSummary as any).forwardHurdle = forwardHurdle;
        const domStudyAlert = domStudyAlerts.find((candidate) => candidate.signature === signature);
        if (domStudyAlert) {
          (domStudyAlert as any).intrusionCandleReview = candleReview;
          (domStudyAlert as any).impulseQuality = impulseQuality;
          (domStudyAlert as any).impulseTradeGate = impulseTradeGate;
          (domStudyAlert as any).forwardHurdle = forwardHurdle;
        }
        result.intrusionCandleReviews.push({
          signature,
          timestamp: alert.timestamp,
          timestampNl: alert.timestampNl,
          sideCounts: sideCounts(alert),
          impulseQuality,
          impulseTradeGate,
          forwardHurdle,
          ...candleReview
        });
        result.alert = alertSummary;
        result.alerts.push(alertSummary);
        console.log('Decentrader gap alert detected:', alertSummary);

        if (candleReview.enabled && candleReview.status !== 'PASS') {
          if (candleReview.status === 'PENDING') {
            pendingCandleSignatures.add(signature);
          } else {
            pendingCandleSignatures.delete(signature);
            delete pendingCandleAlerts[signature];
          }
          result.tradeSkipped = candleReview.reason;
          result.tradeDecision = {
            at: nowNlIso(),
            outcome: candleReview.status === 'PENDING' ? 'PENDING' : 'SKIPPED',
            reason: candleReview.reason,
            signature,
            timestamp: alert.timestamp,
            timestampNl: alert.timestampNl,
            price: alert.price,
            sideCounts: sideCounts(alert),
            intrusionCandleReview: candleReview
          };
          console.log('Decentrader intrusion candle filter blocked entry:', result.tradeDecision);
          continue;
        }

        if (candleReview.enabled && candleReview.status === 'PASS') {
          pendingCandleSignatures.delete(signature);
        }

        if (delayModelEnabled && candleReview.enabled && candleReview.status === 'PASS' && smtpSettings) {
          const filteredSignature = `FILTERED|${signature}`;
          if (filteredSignature !== state.lastFilteredAlertSentSignature) {
            const filteredEmailResult = await sendEmailBestEffort(
              smtpSettings,
              `FILTERED BTC ${sideCounts(alert)} | ${forwardHurdle?.headline || 'HURDLE DATA GAP'} | ${impulseQuality.headline} | ${alert.timestampNl}`,
              `${filteredAlertBody(alert, config.symbol, candleReview)}\n\nIQ trade gate: ${impulseTradeGate.allowed ? 'ALLOWED' : 'BLOCKED'} - ${impulseTradeGate.reason}\n\n${forwardHurdle ? forwardHurdleBody(forwardHurdle) : 'Forward hurdle scan unavailable.'}`
            );

            if (filteredEmailResult.sent) {
              const smtpSentAt = nowNlIso();
              state.lastFilteredAlertSentSignature = filteredSignature;
              state.lastAlertSentAt = smtpSentAt;
              recordDelayHistoryBestEffort(alert, filteredSignature, 'filtered', smtpSentAt);
              result.emailSent = true;
              result.emailSentCount += 1;
            } else {
              result.emailErrors.push({
                type: 'filtered-gap-alert',
                signature: filteredSignature,
                timestamp: alert.timestamp,
                timestampNl: alert.timestampNl,
                error: filteredEmailResult.error
              });
            }
          }
        }

        if (!impulseTradeGate.allowed) {
          delete pendingCandleAlerts[signature];
          result.tradeSkipped = impulseTradeGate.reason;
          result.tradeDecision = {
            at: nowNlIso(),
            outcome: 'SKIPPED',
            reason: impulseTradeGate.reason,
            signature,
            timestamp: alert.timestamp,
            timestampNl: alert.timestampNl,
            price: alert.price,
            sideCounts: sideCounts(alert),
            intrusionCandleReview: candleReview,
            impulseQuality,
            impulseTradeGate,
            forwardHurdle
          };
          console.log('Decentrader IQ trade filter blocked entry:', result.tradeDecision);
          continue;
        }

        if (!delayModelEnabled) {
          delete pendingCandleAlerts[signature];
          result.tradeSkipped = 'DECENTRADER_DELAY_ENTRY_MODEL_ENABLED is false; Delay entries are disabled.';
          this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', result.tradeSkipped, {
            intrusionCandleReview: candleReview,
            impulseQuality,
            impulseTradeGate,
            forwardHurdle
          });
          continue;
        }

        await this.maybeExecuteTradeForAlert(alert, signature, state, result, {
          allowDelayedSignal: candleReview.enabled && candleReview.status === 'PASS',
          signalFirstObservedAt,
          intrusionCandleReview: candleReview,
          initialCoinGlassGapLevels
        });
        delete pendingCandleAlerts[signature];
      }

      const sentTpHitSignatures = new Set<string>([
        ...(state.lastTpHitSentSignatures || []),
        ...(state.lastTpHitSentSignature ? [state.lastTpHitSentSignature] : [])
      ]);

      for (const hit of tpHits) {
        const signature = tpHitSignature(hit);
        const hitSummary = {
          signature,
          timestamp: hit.timestamp,
          timestampNl: hit.timestampNl,
          price: hit.price,
          previousPrice: hit.previousPrice,
          label: hit.label,
          direction: hit.direction,
          zone: hit.zone
        };
        state.lastTpHitObservedSignature = signature;
        result.tpHit = hitSummary;
        result.tpHits.push(hitSummary);

        if (sentTpHitSignatures.has(signature)) {
          result.duplicate = true;
          continue;
        }

        if (smtpSettings) {
          const emailResult = await sendEmailBestEffort(
            smtpSettings,
            `[${smtpSettings.jobName}] ${hit.timestampNl} | ${hit.label} hit ${money(hit.zone.price)}`,
            tpHitBody(hit, config.symbol)
          );

          if (emailResult.sent) {
            state.lastTpHitSentSignature = signature;
            sentTpHitSignatures.add(signature);
            state.lastTpHitSentAt = nowNlIso();
            result.emailSent = true;
            result.emailSentCount += 1;
          } else {
            result.emailErrors.push({
              type: 'tp-hit',
              signature,
              timestamp: hit.timestamp,
              timestampNl: hit.timestampNl,
              label: hit.label,
              error: emailResult.error
            });
          }
        }
      }
      state.lastTpHitSentSignatures = Array.from(sentTpHitSignatures).slice(-50);
      state.pendingIntrusionCandleAlertSignatures = intrusionCandleFilterEnabled
        ? Array.from(pendingCandleSignatures).slice(-50)
        : [];
      state.pendingIntrusionCandleAlerts = intrusionCandleFilterEnabled
        ? Object.fromEntries(
            state.pendingIntrusionCandleAlertSignatures.map((signature) => [
              signature,
              pendingCandleAlerts[signature] || { firstObservedAt: nowNlIso(), coinGlassGapLevels: [] }
            ])
          )
        : {};

      refreshIntrusionDomStudy({
        alerts: domStudyAlerts,
        delayRecords: readDecentraderDelayHistory().records,
        frames: this.latestTimelapsePayload?.frames || [],
        events: this.latestTimelapsePayload?.events || [],
        rsiFrames: this.latestTimelapsePayload?.rsiStudy?.frames || [],
        coinGlassObservations: coinglassWhaleSnapshot().observations,
        historyStartTimestamp,
        now: nowNlIso()
      });
      result.intrusionDomStudy = intrusionDomStudySnapshot();
      this.latestTimelapsePayload.intrusionDomStudy = result.intrusionDomStudy;

      writeState(config.stateFile, state);
      this.status = {
        ...this.status,
        running: false,
        lastFinishedAt: nowNlIso(),
        lastResult: result
      };
      return result;
    } catch (error) {
      this.status = {
        ...this.status,
        running: false,
        lastFinishedAt: nowNlIso(),
        lastError: error instanceof Error ? error.message : String(error)
      };
      throw error;
    }
  }

  private async processDailyMasterScanner(
    rows: DecentraderRow[],
    rsiStudy: RsiStudyPayload | undefined,
    previousDataTimestamp: string | undefined,
    state: AlertState,
    result: any,
    smtpSettings: SmtpSettings | undefined
  ): Promise<void> {
    if (!decentraderMasterRsiScannerEnabled()) {
      state.masterScannerActive = false;
      state.masterScannerActivatedAt = undefined;
      state.masterScannerArmed = false;
      state.masterScannerArmedAt = undefined;
      state.masterScannerGapLeft = undefined;
      state.masterScannerGapRight = undefined;
      state.masterScannerFertileCount = 0;
      state.masterScannerFertileSentSignatures = [];
      result.masterScanner = {
        enabled: false,
        active: false,
        armed: false,
        fertileCount: 0,
        reason: 'Daily RSI master scanner disabled by DECENTRADER_MASTER_RSI_SCANNER_ENABLED.'
      };
      result.masterScannerEventCount = 0;
      return;
    }

    if (!rsiStudy?.enabled || !rows.length) {
      result.masterScanner = { enabled: false, reason: 'RSI study unavailable.' };
      return;
    }

    const startIndex = masterScannerProcessStartIndex(rows, previousDataTimestamp);
    const sentFertileSignatures = new Set<string>(
      (state.masterScannerFertileSentSignatures || []).flatMap((signature) => [
        signature,
        normalizeMasterScannerFertileSignature(signature)
      ])
    );
    const events: any[] = [];

    for (let frameIndex = startIndex; frameIndex < rows.length; frameIndex += 1) {
      const row = rows[frameIndex];
      const timestamp = String(row?.timestamp || '');
      const status = dailyMasterScannerStatus(rsiStudy, frameIndex);
      const wasActive = Boolean(state.masterScannerActive);

      if (status.active && !wasActive) {
        state.masterScannerActive = true;
        state.masterScannerActivatedAt = timestamp;
        if (!state.masterScannerArmed || (state.masterScannerFertileCount || 0) >= status.maxIntrusions) {
          const armGap = masterScannerGapForFrame(rows, frameIndex);
          state.masterScannerArmed = true;
          state.masterScannerArmedAt = timestamp;
          state.masterScannerGapLeft = armGap?.left;
          state.masterScannerGapRight = armGap?.right;
          state.masterScannerFertileCount = 0;
          state.masterScannerFertileSentSignatures = [];
          sentFertileSignatures.clear();
        }

        const signature = masterScannerActivationSignature(timestamp, status.zoneLow, status.zoneHigh);
        events.push({ type: 'active', signature, timestamp, timestampNl: nlTime(timestamp), status });
        console.log('Decentrader Daily RSI master scanner active:', {
          signature,
          timestamp,
          timestampNl: nlTime(timestamp),
          dRsi: status.dRsi,
          zone: `${status.zoneLow}-${status.zoneHigh}`,
          maxIntrusions: status.maxIntrusions
        });

        if (smtpSettings && signature !== state.masterScannerActivatedSignature) {
          const emailResult = await sendEmailBestEffort(
            smtpSettings,
            `Master scanner active - waiting for ${status.maxIntrusions} intrusions`,
            masterScannerBody('Daily RSI master scanner active.', row, status, this.config().symbol, [
              `Waiting for: ${status.maxIntrusions} fertile intrusion histo${status.maxIntrusions === 1 ? '' : 's'}`,
              `Gap edge disarm: ${Number.isFinite(Number(state.masterScannerGapLeft)) && Number.isFinite(Number(state.masterScannerGapRight)) ? `${money(state.masterScannerGapLeft)} / ${money(state.masterScannerGapRight)}` : 'waiting for clean gap edges'}`,
              ...masterScannerActionLines(
                state.masterScannerFertileCount || 0,
                status.maxIntrusions,
                Boolean(state.masterScannerArmed),
                true
              )
            ])
          );

          if (emailResult.sent) {
            state.masterScannerActivatedSignature = signature;
            result.emailSent = true;
            result.emailSentCount += 1;
          } else {
            result.emailErrors.push({
              type: 'master-scanner-active',
              signature,
              timestamp,
              timestampNl: nlTime(timestamp),
              error: emailResult.error
            });
          }
        }
      }

      if (!status.active && wasActive) {
        const signature = masterScannerDeactivationSignature(timestamp);
        events.push({ type: 'deactivated', signature, timestamp, timestampNl: nlTime(timestamp), status });
        console.log('Decentrader Daily RSI master zone deactivated:', {
          signature,
          timestamp,
          timestampNl: nlTime(timestamp),
          dRsi: status.dRsi,
          usedIntrusions: state.masterScannerFertileCount || 0,
          stillArmed: Boolean(state.masterScannerArmed)
        });

        if (smtpSettings && signature !== state.masterScannerDeactivatedSignature) {
          const emailResult = await sendEmailBestEffort(
            smtpSettings,
            'Master RSI zone deactivated',
            masterScannerBody('Daily RSI master zone deactivated.', row, status, this.config().symbol, [
              `Fertile intrusions used: ${state.masterScannerFertileCount || 0}/${status.maxIntrusions}`,
              `Fertile slots still armed: ${state.masterScannerArmed ? 'yes' : 'no'}`,
              ...masterScannerActionLines(
                state.masterScannerFertileCount || 0,
                status.maxIntrusions,
                Boolean(state.masterScannerArmed),
                false
              )
            ])
          );

          if (emailResult.sent) {
            state.masterScannerDeactivatedSignature = signature;
            result.emailSent = true;
            result.emailSentCount += 1;
          } else {
            result.emailErrors.push({
              type: 'master-scanner-deactivated',
              signature,
              timestamp,
              timestampNl: nlTime(timestamp),
              error: emailResult.error
            });
          }
        }

        state.masterScannerActive = false;
        state.masterScannerActivatedAt = undefined;
      }

      if (!state.masterScannerArmed) continue;

      if (!Number.isFinite(Number(state.masterScannerGapLeft)) || !Number.isFinite(Number(state.masterScannerGapRight))) {
        const currentGap = masterScannerGapForFrame(rows, frameIndex);
        if (currentGap) {
          state.masterScannerGapLeft = currentGap.left;
          state.masterScannerGapRight = currentGap.right;
        }
      }

      const edgeTouch = masterScannerEdgeTouch(row, state);
      if (edgeTouch) {
        state.masterScannerArmed = false;
        state.masterScannerGapLeft = undefined;
        state.masterScannerGapRight = undefined;
        events.push({
          type: 'master-scanner-disarmed',
          timestamp,
          timestampNl: nlTime(timestamp),
          reason: `Gap ${edgeTouch.edge} edge was touched before remaining fertile intrusions were used.`,
          edge: edgeTouch.edge,
          edgePrice: edgeTouch.edgePrice,
          high: edgeTouch.high,
          low: edgeTouch.low,
          price: edgeTouch.price,
          maxIntrusions: status.maxIntrusions,
          fertileCount: state.masterScannerFertileCount || 0,
          status
        });
        console.log('Decentrader Daily RSI master scanner disarmed by gap edge touch:', {
          timestamp,
          timestampNl: nlTime(timestamp),
          edge: edgeTouch.edge,
          edgePrice: edgeTouch.edgePrice,
          high: edgeTouch.high,
          low: edgeTouch.low,
          price: edgeTouch.price,
          fertileIntrusions: state.masterScannerFertileCount || 0,
          maxIntrusions: status.maxIntrusions
        });

        if (smtpSettings) {
          const emailResult = await sendEmailBestEffort(
            smtpSettings,
            'Master scanner disarmed - gap edge touched',
            masterScannerBody('Daily RSI master scanner disarmed by gap edge touch.', row, status, this.config().symbol, [
              `Touched edge: ${edgeTouch.edge} ${money(edgeTouch.edgePrice)}`,
              `Candle range: ${money(edgeTouch.low)} - ${money(edgeTouch.high)}`,
              `Fertile intrusions used: ${state.masterScannerFertileCount || 0}/${status.maxIntrusions}`,
              ...masterScannerActionLines(
                state.masterScannerFertileCount || 0,
                status.maxIntrusions,
                false,
                Boolean(state.masterScannerActive)
              )
            ])
          );

          if (emailResult.sent) {
            result.emailSent = true;
            result.emailSentCount += 1;
          } else {
            result.emailErrors.push({
              type: 'master-scanner-disarmed-gap-edge',
              timestamp,
              timestampNl: nlTime(timestamp),
              error: emailResult.error
            });
          }
        }

        continue;
      }

      const alert = detectGapIntrusion(rows, frameIndex);
      if (!alert?.entrants.length) continue;

      for (const entrant of alert.entrants) {
        const currentCount = state.masterScannerFertileCount || 0;
        if (currentCount >= status.maxIntrusions) {
          state.masterScannerArmed = false;
          state.masterScannerGapLeft = undefined;
          state.masterScannerGapRight = undefined;
          events.push({
            type: 'master-scanner-disarmed',
            timestamp,
            timestampNl: nlTime(timestamp),
            reason: `First ${status.maxIntrusions} fertile intrusions already used.`,
            maxIntrusions: status.maxIntrusions,
            status
          });
          break;
        }

        const ordinal = currentCount + 1;
        const signature = masterScannerFertileSignature(timestamp, entrant);
        if (sentFertileSignatures.has(signature)) continue;

        events.push({
          type: 'fertile-intrusion',
          signature,
          timestamp,
          timestampNl: nlTime(timestamp),
          ordinal,
          maxIntrusions: status.maxIntrusions,
          entrant,
          status
        });
        console.log('Decentrader Daily RSI fertile intrusion detected:', {
          signature,
          timestamp,
          timestampNl: nlTime(timestamp),
          ordinal,
          maxIntrusions: status.maxIntrusions,
          dRsi: status.dRsi,
          entrant
        });

        if (smtpSettings) {
          const emailResult = await sendEmailBestEffort(
            smtpSettings,
            `Intrusion Histo ${ordinal} activated`,
            masterScannerBody(`Intrusion Histo ${ordinal} activated.`, row, status, this.config().symbol, [
              `Histo: ${entrant.side}${entrant.leverage} ${money(entrant.price)}`,
              `Gap side: ${entrant.gapSide || '-'}`,
              `New count: ${entrant.newCount || 0}`,
              `Fertile slot: ${ordinal}/${status.maxIntrusions}`,
              ...masterScannerActionLines(
                ordinal,
                status.maxIntrusions,
                ordinal < status.maxIntrusions,
                Boolean(state.masterScannerActive)
              )
            ])
          );

          if (emailResult.sent) {
            result.emailSent = true;
            result.emailSentCount += 1;
          } else {
            result.emailErrors.push({
              type: 'master-scanner-fertile-intrusion',
              signature,
              timestamp,
              timestampNl: nlTime(timestamp),
              ordinal,
              error: emailResult.error
            });
          }
        }

        sentFertileSignatures.add(signature);
        state.masterScannerFertileCount = ordinal;
        if (ordinal >= status.maxIntrusions) {
          state.masterScannerArmed = false;
          state.masterScannerGapLeft = undefined;
          state.masterScannerGapRight = undefined;
          events.push({
            type: 'master-scanner-disarmed',
            timestamp,
            timestampNl: nlTime(timestamp),
            reason: `First ${status.maxIntrusions} fertile intrusions completed; waiting for next Daily RSI zone touch.`,
            maxIntrusions: status.maxIntrusions,
            status
          });
          console.log('Decentrader Daily RSI master scanner disarmed:', {
            timestamp,
            timestampNl: nlTime(timestamp),
            fertileIntrusions: ordinal,
            maxIntrusions: status.maxIntrusions,
            reason: 'Configured fertile intrusion count reached; waiting for the next Daily RSI zone touch.'
          });
        }
      }
    }

    state.masterScannerFertileSentSignatures = Array.from(sentFertileSignatures).slice(-50);
    const latestIndex = rows.length - 1;
    const latestStatus = dailyMasterScannerStatus(rsiStudy, latestIndex);
    result.masterScanner = {
      active: Boolean(state.masterScannerActive),
      armed: Boolean(state.masterScannerArmed),
      activatedAt: state.masterScannerActivatedAt || null,
      armedAt: state.masterScannerArmedAt || null,
      gapLeft: state.masterScannerGapLeft ?? null,
      gapRight: state.masterScannerGapRight ?? null,
      dRsi: latestStatus.dRsi,
      zoneLow: latestStatus.zoneLow,
      zoneHigh: latestStatus.zoneHigh,
      maxIntrusions: latestStatus.maxIntrusions,
      fertileCount: state.masterScannerFertileCount || 0,
      events
    };
    result.masterScannerEventCount = events.length;
    if (events.length) result.alertCount += events.length;
  }

  private async maybeSyncDynamicTakeProfits(state: AlertState, result: any, preparedPlan?: any): Promise<void> {
    if (!decentraderDynamicTpEnabled()) {
      result.dynamicTpSync = {
        outcome: 'DISABLED',
        reason: 'DECENTRADER_DYNAMIC_TP_ENABLED is false.'
      };
      return;
    }


    const executor = this.tradeExecutor;
    const syncTakeProfits = executor?.syncTakeProfits;

    if (!executor || !syncTakeProfits) {
      result.dynamicTpSync = {
        outcome: 'SKIPPED',
        reason: 'The dYdX executor does not expose TP-only synchronization.'
      };
      return;
    }

    const market = decentraderTradeMarket();

    try {
      const account = await executor.getAccountSnapshot([market]);
      const position = existingMarketPosition(account, market);

      if (!position) {
        delete state.managedPosition;
        result.dynamicTpSync = {
          outcome: 'SKIPPED',
          reason: `${market} is flat; no dynamic TP sync needed.`
        };
        return;
      }

      const managedPosition = state.managedPosition;
      const positionDirection: TradePlanDirection = position.size > 0 ? 'long' : 'short';
      const entryPriceMismatch = Boolean(
        managedPosition?.entryPrice &&
        position.entryPrice &&
        Math.abs(position.entryPrice - managedPosition.entryPrice) / managedPosition.entryPrice > 0.005
      );
      const positionGrewBeyondManagedSize =
        managedPosition &&
        Math.abs(position.size) > managedPosition.initialSize + 0.00000001;

      if (
        !managedPosition ||
        managedPosition.market.replace(/_/g, '-').toUpperCase() !== market ||
        managedPosition.direction !== positionDirection ||
        entryPriceMismatch ||
        positionGrewBeyondManagedSize
      ) {
        result.dynamicTpSync = {
          outcome: 'SKIPPED',
          reason: 'Existing BTC position was not opened by this Decentrader monitor; TP orders were preserved.',
          market,
          position,
          managedPosition: managedPosition || null
        };
        return;
      }

      if (managedPosition.takeProfitMode === 'manual-locked') {
        result.dynamicTpSync = {
          outcome: 'LOCKED',
          reason: 'Manual BTC TP ladder is locked; dynamic map TP refresh was skipped.',
          market,
          position,
          takeProfits: managedPosition.takeProfits || []
        };
        return;
      }

      const plan = preparedPlan || (managedPosition.planSource === 'binance-spot-public-v2'
        ? await this.getTradePlan(account, market, positionDirection, 'manual-override')
        : await this.getTradePlan(account, market));
      plan.marketInfo = account.markets[market];
      const currentPrice = Number(plan.marketInfo?.oraclePrice);
      if (!Number.isFinite(currentPrice) || !(currentPrice > 0) || (positionDirection === 'long'
        ? currentPrice <= managedPosition.currentStop : currentPrice >= managedPosition.currentStop)) {
        result.dynamicTpSync = { outcome: 'SKIPPED', reason: 'No valid price or stop breached; awaiting protective management.' };
        return;
      }
      const alert = buildDecentraderDynamicTpAlert(plan, position);
      const proposedTakeProfits = (alert as any).take_profits || [];
      const directionalPlan = plan?.plans?.[positionDirection];
      const minimumOrderSize =
        numberOrZero(directionalPlan?.sizing?.minimumOrderSize) ||
        numberOrZero(plan?.marketInfo?.stepSize);
      const stabilized = stabilizeManagedTakeProfits(
        managedPosition,
        proposedTakeProfits,
        Math.abs(position.size),
        nowNlIso(),
        Array.isArray(state.lastTradeDecision?.takeProfits)
          ? state.lastTradeDecision.takeProfits
          : [],
        minimumOrderSize,
        {
          currentPrice: numberOrZero(plan?.marketInfo?.oraclePrice) || numberOrZero(plan?.price)
        }
      );
      const takeProfits = stabilized.takeProfits;
      (alert as any).take_profits = takeProfits;

      if (!takeProfits.length) {
        result.dynamicTpSync = {
          outcome: 'SKIPPED',
          reason: 'No placeable map-derived TP levels; existing TP orders were preserved.',
          market,
          position,
          tp1Lifecycle: stabilized.lifecycle || null,
          tpRatchetLifecycle: stabilized.ratchetLifecycle
        };
        return;
      }

      const syncResult = await syncTakeProfits(alert);
      result.dynamicTpSync = {
        ...syncResult,
        market,
        position,
        timestamp: plan.timestamp,
        timestampNl: plan.timestampNl,
        takeProfits,
        tp1Lifecycle: stabilized.lifecycle || null,
        tpRatchetLifecycle: stabilized.ratchetLifecycle,
        tp1ConsumedNow: stabilized.consumedNow
      };
      console.log('Decentrader dynamic TP sync:', result.dynamicTpSync);
    } catch (error) {
      result.dynamicTpSync = {
        outcome: 'ERROR',
        reason: error instanceof Error ? error.message : String(error),
        market
      };
      console.error('Decentrader dynamic TP sync failed; position and SL were left unchanged:', error);
    }
  }

  private async maybeSyncDynamicStopLoss(state: AlertState, result: any): Promise<void> {
    if (!decentraderDynamicSlEnabled()) {
      result.dynamicSlSync = {
        outcome: 'DISABLED',
        reason: 'DECENTRADER_DYNAMIC_SL_ENABLED is false.'
      };
      return;
    }


    const executor = this.tradeExecutor;
    const syncTrailingStop = executor?.syncTrailingStop;

    if (!executor || !syncTrailingStop) {
      result.dynamicSlSync = {
        outcome: 'SKIPPED',
        reason: 'The dYdX executor does not expose idempotent SL synchronization.'
      };
      return;
    }

    const market = decentraderTradeMarket();

    try {
      const account = await executor.getAccountSnapshot([market]);
      const position = existingMarketPosition(account, market);

      if (!position) {
        const managedPosition = state.managedPosition;

        if (managedPosition) {
          const flatCleanupAlert = buildDecentraderFlatCleanupAlert(market, managedPosition);

          console.warn('Decentrader managed position is flat; running dYdX FLAT cleanup for remaining TP/SL orders:', {
            market,
            managedPosition
          });

          await executor.placeOrder(flatCleanupAlert);
          delete state.managedPosition;
          result.dynamicSlSync = {
            outcome: 'FLAT_CLEANED_UP',
            reason: `${market} is flat; dYdX FLAT target flow was run to cancel remaining managed TP/SL orders.`,
            market,
            managedPosition,
            flatAlert: {
              strategy: flatCleanupAlert.strategy,
              market: flatCleanupAlert.market,
              desired_position: (flatCleanupAlert as any).desired_position,
              signal: (flatCleanupAlert as any).signal,
              profile: (flatCleanupAlert as any).profile
            }
          };
          console.log('Decentrader flat managed-order cleanup:', result.dynamicSlSync);
          return;
        }

        delete state.managedPosition;
        result.dynamicSlSync = {
          outcome: 'SKIPPED',
          reason: `${market} is flat; no dynamic SL sync needed.`
        };
        return;
      }

      const managedPosition = state.managedPosition;
      const positionDirection: TradePlanDirection = position.size > 0 ? 'long' : 'short';
      const entryPriceMismatch = Boolean(
        managedPosition?.entryPrice &&
        position.entryPrice &&
        Math.abs(position.entryPrice - managedPosition.entryPrice) / managedPosition.entryPrice > 0.005
      );
      const positionGrewBeyondManagedSize =
        managedPosition &&
        Math.abs(position.size) > managedPosition.initialSize + 0.00000001;

      if (
        !managedPosition ||
        managedPosition.market.replace(/_/g, '-').toUpperCase() !== market ||
        managedPosition.direction !== positionDirection ||
        entryPriceMismatch ||
        positionGrewBeyondManagedSize
      ) {
        result.dynamicSlSync = {
          outcome: 'SKIPPED',
          reason: 'Existing BTC position was not opened by this Decentrader monitor; SL orders were preserved.',
          market,
          position,
          managedPosition: managedPosition || null
        };
        return;
      }

      if (!managedPosition.currentStop || managedPosition.currentStop <= 0) {
        result.dynamicSlSync = {
          outcome: 'SKIPPED',
          reason: 'Managed position has no known current stop yet; trailing SL synchronization skipped.',
          market,
          position,
          managedPosition
        };
        return;
      }

      const marketInfo = account.markets[market];
      const currentPrice = numberOrZero(marketInfo?.oraclePrice);
      if (!(currentPrice > 0)) throw new Error(`No current dYdX price for ${market} stop management.`);
      const timestamp = nowNlIso();
      const plan = { market, marketInfo, price: currentPrice, timestamp, timestampNl: nlTime(timestamp) };
      const rows = dydxHourlyCandlesToFractalRows(
        await fetchDydxHourlyCandlesForMarket(market)
      );
      const frameIndex = rows.length - 1;
      const fractalDelay = decentraderDynamicSlFractalDelay();
      // Legacy positions were anchored to map rows; rebase once before resuming tighten-only moves.
      const needsDydxFractalRebase =
        managedPosition.currentStopFractalCandleSource !== 'dydx-1h' ||
        managedPosition.currentStopFractalSource === 'ohlc4';

      const hasStopFractalAnchor =
        utcTimestampMs(managedPosition.currentStopFractalTimestamp) !== undefined ||
        managedPosition.currentStopFractalIndex !== undefined;
      const rebaseStop = needsDydxFractalRebase && rows.length && frameIndex >= 0 && currentPrice > 0
        ? buildFractalStop(rows, frameIndex, positionDirection, currentPrice, {
            fractalDelay,
            enforceMinDistance: false,
            missingReason: 'Waiting for a confirmed dYdX fractal before rebasing the legacy trailing stop.'
          })
        : undefined;
      const delayedStop = hasStopFractalAnchor && rows.length && frameIndex >= 0 && currentPrice > 0
        ? buildFractalStop(rows, frameIndex, positionDirection, currentPrice, {
            afterFractalIndex: managedPosition.currentStopFractalIndex,
            afterFractalTimestamp: managedPosition.currentStopFractalTimestamp,
            fractalDelay,
            enforceMinDistance: false,
            missingReason: `Waiting for ${fractalDelay + 1} confirmed newer fractal(s) after the current SL fractal before moving the trailing stop.`
          })
        : undefined;
      const candidateStopDetails = needsDydxFractalRebase
        ? rebaseStop
        : !hasStopFractalAnchor
          ? buildFractalStop(rows, frameIndex, positionDirection, currentPrice, { fractalDelay, enforceMinDistance: false })
          : delayedStop;
      const candidateStop = numberOrZero(candidateStopDetails?.price);
      const candidateStopOnCorrectSide =
        candidateStop > 0 &&
        currentPrice > 0 &&
        (positionDirection === 'long'
          ? candidateStop < currentPrice
          : candidateStop > currentPrice);
      const stopBreached =
        currentPrice > 0 &&
        (positionDirection === 'long'
          ? currentPrice <= managedPosition.currentStop
          : currentPrice >= managedPosition.currentStop);

      if (stopBreached) {
        const flatAlert = buildDecentraderStopBreachFlatAlert(
          market,
          currentPrice,
          position,
          managedPosition.currentStop
        );

        console.error('Managed Decentrader SL was breached while residual position remained open; flattening residual:', {
          market,
          position,
          currentPrice,
          currentStop: managedPosition.currentStop,
          managedPosition
        });

        await executor.placeOrder(flatAlert);

        const accountAfterFlat = await executor.getAccountSnapshot([market]);
        const remainingPosition = existingMarketPosition(accountAfterFlat, market);

        if (!remainingPosition) {
          delete state.managedPosition;
        }

        result.dynamicSlSync = {
          outcome: remainingPosition ? 'FLATTEN_ATTEMPTED' : 'FLATTENED',
          reason: remainingPosition
            ? 'Managed SL was breached; residual flatten was attempted but a position is still visible.'
            : 'Managed SL was breached; residual position was flattened through the dYdX FLAT target flow.',
          market,
          position,
          remainingPosition: remainingPosition || null,
          currentPrice,
          breachedStop: managedPosition.currentStop,
          flatAlert: {
            strategy: flatAlert.strategy,
            market: flatAlert.market,
            desired_position: (flatAlert as any).desired_position,
            size: flatAlert.size,
            signal: (flatAlert as any).signal,
            profile: (flatAlert as any).profile
          }
        };
        console.log('Decentrader stop-breach residual flat:', result.dynamicSlSync);
        return;
      }

      const minImprovementPct = 0;
      const improves = needsDydxFractalRebase || (
        positionDirection === 'long'
          ? candidateStop > managedPosition.currentStop
          : candidateStop < managedPosition.currentStop
      );

      if (
        !candidateStopDetails?.valid ||
        !candidateStop ||
        !candidateStopOnCorrectSide ||
        !improves
      ) {
        if (!decentraderDynamicSlCoverageSyncEnabled()) {
          result.dynamicSlSync = {
            outcome: 'UNCHANGED',
            reason: 'Delayed confirmed fractal stop does not improve the managed SL enough, or the next delayed fractal is not confirmed yet; coverage refresh is disabled to avoid duplicate dYdX conditional stops when indexer visibility lags.',
            market,
            position,
            currentStop: managedPosition.currentStop,
            candidateStop: candidateStop || null,
            currentPrice,
            candidateStopOnCorrectSide,
            minImprovementPct,
            fractalDelay,
            currentStopFractalIndex: managedPosition.currentStopFractalIndex,
            currentStopFractalTimestamp: managedPosition.currentStopFractalTimestamp,
            needsDydxFractalRebase,
            coverageSyncEnabled: false,
            stop: candidateStopDetails || null
          };

          console.log('Decentrader dynamic SL coverage sync skipped:', result.dynamicSlSync);
          return;
        }

        const coverageAlert = buildDecentraderDynamicSlAlert(
          plan,
          position,
          managedPosition.currentStop
        );
        const coverageSyncResult = await syncTrailingStop(coverageAlert);

        result.dynamicSlSync = {
          ...coverageSyncResult,
          outcome: coverageSyncResult?.outcome === 'UPDATED' ? 'UPDATED' : 'UNCHANGED',
          reason:
            coverageSyncResult?.outcome === 'UPDATED'
              ? 'Delayed confirmed fractal stop does not improve the managed SL enough, but protective stop coverage was resized/refreshed.'
              : 'Delayed confirmed fractal stop does not improve the managed SL enough, or the next delayed fractal is not confirmed yet; protective stop coverage was checked.',
          market,
          position,
          currentStop: managedPosition.currentStop,
          candidateStop: candidateStop || null,
          currentPrice,
          candidateStopOnCorrectSide,
          minImprovementPct,
          fractalDelay,
          currentStopFractalIndex: managedPosition.currentStopFractalIndex,
          currentStopFractalTimestamp: managedPosition.currentStopFractalTimestamp,
          needsDydxFractalRebase,
          stop: candidateStopDetails || null
        };

        if (coverageSyncResult?.outcome === 'UPDATED') {
          managedPosition.currentStopUpdatedAt = nowNlIso();
        }

        console.log('Decentrader dynamic SL coverage sync:', result.dynamicSlSync);
        return;
      }

      if (!decentraderDynamicSlLiveUpdatesEnabled()) {
        result.dynamicSlSync = {
          outcome: 'READY',
          reason: 'Delayed confirmed fractal stop improves the managed SL, but live dynamic SL order updates are disabled to avoid duplicate dYdX conditional stops while indexer visibility is unreliable.',
          market,
          position,
          previousStop: managedPosition.currentStop,
          candidateStop,
          liveUpdatesEnabled: false,
          timestamp: plan.timestamp,
          timestampNl: plan.timestampNl,
          fractalDelay,
          currentStopFractalIndex: managedPosition.currentStopFractalIndex,
          currentStopFractalTimestamp: managedPosition.currentStopFractalTimestamp,
          needsDydxFractalRebase,
          stop: candidateStopDetails
        };

        console.log('Decentrader dynamic SL live update skipped:', result.dynamicSlSync);
        return;
      }

      const alert = buildDecentraderDynamicSlAlert(plan, position, candidateStop, candidateStopDetails);
      const syncResult = await syncTrailingStop(alert);
      result.dynamicSlSync = {
        ...syncResult,
        market,
        position,
        previousStop: managedPosition.currentStop,
        candidateStop,
        timestamp: plan.timestamp,
        timestampNl: plan.timestampNl,
        fractalDelay,
        previousStopFractalIndex: managedPosition.currentStopFractalIndex,
        previousStopFractalTimestamp: managedPosition.currentStopFractalTimestamp,
        needsDydxFractalRebase,
        stop: candidateStopDetails
      };

      if (syncResult?.outcome === 'UPDATED' || syncResult?.outcome === 'UNCHANGED') {
        managedPosition.currentStop = candidateStop;
        managedPosition.currentStopUpdatedAt = nowNlIso();
        if (candidateStopDetails?.fractal) {
          managedPosition.currentStopFractalIndex = candidateStopDetails.fractal.index;
          managedPosition.currentStopFractalTimestamp = candidateStopDetails.fractal.timestamp;
          managedPosition.currentStopFractalPrice = candidateStopDetails.fractal.price;
          managedPosition.currentStopFractalSource = candidateStopDetails.fractal.source;
          managedPosition.currentStopFractalCandleSource = 'dydx-1h';
        }
      }

      console.log('Decentrader dynamic SL sync:', result.dynamicSlSync);
    } catch (error) {
      result.dynamicSlSync = {
        outcome: 'ERROR',
        reason: error instanceof Error ? error.message : String(error),
        market
      };
      console.error('Decentrader dynamic SL sync failed; existing stops were left unchanged:', error);
    }
  }

  private recordTradeDecision(
    state: AlertState,
    result: any,
    alert: GapAlert,
    signature: string,
    outcome: TradeDecisionOutcome,
    reason: string,
    details: Record<string, unknown> = {}
  ): void {
    const decision = {
      at: nowNlIso(),
      outcome,
      reason,
      signature,
      timestamp: alert.timestamp,
      timestampNl: alert.timestampNl,
      price: alert.price,
      sideCounts: sideCounts(alert),
      direction: mapDirectionFromAlert(alert) || 'none',
      theDelay: result.theDelay || undefined,
      coinGlassDelayReview: result.coinGlassDelayReview || undefined,
      ...details
    };

    state.lastTradeDecision = decision;
    result.tradeDecision = decision;
    result.lastTradeDecision = decision;
    console.log('Decentrader auto-trade decision:', decision);
  }

  private async maybeExecuteTradeForAlert(
    alert: GapAlert,
    signature: string,
    state: AlertState,
    result: any,
    options: TradeEvaluationOptions = {}
  ): Promise<void> {
    return this.coordinator.exclusive(() => this.executeTradeExclusive(alert, signature, state, result, options));
  }

  private async executeTradeExclusive(
    alert: GapAlert,
    signature: string,
    state: AlertState,
    result: any,
    options: TradeEvaluationOptions = {}
  ): Promise<void> {
    if (decentraderTradeMarket() === 'BTC-USD' && !options.dryRun) {
      result.tradeSkipped = 'BTC_ENTRY_MODE owns BTC entries; the legacy Delay trade route is disabled.';
      return;
    }
    if (!decentraderAutoTradeEnabled()) {
      result.tradeSkipped = 'DECENTRADER_AUTO_TRADE_ENABLED is not true.';
      this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', result.tradeSkipped);
      return;
    }

    if (
      btcManualTradeOverrideIsArmed() &&
      !options.dryRun &&
      options.liveTestHoldSeconds === undefined
    ) {
      result.tradeSkipped = 'An armed BTC manual entry/TP override has priority over automatic Decentrader entries.';
      this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', result.tradeSkipped);
      return;
    }

    if (!this.tradeExecutor) {
      result.tradeSkipped = 'No dYdX trade executor is configured.';
      this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', result.tradeSkipped);
      return;
    }

    if (signature === state.lastTradeExecutedSignature) {
      result.tradeSkipped = 'Duplicate Decentrader trade signature.';
      result.duplicate = true;
      this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', result.tradeSkipped);
      return;
    }

    const latestTimestamp = this.latestRows?.[this.latestRows.length - 1]?.timestamp;
    if (alert.timestamp !== latestTimestamp && !options.allowDelayedSignal) {
      result.tradeSkipped = `Stale Decentrader alert ${alert.timestamp}; latest frame is ${latestTimestamp || '-'}.`;
      this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', result.tradeSkipped, {
        latestTimestamp: latestTimestamp || null
      });
      return;
    }

    const direction = mapDirectionFromAlert(alert);
    if (!direction) {
      result.tradeSkipped = 'No one-sided edge direction for Decentrader trade.';
      this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', result.tradeSkipped);
      return;
    }

    const executionStartedAt = nowNlIso();
    const intrusionTimeMs = coinGlassFrameTimeMs(alert.timestamp);
    const firstObservedTimeMs = Date.parse(String(options.signalFirstObservedAt || ''));
    const executionTimeMs = Date.parse(executionStartedAt);
    const delayMinutes = intrusionTimeMs === undefined
      ? undefined
      : Math.max(0, (executionTimeMs - intrusionTimeMs) / 60000);
    const sourceDelayMinutes = intrusionTimeMs === undefined || !Number.isFinite(firstObservedTimeMs)
      ? undefined
      : Math.max(0, (firstObservedTimeMs - intrusionTimeMs) / 60000);
    const confirmationDelayMinutes = !Number.isFinite(firstObservedTimeMs)
      ? undefined
      : Math.max(0, (executionTimeMs - firstObservedTimeMs) / 60000);
    const delayTelemetry = {
      delayedSignal: Boolean(options.allowDelayedSignal),
      intrusionTimestamp: alert.timestamp,
      firstObservedAt: options.signalFirstObservedAt || null,
      executionStartedAt,
      delayMinutes,
      delayBars: delayMinutes === undefined ? undefined : Math.floor(delayMinutes / 60),
      sourceDelayMinutes,
      confirmationDelayMinutes,
      maxExecutionDelayHours: decentraderIntrusionMaxExecutionDelayHours()
    };
    result.theDelay = delayTelemetry;

    if (
      options.allowDelayedSignal &&
      delayMinutes !== undefined &&
      delayMinutes > decentraderIntrusionMaxExecutionDelayHours() * 60
    ) {
      result.tradeSkipped = `The Delay is ${Math.round(delayMinutes)} minutes, above the configured maximum.`;
      this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', result.tradeSkipped, {
        theDelay: delayTelemetry
      });
      return;
    }

    const market = decentraderTradeMarket();
    result.tradeAttempted = true;
    console.log('Decentrader auto-trade evaluation started:', {
      dryRun: Boolean(options.dryRun),
      signature,
      timestamp: alert.timestamp,
      timestampNl: alert.timestampNl,
      direction,
      market,
      price: alert.price,
      theDelay: delayTelemetry
    });

    try {
      const account = await this.tradeExecutor.getAccountSnapshot([market]);
      const openMarketPosition = existingMarketPosition(account, market);
      const openMarketDirection = positionDirection(openMarketPosition);

      if (openMarketPosition && (options.liveTestHoldSeconds !== undefined || openMarketDirection === direction)) {
        result.tradeSkipped = `Existing ${market} position detected; new edge trade skipped.`;
        result.tradeAttempted = false;
        this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', result.tradeSkipped, {
          market,
          existingPosition: openMarketPosition,
          existingDirection: openMarketDirection || null,
          requestedDirection: direction,
          openPositionsCount: account.openPositionsCount
        });
        return;
      }

      if (openMarketPosition && openMarketDirection && openMarketDirection !== direction) {
        result.reversal = {
          from: openMarketDirection,
          to: direction,
          existingPosition: openMarketPosition
        };
        console.warn('Decentrader opposite edge detected; switching through dYdX target flow.', {
          market,
          signature,
          from: openMarketDirection,
          to: direction,
          existingPosition: openMarketPosition
        });
      }

      if (!openMarketPosition && !account.openPositions && account.openPositionsCount > 0) {
        result.tradeSkipped = `Existing position detected but ${market} direction could not be verified; new edge trade skipped.`;
        result.tradeAttempted = false;
        this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', result.tradeSkipped, {
          market,
          existingPosition: null,
          openPositionsCount: account.openPositionsCount
        });
        return;
      }

      const planDirection = options.allowDelayedSignal ? direction : options.simulatedDirection;
      const plan = await this.getTradePlan(account, market, planDirection);

      const expectedPlanTimestamp = options.allowDelayedSignal ? latestTimestamp : alert.timestamp;
      if (plan.timestamp !== expectedPlanTimestamp) {
        result.tradeSkipped = `Trade plan timestamp ${plan.timestamp} does not match alert ${alert.timestamp}.`;
        result.tradeAttempted = false;
        this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', result.tradeSkipped, {
          planTimestamp: plan.timestamp
        });
        return;
      }

      if (options.allowDelayedSignal) {
        const currentPrice = numberOrZero(plan?.marketInfo?.oraclePrice) || numberOrZero(plan?.price);
        const intrusionPrice = numberOrZero(alert.price);
        const priceDriftPct = intrusionPrice > 0
          ? Math.abs(currentPrice - intrusionPrice) / intrusionPrice
          : undefined;
        const maxPriceDriftPct = decentraderIntrusionMaxPriceDriftPct();
        const currentCoinGlassGapLevels = delayCoinGlassLevelsInsideGap(
          coinglassWhaleSnapshot().levels,
          plan?.gap
        );
        const coinGlassReview = buildDelayCoinGlassReview(
          direction,
          plan?.gap,
          currentPrice,
          options.initialCoinGlassGapLevels || [],
          currentCoinGlassGapLevels
        );
        Object.assign(delayTelemetry, {
          currentPlanTimestamp: plan.timestamp,
          intrusionPrice,
          currentPrice,
          priceDriftPct,
          maxPriceDriftPct,
          candleReview: options.intrusionCandleReview || null,
          coinGlassReview
        });
        result.coinGlassDelayReview = coinGlassReview;
        console.log('Decentrader The Delay CoinGlass gap review:', {
          signature,
          direction,
          ...coinGlassReview
        });

        if (priceDriftPct !== undefined && priceDriftPct > maxPriceDriftPct) {
          result.tradeSkipped = `Price drift during The Delay is ${(priceDriftPct * 100).toFixed(2)}%, above the configured maximum.`;
          result.tradeAttempted = false;
          this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', result.tradeSkipped, {
            market,
            planTimestamp: plan.timestamp,
            theDelay: delayTelemetry
          });
          return;
        }
      }

      if (plan.signal?.direction !== direction || !plan.activePlan) {
        result.tradeSkipped = `Trade plan direction ${plan.signal?.direction || 'none'} did not match alert ${direction}.`;
        result.tradeAttempted = false;
        this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', result.tradeSkipped, {
          planDirection: plan.signal?.direction || 'none'
        });
        return;
      }

      if (
        plan.activePlan.status === 'invalid-stop' ||
        plan.activePlan.status === 'invalid-size' ||
        plan.activePlan.stop?.valid === false
      ) {
        if (options.liveTestHoldSeconds !== undefined) {
          result.normalPlanWouldSkip = {
            status: plan.activePlan.status,
            reason:
              plan.activePlan.statusReason ||
              plan.activePlan.stop?.reason ||
              'The normal production plan is invalid.',
            stop: plan.activePlan.stop,
            sizing: plan.activePlan.sizing
          };
          console.warn('Decentrader live test overriding normal production safety skip:', {
            signature,
            direction,
            market,
            normalPlanWouldSkip: result.normalPlanWouldSkip
          });
        } else {
          result.tradeSkipped =
            plan.activePlan.statusReason ||
            plan.activePlan.stop?.reason ||
            'Trade skipped because the active trade plan is invalid.';
          result.tradeAttempted = false;
          result.tradePlan = {
            timestamp: plan.timestamp,
            timestampNl: plan.timestampNl,
            market: plan.market,
            direction: plan.activePlan.direction,
            status: plan.activePlan.status,
            statusReason: plan.activePlan.statusReason,
            stop: plan.activePlan.stop,
            size: plan.activePlan.sizing?.size,
            rawSize: plan.activePlan.sizing?.rawSize,
            minimumOrderSize: plan.activePlan.sizing?.minimumOrderSize,
            minimumOrderRiskUsd: plan.activePlan.sizing?.minimumOrderRiskUsd,
            minimumOrderRiskPctOfEquity: plan.activePlan.sizing?.minimumOrderRiskPctOfEquity,
            notional: plan.activePlan.sizing?.notional
          };
          this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', result.tradeSkipped, {
            market: plan.market,
            status: plan.activePlan.status,
            stop: plan.activePlan.stop,
            size: plan.activePlan.sizing?.size,
            rawSize: plan.activePlan.sizing?.rawSize,
            minimumOrderSize: plan.activePlan.sizing?.minimumOrderSize,
            minimumOrderRiskUsd: plan.activePlan.sizing?.minimumOrderRiskUsd,
            minimumOrderRiskPctOfEquity: plan.activePlan.sizing?.minimumOrderRiskPctOfEquity,
            notional: plan.activePlan.sizing?.notional
          });
          return;
        }
      }

      const orderAlert = options.liveTestHoldSeconds !== undefined
        ? buildDecentraderLiveTestOrderAlert(plan, signature, direction)
        : buildDecentraderOrderAlert(plan, signature);
      result.tradePlan = {
        timestamp: plan.timestamp,
        timestampNl: plan.timestampNl,
        market: plan.market,
        direction: plan.activePlan.direction,
        status: plan.activePlan.status,
        stop: plan.activePlan.stop,
        size: plan.activePlan.sizing?.size,
        notional: plan.activePlan.sizing?.notional,
        confidenceScore: plan.activePlan.sizing?.confidenceScore,
        takeProfits: plan.activePlan.takeProfits
      };
      result.tradeAlert = {
        strategy: orderAlert.strategy,
        market: orderAlert.market,
        desired_position: orderAlert.desired_position,
        size: orderAlert.size,
        sizeUsd: orderAlert.sizeUsd,
        price: orderAlert.price,
        entry_price: (orderAlert as any).entry_price,
        static_sl: (orderAlert as any).static_sl,
        signal: (orderAlert as any).signal,
        profile: (orderAlert as any).profile,
        take_profits: (orderAlert as any).take_profits
      };

      if (options.dryRun) {
        result.orderPlacementAttempted = false;
        result.tradePlaced = false;
        result.tradeSkipped = null;
        this.recordTradeDecision(
          state,
          result,
          alert,
          signature,
          'READY',
          'End-to-end dry run reached the dYdX placement boundary. No order was placed.',
          {
            dryRun: true,
            market: orderAlert.market,
            desiredPosition: orderAlert.desired_position,
            size: orderAlert.size,
            notional: orderAlert.sizeUsd,
            staticSl: (orderAlert as any).static_sl,
            takeProfits: (orderAlert as any).take_profits,
            reversal: result.reversal || null
          }
        );
        return;
      }

      if (options.liveTestHoldSeconds !== undefined) {
        const holdSeconds = clamp(Math.floor(options.liveTestHoldSeconds), 5, 60);
        const flatAlert = buildDecentraderLiveTestFlatAlert(orderAlert);
        let entryCompleted = false;
        let flattenCompleted = false;

        result.liveTest = {
          enabled: true,
          holdSeconds,
          entryCompleted,
          flattenCompleted
        };
        result.orderPlacementAttempted = true;

        try {
          console.warn('Decentrader LIVE TEST placing temporary order:', {
            signature,
            market: orderAlert.market,
            desiredPosition: orderAlert.desired_position,
            size: orderAlert.size,
            staticSl: (orderAlert as any).static_sl,
            takeProfits: (orderAlert as any).take_profits,
            holdSeconds
          });
          const placement = await this.tradeExecutor.placeOrder(orderAlert);
          if (dydxTargetFailedAndFlattened(placement)) {
            throw new Error(placement.reason);
          }
          const entrySnapshot = await this.tradeExecutor.getAccountSnapshot([orderAlert.market]);
          const observedEntryPosition = existingMarketPosition(entrySnapshot, orderAlert.market);
          const expectedLong = direction === 'long';

          if (
            !observedEntryPosition ||
            (expectedLong && observedEntryPosition.size <= 0) ||
            (!expectedLong && observedEntryPosition.size >= 0)
          ) {
            throw new Error(
              `Live test entry flow completed but no matching ${direction.toUpperCase()} ${orderAlert.market} position was found.`
            );
          }

          entryCompleted = true;
          result.liveTest.entryCompleted = true;
          result.liveTest.entryPosition = observedEntryPosition;
          console.warn('Decentrader LIVE TEST entry flow completed; waiting before automatic flat:', {
            signature,
            market: orderAlert.market,
            entryPosition: observedEntryPosition,
            holdSeconds
          });
          await new Promise((resolve) => setTimeout(resolve, holdSeconds * 1000));
        } finally {
          console.warn('Decentrader LIVE TEST automatic flat starting:', {
            signature,
            market: orderAlert.market,
            entryCompleted
          });
          let remainingPosition: DydxOpenPosition | undefined;

          for (let flattenAttempt = 1; flattenAttempt <= 2; flattenAttempt += 1) {
            try {
              await this.tradeExecutor.placeOrder(flatAlert);
              const flatSnapshot = await this.tradeExecutor.getAccountSnapshot([orderAlert.market]);
              remainingPosition = existingMarketPosition(flatSnapshot, orderAlert.market);

              if (!remainingPosition) {
                flattenCompleted = true;
                result.liveTest.flattenCompleted = true;
                break;
              }
            } catch (flattenError) {
              if (flattenAttempt === 2) throw flattenError;
              console.error('Decentrader LIVE TEST automatic flat attempt failed; retrying:', {
                signature,
                market: orderAlert.market,
                flattenAttempt,
                error: flattenError instanceof Error ? flattenError.message : String(flattenError)
              });
              continue;
            }

            console.error('Decentrader LIVE TEST position remains after flat attempt; retrying:', {
              signature,
              market: orderAlert.market,
              flattenAttempt,
              remainingPosition
            });
          }

          if (!flattenCompleted) {
            result.liveTest.remainingPosition = remainingPosition || null;
            throw new Error(
              `Live test automatic flat completed but ${orderAlert.market} position ${remainingPosition?.size ?? 'unknown'} is still open.`
            );
          }

          console.warn('Decentrader LIVE TEST automatic flat completed:', {
            signature,
            market: orderAlert.market
          });
        }

        result.tradePlaced = entryCompleted;
        result.tradeSkipped = null;
        this.recordTradeDecision(
          state,
          result,
          alert,
          signature,
          'PLACED',
          'Live end-to-end test order flow completed and position was automatically flattened.',
          {
            liveTest: true,
            market: orderAlert.market,
            desiredPosition: orderAlert.desired_position,
            size: orderAlert.size,
            holdSeconds,
            entryCompleted,
            flattenCompleted
          }
        );
        return;
      }

      const placement = await this.tradeExecutor.placeOrder(orderAlert);
      if (dydxTargetFailedAndFlattened(placement)) {
        result.tradeSkipped = placement.reason;
        result.tradePlacement = placement;
        this.recordTradeDecision(state, result, alert, signature, 'SKIPPED', placement.reason, {
          market: orderAlert.market,
          desiredPosition: orderAlert.desired_position,
          size: orderAlert.size,
          placement
        });
        return;
      }
      const entrySnapshot = await this.tradeExecutor.getAccountSnapshot([orderAlert.market]);
      const observedEntryPosition = existingMarketPosition(entrySnapshot, orderAlert.market);
      const expectedLong = direction === 'long';

      if (
        !observedEntryPosition ||
        (expectedLong && observedEntryPosition.size <= 0) ||
        (!expectedLong && observedEntryPosition.size >= 0)
      ) {
        throw new Error(
          `dYdX order flow completed but no matching ${direction.toUpperCase()} ${orderAlert.market} position was found.`
        );
      }

      state.lastTradeExecutedSignature = signature;
      state.lastTradeExecutedAt = nowNlIso();
      state.lastTradeExecutionError = undefined;
      const initialStopFractal = (orderAlert as any).decentrader?.stop?.fractal;
      state.managedPosition = {
        market: orderAlert.market,
        direction,
        openedAt: state.lastTradeExecutedAt,
        entrySignature: signature,
        initialSize: Math.abs(observedEntryPosition.size),
        entryPrice: observedEntryPosition.entryPrice,
        currentStop: numberOrZero((orderAlert as any).static_sl),
        currentStopUpdatedAt: state.lastTradeExecutedAt,
        currentStopFractalIndex: typeof initialStopFractal?.index === 'number'
          ? initialStopFractal.index
          : undefined,
        currentStopFractalTimestamp: initialStopFractal?.timestamp,
        currentStopFractalPrice: typeof initialStopFractal?.price === 'number'
          ? initialStopFractal.price
          : undefined,
        currentStopFractalSource: initialStopFractal?.source,
        currentStopFractalCandleSource: 'dydx-1h',
        takeProfits: Array.isArray((orderAlert as any).take_profits)
          ? (orderAlert as any).take_profits.map(takeProfitLevelCopy)
          : []
      };
      stabilizeManagedTakeProfits(
        state.managedPosition,
        (orderAlert as any).take_profits || [],
        Math.abs(observedEntryPosition.size),
        state.lastTradeExecutedAt,
        [],
        0,
        { currentPrice: observedEntryPosition.entryPrice }
      );
      result.tradePlaced = true;
      result.tradeSkipped = null;
      this.recordTradeDecision(state, result, alert, signature, 'PLACED', 'dYdX order flow completed.', {
        market: orderAlert.market,
        desiredPosition: orderAlert.desired_position,
        size: orderAlert.size,
        notional: orderAlert.sizeUsd,
        observedPosition: observedEntryPosition,
        staticSl: (orderAlert as any).static_sl,
        takeProfits: (orderAlert as any).take_profits,
        reversal: result.reversal || null
      });
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      state.lastTradeExecutionError = message;
      result.tradeError = message;
      console.error('Decentrader auto trade failed:', error);
      this.recordTradeDecision(state, result, alert, signature, 'ERROR', message, {
        market
      });
    }
  }

  private archiveObservedGap(rows: DecentraderRow[]): void {
    try {
      if (!rows.length || this.config().symbol.toLowerCase() !== 'btcusdt') return;
      const latest = rows[rows.length - 1];
      const gap = cleanGapForBars(latest, activeBarsForFrame(rows, rows.length - 1));
      const record = {
        effectiveAt: new Date(Date.parse(String(latest.timestamp).replace(' ', 'T') + 'Z')).toISOString(),
        observedAt: new Date().toISOString(), referencePrice: parseNumber(latest.ohlc4), sourceHours: rows.length,
        gap: gap ? { left: gap.left, right: gap.right,
          leftEdge: { relativeCount: gap.leftEdge.count }, rightEdge: { relativeCount: gap.rightEdge.count } } : null
      };
      void this.gapObservationArchive.append(path.dirname(this.config().stateFile), {
        market: 'BTC-USD', symbol: 'BTCUSDT', modelVersion: 'decentrader-btc-observed-v1', accuracy: 'provider-observed-snapshot'
      }, [record]).catch((error) => console.error('Decentrader observed gap archive failed; execution unchanged:', error.message));
    } catch (error) {
      console.error('Decentrader observed gap capture failed; execution unchanged:', error instanceof Error ? error.message : String(error));
    }
  }

  getGapProjectionHistory(): GapProjectionHistory {
    // The source does not provide past active-state snapshots. Never compute or
    // serve a year of current survivors as a historical gap projection.
    return { symbol: 'BTCUSDT', venue: 'Decentrader map', historicalOnly: true,
      historicalAccuracy: 'current-active-reconstruction', records: [] };
  }

  observationArchive() { return decentraderObservationArchive(this.config().stateFile); }

  async getTimelapsePayload(): Promise<any> {
    const config = this.config();
    void refreshCoinGlassWhaleLevels('timelapse', () => this.latestRows);
    if (this.latestTimelapsePayload) {
      recordCoinGlassWhaleObservation(this.latestRows);
      this.latestTimelapsePayload.coinGlassWhaleLevels = coinglassWhaleSnapshot();
      this.latestTimelapsePayload.delayHistory = decentraderDelaySnapshot();
      this.latestTimelapsePayload.intrusionDomStudy = intrusionDomStudySnapshot();
      this.latestTimelapsePayload.rsiStudy = await rsiStudyForRows(this.latestRows);
      return this.latestTimelapsePayload;
    }

    const rows = await fetchSnapshot(config.symbol);
    this.latestRows = rows;
    this.archiveObservedGap(rows);
    recordCoinGlassWhaleObservation(rows);
    this.latestTimelapsePayload = buildTimelapsePayload(rows, config.symbol);
    this.latestTimelapsePayload.delayHistory = decentraderDelaySnapshot();
    this.latestTimelapsePayload.intrusionDomStudy = intrusionDomStudySnapshot();
    this.latestTimelapsePayload.rsiStudy = await rsiStudyForRows(rows);
    return this.latestTimelapsePayload;
  }

  async getTpBacktest(options: TpBacktestOptions = {}): Promise<any> {
    const config = this.config();
    const cachedRows = this.latestRows;
    const rows = cachedRows && cachedRows.length ? cachedRows : await fetchSnapshot(config.symbol);
    this.latestRows = rows;

    return backtestTpZones(rows, options);
  }

  private async waitForFractalEntryPosition(
    market: string,
    direction: TradePlanDirection
  ): Promise<DydxOpenPosition | undefined> {
    if (!this.tradeExecutor) return undefined;
    const configuredTimeout = Number(process.env.DYDX_V4_ENTRY_CONFIRMATION_TIMEOUT_SECONDS || 90);
    const timeoutSeconds = clamp(Number.isFinite(configuredTimeout) ? Math.floor(configuredTimeout) : 90, 5, 300);
    const deadline = Date.now() + timeoutSeconds * 1_000;

    do {
      const snapshot = await this.tradeExecutor.getAccountSnapshot([market]);
      const position = existingMarketPosition(snapshot, market);
      if (position && positionDirection(position) === direction) return position;
      await new Promise((resolve) => setTimeout(resolve, 2_000));
    } while (Date.now() < deadline);

    return undefined;
  }

  async executeFractalEntry(request: FractalEntryRequest): Promise<any> {
    const market = decentraderTradeMarket();
    const result: any = {
      model: 'SHADOW_FRACTAL',
      market,
      direction: request.direction,
      signature: request.signature,
      tradePlaced: false
    };

    if (request.market.replace(/_/g, '-').toUpperCase() !== market) {
      return { ...result, tradeSkipped: `Fractal entry market ${request.market} does not match ${market}.` };
    }
    if (market === 'BTC-USD') return { ...result,
      tradeSkipped: 'BTC_ENTRY_MODE owns BTC entries; the legacy Shadow entry route is disabled.' };

    try {
      return await this.coordinator.withState((state) => this.coordinator.exclusive(async () => {
        if (!fractalEntryModelEnabled()) {
          result.tradeSkipped = 'SHADOW_FRACTAL_ENTRY_MODEL_ENABLED is false.';
          return result;
        }
        if (btcManualTradeOverrideIsArmed()) {
          result.tradeSkipped = 'An armed BTC manual entry/TP override has priority over Shadow entries.';
          return result;
        }
        if (!decentraderAutoTradeEnabled()) {
          result.tradeSkipped = 'DECENTRADER_AUTO_TRADE_ENABLED is not true.';
          return result;
        }
        if (!this.tradeExecutor) {
          result.tradeSkipped = 'No dYdX trade executor is configured.';
          return result;
        }
        if (
          state.lastTradeExecutedSignature === request.signature ||
          state.lastTradeAttemptedSignature === request.signature
        ) {
          result.tradeSkipped = 'Duplicate BTC fractal entry signature.';
          result.duplicate = true;
          return result;
        }

        const account = await this.tradeExecutor.getAccountSnapshot([market]);
        const openPosition = existingMarketPosition(account, market);
        if (openPosition) {
          result.tradeSkipped = `Existing ${market} position detected; fractal entry skipped.`;
          return result;
        }

        const plan = await this.getTradePlan(account, market, request.direction, 'shadow-fractal');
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
        (orderAlert as any).strategy = 'decentrader_shadow_fractal_entry';
        (orderAlert as any).fractal_entry = { ...request };
        state.lastTradeAttemptedSignature = request.signature;
        state.lastTradeAttemptedAt = nowNlIso();
        result.tradePlan = plan;

        let placedPosition: DydxOpenPosition | undefined;
        try {
          const placement = await this.tradeExecutor.placeOrder(orderAlert);
          if (dydxTargetFailedAndFlattened(placement)) {
            result.tradeSkipped = placement.reason;
            result.tradePlacement = placement;
            return result;
          }
          placedPosition = await this.waitForFractalEntryPosition(market, request.direction);
        } catch (error) {
          placedPosition = await this.waitForFractalEntryPosition(market, request.direction);
          if (!placedPosition) throw error;
          result.tradeRecovered = true;
          result.tradeWarning = error instanceof Error ? error.message : String(error);
        }
        if (!placedPosition) {
          throw new Error(`dYdX did not report the requested ${market} ${request.direction} position.`);
        }

        const registeredAt = nowNlIso();
        const initialStopFractal = (orderAlert as any).decentrader?.stop?.fractal;
        state.lastTradeExecutedSignature = request.signature;
        state.lastTradeExecutedAt = registeredAt;
        state.lastTradeExecutionError = undefined;
        state.managedPosition = {
          market,
          direction: request.direction,
          openedAt: registeredAt,
          entrySignature: request.signature,
          initialSize: Math.abs(placedPosition.size),
          entryPrice: placedPosition.entryPrice,
          currentStop: numberOrZero((orderAlert as any).static_sl),
          currentStopUpdatedAt: registeredAt,
          currentStopFractalIndex: typeof initialStopFractal?.index === 'number' ? initialStopFractal.index : undefined,
          currentStopFractalTimestamp: initialStopFractal?.timestamp,
          currentStopFractalPrice: typeof initialStopFractal?.price === 'number' ? initialStopFractal.price : undefined,
          currentStopFractalSource: initialStopFractal?.source,
          currentStopFractalCandleSource: 'dydx-1h',
          takeProfits: Array.isArray((orderAlert as any).take_profits)
            ? (orderAlert as any).take_profits.map(takeProfitLevelCopy)
            : []
        };
        stabilizeManagedTakeProfits(
          state.managedPosition,
          (orderAlert as any).take_profits || [],
          Math.abs(placedPosition.size),
          registeredAt,
          [],
          0,
          { currentPrice: placedPosition.entryPrice }
        );
        state.lastTradeDecision = {
          at: registeredAt,
          outcome: result.tradeRecovered ? 'RECOVERED_AFTER_PARTIAL_EXECUTION' : 'PLACED',
          model: 'SHADOW_FRACTAL',
          market,
          direction: request.direction,
          signature: request.signature,
          size: Math.abs(placedPosition.size),
          stop: numberOrZero((orderAlert as any).static_sl),
          takeProfits: state.managedPosition.takeProfits,
          signal: request
        };
        result.tradePlaced = true;
        result.tradeDecision = state.lastTradeDecision;
        console.log('BTC Shadow fractal entry placed:', state.lastTradeDecision);
        return result;
      }));
    } catch (error) {
      result.tradeError = error instanceof Error ? error.message : String(error);
      console.error('BTC Shadow fractal entry failed:', error);
      return result;
    }
  }

  async executeManualBtcEntry(request: BtcManualEntryRequest): Promise<any> {
    const market = decentraderTradeMarket();
    const result: any = {
      model: 'MANUAL_OVERRIDE',
      market,
      direction: request.direction,
      signature: request.signature,
      tradePlaced: false
    };

    if (request.market !== 'BTC-USD' || market !== 'BTC-USD') {
      return { ...result, tradeSkipped: `BTC manual override cannot execute on ${market}.` };
    }

    try {
      return await this.coordinator.withState((state) => this.coordinator.exclusive(async () => {
        if (btcEntryMode() !== 'manual') return { ...result, tradeDeferred: true,
          tradeSkipped: `BTC_ENTRY_MODE=${btcEntryMode()}; manual plans remain armed.` };
        if (!btcManualTradeOverrideEnabled()) {
          result.tradeSkipped = 'MANUAL_ENTRY_TP_OVERRIDE_ENABLED is false.';
          return result;
        }
        if (!decentraderAutoTradeEnabled()) {
          result.tradeSkipped = 'DECENTRADER_AUTO_TRADE_ENABLED is not true.';
          return result;
        }
        if (!this.tradeExecutor) {
          result.tradeSkipped = 'No dYdX trade executor is configured.';
          return result;
        }
        const blocked = btcCompanionEntryBlockReason('manual');
        if (blocked) return { ...result, tradeDeferred: true, tradeSkipped: blocked };
        if (state.lastTradeExecutedSignature === request.signature) {
          result.tradeSkipped = 'Duplicate BTC manual override signature.';
          result.duplicate = true;
          return result;
        }

        const account = await this.tradeExecutor.getAccountSnapshot([market]);
        const openPosition = existingMarketPosition(account, market);
        if (openPosition) {
          result.tradeSkipped = `Existing ${market} position detected; manual plan remains armed.`;
          result.tradeDeferred = true;
          return result;
        }
        if (state.lastTradeAttemptedSignature === request.signature && !request.recovery) {
          result.tradeSkipped = 'Duplicate BTC manual override signature.';
          result.duplicate = true;
          return result;
        }
        if (state.lastTradeAttemptedSignature === request.signature && request.recovery) {
          console.warn('Retrying interrupted BTC manual entry after confirming the dYdX account is flat.', {
            market,
            direction: request.direction,
            signature: request.signature
          });
        }

        let plan = await this.getTradePlan(account, market, request.direction, 'manual-override');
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
            'Manual BTC entry skipped because the shared Williams SL/risk plan is invalid.';
          result.tradePlan = plan;
          return result;
        }

        plan = withManualDydxBodyQuarterPlan(plan, request, 'BTC');
        const orderAlert = buildDecentraderOrderAlert(plan, request.signature);
        const manualTpLocked = request.takeProfits.length > 0;
        if (manualTpLocked) {
          (orderAlert as any).take_profits = buildManualTakeProfitOrderLevels(
            request.direction,
            request.takeProfits,
            numberOrZero(plan.activePlan.sizing?.size),
            numberOrZero(plan.activePlan.sizing?.minimumOrderSize) || numberOrZero(plan.marketInfo?.stepSize),
            numberOrZero(plan.marketInfo?.oraclePrice) || numberOrZero(plan.price)
          );
        }
        (orderAlert as any).strategy = 'open_liquidity_v2_btc_manual_entry_tp_override';
        (orderAlert as any).manual_entry_override = { ...request, manualTpLocked };
        (orderAlert as any).decentrader = {
          ...(orderAlert as any).decentrader,
          sizingStop: plan.activePlan.sizingStop,
          initialStopPolicy: plan.activePlan.initialStopPolicy,
          note: manualTpLocked
            ? 'Manual BTC entry with locked TPs; dYdX fractal sizing, same-hour dYdX quarter-body initial SL and Williams trailing.'
            : 'Manual BTC entry with map TPs; dYdX fractal sizing, same-hour dYdX quarter-body initial SL and Williams trailing.'
        };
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
        try {
          const placement = await this.tradeExecutor.placeOrder(orderAlert);
          if (dydxTargetFailedAndFlattened(placement)) {
            result.tradeSkipped = placement.reason;
            result.tradePlacement = placement;
            return result;
          }
          placedPosition = await this.waitForFractalEntryPosition(market, request.direction);
        } catch (error) {
          placedPosition = await this.waitForFractalEntryPosition(market, request.direction);
          if (!placedPosition) throw error;
          result.tradeRecovered = true;
          result.tradeWarning = error instanceof Error ? error.message : String(error);
        }
        if (!placedPosition) {
          throw new Error(`dYdX did not report the requested manual ${market} ${request.direction} position.`);
        }

        const registeredAt = nowNlIso();
        const initialStopFractal = (orderAlert as any).decentrader?.stop?.fractal;
        state.lastTradeExecutedSignature = request.signature;
        state.lastTradeExecutedAt = registeredAt;
        state.lastTradeExecutionError = undefined;
        state.managedPosition = {
          market,
          direction: request.direction,
          openedAt: registeredAt,
          entrySignature: request.signature,
          initialSize: Math.abs(placedPosition.size),
          entryPrice: placedPosition.entryPrice,
          currentStop: numberOrZero((orderAlert as any).static_sl),
          currentStopUpdatedAt: registeredAt,
          currentStopFractalIndex: typeof initialStopFractal?.index === 'number' ? initialStopFractal.index : undefined,
          currentStopFractalTimestamp: initialStopFractal?.timestamp,
          currentStopFractalPrice: typeof initialStopFractal?.price === 'number' ? initialStopFractal.price : undefined,
          currentStopFractalSource: initialStopFractal?.source,
          currentStopFractalCandleSource: 'dydx-1h',
          planSource: plan.planningSource,
          takeProfitMode: manualTpLocked ? 'manual-locked' : 'dynamic',
          takeProfits: Array.isArray((orderAlert as any).take_profits)
            ? (orderAlert as any).take_profits.map(takeProfitLevelCopy)
            : []
        };
        if (!manualTpLocked) {
          stabilizeManagedTakeProfits(
            state.managedPosition,
            (orderAlert as any).take_profits || [],
            Math.abs(placedPosition.size),
            registeredAt,
            [],
            0,
            { currentPrice: placedPosition.entryPrice }
          );
        }
        state.lastTradeDecision = {
          at: registeredAt,
          outcome: result.tradeRecovered ? 'RECOVERED_AFTER_PARTIAL_EXECUTION' : 'PLACED',
          model: 'MANUAL_OVERRIDE',
          market,
          direction: request.direction,
          signature: request.signature,
          initialStopPolicy: plan.activePlan.initialStopPolicy,
          planningSource: plan.planningSource,
          size: Math.abs(placedPosition.size),
          entryPrice: placedPosition.entryPrice,
          stop: numberOrZero((orderAlert as any).static_sl),
          takeProfitMode: state.managedPosition.takeProfitMode,
          takeProfits: state.managedPosition.takeProfits,
          signal: request
        };
        result.tradePlaced = true;
        result.tradeDecision = state.lastTradeDecision;
        console.log('BTC manual entry/TP override placed:', state.lastTradeDecision);
        return result;
      }));
    } catch (error) {
      if (error instanceof ManualStopCandlePendingError) return { ...result, tradeDeferred: true,
        tradePendingData: true, tradeSkipped: error.message };
      result.tradeError = error instanceof Error ? error.message : String(error);
      console.error('BTC manual entry/TP override failed:', error);
      return result;
    }
  }

  async sendManualBtcTriggerEmail(
    request: BtcManualEntryRequest,
    result: any
  ): Promise<{ sent: boolean; error?: string }> {
    if (result?.tradePlaced !== true) return { sent: false };
    const smtp = smtpSettingsFromEnv();
    if (!smtp) return { sent: false, error: 'SMTP is not configured.' };

    const direction = request.direction.toUpperCase();
    const timestampNl = btcManualTriggerTimestampNl(request.signalCandleStartedAt);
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
      ? takeProfits.map((level: any, index: number) => (
          `TP${index + 1}: ${money(numberOrZero(level.price))} | size ${numberOrZero(level.size)}`
        ))
      : [decision.planningSource === 'binance-spot-public-v2' ? 'TPs: dynamic Public V2 Binance Spot map ladder' : 'TPs: dynamic Decentrader map ladder'];
    const body = [
      `BTC MANUAL ${direction} TRIGGERED`,
      `Signal candle: ${timestampNl}`,
      `Binance 1H close: ${money(request.signalClose)}`,
      `Configured close trigger: ${request.direction === 'long' ? 'above' : 'below'} ${money(request.closeTrigger)}`,
      `Order result: ${outcome}`,
      decision.entryPrice ? `dYdX entry: ${money(numberOrZero(decision.entryPrice))}` : '',
      decision.size ? `Position size: ${numberOrZero(decision.size)}` : '',
      decision.stop ? `${decision.initialStopPolicy?.mode === 'signal-body-quarter'
        ? 'Initial SL (dYdX body 25% from open)' : 'Williams SL'}: ${money(numberOrZero(decision.stop))}` : '',
      ...tpLines
    ].filter(Boolean).join('\n');
    const subject = btcManualTriggerEmailSubject(request);
    const email = await sendEmailBestEffort(smtp, subject, body, {
      kind: 'entry', market: request.market, signature: request.signature, outcome: 'PLACED'
    });
    console.log('BTC manual entry trigger email result:', {
      subject,
      sent: email.sent,
      error: email.error,
      signature: request.signature
    });
    return email;
  }

  async getTradePlan(
    account: DydxSizingAccountSnapshot,
    market = 'BTC-USD',
    simulatedDirection?: TradePlanDirection,
    directionSource: 'gap-simulation' | 'shadow-fractal' | 'manual-override' = 'gap-simulation'
  ): Promise<any> {
    if (directionSource === 'manual-override' && market.replace(/_/g, '-').toUpperCase() === 'BTC-USD') {
      if (!this.manualBtcPlanProvider || !simulatedDirection) {
        throw new Error('BTC manual planning requires the Public V2 Binance Spot provider; no Decentrader fallback is allowed.');
      }
      return this.manualBtcPlanProvider(account, simulatedDirection);
    }
    const config = this.config();
    const rows = this.latestRows || (await fetchSnapshot(config.symbol));
    this.latestRows = rows;
    if (!this.latestTimelapsePayload) {
      void refreshCoinGlassWhaleLevels('trade-plan');
      this.latestTimelapsePayload = buildTimelapsePayload(rows, config.symbol);
    }

    const frameIndex = rows.length - 1;
    const frame = rows[frameIndex];

    if (!frame) {
      throw new Error('No Decentrader rows available for trade planning.');
    }

    const price = parseNumber(frame?.ohlc4);
    const bars = activeBarsForFrame(rows, frameIndex);
    const gap = cleanGapForBars(frame, bars);
    const detectedAlert = detectGapIntrusion(rows, frameIndex);
    const alert = directionSource === 'shadow-fractal' || directionSource === 'manual-override'
      ? undefined
      : simulatedDirection
        ? gap
          ? buildSimulatedGapAlert(rows, frameIndex, simulatedDirection, gap)
          : undefined
        : detectedAlert;
    const zones = tradeZonesForFrame(rows, frameIndex);
    const normalizedMarket = market.replace(/_/g, '-').toUpperCase();
    const marketInfo =
      account.markets[normalizedMarket] ||
      account.markets[market] ||
      Object.values(account.markets)[0];

    if (price === undefined) {
      throw new Error('Latest Decentrader frame has no price.');
    }

    if (!marketInfo) {
      throw new Error(`No dYdX market info available for ${normalizedMarket}.`);
    }

    const mode = String(process.env.DECENTRADER_TRADE_SIZING_MODE || 'growth')
      .trim()
      .toLowerCase();
    const fractalRows = dydxHourlyCandlesToFractalRows(
      await fetchDydxHourlyCandlesForMarket(normalizedMarket)
    );
    const fractalFrameIndex = fractalRows.length - 1;
    if (fractalFrameIndex < decentraderSlFractalWindow() * 2) {
      throw new Error(`Not enough closed dYdX 1H candles available for ${normalizedMarket} fractal stops.`);
    }
    const longPlan = buildDirectionalPlan('long', account, marketInfo, fractalRows, fractalFrameIndex, gap, alert, zones, price, mode);
    const shortPlan = buildDirectionalPlan('short', account, marketInfo, fractalRows, fractalFrameIndex, gap, alert, zones, price, mode);
    const activeDirection = simulatedDirection || mapDirectionFromAlert(alert);
    const activePlan = activeDirection === 'long' ? longPlan : activeDirection === 'short' ? shortPlan : null;

    return {
      ok: true,
      symbol: config.symbol,
      market: normalizedMarket,
      fractalCandleSource: 'dydx-1h',
      stopReferenceCandle: fractalRows[fractalFrameIndex],
      timestamp: String(frame.timestamp || ''),
      timestampNl: nlTime(frame.timestamp),
      price,
      signal: {
        direction: activeDirection || 'none',
        simulated: Boolean(simulatedDirection && directionSource === 'gap-simulation'),
        model: directionSource === 'shadow-fractal'
          ? 'SHADOW_FRACTAL'
          : directionSource === 'manual-override'
            ? 'MANUAL_OVERRIDE'
            : undefined,
        simulatedEdge: simulatedDirection === 'long'
          ? 'left'
          : simulatedDirection === 'short'
            ? 'right'
            : undefined,
        reason: activeDirection
          ? directionSource === 'shadow-fractal' || directionSource === 'manual-override'
            ? directionSource === 'shadow-fractal'
              ? `${activeDirection} bias from confirmed 1H + Daily Williams fractal breakout`
              : `${activeDirection} bias from armed manual BTC 1H close override`
            : simulatedDirection
            ? `${activeDirection} bias from simulated ${simulatedDirection === 'long' ? 'left' : 'right'} edge`
            : `${activeDirection} bias from latest gap intrusion`
          : 'No fresh one-sided gap intrusion on latest frame',
        alert: alert
          ? {
              sideCounts: sideCounts(alert),
              entrants: alert.entrants,
              leftCount: alert.left.length,
              rightCount: alert.right.length
            }
          : null
      },
      account: {
        equity: account.equity,
        freeCollateral: account.freeCollateral,
        openPositionsCount: account.openPositionsCount,
        updatedAt: account.updatedAt
      },
      gap: gap || null,
      marketInfo,
      activePlan,
      plans: {
        long: longPlan,
        short: shortPlan
      },
      note:
        'Planning layer. It estimates trigger, confirmed-fractal SL, map TP and dYdX size from live equity; this endpoint does not place orders.'
    };
  }

  private async evaluateSimulatedEdge(
    edge: 'left' | 'right',
    options: TradeEvaluationOptions
  ): Promise<any> {
    const config = this.config();
    const direction: TradePlanDirection = edge === 'left' ? 'long' : 'short';
    const rows = await fetchSnapshot(config.symbol);
    const frameIndex = rows.length - 1;
    const frame = rows[frameIndex];
    const bars = activeBarsForFrame(rows, frameIndex);
    const gap = cleanGapForBars(frame, bars);
    const alert = buildSimulatedGapAlert(rows, frameIndex, direction, gap);
    const signature = `simulation-e2e|${edge}|${alert.timestamp}|${Date.now()}`;
    const state = { ...readState(config.stateFile) };
    const result: any = {
      ok: true,
      dryRun: Boolean(options.dryRun),
      liveTest: options.liveTestHoldSeconds !== undefined,
      orderPlacementAttempted: false,
      pipeline: 'synthetic map alert -> production auto-trade evaluation -> dYdX placement boundary',
      edge,
      direction,
      market: decentraderTradeMarket(),
      timestamp: alert.timestamp,
      timestampNl: alert.timestampNl,
      alert: {
        signature,
        price: alert.price,
        sideCounts: sideCounts(alert),
        gap: alert.previousGap,
        entrants: alert.entrants
      },
      tradeAttempted: false,
      tradePlaced: false,
      tradeSkipped: null,
      tradeError: null,
      tradeAlert: null,
      tradePlan: null,
      tradeDecision: null
    };

    this.latestRows = rows;
    void refreshCoinGlassWhaleLevels('simulate-edge');
    this.latestTimelapsePayload = buildTimelapsePayload(rows, config.symbol);
    console.log('Decentrader end-to-end edge simulation detected:', {
      dryRun: Boolean(options.dryRun),
      liveTest: options.liveTestHoldSeconds !== undefined,
      signature,
      edge,
      direction,
      market: decentraderTradeMarket(),
      timestamp: alert.timestamp,
      price: alert.price,
      sideCounts: sideCounts(alert)
    });

    await this.maybeExecuteTradeForAlert(alert, signature, state, result, {
      ...options,
      simulatedDirection: direction
    });

    result.outcome = result.tradeDecision?.outcome || 'UNKNOWN';
    result.reason =
      result.tradeDecision?.reason ||
      result.tradeSkipped ||
      result.tradeError ||
      'Dry-run evaluation completed without a recorded decision.';
    return result;
  }

  async simulateEdge(edge: 'left' | 'right'): Promise<any> {
    return this.evaluateSimulatedEdge(edge, { dryRun: true });
  }

  async runLiveEdgeTest(edge: 'left' | 'right', holdSeconds = 20): Promise<any> {
    const normalizedHoldSeconds = Number.isFinite(holdSeconds)
      ? clamp(Math.floor(holdSeconds), 5, 60)
      : 20;

    return this.evaluateSimulatedEdge(edge, {
      liveTestHoldSeconds: normalizedHoldSeconds
    });
  }

  private config() {
    const pollMinutes = Math.max(1, Number(process.env.DECENTRADER_GAP_POLL_MINUTES || 10));
    return {
      enabled: parseBool(process.env.DECENTRADER_GAP_MONITOR_ENABLED, false),
      symbol: String(process.env.DECENTRADER_GAP_SYMBOL || 'btcusdt').trim().toLowerCase() || 'btcusdt',
      pollMinutes,
      stateFile:
        String(process.env.DECENTRADER_GAP_ALERT_STATE_FILE || '').trim() ||
        path.join(process.cwd(), 'data', 'decentrader-gap-alert-state.json')
    };
  }
}

export const decentraderGapMonitor = new DecentraderGapMonitor();
