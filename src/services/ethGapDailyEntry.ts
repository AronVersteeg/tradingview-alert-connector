import { binanceDailyFractalHistory, latestExpectedFractalClose } from './binanceDailyFractalHistory';
import { binanceSpotChartFeed, ethSpotChartFeed, injSpotChartFeed, solSpotChartFeed, wldSpotChartFeed, imxSpotChartFeed, crvSpotChartFeed, arbSpotChartFeed, linkSpotChartFeed, trxSpotChartFeed, avaxSpotChartFeed, dogeSpotChartFeed, pepeSpotChartFeed, zecSpotChartFeed, SpotChartPage } from './binanceSpotChart';
import { PurpleLineMarket, purpleLineEntryEnabled, purpleLineSetupForMarket, spotSetupUsesPurple } from './purpleLineSetup';
import { ethIntrusionFuturesDeltaFeed } from './intrusionFuturesDelta';
import type { AtrEntryReading } from './atrEntry';

// These are the same pure evaluators used by the purple chart overlay.
const { projectDailyFractals } = require('../../public/btc-spot-chart/fractals.js');
const { compactIntrusionHistory, buildIntrusionDailyBreakouts, buildPurpleLineBreakouts } = require('../../public/btc-spot-chart/intrusion-daily-breakouts.js');
const { readDeltaResponse, deltaLabel } = require('../../public/btc-spot-chart/futures-delta.js');

export const ETH_GAP_DAILY_ENTRY_ENV = 'OPEN_LIQUIDITY_V2_ETH_GAP_DAILY_ENTRY_ENABLED';
export const ETH_GAP_DAILY_MAX_AGE_MS = 5 * 60_000;
const HOUR = 3_600_000;

export type PurpleLineSignal = {
  time: number;
  closedAt: number;
  direction: 'long' | 'short';
  close: number;
  dailyLevels: { id: string; type: 'HIGH' | 'LOW'; price: number; confirmedAt: string }[];
};

export type EthGapDailySignal = PurpleLineSignal;
export type GreenLineSignal = Omit<PurpleLineSignal, 'dailyLevels'> & { setup: 'green-line'; edge: number };
export type BtcPurpleTrailSignal = PurpleLineSignal & { setup: 'purple-green-trail'; gap: { lower: number; upper: number; candleTime: number } };
export type AtrLineSignal = Omit<GreenLineSignal, 'setup'> & { setup: 'atr-line'; atr: AtrEntryReading };
export type AtrPurpleLineSignal = Omit<BtcPurpleTrailSignal, 'setup'> & { setup: 'atr-purple-line'; atr: AtrEntryReading };
export type AtrPurplePlusSignal = Omit<BtcPurpleTrailSignal, 'setup'> & { setup: 'atr-purple-plus-line'; atr: AtrEntryReading };
export type PurpleFlexSignal = Omit<BtcPurpleTrailSignal, 'setup'> & { setup: 'purple-flex-line' };
export type SpotEntrySignal = PurpleLineSignal | GreenLineSignal | BtcPurpleTrailSignal | AtrLineSignal | AtrPurpleLineSignal | AtrPurplePlusSignal | PurpleFlexSignal;

export function isBtcPurpleTrailSignal(signal: SpotEntrySignal): signal is BtcPurpleTrailSignal | AtrPurpleLineSignal | AtrPurplePlusSignal | PurpleFlexSignal {
  return 'setup' in signal && spotSetupUsesPurple(signal.setup);
}

export const PURPLE_BODY_STOP_FRACTION = 0;
export { withDydxBodyOpenStop as withPurpleDydxBodyOpenStop } from './dydxSignalBodyStop';

export type EthEntryFuturesDelta = {
  symbol: 'ETHUSDT'; venue: 'Binance USD-M Futures'; interval: '5m';
  signalTime: number; startedAt: number; closedAt: number; fetchedAt: string;
  rawDeltaPct: number; directionalDeltaPct: number; passed: boolean;
};

export async function readEthEntryFuturesDelta(signal: EthGapDailySignal): Promise<EthEntryFuturesDelta> {
  const response = await ethIntrusionFuturesDeltaFeed.snapshot([signal.time]);
  const record = readDeltaResponse(response, 'ETHUSDT').find((row: any) => row.hour === signal.time);
  if (!record || record.status !== 'ok') {
    throw new Error(`ETH final-5m Futures delta unavailable (${record?.status || 'missing'}); entry remains pending.`);
  }
  // Reuse the chart's direction normalization and exact signal-candle identity checks.
  const label = deltaLabel(signal, record);
  const directionalDeltaPct = label.directionalDeltaPct;
  if (!Number.isFinite(directionalDeltaPct)) throw new Error('Invalid ETH directional Futures delta.');
  return { symbol: 'ETHUSDT', venue: 'Binance USD-M Futures', interval: '5m', signalTime: signal.time,
    startedAt: record.candle.startedAt, closedAt: record.candle.closedAt, fetchedAt: record.candle.fetchedAt,
    rawDeltaPct: record.candle.rawDeltaPct, directionalDeltaPct, passed: directionalDeltaPct > 0 };
}

export function ethGapDailyEntryEnabled(): boolean {
  return purpleLineEntryEnabled('ETH-USD');
}

export function freshEthGapDailySignal(signal: SpotEntrySignal, activatedAt: string, now = Date.now()): boolean {
  const close = signal.closedAt * 1000;
  return Number.isSafeInteger(close) && close % HOUR === 0 && signal.time * 1000 + HOUR === close &&
    close === Math.floor(now / HOUR) * HOUR && close > Date.parse(activatedAt) &&
    now >= close && now - close <= ETH_GAP_DAILY_MAX_AGE_MS;
}

export function evaluateEthGapDailySignal(payload: any, intrusions: any[], page: SpotChartPage, daily: any,
  now = Date.now()): EthGapDailySignal | undefined {
  return evaluatePurpleLineSignal('ETH-USD', payload, intrusions, page, daily, now);
}

export function evaluatePurpleLineSignal(market: PurpleLineMarket, payload: any, intrusions: any[], page: SpotChartPage, daily: any,
  now = Date.now(), gapTimeline?: any): EthGapDailySignal | undefined {
  const config = purpleLineSetupForMarket(market);
  if (!config) throw new Error('Unsupported purple line market.');
  const through = Math.floor(now / HOUR) * HOUR;
  if (payload?.source?.market !== market || payload.modelVersion !== config.modelVersion ||
    payload.quality?.causalModel !== true || payload.quality?.priceStepUsd !== config.priceStepUsd ||
    !payload.source.sourceStatuses?.some((source: any) => source.name === `Binance Spot ${config.symbol} 1H` && source.ok) ||
    page.symbol !== config.symbol || page.venue !== 'Binance Spot' || page.interval !== '1h' ||
    daily?.interval !== '1d' || daily.stale ||
    !(Date.parse(daily.latestClosedCandleAt) >= latestExpectedFractalClose('1d', now))) {
    throw new Error(`${config.asset} gap/Daily entry requires current Binance Spot ${config.symbol} sources.`);
  }
  const frame = payload.frames?.at(-1);
  const candle = page.candles.find(row => row.closed && row.time * 1000 === through - HOUR);
  if (!candle || frame?.startedAtMs !== through - HOUR ||
    Date.parse(String(frame.t).replace(' ', 'T') + 'Z') !== through - HOUR ||
    !['open', 'high', 'low', 'close'].every(key => Number(frame[key]) === Number((candle as any)[key]))) {
    throw new Error(`${config.asset} replica and Spot candles do not cover the same latest closed hour.`);
  }
  const bundle = { symbol: config.symbol, venue: 'Binance Spot', daily, evaluatedThrough: new Date(through).toISOString() };
  const projection = projectDailyFractals(bundle, page.candles, config.symbol);
  const history = compactIntrusionHistory({ source: payload.source, intrusionBenchmarks: { history: intrusions } }, now, market);
  const breakouts = gapTimeline ? buildPurpleLineBreakouts(page.candles, history, gapTimeline, projection, now, market)
    : buildIntrusionDailyBreakouts(page.candles, history, projection, now, market);
  return breakouts.signals
    .find((signal: EthGapDailySignal) => signal.closedAt * 1000 === through);
}

export async function readEthGapDailySignal(payload: any, intrusions: any[]): Promise<EthGapDailySignal | undefined> {
  return readPurpleLineSignal('ETH-USD', payload, intrusions);
}

export async function readPurpleLineSignal(market: PurpleLineMarket, payload: any, intrusions: any[]): Promise<EthGapDailySignal | undefined> {
  if (!purpleLineSetupForMarket(market)) throw new Error('Unsupported purple line market.');
  const now = Date.now();
  const daily = await readSpotDailyFractals(market, now);
  const feed = { 'BTC-USD': binanceSpotChartFeed, 'ETH-USD': ethSpotChartFeed,
    'INJ-USD': injSpotChartFeed, 'SOL-USD': solSpotChartFeed, 'ZEC-USD': zecSpotChartFeed, 'WLD-USD': wldSpotChartFeed, 'IMX-USD': imxSpotChartFeed, 'CRV-USD': crvSpotChartFeed, 'ARB-USD': arbSpotChartFeed, 'LINK-USD': linkSpotChartFeed, 'TRX-USD': trxSpotChartFeed, 'AVAX-USD': avaxSpotChartFeed, 'DOGE-USD': dogeSpotChartFeed, 'PEPE-USD': pepeSpotChartFeed }[market];
  const page = await feed.page();
  return evaluatePurpleLineSignal(market, payload, intrusions, page, daily, now);
}

export async function readSpotDailyFractals(market: PurpleLineMarket, now: number) {
  const daily = await binanceDailyFractalHistory(market, false, 'Binance Spot');
  return !daily.stale && Date.parse(daily.latestClosedCandleAt || '') < latestExpectedFractalClose('1d', now)
    ? binanceDailyFractalHistory(market, true, 'Binance Spot') : daily;
}
