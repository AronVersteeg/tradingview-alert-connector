import { binanceSpotChartFeed, ethSpotChartFeed, injSpotChartFeed, solSpotChartFeed, wldSpotChartFeed, imxSpotChartFeed, crvSpotChartFeed, arbSpotChartFeed, linkSpotChartFeed, trxSpotChartFeed, avaxSpotChartFeed, dogeSpotChartFeed, pepeSpotChartFeed, zecSpotChartFeed, SpotChartPage } from './binanceSpotChart';
import { BtcPurpleTrailSignal, GreenLineSignal, evaluatePurpleLineSignal, readSpotDailyFractals } from './ethGapDailyEntry';
import { PurpleLineMarket, purpleLineSetupForMarket } from './purpleLineSetup';
import { hasGreenContinuation } from '../research/greenContinuation';
import { purpleFlex } from './purpleFlex';

const { timelineFromPayload } = require('../../public/btc-spot-chart/gap-boxes.js');
const { compactIntrusionHistory, buildGapIntrusionMarkers } = require('../../public/btc-spot-chart/intrusion-daily-breakouts.js');
const HOUR = 3600;
const feeds = { 'BTC-USD': binanceSpotChartFeed, 'ETH-USD': ethSpotChartFeed,
  'INJ-USD': injSpotChartFeed, 'SOL-USD': solSpotChartFeed, 'ZEC-USD': zecSpotChartFeed, 'WLD-USD': wldSpotChartFeed, 'IMX-USD': imxSpotChartFeed, 'CRV-USD': crvSpotChartFeed, 'ARB-USD': arbSpotChartFeed, 'LINK-USD': linkSpotChartFeed, 'TRX-USD': trxSpotChartFeed, 'AVAX-USD': avaxSpotChartFeed, 'DOGE-USD': dogeSpotChartFeed, 'PEPE-USD': pepeSpotChartFeed };

export function verifiedSpotHours(market: PurpleLineMarket, payload: any, now: number) {
  const config = purpleLineSetupForMarket(market);
  if (!config || payload?.source?.market !== market || payload.modelVersion !== config.modelVersion ||
      payload.quality?.causalModel !== true || payload.quality?.priceStepUsd !== config.priceStepUsd ||
      !payload.source.sourceStatuses?.some((source: any) => source.name === `Binance Spot ${config.symbol} 1H` && source.ok)) {
    throw new Error(`${market} Yellow trailing requires current matching Binance Spot sources.`);
  }
  const closedAt = Math.floor(now / (HOUR * 1000)) * HOUR;
  const time = closedAt - HOUR;
  const timestamp = new Date(time * 1000).toISOString().slice(0, 19).replace('T', ' ');
  const frames = payload.frames?.slice(-2);
  const previousTimestamp = new Date((time - HOUR) * 1000).toISOString().slice(0, 19).replace('T', ' ');
  if (frames?.[0]?.startedAtMs !== (time - HOUR) * 1000 || frames[0].t !== previousTimestamp ||
      frames[1]?.startedAtMs !== time * 1000 || frames[1].t !== timestamp) {
    throw new Error(`${market} Yellow trailing is awaiting consecutive closed Spot intrusion hours.`);
  }
  return { time, closedAt, timestamp };
}

export function evaluateYellowIntrusionSignal(market: PurpleLineMarket, payload: any, intrusions: any[],
  direction: 'long' | 'short', now = Date.now()): { time: number; closedAt: number; direction: 'long' | 'short' } | undefined {
  const { time, closedAt, timestamp } = verifiedSpotHours(market, payload, now);
  // Intrusion direction comes from its entrants, not a gap break or a later price move.
  return intrusions.some(row => row.timestamp === timestamp && row.direction === direction)
    ? { time, closedAt, direction } : undefined;
}

export function evaluateGreenLineSignal(market: PurpleLineMarket, payload: any, intrusions: any[],
  page: SpotChartPage, now = Date.now()): GreenLineSignal | undefined {
  const config = purpleLineSetupForMarket(market);
  if (!config || payload?.source?.market !== market || payload.modelVersion !== config.modelVersion ||
      payload.quality?.causalModel !== true || payload.quality?.priceStepUsd !== config.priceStepUsd ||
      !payload.source.sourceStatuses?.some((source: any) => source.name === `Binance Spot ${config.symbol} 1H` && source.ok) ||
      page.symbol !== config.symbol || page.venue !== 'Binance Spot' || page.interval !== '1h') {
    throw new Error(`${market} Green entry requires current matching Binance Spot sources.`);
  }
  const closedAt = Math.floor(now / (HOUR * 1000)) * HOUR;
  const frames = payload.frames?.slice(-2);
  const candles = [closedAt - 2 * HOUR, closedAt - HOUR].map((time, index) => {
    const frame = frames?.[index], candle = page.candles.find(c => c.time === time && c.closed);
    if (!candle || frame?.startedAtMs !== time * 1000 ||
        frame.t !== new Date(time * 1000).toISOString().slice(0, 19).replace('T', ' ') ||
        !['open', 'high', 'low', 'close'].every(key => Number(frame[key]) === candle[key as keyof typeof candle])) {
      throw new Error(`${market} Green entry is awaiting matching consecutive closed Binance Spot candles.`);
    }
    return candle;
  });
  if (!Array.isArray(payload.gaps) || payload.gaps.length !== payload.frames.length) {
    throw new Error(`${market} Green entry is awaiting matching gap frames.`);
  }
  const timeline = timelineFromPayload({ ...payload, frames, gaps: payload.gaps.slice(-2) }, market);
  const history = compactIntrusionHistory({ source: payload.source, intrusionBenchmarks: { history: intrusions } },
    now, market, { includeGapHours: true });
  const marker = buildGapIntrusionMarkers(candles, history, timeline, now, market)
    .find((row: GreenLineSignal) => row.closedAt === closedAt);
  return marker ? { ...marker, setup: 'green-line', close: candles[1].close } : undefined;
}

export async function readGreenLineSignal(market: PurpleLineMarket, payload: any, intrusions: any[],
  observeCandidate?: (candidate?: GreenLineSignal) => void): Promise<GreenLineSignal | undefined> {
  if (!purpleLineSetupForMarket(market)) throw new Error('Unsupported Green line market.');
  const now = Date.now();
  const page = await feeds[market].page();
  const candidate = evaluateGreenLineSignal(market, payload, intrusions, page, now);
  observeCandidate?.(candidate);
  return candidate && await hasGreenContinuation(market, payload, candidate, now) ? candidate : undefined;
}

export async function readPurpleGapBreakSignal(market: PurpleLineMarket, payload: any, intrusions: any[],
  verifyZoneHistory = false): Promise<BtcPurpleTrailSignal | undefined> {
  if (!purpleLineSetupForMarket(market)) throw new Error('Unsupported Purple line market.');
  const now = Date.now();
  const page = await feeds[market].page();
  const green = evaluateGreenLineSignal(market, payload, intrusions, page, now);
  if (!green) return undefined;
  const timeline = timelineFromPayload({ ...payload, frames: payload.frames.slice(-2), gaps: payload.gaps.slice(-2) }, market);
  const daily = await readSpotDailyFractals(market, now);
  if (verifyZoneHistory) {
    if (daily.market !== market || daily.symbol !== page.symbol || daily.venue !== 'Binance Spot') {
      throw new Error('Unverified Zone Daily source.');
    }
    // Keep the historical Purple coverage requirement on a potential break.
    const closed = new Set(page.candles.filter(c => c.closed).map(c => c.time));
    for (let i = 1; i <= 999; i++) {
      if (!closed.has(green.closedAt - i * HOUR)) throw new Error('Incomplete Spot history for Zone Purple.');
    }
  }
  const purple = evaluatePurpleLineSignal(market, payload, intrusions, page, daily, now, timeline) as Omit<BtcPurpleTrailSignal, 'setup'> | undefined;
  return purple ? { ...purple, setup: 'purple-green-trail' } : undefined;
}

// Reuse the Purple reader's cached Spot page. A restored zone snapshot proves the
// break, not the flow: check the exact closed bar again on every eligible retry.
export async function passesCorrectionFlex(market: PurpleLineMarket, signal: BtcPurpleTrailSignal, payload: any, close: number) {
  const config = purpleLineSetupForMarket(market);
  const page = await feeds[market].page();
  const bar = page.candles.find(c => c.time === signal.time);
  const frame = payload.frames?.at(-1);
  if (!config || page.symbol !== config.symbol || page.venue !== 'Binance Spot' || page.interval !== '1h' ||
      close !== signal.closedAt * 1000 || signal.time + HOUR !== signal.closedAt || close > Date.now() ||
      frame?.startedAtMs !== signal.time * 1000 || !bar?.closed || bar.closeTime !== close - 1 ||
      bar.close !== signal.close || !(['open', 'high', 'low', 'close'] as const).every(k => bar[k] === Number(frame[k]))) {
    throw new Error(market + ' Purple Flex awaits the matching closed Binance Spot hour.');
  }
  const passes = purpleFlex(bar, signal.direction);
  if (passes === null) throw new Error(market + ' Purple Flex awaits verified Binance Spot volume.');
  return passes;
}

export async function readBtcPurpleTrailSignal(payload: any, intrusions: any[]): Promise<BtcPurpleTrailSignal | undefined> {
  return readPurpleGapBreakSignal('BTC-USD', payload, intrusions);
}
