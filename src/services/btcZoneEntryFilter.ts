import { readRecentContinuation } from '../research/greenContinuation';
import { binanceSpotChartFeed, ethSpotChartFeed, zecSpotChartFeed, wldSpotChartFeed, imxSpotChartFeed, crvSpotChartFeed,
  arbSpotChartFeed, type SpotChartCandle, type SpotChartPage } from './binanceSpotChart';
import { latestExpectedFractalClose, type DailyFractalHistorySnapshot } from './binanceDailyFractalHistory';
import { readSpotDailyFractals } from './ethGapDailyEntry';

const HOUR = 3_600_000;
const DAY = 24 * HOUR;
type Anchor = { closedAt: number; direction: 'long' | 'short'; close: number };
type Daily = Pick<DailyFractalHistorySnapshot, 'market' | 'symbol' | 'venue' | 'interval' | 'stale' | 'latestClosedCandleAt' | 'records'>;

const feeds = { 'BTC-USD': binanceSpotChartFeed, 'ETH-USD': ethSpotChartFeed, 'ZEC-USD': zecSpotChartFeed,
  'WLD-USD': wldSpotChartFeed, 'IMX-USD': imxSpotChartFeed, 'CRV-USD': crvSpotChartFeed, 'ARB-USD': arbSpotChartFeed } as const;
export type SpotZoneMarket = keyof typeof feeds;
export const spotZoneMarkets = Object.freeze(Object.keys(feeds) as SpotZoneMarket[]);
export function isSpotZoneMarket(market: string): market is SpotZoneMarket {
  return Object.prototype.hasOwnProperty.call(feeds, market);
}
export function btcZoneFilterEnabled(market: string, value = process.env.BTC_ZONE_FILTER_ENABLED): boolean {
  return market === 'BTC-USD' && value === 'true';
}
export function spotZoneFilterEnabled(market: string, list = process.env.SPOT_ZONE_FILTER_MARKETS): market is SpotZoneMarket {
  if (!isSpotZoneMarket(market)) return false;
  return btcZoneFilterEnabled(market) || Boolean(list?.split(',').some(pair => pair.trim() === market));
}

// Match the historical overlay: the actual hourly extreme, not the timestamp
// the pivot is plotted at, must be at or after the last Purple signal candle.
export function classifySpotEntryZone(market: SpotZoneMarket, close: number, anchor: Anchor, daily: Daily, candles: SpotChartCandle[]) {
  const symbol = feeds[market].symbol;
  if (daily.market !== market || daily.symbol !== symbol || daily.venue !== 'Binance Spot' ||
      daily.interval !== '1d' || daily.stale || !(Date.parse(daily.latestClosedCandleAt || '') >= latestExpectedFractalClose('1d', close))) {
    throw new Error('Spot zone filter is awaiting verified Spot Daily history.');
  }
  const signalHour = anchor.closedAt * 1000 - HOUR;
  const byTime = new Map(candles.filter(c => c.closed && c.time * 1000 + HOUR <= close).map(c => [c.time * 1000, c]));
  if (signalHour + HOUR >= close || byTime.get(signalHour)?.close !== anchor.close) {
    throw new Error('Spot zone filter cannot verify the prior Purple candle.');
  }
  for (const record of daily.records) {
    const confirmed = Date.parse(record.confirmedAt) + 1;
    const pivot = Date.parse(record.pivotAt);
    if (!Number.isSafeInteger(confirmed) || !Number.isSafeInteger(pivot)) {
      throw new Error('Spot zone filter found an invalid Daily pivot timestamp.');
    }
    const high = anchor.direction === 'long';
    if (confirmed > close || confirmed <= signalHour || pivot + DAY <= signalHour ||
      record.type !== (high ? 'HIGH' : 'LOW')) continue;
    if (pivot % DAY || confirmed !== pivot + 3 * DAY) throw new Error('Spot zone filter found an unaligned Daily pivot.');
    const values = Array.from({ length: 24 }, (_, i) => {
      const row = byTime.get(pivot + i * HOUR);
      return row ? high ? row.high : row.low : NaN;
    });
    const extreme = high ? Math.max(...values) : Math.min(...values);
    if (!Number.isFinite(extreme) || extreme !== Number(record.priceExact)) {
      throw new Error('Spot zone filter cannot reconcile the Daily pivot with closed Spot hours.');
    }
    if (pivot + values.indexOf(extreme) * HOUR >= signalHour) return 'correction' as const;
  }
  return 'impulse' as const;
}

export function classifyBtcEntryZone(close: number, anchor: Anchor, daily: Daily, candles: SpotChartCandle[]) {
  return classifySpotEntryZone('BTC-USD', close, anchor, daily, candles);
}

export async function readSpotEntryZone(market: SpotZoneMarket, close: number, payload: any): Promise<'impulse' | 'correction'> {
  const feed = feeds[market];
  const matches = (page: SpotChartPage) => page.symbol === feed.symbol && page.venue === 'Binance Spot' && page.interval === '1h';
  const { purple } = await readRecentContinuation(market, payload, Date.now());
  if (purple.market !== market || purple.through !== close) throw new Error('Spot zone filter is awaiting the matching closed Spot hour.');
  if (purple.signals.some(signal => signal.closedAt * 1000 === close)) return 'impulse';
  const anchor = [...purple.signals].reverse().find(signal => signal.closedAt * 1000 < close);
  // No causal anchor in the verified recent window: do not infer an impulse.
  if (!anchor) throw new Error('Spot zone filter cannot verify a prior Purple anchor.');
  const [page, daily] = await Promise.all([feed.page(), readSpotDailyFractals(market, close)]);
  if (!matches(page) ||
      !page.candles.some(c => c.closed && c.time * 1000 === close - HOUR)) {
    throw new Error('Spot zone filter is awaiting closed BTC Spot candles.');
  }
  const needed = Math.floor((anchor.closedAt * 1000 - HOUR) / DAY) * DAY;
  const oldest = page.candles[0].time * 1000;
  let candles = page.candles;
  if (oldest > needed) {
    const previous = await feed.page(oldest);
    if (!matches(previous)) throw new Error('Spot zone filter received an unexpected symbol or venue.');
    candles = [...previous.candles, ...candles];
  }
  return classifySpotEntryZone(market, close, anchor, daily, candles);
}

export async function spotZoneAllowsNonPurple(market: SpotZoneMarket, close: number, payload: any): Promise<boolean> {
  return await readSpotEntryZone(market, close, payload) === 'impulse';
}
export const btcZoneAllowsNonPurple = (close: number, payload: any) => spotZoneAllowsNonPurple('BTC-USD', close, payload);

export async function spotZoneFilterLight(market: SpotZoneMarket, close: number, payload: any) {
  const enabled: boolean = spotZoneFilterEnabled(market);
  if (!enabled || !payload) return { enabled, through: close, phase: 'unknown' as const };
  try { return { enabled, through: close, phase: await readSpotEntryZone(market, close, payload) }; }
  catch { return { enabled, through: close, phase: 'unknown' as const }; }
}
export const btcZoneFilterLight = (close: number, payload: any) => spotZoneFilterLight('BTC-USD', close, payload);
