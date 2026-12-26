import { archivedContinuation, canBridgeContinuation, readRecentContinuation } from '../research/greenContinuation';
import type { RetestContext } from '../research/greenRetest';
import { readRetestHistory } from '../research/greenRetestHistory';
import { readTrackingArchive } from '../research/retestTrackingArchive';
import { binanceSpotChartFeed, ethSpotChartFeed, zecSpotChartFeed, wldSpotChartFeed, imxSpotChartFeed, crvSpotChartFeed,
  arbSpotChartFeed, linkSpotChartFeed, trxSpotChartFeed, avaxSpotChartFeed, dogeSpotChartFeed, pepeSpotChartFeed, type SpotChartCandle, type SpotChartPage } from './binanceSpotChart';
import { latestExpectedFractalClose, type DailyFractalHistorySnapshot } from './binanceDailyFractalHistory';
import { readSpotDailyFractals } from './ethGapDailyEntry';

const HOUR = 3_600_000;
const DAY = 24 * HOUR;
export type Anchor = { closedAt: number; direction: 'long' | 'short'; close: number };
export type Foundation = { confirmedAt: number; extremeAt: number; price: number; type: 'HIGH' | 'LOW' };
type Daily = Pick<DailyFractalHistorySnapshot, 'market' | 'symbol' | 'venue' | 'interval' | 'stale' | 'latestClosedCandleAt' | 'records'>;

const feeds = { 'BTC-USD': binanceSpotChartFeed, 'ETH-USD': ethSpotChartFeed, 'ZEC-USD': zecSpotChartFeed,
  'WLD-USD': wldSpotChartFeed, 'IMX-USD': imxSpotChartFeed, 'CRV-USD': crvSpotChartFeed, 'ARB-USD': arbSpotChartFeed, 'LINK-USD': linkSpotChartFeed, 'TRX-USD': trxSpotChartFeed, 'AVAX-USD': avaxSpotChartFeed, 'DOGE-USD': dogeSpotChartFeed, 'PEPE-USD': pepeSpotChartFeed } as const;
export type SpotZoneMarket = keyof typeof feeds;
export const spotZoneMarkets = Object.freeze(Object.keys(feeds) as SpotZoneMarket[]);
export function isSpotZoneMarket(market: string): market is SpotZoneMarket {
  return Object.prototype.hasOwnProperty.call(feeds, market);
}
export function btcZoneFilterEnabled(market: string, value = process.env.BTC_ZONE_FILTER_ENABLED): boolean {
  return market === 'BTC-USD' && value === 'true';
}
import { isOptionalZoneMarket, zoneOptedIn } from './paperMarkets';
export function spotZoneFilterEnabled(market: string, list = process.env.SPOT_ZONE_FILTER_MARKETS): market is SpotZoneMarket {
  if (isOptionalZoneMarket(market)) return zoneOptedIn(market);
  if (!isSpotZoneMarket(market)) return false;
  return btcZoneFilterEnabled(market) || Boolean(list?.split(',').some(pair => pair.trim() === market));
}

export function spotZoneCorrectionStartEnabled(market: string, value = process.env.SPOT_ZONE_CORRECTION_START_ENABLED): boolean {
  if (isOptionalZoneMarket(market)) return zoneOptedIn(market);
  return value === 'true' && spotZoneFilterEnabled(market);
}

// Match the historical overlay: the actual hourly extreme, not the timestamp
// the pivot is plotted at, must be at or after the last Purple signal candle.
export function classifySpotEntryZone(market: SpotZoneMarket, close: number, anchor: Anchor, daily: Daily, candles: SpotChartCandle[]) {
  return findFoundation(market, close, anchor, daily, candles) ? 'correction' as const : 'impulse' as const;
}

function findFoundation(market: SpotZoneMarket, close: number, anchor: Anchor, daily: Daily,
  candles: SpotChartCandle[], onlyNew = false): Foundation | undefined {
  const symbol = feeds[market].symbol;
  if (daily.market !== market || daily.symbol !== symbol || daily.venue !== 'Binance Spot' ||
      daily.interval !== '1d' || daily.stale || !(Date.parse(daily.latestClosedCandleAt || '') >= latestExpectedFractalClose('1d', close))) {
    throw new Error('Spot zone filter is awaiting verified Spot Daily history.');
  }
  const signalHour = anchor.closedAt * 1000 - HOUR;
  const byTime = new Map(candles.filter(c => c.closed && c.time * 1000 + HOUR <= close).map(c => [c.time * 1000, c]));
  if (signalHour + HOUR >= close || (!onlyNew && byTime.get(signalHour)?.close !== anchor.close)) {
    throw new Error('Spot zone filter cannot verify the prior Purple candle.');
  }
  let first: Foundation | undefined;
  for (const record of daily.records) {
    const confirmed = Date.parse(record.confirmedAt) + 1;
    const pivot = Date.parse(record.pivotAt);
    if (!Number.isSafeInteger(confirmed) || !Number.isSafeInteger(pivot)) {
      throw new Error('Spot zone filter found an invalid Daily pivot timestamp.');
    }
    const high = anchor.direction === 'long';
    if ((onlyNew && confirmed !== close) || confirmed > close || confirmed <= signalHour || pivot + DAY <= signalHour ||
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
    const extremeAt = pivot + values.indexOf(extreme) * HOUR;
    if (extremeAt >= signalHour && (!first || confirmed < first.confirmedAt)) {
      first = { confirmedAt: confirmed, extremeAt, price: extreme, type: high ? 'HIGH' : 'LOW' };
    }
  }
  return first;
}

export async function newlyConfirmedFoundation(market: SpotZoneMarket, close: number, anchor: Anchor) {
  if (close % DAY) return;
  const feed = feeds[market];
  const [page, daily] = await Promise.all([feed.page(), readSpotDailyFractals(market, close)]);
  if (page.symbol !== feed.symbol || page.venue !== 'Binance Spot' || page.interval !== '1h' ||
      !page.candles.some(c => c.closed && c.time * 1000 === close - HOUR)) {
    throw new Error('Missing Spot close for Daily confirmation.');
  }
  return findFoundation(market, close, anchor, daily, page.candles, true);
}

export function classifyBtcEntryZone(close: number, anchor: Anchor, daily: Daily, candles: SpotChartCandle[]) {
  return classifySpotEntryZone('BTC-USD', close, anchor, daily, candles);
}

type VerifiedZoneContext = { green: RetestContext; purple: RetestContext };

// Only the shipped, same-model archive can supply a prior anchor; never
// carry a prior phase forward. Both causal signal sets must agree across an
// overlap with warm-up removed, and the matched latest close is still required.
export function archivedSpotZoneAnchor(market: SpotZoneMarket, close: number,
  archive: VerifiedZoneContext | undefined, recent: VerifiedZoneContext): Anchor | undefined {
  if (!archive || !recent.green || archive.green.market !== market || archive.purple.market !== market ||
      recent.green.market !== market || recent.purple.market !== market ||
      archive.green.from !== archive.purple.from || archive.green.through !== archive.purple.through ||
      recent.green.from !== recent.purple.from || recent.green.through !== close || recent.purple.through !== close ||
      ![close, archive.green.from, archive.green.through, recent.green.from].every(n => Number.isSafeInteger(n) && n % HOUR === 0) ||
      !canBridgeContinuation(archive.green, recent.green) || !canBridgeContinuation(archive.purple, recent.purple)) return;
  const first = recent.green.from + 2 * HOUR;
  const exact = (c: RetestContext, purple: boolean) => c.signals
    .filter(x => x.closedAt * 1000 >= first && x.closedAt * 1000 <= archive.green.through)
    .map(x => [x.closedAt, x.direction, x.close, x.edge, purple ? x.dailyLevels ?? [] : []]);
  if (JSON.stringify(exact(archive.green, false)) !== JSON.stringify(exact(recent.green, false)) ||
      JSON.stringify(exact(archive.purple, true)) !== JSON.stringify(exact(recent.purple, true))) return;
  return [...archive.purple.signals].reverse().find(x => Number.isSafeInteger(x.closedAt) &&
    x.closedAt * 1000 <= archive.purple.through && x.closedAt * 1000 > archive.purple.from && Number.isFinite(x.close));
}

const shippedContexts = new Map<SpotZoneMarket, VerifiedZoneContext>();
function readShippedZoneContext(market: SpotZoneMarket): VerifiedZoneContext | undefined {
  const cached = shippedContexts.get(market);
  if (cached) return cached;
  const tail = readTrackingArchive(market, true);
  if (!tail && !isOptionalZoneMarket(market)) return;
  const green = readRetestHistory(market, 'green', tail)?.context;
  const purple = readRetestHistory(market, 'purple', tail)?.context;
  if (!green || !purple) return;
  const context = { green, purple };
  shippedContexts.set(market, context);
  return context;
}

export async function readSpotEntryZone(market: SpotZoneMarket, close: number, payload: any,
  includeCurrentPurple = true): Promise<'impulse' | 'correction'> {
  const recent = await readRecentContinuation(market, payload, Date.now());
  const { purple } = recent;
  if (purple.market !== market || purple.through !== close) throw new Error('Spot zone filter is awaiting the matching closed Spot hour.');
  if (includeCurrentPurple && purple.signals.some(signal => signal.closedAt * 1000 === close)) return 'impulse';
  return (await recoverSpotZone(market, close, recent)).foundation ? 'correction' : 'impulse';
}

export async function recoverSpotZone(market: SpotZoneMarket, close: number, recent: VerifiedZoneContext) {
  const feed = feeds[market];
  const matches = (page: SpotChartPage) => page.symbol === feed.symbol && page.venue === 'Binance Spot' && page.interval === '1h';
  const { purple } = recent;
  if (purple.market !== market || purple.through !== close) throw new Error('Spot zone filter is awaiting the matching closed Spot hour.');
  const recentAnchor = [...purple.signals].reverse().find(signal => signal.closedAt * 1000 < close);
  const anchor = recentAnchor ?? archivedSpotZoneAnchor(market, close, archivedContinuation(market), recent)
    ?? archivedSpotZoneAnchor(market, close, readShippedZoneContext(market), recent);
  if (!anchor) throw new Error('Spot zone filter cannot verify a prior Purple anchor.');
  const needed = Math.floor((anchor.closedAt * 1000 - HOUR) / DAY) * DAY;
  if (!recentAnchor && (close - needed) / HOUR > 1999)
    throw new Error('Spot zone filter cannot cover the archived Purple anchor with bounded Spot history.');
  const [page, daily] = await Promise.all([feed.page(), readSpotDailyFractals(market, close)]);
  if (!matches(page) ||
      !page.candles.some(c => c.closed && c.time * 1000 === close - HOUR)) {
    throw new Error('Spot zone filter is awaiting closed '+market+' Spot candles.');
  }
  const oldest = page.candles[0].time * 1000;
  let candles = page.candles;
  if (oldest > needed) {
    const previous = await feed.page(oldest);
    if (!matches(previous)) throw new Error('Spot zone filter received an unexpected symbol or venue.');
    candles = [...previous.candles, ...candles];
  }
  if (!recentAnchor) {
    const covered = new Set(candles.filter(c => c.closed).map(c => c.time * 1000));
    for (let at = needed; at < close; at += HOUR) if (!covered.has(at))
      throw new Error('Spot zone filter cannot verify continuous closed Spot hours after archived Purple.');
  }
  return { anchor, foundation: findFoundation(market, close, anchor, daily, candles) };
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
