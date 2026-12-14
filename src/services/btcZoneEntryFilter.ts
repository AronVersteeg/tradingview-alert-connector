import { readRecentContinuation } from '../research/greenContinuation';
import { binanceSpotChartFeed, type SpotChartCandle } from './binanceSpotChart';
import { latestExpectedFractalClose, type DailyFractalHistorySnapshot } from './binanceDailyFractalHistory';
import { readSpotDailyFractals } from './ethGapDailyEntry';

const HOUR = 3_600_000;
const DAY = 24 * HOUR;
type Anchor = { closedAt: number; direction: 'long' | 'short'; close: number };
type Daily = Pick<DailyFractalHistorySnapshot, 'market' | 'symbol' | 'venue' | 'interval' | 'stale' | 'latestClosedCandleAt' | 'records'>;

export function btcZoneFilterEnabled(market: string, value = process.env.BTC_ZONE_FILTER_ENABLED): boolean {
  return market === 'BTC-USD' && value === 'true';
}

// Match the historical overlay: the actual hourly extreme, not the timestamp
// the pivot is plotted at, must be at or after the last Purple signal candle.
export function classifyBtcEntryZone(close: number, anchor: Anchor, daily: Daily, candles: SpotChartCandle[]) {
  if (daily.market !== 'BTC-USD' || daily.symbol !== 'BTCUSDT' || daily.venue !== 'Binance Spot' ||
      daily.interval !== '1d' || daily.stale || !(Date.parse(daily.latestClosedCandleAt || '') >= latestExpectedFractalClose('1d', close))) {
    throw new Error('BTC zone filter is awaiting verified Spot Daily history.');
  }
  const signalHour = anchor.closedAt * 1000 - HOUR;
  const byTime = new Map(candles.filter(c => c.closed && c.time * 1000 + HOUR <= close).map(c => [c.time * 1000, c]));
  if (signalHour + HOUR >= close || byTime.get(signalHour)?.close !== anchor.close) {
    throw new Error('BTC zone filter cannot verify the prior Purple candle.');
  }
  for (const record of daily.records) {
    const confirmed = Date.parse(record.confirmedAt) + 1;
    const pivot = Date.parse(record.pivotAt);
    if (!Number.isSafeInteger(confirmed) || !Number.isSafeInteger(pivot)) {
      throw new Error('BTC zone filter found an invalid Daily pivot timestamp.');
    }
    const high = anchor.direction === 'long';
    if (confirmed > close || confirmed <= signalHour || pivot + DAY <= signalHour ||
      record.type !== (high ? 'HIGH' : 'LOW')) continue;
    if (pivot % DAY || confirmed !== pivot + 3 * DAY) throw new Error('BTC zone filter found an unaligned Daily pivot.');
    const values = Array.from({ length: 24 }, (_, i) => {
      const row = byTime.get(pivot + i * HOUR);
      return row ? high ? row.high : row.low : NaN;
    });
    const extreme = high ? Math.max(...values) : Math.min(...values);
    if (!Number.isFinite(extreme) || extreme !== Number(record.priceExact)) {
      throw new Error('BTC zone filter cannot reconcile the Daily pivot with closed Spot hours.');
    }
    if (pivot + values.indexOf(extreme) * HOUR >= signalHour) return 'correction' as const;
  }
  return 'impulse' as const;
}

export async function readBtcEntryZone(close: number, payload: any): Promise<'impulse' | 'correction'> {
  const { purple } = await readRecentContinuation('BTC-USD', payload, Date.now());
  if (purple.through !== close) throw new Error('BTC zone filter is awaiting the matching closed Spot hour.');
  if (purple.signals.some(signal => signal.closedAt * 1000 === close)) return 'impulse';
  const anchor = [...purple.signals].reverse().find(signal => signal.closedAt * 1000 < close);
  // No causal anchor in the verified recent window: do not infer an impulse.
  if (!anchor) throw new Error('BTC zone filter cannot verify a prior Purple anchor.');
  const [page, daily] = await Promise.all([binanceSpotChartFeed.page(), readSpotDailyFractals('BTC-USD', close)]);
  if (page.symbol !== 'BTCUSDT' || page.venue !== 'Binance Spot' || page.interval !== '1h' ||
      !page.candles.some(c => c.closed && c.time * 1000 === close - HOUR)) {
    throw new Error('BTC zone filter is awaiting closed BTC Spot candles.');
  }
  const needed = Math.floor((anchor.closedAt * 1000 - HOUR) / DAY) * DAY;
  const oldest = page.candles[0].time * 1000;
  const candles = oldest <= needed ? page.candles
    : [...(await binanceSpotChartFeed.page(oldest)).candles, ...page.candles];
  return classifyBtcEntryZone(close, anchor, daily, candles);
}

export async function btcZoneAllowsNonPurple(close: number, payload: any): Promise<boolean> {
  return await readBtcEntryZone(close, payload) === 'impulse';
}

export async function btcZoneFilterLight(close: number, payload: any) {
  const enabled = btcZoneFilterEnabled('BTC-USD');
  if (!enabled || !payload) return { enabled, through: close, phase: 'unknown' as const };
  try { return { enabled, through: close, phase: await readBtcEntryZone(close, payload) }; }
  catch { return { enabled, through: close, phase: 'unknown' as const }; }
}
