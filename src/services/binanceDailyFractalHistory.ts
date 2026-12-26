import { binanceGet, binanceRetryAt } from './binanceHttp';

const BINANCE_FUTURES_KLINES_URL = 'https://fapi.binance.com/fapi/v1/klines';
const BINANCE_SPOT_KLINES_URL = 'https://api.binance.com/api/v3/klines';
const WILLIAMS_WINDOW = 2;
const HISTORY_LIMIT = 1000;
const CACHE_TTL_MS = 60_000;
const failedRefreshes = new Map<string, { retryAt: number; error: Error }>();

export type BinanceFractalInterval = '1d' | '1w' | '1M';
export type BinanceFractalVenue = 'Binance Spot' | 'Binance Futures';

export const BINANCE_DAILY_FRACTAL_MARKETS = {
  'BTC-USD': { symbol: 'BTCUSDT', venue: 'Binance Spot' },
  'ETH-USD': { symbol: 'ETHUSDT', venue: 'Binance Spot' },
  'INJ-USD': { symbol: 'INJUSDT', venue: 'Binance Spot' },
  'WLD-USD': { symbol: 'WLDUSDT', venue: 'Binance Spot' },
  'IMX-USD': { symbol: 'IMXUSDT', venue: 'Binance Spot' },
  'CRV-USD': { symbol: 'CRVUSDT', venue: 'Binance Spot' },
  'ARB-USD': { symbol: 'ARBUSDT', venue: 'Binance Spot' },
  'LINK-USD': { symbol: 'LINKUSDT', venue: 'Binance Spot' },
  'TRX-USD': { symbol: 'TRXUSDT', venue: 'Binance Spot' },
  'AVAX-USD': { symbol: 'AVAXUSDT', venue: 'Binance Spot' },
  'DOGE-USD': { symbol: 'DOGEUSDT', venue: 'Binance Spot' },
  'PEPE-USD': { symbol: 'PEPEUSDT', venue: 'Binance Spot' },
  'SOL-USD': { symbol: 'SOLUSDT', venue: 'Binance Spot' },
  'ZEC-USD': { symbol: 'ZECUSDT', venue: 'Binance Spot' },
  // Binance has no XAUUSDT/XAGUSDT Spot market. Do not substitute a proxy.
  'PAXG-USD': { symbol: 'XAUUSDT', venue: 'Binance Futures' },
  'XAG-USD': { symbol: 'XAGUSDT', venue: 'Binance Futures' }
} as const;

export type DailyFractalMarket = keyof typeof BINANCE_DAILY_FRACTAL_MARKETS;

export type BinanceDailyCandle = {
  openTime: number;
  closeTime: number;
  high: string;
  low: string;
};

export type ConfirmedWilliamsFractal = {
  type: 'HIGH' | 'LOW';
  price: number;
  priceExact: string;
  pivotAt: string;
  confirmedAt: string;
  pivotIndex: number;
};

export type DailyFractalHistoryItem = {
  id: string;
  market: DailyFractalMarket;
  symbol: string;
  type: 'HIGH' | 'LOW';
  price: number;
  priceExact: string;
  pivotAt: string;
  confirmedAt: string;
  firstBrokenAt?: string;
  supersededAt?: string;
  isLatestForType: boolean;
};

export type DailyFractalHistorySnapshot = {
  ok: true;
  market: DailyFractalMarket;
  symbol: string;
  venue: BinanceFractalVenue;
  interval: BinanceFractalInterval;
  window: 2;
  fetchedAt: string;
  latestClosedCandleAt?: string;
  cached: boolean;
  stale?: boolean;
  lastError?: string;
  retryAt?: string;
  records: DailyFractalHistoryItem[];
};

type CachedSnapshot = {
  storedAt: number;
  snapshot: DailyFractalHistorySnapshot;
};

const cachedSnapshots = new Map<string, CachedSnapshot>();
const pendingSnapshots = new Map<string, Promise<DailyFractalHistorySnapshot>>();

export function latestExpectedFractalClose(interval: BinanceFractalInterval, nowMs = Date.now()): number {
  const dayMs = 86_400_000;
  const midnight = Math.floor(nowMs / dayMs) * dayMs;
  if (interval === '1d') return midnight - 1;
  if (interval === '1M') {
    const now = new Date(nowMs);
    return Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), 1) - 1;
  }
  const daysSinceMonday = (new Date(midnight).getUTCDay() + 6) % 7;
  return midnight - daysSinceMonday * dayMs - 1;
}

function finiteNumber(value: unknown): number | undefined {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function exactDecimal(value: unknown): string | undefined {
  const text = String(value ?? '').trim();
  return text && finiteNumber(text) !== undefined ? text : undefined;
}

export function parseBinanceDailyCandles(rows: unknown[], nowMs = Date.now()): BinanceDailyCandle[] {
  return rows
    .map((row) => {
      if (!Array.isArray(row)) return undefined;
      const openTime = finiteNumber(row[0]);
      const high = exactDecimal(row[2]);
      const low = exactDecimal(row[3]);
      const closeTime = finiteNumber(row[6]);
      if (openTime === undefined || closeTime === undefined || !high || !low || closeTime > nowMs) {
        return undefined;
      }
      return { openTime, closeTime, high, low };
    })
    .filter((row): row is BinanceDailyCandle => Boolean(row))
    .sort((left, right) => left.openTime - right.openTime);
}

export function confirmedWilliamsFractals(
  candles: BinanceDailyCandle[],
  window = WILLIAMS_WINDOW
): ConfirmedWilliamsFractal[] {
  const fractals: ConfirmedWilliamsFractal[] = [];

  for (let index = window; index < candles.length - window; index += 1) {
    const pivot = candles[index];
    const pivotHigh = Number(pivot.high);
    const pivotLow = Number(pivot.low);
    let isHigh = true;
    let isLow = true;

    for (let offset = -window; offset <= window; offset += 1) {
      if (offset === 0) continue;
      const neighbor = candles[index + offset];
      const neighborHigh = Number(neighbor.high);
      const neighborLow = Number(neighbor.low);

      // Match the live Williams implementation: equality against older
      // candles is allowed, while the newest equal pivot wins.
      if (offset < 0 ? pivotHigh < neighborHigh : pivotHigh <= neighborHigh) isHigh = false;
      if (offset < 0 ? pivotLow > neighborLow : pivotLow >= neighborLow) isLow = false;
    }

    const confirmedAt = new Date(candles[index + window].closeTime).toISOString();
    const pivotAt = new Date(pivot.openTime).toISOString();
    if (isHigh) {
      fractals.push({
        type: 'HIGH',
        price: pivotHigh,
        priceExact: pivot.high,
        pivotAt,
        confirmedAt,
        pivotIndex: index
      });
    }
    if (isLow) {
      fractals.push({
        type: 'LOW',
        price: pivotLow,
        priceExact: pivot.low,
        pivotAt,
        confirmedAt,
        pivotIndex: index
      });
    }
  }

  return fractals;
}

export function buildDailyFractalHistory(
  candles: BinanceDailyCandle[],
  market: DailyFractalMarket = 'BTC-USD',
  symbol = BINANCE_DAILY_FRACTAL_MARKETS[market].symbol
): DailyFractalHistoryItem[] {
  const records: DailyFractalHistoryItem[] = confirmedWilliamsFractals(candles).map((fractal) => ({
    id: `${symbol}|${fractal.type}|${candles[fractal.pivotIndex].openTime}`,
    market,
    symbol,
    type: fractal.type,
    price: fractal.price,
    priceExact: fractal.priceExact,
    pivotAt: fractal.pivotAt,
    confirmedAt: fractal.confirmedAt,
    isLatestForType: false
  }));

  for (const type of ['HIGH', 'LOW'] as const) {
    const typed = records.filter((record) => record.type === type);
    const latest = typed[typed.length - 1];
    if (latest) latest.isLatestForType = true;

    for (let index = 0; index < typed.length; index += 1) {
      const record = typed[index];
      const successor = typed[index + 1];
      if (successor) record.supersededAt = successor.confirmedAt;
      const confirmationMs = Date.parse(record.confirmedAt);
      const breakCandle = candles.find((candle) => {
        if (candle.closeTime <= confirmationMs) return false;
        return type === 'HIGH'
          ? Number(candle.high) > record.price
          : Number(candle.low) < record.price;
      });
      if (breakCandle) record.firstBrokenAt = new Date(breakCandle.openTime).toISOString();
    }
  }

  return records.sort((left, right) => Date.parse(right.confirmedAt) - Date.parse(left.confirmedAt));
}

async function fetchSnapshot(
  market: DailyFractalMarket,
  interval: BinanceFractalInterval,
  venue: BinanceFractalVenue
): Promise<DailyFractalHistorySnapshot> {
  const symbol = BINANCE_DAILY_FRACTAL_MARKETS[market].symbol;
  const fetchedAt = new Date().toISOString();
  const url = venue === 'Binance Spot' ? BINANCE_SPOT_KLINES_URL : BINANCE_FUTURES_KLINES_URL;
  const response = await binanceGet<unknown[]>(url, {
    params: { symbol, interval, limit: HISTORY_LIMIT },
    timeout: 20_000
  });
  const candles = parseBinanceDailyCandles(Array.isArray(response.data) ? response.data : []);
  if (candles.length < WILLIAMS_WINDOW * 2 + 1) {
    throw new Error(`Binance ${symbol} returned only ${candles.length} closed ${interval} candles.`);
  }

  return {
    ok: true,
    market,
    symbol,
    venue,
    interval,
    window: WILLIAMS_WINDOW,
    fetchedAt,
    latestClosedCandleAt: new Date(candles[candles.length - 1].closeTime).toISOString(),
    cached: false,
    records: buildDailyFractalHistory(candles, market, symbol)
  };
}

export function isDailyFractalMarket(value: string): value is DailyFractalMarket {
  return Object.prototype.hasOwnProperty.call(BINANCE_DAILY_FRACTAL_MARKETS, value);
}

export async function binanceFractalHistory(
  market: DailyFractalMarket,
  interval: BinanceFractalInterval,
  forceRefresh = false,
  venue: BinanceFractalVenue = BINANCE_DAILY_FRACTAL_MARKETS[market].venue
): Promise<DailyFractalHistorySnapshot> {
  const cacheKey = `${venue}|${market}|${interval}`;
  const url = venue === 'Binance Spot' ? BINANCE_SPOT_KLINES_URL : BINANCE_FUTURES_KLINES_URL;
  const now = Date.now();
  const cachedSnapshot = cachedSnapshots.get(cacheKey);
  const failed = failedRefreshes.get(cacheKey);
  if (failed && failed.retryAt > now) {
    if (!cachedSnapshot) throw failed.error;
    return {
      ...cachedSnapshot.snapshot, cached: true, stale: true,
      lastError: failed.error.message, retryAt: new Date(failed.retryAt).toISOString()
    };
  }
  const latestClosedAt = Date.parse(cachedSnapshot?.snapshot.latestClosedCandleAt || '');
  if (!forceRefresh && cachedSnapshot && (
    latestClosedAt >= latestExpectedFractalClose(interval, now) ||
    now - cachedSnapshot.storedAt < CACHE_TTL_MS
  )) {
    return { ...cachedSnapshot.snapshot, cached: true };
  }
  const pendingSnapshot = pendingSnapshots.get(cacheKey);
  if (pendingSnapshot) return pendingSnapshot;

  const request = fetchSnapshot(market, interval, venue)
    .then((snapshot) => {
      failedRefreshes.delete(cacheKey);
      cachedSnapshots.set(cacheKey, { storedAt: Date.now(), snapshot });
      return snapshot;
    })
    .catch((error) => {
      const retryAt = Math.max(Date.now() + 60_000, binanceRetryAt(url) + 1000);
      const message = error instanceof Error ? error.message : String(error);
      failedRefreshes.set(cacheKey, { retryAt, error: error instanceof Error ? error : new Error(message) });
      const fallback = cachedSnapshots.get(cacheKey);
      if (fallback) {
        console.warn('Binance fractal refresh failed; using cached snapshot.', {
          market,
          interval,
          venue,
          symbol: BINANCE_DAILY_FRACTAL_MARKETS[market].symbol,
          error: error instanceof Error ? error.message : String(error),
          fetchedAt: fallback.snapshot.fetchedAt
        });
        return {
          ...fallback.snapshot, cached: true, stale: true,
          lastError: message, retryAt: new Date(retryAt).toISOString()
        };
      }
      throw error;
    })
    .finally(() => {
      pendingSnapshots.delete(cacheKey);
    });

  pendingSnapshots.set(cacheKey, request);
  return request;
}

export async function binanceDailyFractalHistory(
  market: DailyFractalMarket,
  forceRefresh = false,
  venue?: BinanceFractalVenue
): Promise<DailyFractalHistorySnapshot> {
  return binanceFractalHistory(market, '1d', forceRefresh, venue);
}

export async function binanceWeeklyFractalHistory(
  market: DailyFractalMarket,
  forceRefresh = false
): Promise<DailyFractalHistorySnapshot> {
  return binanceFractalHistory(market, '1w', forceRefresh);
}

export async function binanceBtcDailyFractalHistory(
  forceRefresh = false
): Promise<DailyFractalHistorySnapshot> {
  return binanceDailyFractalHistory('BTC-USD', forceRefresh);
}

export async function binanceMonthlyFractalHistory(
  market: DailyFractalMarket,
  forceRefresh = false
): Promise<DailyFractalHistorySnapshot> {
  return binanceFractalHistory(market, '1M', forceRefresh);
}
