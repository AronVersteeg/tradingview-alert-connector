import {
  binanceDailyFractalHistory, binanceWeeklyFractalHistory, binanceMonthlyFractalHistory,
  DailyFractalHistorySnapshot, latestExpectedFractalClose
} from './binanceDailyFractalHistory';
import { PurpleLineMarket, purpleLineSetupForMarket } from './purpleLineSetup';
import type { SpotChartPage } from './binanceSpotChart';

const HOUR_MS = 3_600_000;

export type BtcFractalProjectionSnapshot = {
  symbol: SpotChartPage['symbol'];
  venue: 'Binance Spot';
  checkedAt: string;
  evaluatedThrough: string;
  daily: DailyFractalHistorySnapshot;
  weekly: DailyFractalHistorySnapshot;
  monthly: DailyFractalHistorySnapshot;
};

export class BtcFractalProjectionFeed {
  private cached: BtcFractalProjectionSnapshot | undefined;
  private pending: Promise<BtcFractalProjectionSnapshot> | undefined;
  private daily: (force?: boolean) => Promise<DailyFractalHistorySnapshot>;
  private weekly: (force?: boolean) => Promise<DailyFractalHistorySnapshot>;
  private monthly: (force?: boolean) => Promise<DailyFractalHistorySnapshot>;
  private symbol: SpotChartPage['symbol'];

  constructor(
    daily?: (force?: boolean) => Promise<DailyFractalHistorySnapshot>,
    weekly?: (force?: boolean) => Promise<DailyFractalHistorySnapshot>,
    monthly?: (force?: boolean) => Promise<DailyFractalHistorySnapshot>,
    market: PurpleLineMarket = 'BTC-USD'
  ) {
    const setup = purpleLineSetupForMarket(market);
    if (!setup) throw new Error('Unsupported Spot fractal market');
    this.symbol = setup.symbol;
    this.daily = daily || ((force = false) => binanceDailyFractalHistory(market, force, 'Binance Spot'));
    this.weekly = weekly || ((force = false) => binanceWeeklyFractalHistory(market, force));
    this.monthly = monthly || ((force = false) => binanceMonthlyFractalHistory(market, force));
  }

  async snapshot(): Promise<BtcFractalProjectionSnapshot> {
    const hour = Math.floor(Date.now() / HOUR_MS) * HOUR_MS;
    if (this.cached?.evaluatedThrough === new Date(hour).toISOString()) return this.cached;
    if (this.pending) return this.pending;
    this.pending = this.fetch().then((snapshot) => {
      this.cached = snapshot;
      return snapshot;
    }).finally(() => { this.pending = undefined; });
    return this.pending;
  }

  private async fetch(): Promise<BtcFractalProjectionSnapshot> {
    const evaluatedAt = Date.now();
    const snapshots: DailyFractalHistorySnapshot[] = [];
    for (const [interval, read] of [['1d', this.daily], ['1w', this.weekly], ['1M', this.monthly]] as const) {
      let snapshot = await read();
      // Higher-timeframe caches can straddle the UTC close by less than their TTL.
      if (!snapshot.stale && Date.parse(snapshot.latestClosedCandleAt || '') < latestExpectedFractalClose(interval, evaluatedAt)) {
        snapshot = await read(true);
      }
      if (snapshot.venue !== 'Binance Spot' || snapshot.symbol !== this.symbol || snapshot.interval !== interval ||
        snapshot.stale || !Number.isFinite(Date.parse(snapshot.latestClosedCandleAt || '')) ||
        Date.parse(snapshot.latestClosedCandleAt!) < latestExpectedFractalClose(interval, evaluatedAt)) {
        throw new Error(`${this.symbol} Spot ${interval} fractals are not current; projections will not be advanced.`);
      }
      snapshots.push(snapshot);
    }
    const now = Date.now();
    return {
      symbol: this.symbol, venue: 'Binance Spot', checkedAt: new Date(now).toISOString(),
      evaluatedThrough: new Date(Math.floor(evaluatedAt / HOUR_MS) * HOUR_MS).toISOString(),
      daily: snapshots[0], weekly: snapshots[1], monthly: snapshots[2]
    };
  }
}

export const btcFractalProjectionFeed = new BtcFractalProjectionFeed();
export const ethFractalProjectionFeed = new BtcFractalProjectionFeed(undefined, undefined, undefined, 'ETH-USD');
export const solFractalProjectionFeed = new BtcFractalProjectionFeed(undefined, undefined, undefined, 'SOL-USD');
export const zecFractalProjectionFeed = new BtcFractalProjectionFeed(undefined, undefined, undefined, 'ZEC-USD');
export const injFractalProjectionFeed = new BtcFractalProjectionFeed(undefined, undefined, undefined, 'INJ-USD');
export const wldFractalProjectionFeed = new BtcFractalProjectionFeed(undefined, undefined, undefined, 'WLD-USD');
export const imxFractalProjectionFeed = new BtcFractalProjectionFeed(undefined, undefined, undefined, 'IMX-USD');
export const crvFractalProjectionFeed = new BtcFractalProjectionFeed(undefined, undefined, undefined, 'CRV-USD');
export const arbFractalProjectionFeed = new BtcFractalProjectionFeed(undefined, undefined, undefined, 'ARB-USD');
export const linkFractalProjectionFeed = new BtcFractalProjectionFeed(undefined, undefined, undefined, 'LINK-USD');
export const trxFractalProjectionFeed = new BtcFractalProjectionFeed(undefined, undefined, undefined, 'TRX-USD');
export const avaxFractalProjectionFeed = new BtcFractalProjectionFeed(undefined, undefined, undefined, 'AVAX-USD');
export const dogeFractalProjectionFeed = new BtcFractalProjectionFeed(undefined, undefined, undefined, 'DOGE-USD');
export const pepeFractalProjectionFeed = new BtcFractalProjectionFeed(undefined, undefined, undefined, 'PEPE-USD');
