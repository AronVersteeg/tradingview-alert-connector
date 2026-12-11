import fs from 'node:fs';
import path from 'node:path';
import type { simulateGreenRetest } from './greenRetest';
import { PURPLE_LINE_SETUPS, type PurpleLineMarket } from '../services/purpleLineSetup';
import type { TrackingArchive } from './retestTrackingArchive';

const HOUR = 3_600_000;
const MAX_HOURS = 35_064;
export const DYDX_RETEST_TAKER_RATE = 500 / 1_000_000;

type Trade = ReturnType<typeof simulateGreenRetest>['trades'][number];
type FundingArchive = { version: 1; market: PurpleLineMarket; from: number; lastHour: number; payments: (number | null)[] };
type FundingSeries = {
  from: number; lastHour: number; amounts: Float64Array; available: Uint32Array;
};

const onHour = (at: number) => Number.isSafeInteger(at) && at > 0 && at % HOUR === 0;
const positive = (value: number | undefined): value is number =>
  value !== undefined && Number.isFinite(value) && value > 0;

export function decodeRetestFunding(market: PurpleLineMarket, file: FundingArchive): FundingSeries {
  if (file.version !== 1 || file.market !== market || !onHour(file.from) || !onHour(file.lastHour) ||
      file.lastHour < file.from || !Array.isArray(file.payments) || file.payments.length > MAX_HOURS ||
      file.payments.length !== (file.lastHour - file.from) / HOUR + 1) {
    throw new Error(`Invalid ${market} retest funding coverage.`);
  }
  const amounts = new Float64Array(file.payments.length + 1);
  const available = new Uint32Array(amounts.length);
  for (const [i, amount] of file.payments.entries()) {
    if (amount !== null && !Number.isFinite(amount)) throw new Error(`Invalid ${market} retest funding payment.`);
    amounts[i + 1] = amounts[i] + (amount ?? 0);
    available[i + 1] = available[i] + Number(amount !== null);
  }
  return { from: file.from, lastHour: file.lastHour, amounts, available };
}

const archives = new Map<PurpleLineMarket, FundingSeries | undefined>();
let trackingFunding: { market: PurpleLineMarket; revision: string; amounts: FundingSeries } | undefined;
export function readRetestFunding(market: PurpleLineMarket, tail?: TrackingArchive) {
  if (tail) {
    if (trackingFunding?.market === market && trackingFunding.revision === tail.revision) return trackingFunding.amounts;
    const file = path.resolve(__dirname, `../../research-data/${PURPLE_LINE_SETUPS[market].asset.toLowerCase()}-retest-funding.json`);
    const base = JSON.parse(fs.readFileSync(file, 'utf8')) as FundingArchive;
    const prefix = (tail.fundingFrom - base.from) / HOUR;
    if (prefix < 0 || prefix > base.payments.length) throw new Error('Tracking funding baseline mismatch.');
    const amounts = decodeRetestFunding(market, { ...base, lastHour: tail.through - HOUR,
      payments: [...base.payments.slice(0, prefix), ...tail.funding] });
    trackingFunding = { market, revision: tail.revision, amounts };
    return amounts;
  }
  if (!archives.has(market)) {
    const file = path.resolve(__dirname, `../../research-data/${PURPLE_LINE_SETUPS[market].asset.toLowerCase()}-retest-funding.json`);
    try { archives.set(market, decodeRetestFunding(market, JSON.parse(fs.readFileSync(file, 'utf8')))); }
    catch (error) {
      archives.set(market, undefined);
      console.warn(`${market} retest funding unavailable:`, (error as Error).message);
    }
  }
  return archives.get(market);
}

export function estimateRetestCosts(trade: Pick<Trade, 'direction' | 'openedAt' | 'closedAt' | 'status' |
  'entryPrice' | 'exitPrice' | 'exitReason' | 'size' | 'grossPnl' | 'markToMarket'>, funding?: FundingSeries) {
  const closed = trade.status === 'CLOSED';
  if (!closed && trade.status !== 'OPEN') return;
  const gross = closed ? trade.grossPnl : trade.markToMarket?.grossPnl;
  const exitPrice = closed ? trade.exitPrice : trade.markToMarket?.price;
  const end = closed ? trade.closedAt : trade.markToMarket?.at;
  if (gross === undefined || !Number.isFinite(gross) || !positive(exitPrice) || !end ||
      !onHour(end) || !onHour(trade.openedAt) || end < trade.openedAt || !positive(trade.size) || !positive(trade.entryPrice)) return;

  // The retest enters after the opening tick. An opening-gap exit precedes
  // that hour's tick; an intrabar stop is assumed to follow it.
  const firstHour = trade.openedAt + HOUR;
  const lastHour = end - (closed && trade.exitReason === 'GAP_STOP' ? HOUR : 0);
  const fundingHours = Math.max(0, (lastHour - firstHour) / HOUR + 1);
  let fundingPnlUsd = 0, missingFundingHours = fundingHours;
  if (funding && fundingHours) {
    const start = Math.max(firstHour, funding.from);
    const finish = Math.min(lastHour, funding.lastHour);
    if (start <= finish) {
      const lo = (start - funding.from) / HOUR;
      const hi = (finish - funding.from) / HOUR + 1;
      fundingPnlUsd = (funding.amounts[hi] - funding.amounts[lo]) * trade.size * (trade.direction === 'long' ? -1 : 1);
      missingFundingHours -= funding.available[hi] - funding.available[lo];
    }
  }
  const entryFeeUsd = trade.entryPrice * trade.size * DYDX_RETEST_TAKER_RATE;
  const exitFeeUsd = exitPrice * trade.size * DYDX_RETEST_TAKER_RATE;
  const netPnlUsd = gross - entryFeeUsd - exitFeeUsd + fundingPnlUsd;
  return { entryFeeUsd, exitFeeUsd, fundingPnlUsd, netPnlUsd, fundingHours, missingFundingHours, exitFeeEstimated: !closed };
}
