import { isOptionalZoneMarket } from '../services/paperMarkets';
import axios from 'axios';
import { buildDirectionalPlan } from '../services/decentraderGapMonitor';
import { DEFAULT_ENTRY_RISK_UTILIZATION } from '../services/dydx_v4/entryRiskGuard';
import type { PurpleLineMarket } from '../services/purpleLineSetup';
import type { RetestPolicy } from './greenRetest';

const RISK_PCT = 0.1;
const SIZING_POLICY = 'risk-and-collateral';
type ScenarioInputs = { budget: number; equity: number; sizingPolicy: typeof SIZING_POLICY };
type MarketTerms = { initialMarginFraction: number; stepSize: number; observedAt: string };
type MarketTermsCache = { expiresAt: number; request: Promise<MarketTerms> };
const marketTermsCache = new Map<PurpleLineMarket, MarketTermsCache>();
// Render, 2026-12-03 06:00 UTC: BTC ATR preflight market price. Public market
// data only; the observed account size and fills are never sizing inputs.
const LOGGED_REFERENCE = { close: Date.parse('2026-12-03T06:00:00Z') / 1000, direction: 'short', price: 56837.9 };
const defaultEquity = (budget: number) => Math.round(budget * 100 / RISK_PCT) / 100;

export function retestSizingBudget(value: unknown): number | undefined {
  if (typeof value !== 'string' || value.length > 10 || !/^\d+(?:\.\d{1,2})?$/.test(value)) return;
  const budget = Number(value);
  return budget >= 0.01 && budget <= 10_000 ? budget : undefined;
}

export function parseRetestSizingQuery(query: Record<string, unknown>): ScenarioInputs | null | undefined {
  const { sizingBudget, sizingEquity, sizingPolicy = SIZING_POLICY } = query;
  if (sizingBudget === undefined && sizingEquity === undefined && query.sizingPolicy === undefined) return;
  const budget = retestSizingBudget(sizingBudget);
  const capital = typeof sizingEquity === 'string' && sizingEquity.length <= 10 && /^\d+(?:\.\d{1,2})?$/.test(sizingEquity)
    ? Number(sizingEquity) : NaN;
  const equity = sizingEquity === undefined ? defaultEquity(budget ?? 0) : capital;
  if (budget === undefined || !(equity >= 0.01 && equity <= 100_000) || budget > equity ||
      sizingPolicy !== SIZING_POLICY) return null;
  return { budget, equity, sizingPolicy };
}

export function loadRetestMarketTerms(market: PurpleLineMarket): Promise<MarketTerms> {
  // Match rolling-retest market-terms.json; these are not live order parameters.
  if (isOptionalZoneMarket(market) && (market === 'DOGE-USD' || market === 'PEPE-USD')) return Promise.resolve({ initialMarginFraction: 0.1,
    stepSize: market === 'DOGE-USD' ? 100 : 10000000, observedAt: '2026-12-08T11:09:32.9319167Z' });
  const now = Date.now();
  const cached = marketTermsCache.get(market);
  if (cached && cached.expiresAt > now) return cached.request;
  const entry: MarketTermsCache = {
    expiresAt: now + 600_000,
    request: axios.get('https://indexer.dydx.trade/v4/perpetualMarkets', { params: { ticker: market }, timeout: 5000 })
      .then(({ data }) => {
        const terms = data?.markets?.[market];
        const initialMarginFraction = Number(terms?.initialMarginFraction);
        const stepSize = Number(terms?.stepSize);
        if (!(initialMarginFraction > 0 && initialMarginFraction <= 1) || !(stepSize > 0 && Number.isFinite(stepSize))) {
          throw new Error(`Invalid dYdX market terms for ${market}.`);
        }
        return { initialMarginFraction, stepSize, observedAt: new Date().toISOString() };
      }).catch(error => {
        entry.expiresAt = Date.now() + 30_000;
        throw error;
      })
  };
  marketTermsCache.set(market, entry);
  return entry.request;
}

export function retestSizing(market: PurpleLineMarket, terms: MarketTerms, riskBudgetUsd: number, equity = defaultEquity(riskBudgetUsd)) {
  const riskPct = riskBudgetUsd / equity;
  const riskBudget = { riskBudgetUsd, riskPct, cappedByPct: false, source: 'fixed-usd' as const };
  const sizingMode = isOptionalZoneMarket(market) ? 'growth' : String(process.env.DECENTRADER_TRADE_SIZING_MODE || 'growth').trim().toLowerCase();
  const stopParameters = isOptionalZoneMarket(market)
    ? { window: 2, lookback: 72, bufferPct: .001, minDistancePct: .0025, maxDistancePct: .30 } : undefined;
  const { initialMarginFraction, stepSize, observedAt: marketTermsObservedAt } = terms;
  const policy: RetestPolicy = {
    ...(stopParameters && { stopParameters }),
    planEntry({ known, signal, entryPrice }) {
      const logged = market === 'BTC-USD' && signal.closedAt === LOGGED_REFERENCE.close && signal.direction === LOGGED_REFERENCE.direction;
      const referencePrice = logged ? LOGGED_REFERENCE.price : entryPrice;
      const marketInfo = { oraclePrice: referencePrice, initialMarginFraction, stepSize };
      const plan = buildDirectionalPlan(signal.direction, { equity, freeCollateral: equity, openPositionsCount: 0,
        markets: { [market]: marketInfo } }, marketInfo, known, known.length - 1, undefined, undefined,
        { longTp: [], shortTp: [] }, entryPrice, sizingMode, { riskBudget, ...(stopParameters && { stopParameters }) });
      return { stop: plan.stop, size: plan.sizing.size, stepSize,
        executionBudget: riskBudgetUsd * DEFAULT_ENTRY_RISK_UTILIZATION, limitedBy: plan.sizing.limitedBy,
        referencePrice, referenceSource: logged ? 'logged-indexer' : 'candle-open' };
    }
  };
  const cacheKey = [riskBudgetUsd, equity, sizingMode, stepSize, initialMarginFraction].join(':');
  return { policy, riskBudgetUsd, cacheKey, scenario: { mode: 'risk-and-collateral-scenario' as const, sizingPolicy: SIZING_POLICY,
    equity, freeCollateral: equity, riskPct, sizingMode, initialMarginFraction, stepSize, accountHistoryVerified: false,
    orderBookModeled: false, historicalOracleCoverage: market === 'BTC-USD' ? 'partial' : 'none', marketTermsObservedAt } };
}
