import { buildDirectionalPlan } from '../services/decentraderGapMonitor';
import { DEFAULT_ENTRY_RISK_UTILIZATION } from '../services/dydx_v4/entryRiskGuard';
import type { RetestPolicy } from './greenRetest';

const RISK_PCT = 0.1;
// Public BTC-USD specs observed on 2026-12-07; historical margin tiers are not archived here.
const MARKET_TERMS = { initialMarginFraction: 0.02, stepSize: 0.0001 };
// Render, 2026-12-03 06:00 UTC: BTC ATR preflight market price. Public market
// data only; the observed account size and fills are never sizing inputs.
const LOGGED_REFERENCE = { close: Date.parse('2026-12-03T06:00:00Z') / 1000, direction: 'short', price: 56837.9 };

export function btcRetestSizingBudget(value: unknown): number | undefined {
  if (typeof value !== 'string' || value.length > 10 || !/^\d+(?:\.\d{1,2})?$/.test(value)) return;
  const budget = Number(value);
  return budget >= 0.01 && budget <= 10_000 ? budget : undefined;
}

export function btcRetestSizing(riskBudgetUsd: number) {
  const equity = riskBudgetUsd / RISK_PCT;
  const riskBudget = { riskBudgetUsd, riskPct: RISK_PCT, cappedByPct: false, source: 'equity-pct' as const };
  const policy: RetestPolicy = {
    planEntry({ known, signal, entryPrice }) {
      const logged = signal.closedAt === LOGGED_REFERENCE.close && signal.direction === LOGGED_REFERENCE.direction;
      const referencePrice = logged ? LOGGED_REFERENCE.price : entryPrice;
      const market = { oraclePrice: referencePrice, ...MARKET_TERMS };
      const plan = buildDirectionalPlan(signal.direction, { equity, freeCollateral: equity, openPositionsCount: 0,
        markets: { 'BTC-USD': market } }, market, known, known.length - 1, undefined, undefined,
        { longTp: [], shortTp: [] }, entryPrice, 'growth', { riskBudget });
      return { stop: plan.stop, size: plan.sizing.size, stepSize: MARKET_TERMS.stepSize,
        executionBudget: riskBudgetUsd * DEFAULT_ENTRY_RISK_UTILIZATION, limitedBy: plan.sizing.limitedBy ?? [],
        referencePrice, referenceSource: logged ? 'logged-indexer' : 'candle-open' };
    }
  };
  return { policy, scenario: { mode: 'btc-live-sizing-scenario' as const, equity, freeCollateral: equity,
    riskPct: RISK_PCT, sizingMode: 'growth', ...MARKET_TERMS, accountHistoryVerified: false,
    orderBookModeled: false, historicalOracleCoverage: 'partial', marketTermsObservedOn: '2026-12-07' } };
}
