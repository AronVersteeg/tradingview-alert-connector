import { parseEntryModes, type AutomaticEntryMode } from '../services/entryModeSelection';
import { filterGreenContinuation } from '../services/greenContinuationRule';
import type { PurpleLineMarket } from '../services/purpleLineSetup';
import { GREEN_RETEST_RISK_USD, greenRetestCandles, simulateGreenRetest } from './greenRetest';
import { readRetestHistory } from './greenRetestHistory';
import { DYDX_RETEST_TAKER_RATE, estimateRetestCosts, readRetestFunding } from './retestCosts';
import { btcRetestSizing, type BtcRetestSizingPolicy } from './btcRetestSizing';

const HOUR = 3_600_000;
// Match the dashboard-calibrated Excel snapshot without changing live parameters.
const stopParameters = { window: 2, lookback: 72, bufferPct: .001, minDistancePct: .0025, maxDistancePct: .30 };
type Trade = ReturnType<typeof simulateGreenRetest>['trades'][number];

export function parseComboRetestModes(value: unknown): AutomaticEntryMode[] | undefined {
  if (typeof value !== 'string' || value.length > 100) return;
  const parsed = parseEntryModes(value);
  if (parsed.valid && parsed.modes.length >= 2 && parsed.modes.length === value.split(',').length) return parsed.modes;
}

export function buildComboRetest(market: PurpleLineMarket, modes: readonly AutomaticEntryMode[], budget?: number,
  sizingPolicy?: BtcRetestSizingPolicy, equity?: number) {
  const sizing = market === 'BTC-USD' && budget !== undefined ? btcRetestSizing(budget, sizingPolicy, equity) : undefined;
  const green = readRetestHistory(market, 'green');
  const purple = readRetestHistory(market, 'purple');
  const atr = readRetestHistory(market, 'atr');
  const atrPurple = readRetestHistory(market, 'atr-purple');
  const funding = readRetestFunding(market);
  if (!green || !purple || !atr || !atrPurple || !funding) throw new Error('Combination archive unavailable.');

  const { rows, context } = green;
  const { from, through } = context;
  const byMode = {
    green: new Map(filterGreenContinuation(context.signals, purple.context.signals).map(signal => [signal.closedAt, signal])),
    purple: new Map(purple.context.signals.map(signal => [signal.closedAt, signal])),
    atr: new Map(filterGreenContinuation(atr.context.signals, purple.context.signals).map(signal => [signal.closedAt, signal])),
    'atr-purple': new Map(atrPurple.context.signals.map(signal => [signal.closedAt, signal]))
  };
  const candidateCloses = [...new Set(modes.flatMap(mode =>
    [...byMode[mode === 'atr-purple-plus' ? 'purple' : mode].keys()]))]
    .filter(at => at * 1000 > from && at * 1000 < through).sort((a, b) => a - b);
  const signals = candidateCloses.map(at => byMode.purple.get(at) ?? byMode.green.get(at) ?? byMode.atr.get(at)!);
  const last = Date.parse(rows.at(-1)!.timestamp);
  const tradeInterruptions: { tradeId: string; at: number }[] = [];
  const archive = { ...context, signals };
  const kept: (Trade & { entryMode: AutomaticEntryMode })[] = [];
  let segmentFrom = from, incompleteAt: number | undefined, skipped = 0, skippedWhileOpen = 0, skippedMinimumSize = 0;
  do {
    let parent: Trade | undefined, consumed = false, picked: AutomaticEntryMode | undefined;
    const entered = new Map<string, AutomaticEntryMode>();
    const segment = simulateGreenRetest(rows, { ...archive, from: segmentFrom }, {
      ...sizing?.policy,
      stopParameters: sizing ? undefined : stopParameters,
      selectEntry(signal) {
        const { closedAt, direction } = signal;
        picked = modes.find(mode => mode !== 'atr-purple-plus' ? byMode[mode].has(closedAt) :
          byMode.purple.has(closedAt) && !byMode['atr-purple'].has(closedAt) && !consumed &&
          parent?.status === 'CLOSED' && parent.direction === direction && (parent.grossPnl ?? 0) < 0 &&
          parent.closedAt! + HOUR <= closedAt * 1000);
        if (picked === 'atr-purple-plus') consumed = true;
        return picked !== undefined;
      },
      onEntry(trade) {
        const mode = picked!;
        entered.set(trade.id, mode);
        if (mode === 'atr-purple') { parent = trade; consumed = false; }
      }
    });
    kept.push(...segment.trades.map(trade => ({ ...trade, entryMode: entered.get(trade.id)! })));
    skipped += segment.skipped;
    skippedWhileOpen += segment.skippedWhileOpen;
    skippedMinimumSize += segment.skippedMinimumSize;
    incompleteAt = segment.incompleteAt;
    if (incompleteAt === undefined) break;
    tradeInterruptions.push({ tradeId: segment.trades.at(-1)!.id, at: incompleteAt });
    segmentFrom = incompleteAt;
  } while (incompleteAt < last);

  const trades = kept.map(trade => ({ ...trade, costs: estimateRetestCosts(trade, funding) }));
  const missingDydxHours = (through - from) / HOUR - rows.filter(row => {
    const at = Date.parse(row.timestamp);
    return at >= from && at < through;
  }).length;
  return {
    trades, candles: greenRetestCandles(rows, through),
    summary: {
      market, strategy: 'combo', modes: [...modes], from, through, incompleteAt,
      historyCoverage: 'archive-only', candidateCount: signals.length, tradeCount: trades.length,
      riskBudgetUsd: sizing ? budget! : GREEN_RETEST_RISK_USD, ...(sizing && { sizingScenario: sizing.scenario }),
      skipped, skippedWhileOpen, skippedMinimumSize, missingDydxHours, tradeInterruptions,
      costModel: { takerFeeRate: DYDX_RETEST_TAKER_RATE, fundingThrough: funding.lastHour,
        partialFundingTrades: trades.filter(trade => (trade.costs?.missingFundingHours ?? 0) > 0).length }
    }
  };
}
