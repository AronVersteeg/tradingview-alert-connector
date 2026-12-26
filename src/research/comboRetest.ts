import { parseEntryModes, type AutomaticEntryMode } from '../services/entryModeSelection';
import { filterGreenContinuation } from '../services/greenContinuationRule';
import type { PurpleLineMarket } from '../services/purpleLineSetup';
import { GREEN_RETEST_RISK_USD, greenRetestCandles, simulateGreenRetest } from './greenRetest';
import { readDashboardRetestHistory } from './greenRetestHistory';
import { DYDX_RETEST_TAKER_RATE, estimateRetestCosts, readRetestFunding } from './retestCosts';
import type { retestSizing } from './retestSizing';
import type { TrackingReplay } from './retestTracking';
import type { ZoneRetestArchive } from './zoneRetest';

const HOUR = 3_600_000;
// Match the dashboard-calibrated Excel snapshot without changing live parameters.
const stopParameters = { window: 2, lookback: 72, bufferPct: .001, minDistancePct: .0025, maxDistancePct: .30 };
type Trade = ReturnType<typeof simulateGreenRetest>['trades'][number];

export function parseComboRetestModes(value: unknown, minimum = 2): AutomaticEntryMode[] | undefined {
  if (typeof value !== 'string' || value.length > 100) return;
  const parsed = parseEntryModes(value);
  if (parsed.valid && parsed.modes.length >= minimum && parsed.modes.length === value.split(',').length) return parsed.modes;
}

export function buildComboRetest(market: PurpleLineMarket, modes: readonly AutomaticEntryMode[],
  sizing?: ReturnType<typeof retestSizing>, tracked?: TrackingReplay, zone?: ZoneRetestArchive) {
  const green = tracked?.series.green ?? readDashboardRetestHistory(market, 'green');
  const purple = tracked?.series.purple ?? readDashboardRetestHistory(market, 'purple');
  const atr = tracked?.series.atr ?? readDashboardRetestHistory(market, 'atr');
  const atrPurple = tracked?.series['atr-purple'] ?? readDashboardRetestHistory(market, 'atr-purple');
  const funding = readRetestFunding(market, tracked?.tail);
  if (!green || !purple || !atr || !atrPurple || !funding) throw new Error('Combination archive unavailable.');

  const { rows, context } = green;
  const { from, through } = context;
  const byMode = {
    green: new Map(filterGreenContinuation(context.signals, purple.context.signals).map(signal => [signal.closedAt, signal])),
    purple: new Map(purple.context.signals.map(signal => [signal.closedAt, signal])),
    atr: new Map(filterGreenContinuation(atr.context.signals, purple.context.signals).map(signal => [signal.closedAt, signal])),
    'atr-purple': new Map(atrPurple.context.signals.map(signal => [signal.closedAt, signal]))
  };
  const phaseByAt = zone && new Map(zone.phases.map(row => [row[0], row]));
  const candidateModes = zone ? (['green', 'purple', 'atr', 'atr-purple'] as const) : modes;
  const candidateCloses = [...new Set(candidateModes.flatMap(mode =>
    [...byMode[mode === 'atr-purple-plus' ? 'purple' : mode].keys()]))]
    .filter(at => at * 1000 > from && at * 1000 < through).sort((a, b) => a - b);
  const signals = candidateCloses.map(at => byMode.purple.get(at) ?? byMode.green.get(at) ?? byMode.atr.get(at)!);
  if (zone && (zone.market !== market || zone.from !== from || zone.through !== through ||
    signals.length !== phaseByAt!.size || signals.some(s => {
      const p = phaseByAt!.get(s.closedAt * 1000);
      return !p || p[2] !== s.direction || p[3] !== s.close;
    }))) throw new Error('Unverified Zone history.');
  const last = Date.parse(rows.at(-1)!.timestamp);
  const tradeInterruptions: { tradeId: string; at: number }[] = [];
  const archive = { ...context, signals };
  const kept: (Trade & { entryMode: AutomaticEntryMode; entryPhase?: 'impulse' | 'correction' })[] = [];
  const skippedSignals = new Map<number, { signalAt: number; direction: string; reason: string }>();
  let segmentFrom = from, incompleteAt: number | undefined, skipped = 0, skippedWhileOpen = 0, skippedMinimumSize = 0;
  do {
    let parent: Trade | undefined, consumed = false, picked: AutomaticEntryMode | undefined;
    const entered = new Map<string, AutomaticEntryMode>();
    const segment = simulateGreenRetest(rows, { ...archive, from: segmentFrom }, {
      ...sizing?.policy,
      stopParameters: sizing ? sizing.policy.stopParameters : stopParameters,
      onSkip(signal, reason) {
        const signalAt = signal.time * 1000;
        if (signalAt >= through - 7 * 24 * HOUR) skippedSignals.set(signalAt, { signalAt, direction: signal.direction, reason });
      },
      selectEntry(signal) {
        const { closedAt, direction } = signal;
        const order: readonly AutomaticEntryMode[] = zone && phaseByAt!.get(closedAt * 1000)![1] === 0
          ? ['atr-purple', 'purple'] : modes;
        picked = order.find(mode => mode !== 'atr-purple-plus' ? byMode[mode].has(closedAt) :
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
    kept.push(...segment.trades.map(trade => ({ ...trade, entryMode: entered.get(trade.id)!,
      ...(zone && { entryPhase: phaseByAt!.get(trade.openedAt)?.[1] === 1 ? 'impulse' as const : 'correction' as const }) })));
    skipped += segment.skipped;
    skippedWhileOpen += segment.skippedWhileOpen;
    skippedMinimumSize += segment.skippedMinimumSize;
    incompleteAt = segment.incompleteAt;
    if (incompleteAt === undefined) break;
    tradeInterruptions.push({ tradeId: segment.trades.at(-1)!.id, at: incompleteAt });
    segmentFrom = incompleteAt;
  } while (incompleteAt < last && incompleteAt < (tracked?.tracking.archivedThrough ?? through));

  const trades = kept.map(trade => ({ ...trade, costs: estimateRetestCosts(trade, funding) }));
  const missingDydxHours = (through - from) / HOUR - rows.filter(row => {
    const at = Date.parse(row.timestamp);
    return at >= from && at < through;
  }).length;
  const pendingSignals = !zone && tracked?.tracking.spotThrough === through && incompleteAt === undefined
    ? [...new Set(modes.flatMap(mode => mode === 'atr-purple-plus' ? [] : byMode[mode].get(through / 1000) ?? []))]
      .map(({ time, closedAt, direction, close }) => ({ time, closedAt, direction, close })).slice(0, 1)
    : [];
  return {
    trades, candles: greenRetestCandles(rows, through),
    summary: {
      market, strategy: zone ? 'zone' : 'combo', modes: [...modes], from, through, incompleteAt,
      ...(zone && { zone: { correctionModes: ['atr-purple', 'purple'], verifiedThrough: through } }),
      historyCoverage: tracked?.tracking.historyCoverage ?? 'archive-only', tracking: tracked?.tracking,
      pendingSignals, skippedSignals: [...skippedSignals.values()], candidateCount: signals.length, tradeCount: trades.length,
      riskBudgetUsd: sizing?.riskBudgetUsd ?? GREEN_RETEST_RISK_USD, ...(sizing && { sizingScenario: sizing.scenario }),
      skipped, skippedWhileOpen, skippedMinimumSize, missingDydxHours, tradeInterruptions,
      costModel: { takerFeeRate: DYDX_RETEST_TAKER_RATE, fundingThrough: funding.lastHour,
        partialFundingTrades: trades.filter(trade => (trade.costs?.missingFundingHours ?? 0) > 0).length }
    }
  };
}
