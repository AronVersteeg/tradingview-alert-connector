import { fetchDydxHourlyCandlesForMarket } from '../services/decentraderGapMonitor';
import type { PurpleLineMarket } from '../services/purpleLineSetup';
import { readRecentContinuation } from './greenContinuation';
import { retestFractalRows, type RetestPolicy, type RetestSignal, type RetestSkip } from './greenRetest';
import { buildAtrPurplePlusWithHistory, buildGreenRetestWithHistory, extendRetestHistory, readDashboardRetestHistory, recentAtrRetest, retestOverlapMatches,
  type RetestMode, type RetestSeries } from './greenRetestHistory';
import { filterGreenContinuation } from '../services/greenContinuationRule';
import { readTrackingArchive, type TrackingArchive } from './retestTrackingArchive';
import { readRetestFunding } from './retestCosts';
import { purpleFlexSeries } from './purpleFlex';

const HOUR = 3_600_000;
const modes = ['green', 'purple', 'atr', 'atr-purple'] as const;
type Series = Record<RetestMode, RetestSeries>;
type CoverageIssue = 'spot-unavailable' | 'overlap-unverified' | 'dydx-incomplete' | 'archive-snapshot';
export type TrackingReplay = ReturnType<typeof resolveTrackingReplay>;

export function resolveTrackingReplay(archive: Series, recent?: Series, tail?: TrackingArchive, archivedOnly = false) {
  const archivedThrough = archive.green.context.through;
  const spotThrough = recent?.green.context.through;
  let issue: CoverageIssue | undefined = archivedOnly ? 'archive-snapshot' : recent ? undefined : 'spot-unavailable';
  let series = archive;
  if (recent && spotThrough! > archivedThrough) {
    const extended = modes.map(mode => extendRetestHistory(archive[mode], recent[mode]));
    if (extended.some(row => !row)) issue = modes.every(mode => retestOverlapMatches(archive[mode].context, recent[mode].context))
      ? 'dydx-incomplete' : 'overlap-unverified';
    else {
      // All modes start from the same verified cut. Never let a provider gap
      // advance one view further than another.
      const through = extended[0]!.context.through;
      if (extended.some(row => row!.context.through !== through)) throw new Error('Divergent replay coverage.');
      series = Object.fromEntries(modes.map((mode, i) => [mode, { ...extended[i]!, rows: extended[0]!.rows }])) as Series;
      if (through < spotThrough!) issue = 'dydx-incomplete';
    }
  }
  const verifiedThrough = series.green.context.through;
  const tracking = { archiveRevision: tail?.revision ?? 'bundled-baseline', archivedThrough, spotThrough, verifiedThrough, issue,
    historyCoverage: verifiedThrough > archivedThrough ? 'archive-plus-recent' as const : 'archive-only' as const };
  return { series, tracking, tail, observedGreen: recent?.green.context, observedPurple: recent?.purple.context };
}

export function readTrackingBaseline(market: PurpleLineMarket) {
  const tail = readTrackingArchive(market);
  const read = (extension?: TrackingArchive) => Object.fromEntries(modes.map(mode => {
    const row = readDashboardRetestHistory(market, mode, extension);
    if (!row) throw new Error(`${market} ${mode} archive unavailable.`);
    return [mode, row];
  })) as Series;
  try {
    if (tail) readRetestFunding(market, tail);
    return { archive: read(tail), tail };
  }
  catch (error) {
    if (!tail) throw error;
    console.warn(`${market} tracking archive rejected:`, (error as Error).message);
    return { archive: read(), tail: undefined };
  }
}

type Loader = () => Promise<any> | undefined;
let completed: { key: string; until: number; value: TrackingReplay } | undefined;
const pending = new Map<string, Promise<TrackingReplay>>();

export async function readTrackingReplay(market: PurpleLineMarket, loadPayload: Loader, archivedOnly = false) {
  const key = `${market}|${archivedOnly ? 'archive' : 'recent'}`;
  if (completed?.key === key && completed.until > Date.now()) return completed.value;
  const active = pending.get(key);
  if (active) return active;
  if (pending.size >= 2) throw new Error('Tracking source is busy.');
  const request = (async () => {
    const { archive, tail } = readTrackingBaseline(market);
    if (archivedOnly) return resolveTrackingReplay(archive, undefined, tail, true);
    let fresh: Series | undefined;
    let observed: Awaited<ReturnType<typeof readRecentContinuation>> | undefined;
    try {
      const payload = await loadPayload();
      if (!payload) throw new Error('Spot replica unavailable.');
      const now = Date.now();
      observed = await readRecentContinuation(market, payload, now);
      if (observed.green.through > archive.green.context.through) {
        const rows = retestFractalRows(market, await fetchDydxHourlyCandlesForMarket(market), now);
        const green = { context: observed.green, rows }, purple = { context: observed.purple, rows };
        fresh = { green, purple, atr: recentAtrRetest(green, payload.frames), 'atr-purple': recentAtrRetest(purple, payload.frames) };
      }
    } catch (error) {
      console.warn(`${market} recent Retest sources unavailable:`, (error as Error).message);
    }
    const replay = resolveTrackingReplay(archive, fresh, tail);
    if (observed && !fresh) {
      replay.observedGreen = observed.green;
      replay.observedPurple = observed.purple;
      replay.tracking.spotThrough = observed.green.through;
      replay.tracking.issue = observed.green.through <= replay.tracking.archivedThrough ? undefined : 'dydx-incomplete';
    }
    return replay;
  })().then(value => {
    completed = { key, value, until: Date.now() + 30_000 };
    return value;
  }).finally(() => { pending.delete(key); });
  pending.set(key, request);
  return request;
}

export const expectedClosedThrough = (now = Date.now()) => Math.floor(now / HOUR) * HOUR;

// Filter before position occupancy, sizing and trailing. Never mutate the shared Purple replay.
export async function buildPurpleFlexRetest(source: TrackingReplay, sizing?: RetestPolicy) {
  const purple = await purpleFlexSeries(source.series.purple);
  const replay = buildTrackedSingleRetest({ ...source, series: { ...source.series, purple } }, 'purple', sizing);
  return { ...replay, result: { ...replay.result, strategy: 'purple-flex' as const } };
}

export function buildTrackedSingleRetest(source: TrackingReplay, mode: RetestMode | 'atr-purple-plus', sizing?: RetestPolicy) {
  const { series, tracking, tail } = source;
  const skipped = new Map<number, { signalAt: number; direction: string; reason: RetestSkip }>();
  const since = tracking.verifiedThrough - 7 * 24 * HOUR;
  const policy = { ...sizing, onSkip(signal: RetestSignal, reason: RetestSkip) {
    if (signal.time * 1000 >= since) skipped.set(signal.time, { signalAt: signal.time * 1000, direction: signal.direction, reason });
  } };
  const result = mode === 'atr-purple-plus'
    ? buildAtrPurplePlusWithHistory(series.purple, series['atr-purple'], undefined, undefined, policy)
    : buildGreenRetestWithHistory(series[mode], undefined, mode, { archive: series.purple.context }, tracking.archivedThrough, policy);
  let awaiting: RetestSignal[] = [];
  if (mode !== 'atr-purple-plus' && tracking.spotThrough === tracking.verifiedThrough && result.incompleteAt === undefined) {
    awaiting = series[mode].context.signals.filter(signal => signal.closedAt * 1000 === tracking.verifiedThrough);
    if (mode === 'green' || mode === 'atr') awaiting = filterGreenContinuation(awaiting, series.purple.context.signals);
    if (result.trades.at(-1)?.status === 'OPEN') {
      for (const signal of awaiting) skipped.set(signal.time, { signalAt: signal.time * 1000,
        direction: signal.direction, reason: 'position-already-open' });
      awaiting = [];
    }
  }
  return { result, tracking, tail, awaiting, skippedSignals: [...skipped.values()] };
}
