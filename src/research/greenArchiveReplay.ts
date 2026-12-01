import { IncrementalReplicaReplay, type SpotCandle } from '../services/openLiquidityV2Replica';
import { PURPLE_LINE_SETUPS, type PurpleLineMarket } from '../services/purpleLineSetup';
import { greenRetestSignals } from './greenRetest';
import { GREEN_HISTORY_WARMUP_HOURS, type GreenHistoryArchive } from './greenRetestHistory';

const HOUR = 3_600_000;

export async function reconstructArchiveEvents(market: PurpleLineMarket, baseline: SpotCandle[],
  candles: SpotCandle[], onProgress?: (through: number) => void) {
  const { priceStepUsd, modelVersion, symbol } = PURPLE_LINE_SETUPS[market];
  const replay = await IncrementalReplicaReplay.create(baseline, {
    frameLimit: 2, priceStepUsd, modelVersion, cohortWindowHours: GREEN_HISTORY_WARMUP_HOURS
  });
  const greens: GreenHistoryArchive['greens'] = [];
  const yellows: GreenHistoryArchive['yellows'] = [];
  for (const [i, candle] of candles.entries()) {
    const closedAt = candle.timestampMs + HOUR;
    replay.append(candle, new Date(closedAt).toISOString());
    const [previous, next] = replay.snapshots;
    const result = greenRetestSignals(market, {
      modelVersion, quality: { causalModel: true, priceStepUsd },
      source: { market, sourceStatuses: [{ name: `Binance Spot ${symbol} 1H`, ok: true }] },
      frames: [previous, next].map(frame => ({ t: frame.effectiveAt.slice(0, 19).replace('T', ' '),
        startedAtMs: Date.parse(frame.effectiveAt), close: frame.close, price: frame.referencePrice })),
      gaps: [previous.gap, next.gap], zoneSeed: previous.zoneSeed, zoneDeltas: [[], next.zoneDeltas]
    }, closedAt);
    greens.push(...result.signals.map((signal): GreenHistoryArchive['greens'][number] =>
      [signal.closedAt * 1000, signal.direction, signal.edge, signal.close]));
    yellows.push(...result.yellows.map((row): GreenHistoryArchive['yellows'][number] => [row.at, row.direction]));
    if ((i + 1) % 2000 === 0) onProgress?.(closedAt);
  }
  return { greens, yellows };
}

export function serializeGreenHistory({ dydx, greens, yellows, ...metadata }: GreenHistoryArchive): string {
  const records = (key: string, rows: unknown[]) =>
    `  ${JSON.stringify(key)}: [\n${rows.map(row => `    ${JSON.stringify(row)}`).join(',\n')}\n  ]`;
  const header = JSON.stringify(metadata, null, 2).slice(0, -2);
  return `${header},\n${records('dydx', dydx)},\n${records('greens', greens)},\n${records('yellows', yellows)}\n}\n`;
}
