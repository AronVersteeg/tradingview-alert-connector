import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { PURPLE_LINE_SETUPS, type PurpleLineMarket } from '../services/purpleLineSetup';
import type { GreenHistoryArchive, PurpleHistory } from './greenRetestHistory';

const HOUR = 3_600_000;
export type TrackingExtension = {
  version: 1;
  market: PurpleLineMarket;
  model: string;
  baseThrough: number;
  through: number;
  dydx: GreenHistoryArchive['dydx'];
  greens: GreenHistoryArchive['greens'];
  yellows: GreenHistoryArchive['yellows'];
  purple: PurpleHistory['entries'];
  atr: [number, number][];
  fundingFrom: number;
  funding: (number | null)[];
};
export type TrackingArchive = TrackingExtension & { revision: string };

// Each verified suffix is published as one atomic file. Eligibility may only
// consider immutable shipped archives, and must independently validate overlap and continuity.
export function readTrackingArchive(market: PurpleLineMarket, shippedOnly = false): TrackingArchive | undefined {
  return readArchive(market, (shippedOnly ? ['research-data/tracking'] : ['data/verified-retest', 'research-data/tracking']).map(dir => ({ dir, suffix: '.json' })));
}

export function readZoneRetestTrackingArchive(market: PurpleLineMarket) {
  return readArchive(market, [{ dir: 'research-data/retest-zones', suffix: '.tracking.json' }]);
}

function readArchive(market: PurpleLineMarket, paths: { dir: string; suffix: string }[]): TrackingArchive | undefined {
  const asset = PURPLE_LINE_SETUPS[market].asset.toLowerCase();
  let latest: TrackingArchive | undefined;
  for (const { dir, suffix } of paths) {
    const file = path.resolve(__dirname, '../..', dir, asset + suffix);
    try {
      if (fs.statSync(file).size > 4 * 1024 * 1024) throw new Error('tracking archive too large');
      const raw = fs.readFileSync(file, 'utf8');
      const tail = JSON.parse(raw) as TrackingExtension;
      const onHour = (n: number) => Number.isSafeInteger(n) && n > 0 && n % HOUR === 0;
      if (tail.version !== 1 || tail.market !== market || tail.model !== PURPLE_LINE_SETUPS[market].modelVersion ||
          ![tail.baseThrough, tail.through, tail.fundingFrom].every(onHour) || tail.through > Date.now() ||
          tail.through <= tail.baseThrough || tail.fundingFrom > tail.baseThrough ||
          !Array.isArray(tail.dydx) || tail.dydx.length !== (tail.through - tail.baseThrough) / HOUR ||
          !Array.isArray(tail.funding) || tail.funding.length !== (tail.through - tail.fundingFrom) / HOUR ||
          ![tail.greens, tail.yellows, tail.purple, tail.atr].every(events => Array.isArray(events) &&
            events.every(([at]) => onHour(at) && at > tail.baseThrough && at <= tail.through))) {
        throw new Error('invalid tracking metadata');
      }
      if (!latest || tail.through > latest.through) {
        latest = { ...tail, revision: createHash('sha256').update(raw).digest('hex').slice(0, 20) };
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') console.warn(`${market} tracking archive invalid: ${(error as Error).message}`);
    }
  }
  return latest;
}
