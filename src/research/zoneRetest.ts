import { isOptionalZoneMarket } from '../services/paperMarkets';
import fs from 'node:fs';
import path from 'node:path';
import { PURPLE_LINE_SETUPS, type PurpleLineMarket } from '../services/purpleLineSetup';
import { readDashboardRetestHistory } from './greenRetestHistory';
import { readZoneRetestTrackingArchive } from './retestTrackingArchive';
import { resolveTrackingReplay, type TrackingReplay } from './retestTracking';

const HOUR = 3_600_000;
type PhaseRow = [number, 0 | 1, 'long' | 'short', number];
export type ZoneRetestArchive = { version: 1; market: PurpleLineMarket; model: string; from: number; through: number; phases: PhaseRow[] };
const cache = new Map<PurpleLineMarket, ZoneRetestArchive>();
export function readZoneRetestArchive(market: PurpleLineMarket): ZoneRetestArchive {
  const prior = cache.get(market);
  if (prior) return prior;
  const setup = PURPLE_LINE_SETUPS[market];
  const file = path.resolve(__dirname, '../..', 'research-data/retest-zones', setup.asset.toLowerCase() + '.json');
  if (fs.statSync(file).size > 256 * 1024) throw new Error('Zone snapshot too large.');
  const z = JSON.parse(fs.readFileSync(file, 'utf8')) as ZoneRetestArchive;
  const onHour = (n: number) => Number.isSafeInteger(n) && n > 0 && n % HOUR === 0;
  if (z.version !== 1 || z.market !== market || z.model !== setup.modelVersion || !onHour(z.from) ||
      !onHour(z.through) || z.through <= z.from || z.through > Date.now() || !Array.isArray(z.phases) ||
      z.phases.some(([at, phase, direction, price], i) => !onHour(at) || at <= (i ? z.phases[i-1][0] : z.from) ||
        at >= z.through || (phase !== 0 && phase !== 1) || !['long', 'short'].includes(direction) ||
        !Number.isFinite(price) || price <= 0)) throw new Error('Invalid Zone snapshot.');
  cache.set(market, z);
  return z;
}

// The verified Spot phases and dYdX series must end at the same hour.
// This snapshot is research-only: never use it for production order eligibility.
export function readZoneRetestTracking(market: PurpleLineMarket, z: ZoneRetestArchive): TrackingReplay {
  // Paper imports already cover the entire verified period, without a separate tail.
  const tail = isOptionalZoneMarket(market) ? undefined : readZoneRetestTrackingArchive(market);
  if (!isOptionalZoneMarket(market) && tail?.through !== z.through) throw new Error('Zone and dYdX snapshot coverage diverge.');
  const read = (mode: 'green' | 'purple' | 'atr' | 'atr-purple') => {
    const data = readDashboardRetestHistory(market, mode, tail);
    if (!data || data.context.from !== z.from || data.context.through !== z.through) throw new Error('Spot signals not aligned.');
    return data;
  };
  return resolveTrackingReplay({ green: read('green'), purple: read('purple'), atr: read('atr'), 'atr-purple': read('atr-purple') },
    undefined, tail, true);
}
