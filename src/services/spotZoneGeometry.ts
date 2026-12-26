import fs from 'fs';
import path from 'path';
import { readGapArchiveMonth } from './replicaGapArchive';
import { purpleLineSetupForMarket } from './purpleLineSetup';

const H = 3600;
type Box = [number, number, number, number];

// Geometry only, in seconds from first available close to exclusive end.
// A missing hour is never bridged, and the active chart always owns the overlap.
export async function readSpotZoneGeometry(market: string, directory: string, now: number) {
  const setup = purpleLineSetupForMarket(market);
  if (!setup || !['BTC-USD', 'ETH-USD', 'ZEC-USD', 'LINK-USD', 'TRX-USD', 'AVAX-USD', 'DOGE-USD'].includes(market)) return;
  const { symbol, priceStepUsd, modelVersion, asset } = setup;
  const name = path.join(process.cwd(), 'research-data', asset.toLowerCase() + '-zone-gaps.json');
  const data = JSON.parse(await fs.promises.readFile(name, 'utf8'));
  const hour = Math.floor(now / 3600000) * H;
  const earliest = hour - 12000 * H;
  if (data.version !== 1 || data.market !== market || data.symbol !== symbol || data.modelVersion !== modelVersion ||
      data.venue !== 'Binance Spot' || data.warmup !== 8760 || data.accuracy !== 'causal-model-replay' ||
      data.priceStepUsd !== priceStepUsd || !Number.isSafeInteger(data.from) || data.from % H ||
      !Number.isSafeInteger(data.until) || data.until % H || data.until <= data.from || !Array.isArray(data.runs)) {
    throw new Error('Invalid Zone geometry source.');
  }
  const boxes: Box[] = [];
  function add(from: number, to: number, low: number | null, high: number | null) {
    if (low === null && high === null) return;
    if (!Number.isFinite(low) || !Number.isFinite(high) || !(low! > 0 && high! > low!)) throw new Error('Invalid Zone edges.');
    const start = Math.max(earliest, from), end = Math.min(hour, to);
    if (end <= start) return;
    const prev = boxes.at(-1);
    if (prev && prev[1] === start && prev[2] === low && prev[3] === high) prev[1] = end;
    else boxes.push([start, end, low!, high!]);
  }
  let cursor = data.from;
  for (const [hours, low, high] of data.runs) {
    if (!Number.isSafeInteger(hours) || hours <= 0 || hours > 12081) throw new Error('Invalid Zone run.');
    add(cursor + H, cursor + (hours + 1) * H, low, high);
    cursor += hours * H;
  }
  if (cursor !== data.until) throw new Error('Incomplete Zone geometry.');

  // When the newest 500 chart frames roll off, extend from verified first-seen
  // snapshots month by month. Never call Binance or start a collector here.
  const identity = { market, symbol, modelVersion, accuracy: 'causal-model-snapshot' as const };
  let archiveError = false;
  const month = new Date(Math.max(earliest - H, cursor) * 1000);
  month.setUTCDate(1);
  month.setUTCHours(0, 0, 0, 0);
  while (month.getTime() < now && cursor < hour - 480 * H) {
    const key = month.toISOString().slice(0, 7);
    const rows: Array<[number, number | null, number | null]> = [];
    try {
      await readGapArchiveMonth(directory, identity, key, row => {
        if (row.kind !== 'first-seen') return;
        const t = Date.parse(row.candleStartedAt) / 1000;
        if (!row.candleStartedAt.startsWith(key + '-')) throw new Error('Wrong gap month.');
        if (t >= cursor && t < hour) rows.push([t, row.gap?.left ?? null, row.gap?.right ?? null]);
      });
    } catch { archiveError = true; rows.length = 0; }
    for (const [t, low, high] of rows.sort((a, b) => a[0] - b[0])) add(t + H, t + 2 * H, low, high);
    month.setUTCMonth(month.getUTCMonth() + 1);
  }
  return { symbol, modelVersion, venue: data.venue, boxes, archiveError };
}
