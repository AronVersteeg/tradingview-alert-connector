import fs from 'node:fs/promises';
import path from 'node:path';
import axios from 'axios';
import type { SpotCandle } from '../src/services/openLiquidityV2Replica';
import type { DydxRsiCandle } from '../src/services/decentraderGapMonitor';
import { purpleLineSetupForMarket, type PurpleLineMarket } from '../src/services/purpleLineSetup';
import { retestFractalRows } from '../src/research/greenRetest';
import { reconstructArchiveEvents, serializeGreenHistory } from '../src/research/greenArchiveReplay';
import { GREEN_HISTORY_VERSION, GREEN_HISTORY_WARMUP_HOURS, MAX_GREEN_HISTORY_HOURS, decodeGreenHistory, greenHistoryPath,
  type GreenHistoryArchive } from '../src/research/greenRetestHistory';

const HOUR = 3_600_000;
const market = (process.argv[2] || 'BTC-USD').toUpperCase() as PurpleLineMarket;
const from = Date.parse(process.argv[3] || '2025-01-01T00:00:00Z');
const observedAt = Date.now();
const through = process.argv[4] ? Date.parse(process.argv[4]) : Math.floor(observedAt / HOUR) * HOUR - HOUR;
const iso = (ms: number) => new Date(ms).toISOString();
const pause = () => new Promise(resolve => setTimeout(resolve, 250));

async function fetchPages<T>(start: number, page: (start: number, end: number, count: number) => Promise<T[]>): Promise<T[]> {
  const rows: T[] = [];
  for (let at = start; at < through;) {
    const end = Math.min(at + 750 * HOUR, through);
    const result = await page(at, end, (end - at) / HOUR);
    rows.push(...result);
    console.log(`${market} ${iso(at)} to ${iso(end)}: ${result.length} candles`);
    at = end;
    await pause();
  }
  return rows;
}

async function main() {
  const setup = purpleLineSetupForMarket(market);
  if (!setup) throw new Error('Expected a supported Spot chart market.');
  if (![from, through].every(ms => Number.isSafeInteger(ms) && ms > 0 && ms % HOUR === 0) ||
      through <= from + HOUR || through > observedAt || through - from > (MAX_GREEN_HISTORY_HOURS - 1000) * HOUR) throw new Error('Invalid archive range.');
  const warmupFrom = from - GREEN_HISTORY_WARMUP_HOURS * HOUR;
  const sourceFile = process.argv[5];
  const cache = sourceFile ? JSON.parse(await fs.readFile(sourceFile, 'utf8')) : undefined;
  if (cache && (cache.ticker !== market || cache.symbol !== setup.symbol || cache.through < through)) throw new Error('Wrong cached market or time range.');
  const spot: SpotCandle[] = cache ? cache.spot.filter(([at]: number[]) => at >= warmupFrom && at < through)
    .map(([timestampMs, closeTimeMs, open, high, low, close]: number[]): SpotCandle => ({ timestampMs, closeTimeMs, open, high, low, close }))
    : await fetchPages<SpotCandle>(warmupFrom, async (start, end, limit) => {
    const { data } = await axios.get<unknown[][]>('https://data-api.binance.vision/api/v3/klines', { timeout: 25_000,
      params: { symbol: setup.symbol, interval: '1h', startTime: start, endTime: end - 1, limit } });
    return data.map(([t, o, h, l, c, , endTime]) => ({ timestampMs: Number(t), closeTimeMs: Number(endTime),
      open: Number(o), high: Number(h), low: Number(l), close: Number(c) }));
  });
  if (spot.length !== (through - warmupFrom) / HOUR || spot.some((candle, i) =>
    candle.timestampMs !== warmupFrom + i * HOUR || candle.closeTimeMs !== candle.timestampMs + HOUR - 1 ||
    ![candle.open, candle.high, candle.low, candle.close].every(price => Number.isFinite(price) && price > 0) ||
    candle.high < Math.max(candle.open, candle.close) || candle.low > Math.min(candle.open, candle.close))) {
    throw new Error('Binance Spot source has missing or invalid hours.');
  }
  const dydxFrom = from - 1000 * HOUR;
  const sourceDydx: (DydxRsiCandle & { ticker?: string })[] = cache ? cache.dydx.filter(([at]: string[]) => Date.parse(at) >= dydxFrom && Date.parse(at) < through)
    .map(([startedAt, open, high, low, close, trades, orderbookMidPriceOpen, orderbookMidPriceClose]: string[]) =>
      ({ startedAt, open, high, low, close, trades, orderbookMidPriceOpen, orderbookMidPriceClose, ticker: market, resolution: '1HOUR' }))
    : await fetchPages<DydxRsiCandle>(dydxFrom, async (start, end, limit) => {
    const { data } = await axios.get<{ candles: (DydxRsiCandle & { ticker: string })[] }>(
      `https://indexer.dydx.trade/v4/candles/perpetualMarkets/${market}`, { timeout: 25_000,
        params: { resolution: '1HOUR', fromISO: iso(start), toISO: iso(end), limit } });
    return data.candles.filter(row => row.ticker === market && row.resolution === '1HOUR' &&
      Date.parse(row.startedAt) >= start && Date.parse(row.startedAt) < end);
  });
  const rows = retestFractalRows(market, sourceDydx, through);
  const dydxHours = new Map(rows.map(row => [Date.parse(row.timestamp), row]));
  if (rows.length !== dydxHours.size) throw new Error('Duplicate dYdX hours.');
  const dydx: GreenHistoryArchive['dydx'] = [];
  for (let at = dydxFrom; at < through; at += HOUR) {
    const row = dydxHours.get(at);
    if (!row) console.warn(`Missing dYdX hour (left blank): ${iso(at)}`);
    dydx.push(row ? [row.openRef, row.highRef, row.lowRef, row.closeRef] : null);
  }

  const baseline = GREEN_HISTORY_WARMUP_HOURS + 1;
  const { greens, yellows } = await reconstructArchiveEvents(market, spot.slice(0, baseline), spot.slice(baseline),
    at => console.log(`Replica reconstructed through ${iso(at)}`));
  const archive: GreenHistoryArchive = { market, version: GREEN_HISTORY_VERSION, model: setup.modelVersion,
    priceStepUsd: setup.priceStepUsd, cohortWindowHours: GREEN_HISTORY_WARMUP_HOURS, from, through, dydxFrom, dydx, greens, yellows };
  decodeGreenHistory(market, archive);
  const output = greenHistoryPath(market);
  await fs.mkdir(path.dirname(output), { recursive: true });
  await fs.writeFile(output, serializeGreenHistory(archive));
  console.log(`Wrote ${rows.length} dYdX candles, ${greens.length} Green candidates and ${yellows.length} Yellows: ${output}`);
}

main().catch(error => { console.error(`${market} Green history build failed:`, error.message); process.exitCode = 1; });
