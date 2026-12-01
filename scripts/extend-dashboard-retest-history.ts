import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import path from 'node:path';
import { buildDailyFractalHistory, latestExpectedFractalClose } from '../src/services/binanceDailyFractalHistory';
import type { SpotCandle } from '../src/services/openLiquidityV2Replica';
import { PURPLE_LINE_SETUPS, type PurpleLineMarket } from '../src/services/purpleLineSetup';
import { reconstructArchiveEvents, serializeGreenHistory } from '../src/research/greenArchiveReplay';
import { retestFractalRows } from '../src/research/greenRetest';
import { atrHistoryPath, decodeAtrHistory, decodeGreenHistory, decodePurpleHistory, GREEN_HISTORY_WARMUP_HOURS,
  greenHistoryPath, purpleHistoryPath, type GreenHistoryArchive, type PurpleHistory } from '../src/research/greenRetestHistory';
import { purpleRetestContext } from '../src/research/purpleRetest';
import { priorSpotAtr } from '../src/services/atrEntry';

const HOUR = 3_600_000;
const DAY = 24 * HOUR;
const MAINTENANCE_START = Date.UTC(2023, 2, 24, 11);
const MAINTENANCE_END = Date.UTC(2023, 2, 24, 14);
const OVERLAP_HOURS = 168;
const iso = (at: number) => new Date(at).toISOString();
const validPrice = (price: number) => Number.isFinite(price) && price > 0;
const isHour = (at: number) => Number.isSafeInteger(at) && at % HOUR === 0;

type Source = {
  ticker: string; symbol: string; listing: number;
  spot: [number, number, number, number, number, number][];
  daily: [number, number, string, string][];
  dydx: [string, string, string, string, string, number, string, string][];
};
type AtrHistory = { version: 1; market: PurpleLineMarket; model: string; from: number; through: number; ranges: [number, number][] };

const read = async <T>(file: string): Promise<T> => JSON.parse(await fs.readFile(file, 'utf8'));

async function extend(market: PurpleLineMarket, sourceDir: string, outputDir: string, reuseStaged: boolean) {
  const { asset, symbol } = PURPLE_LINE_SETUPS[market];
  const raw = await read<Source>(path.join(sourceDir, `${asset}.json`));
  assert(raw.ticker === market && raw.symbol === symbol, `Source market mismatch: ${market}`);
  const original = await read<GreenHistoryArchive>(greenHistoryPath(market));
  const oldPurple = await read<PurpleHistory>(purpleHistoryPath(market));
  const oldAtr = await read<AtrHistory>(atrHistoryPath(market));
  const previous = decodeGreenHistory(market, original);
  decodePurpleHistory(previous, oldPurple);
  decodeAtrHistory(previous, oldAtr, oldPurple);

  const spot: SpotCandle[] = raw.spot.map(([timestampMs, closeTimeMs, open, high, low, close]) =>
    ({ timestampMs, closeTimeMs, open, high, low, close }));
  const rawHours = raw.dydx.map(
    ([startedAt, open, high, low, close, trades, orderbookMidPriceOpen, orderbookMidPriceClose]) => ({
      ticker: market, resolution: '1HOUR', startedAt, open, high, low, close, trades, orderbookMidPriceOpen, orderbookMidPriceClose
    }));
  const previousNormalization = retestFractalRows(market, rawHours, original.through);
  const rows = retestFractalRows(market, rawHours.flatMap(row => {
    if (Date.parse(row.startedAt) >= original.from ||
        validPrice(Number(row.orderbookMidPriceOpen)) && validPrice(Number(row.orderbookMidPriceClose))) return [row];
    // Missing book mids are not zero-dollar prices. Before the published start,
    // allow the indexer's trade OHLC only if the exchange recorded a real trade.
    return Number(row.trades) > 0
      ? [{ ...row, orderbookMidPriceOpen: undefined, orderbookMidPriceClose: undefined }] : [];
  }), original.through);
  assert(spot.length && rows.length, `Empty source: ${market}`);
  const firstSpot = spot[0].timestampMs;
  const listed = firstSpot === raw.listing;
  const firstDydx = Date.parse(rows[0].timestamp);
  // Match the source-readiness rule used in the annual dYdX retests.
  const from = Math.max(firstDydx + 72 * HOUR, firstSpot + (listed ? 999 : GREEN_HISTORY_WARMUP_HOURS) * HOUR);
  const boundary = original.from + HOUR;
  const overlapThrough = Math.min(original.through, boundary + OVERLAP_HOURS * HOUR);
  assert(from < original.from, `No older source coverage: ${market}`);
  const byTime = new Map(rows.map(row => [Date.parse(row.timestamp), row]));
  const legacyByTime = new Map(previousNormalization.map(row => [Date.parse(row.timestamp), row]));
  assert.equal(byTime.size, rows.length, `Duplicate dYdX hours: ${market}`);
  const candleAt = (at: number, hours: typeof byTime = byTime): GreenHistoryArchive['dydx'][number] => {
    const row = hours.get(at);
    return row ? [row.openRef, row.highRef, row.lowRef, row.closeRef] : null;
  };
  const dydxFrom = Math.min(original.dydxFrom, Math.max(firstDydx, from - 1000 * HOUR));
  const dydx = Array.from({ length: (original.through - dydxFrom) / HOUR }, (_, i) => {
    const at = dydxFrom + i * HOUR;
    const published = original.dydx[(at - original.dydxFrom) / HOUR];
    if (at >= original.dydxFrom && at < overlapThrough) {
      assert.deepEqual(candleAt(at, legacyByTime), published, `${market} dYdX overlap mismatch at ${iso(at)}`);
    }
    return at < original.from ? published ?? candleAt(at) : published;
  });
  const stagePath = (target: string) => path.join(outputDir, path.basename(target));
  const write = (target: string, content: string) => fs.writeFile(stagePath(target), content);
  if (reuseStaged) {
    const staged = await read<GreenHistoryArchive>(stagePath(greenHistoryPath(market))).catch(error => {
      if (error.code !== 'ENOENT') throw error;
      return undefined;
    });
    if (staged?.from === from && staged.through === original.through) {
      const recent = (row: [number, ...unknown[]]) => row[0] > boundary;
      assert.deepEqual(staged.greens.filter(recent), original.greens);
      assert.deepEqual(staged.yellows.filter(recent), original.yellows);
      const checked = { ...staged, dydxFrom, dydx };
      const green = decodeGreenHistory(market, checked);
      const purple = await read<PurpleHistory>(stagePath(purpleHistoryPath(market)));
      const atr = await read<AtrHistory>(stagePath(atrHistoryPath(market)));
      assert.deepEqual(purple.entries.filter(recent), oldPurple.entries);
      assert.deepEqual(atr.ranges.filter(recent), oldAtr.ranges);
      decodeAtrHistory(green, atr, purple);
      await write(greenHistoryPath(market), serializeGreenHistory(checked));
      console.log(`${market}: reused verified Spot signals; dYdX archive revalidated from ${iso(from)}`);
      return;
    }
  }
  const warmupFrom = Math.max(firstSpot, from - GREEN_HISTORY_WARMUP_HOURS * HOUR);
  const input = spot.filter(candle => candle.timestampMs >= warmupFrom && candle.timestampMs < overlapThrough &&
    !(candle.timestampMs >= MAINTENANCE_START && candle.timestampMs < MAINTENANCE_END &&
      candle.timestampMs < from && candle.closeTimeMs !== candle.timestampMs + HOUR - 1));
  assert(input[0]?.timestampMs === warmupFrom && input.at(-1)?.timestampMs === overlapThrough - HOUR,
    `Incomplete Spot range: ${market}`);
  for (const [i, candle] of input.entries()) {
    const at = candle.timestampMs;
    assert(isHour(at) && candle.closeTimeMs === at + HOUR - 1 &&
      [candle.open, candle.high, candle.low, candle.close].every(validPrice) &&
      candle.low <= Math.min(candle.open, candle.close) && candle.high >= Math.max(candle.open, candle.close),
    `Invalid Spot candle: ${market} ${iso(at)}`);
    const before = input[i - 1]?.timestampMs;
    if (i && at !== before + HOUR) {
      // The confirmed 2023 Binance outage is only allowed in pre-signal warmup.
      assert(at === MAINTENANCE_END && before + HOUR >= MAINTENANCE_START && at <= from && at > before,
        `Unexpected Spot gap: ${market} ${iso(before)} -> ${iso(at)}`);
    }
  }
  console.log(`${market}: reconstructing ${iso(from)} through ${iso(overlapThrough)}`);
  const events = await reconstructArchiveEvents(market, input.filter(row => row.timestampMs <= from),
    input.filter(row => row.timestampMs > from), at => console.log(`${market}: ${iso(at)}`));
  const prefix = <T extends [number, ...unknown[]]>(rebuilt: T[], published: T[], key: string): T[] => {
    const overlap = (row: T) => row[0] > boundary && row[0] <= overlapThrough;
    assert.deepEqual(rebuilt.filter(overlap), published.filter(overlap), `${market} ${key}: overlap mismatch`);
    return [...rebuilt.filter(row => row[0] <= boundary), ...published];
  };
  const extended: GreenHistoryArchive = { ...original, from, dydxFrom, dydx,
    greens: prefix(events.greens, original.greens, 'Green'), yellows: prefix(events.yellows, original.yellows, 'Yellow') };
  const green = decodeGreenHistory(market, extended);

  const cutoff = latestExpectedFractalClose('1d', overlapThrough);
  const daily = raw.daily.filter(([at, end]) => at >= Math.floor(from / DAY) * DAY - 999 * DAY && end <= cutoff)
    .map(([openTime, closeTime, high, low]) => ({ openTime, closeTime, high, low }));
  assert(daily.length && daily.at(-1)?.closeTime === cutoff &&
    (daily[0].openTime <= Math.floor(from / DAY) * DAY - 997 * DAY ||
      daily[0].openTime === Math.floor(raw.listing / DAY) * DAY) &&
    daily.every((bar, i) => bar.closeTime === bar.openTime + DAY - 1 && validPrice(Number(bar.low)) &&
      validPrice(Number(bar.high)) && Number(bar.high) >= Number(bar.low) &&
      (!i || bar.openTime === daily[i - 1].openTime + DAY)), `Incomplete Spot Daily data: ${market}`);
  const checkedContext = { ...green.context, through: overlapThrough,
    signals: green.context.signals.filter(signal => signal.closedAt * 1000 <= overlapThrough) };
  const hourly = input.map(c => ({ ...c, time: c.timestampMs / 1000, closed: true }));
  const purple = purpleRetestContext(checkedContext, hourly, {
    symbol, market, venue: 'Binance Spot', interval: '1d', latestClosedCandleAt: iso(cutoff),
    records: buildDailyFractalHistory(daily, market)
  });
  const purpleArchive: PurpleHistory = { ...oldPurple, from, entries: prefix(
    purple.signals.map(signal => [signal.closedAt * 1000, signal.dailyLevels!]), oldPurple.entries, 'Purple') };
  decodePurpleHistory(green, purpleArchive);
  const bySpotHour = new Map(input.map(c => [c.timestampMs, { ...c, startedAtMs: c.timestampMs }]));
  const atrRanges = checkedContext.signals.map(({ time, close }): [number, number] => {
    const at = time * 1000;
    const atr = priorSpotAtr(bySpotHour, at);
    assert(atr !== undefined && bySpotHour.get(at)?.close === close, `${market}: unverified ATR at ${iso(at)}`);
    return [at + HOUR, atr];
  });
  const atrArchive: AtrHistory = { ...oldAtr, from, ranges: prefix(atrRanges, oldAtr.ranges, 'ATR') };
  decodeAtrHistory(green, atrArchive);
  decodeAtrHistory(green, atrArchive, purpleArchive);

  await Promise.all([
    write(greenHistoryPath(market), serializeGreenHistory(extended)),
    write(purpleHistoryPath(market), JSON.stringify(purpleArchive, null, 2) + '\n'),
    write(atrHistoryPath(market), JSON.stringify(atrArchive) + '\n')
  ]);
  console.log(`${market}: ${extended.greens.length} Green candidates, ${purpleArchive.entries.length} Purple, ${extended.yellows.length} Yellow; public overlap verified`);
}

async function main() {
  const args = process.argv.slice(2);
  const reuseStaged = args.includes('--reuse-verified-spot');
  const [sourceDir, outputDir, ...requested] = args.filter(arg => arg !== '--reuse-verified-spot');
  assert(sourceDir && outputDir, 'Usage: extend-dashboard-retest-history <source directory> <staging directory> [BTC-USD ...]');
  assert(path.resolve(outputDir) !== path.dirname(greenHistoryPath('BTC-USD')), 'Use a staging directory for verification first.');
  const markets = requested.length ? requested : Object.keys(PURPLE_LINE_SETUPS);
  await fs.mkdir(outputDir, { recursive: true });
  for (const market of markets) {
    assert(Object.hasOwn(PURPLE_LINE_SETUPS, market), `Unsupported retest market: ${market}`);
    await extend(market as PurpleLineMarket, sourceDir, outputDir, reuseStaged);
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
