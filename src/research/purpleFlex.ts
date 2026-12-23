import fs from 'node:fs';
import path from 'node:path';
import { BinanceSpotChartFeed } from '../services/binanceSpotChart';
import { purpleFlex, type Flow } from '../services/purpleFlex';
export { purpleFlex } from '../services/purpleFlex';
import { PURPLE_LINE_SETUPS } from '../services/purpleLineSetup';
import type { RetestSeries } from './greenRetestHistory';

const HOUR = 3_600_000;
type SymbolName = BinanceSpotChartFeed['symbol'];
type Archive = Record<string, number[][]>;
let archive: Archive | undefined;
const recent = new Map<SymbolName, Map<number, Flow>>();

function archivedHours(symbol: SymbolName) {
  archive ??= JSON.parse(fs.readFileSync(path.resolve(__dirname, '../../research-data/purple-flex-spot.json'), 'utf8'));
  const hours = new Map<number, Flow>();
  for (const [end, open, high, low, close, volume, quoteVolume, takerBuyVolume] of archive![symbol] ?? []) {
    if (hours.has(end) || end % HOUR) throw Error('Invalid Flex archive hour.');
    hours.set(end, { open, high, low, close, volume, quoteVolume, takerBuyVolume, closed: true });
  }
  return hours;
}

// Only fetch missing signal hours on demand. Retain neither full pages nor a second chart feed.
export async function purpleFlexSeries(purple: RetestSeries): Promise<RetestSeries> {
  const { context } = purple;
  const symbol = PURPLE_LINE_SETUPS[context.market].symbol;
  const history = archivedHours(symbol);
  const cache = recent.get(symbol) ?? new Map<number, Flow>();
  recent.set(symbol, cache);
  const hours = new Map(cache);
  const missing = new Set(context.signals.map(s => s.closedAt * 1000).filter(t => !history.has(t) && !hours.has(t)));
  const feed = missing.size ? new BinanceSpotChartFeed(symbol) : undefined;
  for (let pages = 0; feed && missing.size && pages < 2; pages++) {
    const through = Math.min(Math.floor(Date.now() / HOUR) * HOUR, Math.min(...missing) + 999 * HOUR);
    const page = await feed.page(through);
    for (const bar of page.candles) {
      const end = bar.time * 1000 + HOUR;
      if (!bar.closed || !missing.has(end)) continue;
      missing.delete(end);
      hours.set(end, bar);
    }
    if (missing.size && Math.min(...missing) <= through) break;
  }
  const signals = context.signals.filter(signal => {
    const end = signal.closedAt * 1000;
    const bar = history.get(end) ?? hours.get(end);
    const passes = bar && purpleFlex(bar, signal.direction);
    if (!bar || passes == null || signal.time * 1000 + HOUR !== end || bar.close !== signal.close) {
      cache.delete(end);
      throw Error(`Unverified Purple Flex Spot candle: ${symbol} ${end}`);
    }
    if (!history.has(end)) {
      cache.set(end, bar);
      if (cache.size > 128) cache.delete(cache.keys().next().value!);
    }
    return passes;
  });
  return { ...purple, context: { ...context, signals } };
}
