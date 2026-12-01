import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import path from 'node:path';
import axios from 'axios';
import { greenHistoryPath } from '../src/research/greenRetestHistory';
import { PURPLE_LINE_SETUPS, type PurpleLineMarket } from '../src/services/purpleLineSetup';

const HOUR = 3_600_000;
const LIMIT = 1000;
const wait = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

type FundingTick = { ticker: string; effectiveAt: string; price: string; rate: string };
async function page(market: PurpleLineMarket, cursor: number): Promise<FundingTick[]> {
  for (let attempt = 0;; attempt++) {
    try {
      const { data } = await axios.get<{ historicalFunding: FundingTick[] }>(
        `https://indexer.dydx.trade/v4/historicalFunding/${market}`, {
          params: { limit: LIMIT, effectiveBeforeOrAt: new Date(cursor).toISOString() }, timeout: 20_000
        });
      assert(Array.isArray(data.historicalFunding) && data.historicalFunding.length <= LIMIT);
      return data.historicalFunding;
    } catch (error) {
      if (!axios.isAxiosError(error) || attempt >= 4) throw error;
      const status = error.response?.status;
      if (status && status !== 429 && status < 500) throw error;
      await wait(Math.max((attempt + 1) * 1500, Number(error.response?.headers['retry-after']) * 1000 || 0));
    }
  }
}

async function build(market: PurpleLineMarket, directory: string, lastHour: number) {
  const { from } = JSON.parse(await fs.readFile(greenHistoryPath(market), 'utf8')) as { from: number };
  assert(Number.isSafeInteger(from) && from % HOUR === 0 && lastHour > from);
  const payments = new Array<number | null>((lastHour - from) / HOUR + 1).fill(null);
  let cursor = lastHour + HOUR - 1;
  while (cursor >= from) {
    const records = await page(market, cursor);
    if (!records.length) break;
    let oldest = Infinity;
    for (const tick of records) {
      const effectiveAt = Date.parse(tick.effectiveAt);
      const price = Number(tick.price), rate = Number(tick.rate);
      assert(tick.ticker === market && Number.isFinite(effectiveAt) && effectiveAt <= cursor &&
        price > 0 && Number.isFinite(price) && tick.rate.trim() !== '' && Number.isFinite(rate), `Invalid ${market} funding tick`);
      oldest = Math.min(effectiveAt, oldest);
      const index = Math.floor((effectiveAt - from) / HOUR);
      if (index >= 0 && index < payments.length) {
        // Positive published funding means a one-unit long pays this amount.
        // Chain catch-up can publish more than one settlement in the same hour.
        payments[index] = Number(((payments[index] ?? 0) + price * rate).toPrecision(12));
      }
    }
    cursor = oldest - 1;
    await wait(180);
  }
  const available = payments.filter(value => value !== null).length;
  assert(available > 0, `No historical funding: ${market}`);
  const file = path.join(directory, `${PURPLE_LINE_SETUPS[market].asset.toLowerCase()}-retest-funding.json`);
  await fs.writeFile(file, JSON.stringify({ version: 1, market, from, lastHour, payments }) + '\n');
  console.log(`${market}: ${available}/${payments.length} funding hours verified`);
}

async function main() {
  const [directory, through, ...requested] = process.argv.slice(2);
  assert(directory, 'Usage: build-retest-funding <output directory> [through UTC] [BTC-USD ...]');
  const lastHour = through ? Date.parse(through) : (Math.floor(Date.now() / HOUR) - 1) * HOUR;
  assert(Number.isSafeInteger(lastHour) && lastHour % HOUR === 0 && lastHour + HOUR <= Date.now());
  await fs.mkdir(directory, { recursive: true });
  const markets = requested.length ? requested : Object.keys(PURPLE_LINE_SETUPS);
  for (const market of markets) {
    assert(Object.hasOwn(PURPLE_LINE_SETUPS, market), `Unsupported market: ${market}`);
    await build(market as PurpleLineMarket, directory, lastHour);
  }
}
main().catch(error => { console.error(error instanceof Error ? error.message : error); process.exitCode = 1; });
