import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';
import { PURPLE_LINE_SETUPS, type PurpleLineMarket } from '../src/services/purpleLineSetup';
import { decodeAtrHistory, decodeGreenHistory, decodePurpleHistory } from '../src/research/greenRetestHistory';
import { decodeRetestFunding } from '../src/research/retestCosts';
import type { TrackingExtension } from '../src/research/retestTrackingArchive';

const HOUR = 3_600_000;
const [verified, destination] = process.argv.slice(2);
const original = path.resolve(__dirname, '../research-data');
const read = async (dir: string, asset: string, kind: string) =>
  JSON.parse(await fs.readFile(path.join(dir, `${asset}-${kind}.json`), 'utf8'));

async function main() {
  assert(verified && destination, 'Pass the already overlap-verified rolling archive directory and a local output directory.');
  const pending = [];
  for (const [market, setup] of Object.entries(PURPLE_LINE_SETUPS)) {
    const asset = setup.asset.toLowerCase(), ticker = market as PurpleLineMarket;
    const kinds = ['green-retest-history', 'purple-retest-signals', 'atr-retest-ranges', 'retest-funding'];
    const [og, op, oa, of] = await Promise.all(kinds.map(kind => read(original, asset, kind)));
    const [g, p, a, f] = await Promise.all(kinds.map(kind => read(verified, asset, kind)));
    const green = decodeGreenHistory(ticker, g);
    decodePurpleHistory(green, p);
    decodeAtrHistory(green, a, p);
    decodeRetestFunding(ticker, f);
    assert(g.from === og.from && g.dydxFrom === og.dydxFrom && f.from === of.from && g.through > og.through);
    assert.equal(f.lastHour, g.through - HOUR);
    assert.deepEqual(g.dydx.slice(0, og.dydx.length), og.dydx, market + ' dYdX prefix');
    for (const [prior, complete] of [[og.greens, g.greens], [og.yellows, g.yellows], [op.entries, p.entries], [oa.ranges, a.ranges]]) {
      assert.deepEqual(complete.filter(([at]: [number]) => at <= og.through), prior, market + ' event prefix');
    }
    const fundingFrom = Math.min(og.through, of.lastHour + HOUR);
    const fundingOffset = (fundingFrom - f.from) / HOUR;
    assert.deepEqual(f.payments.slice(0, fundingOffset), of.payments.slice(0, fundingOffset), market + ' funding prefix');
    const suffix: TrackingExtension = { version: 1, market: ticker, model: setup.modelVersion, baseThrough: og.through, through: g.through,
      dydx: g.dydx.slice(og.dydx.length), greens: g.greens.filter(([at]: [number]) => at > og.through),
      yellows: g.yellows.filter(([at]: [number]) => at > og.through), purple: p.entries.filter(([at]: [number]) => at > og.through),
      atr: a.ranges.filter(([at]: [number]) => at > og.through), fundingFrom, funding: f.payments.slice(fundingOffset) };
    const raw = JSON.stringify(suffix);
    pending.push({ raw, asset, market, through: g.through, revision: createHash('sha256').update(raw).digest('hex').slice(0, 20) });
  }
  await fs.mkdir(destination, { recursive: true });
  for (const { raw, asset, ...info } of pending) {
    const file = path.join(destination, asset + '.json');
    const tmp = file + '.' + process.pid + '.tmp';
    await fs.writeFile(tmp, raw);
    await fs.rename(tmp, file);
    console.log(JSON.stringify(info));
  }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
