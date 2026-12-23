// Run from the repository root, optionally passing newer research-data directories.
// Keep only Purple hours, not full spot series, in the deployment artifact.
const fs = require('node:fs');
const path = require('node:path');
const {setTimeout: wait} = require('node:timers/promises');
const hour = 3600000;
const output = 'research-data/purple-flex-spot.json';
const previous = fs.existsSync(output) ? JSON.parse(fs.readFileSync(output, 'utf8')) : {};
const result = {};

async function page(symbol, startTime) {
  const params = new URLSearchParams({symbol, interval: '1h', startTime, limit: 1000});
  for (let attempt = 0; ; attempt++) {
    await wait(250 * 2 ** attempt);
    const response = await fetch('https://api.binance.com/api/v3/klines?' + params, {
      signal: AbortSignal.timeout(25000)
    }).catch(error => { if (attempt >= 3) throw error; });
    if (!response) continue;
    if (response.ok) return response.json();
    if (response.status < 500 || attempt >= 3) throw Error(symbol + ' HTTP ' + response.status);
  }
}

async function build(name) {
  const prices = new Map();
  const symbol = name.split('-')[0].toUpperCase() + 'USDT';
  for (const dir of ['research-data', ...process.argv.slice(2)]) {
    const file = path.join(dir, name);
    if (!fs.existsSync(file)) continue;
    const archive = JSON.parse(fs.readFileSync(file, 'utf8'));
    if (archive.market !== symbol.slice(0, -4) + '-USD') throw Error(file);
    const green = JSON.parse(fs.readFileSync(file.replace('purple-retest-signals', 'green-retest-history'), 'utf8'));
    const tailFile = path.join(dir, 'tracking', name.split('-')[0] + '.json');
    const tail = fs.existsSync(tailFile) ? JSON.parse(fs.readFileSync(tailFile, 'utf8')) : null;
    if (tail && tail.market !== archive.market) throw Error(tailFile);
    const closes = new Map([...green.greens, ...(tail?.greens ?? [])].map(row => [row[0], row[3]]));
    for (const [t] of [...archive.entries, ...(tail?.purple ?? [])]) {
      if (!Number.isSafeInteger(t) || t % hour || !closes.has(t) ||
          (prices.has(t) && prices.get(t) !== closes.get(t))) throw Error(file + ' ' + t);
      prices.set(t, closes.get(t));
    }
  }
  const rows = new Map((previous[symbol] || []).map(row => [row[0], row]));
  for (const t of [...prices.keys()].sort((a,b) => a-b)) {
    if (!rows.has(t)) {
      for (const k of await page(symbol, t-hour)) {
        const end = k[0]+hour;
        if (!prices.has(end) || end > Date.now() || k[6] !== end-1) continue;
        rows.set(end, [end, ...[1,2,3,4,5,7,9].map(i => Number(k[i]))]);
      }
    }
    const row = rows.get(t);
    if (!row || row[4] !== prices.get(t) || !row.every(Number.isFinite) || row[5] <= 0 ||
        row[6] <= 0 || row[7] < 0 || row[7] > row[5]) throw Error(symbol+' invalid hour '+t);
  }
  result[symbol] = [...rows.values()].sort((a,b) => a[0]-b[0]);
  console.log(symbol, prices.size);
}

async function main() {
  const jobs = fs.readdirSync('research-data').filter(f => f.endsWith('-purple-retest-signals.json'));
  jobs.sort((a,b) => Number(!/^(btc|eth|doge|zec)-/.test(a))-Number(!/^(btc|eth|doge|zec)-/.test(b)));
  async function worker() { while (jobs.length) await build(jobs.shift()); }
  await Promise.all([worker(), worker()]);
  const entries = Object.keys(result).sort().map(key => JSON.stringify(key)+':'+JSON.stringify(result[key]));
  fs.writeFileSync(output, '{\n'+entries.join(',\n')+'\n}\n');
}
main().catch(error => { console.error(error); process.exitCode = 1; });
