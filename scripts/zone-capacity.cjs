// Offline comparison: node --expose-gc --max-old-space-size=307 scripts/zone-capacity.cjs <rolling-dir> [6|8]
const fs = require('node:fs'), path = require('node:path'), os = require('node:os');
const assert = require('node:assert/strict');
const root = path.resolve(process.argv[2]);
const assets = ['BTC','ETH','ZEC','WLD','CRV','ARB','DOGE','PEPE'].slice(0,Number(process.argv[3]));
assert([6,8].includes(assets.length) && global.gc);
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'zone-capacity-'));
process.chdir(tmp);
const H = 3600000, MiB = 1024 ** 2;
const src = file => require('../dist/services/' + file);
const input = new Map(assets.map((a,i) => {
  const raw = JSON.parse(fs.readFileSync(path.join(root,i<6?'input':'offline-input',a+'.json'),'utf8'));
  return [a, { through: raw.through, spot: raw.spot.slice(-9350), daily: raw.daily }];
}));
const end = Math.min(...Array.from(input.values(), d => d.through));
let close = end - 6*H;
Date.now = () => close+40000;
require('axios').defaults.adapter = () => { throw Error('Network disabled'); };
src('binanceHttp').binanceGet = async (_, { params:p }) => {
  const d = input.get(p.symbol.replace('USDT',''));
  if(p.interval==='1d') return {data:d.daily.slice(-p.limit).map(([t,e,h,l])=>[t,l,h,l,h,0,e,0])};
  assert.equal(p.interval,'1h');
  const rows=d.spot.filter(([t,e])=>e<close && t>=(p.startTime||0) && t<=(p.endTime??close));
  return {data:(p.startTime?rows.slice(0,p.limit):rows.slice(-p.limit)).map(([t,e,o,h,l,c])=>[t,o,h,l,c,0,e,0])};
};
const { OpenLiquidityV2ReplicaCollector } = src('openLiquidityV2Replica');
const { PURPLE_LINE_SETUPS } = src('purpleLineSetup');
const { SpotZoneSwitch } = src('spotZoneSwitch');
const { reconstructReplicaIntrusions } = src('openLiquidityV2EthTradeMonitor');
const { mapDirectionFromAlert } = src('decentraderGapMonitor');
const { priorSpotAtr } = src('atrEntry');
const report = console.log;
console.log = () => {};
const jobs = assets.map(asset => {
  const market=asset+'-USD';
  const replica = new OpenLiquidityV2ReplicaCollector({ market,...PURPLE_LINE_SETUPS[market],historyDirectoryName:asset });
  const zone = new SpotZoneSwitch(market,path.join(tmp, asset+'.json'));
  return async () => {
    await replica.refreshForLatestClosedHour();
    const data=await replica.getPayload();
    const alerts=reconstructReplicaIntrusions(data,data.frames.at(-2).t).alerts.map(a=>({
      timestamp:a.timestamp,direction:mapDirectionFromAlert(a)||'mixed'
    }));
    await zone.advance(close,data,alerts);
    assert.equal(zone.status(close).through,close);
    assert(priorSpotAtr(new Map(data.frames.slice(-16).map(f=>[f.startedAtMs,f])),close-H)>0);
    sample();
  };
});
let heap=0,rss=0;
function sample(){
  const m=process.memoryUsage();
  heap=Math.max(heap,m.heapUsed/MiB);rss=Math.max(rss,m.rss/MiB);
  return [Math.round(m.heapUsed/MiB),Math.round(m.rss/MiB)];
}
(async()=>{
  for(const run of jobs.slice(0,6))await run();
  global.gc();
  global.extraHeap = Array.from({length: Math.max(0, Math.floor((165*MiB-process.memoryUsage().heapUsed)/8))},(_,i)=>i);
  global.gc();
  // Touch actual pages to emulate other resident work; not an emulation of retained JS object graphs.
  global.ballast=Buffer.alloc(Math.max(0,380*MiB-process.memoryUsage().rss),1);
  report('six before extras',sample());
  for(const run of jobs.slice(6))await run();
  global.gc();
  report('ready',sample());
  const times=[];
  while(close<end){
    close+=H;
    const start=performance.now();
    const durations=await Promise.all(jobs.map(async (run,i)=>{
      if(process.argv.includes('--stagger') && i>=6)await new Promise(r=>setTimeout(r,(i-5)*500));
      await run();return performance.now()-start;
    }));
    times.push([Math.round(Math.max(...durations.slice(0,6))),Math.round(Math.max(...durations))]);
  }
  global.gc();
  report({assets:assets.length, times, retained:sample(),peakHeap:heap,peakRss:rss,highWater:process.resourceUsage().maxRSS/1024});
})().catch(err=>{console.error(err);process.exitCode=1;});
