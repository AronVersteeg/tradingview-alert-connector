import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { createZonePair, paperDashboard } from '../src/services/paperDashboard';
import { managedExit, optionalZones, OPTIONAL_ZONE_MARKETS, paperDataWindow } from '../src/services/paperMarkets';
import { calculateQuantums, calculateSubticks } from '@dydxprotocol/v4-client-js/build/src/clients/helpers/chain-helpers';
import { spotManualEntryEnabled } from '../src/services/spotEntryMode';
import { spotEntrySetups, PURPLE_LINE_SETUPS } from '../src/services/purpleLineSetup';
import { recoverSpotZone, spotZoneCorrectionStartEnabled } from '../src/services/btcZoneEntryFilter';
import { SpotZoneSwitch } from '../src/services/spotZoneSwitch';
import { dogeSpotChartFeed, linkSpotChartFeed, trxSpotChartFeed, avaxSpotChartFeed, pepeSpotChartFeed } from '../src/services/binanceSpotChart';
import { PurpleLineContinuity } from '../src/services/purpleLineContinuity';
import { DydxV4Client } from '../src/services/dydx_v4/dydxV4Client';
import * as gap from '../src/services/decentraderGapMonitor';
import * as green from '../src/services/greenLineEntry';
import * as daily from '../src/services/binanceDailyFractalHistory';
import { readZoneRetestArchive, readZoneRetestTracking } from '../src/research/zoneRetest';
import { loadRetestMarketTerms, retestSizing } from '../src/research/retestSizing';
import { buildComboRetest, parseComboRetestModes } from '../src/research/comboRetest';

const H = 3600000, at = Date.UTC(2026,11,14,9), iso = (ms: number) => new Date(ms).toISOString();
const old = { ...process.env };
describe.each([...OPTIONAL_ZONE_MARKETS])('%s optional Zone', market => {
  const { env, step, tick, modes } = optionalZones[market];
  const { symbol, modelVersion, priceStepUsd, asset } = PURPLE_LINE_SETUPS[market];
  const doge = asset === 'DOGE';
  const link = asset === 'LINK';
  const trx = asset === 'TRX', avax = asset === 'AVAX', recent = link || trx || avax;
  const feed = { TRX: trxSpotChartFeed, AVAX: avaxSpotChartFeed, LINK: linkSpotChartFeed, DOGE: dogeSpotChartFeed, PEPE: pepeSpotChartFeed }[asset];
  const dryClient = () => Object.assign(Object.create(DydxV4Client.prototype), {
    withStatefulOrderQueue: (run: Function) => run(),
    withMarketQueue: (_: string, run: Function) => run(),
    placeOrderForMarket: jest.fn(), syncTrailingStopForMarket: jest.fn()
  });
  const price = (n: number) => Number((n * (trx ? .002 : avax ? .05 : link ? .1 : doge ? .0004 : 3e-8)).toFixed(10));
  const candleRows = (close: number, strong = true, base = 0) => [115,112,110,113,116].map((low,i) => ({
    ticker: market, resolution: '1HOUR', startedAt: iso(close-(5-i)*H),
    low: String(price(low+base)), high: String(price(low+base+6)), open: String(price(low+base+2)),
    close: String(price(low+base+(i===4 && strong ? 5 : 3)))
  }));
  const payload = (close: number) => ({
    source: { market, sourceStatuses: [{name:'Binance Spot '+symbol+' 1H',ok:true}] },
    modelVersion, quality:{causalModel:true,priceStepUsd},
    frames: Array.from({length:16},(_,i)=>{
      const startedAtMs = close-(16-i)*H;
      return { startedAtMs, t:iso(startedAtMs).slice(0,19).replace('T',' '),
        high:price(121),low:price(120),open:price(120),close:price(i===15?121:120) };
    })
  });
  let dir:string, file:string;
  beforeEach(()=>{
    jest.useFakeTimers(); jest.setSystemTime(at-H);
    dir=fs.mkdtempSync(path.join(os.tmpdir(),'zone-entry-')); file=path.join(dir,asset+'.json');
    for (const pair of OPTIONAL_ZONE_MARKETS) delete process.env[optionalZones[pair].env];
    Object.assign(process.env, {
      [`OPEN_LIQUIDITY_V2_${asset}_TRADE_STATE_FILE`]:file,
      DECENTRADER_AUTO_TRADE_ENABLED:'true', DECENTRADER_DYNAMIC_SL_ENABLED:'true',
      DYDX_V4_FRACTAL_TRAIL_ENABLED:'true', DECENTRADER_DYNAMIC_SL_LIVE_UPDATES_ENABLED:'true',
      DECENTRADER_DYNAMIC_SL_FRACTAL_DELAY:'0', DECENTRADER_SL_MAX_DISTANCE_PCT:'0.3',
      DECENTRADER_TRADE_RISK_PCT:'0.1', DECENTRADER_TRADE_RISK_USD:'', DECENTRADER_TRADE_SIZING_MODE:'growth'
    });
    jest.spyOn(gap,'smtpSettingsFromEnv').mockReturnValue(undefined);
  });
  afterEach(()=>{
    jest.restoreAllMocks(); jest.useRealTimers();
    for(const key in process.env) if(!(key in old)) delete process.env[key];
    Object.assign(process.env,old);
    fs.rmSync(dir,{recursive:true,force:true});
  });
  test('no automatic or manual fallback; rejects all three client writes before queueing',async()=>{
    process.env[asset+'_ENTRY_MODE']='purple';
    process.env['OPEN_LIQUIDITY_V2_'+asset+'_AUTO_TRADE_ENABLED']='true';
    process.env.SPOT_ZONE_FILTER_MARKETS=market;
    for(const value of ['','false','1','TRUE',' true']) {
      process.env[env]=value;
      expect(spotEntrySetups(market)).toEqual([]);
      expect(spotZoneCorrectionStartEnabled(market,'true')).toBe(false);
    }
    expect(spotManualEntryEnabled(market)).toBe(false);
    const client=Object.create(DydxV4Client.prototype);
    for(const method of ['placeOrder','syncTakeProfits','syncTrailingStop']){
      await expect(client[method]({market})).rejects.toThrow('Observe-only');
    }
    expect(paperDashboard(market)?.execution.autoTradeEnabled).toBe(false);
    expect(paperDataWindow(at+1000)).toBe(false);
    process.env[env]='true';
    expect(spotEntrySetups(market)).toEqual(trx ? ['green-line'] : avax ? ['atr-purple-line','atr-line','atr-purple-plus-line'] :
      link ? ['atr-line'] : doge ? ['green-line','purple-green-trail'] : ['atr-purple-plus-line','atr-purple-line']);
    expect(spotEntrySetups(doge?'PEPE-USD':'DOGE-USD')).toEqual([]);
    expect(spotZoneCorrectionStartEnabled(market,'false')).toBe(true);
    await expect(client.placeOrder({market})).rejects.toThrow('unsupported');
  });
  test('dYdX order quantum, minimum, margin and precision; no rounding up under minimum',()=>{
    const client=Object.create(DydxV4Client.prototype);
    const terms={ ticker:market, status:'ACTIVE',tickSize:tick, initialMarginFraction:.1,stepSize:step,
      atomicResolution:avax?-7:link?-6:doge||trx?-4:1,stepBaseQuantums:1000000 };
    if(trx) expect({step,tick,symbol,priceStepUsd,env}).toEqual({
      step:100,tick:.00001,symbol:'TRXUSDT',priceStepUsd:.0001,env:'TRX_ZONE_LIVE_ENABLED'
    });
    if(avax) expect({step,tick,symbol,priceStepUsd,env}).toEqual({
      step:.1,tick:.001,symbol:'AVAXUSDT',priceStepUsd:.2,env:'AVAX_ZONE_LIVE_ENABLED'
    });
    if(link) expect({step,tick,symbol,priceStepUsd,env}).toEqual({
      step:1,tick:.001,symbol:'LINKUSDT',priceStepUsd:.01,env:'LINK_ZONE_LIVE_ENABLED'
    });
    expect(client.toPublicMarketSnapshot(terms).stepSize).toBe(step);
    expect(client.getCorrectionOrderSizeCheck(market,step*2.9,terms)).toMatchObject({minOrderSize:step,roundedOrderSize:step*2});
    expect(client.toPublicMarketSnapshot(terms).zoneTermsVerified).toBe(true);
    expect(client.toPublicMarketSnapshot({...terms,tickSize:tick*10}).zoneTermsVerified).toBe(false);
    expect(client.toPublicMarketSnapshot({...terms,ticker:'BTC-USD'},market).zoneTermsVerified).toBe(false);
    expect(calculateQuantums(step,terms.atomicResolution,1000000).toNumber()).toBe(1000000);
    const subticks = avax ? 100000 : 1000000;
    expect(calculateSubticks(tick,terms.atomicResolution,-9,subticks).toNumber()).toBe(subticks);
  });
  test('only internal protective exits can use FLAT and cannot be replayed',async()=>{
    process.env[env]='true';
    const client=dryClient();
    for (const strategy of ['decentrader_flat_order_cleanup','decentrader_stop_breach_residual_flat']) {
      const alert=managedExit({market,strategy,signal:'FLAT',desired_position:'FLAT'});
      await expect(client.placeOrder({...alert})).rejects.toThrow('unsupported');
      await client.placeOrder(alert);
      await expect(client.placeOrder(alert)).rejects.toThrow('unsupported');
    }
    expect(client.placeOrderForMarket).toHaveBeenCalledTimes(2);
  });
  if(recent) test('no bundled anchor: never infer a phase or borrow another market', async()=>{
    const empty={market,from:at-500*H,through:at,signals:[],yellows:[]};
    await expect(recoverSpotZone(market,at,{green:empty,purple:empty})).rejects.toThrow('cannot verify a prior Purple anchor');
  });
  if(recent) test.each(['long','short'])('Binance Spot %s Purple with a complete Zone page',async direction=>{
    const now=at+40000;
    jest.setSystemTime(now);
    const long=direction==='long';
    const candles=Array.from({length:999},(_,i)=>{
      const start=at-(999-i)*H, close=i<998?10:long?12.5:7.5;
      return {time:start/1000,closeTime:start+H-1,open:10,high:Math.max(10,close)+.1,low:Math.min(10,close)-.1,
        close,closed:true,volume:1,quoteVolume:10};
    });
    const page={symbol,venue:'Binance Spot',interval:'1h',fetchedAt:iso(now),candles,hasMore:false} as const;
    const read=jest.spyOn(feed,'page').mockResolvedValue(page);
    const last=iso(Math.floor(at/(24*H))*24*H-1);
    const dailyRead=jest.spyOn(daily,'binanceDailyFractalHistory').mockResolvedValue({
      market,symbol,venue:'Binance Spot',interval:'1d',latestClosedCandleAt:last,stale:false,
      records:[{id:'D',type:long?'HIGH':'LOW',priceExact:long?'12':'8',pivotAt:iso(at-100*H),confirmedAt:last,isLatestForType:true}]
    } as any);
    const frames=candles.slice(-2).map(c=>({...c,startedAtMs:c.time*1000,t:iso(c.time*1000).slice(0,19).replace('T',' ')}));
    const data={...payload(at),frames,gaps:frames.map(()=>({left:8.5,right:11.5,width:3}))};
    const check=()=>green.readPurpleGapBreakSignal(market,data,[{timestamp:frames[1].t,direction}],true);
    await expect(check()).resolves.toMatchObject({direction,closedAt:at/1000,setup:'purple-green-trail'});
    expect(dailyRead).toHaveBeenCalledWith(market,false,'Binance Spot');
    read.mockResolvedValueOnce({...page,candles:candles.slice(1)});
    await expect(check()).rejects.toThrow('Incomplete Spot history');
  });
  if (!recent) test('verified Zone archive includes costs and excludes interrupted trades',async()=>{
    jest.setSystemTime(at+H);
    const zone=readZoneRetestArchive(market);
    const sizing=retestSizing(market,await loadRetestMarketTerms(market),15,150);
    const result=buildComboRetest(market,parseComboRetestModes(modes)!,sizing,readZoneRetestTracking(market,zone),zone);
    const closed=result.trades.filter(t=>t.status==='CLOSED');
    expect(closed).toHaveLength(doge?146:94);
    expect(closed.reduce((n,t)=>n+t.costs!.netPnlUsd!,0)).toBeCloseTo(doge?213.7243817:370.0365902,5);
    expect(zone.through).toBe(at);
  });
  test.each(['correction','weak','impulse','loss','win','absent','small','restart','unknown','terms','noTrail','distance'])('dry-run %s',async scenario=>{
    process.env[env]='true';
    if(scenario==='noTrail')delete process.env.DYDX_V4_FRACTAL_TRAIL_ENABLED;
    if(scenario==='distance')delete process.env.DECENTRADER_SL_MAX_DISTANCE_PCT;
    const monitor:any=createZonePair(market).monitor;
    const lease=()=>new PurpleLineContinuity(market,path.join(dir,'lease.json'),()=>true,modes);
    monitor.entryContinuity=lease();monitor.entryContinuity.heartbeat();
    const signal={ time:(at-H)/1000, closedAt:at/1000,direction:'long',close:price(121),
      dailyLevels:[{id:'D',type:'HIGH',price:price(119),confirmedAt:iso(at-H*2)}],
      setup:'purple-green-trail',gap:{lower:price(90),upper:price(119),candleTime:(at-2*H)/1000} };
    const correction=['correction','weak','small','restart','terms','noTrail','distance'].includes(scenario);
    jest.spyOn(feed,'page').mockResolvedValue({
      symbol,venue:'Binance Spot',interval:'1h',fetchedAt:iso(at),hasMore:false,
      candles:[{...payload(at).frames[15],time:(at-H)/1000,closeTime:at-1,closed:true,
        volume:2,quoteVolume:price(241),takerBuyVolume:1.2}]
    });
    const zone=jest.spyOn(SpotZoneSwitch.prototype,'advance');
    if(scenario==='unknown')zone.mockRejectedValue(new Error('unverified'));
    else zone.mockResolvedValue({before:correction?'correction':'impulse',phase:'impulse',purple:signal} as any);
    jest.spyOn(green,'readGreenLineSignal').mockResolvedValue({time:signal.time,closedAt:signal.closedAt,
      direction:'long',close:signal.close,setup:'green-line',edge:price(119)});
    jest.spyOn(monitor,'latestSpotIntrusions').mockImplementation((p:any)=>[{timestamp:p.frames.at(-1).t,direction:'long'}]);
    const candles=jest.spyOn(gap,'fetchDydxHourlyCandlesForMarket').mockResolvedValue(candleRows(at,
      (correction && scenario!=='weak') || scenario==='impulse') as any);
    let position:any;
    const client=dryClient();
    const orders={
      supportsEntrySubmissionCheckpoint:true,
      getAccountSnapshot:jest.fn(async()=>({equity:150,freeCollateral:scenario==='small'?0.01:150,openPositionsCount:position?1:0,
        openPositions:position?[position]:[],markets:{[market]:{status:'ACTIVE',zoneTermsVerified:scenario!=='terms',oraclePrice:price(121),initialMarginFraction:.1,stepSize:step}}})),
      getStatefulOrderCapacity:async()=>({limit:20,openOrders:0,marketOpenOrders:0,marketOrderLimit:3}),
      getClosedPositionResult:jest.fn(async()=>({closedAt:at-5000,realizedPnl:scenario==='loss'?-1:1})),
      placeOrder:jest.fn(async(order,execution)=>{
        await client.placeOrder(order,execution);
        await execution.beforeEntrySubmit();
        position={market,size:Number(order.size),entryPrice:price(121),createdAt:iso(at+41000),createdAtHeight:'12346'};
      }),
      syncTrailingStop:jest.fn(async(alert,opts)=>{
        await client.syncTrailingStop(alert,opts);
        return {outcome:'UPDATED',verified:true};
      }),syncTakeProfits:jest.fn()
    };
    monitor.configureTradeExecutor(orders);
    const state:any={gapDailyEntry:{activatedAt:iso(at-H)}};
    if(['loss','win'].includes(scenario))state.gapDailyEntry.atrPurpleParent={direction:'long',signalClosedAt:at-H*2,
      position:{createdAt:iso(at-H*2+1000),createdAtHeight:'12345'}};
    jest.setSystemTime(at-1000);monitor.entryContinuity.heartbeat();
    jest.setSystemTime(at+70000);
    if(scenario==='restart'){
      monitor.entryContinuity=lease();monitor.entryContinuity.heartbeat();
      expect(monitor.entryContinuity.snapshot().resumedAfterRestart).toBe(false);
    }
    await monitor.checkGapDailyEntry(state,payload(at),{});
    expect(monitor.getStatus().gapDailyEntry.zoneEntryPolicy).toMatchObject({
      correctionStart:recent||doge?['atr-purple-line','purple-green-trail']:['atr-purple-line'],
      impulse:spotEntrySetups(market)
    });
    if(scenario==='weak'&&!recent&&!doge)expect(state.gapDailyEntry.decision.outcome).toBe('ATR_BELOW_THRESHOLD');
    const expected=['restart','small','unknown','terms','noTrail','distance'].includes(scenario)?null:
      scenario==='weak'?(recent||doge?'purple-green-trail':null):
      correction?'atr-purple-line':
      link?(scenario==='impulse'?'atr-line':null):
      doge||trx?'green-line':scenario==='loss'?'atr-purple-plus-line':scenario==='impulse'?'atr-purple-line':null;
    if(!expected){ expect(orders.placeOrder).not.toHaveBeenCalled();return; }
    expect(orders.placeOrder).toHaveBeenCalledTimes(1);
    const order=orders.placeOrder.mock.calls[0][0];
    expect(order).toMatchObject({market,profile:'NO_TP',static_sl:price(118),take_profits:[],gap_daily_entry:{setup:expected}});
    expect(Number(order.size)/step).toBeCloseTo(Math.round(Number(order.size)/step),8);
    expect(Number(order.size)).toBeGreaterThanOrEqual(step);
    expect(order.size*price(121)*.1).toBeLessThanOrEqual(150);
    expect(order.size*(price(121)-price(110)*.999)).toBeLessThanOrEqual(15.000001);
    expect(state.managedPosition.takeProfitMode).toBe('trailing-only');
    await monitor.checkGapDailyEntry(JSON.parse(fs.readFileSync(file,'utf8')),payload(at),{});
    expect(orders.placeOrder).toHaveBeenCalledTimes(1);
    expect(orders.syncTakeProfits).not.toHaveBeenCalled();
    jest.setSystemTime(at+H+40000);
    candles.mockResolvedValue(candleRows(at+H,true,10) as any);
    await monitor.checkIntrusionTrail(state,payload(at+H),{});
    expect(monitor.getStatus().managedPosition.currentStop).toBeCloseTo(price(120)*.999,12);
    monitor.stop();
  });
});
