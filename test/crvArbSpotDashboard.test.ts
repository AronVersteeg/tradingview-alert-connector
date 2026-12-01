import fs from 'fs';
import { btcSpotChartRouter } from '../src/controllers/btcSpotChart';
import { archivedContinuation } from '../src/research/greenContinuation';
import { buildAtrPurplePlusWithHistory, buildGreenRetestWithHistory, readRetestHistory } from '../src/research/greenRetestHistory';
import { BINANCE_DAILY_FRACTAL_MARKETS } from '../src/services/binanceDailyFractalHistory';
import { arbSpotChartFeed, crvSpotChartFeed } from '../src/services/binanceSpotChart';
import { manualTradeOverrideMonitorForMarket } from '../src/services/btcManualTradeOverride';
import { arbIntrusionFuturesDeltaFeed, crvIntrusionFuturesDeltaFeed } from '../src/services/intrusionFuturesDelta';
import { arbIntrusionSpotPocFeed, crvIntrusionSpotPocFeed } from '../src/services/intrusionSpotPoc';
import { openLiquidityV2ArbTradeMonitor, openLiquidityV2CrvTradeMonitor } from '../src/services/openLiquidityV2EthTradeMonitor';
import { openLiquidityV2ArbCollector, openLiquidityV2CrvCollector } from '../src/services/openLiquidityV2Replica';
import { PURPLE_LINE_SETUPS } from '../src/services/purpleLineSetup';

const { streamCandle } = require('../public/btc-spot-chart/data.js');
const { readReplay } = require('../public/btc-spot-chart/historical-replay.js');
const through = Date.UTC(2026, 10, 22, 15);

describe.each([
  ['CRV-USD', 'CRVUSDT', 0.001, 'Crv', openLiquidityV2CrvCollector, openLiquidityV2CrvTradeMonitor,
    [crvSpotChartFeed, crvIntrusionFuturesDeltaFeed, crvIntrusionSpotPocFeed]],
  ['ARB-USD', 'ARBUSDT', 0.002, 'Arb', openLiquidityV2ArbCollector, openLiquidityV2ArbTradeMonitor,
    [arbSpotChartFeed, arbIntrusionFuturesDeltaFeed, arbIntrusionSpotPocFeed]]
] as const)('%s Public V2 dashboard', (market, symbol, priceStepUsd, title, collector, monitor, feeds) => {
  const asset = title.toLowerCase(), tabId = `pairTab${title}`;

  test('registers only the matching Spot source, execution market and dashboard routes', () => {
    expect(BINANCE_DAILY_FRACTAL_MARKETS[market]).toEqual({ symbol, venue: 'Binance Spot' });
    expect(collector).toMatchObject({ config: { market, symbol, priceStepUsd, historyDirectoryName: `open-liquidity-v2-${asset}` } });
    expect(PURPLE_LINE_SETUPS[market]).toMatchObject({ symbol, priceStepUsd,
      modelVersion: (collector as any).config.modelVersion });
    expect(monitor).toMatchObject({ config: { market, symbol, priceStep: priceStepUsd, tradeCapable: true, refreshLatestClosedHour: true,
      inheritDecentraderAutoTrade: false, stateFileName: `open-liquidity-v2-${asset}-trade-state.json` } });
    for (const feed of feeds) expect(feed).toMatchObject({ symbol });
    expect(manualTradeOverrideMonitorForMarket(market)?.getStatus()).toMatchObject({ market, candleSource: `Binance Spot ${symbol} 1H` });

    const routes = new Set(btcSpotChartRouter.stack.map(layer => layer.route?.path));
    for (const name of ['spot-candles', 'spot-fractal-projections', 'intrusion-spot-poc', 'intrusion-futures-delta']) {
      expect(routes.has(`/open-liquidity/v2/${asset}-${name}`)).toBe(true);
    }
    const html = fs.readFileSync('public/decentrader_liquidity_timelapse.html', 'utf8');
    expect(html).toContain(`id="${tabId}" href="/decentrader/map?source=open-v2-${asset}"`);
    expect(html).toContain(`const ${tabId} = document.getElementById('${tabId}')`);
    const t = Date.UTC(2026, 10, 20, 6), T = t + 3_600_000 - 1;
    const msg = { e: 'kline', E: T, s: symbol, k: { s: symbol, i: '1h', x: true,
      t, T, o: '0.0961', h: '0.1000', l: '0.0941', c: '0.0982', v: '1', q: '0.0982' } };
    expect(streamCandle(msg, symbol)).toMatchObject({ open: .0961, close: .0982, closed: true });
    expect(streamCandle({ ...msg, s: symbol === 'CRVUSDT' ? 'ARBUSDT' : 'CRVUSDT' }, symbol)).toBeNull();
    const file = JSON.parse(fs.readFileSync(`public/btc-spot-chart/${asset}-green-replay.json`, 'utf8'));
    expect(readReplay(file, 'green', symbol).market).toBe(market);
  });

  test.each(['green', 'purple', 'atr', 'atr-purple', 'atr-purple-plus'] as const)('%s retest reaches the archive end with explicit dYdX gaps', mode => {
    const history = readRetestHistory(market, mode === 'atr-purple-plus' ? 'purple' : mode)!;
    const from = market === 'CRV-USD' ? Date.UTC(2023, 11, 1, 15) : Date.UTC(2023, 10, 30, 18);
    expect(history.context.from).toBe(from);
    const result = mode === 'atr-purple-plus' ? buildAtrPurplePlusWithHistory(history, readRetestHistory(market, 'atr-purple'))
      : buildGreenRetestWithHistory(history, undefined, mode, { archive: archivedContinuation(market)?.purple });
    expect(result).toMatchObject({ market, strategy: mode, missingDydxHours: market === 'CRV-USD' ? 60 : 57, through });
    expect(result.incompleteAt).toBeUndefined();
    if (mode === 'green' || mode === 'purple') expect(result.trades.some(trade => trade.status === 'CLOSED')).toBe(true);
  });
});
