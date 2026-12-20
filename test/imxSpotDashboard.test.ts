import fs from 'fs';
import { btcSpotChartRouter } from '../src/controllers/btcSpotChart';
import { buildAtrPurplePlusWithHistory, buildGreenRetestWithHistory, readRetestHistory } from '../src/research/greenRetestHistory';
import { isDailyFractalMarket } from '../src/services/binanceDailyFractalHistory';
import { imxSpotChartFeed } from '../src/services/binanceSpotChart';
import { manualTradeOverrideMonitorForMarket } from '../src/services/btcManualTradeOverride';
import { imxIntrusionFuturesDeltaFeed } from '../src/services/intrusionFuturesDelta';
import { imxIntrusionSpotPocFeed } from '../src/services/intrusionSpotPoc';
import { openLiquidityV2ImxCollector } from '../src/services/openLiquidityV2Replica';
import { PURPLE_LINE_SETUPS, spotEntrySetups } from '../src/services/purpleLineSetup';

const { streamCandle } = require('../public/btc-spot-chart/data.js');
const { readReplay } = require('../public/btc-spot-chart/historical-replay.js');
const market = 'IMX-USD', symbol = 'IMXUSDT';
const from = Date.UTC(2024, 2, 9, 17), through = Date.UTC(2026, 10, 22, 15);

test('IMX dashboard and order mode use the matching standalone feeds', () => {
  expect(isDailyFractalMarket(market)).toBe(true);
  expect(openLiquidityV2ImxCollector).toMatchObject({ config: { market, symbol, priceStepUsd: 0.002, historyDirectoryName: 'open-liquidity-v2-imx' } });
  expect(PURPLE_LINE_SETUPS[market]).toMatchObject({ symbol, priceStepUsd: 0.002,
    modelVersion: (openLiquidityV2ImxCollector as any).config.modelVersion });
  for (const feed of [imxSpotChartFeed, imxIntrusionFuturesDeltaFeed, imxIntrusionSpotPocFeed]) {
    expect(feed).toMatchObject({ symbol });
  }
  expect(manualTradeOverrideMonitorForMarket(market)?.getStatus()).toMatchObject({ market, candleSource: 'Binance Spot IMXUSDT 1H' });
  const before = process.env.IMX_ENTRY_MODE;
  try {
    process.env.IMX_ENTRY_MODE = 'green,atr-purple,atr-purple-plus';
    expect(spotEntrySetups(market)).toEqual(['green-line', 'atr-purple-line', 'atr-purple-plus-line']);
  } finally {
    if (before === undefined) delete process.env.IMX_ENTRY_MODE;
    else process.env.IMX_ENTRY_MODE = before;
  }
  const routes = new Set(btcSpotChartRouter.stack.map(layer => layer.route?.path));
  for (const name of ['spot-candles', 'spot-fractal-projections', 'intrusion-spot-poc', 'intrusion-futures-delta']) {
    expect(routes.has(`/open-liquidity/v2/imx-${name}`)).toBe(true);
  }
  const html = fs.readFileSync('public/decentrader_liquidity_timelapse.html', 'utf8');
  expect(html).not.toContain('id="pairTabImx"');
  expect(html).toContain('open-v2-imx');
  const t = Date.UTC(2026, 10, 20, 6), T = t + 3_600_000 - 1;
  const msg = { e: 'kline', E: T, s: symbol, k: { s: symbol, i: '1h', x: true,
    t, T, o: '0.0961', h: '0.1000', l: '0.0941', c: '0.0982', v: '1', q: '0.0982' } };
  expect(streamCandle(msg, symbol)).toMatchObject({ open: .0961, close: .0982, closed: true });
  expect(streamCandle({ ...msg, s: 'BTCUSDT' }, symbol)).toBeNull();
  expect(readReplay(require('../public/btc-spot-chart/imx-green-replay.json'), 'green', symbol).market).toBe(market);
});

test.each(['green', 'purple', 'atr', 'atr-purple', 'atr-purple-plus'] as const)('%s IMX retest reaches its verified archive end', mode => {
  const history = readRetestHistory(market, mode === 'atr-purple-plus' ? 'purple' : mode)!;
  expect(history.context.from).toBe(from);
  const result = mode === 'atr-purple-plus' ? buildAtrPurplePlusWithHistory(history, readRetestHistory(market, 'atr-purple'))
    : buildGreenRetestWithHistory(history, undefined, mode);
  expect(result).toMatchObject({ market, strategy: mode, missingDydxHours: 2248, through });
  expect(result.incompleteAt).toBeUndefined();
  if (mode !== 'atr-purple-plus') expect(result.trades.some(trade => trade.status === 'CLOSED')).toBe(true);
});
