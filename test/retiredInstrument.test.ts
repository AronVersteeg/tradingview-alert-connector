import { retiredInstrument } from '../src/services/retiredInstrument';
import { PURPLE_LINE_SETUPS } from '../src/services/purpleLineSetup';
import { spotZoneMarkets } from '../src/services/btcZoneEntryFilter';
import { manualTradeOverrideMonitors } from '../src/services/btcManualTradeOverride';
import { decentralizedDomCollectorsByMarket } from '../src/services/decentralizedDomCollector';
import { BINANCE_DAILY_FRACTAL_MARKETS } from '../src/services/binanceDailyFractalHistory';

const original = ['BTC', 'ETH', 'INJ', 'ZEC', 'WLD', 'CRV', 'ARB'];
const optional = ['DOGE', 'PEPE'];
const symbols = (assets: string[]) => assets.map(asset => asset + '-USD').sort();

test.each([
  ['gold', 'PAXG-USD', 'XAUUSDT'], ['silver', 'XAG-USD', 'XAGUSDT'],
  ['sol', 'SOL-USD', 'SOLUSDT'], ['imx', 'IMX-USD', 'IMXUSDT']
])('retires exact %s aliases, not similar instruments', (slug, market, symbol) => {
  for (const id of [slug, 'open-v2-' + slug, market, market.replace('-', '_'), symbol]) {
    expect(retiredInstrument(id)).toBe(true);
    expect(retiredInstrument(id + '2')).toBe(false);
  }
});

test('preserves active, optional and Zone rosters separately', () => {
  const all = [...original, ...optional];
  expect(Object.keys(PURPLE_LINE_SETUPS).sort()).toEqual(symbols(all));
  expect(Object.keys(BINANCE_DAILY_FRACTAL_MARKETS).sort()).toEqual(symbols(all));
  expect([...manualTradeOverrideMonitors.keys()].sort()).toEqual(symbols(original));
  expect(Object.keys(decentralizedDomCollectorsByMarket).sort()).toEqual(symbols(original));
  expect([...spotZoneMarkets].sort()).toEqual(symbols(all.filter(asset => asset !== 'INJ')));
  for (const id of [...symbols(all), 'SOLV-USD', 'SOLANA', '1000SOLUSDT', 'GOLDEN']) {
    expect(retiredInstrument(id)).toBe(false);
  }
});
