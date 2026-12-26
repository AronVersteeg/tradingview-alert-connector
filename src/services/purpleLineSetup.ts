import { spotEntryModeStatus } from './spotEntryMode';

export const ARCHIVED_PURPLE_LINE_SETUPS = {
  'BTC-USD': { asset: 'BTC', symbol: 'BTCUSDT', priceStepUsd: 100,
    modelVersion: 'binance-spot-liquidation-cohorts-v2.4', enabledEnv: 'BTC_ENTRY_MODE' },
  'ETH-USD': { asset: 'ETH', symbol: 'ETHUSDT', priceStepUsd: 5,
    modelVersion: 'binance-spot-eth-liquidation-cohorts-v2.1',
    enabledEnv: 'OPEN_LIQUIDITY_V2_ETH_GAP_DAILY_ENTRY_ENABLED' },
  'INJ-USD': { asset: 'INJ', symbol: 'INJUSDT', priceStepUsd: 0.01,
    modelVersion: 'binance-spot-inj-liquidation-cohorts-v2.1', enabledEnv: 'INJ_ENTRY_MODE' },
  'WLD-USD': { asset: 'WLD', symbol: 'WLDUSDT', priceStepUsd: 0.005,
    modelVersion: 'binance-spot-wld-liquidation-cohorts-v2.1', enabledEnv: 'WLD_ENTRY_MODE' },
  'IMX-USD': { asset: 'IMX', symbol: 'IMXUSDT', priceStepUsd: 0.002,
    modelVersion: 'binance-spot-imx-liquidation-cohorts-v2.1', enabledEnv: 'IMX_ENTRY_MODE' },
  'CRV-USD': { asset: 'CRV', symbol: 'CRVUSDT', priceStepUsd: 0.001,
    modelVersion: 'binance-spot-crv-liquidation-cohorts-v2.1', enabledEnv: 'CRV_ENTRY_MODE' },
  'ARB-USD': { asset: 'ARB', symbol: 'ARBUSDT', priceStepUsd: 0.002,
    modelVersion: 'binance-spot-arb-liquidation-cohorts-v2.1', enabledEnv: 'ARB_ENTRY_MODE' },
  'DOGE-USD': { asset: 'DOGE', symbol: 'DOGEUSDT', priceStepUsd: 0.0002,
    modelVersion: 'binance-spot-doge-liquidation-cohorts-v2.1', enabledEnv: 'DOGE_ZONE_LIVE_ENABLED' },
  'PEPE-USD': { asset: 'PEPE', symbol: 'PEPEUSDT', priceStepUsd: 0.000000005,
    modelVersion: 'binance-spot-pepe-liquidation-cohorts-v2.1', enabledEnv: 'PEPE_ZONE_LIVE_ENABLED' },
  'SOL-USD': { asset: 'SOL', symbol: 'SOLUSDT', priceStepUsd: 0.1,
    modelVersion: 'binance-spot-sol-liquidation-cohorts-v2.1',
    enabledEnv: 'OPEN_LIQUIDITY_V2_SOL_GAP_DAILY_ENTRY_ENABLED' },
  'ZEC-USD': { asset: 'ZEC', symbol: 'ZECUSDT', priceStepUsd: 1,
    modelVersion: 'binance-spot-zec-liquidation-cohorts-v2.1',
    enabledEnv: 'OPEN_LIQUIDITY_V2_ZEC_GAP_DAILY_ENTRY_ENABLED' }
} as const;

// The additional histories below are dashboard-only, never live entry anchors.
export const PURPLE_LINE_SETUPS = {
  ...ARCHIVED_PURPLE_LINE_SETUPS,
  'LINK-USD': { asset: 'LINK', symbol: 'LINKUSDT', priceStepUsd: 0.01,
    modelVersion: 'binance-spot-link-liquidation-cohorts-v2.1', enabledEnv: 'LINK_ZONE_LIVE_ENABLED' },
  'TRX-USD': { asset: 'TRX', symbol: 'TRXUSDT', priceStepUsd: 0.0001,
    modelVersion: 'binance-spot-trx-liquidation-cohorts-v2.1', enabledEnv: 'TRX_ZONE_LIVE_ENABLED' },
  'AVAX-USD': { asset: 'AVAX', symbol: 'AVAXUSDT', priceStepUsd: 0.2,
    modelVersion: 'binance-spot-avax-liquidation-cohorts-v2.1', enabledEnv: 'AVAX_ZONE_LIVE_ENABLED' }
} as const;

export type PurpleLineMarket = keyof typeof PURPLE_LINE_SETUPS;
const AUTOMATIC_SETUPS = { green: 'green-line', atr: 'atr-line', purple: 'purple-green-trail',
  'atr-purple': 'atr-purple-line', 'atr-purple-plus': 'atr-purple-plus-line' } as const;
export type SpotEntrySetup = typeof AUTOMATIC_SETUPS[keyof typeof AUTOMATIC_SETUPS] | 'purple-flex-line';

// Match the Zone replay on these five markets only. Never consult impulse modes at the boundary.
const PURPLE_FALLBACK_MARKETS = new Set(['BTC-USD', 'ETH-USD', 'ZEC-USD', 'LINK-USD', 'TRX-USD', 'AVAX-USD', 'DOGE-USD']);
export function correctionStartSetups(market: string): SpotEntrySetup[] {
  return PURPLE_FALLBACK_MARKETS.has(market) ? ['atr-purple-line', 'purple-green-trail'] : ['atr-purple-line'];
}
export function selectSpotEntrySetups(market: string, configured: SpotEntrySetup[], phase?: 'impulse' | 'correction'): SpotEntrySetup[] {
  return configured.length && phase === 'correction' ? correctionStartSetups(market) : configured;
}

export function spotEntrySetups(market: string): SpotEntrySetup[] {
  return (spotEntryModeStatus(market)?.modes || []).map(mode => AUTOMATIC_SETUPS[mode]);
}

export function spotEntrySetup(market: string): SpotEntrySetup {
  return spotEntrySetups(market)[0] ?? 'green-line';
}

export const spotSetupUsesPurple = (setup: SpotEntrySetup) => setup === 'purple-green-trail' ||
  setup === 'atr-purple-line' || setup === 'atr-purple-plus-line' || setup === 'purple-flex-line';
export const spotSetupUsesAtr = (setup: SpotEntrySetup) => setup === 'atr-line' || setup === 'atr-purple-line';
export const spotSetupLabel = (setup: SpotEntrySetup) => ({ 'green-line': 'Green', 'atr-line': 'ATR',
  'purple-green-trail': 'Purple', 'purple-flex-line': 'Purple Flex',
  'atr-purple-line': 'ATR Purple', 'atr-purple-plus-line': 'ATR Purple+' }[setup]);

export function purpleLineSetupForMarket(market: string) {
  return Object.prototype.hasOwnProperty.call(PURPLE_LINE_SETUPS, market)
    ? PURPLE_LINE_SETUPS[market as PurpleLineMarket] : undefined;
}

export function automaticSpotEntryEnabled(market: string): boolean {
  return spotEntrySetups(market).length > 0;
}

// Retain the existing configuration helper for compatibility.
export const purpleLineEntryEnabled = automaticSpotEntryEnabled;
