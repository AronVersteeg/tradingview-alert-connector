// Public data by default. Only exact, market-specific opt-ins can activate the Zone monitor.
export const OPTIONAL_ZONE_MARKETS = ['DOGE-USD', 'PEPE-USD', 'LINK-USD', 'TRX-USD', 'AVAX-USD'] as const;
export type OptionalZoneMarket = typeof OPTIONAL_ZONE_MARKETS[number];
export const isOptionalZoneMarket = (market: unknown): market is OptionalZoneMarket =>
  OPTIONAL_ZONE_MARKETS.some(m => m === market);

export function optionalZoneInstrument(value: unknown): boolean {
  const ticker = String(value ?? '').trim().toUpperCase().split(':').pop()!.replace(/[_.\s/-]/g, '');
  return /^(?:1000)?(?:DOGE|PEPE|LINK|TRX|AVAX)(?:USDT?|USDC)?(?:P|PERP)?$/.test(ticker);
}

// Leave the close, five-minute entry/retry window and a drain interval to live markets.
export function paperDataWindow(now = Date.now()) {
  const minute = Math.floor(now / 60000) % 60;
  return minute >= 6 && minute < 57;
}

export const optionalZones = {
  'LINK-USD': { env: 'LINK_ZONE_LIVE_ENABLED', modes: 'atr', delayMs: 35000, step: 1, tick: 0.001 },
  'TRX-USD': { env: 'TRX_ZONE_LIVE_ENABLED', modes: 'green', delayMs: 50000, step: 100, tick: 0.00001 },
  'AVAX-USD': { env: 'AVAX_ZONE_LIVE_ENABLED', modes: 'atr-purple,atr,atr-purple-plus', delayMs: 65000, step: 0.1, tick: 0.001 },
  'DOGE-USD': { env: 'DOGE_ZONE_LIVE_ENABLED', modes: 'green,purple', delayMs: 20000, step: 100, tick: 1e-5 },
  'PEPE-USD': { env: 'PEPE_ZONE_LIVE_ENABLED', modes: 'atr-purple-plus,atr-purple', delayMs: 35000, step: 1e7, tick: 1e-10 }
} as const;

export function zoneOptedIn(market: string) {
  return isOptionalZoneMarket(market) && process.env[optionalZones[market].env] === 'true';
}

// Only the monitor can authorize these exits. JSON alerts cannot supply object identity.
const protectiveExits = new WeakSet<object>();
export function managedExit<T extends { market?: unknown }>(alert: T): T {
  if (isOptionalZoneMarket(alert.market)) protectiveExits.add(alert);
  return alert;
}

export function consumeManagedExit(alert: object) {
  return protectiveExits.delete(alert);
}

export function assertTradableMarket(market: string, automatic: boolean) {
  if (optionalZoneInstrument(market) && !(automatic && zoneOptedIn(market))) {
    throw new Error('Observe-only market or unsupported order action.');
  }
}
