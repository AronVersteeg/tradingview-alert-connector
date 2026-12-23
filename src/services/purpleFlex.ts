import type { SpotChartCandle } from './binanceSpotChart';

export type Flow = Omit<SpotChartCandle, 'time' | 'closeTime' | 'takerBuyVolume'> & { takerBuyVolume?: number | null };

// Only test an existing Purple signal. Missing Spot flow is unknown, not zero buying.
export function purpleFlex(candle: Flow, direction: string) {
  if (!candle?.closed || !['long', 'short'].includes(direction)) return null;
  const { high, low, open, close, volume, quoteVolume, takerBuyVolume: buy } = candle;
  const range = high - low;
  if (typeof buy !== 'number' || ![high, low, open, close, volume, quoteVolume, buy].every(Number.isFinite) ||
      low <= 0 || close < low || close > high ||
      range <= 0 || volume <= 0 || quoteVolume <= 0 || buy < 0 || buy > volume || open < low || open > high) return null;
  const sign = direction === 'long' ? 1 : -1;
  const vwap = quoteVolume / volume;
  const tolerance = 8 * Number.EPSILON * high;
  if (vwap < low - tolerance || vwap > high + tolerance) return null;
  const wick = sign === 1 ? open - low : high - open;
  const shift = sign * (vwap - open);
  const delta = sign * (2 * buy / volume - 1);
  return wick <= 0.15 * range + tolerance && shift >= 0.30 * range - tolerance && delta > 0 &&
    (delta >= 0.05 - Number.EPSILON || shift >= 0.45 * range - tolerance);
}
