import axios from 'axios';
import { binanceGet, BinanceCooldownError, binanceCooldownHttpResponse, binanceRateLimitUntil, isBinanceRateLimitError, binanceRequestWeight } from '../src/services/binanceHttp';

describe('Binance REST rate-limit handling', () => {
  test('a recently resolved latest Spot read cannot be reused across the hour', async () => {
    const hour = Date.parse('2026-12-04T11:00:00Z');
    const clock = jest.spyOn(Date, 'now').mockReturnValue(hour - 900);
    const request = jest.spyOn(axios, 'get').mockResolvedValueOnce({ data: ['before'] })
      .mockResolvedValueOnce({ data: ['after'] });
    const url = 'https://api.binance.com/api/v3/klines';
    const config = { params: { symbol: 'BTCUSDT', interval: '1h', limit: 1000 } };
    try {
      expect((await binanceGet(url, config)).data).toEqual(['before']);
      clock.mockReturnValue(hour + 100);
      expect((await binanceGet(url, config)).data).toEqual(['after']);
      expect((await binanceGet(url, config)).data).toEqual(['after']);
      expect(request).toHaveBeenCalledTimes(2);
    } finally {
      request.mockRestore();
      clock.mockRestore();
    }
  });
  test('returns an explicit temporary-unavailability response for known cooldowns only', () => {
    const until = Date.now() + 15_000;
    const error = new BinanceCooldownError('fapi.binance.com', until);
    expect(binanceCooldownHttpResponse(error)).toEqual({
      status: 503,
      retryAfter: '15',
      body: { ok: false, unavailable: true, error: error.message, retryAt: new Date(until).toISOString() }
    });
    expect(binanceCooldownHttpResponse(new Error('unexpected network failure'))).toBeUndefined();
    expect(binanceCooldownHttpResponse(new BinanceCooldownError('fapi.binance.com', Date.now() - 1))?.retryAfter).toBe('1');
  });
  test('accounts for weighted Futures candle and depth requests', () => {
    expect(binanceRequestWeight('https://fapi.binance.com/fapi/v1/klines', { params: { limit: 12 } })).toBe(1);
    expect(binanceRequestWeight('https://fapi.binance.com/fapi/v1/klines', { params: { limit: 1500 } })).toBe(10);
    expect(binanceRequestWeight('https://fapi.binance.com/fapi/v1/depth', { params: { limit: 500 } })).toBe(10);
    expect(binanceRequestWeight('https://api.binance.com/api/v3/aggTrades', { params: { limit: 1000 } })).toBe(4);
  });
  test('recognizes Binance code -1003 and honors the longest cooldown', () => {
    const now = Date.parse('2026-08-26T14:13:14.000Z');
    const bannedUntil = Date.parse('2026-08-26T14:29:57.922Z');
    const error = {
      response: {
        status: 418,
        headers: { 'retry-after': '1004' },
        data: {
          code: -1003,
          msg: `Way too many requests; IP banned until ${bannedUntil}.`
        }
      }
    };

    expect(isBinanceRateLimitError(error)).toBe(true);
    expect(binanceRateLimitUntil(error, now)).toBe(now + 1_004_000);
  });

  test('recognizes HTTP 429 without a Binance response body', () => {
    const now = Date.parse('2026-08-26T14:13:14.000Z');
    const error = { response: { status: 429, headers: { 'retry-after': '60' } } };

    expect(isBinanceRateLimitError(error)).toBe(true);
    expect(binanceRateLimitUntil(error, now)).toBe(now + 60_000);
  });
});
