import express from 'express';
import path from 'path';
import { binanceSpotChartFeed, ethSpotChartFeed, injSpotChartFeed, solSpotChartFeed, wldSpotChartFeed, imxSpotChartFeed, crvSpotChartFeed, arbSpotChartFeed, linkSpotChartFeed, trxSpotChartFeed, avaxSpotChartFeed, dogeSpotChartFeed, pepeSpotChartFeed, zecSpotChartFeed } from '../services/binanceSpotChart';
import { binanceCooldownHttpResponse } from '../services/binanceHttp';
import { btcFractalProjectionFeed, ethFractalProjectionFeed, injFractalProjectionFeed, solFractalProjectionFeed, wldFractalProjectionFeed, imxFractalProjectionFeed, crvFractalProjectionFeed, arbFractalProjectionFeed, linkFractalProjectionFeed, trxFractalProjectionFeed, avaxFractalProjectionFeed, dogeFractalProjectionFeed, pepeFractalProjectionFeed, zecFractalProjectionFeed } from '../services/btcFractalProjections';
import { btcIntrusionFuturesDeltaFeed, ethIntrusionFuturesDeltaFeed, injIntrusionFuturesDeltaFeed, solIntrusionFuturesDeltaFeed, wldIntrusionFuturesDeltaFeed, imxIntrusionFuturesDeltaFeed, crvIntrusionFuturesDeltaFeed, arbIntrusionFuturesDeltaFeed, linkIntrusionFuturesDeltaFeed, trxIntrusionFuturesDeltaFeed, avaxIntrusionFuturesDeltaFeed, dogeIntrusionFuturesDeltaFeed, pepeIntrusionFuturesDeltaFeed, zecIntrusionFuturesDeltaFeed, validateDeltaHours } from '../services/intrusionFuturesDelta';
import { btcIntrusionSpotPocFeed, ethIntrusionSpotPocFeed, injIntrusionSpotPocFeed, solIntrusionSpotPocFeed, wldIntrusionSpotPocFeed, imxIntrusionSpotPocFeed, crvIntrusionSpotPocFeed, arbIntrusionSpotPocFeed, linkIntrusionSpotPocFeed, trxIntrusionSpotPocFeed, avaxIntrusionSpotPocFeed, dogeIntrusionSpotPocFeed, pepeIntrusionSpotPocFeed, zecIntrusionSpotPocFeed, validatePocHour } from '../services/intrusionSpotPoc';

export const btcSpotChartRouter = express.Router();

for (const [asset, feed] of [['btc', btcIntrusionSpotPocFeed], ['eth', ethIntrusionSpotPocFeed], ['inj', injIntrusionSpotPocFeed],
  ['sol', solIntrusionSpotPocFeed], ['wld', wldIntrusionSpotPocFeed], ['imx', imxIntrusionSpotPocFeed], ['crv', crvIntrusionSpotPocFeed], ['arb', arbIntrusionSpotPocFeed], ['link', linkIntrusionSpotPocFeed], ['trx', trxIntrusionSpotPocFeed], ['avax', avaxIntrusionSpotPocFeed], ['doge', dogeIntrusionSpotPocFeed], ['pepe', pepeIntrusionSpotPocFeed], ['zec', zecIntrusionSpotPocFeed]] as const) {
  btcSpotChartRouter.get(`/open-liquidity/v2/${asset}-intrusion-spot-poc`, async (req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    let hour: number;
    try {
      if (typeof req.query.hour !== 'string' || !/^\d{1,10}$/.test(req.query.hour)) throw new Error('Invalid hour.');
      hour = validatePocHour(Number(req.query.hour));
    } catch {
      res.status(400).send({ ok: false, error: 'Supply one closed Spot candle-open hour as Unix seconds.' });
      return;
    }
    try { res.send(await feed.snapshot(hour)); }
    catch { res.status(503).send({ ok: false, error: 'Spot POC annotation unavailable.' }); }
  });
}

btcSpotChartRouter.use('/assets/btc-spot-chart', express.static(
  path.join(process.cwd(), 'public', 'btc-spot-chart'), { index: false, maxAge: 0 }
));

for (const [asset, feed] of [['btc', btcIntrusionFuturesDeltaFeed], ['eth', ethIntrusionFuturesDeltaFeed], ['inj', injIntrusionFuturesDeltaFeed],
  ['sol', solIntrusionFuturesDeltaFeed], ['wld', wldIntrusionFuturesDeltaFeed], ['imx', imxIntrusionFuturesDeltaFeed], ['crv', crvIntrusionFuturesDeltaFeed], ['arb', arbIntrusionFuturesDeltaFeed], ['link', linkIntrusionFuturesDeltaFeed], ['trx', trxIntrusionFuturesDeltaFeed], ['avax', avaxIntrusionFuturesDeltaFeed], ['doge', dogeIntrusionFuturesDeltaFeed], ['pepe', pepeIntrusionFuturesDeltaFeed], ['zec', zecIntrusionFuturesDeltaFeed]] as const) {
  btcSpotChartRouter.get(`/open-liquidity/v2/${asset}-intrusion-futures-delta`, async (req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    const query = req.query.hours;
    let hours: number[];
    try {
      if (typeof query !== 'string' || query.length > 100 || !/^\d+(,\d+){0,7}$/.test(query)) throw new Error('Invalid hours.');
      hours = validateDeltaHours(query.split(',').map(Number));
    } catch {
      res.status(400).send({ ok: false, error: 'Supply 1-8 closed candle-open hours as Unix seconds.' });
      return;
    }
    try { res.send(await feed.snapshot(hours)); }
    catch { res.status(503).send({ ok: false, error: 'Futures delta annotations unavailable.' }); }
  });
}

for (const [asset, candles, fractals] of [
  ['btc', binanceSpotChartFeed, btcFractalProjectionFeed],
  ['eth', ethSpotChartFeed, ethFractalProjectionFeed],
  ['inj', injSpotChartFeed, injFractalProjectionFeed],
  ['sol', solSpotChartFeed, solFractalProjectionFeed],
  ['wld', wldSpotChartFeed, wldFractalProjectionFeed],
  ['imx', imxSpotChartFeed, imxFractalProjectionFeed],
  ['crv', crvSpotChartFeed, crvFractalProjectionFeed],
  ['arb', arbSpotChartFeed, arbFractalProjectionFeed],
  ['link', linkSpotChartFeed, linkFractalProjectionFeed],
  ['trx', trxSpotChartFeed, trxFractalProjectionFeed],
  ['avax', avaxSpotChartFeed, avaxFractalProjectionFeed],
  ['doge', dogeSpotChartFeed, dogeFractalProjectionFeed],
  ['pepe', pepeSpotChartFeed, pepeFractalProjectionFeed],
  ['zec', zecSpotChartFeed, zecFractalProjectionFeed]
] as const) {
  btcSpotChartRouter.get(`/open-liquidity/v2/${asset}-spot-candles`, async (req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.setHeader('Access-Control-Allow-Origin', '*');
    const before = req.query.before === undefined ? undefined : Number(req.query.before);
    if (before !== undefined && (!Number.isSafeInteger(before) || before <= 0 || before > Date.now())) {
      res.status(400).send({ ok: false, error: 'before must be a past Unix timestamp in milliseconds.' });
      return;
    }
    try {
      res.send(await candles.page(before));
    } catch (error) {
      const cooldown = binanceCooldownHttpResponse(error);
      if (cooldown) {
        res.setHeader('Retry-After', cooldown.retryAfter);
        res.status(cooldown.status).send(cooldown.body);
        return;
      }
      res.status(502).send({ ok: false, error: error instanceof Error ? error.message : String(error) });
    }
  });

  btcSpotChartRouter.get(`/open-liquidity/v2/${asset}-spot-fractal-projections`, async (_req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.setHeader('Access-Control-Allow-Origin', '*');
    try {
      res.send(await fractals.snapshot());
    } catch (error) {
      const cooldown = binanceCooldownHttpResponse(error);
      if (cooldown) res.setHeader('Retry-After', cooldown.retryAfter);
      res.status(503).send(cooldown?.body || {
        ok: false, error: error instanceof Error ? error.message : String(error)
      });
    }
  });
}
