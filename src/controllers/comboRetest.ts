import { isOptionalZoneMarket } from '../services/paperMarkets';
import { Router } from 'express';
import { buildComboRetest, parseComboRetestModes } from '../research/comboRetest';
import { loadRetestMarketTerms, parseRetestSizingQuery, retestSizing } from '../research/retestSizing';
import { PURPLE_LINE_SETUPS, type PurpleLineMarket } from '../services/purpleLineSetup';
import type { TrackingReplay } from '../research/retestTracking';
import { readZoneRetestArchive, readZoneRetestTracking } from '../research/zoneRetest';

export function createComboRetestRouter(readTracking: (market: PurpleLineMarket, archivedOnly?: boolean) => Promise<TrackingReplay>) {
  const router = Router();
  let cached: { key: string; result: ReturnType<typeof buildComboRetest> } | undefined;

  router.get(['/open-liquidity/v2/combo-retest', '/open-liquidity/v2/zone-retest'], async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const market = (typeof req.query.market === 'string' ? req.query.market.toUpperCase() : '') as PurpleLineMarket;
  const zoneRequest = req.path === '/open-liquidity/v2/zone-retest';
  const modes = parseComboRetestModes(req.query.modes, zoneRequest ? 1 : 2);
  const id = req.query.id;
  const inputs = parseRetestSizingQuery(req.query);
  if (!Object.prototype.hasOwnProperty.call(PURPLE_LINE_SETUPS, market) || !modes ||
    (id !== undefined && (typeof id !== 'string' || !/^\d{13}$/.test(id))) ||
    inputs === null || (req.query.window !== undefined && req.query.window !== 'archive')) {
    return res.status(400).send({ error: 'Invalid market, combination or trade.' });
  }
  let sizing;
  if (inputs) {
    try {
      sizing = retestSizing(market, await loadRetestMarketTerms(market), inputs.budget, inputs.equity);
    } catch {
      return res.status(503).send({ error: `${market} dYdX margin and order step unavailable.` });
    }
  }
  try {
    const zone = zoneRequest ? readZoneRetestArchive(market) : undefined;
    const source = zone ? readZoneRetestTracking(market, zone) : await readTracking(market, req.query.window === 'archive');
    const key = `${zoneRequest}|${market}|${modes.join(',')}|${sizing?.cacheKey ?? 'model'}|${JSON.stringify(source.tracking)}`;
    if (cached?.key !== key) cached = { key, result: buildComboRetest(market, modes, sizing, source, zone) };
    const { summary: raw, trades, candles } = cached.result;
    const summary = isOptionalZoneMarket(market) ? { ...raw, simulated: true } : raw;
    if (!id) return res.send({ ...summary, trades: trades.map(
      ({ id, entryMode, entryPhase, direction, signalAt, openedAt, closedAt, status, grossPnl, markToMarket, costs }) =>
        ({ id, entryMode, entryPhase, direction, signalAt, openedAt, closedAt, status, grossPnl, markToMarket, costs })) });
    const trade = trades.find(row => row.id === id);
    if (!trade) return res.status(404).send({ error: 'Trade not found in this combination.' });
    const hour = 3_600_000;
    const from = trade.signalAt - 12 * hour;
    const through = trade.closedAt === undefined
      ? summary.tradeInterruptions.find(row => row.tradeId === id)?.at ?? summary.through
      : Math.min(summary.through, trade.closedAt + 9 * hour);
    return res.send({ ...summary, trade, candles: candles.filter(row => row.time * 1000 >= from && row.time * 1000 < through) });
  } catch {
    return res.status(503).send({ error: zoneRequest ? 'Verified Zone snapshot unavailable.' : 'Combination archive unavailable.' });
  }
  });
  return router;
}
