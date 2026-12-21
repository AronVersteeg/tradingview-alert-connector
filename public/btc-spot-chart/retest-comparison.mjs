const HOUR = 3_600_000;
const setupModes = new Map([['green-line', 'green'], ['atr-line', 'atr'], ['purple-green-trail', 'purple'],
  ['atr-purple-line', 'atr-purple'], ['atr-purple-plus-line', 'atr-purple-plus']]);
export const setupMode = signal => setupModes.get(signal.setup);

export function executionLink(list, signals, signal, detail) {
  const mode = setupMode(signal);
  const live = signal.position;
  if (!mode || signal.verification !== 'verified' || !live?.id || live.status !== 'CLOSED' ||
      !Number.isFinite(live.execution?.reportedPnl) || !Number.isFinite(live.execution.filledSize) || live.execution.filledSize <= 0 ||
      !Number.isSafeInteger(signal.signalAt) || signal.signalAt % HOUR || signal.closedAt !== signal.signalAt + HOUR ||
      !['long', 'short'].includes(signal.direction) || live.direction !== signal.direction ||
      !Number.isFinite(live.openedAt) || live.openedAt < signal.closedAt || live.openedAt > signal.closedAt + 300_000 ||
      !Number.isFinite(live.closedAt) || live.closedAt <= live.openedAt ||
      signals.filter(row => row.position?.id === live.id || row.closedAt === signal.closedAt).length !== 1)
    return { reason: 'unverified' };

  const end = list.strategy === 'zone' ? list.zone?.verifiedThrough : list.through;
  if (!Number.isFinite(list.from) || !Number.isFinite(end) || !Number.isFinite(list.through))
    return { reason: 'dekking onbekend' };
  const through = Math.min(end, list.through, list.incompleteAt ?? Infinity, list.tracking?.verifiedThrough ?? Infinity);
  if (!Number.isFinite(through)) return { reason: 'dekking onbekend' };
  if (signal.signalAt < list.from || signal.closedAt >= through)
    return { reason: list.strategy === 'zone' ? 'buiten Zone-archief' : 'buiten Retest-dekking' };
  const matches = list.trades.filter(row => row.openedAt === signal.closedAt);
  if (!matches.length) return { reason: 'missing' };
  if (matches.length !== 1) return { reason: 'meerdere modeltrades' };
  const row = matches[0];
  // Retest summary rows use the exact entry hour in milliseconds as their unique id.
  const grouped = list.strategy === 'combo' || list.strategy === 'zone';
  if (row.id !== String(signal.closedAt) || row.direction !== signal.direction ||
      (grouped ? row.entryMode !== mode : list.strategy !== mode || row.entryMode && row.entryMode !== mode) ||
      (row.signalAt ?? (detail?.id === row.id ? detail.signalAt : undefined)) !== signal.signalAt)
    return { reason: 'afwijkend signaal of andere modus' };
  if (detail && (detail.id === row.id || detail.openedAt === row.openedAt) &&
      (detail.id !== row.id || detail.signalAt !== signal.signalAt || detail.openedAt !== row.openedAt ||
       detail.closedAt !== row.closedAt || detail.direction !== row.direction || detail.entryMode !== row.entryMode ||
       detail.status !== row.status || detail.grossPnl !== row.grossPnl || detail.costs?.netPnlUsd !== row.costs?.netPnlUsd ||
       detail.costs?.missingFundingHours !== row.costs?.missingFundingHours))
    return { reason: 'lijst en tradedetail verschillen' };
  if (!['OPEN', 'CLOSED'].includes(row.status) || list.tradeInterruptions?.some(item => item.tradeId === row.id) ||
      row.status === 'CLOSED' && (!Number.isFinite(row.closedAt) || row.closedAt < row.openedAt || row.closedAt > through))
    return { reason: 'onvolledig modelvenster' };
  return { row };
}

// Evidence for a separate panel, never a replacement for a simulated close.
export function actualResults(list, signals, detail) {
  const actual = new Map();
  for (const signal of signals ?? []) {
    const { row } = executionLink(list, signals, signal, detail);
    if (row && list.trades.filter(x => x.id === row.id).length === 1) actual.set(row.id, signal.position);
  }
  return actual;
}

export function compareRetestWithExecution(trade, list, signals, signal) {
  const { row } = executionLink(list, signals, signal, trade);
  if (!row || trade?.status !== 'CLOSED' || trade.id !== row.id) return;
  const live = signal.position;
  const size = live.execution?.filledSize;
  if (live.status !== 'CLOSED' || !Number.isFinite(size) || size <= 0 || !Number.isFinite(trade.size) || trade.size <= 0 ||
    !Number.isFinite(live.execution.reportedPnl) || !Number.isFinite(live.closedAt) || !Number.isFinite(live.exitPrice)) return;

  const factor = size / trade.size;
  const costs = trade.costs;
  const gross = Number.isFinite(trade.grossPnl) ? trade.grossPnl * factor : undefined;
  const net = Number.isFinite(costs?.netPnlUsd) ? costs.netPnlUsd * factor : undefined;
  if (!Number.isFinite(net ?? gross)) return;
  return { live, size, retestPnl: net ?? gross,
    retestBasis: net === undefined ? 'gross' : costs.missingFundingHours === 0 &&
      [costs.entryFeeUsd, costs.exitFeeUsd, costs.fundingPnlUsd].every(Number.isFinite) ? 'net' : 'partial-funding' };
}

// Model delta is comparable only with complete modeled costs and a live position
// whose total opened/closed size equals its peak. Funding still scales in the model.
export function comparableRetestDelta(match) {
  const actual = match?.live?.execution;
  if (actual?.sizeComparable !== true || !Number.isFinite(actual.reportedFunding) || match.retestBasis !== 'net' ||
      !Number.isFinite(match.retestPnl) || !Number.isFinite(actual.reportedPnl)) return;
  return { modelAtLiveSize: match.retestPnl, modelMinusLive: match.retestPnl - actual.reportedPnl };
}

// dYdX reports funding separately. Compare fees on both sides, without assuming
// missing funding was zero or that the historical trading rules were identical.
export function sameSizeBeforeFunding(trade, live) {
  const actual = live?.execution, costs = trade?.costs;
  if (trade?.status !== 'CLOSED' || live?.status !== 'CLOSED' || actual?.sizeComparable !== true ||
      costs?.exitFeeEstimated || ![trade.size, trade.grossPnl, costs?.entryFeeUsd, costs?.exitFeeUsd,
        actual.filledSize, actual.reportedPnl].every(Number.isFinite) || trade.size <= 0 || actual.filledSize <= 0) return;
  const model = (trade.grossPnl - costs.entryFeeUsd - costs.exitFeeUsd) * actual.filledSize / trade.size;
  if (Number.isFinite(model)) return { model, delta: actual.reportedPnl - model };
}
