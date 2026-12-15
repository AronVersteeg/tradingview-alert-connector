const ENTRY_WINDOW_MS = 5 * 60_000;

export function compareRetestWithExecution(trade, positions) {
  if (trade?.status !== 'CLOSED' || !Number.isFinite(trade.openedAt) || !Array.isArray(positions)) return;
  const matches = positions.filter(position => position.direction === trade.direction &&
    Number.isFinite(position.openedAt) && position.openedAt >= trade.openedAt && position.openedAt <= trade.openedAt + ENTRY_WINDOW_MS);
  if (matches.length !== 1) return;
  const live = matches[0];
  const size = live.execution?.filledSize;
  if (live.status !== 'CLOSED' || !Number.isFinite(size) || size <= 0 || !Number.isFinite(trade.size) || trade.size <= 0 ||
    !Number.isFinite(live.execution.reportedPnl) || !Number.isFinite(live.closedAt) || !Number.isFinite(live.exitPrice)) return;

  const factor = size / trade.size;
  const costs = trade.costs;
  const gross = Number.isFinite(trade.grossPnl) ? trade.grossPnl * factor : undefined;
  const net = Number.isFinite(costs?.netPnlUsd) ? costs.netPnlUsd * factor : undefined;
  if (!Number.isFinite(net ?? gross)) return;
  return { live, size, retestPnl: net ?? gross,
    retestBasis: net === undefined ? 'gross' : costs.missingFundingHours === 0 ? 'net' : 'partial-funding' };
}

// Model delta is comparable only with complete modeled costs and a live position
// whose total opened/closed size equals its peak. Funding still scales in the model.
export function comparableRetestDelta(match) {
  const actual = match?.live?.execution;
  if (actual?.sizeComparable !== true || match.retestBasis !== 'net' ||
      !Number.isFinite(match.retestPnl) || !Number.isFinite(actual.reportedPnl)) return;
  return { modelAtLiveSize: match.retestPnl, modelMinusLive: match.retestPnl - actual.reportedPnl };
}
