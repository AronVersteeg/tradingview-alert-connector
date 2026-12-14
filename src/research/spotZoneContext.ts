import { canBridgeContinuation } from './greenContinuation';
import type { RetestContext } from './greenRetest';

const HOUR = 3_600_000;

export function resolveSpotZoneContext(archive: RetestContext, recent: RetestContext | undefined, now: number): RetestContext {
  const close = Math.floor(now / HOUR) * HOUR;
  if (!recent || recent.market !== archive.market || recent.through <= archive.through ||
    recent.through > close || recent.through % HOUR || recent.from % HOUR || recent.from + 2 * HOUR >= recent.through) {
    return archive;
  }
  if (!canBridgeContinuation(archive, recent)) {
    // A verified recent window is useful on its own, but cannot carry an old phase across an unverified seam.
    return { ...recent, from: recent.from + 2 * HOUR,
      signals: recent.signals.filter(signal => signal.closedAt * 1000 > recent.from + 2 * HOUR) };
  }
  return { ...recent, from: archive.from,
    signals: [...archive.signals, ...recent.signals.filter(signal => signal.closedAt * 1000 > archive.through)] };
}
