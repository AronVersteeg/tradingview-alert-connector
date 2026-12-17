import { dydxPositionIdentity, type AtrPurpleParent, type DydxPositionIdentity } from './atrPurplePlusLive';
import { retestExecutionPositions } from './dydx_v4/btcTradeReplay';

const HOUR = 3_600_000;
const setups = new Set(['green-line', 'purple-green-trail', 'atr-line', 'atr-purple-line', 'atr-purple-plus-line']);
type Signal = { signalAt: number; closedAt: number; direction: 'long' | 'short'; setup: string;
  ambiguous?: boolean; identity?: DydxPositionIdentity };

// Project only confirmed evidence. Never expose the intent, order plan or raw account row to the browser.
export function retestSignals(market: string, entry?: {
  decisionHistory?: any[]; atrPurpleParent?: AtrPurpleParent;
  intent?: { signature: string; outcome: string; signal: { time: number; closedAt: number; direction: string; setup?: string } };
}): Signal[] {
  const signals: Signal[] = [];
  function add(signalAt: number, closedAt: number, direction: string, setup: string, intent = false) {
    if (!Number.isSafeInteger(signalAt) || signalAt <= 0 || signalAt % HOUR || closedAt !== signalAt + HOUR ||
        (direction !== 'long' && direction !== 'short') || !setups.has(setup)) return;
    const sameHour = signals.filter(row => row.closedAt === closedAt);
    // The current intent and its corresponding decision are two views of the same submission.
    if (intent && sameHour.some(row => row.direction === direction && row.setup === setup)) return;
    for (const other of sameHour) other.ambiguous = true;
    signals.push({ signalAt, closedAt, direction, setup, ...(sameHour.length && { ambiguous: true }) });
  }
  for (const { decision } of entry?.decisionHistory ?? []) {
    if (decision?.executionOutcome !== 'CONFIRMED' || !['PLACED', 'RECOVERED_AFTER_PARTIAL_EXECUTION'].includes(decision.outcome)) continue;
    add(Date.parse(decision.candleStartedAt), Date.parse(decision.candleClosedAt), decision.direction, decision.setup);
  }
  const intent = entry?.intent;
  if (intent?.outcome === 'CONFIRMED' && intent.signal) {
    const { time, closedAt, direction, setup } = intent.signal;
    if (intent.signature === [market, 'GAP_DAILY', time, direction].join('|')) {
      add(time * 1000, closedAt * 1000, direction, setup, true);
    }
  }
  // Only the ATR Purple parent currently preserves the exchange creation tuple.
  const parent = entry?.atrPurpleParent;
  if (parent?.position) {
    const row = signals.find(s => !s.ambiguous && s.setup === 'atr-purple-line' &&
      s.direction === parent.direction && s.closedAt === parent.signalClosedAt);
    if (row) row.identity = dydxPositionIdentity(parent.position);
  }
  return signals.sort((a, b) => b.closedAt - a.closedAt);
}

export function reconcileRetestExecutions(market: string, signals: Signal[], rows: any[]) {
  const closed = rows.filter(r => r?.market === market && r.subaccountNumber === 0 && r.status === 'CLOSED');
  let verified = 0;
  const linked = signals.map(({ identity, ...signal }) => {
    if (signal.ambiguous || signals.filter(s => s.closedAt === signal.closedAt).length !== 1)
      return { ...signal, verification: 'ambiguous' };
    if (!identity || !dydxPositionIdentity(identity)) return { ...signal, verification: 'missing-identity' };
    const matches = closed.filter(r => r.createdAt === identity.createdAt && r.createdAtHeight === identity.createdAtHeight);
    if (matches.length !== 1) return { ...signal, verification: matches.length ? 'ambiguous' : 'missing-position' };
    const row = matches[0];
    const [position] = retestExecutionPositions([row], market);
    if (!position?.execution || position.direction !== signal.direction ||
        !(row.size === 0 || typeof row.size === 'string' && row.size.trim() && Number(row.size) === 0) ||
        position.openedAt < signal.closedAt || position.openedAt > signal.closedAt + 300_000 ||
        (row.id && closed.some(other => other !== row && other.id === row.id)) ||
        signals.some(s => s.closedAt !== signal.closedAt && s.identity?.createdAt === identity.createdAt &&
          s.identity?.createdAtHeight === identity.createdAtHeight)) return { ...signal, verification: 'unverified' };
    verified++;
    return { ...signal, verification: 'verified', position };
  });
  return { market, signals: linked, unlinked: closed.length - verified, limited: rows.length >= 100 };
}
