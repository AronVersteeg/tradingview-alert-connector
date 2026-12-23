import { createHash } from 'crypto';
import { promises as fs } from 'fs';
import { dydxPositionIdentity, type AtrPurpleParent, type DydxPositionIdentity } from './atrPurplePlusLive';
import { retestExecutionPositions } from './dydx_v4/btcTradeReplay';

const HOUR = 3_600_000;
const setups = new Set(['green-line', 'purple-green-trail', 'purple-flex-line', 'atr-line', 'atr-purple-line', 'atr-purple-plus-line']);
type Signal = { signalAt: number; closedAt: number; direction: 'long' | 'short'; setup: string;
  ambiguous?: boolean; identity?: DydxPositionIdentity };

export type RetestReceipt = Omit<Signal, 'ambiguous' | 'identity'> & { market: string; identity: DydxPositionIdentity };

// Keep the exchange creation tuple with the confirmed submission, not its protective order.
// The public decision history is deliberately not used to store private identity data.
export function rememberRetestEntry(market: string, entry: {
  receipts?: RetestReceipt[];
  intent?: { outcome: string; phase?: string; broadcastStartedAt?: string; signature: string;
    signal: { direction: string; setup?: string; time: number; closedAt: number } };
}, position: { market: string; side?: string; size: number; createdAt?: string; createdAtHeight?: string }) {
  const intent = entry.intent;
  const identity = dydxPositionIdentity(position);
  if (!identity || !intent?.signal || intent.outcome !== 'CONFIRMED' || intent.phase !== 'BROADCASTING' ||
      position.market !== market || !Number.isFinite(position.size) || position.size === 0) return;
  const { setup, direction, time, closedAt } = intent.signal;
  const submitted = Date.parse(intent.broadcastStartedAt), opened = Date.parse(identity.createdAt);
  if (!setups.has(setup) || (direction !== 'long' && direction !== 'short') ||
      position.side !== direction.toUpperCase() || (position.size > 0) !== (direction === 'long') ||
      intent.signature !== [market, 'GAP_DAILY', time, direction].join('|') ||
      !Number.isSafeInteger(time) || time <= 0 || time % 3600 || closedAt !== time + 3600 ||
      !(closedAt * 1000 <= submitted && submitted <= opened && opened <= closedAt * 1000 + 300_000)) return;
  const receipts = Array.isArray(entry.receipts) ? entry.receipts : [];
  entry.receipts = [...receipts.slice(-511), { market, setup, direction, signalAt: time * 1000,
    closedAt: closedAt * 1000, identity }];
}

// Project only confirmed evidence. Never expose the intent, order plan or raw account row to the browser.
export function retestSignals(market: string, entry?: {
  decisionHistory?: any[]; atrPurpleParent?: AtrPurpleParent; receipts?: RetestReceipt[];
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
  const placed = new Set<Signal>();
  let pending: any;
  for (const { decision } of entry?.decisionHistory ?? []) {
    // The monitor persists one PLACED decision before and after protective-stop verification.
    // Only collapse that transition, never two placements at different registration times.
    const previous = pending;
    pending = undefined;
    if (decision?.executionOutcome !== 'CONFIRMED' || !['PLACED', 'RECOVERED_AFTER_PARTIAL_EXECUTION'].includes(decision.outcome)) continue;
    if (decision.outcome === 'PLACED' && decision.executionPhase === 'BROADCASTING' &&
        Number.isFinite(Date.parse(decision.at))) {
      if (decision.protectionOutcome === 'PENDING_VERIFICATION') pending = decision;
      else if (previous && decision.protectionOutcome &&
          ['at', 'direction', 'setup', 'candleStartedAt', 'candleClosedAt', 'reason']
            .every(k => previous[k] === decision[k])) continue;
    }
    const index = signals.length;
    add(Date.parse(decision.candleStartedAt), Date.parse(decision.candleClosedAt), decision.direction, decision.setup);
    if (decision.outcome === 'PLACED' && signals[index]) placed.add(signals[index]);
  }
  const intent = entry?.intent;
  if (intent?.outcome === 'CONFIRMED' && intent.signal) {
    const { time, closedAt, direction, setup } = intent.signal;
    if (intent.signature === [market, 'GAP_DAILY', time, direction].join('|')) {
      add(time * 1000, closedAt * 1000, direction, setup, true);
    }
  }
  // A receipt survives rotation of both the last intent and the rolling decisions.
  const seen = new Set<number>();
  for (const proof of Array.isArray(entry?.receipts) ? entry.receipts : []) {
    const identity = proof?.identity && dydxPositionIdentity(proof.identity);
    if (!identity || proof.market !== market) continue;
    add(proof.signalAt, proof.closedAt, proof.direction, proof.setup, true);
    const row = signals.find(s => s.signalAt === proof.signalAt && s.closedAt === proof.closedAt &&
      s.direction === proof.direction && s.setup === proof.setup);
    if (!row) continue;
    if (seen.has(row.closedAt)) row.ambiguous = true;
    seen.add(row.closedAt);
    row.identity = identity;
  }
  // Older states only retained the position of the latest ATR Purple parent.
  const parent = entry?.atrPurpleParent;
  // Recovery may have adopted a position by proximity. A confirmed intent alone
  // is not proof that the original placement produced that position.
  if (parent?.position) {
    const row = signals.find(s => placed.has(s) && !s.ambiguous && s.setup === 'atr-purple-line' &&
      s.direction === parent.direction && s.closedAt === parent.signalClosedAt);
    const identity = dydxPositionIdentity(parent.position);
    if (row && identity) {
      if (row.identity && (row.identity.createdAt !== identity.createdAt ||
          row.identity.createdAtHeight !== identity.createdAtHeight)) row.ambiguous = true;
      else row.identity = identity;
    }
  }
  return signals.sort((a, b) => b.closedAt - a.closedAt);
}

// Optional operator-provided evidence for placements predating the receipt journal.
// Never load a price or a P&L from disk: the authenticated reader still requires
// the corresponding fully closed position in the current account's Indexer data.
export async function withHistoricalReceipts(market: string, address: string, current: Signal[]) {
  const file = 'data/retest-entry-proof.json';
  let raw: string;
  try {
    raw = await fs.readFile(file, 'utf8');
  } catch (error) {
    if (error.code === 'ENOENT') return current;
    throw error;
  }
  const archive = JSON.parse(raw);
  const account = createHash('sha256').update('retest|0|' + address).digest('hex');
  if (archive?.version !== 1 || archive.account !== account || !Array.isArray(archive.receipts) ||
      archive.receipts.length > 512) throw new Error('Invalid Retest evidence archive');
  const receipts = archive.receipts.filter((r: RetestReceipt) => r?.market === market);
  const history = retestSignals(market, { receipts });
  if (history.length !== receipts.length || history.some(s => !s.identity || s.ambiguous))
    throw new Error('Invalid historical Retest receipt');
  const result = current.map(s => ({ ...s }));
  for (const proof of history) {
    const same = result.filter(s => s.closedAt === proof.closedAt);
    if (!same.length) { result.push(proof); continue; }
    const [row] = same;
    if (same.length !== 1 || row.direction !== proof.direction || row.setup !== proof.setup ||
        row.signalAt !== proof.signalAt || row.identity && (row.identity.createdAt !== proof.identity.createdAt ||
          row.identity.createdAtHeight !== proof.identity.createdAtHeight)) {
      for (const conflict of same) conflict.ambiguous = true;
    } else if (!row.ambiguous) row.identity = proof.identity;
  }
  return result.sort((a, b) => b.closedAt - a.closedAt);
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
  return { market, signals: linked, unlinked: closed.length - verified };
}

// The Indexer sorts by opening time. Keep a complete timestamp group on each page
// so that two positions on a page boundary cannot appear to be one unique match.
export async function readRetestExecutions(market: string, signals: Signal[],
    getPage: (limit: number, before?: string) => Promise<any[]>) {
  const targets = signals.filter(s => !s.ambiguous && s.identity).map(s => Date.parse(s.identity.createdAt));
  if (!targets.length) return reconcileRetestExecutions(market, signals, []);
  const since = Math.min(...targets), limit = 100;
  const rows: any[] = [];
  let before: string | undefined;
  for (let page = 0; page < 50; page++) {
    const batch = await getPage(limit, before);
    if (!Array.isArray(batch) || batch.length > limit) throw new Error('Invalid Indexer response');
    if (before && Date.parse(batch[0]?.createdAt) !== Date.parse(before)) throw new Error('Missing Indexer overlap');
    let oldest = before ? Date.parse(before) : Infinity;
    for (const row of batch) {
      const time = Date.parse(row?.createdAt);
      if (!Number.isFinite(time) || time > oldest) throw new Error('Invalid Indexer order');
      oldest = time;
    }
    const done = batch.length < limit || oldest < since;
    for (const row of batch) {
      if (row.market === market && (done || Date.parse(row.createdAt) > oldest)) rows.push(row);
    }
    if (done) return reconcileRetestExecutions(market, signals, rows);
    if (before && oldest >= Date.parse(before)) throw new Error('Indexer cursor stalled');
    before = new Date(oldest).toISOString();
  }
  throw new Error('Indexer history truncated');
}
