import { createHash } from 'crypto';

type ReadPage = (limit: number, beforeOrAt?: string) => Promise<unknown>;
type Position = {
  id: string;
  market: string;
  direction: 'LONG' | 'SHORT';
  openedAt: number;
  closedAt: number;
  realizedPnl: string | null;
  netFunding: string | null;
  sumOpen: string | null;
  entryPrice: string | null;
  exitPrice: string | null;
};

const PAGE = 500;
const digest = (value: string) => createHash('sha256').update(value).digest('hex');
function amount(value: unknown): string | null {
  if (value == null) return null;
  if ((typeof value !== 'string' && typeof value !== 'number') ||
      !/^-?\d+(?:\.\d+)?$/.test(String(value)) || !Number.isFinite(Number(value))) {
    throw new Error('Invalid Indexer amount');
  }
  return String(value);
}

function closedPosition(row: any): Position {
  const openedAt = Date.parse(row.createdAt);
  const closedAt = Date.parse(row.closedAt);
  if (!(row.subaccountNumber === 0 || row.subaccountNumber === '0') ||
      !/^[a-zA-Z0-9._/-]{2,40}$/.test(row.market ?? '') ||
      !['LONG', 'SHORT'].includes(row.side) || !/^\d+$/.test(row.createdAtHeight) ||
      !Number.isFinite(openedAt) || !Number.isFinite(closedAt) || closedAt < openedAt ||
      row.status !== 'CLOSED' || !/^-?0(?:\.0+)?$/.test(amount(row.size) ?? '')) {
    throw new Error('Invalid closed position');
  }
  return {
    id: digest([row.market, row.side, row.createdAtHeight, openedAt].join('|')),
    market: row.market, direction: row.side, openedAt, closedAt,
    realizedPnl: amount(row.realizedPnl), netFunding: amount(row.netFunding),
    sumOpen: amount(row.sumOpen), entryPrice: amount(row.entryPrice), exitPrice: amount(row.exitPrice)
  };
}

type Book = Map<string, Position>;
type Snapshot = { checkedAt: number; book: Book; revision: string };

// One instance per wallet, shared only across authorised market requests. The Indexer
// cursor is based on OPEN time: a position closed today can occur on the oldest page.
export class ClosedAccountHistory {
  private snapshot?: Snapshot;
  private changes?: { from: string; rows: Position[] };
  private pending?: Promise<void>;
  private retryAfter = 0;

  constructor(private read: ReadPage, private now = Date.now) {}

  private async refresh() {
    const book: Book = new Map();
    const previous = this.snapshot;
    const added: Position[] = [];
    let cursor: number | undefined;
    for (let page = 0; ; page++) {
      if (page >= 100) throw new Error('Position history limit');
      const rows = await this.read(PAGE, cursor === undefined ? undefined : new Date(cursor).toISOString());
      if (!Array.isArray(rows) || rows.length > PAGE) throw new Error('Invalid Indexer page');
      if (!rows.length) break;
      let oldest = cursor ?? Infinity;
      for (const raw of rows) {
        const row = closedPosition(raw);
        if (row.openedAt > oldest) throw new Error('Invalid Indexer cursor');
        oldest = row.openedAt;
        const duplicate = book.get(row.id);
        if (duplicate) {
          if (JSON.stringify(duplicate) !== JSON.stringify(row)) throw new Error('Conflicting position');
          continue;
        }
        const old = previous?.book.get(row.id);
        if (old && JSON.stringify(old) === JSON.stringify(row)) book.set(row.id, old);
        else {
          book.set(row.id, row);
          added.push(row);
        }
      }
      // Repeat the boundary to include ties, then explicitly probe the next millisecond.
      if (cursor === oldest && rows.length === PAGE) throw new Error('Saturated Indexer cursor');
      cursor = cursor === oldest ? oldest - 1 : oldest;
    }
    if (previous) {
      for (const id of previous.book.keys()) {
        if (!book.has(id)) throw new Error('Closed position disappeared');
      }
    }
    const checkedAt = this.now();
    if (previous && !added.length) {
      previous.checkedAt = checkedAt;
      return;
    }
    const hash = createHash('sha256');
    for (const row of book.values()) hash.update(JSON.stringify(row));
    this.changes = previous ? { from: previous.revision, rows: added } : undefined;
    this.snapshot = { checkedAt, book, revision: hash.digest('hex') };
  }

  async forMarket(market: string, since?: string) {
    if (!this.snapshot || this.now() - this.snapshot.checkedAt >= 60_000) {
      if (this.now() < this.retryAfter) throw new Error('Indexer unavailable');
      if (!this.pending) this.pending = this.refresh().catch(error => {
        this.retryAfter = this.now() + 15_000;
        throw error;
      }).finally(() => { this.pending = undefined; });
      await this.pending;
    }
    const { book, revision, checkedAt } = this.snapshot!;
    const upsert = !!since && (since === revision || since === this.changes?.from);
    const rows = !upsert ? [...book.values()] : since === revision ? [] : this.changes!.rows;
    return {
      market, source: 'dydx-indexer-closed', subaccountNumber: 0, checkedAt, revision, upsert,
      positions: rows.filter(x => x.market === market)
    };
  }
}
