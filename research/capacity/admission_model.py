"""Offline admission model. No exchange client, credentials, config or order transport."""
import sqlite3
from contextlib import contextmanager, closing
from dataclasses import dataclass

class Blocked(Exception):
    pass

def require(condition):
    if not condition:
        raise Blocked("no verified capacity")

def positive(n):
    return type(n) is int and n > 0

@dataclass(frozen=True)
class Snapshot:
    account: str  # includes network + subaccount
    height: int
    expires: int
    free: int  # integer micro-USDC, net of confirmed positions
    stateful: int  # lower of actual tier and existing client limit
    open_orders: int  # all markets, includes protective stops
    short_term_free: int
    positions: frozenset
    covered: frozenset  # independently verified full reduce-only stops
    verified: bool  # model input; not an exchange attestation
    replacements_pending: int = 0

@dataclass(frozen=True)
class Intent:
    account: str
    signal: str
    market: str
    side: str
    client_key: str  # full unique exchange order identity
    ceiling: int  # verified upper bound on margin plus costs, not the SL budget
    lots: int
    deadline: int

@dataclass(frozen=True)
class Evidence:
    intent: Intent
    height: int
    final: bool
    filled_lots: int
    closed_lots: int
    complete_history: bool  # no remaining live/possible execution, all child IDs known

def initialize_empty_fixture(path, account):
    # Not called on restart. A missing store must never look like an empty one.
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE meta(account TEXT PRIMARY KEY, height INTEGER NOT NULL)")
        db.execute("""CREATE TABLE intents(
            signal TEXT PRIMARY KEY, market TEXT NOT NULL, side TEXT NOT NULL,
            client_key TEXT UNIQUE NOT NULL, ceiling INTEGER NOT NULL, lots INTEGER NOT NULL,
            deadline INTEGER NOT NULL, height INTEGER NOT NULL, state TEXT NOT NULL)""")
        db.execute("INSERT INTO meta VALUES (?,0)", (account,))

class Admission:
    def __init__(self, path, clock):
        self.uri = path.resolve().as_uri() + '?mode=rw'
        self.clock = clock

    @contextmanager
    def transaction(self, snap, intent):
        with closing(sqlite3.connect(self.uri, uri=True, timeout=3)) as db, db:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            account, height = db.execute("SELECT account,height FROM meta").fetchone()
            require(account == snap.account == intent.account and bool(account))
            require(snap.verified is True and positive(snap.height) and snap.height >= height)
            require(positive(snap.expires) and self.clock() < snap.expires)
            db.execute("UPDATE meta SET height=?", (snap.height,))
            yield db
            require(self.clock() < snap.expires)

    def check(self, db, snap, intent, already_held):
        require(intent.side in ('long','short') and positive(intent.ceiling) and positive(intent.lots))
        require(all(isinstance(x,str) and x.strip() for x in (intent.signal,intent.market,intent.client_key)))
        require(positive(intent.deadline) and self.clock() < intent.deadline)
        require(positive(snap.free) and positive(snap.stateful) and positive(snap.short_term_free))
        require(type(snap.open_orders) is int and snap.open_orders >= 0)
        require(snap.replacements_pending == 0 and snap.positions == snap.covered)
        require(snap.open_orders >= len(snap.covered) and intent.market not in snap.positions)
        pending = db.execute("SELECT market,ceiling FROM intents WHERE state != 'closed'").fetchall()
        # No netting opposite directions, no credit for a partial fill or for time elapsed.
        require(not any(m in snap.positions for m,_ in pending))
        if not already_held:
            require(not any(m == intent.market for m,_ in pending))
            pending.append((intent.market, intent.ceiling))
        require(sum(cost for _,cost in pending) <= snap.free)
        require(len(pending) <= snap.short_term_free)
        # One stop for every pending market. Hold replacement space per market
        # unless actual serialized acknowledgement can be established.
        require(snap.open_orders + len(pending) + len(snap.positions) + len(pending) <= snap.stateful)

    def reserve(self, snap, i):
        with self.transaction(snap,i) as db:
            self.check(db,snap,i,False)
            require(not db.execute("SELECT 1 FROM intents WHERE signal=? OR client_key=?",
                                   (i.signal,i.client_key)).fetchone())
            db.execute("INSERT INTO intents VALUES(?,?,?,?,?,?,?,?,'held')",
                       (i.signal,i.market,i.side,i.client_key,i.ceiling,i.lots,i.deadline,snap.height))

    def record_unknown_before_send(self, snap, i):
        # Returns only after durable commit. No retry on crash or unknown result.
        with self.transaction(snap,i) as db:
            self.check(db,snap,i,True)
            updated=db.execute("""UPDATE intents SET state='unknown',height=? WHERE state='held'
                AND signal=? AND market=? AND side=? AND client_key=? AND ceiling=? AND lots=? AND deadline=?""",
                (snap.height,i.signal,i.market,i.side,i.client_key,i.ceiling,i.lots,i.deadline))
            require(updated.rowcount == 1)

    def reconcile_closed(self, snap, proof):
        i=proof.intent
        with self.transaction(snap,i) as db:
            require(proof.final is True and proof.complete_history is True and positive(proof.height))
            require(type(proof.filled_lots) is int and type(proof.closed_lots) is int)
            require(0 <= proof.filled_lots == proof.closed_lots <= i.lots)
            require(snap.height >= proof.height and i.market not in snap.positions)
            # Even a complete fill stays charged until closure. This conservative
            # prototype does not implement ownership transfer to a live position.
            updated=db.execute("""UPDATE intents SET state='closed' WHERE state='unknown' AND
                 height<? AND signal=? AND market=? AND side=? AND client_key=? AND ceiling=? AND lots=? AND deadline=?""",
                 (proof.height,i.signal,i.market,i.side,i.client_key,i.ceiling,i.lots,i.deadline))
            require(updated.rowcount == 1)
