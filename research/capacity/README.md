# Offline capacity proof: not a trading component

No service imports, wallet, live adapter, deployment or new sizing rule. Run
`python -B -m unittest discover -s research/capacity -v` from the repository root.
This is a falsifiable contract for a future integration, not an instruction to
install Python or SQLite on Render. It deliberately refuses some safe entries.

## Model

Single authority and persistent local database per network/account/subaccount.
Use one independent connection per transition. BEGIN IMMEDIATE serializes the
read, affordability check and durable reservation. No RPC inside a write lock.
An existing plan is accepted whole or refused; its size, risk and stops are never
changed. The upper cost bound (integer micro-USDC) must come from verified
execution terms including worst admissible price, margin and costs. Synthetic
costs in tests are not quotes. Free collateral is after reflected exposures.
Charge the whole amount for each unresolved intent on either side, with no
offsets. Require one protective stop and room for one overlapping replacement
per unresolved market; include actual open orders and replacement room for
existing covered positions. This models simultaneous replacements; proof of
serialized completion could allow sharing a replacement slot. No actual tier
is assumed. No new entries if replacements are unresolved or protection missing.

Recheck the same identity and fresh capacity inside the existing serialized
submission path before changing held to unknown, then commit before sending.
No blind second broadcast. On restart held/unknown remain debited, without TTL.
Only complete proof of finality and full reconciliation on the exact order
identity permits release in this model, and a tombstone prevents duplicate use.
A missing database is an error. For partial fills immediately protect actual
filled size independently of admission. A new-risk request must not lock or
intercept stop repair, Yellow, cancellation of superseded protection, or exits.
The dispatcher test is synthetic, not a proof of independence in production.

## Why this cannot simply be wired in

- The existing getAccountSnapshot sets updatedAt locally, not from an agreed
  account/validator block. Three order-status requests (limit 100 each) cannot
  prove a complete consistent account snapshot or absence of pending broadcasts.
  The tier estimator is best-effort and does not reserve anything.
- beforeEntrySubmit currently has no immutable client key, good-til height,
  child retry IDs or exact size/price envelope. Persist every attempt before
  its first possible send. Acknowledged, rejected-before-submit and uncertain
  transmissions must be distinguishable after restart. Never correlate by time.
  The model's verified and complete_history fields are trusted test inputs only.
- Implement evidence adapters before any rollout: monotonic common watermarks,
  inclusion/finality, balances, effective tier at current equity, actual open
  and pending orders, identity, fills, costs and stop coverage. Require coherent
  block/sequence plus live quote expiry; do not treat wall-clock freshness as
  confirmation. Reject stale, incomplete or malformed proofs. Stop new risk
  if another writer is not fenced, if the journal is missing or rolled back,
  or if disk authority is uncertain. Start only with verified clean state or
  fully imported unresolved intents. Filesystem durability and single-writer
  ownership across deploys are not demonstrated by local tests.
- This prototype has no transfer of reservations to verified protected open
  positions, no pre-send-abort proof and no multi-child retry protocol. It can
  retain a hold indefinitely; do not solve that with a timeout. It does not
  provide scheduling priority for protection inside the current shared client
  queue. Test these cases through the real client with mocked providers, as
  well as crash injection before/after each durable step, before integration.
- Do not use partial enforcement only for new pairs: every exposure-increasing
  path, including any external/manual writer, must participate or be fenced.
  This changes execution admission for existing pairs and needs separate review.
  Existing reduce-only/protective paths must use trusted internal classification,
  never a user-supplied label or an unchecked reduceOnly flag.
