# BTC Public V2 Entry Mode

```dotenv
BTC_ENTRY_MODE=manual
```

This is the single authoritative BTC entry selector:

| Value | New BTC entries |
| --- | --- |
| `manual` | Saved manual plans only (default when absent). |
| `green` | Binance Spot Public V2 intrusion plus a fresh close beyond the previous gap edge on the same closed 1H candle, after a Purple in the same direction. |
| `purple` | BTC only: Purple entry (same-hour directional intrusion, fresh gap break and fresh Daily close break), with an initial SL at the dYdX signal candle open and later same-direction Yellow-gated fractal trailing. |
| `purple-trail` | Compatibility alias for `purple`; existing deployments keep the same Purple strategy. |
| `atr` | Green plus a directional dYdX break body at least 2x the prior 14-hour Binance Spot ATR. Uses Green protection and trailing. |
| `atr-purple` | Purple plus the same 2x ATR threshold. Uses Purple protection and trailing. |
| `atr-purple,atr-purple-plus` | Either ATR Purple or the first regular Purple in the same direction after the latest live ATR Purple position closes with a verified dYdX loss. |
| `off` | No new BTC entries. Existing positions keep their original management. |

Values are case-insensitive. Unknown values fail closed as `off`; status reports
`entryMode.valid=false`. This is a mode, not a boolean. Deployment never selects
automatic entries when the mode is absent. Change the value in Render and choose **Save and deploy**.
The new value takes effect in the deployed process; it is not an instant
in-process switch.

Automatic modes can be listed with commas. The first matching mode in the list
gets the candle; there is never more than one entry per pair and candle, and
an open position is never replaced or increased. `manual` and `off` must stand
alone. `atr-purple-plus` requires `atr-purple` in the same list. The Plus gate
uses the persisted identity of a confirmed ATR Purple entry and the realized
P&L of that exact dYdX position. An open, unverified, profitable or breakeven
parent cannot arm Plus. Late verification never submits an expired signal or
promotes a subsequent candle over a known earlier eligible candle. Paper replays and pre-deployment trades without a
tracked identity never arm it. These lists also work on the other existing
Public V2 spot pair selectors (`ETH`, `SOL`, `ZEC`, `INJ`, `WLD`, `IMX`, `CRV`, `ARB`).

`purple` no longer selects Green. Select `green` explicitly for that strategy.
Status normalizes both `purple` and the old `purple-trail` value to `mode=purple`.
The internal persisted setup id remains `purple-green-trail`, so renaming the env
value does not reset activation continuity or change ownership/stop management.

## Sources And Execution

Public V2 is the main BTC trading map in every mode. Native BTC intrusion records
and the public Spot chart overlays use Binance **Spot BTCUSDT**, not
Decentrader or Futures. Intrusions are derived by our causal Public V2 cohort
model from Spot candles; they are not an official Binance indicator.

BTC manual triggers also read Binance Spot BTCUSDT closed 1H candles. They never
use the Futures close stream. Their planner is explicitly wired to the existing
BTC Public V2 collector. A missing Public V2 planner fails closed; it cannot
silently fetch Decentrader data. When manual TPs are omitted, new native manual
positions keep using Public V2 zones for subsequent automatic TP refreshes.

Execution remains on dYdX BTC-USD. Both manual and Green use the original
dYdX confirmed 1H fractal for sizing and the exact same-hour closed dYdX body for
the initial stop. Green stops at `open`; manual retains
`open + 0.25 * (close - open)`, both without a buffer. Fractal trailing
only tightens. Existing positions and already-submitted intents retain their
recorded stops. The existing fixed-USD risk, collateral, depth, step/tick and
dynamic-downsizing checks still apply.

Green uses NO_TP / trailing-only. There is no same-hour Daily break, FD or OI entry gate. Only the latest
closed hour within five minutes and closing after activation is eligible. No
historical signal is dispatched when enabling Green or migrating from Purple.
Spot candles and replica OHLC must agree for both hours, and the close must
newly cross the gap edge already known at candle open. The market/model must
match. The chart's simulated positions are visual only: live entry checks
the actual dYdX position and persisted ownership.

The existing `DECENTRADER_AUTO_TRADE_ENABLED` remains the BTC execution master
kill switch. Manual also respects `MANUAL_ENTRY_TP_OVERRIDE_ENABLED`; Green
requires its monitor and protective execution to be enabled. Existing deployed
values need not change when toggling between modes. The old, previously unused
`OPEN_LIQUIDITY_V2_BTC_AUTO_TRADE_ENABLED` is not a second mode switch: explicit
`BTC_ENTRY_MODE=green` is the BTC opt-in. ETH, SOL and ZEC retain their existing
`OPEN_LIQUIDITY_V2_<PAIR>_GAP_DAILY_ENTRY_ENABLED` and
`OPEN_LIQUIDITY_V2_<PAIR>_AUTO_TRADE_ENABLED` flags, now selecting Green. The
existing `OPEN_LIQUIDITY_V2_PURPLE_TRIGGER_EMAIL_ENABLED` switch also controls
new Green trigger emails. ETH, SOL and ZEC now also accept independent
`ETH_ENTRY_MODE`, `SOL_ENTRY_MODE` and `ZEC_ENTRY_MODE` selectors with the same
four choices. When absent, their old entry flags remain the compatibility path.
See [per-pair entry modes](PAIR_ENTRY_MODES.md).
Legacy BTC Delay and Shadow entry handlers cannot compete with these models.

## BTC Purple With Yellow Trailing

Set `BTC_ENTRY_MODE=purple` and keep `DECENTRADER_AUTO_TRADE_ENABLED=true`
and `DECENTRADER_DYNAMIC_SL_LIVE_UPDATES_ENABLED=true`. The entry uses the same
spot Purple evaluator as the chart, on current BTCUSDT Public V2 data only. The
initial stop is exactly the open of the closed dYdX 1H candle matching the Binance
Purple signal hour, without a buffer or minimum-distance widening. It is not the
next candle that opens when the entry order executes. Original confirmed dYdX
fractal sizing and its anchor remain unchanged; the execution risk guard applies
the existing budget to the actual body-open stop and may downsize further.
Missing/stale OHLC or an open on the wrong side of the current oracle blocks entry
instead of substituting a different stop. No TP orders. Existing positions and
already-submitted intents retain their recorded stop; no migration moves their SL.

The stop is active immediately. One later Yellow intrusion close in the same
direction permits one evaluation of the then-valid confirmed dYdX fractal. A gap
or Daily break is not required; a standalone fractal without a Yellow does not
move the stop. The entry Yellow itself is excluded. Only dYdX candles closed by
that Yellow hour can confirm its candidate, and the stop must improve the current
SL. The pivot need not postdate entry. Pending exchange verification retries the
same proposed price while existing protection stays active. Existing automatic
positions adopt the new Yellow gate without resetting their stop or replaying
old events. Manual positions retain their separate management. See
[Yellow trailing](YELLOW_INTRUSION_TRAILING.md) for direction, persistence and
coverage details. The BTC intrusion monitor must remain enabled for fresh events.

For verification, check `execution.entryMode.mode=purple` and
`execution.gapDailyEntry.setup=purple-green-trail` on the public BTC status route.
To roll back for new entries, set `BTC_ENTRY_MODE=green`. Other markets retain
their existing switches and Green entries, with the same Yellow trailing policy.

## Plans, Ownership And Restart Safety

Pausing manual entries does not rewrite, cancel or trigger their stored plans.
They become eligible again in manual mode, under the existing 15-minute manual
freshness policy. Merely having ARMED manual plans does not veto Green.

Neither route adds to or reverses an existing account position. Separate durable
owner states prevent a new route from overtaking a position still managed by
the other route, even if an indexer read appears temporarily flat. Pending automatic
submission state blocks manual; unfinished EXECUTING manual state blocks Green.
Unreadable companion evidence blocks new entries and is never deleted to force
a trade. Existing managers continue reconciling and protecting their positions
regardless of the selected entry mode. No stop, TP ladder or legacy position is
migrated at a switch.

The Public V2 manager also checks existing protection at roughly 1H close +2
seconds, independently of the slower map/entry scan. Missing dYdX candle coverage
or failed checks trigger bounded retries for five minutes; the regular poll is
retained. This does not change the separate manual owner's scheduling or transfer
ownership. Fractal confirmation and tighten-only rules remain unchanged.

Green includes the same durable PREPARING/BROADCASTING checkpoint, fresh unsent
revalidation, uncertain-send duplicate protection and queued signal notifications
as ETH/SOL/ZEC. BTC's manual ownership is checked again at the Green broadcast
boundary. A mode switch, process recovery or apparently flat indexer does not
grant permission to blindly repeat an uncertain order.

The Decentrader map's observations, chart and historical records are not converted
or deleted. Dashed historical Purple reconstruction remains visual only.
Switching entry mode does not change its source. The global
[entry-only notification policy](EMAIL_NOTIFICATIONS.md) suppresses informational
BTC intrusion mail, including when its old email switch is true.

## Read-only Verification

- `GET /open-liquidity/v2/status?market=BTC-USD`: `execution.entryMode`, Green
  readiness, source, initial-stop policy, latest execution attempt and continuity.
- `GET /decentrader/manual-override?market=BTC-USD`: the legacy URL now reports
  `candleSource=Binance Spot BTCUSDT 1H`, the same entry mode, paused status,
  saved plans and the last observed Spot candle. The URL is not a data dependency
  on the Decentrader website.

Tests are offline with mocked exchange mutations and SMTP. No test order, live
mode change, paid infrastructure change or deliberate production memory stress
is required to verify the selector. A single-instance/provider outage or exchange
rejection can still interrupt trading; the switch does not guarantee every fill.
