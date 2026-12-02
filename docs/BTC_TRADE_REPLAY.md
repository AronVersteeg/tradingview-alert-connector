# Strategy Retest and BTC Trade Replay

## Dashboard: Green and Purple Retest

All nine Binance Spot Public V2 pairs show a hypothetical retest, not
dYdX account positions. For each market, the archive is reconstructed from
its own Binance USDT Spot and corresponding dYdX USD 1H candles. Green and
directional Yellow signals are computed with the same causal cohort model
as the recent native Public V2 frames, not with older filtered chart markers.
No historical account orders or fills are used.
Each trade is rendered in one chart, including the signal hour, entry, Yellow
checks, pivot/confirmation, initial and updated stop, and exit candle.

Green requires a Spot intrusion and a gap close break. Purple additionally
requires a same-direction intrusion and the first 1H close through a previously
confirmed Daily level on that candle. Purple reconstructs the available Daily
history at each signal using the same Williams and close-break projection as
the live chart. Both modes share the stop rules, but simulate positions and
P&L separately, over the same market-specific time range.

- The model starts flat at the beginning of this window, allows one position at
  a time, and does not trigger another entry while one is running.
- Entry uses the next dYdX hour open as a fill proxy. Sizing uses the live fractal
  selector and a fixed $15 simulated price-risk budget, capped by distance to
  the body-open stop. It does not model historical collateral, exchange depth,
  execution latency, slippage or tick/size rounding.
- The initial stop is the exact dYdX signal-body open. A later same-direction
  Yellow can tighten only to a usable dYdX fractal known at that close. Stops
  affect following candles only. An existing stop hit inside an hour takes
  precedence over the Yellow at its end. No TPs. An adverse opening gap exits
  at the adverse open. The exact intrabar exit time is unknown.
- If an open position reaches a missing or unusable dYdX hour, the trade is
  incomplete, has no exit or P&L, and its chart stops before the missing hour.
  When more archived candles are available, the retest resumes from flat:
  the later segment does not assume the previous position survived. A gap
  without later archived candles still stops the retest. Exchange stop
  execution can differ from the simulated OHLC stop hit.
- The trade picker, total and Spot loss markers use estimated net P&L; the
  selected trade shows gross P&L, fees and funding separately. Both market
  entry and stop-market exit pay the current dYdX tier-1 taker benchmark
  (500 ppm = 0.05% of each fill's own USD notional, verified on mainnet).
  Historical fee schedules, account tiers, rebates and promotions are not
  reconstructed. An open trade uses the last available dYdX close and includes
  an estimated exit fee; it is still unrealized. Incomplete trades have no
  estimate and are excluded from totals.
- The year filter shows closed trades by the exit candle's year in
  Europe/Amsterdam. Its P&L total excludes open positions, matching the
  realized annual figures. “All years” retains the existing retest view,
  including the estimated open result when available. Filtering never reruns
  a strategy or resets simulated positions at year-end.
- Funding is the actual published market funding rate times the matching
  dYdX oracle price, times position size and the direction sign. The replay
  assumes entry just after the opening tick; an exit at the opening gap
  skips that hour's tick while an intrabar stop includes it. Missing ticks
  are flagged; partial results include only the available funding. No slippage
  or liquidation costs are modeled. The ATR Purple+ entry selection remains
  based on the existing gross-outcome rule; only the displayed P&L changes.
- The toolbar shows the default budget and accepts a temporary USD budget per
  trade. Size, initial price risk, fees, funding and P&L scale proportionally in the browser.
  This leaves all signal, entry, stop and exit prices unchanged and does not
  touch the live configuration. Clearing the field restores the default.

The retest is read-only, loaded on request, and cached for 60 seconds with a
bounded number of results. It has
no dYdX account reads or writes and never invokes order placement. The recent
500-hour Spot window can extend the archive when at least 24 overlapping
hours agree on Green and Yellow events, and dYdX has consecutive new candles.
Both periods are simulated together, so an open position cannot reset at the
join. Without a verified join the dashboard explicitly shows the archive cutoff.
With no usable archive it falls back to the recent window only.

The bundled archives begin in November or December 2023 for BTC, ETH, SOL,
ARB, CRV and WLD, in March 2024 for INJ and IMX, and in November 2024 for ZEC.
The start is limited by the market's own available Binance Spot and usable
dYdX v4 hours, with warmup for the fractal and cohort models. Earlier candles
can warm up a model but cannot create entries before the stated start.

The public endpoint is `GET /open-liquidity/v2/green-retest?market=ETH-USD`
with optional `strategy=green` (default), `purple`, `atr`, `atr-purple`,
or `atr-purple-plus`, and optional
`id`. The older BTC-only URL remains an alias for BTC Green. Refresh
each `research-data/*-green-retest-history.json` from the repository root
before the recent window no longer overlaps it. No heavy historical downloads
or rebuilding run on Render. Pass explicit UTC bounds for a reproducible build:

```shell
node -r ts-node/register scripts/build-green-retest-history.ts ETH-USD 2025-10-11T02:00:00Z 2026-11-19T20:00:00Z
node -r ts-node/register scripts/build-purple-retest-history.ts ETH-USD
```

The Green builder warms up the Spot model with 8,760 consecutive candles.
The Purple builder uses that archive and writes a small signal sidecar for
the same period, without duplicating the dYdX history. Missing dYdX source
hours are left blank, never filled with Binance prices.

To extend a previously bundled archive backwards, use
`scripts/extend-dashboard-retest-history.ts <verified-sources> <staging-dir>`.
The verified input contains `<ASSET>.json` with that market's Spot 1H and Daily
candles and native dYdX v4 1H candles. The builder checks one week of overlap
for Green, Yellow, Purple and ATR and compares the corresponding normalized
dYdX candles. It prepends history without replacing existing rows or signals.
For older hours without order-book mids, the indexer's trade OHLC is usable
only when it recorded a real trade; an unpriced hour is not a flat candle.
The one verified Binance Spot maintenance gap is only accepted in pre-signal
warmup; dates with missing Spot data cannot produce historical signals.

The bundled funding sidecars are built offline from the public
[dYdX Indexer historical funding endpoint](https://docs.dydx.exchange/api_integration-clients/indexer_client).
Run `node -r ts-node/register/transpile-only scripts/build-retest-funding.ts <staging-dir> [last-hour-utc]`
to refresh the data. The retest does not make additional live funding requests
on Render; funding after the last bundled hour is explicitly partial.

## Legacy Protected Account Replay API

The earlier account replay API remains read-only and is not used by the Green
retest panel. It uses the existing dashboard token in the
`X-Webhook-Token` header, never in the URL. Account history is not public or
included in other dashboard payloads.

- Positions are actual BTC-USD positions from the configured dYdX subaccount 0,
  using the indexer's open/close timestamps and average entry/exit prices. These
  are position averages, not individual fill markers. Positions entered outside
  this bot can also appear; no strategy is inferred from an exchange position.
- The latest 100 account positions are requested and up to 16 BTC positions are
  displayed. The candle request runs only when a position is selected and is
  capped at 168 closed 1H candles. Long positions can use the separate exit
  window. Missing candles are not interpolated.
- The chart uses the same dYdX candle normalization as the stop engine. The
  contextual Williams 2/2 markers appear on their pivot only after confirmation;
  they are not evidence that a particular fractal moved a stop.
- The separate bounded journal asynchronously records BTC stop orders that
  the executor sees confirmed through the dYdX indexer. It records observation
  time, not the exact exchange activation time. The plotted dashed stop path
  connects observed levels only; it does not imply continuous coverage or
  extrapolate past the last observation. Older or externally managed stops
  without journal evidence are left blank. Entry and exit markers are aligned
  to the containing candle; the displayed times are from the exchange.

No change to entry rules, order requests, stop selection, retries, trailing,
notifications or position ownership. Chart requests never run inside the
execution or protection checks. No new environment setting is required.

Tests use temporary files and fixtures. The offline
`scripts/check-btc-trade-replay.cjs` verifies desktop/mobile chart pixels and
scrub/play behavior, without starting the live trading service.
