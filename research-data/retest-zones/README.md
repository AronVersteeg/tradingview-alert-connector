# Zone Retest snapshots (research only)

The phase arrays are per-entry-candle classification **before** the signal:
`[UTC close in ms, 0 correction / 1 impulse, side, Binance Spot close]`.
A Purple signal can start an impulse but its own entry still uses the
correction rules if it was in correction just before the signal. Impulse
ends only once the direction-matching Binance Daily pivot is confirmed
and its actual Spot hourly extreme is at or after the last Purple candle.
The first occurrence of an equal extreme determines the hour.

These nine snapshots were derived from the verified Spot 1h/1d history
and dashboard replay inputs used for the 14 December 2026 zone analysis.
The matching `*.tracking.json` files carry the dYdX candle/funding suffix
and Spot signal suffix for exactly the same window, through 09:00 UTC
(exclusive). The replay validates source alignment and candidate identities
before simulating. The original Combo and live trading never read these
files. This is a fixed verified research window: later live fills are not
silently included, nor are missing candles synthesized. To publish a new
window, regenerate both files per pair together from the same verified
Spot/dYdX replay and revalidate the reference P&L, cutoff, and coverage.
