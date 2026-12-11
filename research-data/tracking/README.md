# Verified Retest snapshots

The Spot map, single-mode Retest and Combo use the same verified replay source.
The map uses the same risk scenario as the Retest panel. Simulations and
authenticated dYdX execution evidence are separate.

The bundled extensions bridge the November baseline to 2026-12-11 09:00 UTC.
They are tracking data only. Do not copy them over the execution archive in
`research-data/`: live Green entry gating still reads that original archive.

## Rolling updates

1. Reconstruct the rolling archives using the existing dashboard/Excel refresh.
   Keep and validate at least 24 hours of overlap; do not promote gaps or
   conflicting Spot events. Missing dYdX or funding observations are not zeros.
2. From this checkout run:

   ```powershell
   node -r ts-node/register/transpile-only scripts/publish-retest-tracking.ts <verified-archive-dir> <staging-dir>
   ```

   The command checks each market against its original archive and writes a
   small atomic extension and its revision. It does not publish to Render.
3. Use those same revisions for the Excel refresh. After an authorized
   rollout, a newer verified extension can be placed in
   `data/verified-retest/<asset>.json` on the persistent disk by the existing
   operator without replacing the app or the base archive. Publish files atomically.
4. Compare Excel's revision and cutoff with
   `/open-liquidity/v2/retest-coverage?market=ZEC-USD&window=archive`.
   Repeat per pair. Do not mark the workbook synchronized if either differs.
   A plain request without `window=archive` reports the dashboard's newer
   verified tail when available. That tail is not yet a new Excel snapshot.

The dashboard still verifies the recent overlap before extending, and shows
the last verified cutoff when a source is unavailable. A verified Spot signal
at the cutoff can be shown pending until its dYdX entry hour closes.
