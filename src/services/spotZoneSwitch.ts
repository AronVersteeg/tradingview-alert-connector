import fs from 'node:fs';
import path from 'node:path';
import { createHash } from 'node:crypto';
import { Anchor, Foundation, newlyConfirmedFoundation, recoverSpotZone, SpotZoneMarket } from './btcZoneEntryFilter';
import { greenRetestSignals } from '../research/greenRetest';
import { recentPurpleRetest } from '../research/purpleRetest';
import { verifiedSpotHours, readPurpleGapBreakSignal } from './greenLineEntry';
import { PURPLE_LINE_SETUPS } from './purpleLineSetup';
import type { BtcPurpleTrailSignal } from './ethGapDailyEntry';

const HOUR = 3_600_000;
const DAY = 24 * HOUR;
type Phase = 'impulse' | 'correction';
type Snapshot = {
  version: 1; market: SpotZoneMarket; modelVersion: string;
  through: number; before: Phase; phase: Phase; changedAt: number;
  anchor: Anchor; foundation?: Foundation; purple?: BtcPurpleTrailSignal;
  frame: string; input: string;
};

const digest = (data: unknown) => createHash('sha256').update(JSON.stringify(data)).digest('hex');
const hour = (value: number) => Number.isSafeInteger(value) && value > 0 && value % HOUR === 0;
const phase = (value: string) => value === 'impulse' || value === 'correction';

function frameKey(row: any, gap: unknown) {
  const prices = [row.open, row.high, row.low, row.close].map(Number);
  if (!prices.every(p => Number.isFinite(p) && p > 0) || gap === undefined) throw new Error('Invalid Spot zone frame.');
  return digest([row.startedAtMs, ...prices, gap]);
}

// Keep this independent of the order state. A torn or incompatible checkpoint
// may trigger a verified rebuild, never an assumed phase or an order replay.
function restore(file: string, market: SpotZoneMarket): Snapshot | undefined {
  try {
    if (fs.statSync(file).size > 65536) return;
    const { state, checksum }: { state: Snapshot; checksum: string } = JSON.parse(fs.readFileSync(file, 'utf8'));
    if (state.version === 1 && state.market === market && state.modelVersion === PURPLE_LINE_SETUPS[market].modelVersion &&
        hour(state.through) && hour(state.changedAt) && state.changedAt <= state.through &&
        hour(state.anchor.closedAt * 1000) && state.anchor.closedAt * 1000 <= state.through &&
        phase(state.before) && phase(state.phase) && checksum === digest(state)) return state;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT' && !(error instanceof SyntaxError || error instanceof TypeError)) throw error;
  }
}

function save(file: string, state: Snapshot) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const tmp = file + '.' + process.pid + '.tmp';
  const fd = fs.openSync(tmp, 'w');
  try {
    fs.writeFileSync(fd, JSON.stringify({ state, checksum: digest(state) }));
    fs.fsyncSync(fd);
  } finally { fs.closeSync(fd); }
  fs.renameSync(tmp, file);
}

// Only the serialized monitor loop advances this clock. HTTP requests never do.
export class SpotZoneSwitch {
  private state?: Snapshot;
  private failed = false;
  constructor(private readonly market: SpotZoneMarket, private readonly file: string) {}

  status(close: number) {
    const s = this.state;
    if (!s || s.through !== close || this.failed) {
      return { through: s?.through ?? null, phase: 'unknown' as const,
        reason: this.failed ? 'verification_failed' : 'awaiting_close' };
    }
    return { through: s.through, phase: s.phase, decisionPhase: s.before, changedAt: s.changedAt,
      purpleClosedAt: s.anchor.closedAt * 1000, foundation: s.foundation };
  }

  async advance(close: number, payload: any, intrusions: any[]): Promise<Snapshot> {
    try {
      const state = await this.next(close, payload, intrusions);
      if (state !== this.state) {
        save(this.file, state);
        console.log('Spot zone verified:', { market: this.market, close, before: state.before,
          phase: state.phase, purple: !!state.purple, delayMs: Date.now() - close });
        this.state = state;
      }
      this.failed = false;
      return state;
    } catch (error) {
      this.failed = true;
      throw error;
    }
  }

  private async next(close: number, payload: any, intrusions: any[]): Promise<Snapshot> {
    const market = this.market;
    // Same native source, symbol, model and consecutive-hour checks as Yellow.
    verifiedSpotHours(market, payload, close);
    if (!hour(close) || !Array.isArray(payload.gaps) || payload.gaps.length !== payload.frames.length ||
        !Array.isArray(payload.zoneSeed) || !Array.isArray(payload.zoneDeltas) ||
        payload.zoneDeltas.length !== payload.frames.length || !payload.zoneDeltas.every(Array.isArray)) {
      throw new Error('Incomplete Spot zone hours.');
    }
    const frame = frameKey(payload.frames.at(-1), payload.gaps.at(-1));
    const prior = frameKey(payload.frames.at(-2), payload.gaps.at(-2));
    const input = digest([prior, frame, intrusions.map(i => [i.timestamp, i.direction, i.signature])]);
    const old = this.state ??= restore(this.file, market);
    if (old && old.through > close) throw new Error('Refusing to rewind Spot zone.');
    if (old?.through === close) {
      if (old.input !== input) throw new Error('Spot zone data changed for a processed hour.');
      return old;
    }

    let anchor: Anchor, foundation: Foundation | undefined, changedAt: number;
    const purple = intrusions.length ? await readPurpleGapBreakSignal(market, payload, intrusions, true) : undefined;
    if (purple && (purple.closedAt * 1000 !== close || purple.close !== Number(payload.frames.at(-1).close))) {
      throw new Error('Mismatched Purple close.');
    }
    const overlap = old && payload.frames.findIndex((f: any) => f.startedAtMs === old.through - HOUR);
    if (old && overlap >= 0 && old.frame === frameKey(payload.frames[overlap], payload.gaps[overlap])) {
      anchor = old.anchor;
      foundation = old.foundation;
      changedAt = old.changedAt;
      if (close > old.through + HOUR) {
        // Validate the contiguous replica; project Daily breaks only for missed candidates.
        const green = greenRetestSignals(market, payload, close);
        const missing = green.signals.filter(s => s.closedAt * 1000 > old.through && s.closedAt * 1000 < close);
        if (missing.length) {
          const history = await recentPurpleRetest({ ...green, signals: missing }, close);
          const latest = history.signals.at(-1);
          if (latest) {
            anchor = latest;
            foundation = undefined;
            changedAt = anchor.closedAt * 1000;
          }
        }
      }
      // Only midnight UTC can confirm a new Daily. Do not query Spot on quiet hours.
      const since = Math.max(old.through, anchor.closedAt * 1000);
      for (let at = Math.floor(since / DAY) * DAY + DAY; !foundation && at <= close; at += DAY) {
        foundation = await newlyConfirmedFoundation(market, at, anchor);
        if (foundation) changedAt = foundation.confirmedAt;
      }
    } else {
      // Cold start or missed closes: reconstruct only state, never missed entries.
      const green = greenRetestSignals(market, payload, close);
      const history = await recentPurpleRetest(green, close);
      const current = history.signals.find(s => s.closedAt * 1000 === close);
      if (current?.direction !== purple?.direction || current?.close !== purple?.close) {
        throw new Error('Live and recovered Spot Purple disagree.');
      }
      ({ anchor, foundation } = await recoverSpotZone(market, close, { green, purple: history }));
      changedAt = foundation?.confirmedAt ?? anchor.closedAt * 1000;
    }
    const before = foundation ? 'correction' : 'impulse';
    if (purple) {
      if (before === 'correction') changedAt = close;
      anchor = purple;
      foundation = undefined;
    }
    return { version: 1, market, modelVersion: payload.modelVersion, through: close,
      before, phase: foundation ? 'correction' : 'impulse', changedAt, frame, input, purple, foundation,
      anchor: { closedAt: anchor.closedAt, close: anchor.close, direction: anchor.direction } };
  }
}
