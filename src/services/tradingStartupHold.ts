import type { RequestHandler } from 'express';

export class TradingStartupHold {
  private readonly seconds: number;
  private readonly configured: boolean;
  private phase: 'initializing' | 'holding' | 'released' | 'invalid';
  private releaseAt?: number;

  constructor(value?: string) {
    const raw = value?.trim() || '0';
    this.seconds = /^\d+$/.test(raw) ? Number(raw) : NaN;
    this.configured = this.seconds !== 0;
    this.phase = !this.configured ? 'released' : this.seconds > 0 && this.seconds <= 900 ? 'initializing' : 'invalid';
  }

  async wait(): Promise<boolean> {
    if (this.phase === 'invalid') {
      console.error('Invalid DYDX_STARTUP_READ_ONLY_SECONDS (expected 0-900); trading startup remains blocked.');
      return false;
    }
    if (this.phase === 'released') return true;
    this.phase = 'holding';
    this.releaseAt = Date.now() + this.seconds * 1000;
    await new Promise<void>(resolve => setTimeout(resolve, this.seconds * 1000));
    this.phase = 'released';
    return true;
  }

  status() {
    if (!this.configured) return undefined;
    return { phase: this.phase, releaseAt: this.releaseAt ? new Date(this.releaseAt).toISOString() : undefined };
  }

  rejectWrites: RequestHandler = (_req, res, next) => {
    if (this.phase === 'released') return next();
    if (this.releaseAt && this.phase === 'holding') {
      res.setHeader('Retry-After', String(Math.max(1, Math.ceil((this.releaseAt - Date.now()) / 1000))));
    }
    res.status(503).json({ ok: false, error: 'Trading startup is read-only.', tradingStartup: this.status() });
  };
}
