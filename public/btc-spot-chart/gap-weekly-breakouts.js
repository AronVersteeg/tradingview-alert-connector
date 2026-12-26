(function (root) {
  'use strict';
  const HOUR = 3600;

  function buildFractalCloseBreakouts(input, fractals, nowMs, timeframe, levelsKey, symbol) {
    if (!['BTCUSDT', 'ETHUSDT', 'INJUSDT', 'SOLUSDT', 'ZECUSDT', 'WLDUSDT', 'IMXUSDT', 'CRVUSDT', 'ARBUSDT', 'LINKUSDT', 'TRXUSDT', 'AVAXUSDT', 'DOGEUSDT', 'PEPEUSDT'].includes(symbol) || fractals?.symbol !== symbol || fractals.venue !== 'Binance Spot' || !Array.isArray(fractals.levels)) {
      throw new Error('Unexpected BTC Spot breakout source');
    }
    const fractalThrough = Date.parse(fractals.evaluatedThrough) / 1000;
    if (!Number.isSafeInteger(fractalThrough) || fractalThrough % HOUR) throw new Error('Invalid fractal coverage');
    const candles = input.filter(candle => candle.closed === true).slice().sort((a, b) => a.time - b.time);
    let previousTime = 0;
    for (const candle of candles) {
      if (!Number.isSafeInteger(candle.time) || candle.time % HOUR || candle.time <= previousTime ||
          ![candle.open, candle.high, candle.low, candle.close].every(price => Number.isFinite(price) && price > 0) ||
          candle.high < Math.max(candle.open, candle.close) || candle.low > Math.min(candle.open, candle.close)) {
        throw new Error('Invalid breakout candle');
      }
      previousTime = candle.time;
    }
    const through = Math.min(Math.floor(nowMs / (HOUR * 1000)) * HOUR, fractalThrough,
      candles.at(-1)?.time + HOUR || 0);
    const levels = fractals.levels.filter(level => level.timeframe === timeframe && ['HIGH', 'LOW'].includes(level.type));
    const signals = [];
    for (let i = 1; i < candles.length; i++) {
      const candle = candles[i], previous = candles[i - 1];
      if (candle.time + HOUR > through || candle.time !== previous.time + HOUR) continue;
      const long = candle.close > previous.close;
      const short = candle.close < previous.close;
      if (!long && !short) continue;
      const matches = levels.filter(level => {
        const confirmedMs = Date.parse(level.confirmedAt);
        if (!Number.isFinite(level.price) || level.price <= 0 || !Number.isFinite(confirmedMs) ||
            confirmedMs >= candle.time * 1000 || level.breakBeforeHistory || level.breakUnverified ||
            level.broken && (!Number.isSafeInteger(level.brokenTime) || level.brokenTime < candle.time)) return false;
        return long ? level.type === 'HIGH' && previous.close <= level.price && candle.close > level.price
          : level.type === 'LOW' && previous.close >= level.price && candle.close < level.price;
      });
      if (!matches.length) continue;
      signals.push({ time: candle.time, closedAt: candle.time + HOUR, direction: long ? 'long' : 'short', close: candle.close,
        [levelsKey]: matches.map(level => ({ id: level.id, type: level.type, price: level.price, confirmedAt: level.confirmedAt })) });
    }
    return { symbol, venue: 'Binance Spot', signals,
      evaluatedThrough: through ? new Date(through * 1000).toISOString() : null };
  }

  function indexGapEdges(timeline, symbol) {
    if (timeline?.symbol !== symbol || timeline.venue !== 'Binance Spot' || !Array.isArray(timeline.records)) {
      throw new Error('Unexpected BTC Spot breakout source');
    }
    const gaps = new Map();
    let lastGap = 0;
    for (const row of timeline.records) {
      if (!Number.isSafeInteger(row.candleTime) || row.candleTime % HOUR || row.availableAt !== row.candleTime + HOUR ||
          row.availableAt <= lastGap || !(row.lower === null && row.upper === null ||
          Number.isFinite(row.lower) && Number.isFinite(row.upper) && row.lower > 0 && row.upper > row.lower)) {
        throw new Error('Invalid gap breakout history');
      }
      gaps.set(row.availableAt, row); lastGap = row.availableAt;
    }
    return { gaps, lastGap };
  }

  function closeBreaksGap(gap, priorClose, close, direction) {
    return !!gap && gap.lower !== null && gap.upper !== null &&
      (direction === 'long' ? priorClose <= gap.upper && close > gap.upper
        : priorClose >= gap.lower && close < gap.lower);
  }

  function buildGapFractalBreakouts(input, timeline, fractals, nowMs, timeframe, levelsKey, symbol) {
    const { gaps, lastGap } = indexGapEdges(timeline, symbol);
    const model = buildFractalCloseBreakouts(input, fractals, nowMs, timeframe, levelsKey, symbol);
    const through = Math.min(Date.parse(model.evaluatedThrough || '') / 1000 || 0, lastGap ? lastGap + HOUR : 0);
    const previous = new Map(input.filter(candle => candle.closed === true).map(candle => [candle.time + HOUR, candle.close]));
    const signals = model.signals.flatMap(signal => {
      // Use the completed box known at candle OPEN, not its expanded replacement.
      const gap = gaps.get(signal.time), priorClose = previous.get(signal.time);
      if (signal.closedAt > through || !closeBreaksGap(gap, priorClose, signal.close, signal.direction)) return [];
      return [{ ...signal, gap: { lower: gap.lower, upper: gap.upper, candleTime: gap.candleTime } }];
    });
    return { ...model, signals, evaluatedThrough: through ? new Date(through * 1000).toISOString() : null };
  }

  function buildDailyFractalBreakouts(input, fractals, nowMs = Date.now(), symbol = 'BTCUSDT') {
    return buildFractalCloseBreakouts(input, fractals, nowMs, 'D', 'dailyLevels', symbol);
  }

  function buildWeeklyFractalBreakouts(input, fractals, nowMs = Date.now(), symbol = 'BTCUSDT') {
    return buildFractalCloseBreakouts(input, fractals, nowMs, 'W', 'weeklyLevels', symbol);
  }

  function buildGapWeeklyBreakouts(input, timeline, fractals, nowMs = Date.now(), symbol = 'BTCUSDT') {
    return buildGapFractalBreakouts(input, timeline, fractals, nowMs, 'W', 'weeklyLevels', symbol);
  }

  function buildGapDailyBreakouts(input, timeline, fractals, nowMs = Date.now(), symbol = 'BTCUSDT') {
    return buildGapFractalBreakouts(input, timeline, fractals, nowMs, 'D', 'dailyLevels', symbol);
  }

  class GapWeeklyBreakoutPrimitive {
    constructor(color = '#ff9800', lineWidth = 1, dash = []) {
      this.color = color;
      this.lineWidth = lineWidth;
      this.dash = dash;
      this.signals = []; this.visible = true;
      this.view = { zOrder: () => 'top', renderer: () => ({ draw: target => this.draw(target) }) };
    }
    attached({ chart, requestUpdate }) { this.chart = chart; this.requestUpdate = requestUpdate; }
    detached() { this.chart = this.requestUpdate = undefined; }
    updateAllViews() {}
    paneViews() { return [this.view]; }
    setData(signals) { this.signals = signals; this.requestUpdate?.(); }
    setOmittedLineTimes(times) { this.omittedLineTimes = times; this.requestUpdate?.(); }
    setOutlineTimes(times) { this.outlineTimes = times; this.requestUpdate?.(); }
    setVisible(visible) { this.visible = Boolean(visible); this.requestUpdate?.(); }
    coordinateForSignal(signal) { return this.chart.timeScale().timeToCoordinate(signal.time); }
    draw(target) {
      if (!this.visible || !this.chart || !this.signals.length) return;
      target.useMediaCoordinateSpace(({ context: ctx, mediaSize: { width, height } }) => {
        ctx.save(); ctx.beginPath(); ctx.rect(0, 0, width, height); ctx.clip();
        ctx.strokeStyle = this.color; ctx.lineWidth = this.lineWidth; ctx.globalAlpha = .9; ctx.setLineDash(this.dash);
        for (const signal of this.signals) {
          if (this.omittedLineTimes?.has(signal.time)) continue;
          const x = this.coordinateForSignal(signal);
          if (x === null || x < 0 || x > width) continue;
          const crisp = Math.floor(x) + .5;
          if (this.outlineTimes) ctx.lineWidth = this.outlineTimes.has(signal.time) ? 5 : this.lineWidth;
          ctx.beginPath(); ctx.moveTo(crisp, 0); ctx.lineTo(crisp, height); ctx.stroke();
        }
        ctx.restore();
      });
    }
  }

  class GapDailyBreakoutPrimitive extends GapWeeklyBreakoutPrimitive {
    constructor() { super('#fff59d'); }
  }

  const PURPLE_CLOSE_FRAMES = [1, 2, 4, 8, 12];
  function purpleCloseTimeframes(marker, closedSpot) {
    // Binance Spot buckets start at 00:00 UTC. A simultaneous higher candle
    // shares the final 1H close, but only if all of its component hours exist.
    const { time, closedAt, close, direction, dailyLevels } = marker;
    if (!Number.isSafeInteger(time) || time % 3600 || closedAt !== time + 3600) return [];
    const validLevels = Array.isArray(dailyLevels) && dailyLevels.length &&
      dailyLevels.every(price => Number.isFinite(price) && price > 0);
    return PURPLE_CLOSE_FRAMES.map(hours => {
      if (closedAt % (hours * 3600)) return { hours, state: 'not-closed' };
      if (!validLevels || !['short', 'long'].includes(direction) ||
          !Number.isFinite(close) || closedSpot.get(time) !== close) return { hours, state: 'unknown' };
      for (let at = closedAt - hours * 3600; at < closedAt; at += 3600) {
        const price = closedSpot.get(at);
        if (!Number.isFinite(price) || price <= 0) return { hours, state: 'unknown' };
      }
      const beyond = dailyLevels.every(level => direction === 'short' ? close < level : close > level);
      return { hours, state: beyond ? 'confirmed' : 'not-beyond' };
    });
  }

  class RetestCandleTimeLabels extends GapWeeklyBreakoutPrimitive {
    constructor(timeZone) {
      super();
      this.labels = [];
      this.setTimeZone(timeZone);
    }
    setTimeZone(timeZone) {
      this.format = new Intl.DateTimeFormat('nl-NL', { timeZone, day: '2-digit', month: '2-digit',
        year: 'numeric', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' });
      this.requestUpdate?.();
    }
    getLabels() { return this.labels.map(label => ({ ...label })); }
    draw(target) {
      this.labels = [];
      if (!this.visible || !this.chart || !this.signals.length) return;
      target.useMediaCoordinateSpace(({ context: ctx, mediaSize: { width, height } }) => {
        const h = 17, gap = 4, inset = 3, bottom = height - 6;
        const laneEnds = Array(Math.max(0, Math.floor((bottom - 28) / (h + gap)))).fill(-gap);
        ctx.save(); ctx.beginPath(); ctx.rect(0, 0, width, height); ctx.clip();
        ctx.font = '10px Arial'; ctx.textBaseline = 'middle'; ctx.setLineDash([]);
        for (const signal of this.signals) {
          const anchor = this.coordinateForSignal(signal);
          if (!Number.isFinite(anchor) || anchor < 0 || anchor > width) continue;
          const text = this.format.format(signal.time * 1000);
          const textWidth = Math.ceil(ctx.measureText(text).width) + 10;
          const cells = signal.cells || [];
          const withCells = cells.length && textWidth + cells.length * 18 + 2 * inset <= width;
          const w = textWidth + (withCells ? cells.length * 18 : 0);
          if (w + 2 * inset > width) continue;
          const x = Math.max(inset, Math.min(width - w - inset, Math.round(anchor - w / 2)));
          const lane = laneEnds.findIndex(end => x >= end + gap);
          if (lane < 0) continue;
          laneEnds[lane] = x + w;
          const y = bottom - h - lane * (h + gap);
          ctx.fillStyle = '#161a25'; ctx.fillRect(x, y, w, h);
          ctx.strokeStyle = signal.color; ctx.lineWidth = 1; ctx.strokeRect(x + .5, y + .5, w - 1, h - 1);
          ctx.fillStyle = '#e7ecf1'; ctx.fillText(text, x + 5, y + h / 2);
          if (withCells) cells.forEach(({ hours, state }, i) => {
            const bx = x + textWidth + i * 18;
            ctx.fillStyle = state === 'confirmed' ? '#b979d5' : '#222836';
            ctx.fillRect(bx, y + 3, 15, 11);
            ctx.fillStyle = state === 'confirmed' ? '#141019' : '#a9afbc';
            const value = state === 'unknown' ? `${hours}?` : String(hours);
            ctx.fillText(value, bx + (15 - ctx.measureText(value).width) / 2, y + h / 2);
          });
          this.labels.push({ time: signal.time, text, x, y, width: w, height: h,
            ...(withCells ? { cells: cells.map(cell => ({ ...cell })) } : {}) });
        }
        ctx.restore();
      });
    }
  }

  const api = Object.freeze({ indexGapEdges, closeBreaksGap, buildGapWeeklyBreakouts, buildGapDailyBreakouts, buildDailyFractalBreakouts, buildWeeklyFractalBreakouts,
    GapWeeklyBreakoutPrimitive, GapDailyBreakoutPrimitive, RetestCandleTimeLabels, purpleCloseTimeframes });
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.BtcSpotGapWeeklyBreakouts = api;
})(typeof globalThis === 'object' ? globalThis : this);
