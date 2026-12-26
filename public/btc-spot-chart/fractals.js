(function (root) {
  'use strict';
  const HOUR = 3600;
  const TIMEFRAMES = { D: { option: 'daily', color: '#ffeb3b', rank: 1 },
    W: { option: 'weekly', color: '#ff9800', rank: 2 }, M: { option: 'monthly', color: '#ff5252', rank: 3 } };

  function periodEnd(time, timeframe) {
    if (timeframe !== 'M') return time + (timeframe === 'W' ? 168 : 24) * HOUR;
    const date = new Date(time * 1000);
    return Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 1) / 1000;
  }

  function projectFractals(bundle, input, symbol = 'BTCUSDT', periods = [['daily', 'D'], ['weekly', 'W'], ['monthly', 'M']]) {
    if (!['BTCUSDT', 'ETHUSDT', 'INJUSDT', 'SOLUSDT', 'ZECUSDT', 'WLDUSDT', 'IMXUSDT', 'CRVUSDT', 'ARBUSDT', 'LINKUSDT', 'TRXUSDT', 'AVAXUSDT', 'DOGEUSDT', 'PEPEUSDT'].includes(symbol) || bundle?.symbol !== symbol || bundle.venue !== 'Binance Spot') throw new Error('Unexpected fractal source');
    const through = Date.parse(bundle.evaluatedThrough) / 1000;
    if (!Number.isSafeInteger(through) || through % HOUR !== 0) throw new Error('Invalid projection cutoff');
    const candles = input.filter((candle) => candle.closed === true && candle.time + HOUR <= through)
      .slice().sort((a, b) => a.time - b.time);
    if (!candles.length || candles[candles.length - 1].time + HOUR !== through) throw new Error('Awaiting latest closed 1H candle');
    const byTime = new Map(candles.map((candle) => [candle.time, candle]));
    const times = new Set(byTime.keys());
    const first = candles[0].time;
    const levels = [];
    for (const [key, timeframe] of periods) {
      const snapshot = bundle[key];
      if (!snapshot || snapshot.venue !== 'Binance Spot' || snapshot.symbol !== symbol || snapshot.stale ||
        !Array.isArray(snapshot.records)) throw new Error('Fractal source is stale or invalid');
      const coverageStart = (Date.parse(snapshot.latestClosedCandleAt) + 1) / 1000;
      if (!Number.isSafeInteger(coverageStart) || coverageStart > through) throw new Error('Invalid fractal coverage');
      if (!snapshot.records.length) continue;
      // The unfinished higher-timeframe period must be completely loaded.
      // Historical high/low breaks below are only hints, never proof of a close break.
      for (let time = coverageStart; time < through; time += HOUR) {
        if (!times.has(time)) throw new Error('Missing closed 1H candles for fractal verification');
      }
      for (const record of snapshot.records) {
        const confirmed = Date.parse(record.confirmedAt) / 1000;
        const pivot = Date.parse(record.pivotAt) / 1000;
        const price = Number(record.priceExact);
        if (!Number.isFinite(confirmed) || confirmed >= through || !Number.isSafeInteger(pivot) ||
          !['HIGH', 'LOW'].includes(record.type) || !(price > 0)) continue;
        const column = record.type === 'HIGH' ? 'high' : 'low';
        const pivotEnd = periodEnd(pivot, timeframe);
        const crosses = (candle) => record.type === 'HIGH' ? candle.close > price : candle.close < price;
        let originBeforeHistory = pivotEnd <= first;
        const tailCovered = pivot < first && first < pivotEnd && pivotEnd <= through &&
          Array.from({ length: (pivotEnd - first) / HOUR }, (_, i) => first + i * HOUR).every((time) => times.has(time));
        // With a complete pivot-period tail and no matching wick there, the
        // higher-timeframe extreme necessarily occurred before loaded history.
        if (tailCovered && !candles.some((candle) => candle.time < pivotEnd && candle[column] === price)) originBeforeHistory = true;
        const originCovered = pivot >= first && pivotEnd <= through &&
          Array.from({ length: (pivotEnd - pivot) / HOUR }, (_, i) => pivot + i * HOUR).every((time) => times.has(time));
        const origin = originCovered ? candles.find((candle) => candle.time >= pivot && candle.time < pivotEnd && candle[column] === price) : undefined;
        const coarseBreak = record.firstBrokenAt ? Date.parse(record.firstBrokenAt) / 1000 : undefined;
        if (coarseBreak !== undefined && (!Number.isSafeInteger(coarseBreak) || coarseBreak % HOUR || coarseBreak >= through)) {
          throw new Error('Invalid historical fractal break');
        }
        // Before the first higher-timeframe wick breach, no 1H close can have
        // broken the level. From that period onward, verify every closed hour,
        // including later periods: a wick-only breach must not retire the level.
        const verificationStart = Math.max(Math.floor(confirmed / HOUR) * HOUR + HOUR,
          coarseBreak ?? Math.min(first, coverageStart));
        let brokenTime;
        let breakUnverified = false;
        for (let time = verificationStart; time < through; time += HOUR) {
          const candle = byTime.get(time);
          if (!candle || !Number.isFinite(candle.close) || candle.close <= 0) { breakUnverified = true; break; }
          if (crosses(candle)) { brokenTime = time; break; }
        }
        const broken = brokenTime !== undefined;
        const breakBeforeHistory = breakUnverified && verificationStart < first;
        levels.push({
          id: `${timeframe}|${record.id}`, timeframe, type: record.type,
          price, priceExact: record.priceExact, label: `${timeframe}${record.isLatestForType ? 'C' : ''}`,
          isCurrent: Boolean(record.isLatestForType), pivotAt: record.pivotAt, confirmedAt: record.confirmedAt,
          originTime: origin?.time ?? null, originBeforeHistory,
          broken, brokenTime: brokenTime ?? null, breakBeforeHistory, breakUnverified
        });
      }
    }
    return { symbol: bundle.symbol, venue: bundle.venue, levels, evaluatedThrough: bundle.evaluatedThrough };
  }

  class FractalPrimitive {
    constructor() {
      this.levels = [];
      this.options = { daily: true, weekly: true, monthly: true, broken: true };
      this.view = { zOrder: () => 'normal', renderer: () => ({ draw: (target) => this.draw(target) }) };
    }
    attached({ chart, series, requestUpdate }) { this.chart = chart; this.series = series; this.requestUpdate = requestUpdate; }
    detached() { this.chart = undefined; this.series = undefined; this.requestUpdate = undefined; }
    paneViews() { return [this.view]; }
    updateAllViews() {}
    setData(levels) { this.levels = levels; this.requestUpdate?.(); }
    setOptions(options) { Object.assign(this.options, options); this.requestUpdate?.(); }
    visibleLevels() {
      const candidates = this.levels.filter((level) => this.options[TIMEFRAMES[level.timeframe]?.option] &&
        (!level.broken || this.options.broken) && !level.breakBeforeHistory && !level.breakUnverified &&
        (level.originTime !== null || level.originBeforeHistory) && (!level.broken || level.brokenTime !== null));
      const highestRank = new Map();
      for (const level of candidates) highestRank.set(level.price, Math.max(highestRank.get(level.price) || 0, TIMEFRAMES[level.timeframe].rank));
      return candidates.filter((level) => TIMEFRAMES[level.timeframe].rank === highestRank.get(level.price));
    }
    draw(target) {
      if (!this.chart || !this.series) return;
      target.useMediaCoordinateSpace(({ context: ctx, mediaSize: { width, height } }) => {
        ctx.save();
        ctx.beginPath(); ctx.rect(0, 0, width, height); ctx.clip();
        const labels = [];
        const levels = this.visibleLevels().slice().sort((a, b) => b.timeframe.localeCompare(a.timeframe));
        for (const level of levels) {
          const y = this.series.priceToCoordinate(level.price);
          const origin = level.originBeforeHistory ? 0 : this.chart.timeScale().timeToCoordinate(level.originTime);
          const end = level.broken ? this.chart.timeScale().timeToCoordinate(level.brokenTime) : width - 8;
          if (y === null || y < 8 || y > height - 8 || origin === null || end === null || end < 0 || origin > width) continue;
          const color = TIMEFRAMES[level.timeframe].color;
          ctx.strokeStyle = color;
          ctx.globalAlpha = level.broken ? .65 : 1;
          ctx.lineWidth = level.timeframe !== 'D' ? (level.broken ? 2 : 4) : (level.isCurrent ? 2 : 1.2);
          ctx.setLineDash(level.broken ? [5, 5] : []);
          ctx.beginPath(); ctx.moveTo(Math.max(0, origin), y); ctx.lineTo(Math.min(width, end), y); ctx.stroke();
          if (level.broken && end <= width && end - Math.max(0, origin) > 15) {
            ctx.fillStyle = color; ctx.font = '600 10px Arial'; ctx.textBaseline = 'bottom';
            ctx.fillText(level.label, Math.max(0, end - ctx.measureText(level.label).width - 3), y - 3);
          }
          if (!level.broken && origin < width - 125) {
            let label = labels.find((item) => item.price === level.price);
            if (!label) { label = { price: level.price, y, parts: [] }; labels.push(label); }
            label.parts.push({ text: level.label, color });
          }
        }
        ctx.globalAlpha = 1; ctx.setLineDash([]); ctx.font = '600 11px Arial'; ctx.textBaseline = 'middle';
        labels.sort((a, b) => a.y - b.y);
        let last = -20;
        for (const label of labels) { label.labelY = Math.max(label.y, last + 17); last = label.labelY; }
        if (labels.length && last > height - 10) {
          let bottom = height - 10;
          for (let i = labels.length - 1; i >= 0; i--) { labels[i].labelY = Math.min(labels[i].labelY, bottom); bottom = labels[i].labelY - 17; }
        }
        for (const label of labels) {
          const price = label.price.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
          const parts = label.parts;
          const textWidth = ctx.measureText(parts.map((part) => part.text).join(' / ') + '  ' + price).width;
          let x = width - textWidth - 10;
          ctx.fillStyle = '#131722'; ctx.fillRect(x - 4, label.labelY - 8, textWidth + 8, 16);
          if (Math.abs(label.y - label.labelY) > 2) {
            ctx.strokeStyle = parts[0].color; ctx.lineWidth = 1;
            ctx.beginPath(); ctx.moveTo(x - 7, label.y); ctx.lineTo(x - 4, label.labelY); ctx.stroke();
          }
          parts.forEach((part, index) => {
            const text = part.text + (index < parts.length - 1 ? ' / ' : '  ');
            ctx.fillStyle = part.color; ctx.fillText(text, x, label.labelY); x += ctx.measureText(text).width;
          });
          ctx.fillStyle = parts[parts.length - 1].color; ctx.fillText(price, x, label.labelY);
        }
        ctx.restore();
      });
    }
  }

  function projectDailyFractals(bundle, input, symbol = 'BTCUSDT') {
    return projectFractals(bundle, input, symbol, [['daily', 'D']]);
  }

  const api = Object.freeze({ projectFractals, projectDailyFractals, FractalPrimitive });
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.BtcSpotFractals = api;
})(typeof globalThis === 'object' ? globalThis : this);
