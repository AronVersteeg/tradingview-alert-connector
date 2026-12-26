(function (root) {
  'use strict';
  const GAP_COLOR = '#00ff00';
  const HOUR = 3600;

  function timelineFromPayload(payload, market = 'BTC-USD') {
    const symbol = market.replace('-USD', 'USDT');
    if (!['BTC-USD', 'ETH-USD', 'INJ-USD', 'SOL-USD', 'ZEC-USD', 'WLD-USD', 'IMX-USD', 'CRV-USD', 'ARB-USD', 'LINK-USD', 'TRX-USD', 'AVAX-USD', 'DOGE-USD', 'PEPE-USD'].includes(market) || payload?.source?.market !== market ||
      !payload.source.sourceStatuses?.some((source) => source.name === `Binance Spot ${symbol} 1H`) ||
      !Array.isArray(payload.frames) || !payload.frames.length || !Array.isArray(payload.gaps) || payload.frames.length !== payload.gaps.length) {
      throw new Error('Unexpected Public V2 Spot gap source');
    }
    let previous = 0;
    const records = payload.frames.map((frame, index) => {
      const candleTime = frame.startedAtMs / 1000;
      if (!Number.isSafeInteger(candleTime) || candleTime % HOUR || candleTime <= previous) throw new Error('Invalid gap frame timestamp');
      previous = candleTime;
      const gap = payload.gaps[index];
      if (gap !== null && (!gap || typeof gap.left !== 'number' || typeof gap.right !== 'number' ||
        !Number.isFinite(gap.left) || !Number.isFinite(gap.right) || gap.left <= 0 || gap.right <= gap.left)) throw new Error('Invalid gap edges');
      return { candleTime, availableAt: candleTime + HOUR, lower: gap?.left ?? null, upper: gap?.right ?? null };
    });
    return { symbol, venue: 'Binance Spot', modelVersion: payload.modelVersion, records };
  }

  function buildGapBoxes(timeline, nowMs = Date.now(), symbol = 'BTCUSDT') {
    if (!['BTCUSDT', 'ETHUSDT', 'INJUSDT', 'SOLUSDT', 'ZECUSDT', 'WLDUSDT', 'IMXUSDT', 'CRVUSDT', 'ARBUSDT', 'LINKUSDT', 'TRXUSDT', 'AVAXUSDT', 'DOGEUSDT', 'PEPEUSDT'].includes(symbol) || timeline?.symbol !== symbol || timeline.venue !== 'Binance Spot' || !Array.isArray(timeline.records)) throw new Error('Unexpected gap timeline');
    const cutoff = Math.floor(nowMs / (HOUR * 1000)) * HOUR;
    const rows = timeline.records.filter((row) => row.availableAt <= cutoff);
    if (!rows.length) throw new Error('Awaiting closed gap frames');
    const boxes = [];
    let current, previous;
    for (const row of rows) {
      if (previous && (row.breakBefore || row.availableAt !== previous.availableAt + HOUR)) {
        if (current) { current.toTime = previous.availableAt + HOUR; current.openEnded = false; }
        current = undefined;
      }
      const contiguous = previous && !row.breakBefore && row.availableAt === previous.availableAt + HOUR;
      if (row.lower === null || row.upper === null) {
        if (current) { current.toTime = row.availableAt; current.openEnded = false; }
        current = undefined;
      } else if (!current || current.lower !== row.lower || current.upper !== row.upper) {
        if (current) { current.toTime = row.availableAt; current.openEnded = false; }
        current = { fromTime: row.availableAt, toTime: row.availableAt, candleTime: row.candleTime,
          lower: row.lower, upper: row.upper, startKnown: Boolean(contiguous),
          startSource: contiguous ? (row.source || 'histomap') : 'unknown', openEnded: true };
        boxes.push(current);
      }
      previous = row;
    }
    if (current) current.toTime = previous.availableAt;
    return { boxes, modelVersion: timeline.modelVersion, evaluatedThrough: previous.availableAt, coverageFrom: rows[0].availableAt,
      history: timeline.history ? { ...timeline.history } : undefined };
  }

  function validateHistory(history) {
    const observed = history?.venue === 'Decentrader map' && history.historicalAccuracy === 'observed-snapshots';
    const causal = history?.venue === 'Binance Spot' && history.historicalAccuracy === 'causal-model-replay' &&
      history.modelVersion === 'binance-spot-liquidation-cohorts-v2.4';
    if (history?.symbol !== 'BTCUSDT' || history.historicalOnly !== true || !(observed || causal) ||
        !Array.isArray(history.records) || !history.records.length) throw new Error('Unexpected gap history provenance');
    let previous = 0;
    for (const row of history.records) {
      if (!Number.isSafeInteger(row.candleTime) || row.candleTime % HOUR || row.candleTime <= previous ||
          row.availableAt !== row.candleTime + HOUR ||
          !(row.lower === null && row.upper === null || Number.isFinite(row.lower) && Number.isFinite(row.upper) &&
            row.lower > 0 && row.upper > row.lower)) throw new Error('Invalid gap history');
      previous = row.candleTime;
    }
    return history;
  }

  function withDecentraderHistory(live, history) {
    validateHistory(history);
    if (live?.symbol !== 'BTCUSDT' || live.venue !== 'Binance Spot' || !live.records?.length ||
        history.venue === 'Binance Spot' && live.modelVersion !== history.modelVersion) throw new Error('Unexpected live gap model');
    const causal = history.venue === 'Binance Spot';
    const first = live.records[0], lookup = new Map(history.records.map((row) => [row.candleTime, row]));
    const sameEdges = (a, b) => a && b && a.lower === b.lower && a.upper === b.upper;
    const overlapping = live.records.filter((row) => lookup.has(row.candleTime));
    const mismatches = overlapping.filter((row) => !sameEdges(row, lookup.get(row.candleTime))).length;
    // A source handover may continue a box only if both sources agree at the
    // boundary. Public V2 always wins overlap; Decentrader never supplies live data.
    const boundaryMatches = sameEdges(first, lookup.get(first.candleTime));
    const older = history.records.filter((row) => row.candleTime < first.candleTime)
      .map((row) => ({ ...row, source: causal ? 'binance-causal-replay' : 'decentrader-map' }));
    const records = live.records.map((row, index) => ({ ...row, breakBefore: index === 0 && older.length > 0 && !boundaryMatches }));
    return { ...live, records: [...older, ...records], history: {
      source: history.venue, historicalAccuracy: history.historicalAccuracy, historicalOnly: true, records: older.length,
      coverageFrom: history.records[0].availableAt, coverageThrough: history.records.at(-1).availableAt,
      overlapCompared: overlapping.length, mismatches, boundaryMatches
    } };
  }

  // Extend the colour layer only. Never feed reconstructed boxes into signals,
  // active edges, trade markers or the server-side Zone switch.
  function olderZoneBoxes(geometry, gaps, symbol, from) {
    if (!geometry || from >= gaps.coverageFrom) return [];
    if (geometry.symbol !== symbol || geometry.venue !== 'Binance Spot' ||
        !gaps.modelVersion || geometry.modelVersion !== gaps.modelVersion || !Array.isArray(geometry.boxes)) return [];
    const older = [];
    let previous = 0;
    for (const row of geometry.boxes) {
      if (!Array.isArray(row) || row.length !== 4) return [];
      const [start, end, lower, upper] = row;
      if (![start, end].every(t => Number.isSafeInteger(t) && t % HOUR === 0) ||
          start < previous || end <= start || !Number.isFinite(lower) || !Number.isFinite(upper) ||
          lower <= 0 || upper <= lower) return [];
      previous = end;
      if (end > from && start < gaps.coverageFrom) older.push({
        fromTime: start, toTime: Math.min(end, gaps.coverageFrom), lower, upper, openEnded: false
      });
    }
    return older;
  }

  // Phase changes use close times (seconds), never the back-plotted Daily pivot.
  function buildSpotZones(source, fractals, candles, gaps, nowMs = Date.now(), symbol = 'BTCUSDT') {
    if (!['BTCUSDT', 'ETHUSDT', 'ZECUSDT', 'WLDUSDT', 'IMXUSDT', 'CRVUSDT', 'ARBUSDT', 'LINKUSDT', 'TRXUSDT', 'AVAXUSDT', 'DOGEUSDT', 'PEPEUSDT'].includes(symbol) || [source, fractals].some(input => input?.symbol !== symbol || input.venue !== 'Binance Spot') ||
        !Array.isArray(source.purples)) throw new Error('Invalid Spot zone source');
    const hour = Math.floor(nowMs / 3600000) * HOUR;
    const through = Math.min(hour, source.through / 1000, Date.parse(fractals.evaluatedThrough) / 1000, gaps.evaluatedThrough);
    const from = Math.max(source.from / 1000, candles[0]?.time);
    if (![from, through].every(t => Number.isSafeInteger(t) && t % HOUR === 0) || from >= through) {
      throw new Error('No common zone history');
    }
    const prices = new Map(candles.filter(c => c.closed).map(c => [c.time + HOUR, c.close]));
    const events = [];
    for (const { closedAt, direction, close } of source.purples) {
      if (closedAt > through || closedAt <= source.from / 1000) continue;
      if (!Number.isSafeInteger(closedAt) || closedAt % HOUR || !['long', 'short'].includes(direction)) {
        throw new Error('Invalid Purple signal');
      }
      if (closedAt > from && prices.get(closedAt) !== close) {
        events.push({ at: closedAt });
      } else events.push({ at: closedAt, direction });
    }
    for (const level of fractals.levels) {
      if (level.timeframe !== 'D') continue;
      const at = (Date.parse(level.confirmedAt) + 1) / 1000;
      if (at <= through && at % HOUR === 0) events.push({ at, level });
    }
    // At midnight a fresh Purple takes precedence over a simultaneous confirmation.
    events.sort((a, b) => a.at - b.at || Number(!!b.level) - Number(!!a.level));
    const phases = [];
    let active, phase;
    for (const event of events) {
      const { at, level, direction } = event;
      if (level) {
        if (!active || level.type !== (active.direction === 'long' ? 'HIGH' : 'LOW')) continue;
        const pivot = Date.parse(level.pivotAt) / 1000;
        const origin = level.originTime ?? pivot;
        if (origin < active.at - HOUR && (level.originTime != null || pivot + 24 * HOUR <= active.at - HOUR)) continue;
        // A partial pivot day cannot prove whether its extreme came before the kick.
        // Keep the kick as a candidate: a later pivot can prove correction in
        // either case. Do not backfill the interval that remains ambiguous.
        if (origin < active.at - HOUR) phase = undefined;
        else { phase = 'correction'; active = undefined; }
      } else {
        active = direction ? event : undefined;
        phase = direction ? 'impulse' : undefined;
      }
      if (phases.at(-1)?.phase !== phase) phases.push({ at, phase });
    }
    const zones = [];
    let index = 0;
    const older = olderZoneBoxes(source.geometry, gaps, symbol, from);
    for (const box of [...older, ...gaps.boxes]) {
      let left = Math.max(from, box.fromTime);
      const right = Math.min(through, box.toTime);
      const project = box.openEnded && through === hour;
      if (left > right) continue;
      while (index < phases.length && phases[index].at <= left) index++;
      while (left < right || (project && left === right)) {
        const end = Math.min(right, phases[index]?.at ?? Infinity);
        const extend = project && end === right && phases[index]?.at !== right;
        const kind = phases[index - 1]?.phase;
        if (kind) zones.push({ fromTime: left, toTime: end, lower: box.lower, upper: box.upper, phase: kind, openEnded: extend });
        if (phases[index]?.at !== end) break;
        left = end;
        index++;
      }
    }
    return { zones, through, phase, stale: through < hour };
  }

  class GapBoxPrimitive {
    constructor() {
      this.model = null; this.indices = new Map(); this.visible = true; this.lead = 10; this.lastIndex = 0;
      this.view = { zOrder: () => 'normal', renderer: () => ({ draw: (target) => this.draw(target) }) };
      this.zoneView = { zOrder: () => 'bottom', renderer: () => ({ draw: target => this.drawZones(target) }) };
      this.axisViews = ['upper', 'lower'].map((edge) => ({
        coordinate: () => {
          const gap = this.model?.boxes.find((box) => box.openEnded);
          return gap ? this.series?.priceToCoordinate(gap[edge]) ?? -10000 : -10000;
        },
        text: () => {
          const gap = this.model?.boxes.find((box) => box.openEnded);
          return gap && this.series ? this.series.priceFormatter().format(gap[edge]) : '';
        },
        textColor: () => '#131722', backColor: () => GAP_COLOR, tickVisible: () => true,
        visible: () => Boolean(this.visible && this.series && this.model?.boxes.some((box) => box.openEnded) &&
          this.model.evaluatedThrough >= Math.floor(Date.now() / (HOUR * 1000)) * HOUR)
      }));
    }
    attached({ chart, series, requestUpdate }) { this.chart = chart; this.series = series; this.requestUpdate = requestUpdate; }
    detached() { this.chart = this.series = this.requestUpdate = undefined; }
    updateAllViews() {}
    paneViews() { return this.zones?.length ? [this.view, this.zoneView] : [this.view]; }
    setZones(zones) { this.zones = zones; this.requestUpdate?.(); }
    drawZones(target) {
      if (!this.zones?.length || !this.chart || !this.series) return;
      const scale = this.chart.timeScale();
      target.useMediaCoordinateSpace(({ context: ctx, mediaSize: { width } }) => {
        ctx.save();
        for (const zone of this.zones) {
          const start = this.indices.get(zone.fromTime);
          const end = zone.openEnded ? this.lastIndex + this.lead : this.indices.get(zone.toTime);
          if (start === undefined || end === undefined) continue;
          const x = scale.logicalToCoordinate(start), right = scale.logicalToCoordinate(end);
          if (x == null || right == null || x >= width || right <= 0) continue;
          const y = this.series.priceToCoordinate(zone.upper), bottom = this.series.priceToCoordinate(zone.lower);
          if (y == null || bottom == null) continue;
          ctx.fillStyle = zone.phase === 'impulse' ? 'rgba(0, 232, 40, .28)' : 'rgba(216, 0, 206, .25)';
          ctx.fillRect(x, y, right - x, bottom - y);
        }
        ctx.restore();
      });
    }
    priceAxisViews() { return this.axisViews; }
    setData(model, candles) {
      this.model = model; this.indices = new Map();
      candles.forEach((candle, index) => { this.indices.set(candle.time, index); this.indices.set(candle.time + HOUR, index + 1); });
      this.firstTime = candles[0]?.time; this.lastIndex = candles.length - 1;
      this.requestUpdate?.();
    }
    setOptions(options) {
      if (typeof options.visible === 'boolean') this.visible = options.visible;
      if (Number.isInteger(options.lead) && options.lead >= 1 && options.lead <= 72) this.lead = options.lead;
      this.requestUpdate?.();
    }
    rightEdgeCoordinate() {
      const box = this.model?.boxes.find(item => item.openEnded);
      if (!this.visible || !box || !this.chart || this.firstTime === undefined) return null;
      const stale = this.model.evaluatedThrough < Math.floor(Date.now() / (HOUR * 1000)) * HOUR;
      const index = stale ? this.indices.get(box.toTime) : this.lastIndex + this.lead;
      return index === undefined ? null : this.chart.timeScale().logicalToCoordinate(index);
    }
    draw(target) {
      if (!this.visible || !this.model || !this.chart || !this.series || this.firstTime === undefined) return;
      const stale = this.model.evaluatedThrough < Math.floor(Date.now() / (HOUR * 1000)) * HOUR;
      target.useMediaCoordinateSpace(({ context: ctx, mediaSize: { width, height } }) => {
        ctx.save(); ctx.beginPath(); ctx.rect(0, 0, width, height); ctx.clip();
        ctx.strokeStyle = GAP_COLOR; ctx.lineWidth = 1.5;
        for (const box of this.model.boxes) {
          const clippedStart = box.fromTime < this.firstTime;
          const from = this.indices.get(box.fromTime), to = this.indices.get(box.toTime);
          const left = clippedStart ? 0 : from === undefined ? null : this.chart.timeScale().logicalToCoordinate(from);
          const right = box.openEnded ? this.rightEdgeCoordinate() : to === undefined ? null : this.chart.timeScale().logicalToCoordinate(to);
          const a = this.series.priceToCoordinate(box.upper), b = this.series.priceToCoordinate(box.lower);
          if (left === null || right === null || a === null || b === null || right < 0 || left > width) continue;
          ctx.setLineDash(box.openEnded && stale ? [5, 4] : []);
          ctx.beginPath(); ctx.moveTo(left, a); ctx.lineTo(right, a); ctx.lineTo(right, b); ctx.lineTo(left, b);
          // The first retained frame does not prove the original gap's birth.
          if (box.startKnown && !clippedStart) ctx.lineTo(left, a);
          ctx.stroke();
        }
        ctx.restore();
      });
    }
  }

  const api = Object.freeze({ GAP_COLOR, timelineFromPayload, validateHistory, withDecentraderHistory, buildGapBoxes, buildSpotZones, buildBtcZones: buildSpotZones, GapBoxPrimitive });
  if (typeof module === 'object' && module.exports) module.exports = api;
  else {
    root.BtcSpotGapBoxes = api;
    root.dispatchEvent(new CustomEvent('btc-spot-chart:gap-source-ready'));
  }
})(typeof globalThis === 'object' ? globalThis : this);
