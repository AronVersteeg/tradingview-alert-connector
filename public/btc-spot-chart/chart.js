(function () {
  'use strict';
  const source = new URLSearchParams(location.search).get('source');
  if (!['open-v2', 'open-v2-eth', 'open-v2-inj', 'open-v2-sol', 'open-v2-zec', 'open-v2-wld', 'open-v2-imx', 'open-v2-crv', 'open-v2-arb', 'open-v2-link', 'open-v2-trx', 'open-v2-avax', 'open-v2-doge', 'open-v2-pepe'].includes(source)) return;
  const asset = source === 'open-v2' ? 'btc' : source.slice('open-v2-'.length);
  const baseAsset = asset.toUpperCase();
  const symbol = `${baseAsset}USDT`, market = `${baseAsset}-USD`;
  const intrusionLabel = 'Purple: intrusion + gap + D';
  const panel = document.getElementById('btcSpotChartPanel');
  if (!panel) return;
  panel.querySelector('.spot-chart-symbol').textContent = symbol;
  document.getElementById('spotChartMessage').textContent = `Loading ${symbol} candles...`;
  panel.setAttribute('aria-label', `${symbol} Binance Spot 1H candlestick chart`);
  panel.dataset.asset = asset;
  {
    const toggle = document.getElementById('spotChartIntrusionDailyBreaks').parentElement;
    toggle.lastChild.textContent = intrusionLabel;
    toggle.title = `${symbol} Purple Retest. F5m is alleen ter observatie. Vakjes 1/2/4/8/12: paars = tegelijk gesloten voorbij Daily, grijs = niet bevestigd, ? = data ontbreekt (Binance Spot, UTC).`;
    document.getElementById('spotChartIntrusionDailyStatus').textContent = `${intrusionLabel} pending`;
  }
  panel.hidden = false;
  const assetBase = new URL('.', document.currentScript.src);
  const data = window.BtcSpotChartData;
  const fractals = window.BtcSpotFractals;
  const hourlyBoxes = window.BtcHourlyFractalBoxes;
  const orderBlocks = window.BtcSpotOrderBlocks;
  const gapBoxes = window.BtcSpotGapBoxes;
  const gapWeeklyBreaks = window.BtcSpotGapWeeklyBreakouts;
  const intrusionDailyBreaks = window.BtcSpotIntrusionDailyBreakouts;
  const futuresDelta = window.BtcIntrusionFuturesDelta;
  const spotPoc = window.BtcIntrusionSpotPoc;
  const manualLevels = window.BtcSpotManualLevels;
  const viewport = window.BtcSpotViewport;
  const interactions = window.BtcSpotInteractions;
  const byId = (id) => document.getElementById(id);
  const api = `/open-liquidity/v2/${asset}-spot-candles`;
  const streamUrls = [443, 9443].map(port => `wss://stream.binance.com:${port}/ws/${symbol.toLowerCase()}@kline_1h`);
  const priceDigits = asset === 'pepe' ? 10 : asset === 'trx' ? 5 : asset === 'doge' ? 6 : ['wld', 'imx', 'crv', 'arb'].includes(asset) ? 4 : ['inj', 'link', 'avax'].includes(asset) ? 3 : 2;
  const minPriceMove = 10 ** -priceDigits;
  const money = new Intl.NumberFormat('en-US', { minimumFractionDigits: priceDigits, maximumFractionDigits: priceDigits });
  let zone = 'Europe/Amsterdam';
  let library, chart, candlesSeries, initialization;
  let candles = [], socket, reconnectTimer, watchdog;
  let active = false, inView = false, destroyed = false, failures = 0;
  let lastTickAt = 0, lastRestAt = 0, lastSourceTime = 0;
  let recentPending, olderPending, olderRetryAt = 0, hasMore = true;
  let initialData = false, hovering = false;
  let fractalLayer, fractalBundle, fractalModel, fractalPending, fractalRetryAt = 0, fractalKey;
  let fitFractals = false;
  let hourlyBoxLayer, hourlyBoxModel;
  let orderBlockLayer, orderBlockModel, orderBlockHistoryTimer;
  let gapLayer, gapTimeline = window.BTC_SPOT_GAP_TIMELINE, gapModel;
  const zonesToggle = ['btc', 'eth', 'zec', 'wld', 'imx', 'crv', 'arb', 'link', 'trx', 'avax', 'doge', 'pepe'].includes(asset) ? byId('spotChartZones') : null;
  const zoneLight = zonesToggle ? byId('spotChartZoneLight') : null;
  if (zonesToggle) zonesToggle.parentElement.hidden = false;
  if (zoneLight) zoneLight.hidden = false;
  let zoneSource, zoneModel, zoneInputs, zoneController, zoneRetryAt = 0;
  let botZone, lightController, lightRetryAt = 0, lightFailed = false;
  let closedDataVersion = 0;
  const savedIntrusions = window.BTC_SPOT_INTRUSION_HISTORY;
  let intrusionLayer, intrusionHistory = savedIntrusions?.market === market && savedIntrusions.source === 'binance-spot-recorded-intrusions'
    ? savedIntrusions : undefined, intrusionModel;
  let intrusionReadFailed = false;
  let yellowLayer, yellowMarkers = [], yellowInputs;
  const greenRetestLines = { mode: 'green', label: 'Green', toggle: 'spotChartGapIntrusions', status: 'spotChartGreenReplayStatus', color: gapBoxes.GAP_COLOR };
  const purpleRetestLines = { mode: 'purple', label: intrusionLabel, toggle: 'spotChartIntrusionDailyBreaks', status: 'spotChartIntrusionDailyStatus' };
  const purpleFlexLines = { mode: 'purple-flex', label: 'Purple Flex', toggle: 'spotChartPurpleFlex', status: 'spotChartPurpleFlexStatus', color: '#376cce', width: 2 };
  const retestLineOverlays = [
    greenRetestLines, purpleRetestLines,
    { mode: 'atr', label: 'ATR', toggle: 'spotChartAtr', status: 'spotChartAtrStatus', color: '#238554', width: 3 },
    { mode: 'atr-purple', label: 'ATR Purple', toggle: 'spotChartAtrPurple', status: 'spotChartAtrPurpleStatus', color: '#f18ebc', width: 2 },
    purpleFlexLines
  ];
  let retestTimeLabels;
  let retestCandleCloses = new Map();
  let retestSizing = { sizingBudget: '15', sizingEquity: '150', sizingPolicy: 'risk-and-collateral' };
  for (const overlay of retestLineOverlays) { overlay.retryAt = 0; overlay.through = 0; }
  const atrPurpleLines = retestLineOverlays.find(overlay => overlay.mode === 'atr-purple');
  const remembered = [purpleRetestLines, atrPurpleLines];
  if (asset === 'trx' || asset === 'avax') {
    const atr = retestLineOverlays.find(overlay => overlay.mode === 'atr');
    byId(atr.toggle).checked = true;
    remembered.push(atr);
  }
  for (const overlay of remembered) {
    const key = `spotChart:${market}:${overlay.mode}`;
    const toggle = byId(overlay.toggle);
    try {
      const saved = localStorage.getItem(key);
      if (saved === '0' || saved === '1') toggle.checked = saved === '1';
    } catch { /* Storage may be disabled in an embedded chart. */ }
    byId(overlay.status).hidden = !toggle.checked;
    toggle.addEventListener('change', () => {
      try { localStorage.setItem(key, toggle.checked ? '1' : '0'); } catch { /* Session only. */ }
    });
  }
  const deltaRecords = new Map();
  let deltaPending, deltaController, deltaLastRequestAt = 0;
  const pocRecords = new Map();
  let pocPending, pocController, pocLastRequestAt = 0, pocWorkingHour;
  const breakoutStates = [
    { timeframe: 'W', name: 'Weekly', levelsKey: 'weeklyLevels' },
    { timeframe: 'D', name: 'Daily', levelsKey: 'dailyLevels' }
  ];
  let manualLayer, manualModel = window.BTC_SPOT_MANUAL_LEVELS;
  let manualReadFailed = false;
  let gestures, userPanned = false, gestureActive = false;
  const gapLead = () => Number(byId('spotChartGapLead').value);
  const projectionLead = () => Math.max(gapLead(), (manualLayer?.rightLead(candles.length) || gapLead()) - viewport.RIGHT_BUFFER + 2);
  const chartCanvas = byId('spotChartCanvas');
  const standardHistoryLimit = 12000;
  const chartHistoryLimit = () => candles.length
    ? Math.max(standardHistoryLimit,
      ...retestLineOverlays.map(overlay => overlay.spotMarkers?.[0]?.time)
        .filter(Number.isFinite).map(first => Math.ceil((candles.at(-1).time - first) / 3600) + 1000))
    : standardHistoryLimit;
  const mergeChartCandles = incoming => data.mergeCandles(candles, incoming, chartHistoryLimit());
  const analysisCandles = () => candles.length > standardHistoryLimit ? candles.slice(-standardHistoryLimit) : candles;
  const desktopOrderBlockLabels = window.matchMedia('(min-width: 681px)');
  const updateOrderBlockFont = () => {
    orderBlockLayer?.setLabelFontSize(desktopOrderBlockLabels.matches ? 15 : 10);
    intrusionLayer?.setLabelFontSize(desktopOrderBlockLabels.matches ? 11 : 10);
  };
  desktopOrderBlockLabels.addEventListener('change', updateOrderBlockFont);
  byId('spotChartGapIntrusions').parentElement.title =
    `${symbol} Green retest entries with an earlier Purple in the same direction.`;
  byId('spotChartOrderBlocks').parentElement.title = `LuxAlgo order blocks. PV = summed unique origin-candle Spot volume in ${baseAsset}, not volume inside the price zone or resting orders. #1 = largest active cluster by PV.`;

  function updateOrderBlocks() {
    if (!orderBlockLayer) return;
    const status = byId('spotChartOrderBlockStatus');
    try {
      orderBlockModel = orderBlocks.buildOrderBlocks(analysisCandles(), {
        symbol, length: Number(byId('spotChartObLength').value), mitigation: byId('spotChartObMitigation').value
      });
      orderBlockLayer.setData(orderBlockModel, candles);
      const intact = orderBlockModel.blocks.filter(block => block.state === 'intact').length;
      const broken = orderBlockModel.blocks.filter(block => block.state === 'broken').length;
      status.textContent = `OB: ${intact} intact / ${broken} broken | ${orderBlockModel.candleCount.toLocaleString('en-US')}h${orderBlockModel.gaps ? ` | ${orderBlockModel.gaps} coverage gaps` : ''}`;
      status.dataset.stale = String(Boolean(orderBlockModel.gaps));
    } catch (error) {
      orderBlockModel = undefined; orderBlockLayer.setData({ blocks: [] }, candles);
      status.textContent = `Order blocks unavailable: ${error.message}`; status.dataset.stale = 'true';
    }
    scheduleOrderBlockHistory();
  }

  // Two extra pages for Zones, outside the hourly entry window. Further pages
  // load on pan, using the same single-flight request as Order Blocks.
  const needsOrderBlockHistory = () => byId('spotChartOrderBlocks').checked ||
    (zonesToggle?.checked && candles.length <= 2000 && Date.now() % 3600000 >= 120000);

  function scheduleOrderBlockHistory() {
    if (orderBlockHistoryTimer || !active || destroyed || !initialData || !hasMore ||
      candles.length >= standardHistoryLimit || !needsOrderBlockHistory()) return;
    // Reuse the chart's bounded pages and shared Binance limiter; never burst-load history.
    orderBlockHistoryTimer = setTimeout(async () => {
      orderBlockHistoryTimer = undefined;
      if (!active || destroyed || candles.length >= standardHistoryLimit || !needsOrderBlockHistory()) return;
      await loadOlder();
      scheduleOrderBlockHistory();
    }, Math.max(2500, olderRetryAt - Date.now()));
  }

  function ensureProjectionRoom() {
    if (!chart || !candles.length || userPanned || gestureActive) return;
    const scale = chart.timeScale(), range = scale.getVisibleLogicalRange();
    if (!range || range.to < candles.length - 1) return;
    const to = viewport.rightBoundary(candles.length, projectionLead());
    if (range.to < to) scale.setVisibleLogicalRange({ from: range.from, to });
  }

  function updateManualLevels() {
    if (!manualModel) return;
    manualLayer?.setData(manualModel);
    ensureProjectionRoom();
    const count = manualModel.planCount;
    byId('spotChartManualStatus').textContent = manualReadFailed ? 'Manual levels stale | last known plans' : `Manual: ${count} plan${count === 1 ? '' : 's'}, ${manualModel.levels.filter((level) => level.kind === 'tp').length} TPs${manualModel.enabled ? '' : ' | disabled'}`;
    byId('spotChartManualStatus').dataset.stale = String(manualReadFailed);
    if (fitFractals) candlesSeries?.applyOptions({ autoscaleInfoProvider: fractalAutoscale });
  }
  window.addEventListener('btc-spot-chart:manual-levels', (event) => { manualReadFailed = false; manualModel = event.detail; updateManualLevels(); });
  window.addEventListener('btc-spot-chart:manual-error', () => {
    manualReadFailed = true;
    byId('spotChartManualStatus').textContent = manualModel ? 'Manual levels stale | last known plans' : 'Manual levels unavailable';
    byId('spotChartManualStatus').dataset.stale = 'true';
  });

  function renderZoneLight(now = Date.now()) {
    if (!zoneLight) return;
    const currentHour = Math.floor(now / 3600000) * 3600000;
    const bot = botZone;
    const botKnown = typeof bot?.enabled === 'boolean';
    const mode = !botKnown ? 'Filterstatus onbekend'
      : bot.observeOnly ? 'Simulatie'
      : bot?.enabled ? 'Filter actief' : 'Alleen weergave';
    const phase = bot?.enabled ? (bot.through === currentHour && bot.expectedThrough === currentHour ? bot.phase : undefined)
      : botKnown ? (!zoneModel?.stale && zoneModel?.through * 1000 === currentHour ? zoneModel.phase : undefined)
      : undefined;
    const state = phase === 'impulse' || phase === 'correction' ? phase : 'unknown';
    zoneLight.dataset.phase = state;
    const waiting = bot?.reason === 'verification_failed' ? 'Verificatie mislukt'
      : bot?.reason === 'inactive' ? 'Monitor uit' : 'Wacht op bevestiging';
    const label = { impulse: 'Impuls', correction: 'Correctie', unknown: waiting }[state];
    const value = lightFailed ? 'Serverstatus niet bereikbaar' : label + ' · ' + mode;
    const title = bot?.enabled && bot.through
      ? 'Laatst verwerkt: ' + dateText(bot.through / 1000, { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' })
      : mode;
    zoneLight.title = title;
    const caption = zoneLight.querySelector('span');
    if (caption && caption.textContent !== value) caption.textContent = value;
  }

  // The light reads only the server checkpoint, even while the chart is loading.
  async function refreshZoneLight() {
    if (!active || destroyed || !zoneLight || lightController) return;
    renderZoneLight();
    if (Date.now() < lightRetryAt) return;
    const controller = lightController = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 8000);
    try {
      const response = await fetch(`/open-liquidity/v2/${asset}-spot-zone-status`, { signal: controller.signal, cache: 'no-store' });
      if (!response.ok) throw new Error('Zone status unavailable');
      const status = await response.json();
      if (status.market !== market || typeof status.enabled !== 'boolean') throw new Error('Invalid zone status');
      botZone = status;
      lightFailed = false;
      const pending = status.enabled && status.phase === 'unknown' && status.reason !== 'inactive';
      lightRetryAt = Math.min(status.expectedThrough + 3600000, Date.now() + (pending ? 5000 : 60000));
    } catch {
      if (!active || destroyed) return;
      botZone = undefined;
      lightFailed = true;
      lightRetryAt = Date.now() + 10000;
    } finally {
      clearTimeout(timeout);
      lightController = undefined;
      if (!destroyed) renderZoneLight();
    }
  }
  const lightTimer = zoneLight && setInterval(refreshZoneLight, 5000);

  function projectZones() {
    renderZoneLight();
    if (!zonesToggle || !gapLayer || !zoneSource || !candles.length) return;
    const status = byId('spotChartZoneStatus');
    if (!gapModel || !fractalModel) {
      status.textContent = 'Zones: wacht op ' + (!gapModel ? 'gapdata' : 'Daily-data');
      return;
    }
    // The chart watchdog rebuilds identical gap models between hourly closes.
    const now = Date.now();
    const inputs = [zoneSource, gapTimeline, gapModel.evaluatedThrough, fractalModel, closedDataVersion, Math.floor(now / 3600000)];
    if (zoneInputs && inputs.every((value, i) => value === zoneInputs[i])) return;
    try {
      zoneModel = gapBoxes.buildSpotZones(zoneSource, fractalModel, analysisCandles(), gapModel, now, symbol);
      gapLayer.setZones(zonesToggle.checked ? zoneModel.zones : []);
      zoneInputs = inputs;
      status.dataset.stale = String(zoneModel.stale || !zoneModel.phase);
      status.textContent = zoneModel.stale
        ? 'Zones t/m ' + dateText(zoneModel.through, { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' })
        : 'Zones: ' + ({ impulse: 'Impuls', correction: 'Correctie' }[zoneModel.phase] || 'onvoldoende data');
      if (zoneModel.zones.length) status.textContent += ' | zichtbaar vanaf ' +
        dateText(zoneModel.zones[0].fromTime, { day: 'numeric', month: 'short', year: 'numeric' });
      if (zoneSource.geometry?.archiveError) status.textContent += ' | archief onvolledig';
    } catch {
      zoneInputs = zoneModel = undefined;
      gapLayer.setZones([]);
      status.dataset.stale = 'true';
      status.textContent = 'Zones: onvoldoende data';
    }
    renderZoneLight(now);
  }

  async function refreshZones() {
    const now = Date.now();
    renderZoneLight(now);
    const currentHour = Math.floor(now / 3600000) * 3600000;
    if (!zonesToggle || !active || destroyed || !initialData || zoneController ||
        zoneSource?.through >= currentHour || now < zoneRetryAt) return;
    const controller = zoneController = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 20000);
    zoneRetryAt = Date.now() + 30000;
    try {
      const response = await fetch(`/open-liquidity/v2/${asset}-spot-zones`, { signal: controller.signal, cache: 'no-store' });
      if (!response.ok) throw new Error('Zones unavailable');
      const result = await response.json();
      if (controller.signal.aborted || destroyed) return;
      if (result?.symbol !== symbol || result.venue !== 'Binance Spot' || !Array.isArray(result.purples) ||
          !Number.isSafeInteger(result.through) || result.through < (zoneSource?.through || 0)) throw new Error('Invalid zones');
      zoneSource = result;
      projectZones();
    } catch {
      if (!zoneSource && zonesToggle.checked) byId('spotChartZoneStatus').textContent = 'Zones: bron niet beschikbaar';
    } finally { clearTimeout(timeout); zoneController = undefined; }
  }

  function toggleZones() {
    const status = byId('spotChartZoneStatus');
    status.hidden = !zonesToggle.checked;
    if (!zonesToggle.checked) gapLayer?.setZones([]);
    else status.textContent = 'Zones: laden...';
    zoneInputs = undefined;
    projectZones();
    void refreshZones();
    if (zonesToggle.checked) scheduleOrderBlockHistory();
  }
  zonesToggle?.addEventListener('change', toggleZones);
  if (zonesToggle?.checked) toggleZones();

  function updateGapProjection() {
    const status = byId('spotChartGapStatus');
    try {
      if (gapTimeline) gapModel = gapBoxes.buildGapBoxes(gapTimeline, Date.now(), symbol);
      if (!gapModel) return;
      gapLayer?.setData(gapModel, candles);
      projectZones();
      const stale = gapModel.evaluatedThrough < Math.floor(Date.now() / 3_600_000) * 3600;
      const current = gapModel.boxes.find((box) => box.openEnded);
      const time = dateText(gapModel.evaluatedThrough, { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit' });
      status.textContent = `Gap ${current ? `${money.format(current.lower)} - ${money.format(current.upper)}` : 'none'} | ${stale ? 'stale through' : 'closed through'} ${time}`;
      if (gapModel.history) {
        const source = gapModel.history.historicalAccuracy === 'causal-model-replay' ? 'Binance causal reconstruction' : 'Recorded Decentrader history';
        status.textContent += ` | ${source}: ${gapModel.history.records}h${gapModel.history.mismatches ? ` | ${gapModel.history.mismatches} source differences (Public V2 leading)` : ''}`;
      }
      if (gapTimeline?.historyReadFailed) status.textContent += gapModel.history
        ? ' | History read failed; last verified history retained'
        : ' | Historical recovery unavailable; current Public V2 data retained';
      status.dataset.stale = String(stale);
      if (fitFractals) candlesSeries?.applyOptions({ autoscaleInfoProvider: fractalAutoscale });
    } catch (error) {
      status.textContent = `Gap pending: ${error.message}`;
      status.dataset.stale = 'true';
    }
    updateGapFractalBreakouts();
  }

  function updateGapFractalBreakouts() {
    if (!fractalModel || !gapTimeline) return;
    const hour = Math.floor(Date.now() / 3_600_000);
    for (const state of breakoutStates) {
      const status = byId(`spotChartGap${state.name}Status`), inputs = state.inputs;
      if (inputs?.gap === gapTimeline && inputs.fractals === fractalModel &&
          inputs.version === closedDataVersion && inputs.hour === hour) continue;
      try {
        state.model = gapWeeklyBreaks[`buildGap${state.name}Breakouts`](analysisCandles(), gapTimeline, fractalModel, Date.now(), symbol);
        state.layer?.setData(state.model.signals);
        state.inputs = { gap: gapTimeline, fractals: fractalModel, version: closedDataVersion, hour };
        const stale = Date.parse(state.model.evaluatedThrough || '') < hour * 3_600_000 || !state.model.evaluatedThrough;
        status.textContent = `Gap / ${state.timeframe} breaks: ${state.model.signals.length}${stale ? ' | stale' : ''}`;
        status.dataset.stale = String(stale);
      } catch (error) {
        state.inputs = undefined; state.model = undefined; state.layer?.setData([]);
        status.textContent = `Gap / ${state.timeframe} breaks pending: ${error.message}`;
        status.dataset.stale = 'true';
      }
    }
  }

  function breakoutSnapshot(timeframe) {
    const state = breakoutStates.find(item => item.timeframe === timeframe), model = state.model;
    return model ? { ...model, signals: model.signals.map(signal => ({ ...signal, gap: { ...signal.gap },
      [state.levelsKey]: signal[state.levelsKey].map(level => ({ ...level })) })) } : null;
  }

  function updatePurpleAnnotations() {
    if (!intrusionModel || !byId(purpleRetestLines.toggle).checked) return;
    const status = byId(purpleRetestLines.status);
    const signals = intrusionModel.signals;
    const stale = Date.parse(intrusionModel.evaluatedThrough) < Math.floor(Date.now() / 3_600_000) * 3_600_000 || Boolean(purpleRetestLines.tracking?.issue);
    status.textContent = `${intrusionLabel}: ${signals.length}${stale ? ' | Onvolledige dekking' : ''}` +
      (purpleRetestLines.markers?.some(row => row.pending) ? ' | Signaal wacht op dYdX-uur' : '');
    intrusionLayer?.setDeltaRecords(deltaRecords);
    status.textContent += ` | F5m: ${signals.filter(signal => deltaRecords.get(signal.time)?.status === 'ok').length}/${signals.length}`;
    intrusionLayer?.setPocRecords(pocRecords);
    status.textContent += ` | POC: ${signals.filter(signal => pocRecords.get(signal.time)?.status === 'ok').length}/${signals.length}`;
    const loadingPoc = pocRecords.get(pocWorkingHour);
    if (loadingPoc?.status === 'pending') status.textContent += Number.isInteger(loadingPoc.tradesRead) && loadingPoc.tradesTotal > 0
      ? ` (loading: ${loadingPoc.tradesRead.toLocaleString('en-US')}/${loadingPoc.tradesTotal.toLocaleString('en-US')} trades)`
      : Number.isInteger(loadingPoc.pages) ? ` (loading: ${loadingPoc.pages} pages)` : ' (queued)';
    const unavailablePocs = signals.filter(signal => pocRecords.get(signal.time)?.status === 'unavailable').length;
    if (unavailablePocs) status.textContent += ` (${unavailablePocs} unavailable)`;
    status.dataset.stale = String(stale);
    void refreshIntrusionDelta();
    void refreshIntrusionPoc();
  }

  async function refreshIntrusionDelta() {
    if (!active || destroyed || !initialData || !byId('spotChartIntrusionDailyBreaks').checked ||
      !intrusionModel || deltaPending || Date.now() - deltaLastRequestAt < 2000) return deltaPending;
    const range = chart?.timeScale().getVisibleRange();
    const hours = intrusionModel.signals.filter(signal => !range || signal.time >= range.from && signal.time <= range.to)
      .map(signal => signal.time).sort((a, b) => b - a).filter(hour => {
      const record = deltaRecords.get(hour);
      return !record || record.status !== 'ok' && Date.parse(record.retryAt) <= Date.now();
    }).slice(0, 8);
    if (!hours.length) return;
    deltaLastRequestAt = Date.now();
    deltaController = new AbortController();
    const controller = deltaController, timeout = setTimeout(() => controller.abort(), 25_000);
    deltaPending = (async () => {
      try {
        const response = await fetch(`/open-liquidity/v2/${asset}-intrusion-futures-delta?hours=${hours.join(',')}`,
          { signal: controller.signal, cache: 'no-store' });
        if (!response.ok) throw new Error('Futures delta read unavailable');
        const records = futuresDelta.readDeltaResponse(await response.json(), symbol);
        if (records.some(record => !hours.includes(record.hour))) throw new Error('Unexpected Futures delta hour');
        if (destroyed || controller.signal.aborted) return;
        for (const hour of hours) {
          const record = records.find(row => row.hour === hour);
          deltaRecords.set(hour, record || { hour, status: 'unavailable', retryAt: new Date(Date.now() + 60_000).toISOString() });
        }
        while (deltaRecords.size > 5000) deltaRecords.delete(deltaRecords.keys().next().value);
        updatePurpleAnnotations();
      } catch {
        if (!destroyed && !controller.signal.aborted) {
          for (const hour of hours) if (deltaRecords.get(hour)?.status !== 'ok') deltaRecords.set(hour,
            { hour, status: 'unavailable', retryAt: new Date(Date.now() + 60_000).toISOString() });
          updatePurpleAnnotations();
        }
      } finally { clearTimeout(timeout); deltaPending = undefined; if (deltaController === controller) deltaController = undefined; }
    })();
    return deltaPending;
  }

  async function refreshIntrusionPoc() {
    if (!active || destroyed || !initialData || !byId('spotChartIntrusionDailyBreaks').checked ||
        !intrusionModel || pocPending || Date.now() - pocLastRequestAt < 5000) return pocPending;
    const range = chart?.timeScale().getVisibleRange();
    const signals = intrusionModel.signals.filter(signal => !range || signal.time === pocWorkingHour ||
      signal.time >= range.from && signal.time <= range.to);
    const hour = spotPoc.nextPocHour(signals, pocRecords, pocWorkingHour, range);
    if (hour === undefined) return;
    pocWorkingHour = hour;
    pocLastRequestAt = Date.now(); pocController = new AbortController();
    const controller = pocController, timeout = setTimeout(() => controller.abort(), 25_000);
    pocPending = (async () => {
      try {
        const response = await fetch(`/open-liquidity/v2/${asset}-intrusion-spot-poc?hour=${hour}`,
          { signal: controller.signal, cache: 'no-store' });
        if (!response.ok) throw new Error('Spot POC read unavailable');
        const record = spotPoc.readPocResponse(await response.json(), symbol, hour);
        if (destroyed || controller.signal.aborted) return;
        pocRecords.set(hour, record);
        if (record.status !== 'pending') pocWorkingHour = undefined;
        while (pocRecords.size > 5000) pocRecords.delete(pocRecords.keys().next().value);
        updatePurpleAnnotations();
      } catch {
        if (!destroyed && !controller.signal.aborted) {
          pocRecords.set(hour, { hour, status: 'unavailable', retryAt: new Date(Date.now() + 60_000).toISOString() });
          pocWorkingHour = undefined; updatePurpleAnnotations();
        }
      } finally { clearTimeout(timeout); pocPending = undefined; if (pocController === controller) pocController = undefined; }
    })();
    return pocPending;
  }

  function refreshIntrusionHistory() {
    if (!destroyed) window.dispatchEvent(new CustomEvent('btc-spot-chart:intrusion-source-ready'));
  }
  function updateYellows() {
    const status = byId('spotChartYellowsStatus');
    status.hidden = !byId('spotChartYellows').checked;
    if (status.hidden) {
      if (yellowMarkers.length) { yellowMarkers = []; yellowLayer?.setData([]); }
      yellowInputs = undefined;
      return;
    }
    const hour = Math.floor(Date.now() / 3_600_000);
    try {
      if (!intrusionHistory) throw new Error('Awaiting saved Spot intrusions');
      if (!yellowInputs || yellowInputs.history !== intrusionHistory || yellowInputs.version !== closedDataVersion || yellowInputs.hour !== hour) {
        yellowMarkers = intrusionDailyBreaks.buildYellowIntrusionMarkers(candles, intrusionHistory, Date.now(), market);
        yellowLayer?.setData(yellowMarkers, candles);
        yellowInputs = { history: intrusionHistory, version: closedDataVersion, hour };
      }
      status.textContent = `Yellows: ${yellowMarkers.length} | candle close${intrusionReadFailed ? ' | stale' : ''}`;
      status.dataset.stale = String(intrusionReadFailed);
    } catch (error) {
      yellowMarkers = []; yellowLayer?.setData([]); yellowInputs = undefined;
      status.textContent = `Yellows pending: ${error.message}`;
      status.dataset.stale = 'true';
    }
  }
  function attachRetestOverlay(overlay) {
    if (!overlay.layer) overlay.layer = new gapWeeklyBreaks.GapWeeklyBreakoutPrimitive(overlay.color, overlay.width);
    overlay.lossLayer = new gapWeeklyBreaks.GapWeeklyBreakoutPrimitive(overlay.layer.color, overlay.layer.lineWidth, [7, 4, 1, 4]);
    overlay.pendingLayer = new gapWeeklyBreaks.GapWeeklyBreakoutPrimitive(overlay.layer.color, overlay.layer.lineWidth, [3, 5]);
    overlay.layer.setVisible(byId(overlay.toggle).checked);
    overlay.lossLayer.setVisible(byId(overlay.toggle).checked);
    overlay.pendingLayer.setVisible(byId(overlay.toggle).checked);
    candlesSeries.attachPrimitive(overlay.layer);
    candlesSeries.attachPrimitive(overlay.lossLayer);
    candlesSeries.attachPrimitive(overlay.pendingLayer);
  }

  function refreshRetestOverlays() {
    for (const overlay of retestLineOverlays) void refreshRetestMarkers(overlay);
  }

  function syncRetestTimeLabels() {
    if (!retestTimeLabels) return;
    // Both layers stay on the same candle. Purple surrounds the narrower pink stroke.
    const pinkTimes = byId(atrPurpleLines.toggle).checked
      ? new Set(atrPurpleLines.markers?.map(marker => marker.time)) : undefined;
    for (const layer of [purpleRetestLines.layer, purpleRetestLines.lossLayer, purpleRetestLines.pendingLayer]) {
      layer.setOutlineTimes(pinkTimes);
    }
    const byTime = new Map();
    for (const overlay of retestLineOverlays) {
      if (!byId(overlay.toggle).checked) continue;
      for (const marker of overlay.markers || []) {
        const previous = byTime.get(marker.time);
        const purple = overlay.mode === 'purple' || overlay.mode === 'atr-purple' || overlay === purpleFlexLines;
        const cells = purple ? gapWeeklyBreaks.purpleCloseTimeframes(marker, retestCandleCloses) : previous?.cells;
        byTime.set(marker.time, { time: marker.time, color: overlay.layer.color, cells });
      }
    }
    retestTimeLabels.setData([...byTime.values()].sort((a, b) => a.time - b.time));
  }

  function projectRetestMarkers(overlay) {
    if (!overlay.spotMarkers) return;
    const markers = overlay.spotMarkers.filter(marker => retestCandleCloses.get(marker.time) === marker.close);
    overlay.markers = markers;
    const losses = markers.filter(marker => marker.loss), pending = markers.filter(marker => marker.pending);
    overlay.layer.setOmittedLineTimes(new Set(losses.map(marker => marker.time)));
    overlay.layer.setData(markers.filter(marker => !marker.pending));
    overlay.lossLayer.setData(losses);
    overlay.pendingLayer.setData(pending);
    syncRetestTimeLabels();
    const through = overlay.verifiedThrough;
    if (overlay === purpleRetestLines) {
      intrusionModel = { symbol, market, venue: 'Binance Spot', intrusionSource: 'binance-spot', visibilityFilter: 'retest-trades',
        evaluatedThrough: new Date(through).toISOString(), signals: markers.filter(marker => !marker.pending) };
      updatePurpleAnnotations();
    } else {
      const status = byId(overlay.status);
      status.textContent = `${overlay.label}: ${markers.length - pending.length} | t/m ${dateText(through / 1000, { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' })}` +
        (pending.length ? ' | Signaal wacht op dYdX-uur' : '') + (overlay.tracking?.issue ? ' | Onvolledige dekking' : '');
      status.dataset.stale = String(through < Math.floor(Date.now() / 3_600_000) * 3_600_000 || Boolean(overlay.tracking?.issue));
    }
  }

  // Leave the second sizing-cache slot available for the interactive Retest.
  const pendingMarkers = new Set();
  let loadingMarkers = false;
  async function refreshRetestMarkers(overlay) {
    pendingMarkers.add(overlay);
    if (loadingMarkers) return;
    loadingMarkers = true;
    try {
      for (const next of pendingMarkers) {
        pendingMarkers.delete(next);
        await loadRetestMarkers(next);
      }
    } finally {
      loadingMarkers = false;
    }
  }

  async function loadRetestMarkers(overlay) {
    if (!active || !initialData || destroyed || !overlay.lossLayer || !byId(overlay.toggle).checked ||
        overlay.controller || Date.now() < overlay.retryAt || overlay.through >= Math.floor(Date.now() / 3_600_000) * 3_600_000) return;
    const controller = new AbortController();
    overlay.controller = controller;
    const timeout = setTimeout(() => controller.abort(), 15_000);
    const status = byId(overlay.status);
    try {
      const query = new URLSearchParams({ market, strategy: overlay.mode, view: 'trade-markers', ...retestSizing });
      const response = await fetch(`/open-liquidity/v2/green-retest?${query}`, { signal: controller.signal, cache: 'no-store' });
      if (!response.ok) throw new Error('Retest markers temporarily unavailable');
      const result = await response.json();
      const through = result.incompleteAt ?? result.through;
      if (result.market !== market || result.strategy !== overlay.mode || result.symbol !== symbol ||
          result.venue !== 'Binance Spot' || result.interval !== '1h' || !Number.isSafeInteger(result.from) ||
          !Number.isSafeInteger(result.through) || !Number.isSafeInteger(through) || result.from >= through || through > result.through ||
          !Array.isArray(result.markers) || result.markers.some((marker, i) => !Number.isSafeInteger(marker.time) ||
            marker.time % 3600 !== 0 || marker.time * 1000 < result.from || marker.closedAt !== marker.time + 3600 ||
            (marker.pending === true ? marker.closedAt * 1000 !== through || marker.loss : marker.closedAt * 1000 >= through) ||
            (i > 0 && result.markers[i - 1].time >= marker.time) || !Number.isFinite(marker.close) || marker.close <= 0 ||
            !['long', 'short'].includes(marker.direction) || typeof marker.loss !== 'boolean')) throw new Error('Invalid retest markers');
      if (!destroyed && !controller.signal.aborted) {
        overlay.through = result.through;
        overlay.verifiedThrough = through;
        overlay.spotMarkers = result.markers;
        overlay.tracking = result.tracking;
        projectRetestMarkers(overlay);
      }
    } catch {
      if (!destroyed && active && byId(overlay.toggle).checked) {
        if (!overlay.markers) status.textContent = `${overlay.label}: data nog niet beschikbaar`;
        status.dataset.stale = 'true';
      }
    } finally {
      clearTimeout(timeout);
      overlay.controller = undefined;
      overlay.retryAt = active && byId(overlay.toggle).checked && !controller.signal.aborted ? Date.now() + 60_000 : 0;
      if (controller.signal.aborted && active && !destroyed && byId(overlay.toggle).checked) setTimeout(() => refreshRetestMarkers(overlay), 500);
    }
  }
  window.addEventListener('spot-retest:sizing', event => {
    if (event.detail?.market !== market) return;
    const next = event.detail.inputs ?? {};
    if (JSON.stringify(next) === JSON.stringify(retestSizing)) return;
    retestSizing = next;
    for (const overlay of retestLineOverlays) {
      overlay.controller?.abort();
      overlay.retryAt = overlay.through = 0;
      overlay.spotMarkers = overlay.markers = undefined;
      overlay.layer?.setData([]);
      overlay.lossLayer?.setData([]);
      overlay.pendingLayer?.setData([]);
      byId(overlay.status).textContent = `${overlay.label}: Retest laden`;
    }
    syncRetestTimeLabels();
    refreshRetestOverlays();
  });
  window.addEventListener('btc-spot-chart:intrusion-history', event => {
    if (event.detail?.market !== market || event.detail.source !== 'binance-spot-recorded-intrusions') return;
    intrusionHistory = event.detail; intrusionReadFailed = false;
    updateYellows();
  });
  window.addEventListener('btc-spot-chart:intrusion-error', () => {
    intrusionReadFailed = true;
    updateYellows();
  });
  window.addEventListener('btc-spot-chart:gap-timeline', (event) => { gapTimeline = event.detail; updateGapProjection(); });
  window.addEventListener('btc-spot-chart:gap-error', (event) => {
    byId('spotChartGapStatus').textContent = `Gap unavailable: ${event.detail}`;
    byId('spotChartGapStatus').dataset.stale = 'true';
  });

  function projectionStatus(text, stale = false) {
    byId('spotChartFractalStatus').textContent = text;
    byId('spotChartFractalStatus').dataset.stale = String(stale);
  }
  function projectLoadedCandles() {
    if (!fractalBundle || !fractalLayer) return;
    try {
      fractalModel = fractals.projectFractals(fractalBundle, analysisCandles(), symbol);
      fractalLayer.setData(fractalModel.levels);
      projectZones();
      updateGapFractalBreakouts();
      projectionStatus(`D/W/M closed through ${dateText(Date.parse(fractalModel.evaluatedThrough) / 1000, { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit' })}`);
      if (fitFractals) candlesSeries.applyOptions({ autoscaleInfoProvider: fractalAutoscale });
    } catch (error) {
      projectionStatus(`D/W/M pending: ${error.message}`, true);
    }
  }
  function fractalAutoscale(base) {
    const result = base();
    if (!result || !fitFractals || !fractalLayer) return result;
    const prices = fractalLayer.visibleLevels().filter((level) => level.isCurrent && !level.broken).map((level) => level.price);
    const gap = byId('spotChartGap').checked && gapModel?.boxes.find((box) => box.openEnded);
    if (gap) prices.push(gap.lower, gap.upper);
    prices.push(...(manualLayer?.visiblePrices() || []));
    return { ...result, priceRange: {
      minValue: Math.min(result.priceRange.minValue, ...prices),
      maxValue: Math.max(result.priceRange.maxValue, ...prices)
    } };
  }
  async function refreshFractals(force = false) {
    if (!initialData || !active || destroyed || fractalPending) return fractalPending;
    const hour = Math.floor(Date.now() / 3_600_000) * 3_600_000;
    if (!force && (Date.parse(fractalModel?.evaluatedThrough || '') >= hour || Date.now() < fractalRetryAt)) return;
    // One shared higher-timeframe read per closed hour, never one read per live tick.
    fractalRetryAt = Date.now() + 5000;
    fractalPending = (async () => {
      const controller = new AbortController();
      const timeout = setTimeout(() => controller.abort(), 25_000);
      try {
        const response = await fetch(`/open-liquidity/v2/${asset}-spot-fractal-projections`, { signal: controller.signal, cache: 'no-store' });
        if (!response.ok) {
          const retry = Number(response.headers.get('Retry-After'));
          fractalRetryAt = Date.now() + Math.max(60, Number.isFinite(retry) ? retry : 60) * 1000;
          throw new Error(`source unavailable (${response.status})`);
        }
        const bundle = await response.json();
        if (destroyed) return;
        if (Date.parse(bundle.evaluatedThrough) < hour) throw new Error('awaiting current closed hour');
        fractalBundle = bundle;
        const lastClosed = candles.filter((candle) => candle.closed).at(-1);
        if (!lastClosed || (lastClosed.time + 3600) * 1000 < Date.parse(bundle.evaluatedThrough)) await loadRecent();
        if (!destroyed) projectLoadedCandles();
      } catch (error) {
        if (!destroyed) projectionStatus(`D/W/M stale: ${error.name === 'AbortError' ? 'request timed out' : error.message}`, true);
      } finally { clearTimeout(timeout); fractalPending = undefined; }
    })();
    return fractalPending;
  }

  function dateText(time, options) {
    return new Intl.DateTimeFormat('nl-NL', { timeZone: zone, ...options }).format(new Date(time * 1000));
  }
  function setFeed(state, text) {
    byId('spotChartFeed').dataset.state = state;
    byId('spotChartFeed').textContent = text;
  }
  function feedText() {
    if (!active) { setFeed('paused', 'Paused'); return; }
    const count = `${candles.length.toLocaleString('en-US')} candles`;
    const clock = lastSourceTime ? dateText(lastSourceTime / 1000, { hour: '2-digit', minute: '2-digit', second: '2-digit' }) : '-';
    if (lastTickAt && Date.now() - lastTickAt < 12_000) setFeed('live', `Live | ${clock} | ${count}`);
    else if (initialData) setFeed('retry', `REST | ${clock} | ${count}`);
    else setFeed('connecting', 'Connecting');
  }
  function message(text, error = false) {
    const node = byId('spotChartMessage');
    node.hidden = !text;
    node.textContent = text || '';
    node.dataset.error = String(error);
  }
  function legend(candle) {
    if (!candle) return;
    byId('spotChartOhlc').dataset.direction = candle.close >= candle.open ? 'up' : 'down';
    for (const key of ['open', 'high', 'low', 'close']) byId(`spotChart${key[0].toUpperCase()}${key.slice(1)}`).textContent = money.format(candle[key]);
    byId('spotChartCandleTime').textContent = dateText(candle.time, { day: '2-digit', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit' });
  }
  function bar(candle) {
    return { time: candle.time, open: candle.open, high: candle.high, low: candle.low, close: candle.close };
  }
  function applyCandles(next, singleUpdate) {
    const range = chart.timeScale().getVisibleLogicalRange();
    const oldFirst = candles[0]?.time;
    const previousCount = candles.length;
    const following = initialData && !userPanned && !gestureActive && range && range.to >= candles.length - 2;
    const wasInitial = initialData;
    candles = next;
    if (singleUpdate && wasInitial && oldFirst === next[0]?.time) {
      candlesSeries.update(bar(singleUpdate));
    } else {
      candlesSeries.setData(candles.map(bar));
      if (wasInitial && range && oldFirst !== undefined) {
        const offset = candles.findIndex((candle) => candle.time === oldFirst);
        if (offset >= 0) chart.timeScale().setVisibleLogicalRange({ from: range.from + offset, to: range.to + offset });
      }
    }
    initialData = true;
    if (!wasInitial) {
      selectRange(window.innerWidth < 680 ? '60' : '120');
      window.dispatchEvent(new CustomEvent('btc-spot-chart:ready', { detail: window.btcSpotChart }));
    } else if (following) chart.timeScale().scrollToPosition(Math.max(projectionLead() + viewport.RIGHT_BUFFER, range.to - (previousCount - 1)), false);
    if (!hovering) legend(candles[candles.length - 1]);
    message('');
    feedText();
    const lastClosed = candles.filter((candle) => candle.closed).at(-1)?.time;
    const key = `${candles[0]?.time}|${lastClosed}|${candles.length}`;
    if (key !== fractalKey || !singleUpdate) {
      closedDataVersion += 1;
      manualLayer?.setCandles(candles);
      hourlyBoxModel = hourlyBoxes.buildHourlyFractalBoxes(candles);
      hourlyBoxLayer.setData(hourlyBoxModel.boxes, candles);
      updateOrderBlocks();
      updateYellows();
      updateGapProjection();
    }
    if (key !== fractalKey || !singleUpdate || singleUpdate.closed) {
      retestCandleCloses = new Map(candles.filter(candle => candle.closed).map(candle => [candle.time, candle.close]));
      for (const overlay of retestLineOverlays) projectRetestMarkers(overlay);
    }
    if (key !== fractalKey || !singleUpdate) { fractalKey = key; projectLoadedCandles(); }
    if (gestureActive && oldFirst !== candles[0]?.time) gestures?.rebase();
    void refreshFractals();
    void refreshIntrusionHistory();
  }
  function selectRange(value) {
    if (!chart || !candles.length) return;
    userPanned = false;
    chart.clearCrosshairPosition();
    chart.timeScale().setVisibleLogicalRange(viewport.presetRange(candles.length, projectionLead(), value === 'all' ? candles.length : Number(value)));
    chart.priceScale('right').applyOptions({ autoScale: true });
    panel.querySelectorAll('[data-spot-range]').forEach((button) => {
      button.setAttribute('aria-pressed', String(button.dataset.spotRange === String(value)));
    });
  }
  function zoom(factor) {
    gestures?.zoom(factor);
  }

  async function ensureChart() {
    if (initialization) return initialization;
    initialization = (async () => {
      library = await import(new URL('vendor/lightweight-charts-5.2.1.mjs', assetBase).href);
      if (destroyed) return;
      chart = library.createChart(byId('spotChartCanvas'), {
        autoSize: true,
        layout: { background: { type: library.ColorType.Solid, color: '#131722' }, textColor: '#b2b5be', fontSize: 12, fontFamily: '-apple-system, BlinkMacSystemFont, Segoe UI, Arial, sans-serif', attributionLogo: true },
        grid: { vertLines: { visible: false }, horzLines: { visible: false } },
        crosshair: { mode: library.CrosshairMode.Normal, vertLine: { color: '#787b86', labelBackgroundColor: '#363a45' }, horzLine: { color: '#787b86', labelBackgroundColor: '#363a45' } },
        rightPriceScale: { borderColor: '#2a2e39', minimumWidth: 80, scaleMargins: { top: .08, bottom: .08 } },
        timeScale: { borderColor: '#2a2e39', timeVisible: true, secondsVisible: false, rightOffset: projectionLead() + viewport.RIGHT_BUFFER, barSpacing: 8,
          tickMarkFormatter: (time, type) => dateText(time, type <= library.TickMarkType.DayOfMonth ? { day: 'numeric', month: 'short' } : { hour: '2-digit', minute: '2-digit' }) },
        localization: { locale: 'en-US', priceFormatter: (value) => money.format(value), timeFormatter: (time) => dateText(time, { day: '2-digit', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit' }) },
        handleScroll: false, handleScale: false, kineticScroll: { mouse: false, touch: false }
      });
      candlesSeries = chart.addSeries(library.CandlestickSeries, {
        upColor: '#26a69a', downColor: '#ef5350', borderVisible: false,
        wickUpColor: '#26a69a', wickDownColor: '#ef5350',
        priceFormat: { type: 'price', precision: priceDigits, minMove: minPriceMove }, autoscaleInfoProvider: fractalAutoscale
      });
      manualLayer = new manualLevels.ManualLevelLines(candlesSeries);
      candlesSeries.attachPrimitive(manualLayer);
      manualLayer.setLead(Number(byId('spotChartGapLead').value));
      manualLayer.setVisible(byId('spotChartManual').checked);
      updateManualLevels();
      gapLayer = new gapBoxes.GapBoxPrimitive();
      gapLayer.setOptions({ visible: byId('spotChartGap').checked, lead: Number(byId('spotChartGapLead').value) });
      candlesSeries.attachPrimitive(gapLayer);
      fractalLayer = new fractals.FractalPrimitive();
      candlesSeries.attachPrimitive(fractalLayer);
      hourlyBoxLayer = new hourlyBoxes.HourlyFractalBoxPrimitive();
      hourlyBoxLayer.setVisible(byId('spotChartHourlyBoxes').checked);
      candlesSeries.attachPrimitive(hourlyBoxLayer);
      orderBlockLayer = new orderBlocks.OrderBlockPrimitive();
      updateOrderBlockFont();
      orderBlockLayer.setLabelAnchor(() => gapLayer?.rightEdgeCoordinate() ?? null);
      orderBlockLayer.setVisible(byId('spotChartOrderBlocks').checked);
      candlesSeries.attachPrimitive(orderBlockLayer);
      yellowLayer = new intrusionDailyBreaks.YellowIntrusionPrimitive();
      yellowLayer.setVisible(byId('spotChartYellows').checked);
      candlesSeries.attachPrimitive(yellowLayer);
      yellowInputs = undefined;
      updateYellows();
      // Draw Weekly last so orange remains visible when both mark the same candle.
      for (const state of [...breakoutStates].reverse()) {
        state.layer = new gapWeeklyBreaks[`Gap${state.name}BreakoutPrimitive`]();
        state.layer.setVisible(byId(`spotChartGap${state.name}Breaks`).checked);
        candlesSeries.attachPrimitive(state.layer);
      }
      updateGapFractalBreakouts();
      intrusionLayer = new intrusionDailyBreaks.IntrusionDailyBreakoutPrimitive();
      purpleRetestLines.layer = intrusionLayer;
      intrusionLayer.setDeltaEnabled(true);
      intrusionLayer.setPocEnabled(true);
      updateOrderBlockFont();
      for (const overlay of retestLineOverlays) attachRetestOverlay(overlay);
      retestTimeLabels = new gapWeeklyBreaks.RetestCandleTimeLabels(zone);
      candlesSeries.attachPrimitive(retestTimeLabels);
      gestures = interactions.install(chartCanvas, {
        read: () => {
          if (!initialData || destroyed) return null;
          const time = chart.timeScale().getVisibleLogicalRange(), price = candlesSeries.priceScale().getVisibleRange();
          if (!time || !price || price.to <= price.from) return null;
          const top = candlesSeries.priceToCoordinate(price.to), bottom = candlesSeries.priceToCoordinate(price.from);
          if (top === null || bottom === null || bottom <= top) return null;
          return { time, price, width: chart.timeScale().width(), height: chartCanvas.clientHeight - chart.timeScale().height(),
            priceTopY: top, pricePixels: bottom - top };
        },
        constraints: () => ({ count: candles.length, lead: projectionLead(), minPriceMove }),
        apply: (view) => {
          if (destroyed) return;
          if (view.time) chart.timeScale().setVisibleLogicalRange(view.time);
          if (view.price) candlesSeries.priceScale().setVisibleRange(view.price);
        },
        onStart: () => { gestureActive = true; },
        onEnd: () => { gestureActive = false; },
        onChange: (kind) => {
          if (kind === 'pan') userPanned = true;
          panel.querySelectorAll('[data-spot-range]').forEach((button) => button.setAttribute('aria-pressed', 'false'));
        },
        onTap: (point) => {
          const range = chart.timeScale().getVisibleLogicalRange();
          if (!range) return;
          const candle = candles[Math.round(range.from + point.x / chart.timeScale().width() * (range.to - range.from))];
          const price = candlesSeries.coordinateToPrice(point.y);
          if (candle && price !== null) chart.setCrosshairPosition(price, candle.time, candlesSeries);
        },
        reset: () => selectRange(window.innerWidth < 680 ? '60' : '120')
      });
      chart.subscribeCrosshairMove((param) => {
        const value = param.seriesData.get(candlesSeries);
        hovering = Boolean(value && param.point);
        legend(hovering ? candles.find((candle) => candle.time === value.time) : candles[candles.length - 1]);
      });
      chart.timeScale().subscribeVisibleLogicalRangeChange((range) => {
        if (range && range.from < (zonesToggle?.checked ? 180 : 35) && initialData && active) void loadOlder();
      });
      window.btcSpotChart = Object.freeze({
        symbol, market, venue: 'Binance Spot', interval: '1h', chart,
        candleSeries: candlesSeries,
        getCandles: () => candles.map((candle) => ({ ...candle })),
        getFractalProjections: () => fractalModel ? { ...fractalModel, levels: fractalModel.levels.map((level) => ({ ...level })) } : null,
        getHourlyFractalBoxes: () => hourlyBoxModel ? { evaluatedThrough: hourlyBoxModel.evaluatedThrough,
          boxes: hourlyBoxModel.boxes.map((box) => ({ ...box })), fractals: hourlyBoxModel.fractals.map((fractal) => ({ ...fractal })) } : null,
        getOrderBlocks: () => orderBlockModel ? { ...orderBlockModel, blocks: orderBlockModel.blocks.map(block => ({ ...block })) } : null,
        getOrderBlockClusters: () => orderBlockLayer?.getClusters() || [],
        getOrderBlockLabels: () => orderBlockLayer?.getLabels() || [],
        getBrokenOrderBlockRankLabels: () => orderBlockLayer?.getBrokenRankLabels() || [],
        getGapProjections: () => gapModel ? { ...gapModel, boxes: gapModel.boxes.map((box) => ({ ...box })) } : null,
        getGapIntrusionMarkers: () => (greenRetestLines.markers || []).map(marker => ({ ...marker })),
        getZones: () => (zoneModel?.zones || []).map(zone => ({ ...zone })),
        getYellowIntrusionMarkers: () => yellowMarkers.map(marker => ({ ...marker })),
        getVisibleGapIntrusionMarkers: () => byId(greenRetestLines.toggle).checked ? (greenRetestLines.markers || []).map(marker => ({ ...marker })) : [],
        getGapWeeklyBreakouts: () => breakoutSnapshot('W'),
        getGapDailyBreakouts: () => breakoutSnapshot('D'),
        getIntrusionDailyBreakouts: () => intrusionModel ? { ...intrusionModel, signals: intrusionModel.signals.map(signal => ({ ...signal })) } : null,
        getRetestMarkers: (mode) => (retestLineOverlays.find(overlay => overlay.mode === mode)?.markers || []).map(marker => ({ ...marker })),
        getRetestTimeLabels: () => retestTimeLabels?.getLabels() || [],
        getIntrusionDeltaLabels: () => intrusionLayer?.getDeltaLabels() || [],
        getIntrusionPocCrosses: () => intrusionLayer?.getPocCrosses() || [],
        getIntrusionSpotPoc: () => [...pocRecords.values()].map(record => ({ ...record, ...(record.poc ? { poc: { ...record.poc } } : {}) })),
        getIntrusionFuturesDelta: () => [...deltaRecords.values()].map(record => ({ ...record, ...(record.candle ? { candle: { ...record.candle } } : {}) })),
        getManualLevels: () => manualModel ? { ...manualModel, levels: manualModel.levels.map((level) => ({ ...level })) } : null,
        getManualProjections: () => manualLayer ? manualLayer.projectionBoxes().map((box) => ({ ...box })) : []
      });
      watchdog = setInterval(() => {
        if (!active) return;
        scheduleOrderBlockHistory();
        feedText();
        updateYellows();
        updateGapProjection();
        void refreshZones();
        void refreshFractals();
        void refreshIntrusionHistory();
        void refreshIntrusionDelta();
        void refreshIntrusionPoc();
        refreshRetestOverlays();
        if (!lastTickAt || Date.now() - lastTickAt > 12_000) {
          if (Date.now() - lastRestAt >= 30_000) void loadRecent();
          if (socket && Date.now() - (lastTickAt || lastRestAt) > 20_000) socket.close();
        }
      }, 5_000);
    })().catch((error) => {
      initialization = undefined;
      message('Chart could not be loaded. Use refresh to retry.', true);
      setFeed('retry', error.message || 'Chart unavailable');
      throw error;
    });
    return initialization;
  }

  async function fetchPage(before) {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 20_000);
    try {
      const url = new URL(api, location.origin);
      if (before !== undefined) url.searchParams.set('before', String(before));
      const response = await fetch(url, { signal: controller.signal, cache: 'no-store' });
      if (!response.ok) throw new Error(`Binance chart feed unavailable (${response.status})`);
      const page = await response.json();
      if (page.symbol !== symbol || page.venue !== 'Binance Spot' || page.interval !== '1h' ||
        !Array.isArray(page.candles) || !Number.isFinite(Date.parse(page.fetchedAt))) throw new Error('Unexpected chart data source');
      const version = Date.parse(page.fetchedAt);
      return { ...page, candles: page.candles.map((candle) => ({ ...candle, version })) };
    } finally { clearTimeout(timeout); }
  }
  async function loadRecent() {
    if (recentPending || destroyed) return recentPending;
    lastRestAt = Date.now();
    byId('spotChartRefresh').disabled = true;
    recentPending = (async () => {
      try {
        const page = await fetchPage();
        if (destroyed) return;
        if (!page.candles.length) throw new Error(`No ${symbol} candles returned`);
        const next = mergeChartCandles(page.candles);
        if (!next.length) throw new Error(`No valid ${symbol} candles returned`);
        hasMore = hasMore && page.hasMore;
        lastSourceTime = Math.max(lastSourceTime, Date.parse(page.fetchedAt));
        applyCandles(next);
        void refreshZones();
        refreshRetestOverlays();
      } catch (error) {
        if (!initialData) message(`${symbol} candles are unavailable. Use refresh to retry.`, true);
        setFeed('retry', error.name === 'AbortError' ? 'Binance request timed out' : error.message);
      } finally {
        recentPending = undefined;
        byId('spotChartRefresh').disabled = false;
      }
    })();
    return recentPending;
  }
  async function loadOlder() {
    if (olderPending || !hasMore || !candles.length || Date.now() < olderRetryAt || candles.length >= chartHistoryLimit()) return;
    olderPending = true;
    const before = candles[0].time * 1000;
    try {
      const page = await fetchPage(before);
      if (destroyed) return;
      const next = mergeChartCandles(page.candles);
      hasMore = page.hasMore && next[0]?.time < candles[0].time;
      applyCandles(next);
    } catch (error) {
      olderRetryAt = Date.now() + 30_000;
      setFeed('retry', 'Earlier candles unavailable; retrying later');
    } finally { olderPending = false; }
  }

  function disconnect() {
    clearTimeout(reconnectTimer);
    reconnectTimer = undefined;
    if (socket) { const previous = socket; socket = undefined; previous.onclose = null; previous.onmessage = null; previous.close(); }
  }
  function openStream() {
    if (!active || destroyed || socket) return;
    const current = new WebSocket(streamUrls[failures % streamUrls.length]);
    socket = current;
    current.onmessage = (event) => {
      if (socket !== current || !active) return;
      let candle;
      try { candle = data.streamCandle(JSON.parse(event.data), symbol); } catch { return; }
      if (!candle || candle.version < lastSourceTime - 120_000 || candle.time * 1000 > Date.now() + 60_000) return;
      const previous = candles[candles.length - 1];
      const existing = candles.find((row) => row.time === candle.time);
      if (existing && existing.version > candle.version) return;
      lastTickAt = Date.now();
      lastSourceTime = candle.version;
      failures = 0;
      if (!initialData) candles = mergeChartCandles([candle]);
      else applyCandles(mergeChartCandles([candle]), previous && candle.time >= previous.time ? candle : undefined);
      feedText();
    };
    current.onerror = () => { if (socket === current) setFeed('retry', 'Reconnecting'); };
    current.onclose = () => {
      if (socket !== current) return;
      socket = undefined;
      if (!active || destroyed) return;
      failures += 1;
      feedText();
      reconnectTimer = setTimeout(() => { reconnectTimer = undefined; openStream(); }, Math.min(30_000, 1000 * 2 ** Math.min(failures, 5)));
      if (Date.now() - lastRestAt > 15_000) void loadRecent();
    };
  }
  async function syncActivity() {
    active = inView && !document.hidden && navigator.onLine;
    if (!active) {
      lightController?.abort();
      if (!navigator.onLine) { lightFailed = true; botZone = undefined; renderZoneLight(); }
      zoneController?.abort();
      deltaController?.abort(); pocController?.abort();
      for (const overlay of retestLineOverlays) overlay.controller?.abort();
      clearTimeout(orderBlockHistoryTimer); orderBlockHistoryTimer = undefined; gestures?.cancel(); disconnect(); feedText(); return;
    }
    try {
      lightRetryAt = 0;
      void refreshZoneLight();
      await ensureChart();
      if (!active || destroyed) return;
      openStream();
      void refreshZones();
      refreshRetestOverlays();
      if (!initialData || Date.now() - lastRestAt > 30_000) void loadRecent();
      feedText();
      scheduleOrderBlockHistory();
    } catch { /* The panel displays the library load error. */ }
  }

  byId('spotChartRefresh').addEventListener('click', async () => {
    try { await ensureChart(); await loadRecent(); await refreshFractals(true); void refreshIntrusionHistory(true); if (active) openStream(); } catch { /* Visible error remains retryable. */ }
  });
  for (const [id, key] of [['spotChartDaily', 'daily'], ['spotChartWeekly', 'weekly'], ['spotChartMonthly', 'monthly'], ['spotChartBroken', 'broken']]) {
    byId(id).addEventListener('change', (event) => {
      fractalLayer?.setOptions({ [key]: event.target.checked });
      if (fitFractals) candlesSeries?.applyOptions({ autoscaleInfoProvider: fractalAutoscale });
    });
  }
  byId('spotChartFitFractals').addEventListener('click', () => {
    fitFractals = !fitFractals;
    byId('spotChartFitFractals').setAttribute('aria-pressed', String(fitFractals));
    candlesSeries?.applyOptions({ autoscaleInfoProvider: fractalAutoscale });
    chart?.priceScale('right').applyOptions({ autoScale: true });
  });
  byId('spotChartHourlyBoxes').addEventListener('change', (event) => hourlyBoxLayer?.setVisible(event.target.checked));
  function updateOrderBlockHistoryDemand() {
    if (needsOrderBlockHistory()) scheduleOrderBlockHistory();
    else { clearTimeout(orderBlockHistoryTimer); orderBlockHistoryTimer = undefined; }
  }
  byId('spotChartOrderBlocks').addEventListener('change', event => {
    orderBlockLayer?.setVisible(event.target.checked);
    updateOrderBlockHistoryDemand();
  });
  byId('spotChartObLength').addEventListener('change', event => {
    const length = Number(event.target.value);
    if (!Number.isInteger(length) || length < 1 || length > 100) event.target.value = String(orderBlockModel?.length || 5);
    updateOrderBlocks();
  });
  byId('spotChartObMitigation').addEventListener('change', updateOrderBlocks);
  byId('spotChartYellows').addEventListener('change', event => {
    yellowLayer?.setVisible(event.target.checked);
    updateYellows();
    if (event.target.checked) refreshIntrusionHistory();
  });
  for (const overlay of retestLineOverlays) byId(overlay.toggle).addEventListener('change', event => {
    overlay.layer?.setVisible(event.target.checked);
    overlay.lossLayer?.setVisible(event.target.checked);
    overlay.pendingLayer?.setVisible(event.target.checked);
    syncRetestTimeLabels();
    const status = byId(overlay.status);
    status.hidden = !event.target.checked;
    if (event.target.checked) {
      if (!status.textContent) status.textContent = `${overlay.label}: laden\u2026`;
      void refreshRetestMarkers(overlay);
      if (overlay === purpleRetestLines) updatePurpleAnnotations();
    } else {
      overlay.controller?.abort();
      if (overlay === purpleRetestLines) { deltaController?.abort(); pocController?.abort(); }
    }
  });
  for (const state of breakoutStates) {
    byId(`spotChartGap${state.name}Breaks`).addEventListener('change', (event) => state.layer?.setVisible(event.target.checked));
  }
  byId('spotChartManual').addEventListener('change', (event) => {
    manualLayer?.setVisible(event.target.checked);
    ensureProjectionRoom();
    if (fitFractals) candlesSeries?.applyOptions({ autoscaleInfoProvider: fractalAutoscale });
  });
  byId('spotChartGap').addEventListener('change', (event) => {
    gapLayer?.setOptions({ visible: event.target.checked });
    if (fitFractals) candlesSeries?.applyOptions({ autoscaleInfoProvider: fractalAutoscale });
  });
  byId('spotChartGapLead').addEventListener('change', (event) => {
    const value = Number(event.target.value);
    if (!Number.isInteger(value) || value < 1 || value > 72) { event.target.value = String(gapLayer?.lead || 10); return; }
    gapLayer?.setOptions({ lead: value });
    manualLayer?.setLead(value);
    if (chart) {
      const scale = chart.timeScale(), range = scale.getVisibleLogicalRange();
      scale.applyOptions({ rightOffset: projectionLead() + viewport.RIGHT_BUFFER });
      if (range && candles.length) scale.setVisibleLogicalRange(viewport.keepRightSpace(range, candles.length, projectionLead()));
    }
  });
  byId('spotChartZoomIn').addEventListener('click', () => zoom(.8));
  byId('spotChartZoomOut').addEventListener('click', () => zoom(1.25));
  byId('spotChartReset').addEventListener('click', () => selectRange(window.innerWidth < 680 ? '60' : '120'));
  panel.querySelectorAll('[data-spot-range]').forEach((button) => button.addEventListener('click', () => selectRange(button.dataset.spotRange)));
  byId('spotChartTimezone').addEventListener('change', (event) => {
    zone = event.target.value;
    retestTimeLabels?.setTimeZone(zone);
    if (chart) chart.applyOptions({ localization: { locale: 'en-US' } });
    if (!hovering) legend(candles[candles.length - 1]);
    projectLoadedCandles();
    updateGapProjection();
    feedText();
  });
  byId('spotChartFullscreen').hidden = !panel.requestFullscreen;
  byId('spotChartFullscreen').addEventListener('click', async () => {
    try {
      if (document.fullscreenElement === panel) await document.exitFullscreen();
      else await panel.requestFullscreen();
    } catch { setFeed('retry', 'Full screen unavailable'); }
  });
  document.addEventListener('fullscreenchange', () => {
    const label = document.fullscreenElement === panel ? 'Exit full screen' : 'Full screen';
    byId('spotChartFullscreen').title = label;
    byId('spotChartFullscreen').setAttribute('aria-label', label);
  });
  byId('spotChartDownload').addEventListener('click', () => {
    if (!chart || !initialData) return;
    chart.takeScreenshot(true).toBlob((blob) => {
      if (!blob) return;
      const url = URL.createObjectURL(blob);
      const link = document.createElement('a');
      link.href = url; link.download = `${symbol}-Spot-1H-${new Date().toISOString().slice(0, 10)}.png`;
      link.click(); setTimeout(() => URL.revokeObjectURL(url), 1000);
    });
  });
  document.addEventListener('visibilitychange', syncActivity);
  window.addEventListener('online', syncActivity);
  window.addEventListener('offline', syncActivity);
  const observer = new IntersectionObserver((entries) => {
    inView = entries.some((entry) => entry.isIntersecting);
    void syncActivity();
  }, { rootMargin: '250px' });
  observer.observe(panel);
  window.addEventListener('pagehide', () => {
    destroyed = true;
    clearInterval(lightTimer);
    lightController?.abort();
    zoneController?.abort();
    for (const overlay of retestLineOverlays) overlay.controller?.abort();
    deltaController?.abort();
    pocController?.abort();
    desktopOrderBlockLabels.removeEventListener('change', updateOrderBlockFont);
    observer.disconnect(); disconnect(); clearInterval(watchdog); clearTimeout(orderBlockHistoryTimer); gestures?.destroy(); manualLayer?.destroy(); chart?.remove();
  }, { once: true });
})();
