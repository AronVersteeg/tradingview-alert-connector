import { actualResults, executionLink, setupMode, sameSizeBeforeFunding } from './retest-comparison.mjs?v=separate-1';

const root = document.getElementById('btcTradeReplay');
const markets = new Map([['open-v2', 'BTC-USD'], ['open-v2-eth', 'ETH-USD'], ['open-v2-inj', 'INJ-USD'], ['open-v2-sol', 'SOL-USD'], ['open-v2-zec', 'ZEC-USD'], ['open-v2-wld', 'WLD-USD'], ['open-v2-imx', 'IMX-USD'], ['open-v2-crv', 'CRV-USD'], ['open-v2-arb', 'ARB-USD'], ['open-v2-link', 'LINK-USD'], ['open-v2-trx', 'TRX-USD'], ['open-v2-avax', 'AVAX-USD'], ['open-v2-doge', 'DOGE-USD'], ['open-v2-pepe', 'PEPE-USD']]);
const market = markets.get(new URLSearchParams(location.search).get('source'));
if (root && market) init(market);

function init(market) {
  const asset = market.split('-')[0];
  const zoneOnly = ['LINK', 'TRX', 'AVAX'].includes(asset) || asset === 'DOGE' || asset === 'PEPE';
  root.hidden = false;
  const el = id => document.getElementById(`btcReplay${id}`);
  const title = el('Title'), strategySwitch = el('Strategy');
  const combo = el('Combo'), comboControls = el('ComboControls'), comboLabel = el('ComboLabel');
  const load = el('Load'), year = el('Year'), select = el('Trade'), summary = el('Summary'), events = el('Events');
  select.setAttribute('aria-label', `${asset} Retest-trade`);
  const picker = el('TradePicker'), totalPnl = el('TotalPnl');
  const riskControls = el('RiskControls'), baseRisk = el('BaseRisk'), testRisk = el('TestRisk');
  const riskError = el('RiskError');
  const sizing = el('Sizing'), sizingControls = el('SizingControls');
  const sizingInputs = el('SizingInputs'), sizingEquity = el('SizingEquity'), sizingBasis = el('SizingBasis');
  const sizingBasisControls = el('SizingBasisControls'), sizingPct = el('SizingPct'), sizingPctControls = el('SizingPctControls');
  const testRiskControls = el('TestRiskControls');
  sizingControls.hidden = false;
  sizing.value = 'risk-and-collateral';
  const status = el('Status'), host = el('Canvas'), cursor = el('Cursor'), play = el('Play');
  const playback = el('Playback'), time = el('Time'), legend = el('Legend');
  const comparison = el('Comparison'), loadExecution = el('LoadExecution');
  const comparisonStatus = el('ComparisonStatus'), execution = el('Execution');
  const date = new Intl.DateTimeFormat('nl-NL', { timeZone: 'Europe/Amsterdam', dateStyle: 'short', timeStyle: 'short' });
  const exitYear = new Intl.DateTimeFormat('nl-NL', { timeZone: 'Europe/Amsterdam', year: 'numeric' });
  const clock = new Intl.DateTimeFormat('nl-NL', { timeZone: 'Europe/Amsterdam', hour: '2-digit', minute: '2-digit' });
  const day = new Intl.DateTimeFormat('nl-NL', { timeZone: 'Europe/Amsterdam', month: 'short', day: 'numeric' });
  const priceDigits = asset === 'PEPE' ? 10 : asset === 'DOGE' ? 6 : asset === 'BTC' ? 2 : asset === 'TRX' ? 5 : ['LINK', 'AVAX'].includes(asset) ? 3 : 4;
  const price = new Intl.NumberFormat('nl-NL', { maximumFractionDigits: priceDigits });
  const pnlMoney = new Intl.NumberFormat('nl-NL', { style: 'currency', currency: 'USD', currencyDisplay: 'narrowSymbol', signDisplay: 'exceptZero' });
  const feePercent = new Intl.NumberFormat('nl-NL', { style: 'percent', maximumFractionDigits: 3 });
  const quantity = new Intl.NumberFormat('nl-NL', { maximumFractionDigits: 6 });
  const hourMs = 3_600_000;
  let chart, candles, entryPoint, exitPoint, stops, fractalMarkers, annotations, snapshot, timer, nonce = 0;
  let list, riskBudget, riskFactor = 1;
  let liveSignals, executionMessage = '';
  const defaultSizing = () => sizing.value === 'risk-and-collateral' && !percentBudget() &&
    !testRisk.value.trim() && !sizingEquity.value.trim();
  const canCompare = () => list?.standard && list.strategy !== 'purple-flex' && defaultSizing();
  const resultYear = trade => trade.status === 'CLOSED' && Number.isFinite(trade.closedAt) ? exitYear.format(trade.closedAt) : '';
  let strategy = 'green', listRequest = 0;
  const strategies = { green: { name: 'Green', color: '#68e2a6' }, purple: { name: 'Purple', color: '#d5a4fa' },
    'purple-flex': { name: 'Purple Flex', color: '#81a9fa' },
    atr: { name: 'ATR', color: '#238554' }, 'atr-purple': { name: 'ATR Purple', color: '#f18ebc' },
    'atr-purple-plus': { name: 'ATR Purple +', color: '#376cce' }, combo: { name: 'Combi', color: '#f4dca7' }, zone: { name: 'Zone', color: '#81caf0' } };
  const comboPresets = {
    BTC: 'atr-purple-plus,atr-purple,atr', ZEC: 'atr-purple,green,atr-purple-plus',
    TRX: 'green,purple', AVAX: 'atr-purple,atr,atr-purple-plus', LINK: 'atr,purple', DOGE: 'green,purple', PEPE: 'atr-purple-plus,atr-purple', ARB: 'green,purple', CRV: 'atr,purple', SOL: 'atr,purple', WLD: 'atr-purple-plus,green,atr-purple',
    IMX: 'atr,green', ETH: 'atr-purple-plus,atr-purple', INJ: 'atr-purple-plus,atr-purple'
  };
  const zonePresets = { BTC: 'atr', ETH: 'atr', ZEC: 'purple', WLD: 'atr,purple', IMX: 'green,purple',
    CRV: 'purple', TRX: 'green', AVAX: 'atr-purple,atr,atr-purple-plus', LINK: 'atr', DOGE: 'green,purple', PEPE: 'atr-purple-plus,atr-purple', ARB: 'atr-purple,atr', SOL: 'atr-purple-plus,atr-purple,atr', INJ: 'purple' };
  const selections = { combo: comboPresets[asset], zone: zonePresets[asset] };
  const usesModes = value => value === 'combo' || value === 'zone';
  const strategyName = () => strategies[strategy].name;
  const entryStyle = trade => strategies[trade?.entryMode ?? strategy] ?? strategies[strategy];
  const entryLegend = legend.querySelector('.btc-replay-entry');
  function showStrategy() {
    root.dataset.strategy = strategy;
    el('PhasePnl').hidden = true;
    title.textContent = `${asset} ${strategyName()} Retest`;
    comboControls.hidden = !usesModes(strategy);
    if (usesModes(strategy)) {
      combo.value = selections[strategy];
      combo.setAttribute('aria-invalid', 'false');
      comboLabel.textContent = strategy === 'zone' ? (asset === 'LINK' ? 'Impulsvolgorde' : 'Impulsvolgorde (beste achteraf ingevuld)') : 'Strategievolgorde';
    }
    entryLegend.style.removeProperty('color');
    entryLegend.textContent = `${strategyName()}-entry`;
  }
  showStrategy();

  const percentBudget = () => sizing.value === 'risk-and-collateral' && sizingBasis.value === 'percent';

  function decimal(raw) {
    return /^\d+(?:[.,]\d{0,2})?$/.test(raw) ? Number(raw.replace(',', '.')) : NaN;
  }

  function scenarioInputs() {
    const rawBudget = testRisk.value.trim(), rawEquity = sizingEquity.value.trim();
    const usd = rawBudget ? decimal(rawBudget) : 15;
    const equity = rawEquity ? decimal(rawEquity) : Math.round((Number.isFinite(usd) ? usd : 15) * 1000) / 100;
    const pct = decimal(sizingPct.value.trim());
    const budget = percentBudget() ? Math.round(equity * pct) / 100 : usd;
    if (!(equity >= 0.01 && equity <= 100_000 && budget >= 0.01 && budget <= Math.min(10_000, equity)) ||
        (percentBudget() && !(pct > 0 && pct <= 100))) return;
    return { budget, equity, sizingPolicy: sizing.value };
  }

  function updateSizingControls() {
    sizingInputs.hidden = !sizing.value;
    sizingBasisControls.hidden = sizing.value !== 'risk-and-collateral';
    sizingPctControls.hidden = !percentBudget();
    testRiskControls.hidden = percentBudget();
  }
  updateSizingControls();

  function sizingSelectionChanged() {
    updateSizingControls();
    return showList();
  }

  async function read(id) {
    const selectedStrategy = strategy;
    const label = strategyName();
    const query = new URLSearchParams({ market, strategy: selectedStrategy });
    let modes;
    if (usesModes(selectedStrategy)) {
      modes = id && list ? list.modes : combo.value.split(',').map(mode => mode.trim().toLowerCase());
      const valid = modes.length >= (selectedStrategy === 'zone' ? 1 : 2) && new Set(modes).size === modes.length &&
        modes.every(mode => !usesModes(mode) && mode !== 'purple-flex' && Object.hasOwn(strategies, mode)) &&
        (!modes.includes('atr-purple-plus') || modes.includes('atr-purple'));
      if (!id) combo.setAttribute('aria-invalid', String(!valid));
      if (!valid) throw new Error(selectedStrategy === 'zone' ? 'Gebruik één of meer verschillende impulsmodi. ATR Purple+ vereist ook ATR Purple.' : 'Gebruik minimaal twee verschillende modi. ATR Purple+ vereist ook ATR Purple.');
      query.set('modes', modes.join(','));
    }
    if (id) query.set('id', id);
    let inputs;
    if (id ? list?.sizingScenario : sizing.value) {
      inputs = id ? { budget: list.riskBudgetUsd, equity: list.sizingScenario.equity,
        sizingPolicy: list.sizingScenario.sizingPolicy } : scenarioInputs();
      if (!inputs) throw new Error('Ongeldig modelkapitaal of risicobudget.');
      query.set('sizingBudget', String(inputs.budget));
      query.set('sizingEquity', String(inputs.equity));
      query.set('sizingPolicy', inputs.sizingPolicy);
    }
    const endpoint = usesModes(selectedStrategy) ? `${selectedStrategy}-retest` : 'green-retest';
    const response = await fetch(`/open-liquidity/v2/${endpoint}?${query}`, { cache: 'no-store' });
    if (!response.ok) throw new Error(`${asset} ${label}-retest tijdelijk niet beschikbaar.`);
    const data = await response.json();
    if (data.market !== market || data.strategy !== selectedStrategy ||
      Boolean(data.sizingScenario) !== Boolean(inputs) || inputs && (data.riskBudgetUsd !== inputs.budget ||
        data.sizingScenario?.equity !== inputs.equity || data.sizingScenario?.sizingPolicy !== inputs.sizingPolicy) ||
      modes && data.modes?.join(',') !== modes.join(',')) throw new Error(`Onverwachte markt of strategie in de ${asset} ${label}-retest.`);
    if (id && inputs && ['sizingMode', 'stepSize', 'initialMarginFraction'].some(key =>
      data.sizingScenario[key] !== list.sizingScenario[key])) {
      throw new Error('dYdX-marktspecificaties zijn gewijzigd. Laad de trades opnieuw.');
    }
    return data;
  }

  async function makeChart() {
    if (chart) return;
    const lib = await import('./vendor/lightweight-charts-5.2.1.mjs');
    if (chart) return;
    chart = lib.createChart(host, {
      autoSize: true,
      layout: { background: { color: '#141a23' }, textColor: '#a9b6c8' },
      grid: { vertLines: { visible: false }, horzLines: { color: '#242e3b' } },
      rightPriceScale: { borderColor: '#35435a' },
      timeScale: { timeVisible: true, secondsVisible: false, borderColor: '#35435a',
        tickMarkFormatter: (stamp, kind) => (kind >= lib.TickMarkType.Time ? clock : day).format(stamp * 1000) },
      localization: { timeFormatter: stamp => date.format(stamp * 1000) }
    });
    const priceFormat = { type: 'price', precision: priceDigits, minMove: 10 ** -priceDigits };
    candles = chart.addSeries(lib.CandlestickSeries, {
      upColor: '#28b9a2', downColor: '#ec6171', wickUpColor: '#28b9a2', wickDownColor: '#ec6171',
      borderVisible: false, lastValueVisible: false, priceLineVisible: false, priceFormat
    });
    const markerOptions = { lineVisible: false, pointMarkersVisible: true, pointMarkersRadius: 5,
      lastValueVisible: false, priceLineVisible: false, crosshairMarkerVisible: false, priceFormat };
    entryPoint = chart.addSeries(lib.LineSeries, { ...markerOptions, color: '#68e2a6' });
    exitPoint = chart.addSeries(lib.LineSeries, { ...markerOptions, color: '#eea9ce' });
    stops = chart.addSeries(lib.LineSeries, { ...markerOptions, color: '#69aaff', lineVisible: true,
      lineWidth: 2, lineType: lib.LineType.WithSteps, pointMarkersRadius: 3 });
    fractalMarkers = lib.createSeriesMarkers(candles, []);
    annotations = {
      labels: [], pivots: [], sizing: null,
      autoscaleInfo() { return this.sizing ? { priceRange: { minValue: this.sizing.price, maxValue: this.sizing.price } } : null; },
      paneViews() { return [{ renderer: () => ({ draw: target => target.useMediaCoordinateSpace(({ context: ctx, mediaSize }) => {
        const x = at => chart.timeScale().timeToCoordinate(Math.floor(at / hourMs) * 3600);
        ctx.save(); ctx.font = '11px sans-serif';
        if (this.sizing) {
          const left = x(this.sizing.from), right = x(this.sizing.to), y = candles.priceToCoordinate(this.sizing.price);
          if (left !== null && right !== null && y !== null && right > left) {
            ctx.strokeStyle = '#a9b6c8'; ctx.setLineDash([3, 4]);
            ctx.beginPath(); ctx.moveTo(left, y); ctx.lineTo(right, y); ctx.stroke();
            ctx.setLineDash([]);
          }
        }
        let previousLabel = -100;
        for (const line of this.labels) {
          const pos = x(line.at);
          if (pos === null || pos < 0 || pos > mediaSize.width) continue;
          ctx.strokeStyle = line.color; ctx.globalAlpha = .6;
          ctx.beginPath(); ctx.moveTo(pos, 20); ctx.lineTo(pos, mediaSize.height); ctx.stroke();
          if (pos - previousLabel >= 24) {
            ctx.globalAlpha = 1; ctx.fillStyle = line.color;
            ctx.fillText(line.label, Math.min(pos + 3, mediaSize.width - 25), 14);
            previousLabel = pos;
          }
        }
        ctx.globalAlpha = 1; ctx.strokeStyle = '#f9a365';
        for (const f of this.pivots) {
          const left = x(f.at), right = x(f.confirmedAt), y = candles.priceToCoordinate(f.price);
          if (left === null || right === null || y === null) continue;
          ctx.setLineDash([3, 3]); ctx.beginPath(); ctx.moveTo(left, y); ctx.lineTo(right, y); ctx.stroke();
          ctx.setLineDash([]); ctx.beginPath(); ctx.arc(right, y, 3.4, 0, Math.PI * 2); ctx.stroke();
        }
        ctx.restore();
      }) }) }]; }
    };
    candles.attachPrimitive(annotations);
  }

  function pause() {
    clearInterval(timer);
    timer = undefined;
    play.textContent = '\u25B6';
    play.title = 'Afspelen';
    play.setAttribute('aria-label', play.title);
  }

  function render(fit) {
    if (!snapshot?.candles.length) return;
    const shown = snapshot.candles.slice(0, Number(cursor.value));
    const through = (shown.at(-1).time + 3600) * 1000;
    const times = new Set(shown.map(row => row.time));
    const candleTime = at => Math.floor(at / hourMs) * 3600;
    const point = (at, value) => Number.isFinite(at) && Number.isFinite(value) && at < through && times.has(candleTime(at))
      ? [{ time: candleTime(at), value }] : [];
    const trade = snapshot.trade;
    const entryMode = trade.entryMode ?? strategy;
    const entryColor = entryStyle(trade).color;
    const color = entryMode === 'green' ? '#58ce92' : entryColor;
    candles.setData([...shown.map(row => row.time === candleTime(snapshot.trade.signalAt)
      ? { ...row, color, wickColor: color } : row), { time: through / 1000 }]);
    entryPoint.applyOptions({ color: entryColor });
    entryPoint.setData(point(snapshot.trade.openedAt, snapshot.trade.entryPrice));
    exitPoint.setData(point(snapshot.trade.closedAt, snapshot.trade.exitPrice));
    const path = new Map();
    for (const stop of trade.stops) {
      for (const row of point(stop.at, stop.price)) path.set(row.time, row);
      if (stop.at === through && stop.at > trade.openedAt) path.set(through / 1000, { time: through / 1000, value: stop.price });
    }
    const endpoint = Math.min(trade.closedAt ?? Infinity, shown.at(-1).time * 1000);
    const lastStop = trade.stops.filter(step => step.at <= endpoint).at(-1);
    if (lastStop && times.has(candleTime(endpoint))) path.set(candleTime(endpoint), { time: candleTime(endpoint), value: lastStop.price });
    stops.setData([...path.values()].sort((left, right) => left.time - right.time));
    const fractals = window.BtcHourlyFractalBoxes?.buildHourlyFractalBoxes(shown, through).fractals || [];
    fractalMarkers.setMarkers(fractals.map(row => ({ time: row.pivotTime,
      position: row.type === 'HIGH' ? 'aboveBar' : 'belowBar', color: '#a9b6c8',
      shape: row.type === 'HIGH' ? 'arrowDown' : 'arrowUp', size: .55 })));
    annotations.labels = [
      { at: trade.openedAt, label: 'E', color: entryColor },
      ...trade.yellows.map((row, index) => ({ at: row.at, label: 'Y' + (index + 1), color: '#f3d25c' })),
      ...(trade.closedAt === undefined ? [] : [{ at: trade.closedAt, label: 'X', color: '#eea9ce' }])
    ].filter(row => row.at < through || row.at === through && row.label.startsWith('Y')).sort((a, b) => a.at - b.at);
    annotations.pivots = [...new Map([trade.sizingFractal, ...trade.yellows
      .filter(row => row.at <= through && row.result === 'TIGHTENED').map(row => row.fractal)]
      .filter(f => f && f.confirmedAt <= through).map(f => [f.at + '|' + f.price, f])).values()];
    annotations.sizing = trade.openedAt < through ? {
      from: Math.max(shown[0].time * 1000, trade.sizingFractal?.at ?? trade.signalAt),
      to: endpoint, price: trade.sizingStop
    } : null;
    for (const row of events.children) {
      const at = Number(row.dataset.at);
      row.hidden = at > through || at === through && !row.classList.contains('btc-replay-yellow-event');
    }
    time.textContent = date.format(through);
    if (fit) chart.timeScale().fitContent();
  }

  function pnl(trade) {
    if (Number.isFinite(trade.costs?.netPnlUsd)) {
      const { costs } = trade;
      const note = costs.exitFeeEstimated ? 'Ongerealiseerd · inclusief geschatte uitstapfee' : 'Gesloten in de retest';
      return { label: costs.missingFundingHours ? 'Retest P&L na fees' : 'Retest netto P&L', value: costs.netPnlUsd * riskFactor,
        note: costs.missingFundingHours ? `${note} · funding onvolledig` : note };
    }
    if (trade.status === 'CLOSED' && Number.isFinite(trade.grossPnl)) {
      return { label: 'Geschatte bruto P&L', value: trade.grossPnl * riskFactor, note: 'Gesloten in de retest' };
    }
    if (trade.status === 'OPEN' && Number.isFinite(trade.markToMarket?.grossPnl)) {
      return { label: 'Ongerealiseerde bruto P&L', value: trade.markToMarket.grossPnl * riskFactor,
        note: `dYdX-close ${date.format(trade.markToMarket.at)} @ $${price.format(trade.markToMarket.price)}` };
    }
    return { label: list?.costModel ? 'Geschatte netto P&L' : 'Geschatte bruto P&L', note: 'Onbekend' };
  }

  function tradeSummary(trade) {
    const estimate = pnl(trade);
    const gross = trade.grossPnl ?? trade.markToMarket?.grossPnl;
    const costs = trade.costs;
    const formatPnl = value => pnlMoney.format(value * riskFactor);
    const entries = [
      [estimate.label, estimate.value === undefined ? '—' : pnlMoney.format(estimate.value), estimate.note],
      ...(costs ? [
        ['Bruto P&L', formatPnl(gross)],
        [costs.exitFeeEstimated ? 'Takerfees (incl. geschatte exit)' : 'Takerfees', formatPnl(-costs.entryFeeUsd - costs.exitFeeUsd)],
        [costs.missingFundingHours ? 'Funding (onvolledig)' : 'Funding',
          costs.fundingHours > 0 && costs.missingFundingHours === costs.fundingHours ? 'Onbekend'
            : formatPnl(costs.fundingPnlUsd)]
      ] : []),
      ['Begin model', `${trade.direction.toUpperCase()} · ${date.format(trade.openedAt)} · $${price.format(trade.entryPrice)}`],
      ...(trade.entryMode ? [['Entrystrategie', entryStyle(trade).name]] : []),
      ['Gebroken gaprand', '$' + price.format(trade.gapEdge)],
      ...(trade.dailyLevels?.length ? [['Gebroken Daily (Spot)', trade.dailyLevels.map(value => '$' + price.format(value)).join(' / ')]] : []),
      ['Sizing-SL', '$' + price.format(trade.sizingStop)],
      ['Initiële SL', '$' + price.format(trade.initialStop)],
      ['Positiegrootte (model)', `${quantity.format(trade.size * riskFactor)} ${asset}`],
      ...(trade.sizingEvidence ? [['Grootte vóór uitvoeringscheck', `${quantity.format(trade.sizingEvidence.requestedSize)} ${asset}`],
        ['Sizinglimiet', trade.sizingEvidence.limitedBy.map(cap => ({
        riskCappedNotional: 'Fractalrisico', hardCollateralCappedNotional: 'Vrij onderpand', executionRiskHeadroom: 'Risicobuffer bij uitvoering'
      })[cap] || cap).join(' / ')], ['Prijsreferentie sizing', `$${price.format(trade.sizingEvidence.referencePrice)} · ${
        trade.sizingEvidence.referenceSource === 'logged-indexer' ? 'dYdX-indexer uit live log' : 'geschat met uuropening'}`]] : []),
      ['Initieel prijsrisico (model)', '$' + price.format(trade.riskUsd * riskFactor)],
      ['TP', 'Geen'],
      ['Exitcandle model', trade.closedAt === undefined ? (trade.status === 'INCOMPLETE' ? 'Onbekend: dYdX-data ontbreekt' : 'Open in retest')
        : `${date.format(trade.closedAt)} · $${price.format(trade.exitPrice)}`]
    ];
    summary.replaceChildren(...entries.map(([label, value, note], index) => {
      const pair = document.createElement('div'), title = document.createElement('dt'), data = document.createElement('dd');
      title.textContent = label; data.textContent = value; pair.append(title, data);
      if (index === 0) {
        pair.className = 'btc-replay-pnl';
        if (estimate.value > 0) data.className = 'btc-replay-gain';
        else if (estimate.value < 0) data.className = 'btc-replay-loss';
        const caption = document.createElement('small');
        caption.textContent = note;
        data.append(caption);
      }
      return pair;
    }));
  }

  const privateToken = document.getElementById('manualOverrideToken');
  const precise = new Intl.NumberFormat('nl-NL', { maximumFractionDigits: 9, signDisplay: 'exceptZero' });
  const usdc = n => Number.isFinite(n) ? precise.format(n) + ' USDC' : 'onbekend';
  let executionRequest = 0, refreshTimer;

  // Private checks only decorate the picker and its separate execution panel.
  // Never rebuild the simulation, chart or filter selection on a private refresh.
  function showExecutionComparison() {
    comparison.hidden = zoneOnly || !list || list.strategy === 'purple-flex';
    loadExecution.hidden = !canCompare();
    el('Actual').hidden = true;
    el('Actual').textContent = '';
    execution.hidden = true;
    execution.replaceChildren();
    comparisonStatus.textContent = '';
    comparisonStatus.hidden = true;
    if (comparison.hidden) return;
    const modes = list.strategy === 'zone' ? [...list.modes, 'atr-purple', 'purple'] : list.modes ?? [list.strategy];
    const rows = [];
    const selected = list.trades.find(t => t.id === select.value);
    const signals = canCompare() && liveSignals ? liveSignals : [];
    const links = actualResults(list, signals, snapshot?.trade);
    for (const id of list.conflicts) links.delete(id);
    let selectedReason = '';
    const evidenceReasons = {
      'missing-identity': 'Positiebewijs ontbreekt',
      'missing-position': 'Geen bevestigde sluiting bij dYdX',
      ambiguous: 'Geen unieke koppeling',
      unverified: 'Uitvoering niet eenduidig bevestigd'
    };
    const explanations = { 'dydx-hour-missing': 'dYdX-entryuur ontbreekt', 'position-already-open': 'al een positie open',
      'fractal-history-incomplete': 'onvoldoende dYdX-fractalhistorie', 'fractal-stop-invalid': 'geen geldige sizingfractal',
      'below-order-minimum': 'onder de dYdX-minimumgrootte', 'initial-stop-invalid': 'initiële stop niet geldig in de simulatie' };
    for (const signal of signals) {
      if (!modes.includes(setupMode(signal)) || !Number.isFinite(signal.signalAt)) continue;
      const { row, reason } = executionLink(list, signals, signal, snapshot?.trade);
      if (row) continue;
      if (reason === 'lijst en tradedetail verschillen') list.conflicts.add(String(signal.closedAt));
      if (selected && signal.closedAt === selected.openedAt && selected.direction === signal.direction &&
          setupMode(signal) === (selected.entryMode ?? list.strategy)) {
        selectedReason = reason === 'unverified' ? evidenceReasons[signal.verification] ?? evidenceReasons.unverified : reason;
      }
      if (reason === 'unverified') continue;
      const skip = list.skippedSignals?.find(item => item.signalAt === signal.signalAt && item.direction === signal.direction);
      const why = reason === 'missing' ? explanations[skip?.reason] ?? 'geen modelentry in deze modus' : reason;
      rows.push([strategies[setupMode(signal)].name + ' · ' + date.format(signal.signalAt), 'Niet meegeteld: ' + why]);
    }
    let linked = 0;
    list.visible.forEach((trade, i) => {
      const option = select.options[i];
      const verified = links.has(trade.id);
      if (verified) linked++;
      option.label = option.textContent + (verified ? ' | \u2713 dYdX' : '');
      option.title = verified ? 'Modelbedrag · geverifieerde dYdX-uitvoering apart' : 'Simulatie';
    });
    el('Actual').hidden = !linked;
    el('Actual').textContent = linked ? `\u2713 ${linked} dYdX-${linked === 1 ? 'koppeling' : 'koppelingen'} · buiten modeltotaal` : '';
    const live = selected && links.get(selected.id);
    if (live) {
      const result = live.execution;
      const beforeFunding = snapshot?.trade.id === selected.id && sameSizeBeforeFunding(snapshot.trade, live);
      rows.unshift(
        ['Gerealiseerd op dYdX', usdc(result.reportedPnl)],
        ['Funding (apart)', usdc(result.reportedFunding)],
        ['Werkelijke omvang', quantity.format(result.filledSize) + ' ' + asset],
        ['Instap', date.format(live.openedAt) + ' · $' + price.format(live.entryPrice)],
        ['Uitstap', date.format(live.closedAt) + ' · $' + price.format(live.exitPrice)],
        ...(beforeFunding ? [
          ['Model op echt volume, excl. funding', pnlMoney.format(beforeFunding.model)],
          ['Actual minus model, excl. funding', pnlMoney.format(beforeFunding.delta)]
        ] : [])
      );
    }
    const unlinked = selected && !live && liveSignals;
    const message = !canCompare() ? 'Eigen risicoscenario · uitsluitend simulatie.' :
      live ? '\u2713 dYdX-uitvoering bij dit signaal · historische strategieversie niet geverifieerd.' :
      executionMessage || (unlinked ? 'Geen bewezen dYdX-koppeling voor deze trade · ' +
        (list.conflicts.has(selected.id) ? 'Afwijkende modelgegevens' : selectedReason || 'Geen passend instapbewijs') + '.' : '');
    comparisonStatus.textContent = message;
    comparisonStatus.hidden = !message;
    execution.replaceChildren(...rows.map(([label, value]) => {
      const pair = document.createElement('div'), term = document.createElement('dt'), data = document.createElement('dd');
      term.textContent = label;
      data.textContent = value;
      pair.append(term, data);
      return pair;
    }));
    execution.hidden = !rows.length;
  }

  function clearExecutions() {
    ++executionRequest;
    clearTimeout(refreshTimer);
    liveSignals = undefined;
    executionMessage = '';
    loadExecution.disabled = false;
    showExecutionComparison();
  }

  async function loadExecutions() {
    if (zoneOnly || !list || !canCompare()) return;
    const token = privateToken?.value.trim();
    if (!token) {
      clearExecutions();
      executionMessage = 'Alleen model · API-token voor dYdX-controle ontbreekt (Manual entry/TP).';
      return showExecutionComparison();
    }
    const request = ++executionRequest;
    clearTimeout(refreshTimer);
    loadExecution.disabled = true;
    executionMessage = 'dYdX-uitvoering laden...';
    showExecutionComparison();
    let retry = true;
    try {
      const response = await fetch('/open-liquidity/v2/retest-executions?market=' + market, {
        cache: 'no-store', mode: 'same-origin', redirect: 'error', headers: { 'X-Webhook-Token': token }
      });
      if ([401, 403].includes(response.status)) { retry = false; throw new Error('Unauthorized'); }
      if (!response.ok) throw new Error();
      const data = await response.json();
      if (request !== executionRequest || privateToken.value.trim() !== token) return;
      if (data.market !== market || !Array.isArray(data.signals)) throw new Error();
      liveSignals = data.signals;
      executionMessage = '';
    } catch (error) {
      if (request !== executionRequest) return;
      liveSignals = undefined;
      executionMessage = error.message === 'Unauthorized' ? 'Alleen model · API-token niet geaccepteerd.' : 'dYdX tijdelijk niet beschikbaar · uitsluitend simulatie.';
    } finally {
      if (request === executionRequest) {
        loadExecution.disabled = false;
        if (privateToken.value.trim() !== token) clearExecutions();
        else {
          showExecutionComparison();
          if (retry && window.setTimeout && canCompare()) refreshTimer = window.setTimeout(() => {
            if (!document.hidden) void loadExecutions();
          }, 60_000);
        }
      }
    }
  }

  loadExecution.addEventListener('click', loadExecutions);
  privateToken?.addEventListener('input', clearExecutions);
  privateToken?.addEventListener('change', loadExecutions);
  window.addEventListener('pagehide', clearExecutions);
  document.addEventListener?.('visibilitychange', () => {
    if (!document.hidden && privateToken?.value.trim() && !loadExecution.disabled) void loadExecutions();
  });

  function details(trade) {
    tradeSummary(trade);
    const steps = [
      [trade.openedAt, 'E', `${entryStyle(trade).name}-entry · initiële SL op de dYdX-open van ${date.format(trade.signalAt)}`],
      ...trade.yellows.map((row, index) => [row.at, 'Y' + (index + 1),
        (row.result === 'TIGHTENED' ? `SL naar $${price.format(row.stop)}` : `SL blijft $${price.format(row.stop)}`) +
        (row.fractal ? ` · pivot ${date.format(row.fractal.at)}, bevestigd ${date.format(row.fractal.confirmedAt)}` : '')]),
      ...(trade.closedAt === undefined ? [] : [[trade.closedAt, 'X', trade.exitReason === 'GAP_STOP'
        ? 'Uuropen voorbij de stop' : 'Stop geraakt binnen deze candle']])
    ];
    events.replaceChildren(...steps.map(([at, label, description]) => {
      const row = document.createElement('li'), badge = document.createElement('b'), text = document.createElement('span');
      row.dataset.at = String(at); badge.textContent = `${label} · ${date.format(at)}`; text.textContent = description;
      if (label.startsWith('Y')) row.className = 'btc-replay-yellow-event';
      row.append(badge, text);
      return row;
    }));
  }

  async function showTrade() {
    const request = ++nonce;
    pause();
    snapshot = undefined;
    summary.replaceChildren();
    showExecutionComparison();
    host.hidden = playback.hidden = legend.hidden = summary.hidden = events.hidden = true;
    status.textContent = 'dYdX-candles laden...';
    try {
      const data = await read(select.value);
      if (request !== nonce) return;
      snapshot = data;
      const { trade } = data;
      if (trade.entryMode) {
        entryLegend.textContent = `Entry: ${entryStyle(trade).name}`;
        entryLegend.style.color = trade.entryMode === 'atr-purple-plus' ? '#81a9fa' : entryStyle(trade).color;
      }
      tradeStatus(data);
      details(trade);
      showExecutionComparison();
      summary.hidden = events.hidden = false;
      if (!data.candles.length) return;
      host.hidden = false;
      await makeChart();
      if (request !== nonce) return;
      playback.hidden = legend.hidden = false;
      cursor.max = String(data.candles.length);
      cursor.value = cursor.max;
      play.disabled = data.candles.length < 2;
      render(true);
    } catch (error) { if (request === nonce) status.textContent = error.message; }
  }

  function tradeStatus(data) {
    const filtered = Boolean(year.value);
    const partialFunding = list.visible.filter(trade => trade.costs?.missingFundingHours > 0).length;
    const coverage = coverageText(data);
    const scenario = data.sizingScenario;
    status.textContent = [
      data.strategy === 'combo' ? `Combi: ${data.modes.join(',')}` : '',
      data.strategy === 'zone' ? `Correctiestart: ATR Purple, anders Purple | Impuls/retry: ${data.modes.join(',')} | Zone-archief ${Number.isFinite(data.zone?.verifiedThrough) ? `tot ${date.format(data.zone.verifiedThrough)}` : 'zonder bevestigde eindtijd'}; nieuwere trades kunnen ontbreken.` : '',
      `Binance Spot-signaal · dYdX-uurdata · $${price.format(riskBudget)} modelbudget`,
      scenario ? `Risico + onderpand (scenario): $${price.format(scenario.equity)} constant modelkapitaal, volledig vrij; ${feePercent.format(scenario.riskPct)} budget. Huidige dYdX-marktspecificaties; geen historisch onderpand of orderboek` : 'Budgetmodel zonder live-sizinglimieten',
      scenario && data.skippedMinimumSize > 0 ? `${data.skippedMinimumSize} onder minimumgrootte` : '',
      data.costModel ? `Model: ${feePercent.format(data.costModel.takerFeeRate)} taker per fill · historische funding · zonder slippage` : 'Model vóór kosten',
      filtered ? `${year.value}: ${list.visible.length} gesloten ${list.visible.length === 1 ? 'trade' : 'trades'} · op modeluitstap (Amsterdam)` : '',
      filtered && coverage ? `Volledig retestvenster: ${coverage}` : coverage,
      !filtered && Number.isInteger(data.tradeCount) ? data.tradeCount ? `${data.tradeCount} gesimuleerde trades`
        : `Geen gesimuleerde entries · ${data.candidateCount} ${strategyName()}-signalen` : '',
      data.missingDydxHours > 0 ? `${filtered ? 'Volledig retestvenster: ' : ''}${data.missingDydxHours} dYdX-uren ontbreken` : '',
      data.tradeInterruptions?.length > 0
        ? `${filtered ? 'Volledig retestvenster: ' : ''}${data.tradeInterruptions.length} onderbroken door datagaten · zonder P&L` : '',
      partialFunding > 0 ? `Funding onvolledig bij ${partialFunding} ${partialFunding === 1 ? 'modeltrade' : 'modeltrades'}` : '',
      data.strategy !== 'combo' && !filtered && Number.isFinite(data.skippedWhileOpen) && data.skippedWhileOpen > 0
        ? `${data.skippedWhileOpen} signalen overgeslagen tijdens open trades` : '',
      ...(data.pendingSignals ?? []).map(row => `Signaal ${date.format(row.time * 1000)}: wacht op dYdX-entryuur`)
    ].filter(Boolean).join(' | ');
  }

  function coverageText(data) {
    if (!Number.isFinite(data.from) || !Number.isFinite(data.through)) return '';
    const through = data.incompleteAt ?? data.through;
    const range = `${date.format(data.from)} – ${date.format(through)}`;
    if (data.incompleteAt !== undefined) return `${range} (gestopt bij ontbrekende dYdX-candle)`;
    if (data.tracking?.issue === 'overlap-unverified') return `${range} (onvolledig: aansluiting niet geverifieerd)`;
    if (data.tracking?.issue === 'dydx-incomplete') return `${range} (onvolledig: dYdX-uren ontbreken)`;
    if (data.tracking?.issue === 'spot-unavailable') return `${range} (onvolledig: recente Spot niet beschikbaar)`;
    if (data.historyCoverage === 'archive-only') return `${range} (archief, geen recente aanvulling)`;
    if (data.historyCoverage === 'archive-plus-recent') return `${range} (archief + recent)`;
    return range;
  }

  function applyRiskScenario() {
    if (!list) return;
    const raw = testRisk.value.trim();
    const custom = Number(raw.replace(',', '.'));
    const valid = /^(?:\d+(?:[.,]\d{0,2})?|[.,]\d{1,2})$/.test(raw) && custom >= 0.01 && custom <= 1_000_000;
    const invalid = !list.sizingScenario && Boolean(raw) && !valid;
    testRisk.setAttribute('aria-invalid', String(invalid));
    if (invalid) testRisk.setAttribute('aria-describedby', riskError.id);
    else testRisk.removeAttribute('aria-describedby');
    riskError.hidden = !invalid;
    riskBudget = valid && !list.sizingScenario ? custom : list.riskBudgetUsd;
    // Notional-based fees and funding scale with the simulated position size.
    riskFactor = riskBudget / list.riskBudgetUsd;

    let total = 0, known = 0;
    const phaseTotals = { correction: 0, impulse: 0 };
    let included = 0;
    list.visible.forEach((trade, index) => {
      const state = trade.status === 'OPEN' ? 'open' : trade.status === 'INCOMPLETE' ? 'onvolledig' : 'gesloten';
      const { value } = pnl(trade);
      if (trade.status === 'CLOSED') {
        included++;
        if (value !== undefined) {
          total += value; known++;
          if (Object.hasOwn(phaseTotals, trade.entryPhase)) phaseTotals[trade.entryPhase] += value;
        }
      }
      const displayedAt = year.value ? trade.closedAt : trade.openedAt;
      const mode = trade.entryMode ? ` | ${entryStyle(trade).name}` : '';
      const phase = trade.entryPhase === 'correction' ? ' | Correctiestart' : trade.entryPhase === 'impulse' ? ' | Impuls' : '';
      const option = select.options[index];
      const amountLabel = trade.status === 'OPEN' ? 'Geen gerealiseerde P&L' : value === undefined ? 'P&L —' : pnlMoney.format(value);
      option.textContent = `${amountLabel} | Model · ${state} | ${trade.direction.toUpperCase()}${mode}${phase} | ${date.format(displayedAt)}`;
      option.label = option.textContent;
      option.title = 'Simulatie';
    });
    const showTotal = known > 0 || included === 0;
    const amount = showTotal ? pnlMoney.format(total) : '\u2014';
    const basis = list.costModel ? 'na takerfees en beschikbare funding' : 'vóór kosten';
    const partialFunding = list.visible.filter(trade => trade.costs?.missingFundingHours > 0).length;
    const description = `Model-P&L${year.value ? ' in ' + year.value : ''}: ${included} gesloten modeltrades, ${basis}.` +
      (partialFunding ? ` Funding onvolledig bij ${partialFunding} trades.` : '') +
      (known < included ? ` ${included - known} zonder P&L niet meegeteld.` : '');
    if (list.strategy === 'zone') {
      el('PhasePnl').textContent = `Correctiestart ${pnlMoney.format(phaseTotals.correction)} · Impuls ${pnlMoney.format(phaseTotals.impulse)}`;
      el('PhasePnl').hidden = false;
    } else el('PhasePnl').hidden = true;
    totalPnl.value = amount;
    totalPnl.dataset.result = !known || amount === pnlMoney.format(0) ? 'flat' : total > 0 ? 'gain' : 'loss';
    totalPnl.title = description;
    totalPnl.setAttribute('aria-label', `${description} ${amount}`);
    if (snapshot) {
      tradeSummary(snapshot.trade);
      tradeStatus(snapshot);
    } else if (!list.visible.length) tradeStatus(list);
  }

  function populateYears() {
    const previous = year.value;
    const available = new Set(list.trades.map(resultYear).filter(Boolean));
    const through = list.incompleteAt ?? list.through;
    if (Number.isFinite(list.from) && Number.isFinite(through) && through > list.from) {
      for (let y = Number(exitYear.format(list.from)); y <= Number(exitYear.format(through - 1)); y++) available.add(String(y));
    }
    year.replaceChildren(new Option('Alle jaren', ''),
      ...[...available].sort((a, b) => Number(b) - Number(a)).map(y => new Option(y, y)));
    if (available.has(previous)) year.value = previous;
    year.hidden = !available.size;
  }

  async function applyYearFilter() {
    if (!list) return;
    const previous = select.value;
    list.visible = year.value ? list.trades.filter(trade => resultYear(trade) === year.value) : list.trades;
    select.replaceChildren(...list.visible.map(trade => new Option('', trade.id)));
    if (list.visible.some(trade => trade.id === previous)) select.value = previous;
    select.hidden = !list.visible.length;
    picker.hidden = !usesModes(list.strategy) && !year.value && !list.visible.length;
    if (!list.visible.length) {
      ++nonce;
      pause();
      snapshot = undefined;
      summary.replaceChildren();
      showExecutionComparison();
      host.hidden = playback.hidden = legend.hidden = summary.hidden = events.hidden = true;
      applyRiskScenario();
      return;
    }
    applyRiskScenario();
    if (snapshot?.trade.id !== select.value) await showTrade();
    else showExecutionComparison();
  }

  async function showList() {
    if (sizing.value && !scenarioInputs()) {
      riskControls.hidden = false;
      status.textContent = 'Ongeldig modelkapitaal of risicobudget. Budget: $0,01 tot $10.000 en niet hoger dan het modelkapitaal.';
      return;
    }
    testRisk.removeAttribute('aria-invalid');
    const inputs = sizing.value ? scenarioInputs() : undefined;
    const standard = defaultSizing();
    window.dispatchEvent?.(new CustomEvent('spot-retest:sizing', { detail: { market, inputs: inputs && {
      sizingBudget: String(inputs.budget), sizingEquity: String(inputs.equity), sizingPolicy: inputs.sizingPolicy } } }));
    const request = ++nonce;
    const listId = ++listRequest;
    pause();
    snapshot = list = undefined;
    clearExecutions();
    el('Actual').hidden = el('PhasePnl').hidden = true;
    el('Actual').textContent = el('PhasePnl').textContent = '';
    select.replaceChildren();
    summary.replaceChildren();
    totalPnl.value = totalPnl.title = '';
    totalPnl.removeAttribute('aria-label');
    host.hidden = playback.hidden = legend.hidden = summary.hidden = events.hidden = picker.hidden = riskControls.hidden = year.hidden = true;
    status.textContent = `${strategyName()}-signalen en dYdX-candles laden...`;
    load.disabled = true;
    try {
      const data = await read();
      if (request !== nonce) return;
      if (!Number.isFinite(data.riskBudgetUsd) || data.riskBudgetUsd <= 0) throw new Error('Standaardrisico van de retest ontbreekt.');
      list = { ...data, trades: data.trades.slice().reverse(), standard, conflicts: new Set() };
      baseRisk.value = '$' + price.format(list.riskBudgetUsd);
      testRisk.placeholder = price.format(list.riskBudgetUsd);
      if (list.sizingScenario) sizingEquity.placeholder = price.format(list.sizingScenario.equity);
      riskControls.hidden = false;
      populateYears();
      const detailsReady = applyYearFilter();
      if (canCompare()) void loadExecutions();
      else showExecutionComparison();
      await detailsReady;
    } catch (error) { if (request === nonce) status.textContent = error.message; }
    finally { if (listId === listRequest) load.disabled = false; }
  }

  load.addEventListener('click', showList);
  combo.addEventListener('keydown', event => {
    if (event.key === 'Enter' && usesModes(strategy)) {
      event.preventDefault();
      showList();
    }
  });
  strategySwitch.addEventListener('change', event => {
    if (!Object.hasOwn(strategies, event.target.value) || strategy === event.target.value) return;
    if (usesModes(strategy)) selections[strategy] = combo.value;
    strategy = event.target.value;
    showStrategy();
    showList();
  });
  year.addEventListener('change', applyYearFilter);
  select.addEventListener('change', showTrade);
  sizing.addEventListener('change', sizingSelectionChanged);
  sizingBasis.addEventListener('change', sizingSelectionChanged);
  for (const field of [testRisk, sizingPct, sizingEquity]) {
    field.addEventListener('input', () => {
      if (sizing.value && !defaultSizing() && (liveSignals || loadExecution.disabled)) clearExecutions();
    });
  }
  sizingEquity.addEventListener('change', showList);
  sizingPct.addEventListener('change', showList);
  testRisk.addEventListener('input', () => { if (!sizing.value) applyRiskScenario(); });
  testRisk.addEventListener('change', () => { if (sizing.value) showList(); });
  cursor.addEventListener('input', () => { pause(); render(true); });
  play.addEventListener('click', () => {
    if (timer) return pause();
    if (Number(cursor.value) >= Number(cursor.max)) cursor.value = '1';
    play.textContent = '\u23F8';
    play.title = 'Pauzeren';
    play.setAttribute('aria-label', play.title);
    render(true);
    timer = setInterval(() => {
      cursor.value = String(Number(cursor.value) + 1);
      render(true);
      if (Number(cursor.value) >= Number(cursor.max)) pause();
    }, 420);
  });
  window.addEventListener('pagehide', pause);
}
