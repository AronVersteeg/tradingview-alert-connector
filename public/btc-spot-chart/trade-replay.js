const root = document.getElementById('btcTradeReplay');
const source = new URLSearchParams(location.search).get('source');
const assets = ['ETH', 'SOL', 'ZEC', 'INJ', 'WLD', 'IMX', 'CRV', 'ARB', 'DOGE', 'PEPE'];
const asset = source === 'open-v2' ? 'BTC' : assets.find(a => source === 'open-v2-' + a.toLowerCase());
if (root && asset) init(asset + '-USD');

function init(market) {
  const el = key => document.getElementById('btcReplay' + key);
  const status = el('Status'), load = el('Load'), year = el('Year'), trade = el('Trade');
  const input = el('Token'), manual = document.getElementById('manualOverrideToken');
  const picker = el('TradePicker'), summary = el('Summary'), history = el('History');
  const total = el('TotalPnl'), prev = el('Prev'), next = el('Next');
  const zone = 'Europe/Amsterdam';
  const date = new Intl.DateTimeFormat('nl-NL', { timeZone: zone, dateStyle: 'short', timeStyle: 'medium' });
  const calendar = new Intl.DateTimeFormat('nl-NL', { timeZone: zone, year: 'numeric' });
  const amount = new Intl.NumberFormat('nl-NL', { minimumFractionDigits: 2, maximumFractionDigits: 6, signDisplay: 'exceptZero' });
  const raw = value => value == null ? 'Onbekend' : value.replace('.', ',');
  const pnl = value => value == null ? 'Onbekend' : amount.format(value);
  const pageSize = 8;
  let rows = [], visible = [], revision, checkedAt, request, interval;
  root.hidden = false;
  el('Title').textContent = asset + ' Retest';
  if (['DOGE', 'PEPE'].includes(asset)) {
    el('Controls').hidden = true;
    status.textContent = 'Accounttoegang is uitgeschakeld voor deze markt.';
    return;
  }

  function clear(message) {
    request?.abort();
    request = undefined;
    clearInterval(interval);
    rows = [];
    visible = [];
    revision = checkedAt = undefined;
    picker.hidden = year.hidden = summary.hidden = history.hidden = true;
    [trade, year, total, summary, el('Rows'), el('Page')].forEach(node => node.replaceChildren());
    load.disabled = false;
    load.textContent = 'Posities laden';
    status.textContent = message;
  }

  function selectPosition(index) {
    const row = visible[index];
    if (!row) return;
    trade.selectedIndex = index;
    summary.replaceChildren(...[
      ['Positie', row.direction + ' ' + market],
      ['Geopend (NL)', date.format(row.openedAt)],
      ['Gesloten (NL)', date.format(row.closedAt)],
      ['Volume geopend', raw(row.sumOpen)],
      ['Gemiddelde instap', raw(row.entryPrice)],
      ['Gemiddelde uitstap', raw(row.exitPrice)],
      ['Gerealiseerde P&L (USDC)', raw(row.realizedPnl)],
      ['Funding apart (USDC)', raw(row.netFunding)]
    ].map(([label, value]) => {
      const field = document.createElement('div'), term = document.createElement('dt'), data = document.createElement('dd');
      term.textContent = label;
      data.textContent = value;
      field.append(term, data);
      return field;
    }));
    const first = index - index % pageSize;
    const end = Math.min(first + pageSize, visible.length);
    el('Rows').replaceChildren(...visible.slice(first, end).map((item, i) => {
      const tr = document.createElement('tr');
      const button = document.createElement('button');
      button.type = 'button';
      button.textContent = date.format(item.closedAt);
      button.setAttribute('aria-pressed', String(item === row));
      button.addEventListener('click', () => selectPosition(first + i));
      tr.insertCell().append(button);
      for (const value of [item.direction, raw(item.sumOpen), raw(item.entryPrice), raw(item.exitPrice)]) {
        tr.insertCell().textContent = value;
      }
      const cell = tr.insertCell();
      cell.textContent = pnl(item.realizedPnl);
      cell.title = raw(item.realizedPnl);
      cell.dataset.result = sign(item.realizedPnl);
      return tr;
    }));
    el('Page').textContent = (first + 1) + '–' + end + ' / ' + visible.length;
    prev.disabled = !first;
    next.disabled = end === visible.length;
  }

  function sign(value) {
    return Number(value) < 0 ? 'loss' : Number(value) > 0 ? 'gain' : 'flat';
  }

  function render(selected) {
    const range = rows.length ? date.format(rows.at(-1).closedAt) + ' t/m ' + date.format(rows[0].closedAt) : '';
    visible = rows.filter(r => !year.value || calendar.format(r.closedAt) === year.value);
    const missing = visible.filter(x => x.realizedPnl === null).length;
    status.textContent = [
      rows.length ? 'Sluitingen ' + range + ' (NL)' : 'Geen gesloten posities teruggegeven voor ' + market,
      rows.length ? visible.length + ' posities' + (year.value ? ' in ' + year.value : '') : '',
      missing ? missing + ' zonder gerapporteerde P&L' : '',
      'Geen strategietoewijzing', 'Gecontroleerd ' + date.format(checkedAt) + ' (NL)'
    ].filter(Boolean).join(' · ');
    picker.hidden = summary.hidden = history.hidden = !visible.length;
    if (!visible.length) return;
    // Aggregate the original decimal strings, without rounding each row or adding funding.
    const sum = missing ? null : decimalSum(visible.map(r => r.realizedPnl));
    total.textContent = sum === null ? 'Totaal onvolledig' : 'Som ' + pnl(sum) + ' USDC';
    total.dataset.result = sign(sum);
    total.title = raw(sum);
    trade.replaceChildren(...visible.map(r => new Option(
      pnl(r.realizedPnl) + ' | ' + r.direction + ' | ' + date.format(r.closedAt), r.id)));
    selectPosition(Math.max(0, visible.findIndex(x => x.id === selected)));
  }

  function accept(data) {
    if (data?.source !== 'dydx-indexer-closed' || data.market !== market || data.subaccountNumber !== 0 ||
        !Number.isFinite(data.checkedAt) || !/^[0-9a-f]{64}$/.test(data.revision) ||
        typeof data.upsert !== 'boolean' || (data.upsert && !revision) || !Array.isArray(data.positions)) {
      throw new Error('Invalid snapshot');
    }
    const merged = new Map(data.upsert ? rows.map(x => [x.id, x]) : []);
    for (const row of data.positions) {
      if (row.market !== market || !row.id || !['LONG', 'SHORT'].includes(row.direction) ||
          !Number.isFinite(row.openedAt) || !Number.isFinite(row.closedAt) || row.closedAt < row.openedAt ||
          !['realizedPnl', 'netFunding', 'entryPrice', 'exitPrice', 'sumOpen'].every(k =>
            row[k] === null || (typeof row[k] === 'string' && /^-?\d+(?:\.\d+)?$/.test(row[k])))) {
        throw new Error('Invalid position');
      }
      merged.set(row.id, row);
    }
    const selected = trade.selectedIndex > 0 ? trade.value : undefined;
    const filter = year.value;
    rows = [...merged.values()].sort((a, b) => b.closedAt - a.closedAt || a.id.localeCompare(b.id));
    revision = data.revision;
    checkedAt = data.checkedAt;
    const years = [...new Set(rows.map(r => calendar.format(r.closedAt)))];
    year.replaceChildren(new Option('Alle jaren', ''), ...years.map(y => new Option(y, y)));
    year.hidden = !rows.length;
    year.value = years.includes(filter) ? filter : '';
    render(selected);
  }

  function token() {
    return (input.hidden ? manual?.value : input.value)?.trim();
  }
  async function refresh() {
    if (request || document.hidden) return;
    const key = token();
    if (!key) return clear('API-token vereist voor de privégeschiedenis.');
    const controller = new AbortController();
    request = controller;
    load.disabled = true;
    if (!revision) status.textContent = 'Gesloten dYdX-posities laden…';
    const timeout = setTimeout(() => controller.abort(), 30000);
    try {
      const headers = { 'X-Webhook-Token': key };
      if (revision) headers['X-Retest-Revision'] = revision;
      const response = await fetch('/open-liquidity/v2/retest-executions?market=' + market, {
        headers, cache: 'no-store', mode: 'same-origin', redirect: 'error', signal: controller.signal
      });
      if (request !== controller || key !== token()) return;
      if ([401, 403].includes(response.status)) {
        input.hidden = false;
        input.value = '';
        return clear('Geen toegang tot dYdX-accountgegevens.');
      }
      if (!response.ok) throw new Error('Unavailable');
      const data = await response.json();
      if (request !== controller || key !== token()) return;
      accept(data);
      load.textContent = 'Vernieuwen';
    } catch {
      if (request === controller) clear('dYdX-historie niet beschikbaar of onvolledig. Geen resultaat getoond.');
    } finally {
      clearTimeout(timeout);
      if (request === controller) {
        request = undefined;
        load.disabled = false;
      }
      if (!request && key === token() && !document.hidden) {
        clearInterval(interval);
        interval = setInterval(refresh, 60000);
      }
    }
  }

  function reset() {
    clear('API-token vereist voor de privégeschiedenis.');
    input.hidden = !!manual?.value.trim();
  }
  manual?.addEventListener('input', () => { input.value = ''; reset(); });
  input.addEventListener('input', () => clear('API-token vereist voor de privégeschiedenis.'));
  input.addEventListener('keydown', event => { if (event.key === 'Enter') refresh(); });
  load.addEventListener('click', refresh);
  year.addEventListener('change', () => render());
  trade.addEventListener('change', () => selectPosition(trade.selectedIndex));
  prev.addEventListener('click', () => selectPosition((Math.floor(trade.selectedIndex / pageSize) - 1) * pageSize));
  next.addEventListener('click', () => selectPosition((Math.floor(trade.selectedIndex / pageSize) + 1) * pageSize));
  window.addEventListener('pagehide', () => { input.value = ''; reset(); });
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden && token()) refresh();
  });
  reset();
  if (token()) refresh();
}

function decimalSum(values) {
  const scale = Math.max(...values.map(x => x.split('.')[1]?.length ?? 0));
  const sum = values.reduce((n, value) => {
    const [whole, fraction = ''] = value.split('.');
    return n + BigInt(whole + fraction.padEnd(scale, '0'));
  }, 0n);
  if (!scale) return String(sum);
  const digits = String(sum < 0n ? -sum : sum).padStart(scale + 1, '0');
  return (sum < 0n ? '-' : '') + digits.slice(0, -scale) + '.' + digits.slice(-scale);
}
