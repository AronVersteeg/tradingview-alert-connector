import { ClosedAccountHistory } from '../src/services/dydx_v4/closedAccountHistory';

const market = 'BTC-USD';
const time = (i: number) => new Date(Date.UTC(2024, 0, 1) + i * 3600000).toISOString();
const position = (i: number) => ({
  market, status: 'CLOSED', subaccountNumber: 0, side: 'SHORT', createdAt: time(i), createdAtHeight: String(i),
  closedAt: time(i + 1), size: '0', sumOpen: '0.007', entryPrice: '45170', exitPrice: '44581',
  realizedPnl: '3.80887100000000000002', netFunding: '0.09709', clientId: 'private'
});

test('exhausts overlapping pages, isolates markets and merges late closures by stable position', async () => {
  let now = 0;
  let rows = Array.from({ length: 510 }, (_, i) => position(510 - i));
  rows[200].market = 'ETH-USD';
  const fetchPage = jest.fn(async (n: number, before?: string) =>
    rows.filter(x => !before || x.createdAt <= before).slice(0, n));
  const history = new ClosedAccountHistory(fetchPage, () => now);
  const a = history.forMarket(market);
  const b = history.forMarket('ETH-USD');
  const first = await a;
  expect(first.positions).toHaveLength(509);
  expect((await b).positions).toHaveLength(1);
  expect(fetchPage).toHaveBeenCalledTimes(4);
  expect(first.positions[0].realizedPnl).toBe('3.80887100000000000002');
  expect(JSON.stringify(first)).not.toContain('private');
  expect((await history.forMarket(market, first.revision)).positions).toHaveLength(0);
  now += 60_000;
  rows.push({ ...position(0), closedAt: time(700), realizedPnl: '0' });
  rows.unshift({ ...position(510), market: 'ZEC-USD' });
  const next = await history.forMarket(market, first.revision);
  expect(next.upsert).toBe(true);
  expect(next.positions.map(p => p.realizedPnl)).toEqual(['0']);
  expect((await history.forMarket(market, next.revision)).positions).toHaveLength(0);
  now += 60_000;
  rows[1] = { ...rows[1], realizedPnl: '-0.001' };
  const change = await history.forMarket(market, next.revision);
  expect(change.positions).toHaveLength(1);
  expect(change.positions[0].id).toBe(first.positions[0].id);
  expect((await history.forMarket(market, first.revision)).upsert).toBe(false);
  expect((await history.forMarket(market)).positions).toHaveLength(510);
});

test('rejects disappearing history and mid-page outages without partial publication; retry recovers', async () => {
  let now = 0;
  let phase = 'ok';
  const h = new ClosedAccountHistory(async (_, cursor) => {
    if (phase === 'truncated') return [];
    if (phase === 'failed' && cursor) throw Error('unavailable');
    const rows = phase === 'ok' ? [position(1)] : [position(2), position(1)];
    return rows.filter(x => !cursor || x.createdAt <= cursor);
  }, () => now);
  const old = await h.forMarket(market);
  now += 60_000;
  phase = 'failed';
  await expect(h.forMarket(market)).rejects.toThrow('unavailable');
  phase = 'truncated';
  now += 16_000;
  await expect(h.forMarket(market)).rejects.toThrow('disappeared');
  phase = 'updated';
  now += 16_000;
  const recovered = await h.forMarket(market, old.revision);
  expect(recovered.positions.map(p => p.openedAt)).toEqual([Date.parse(time(2))]);
});

test.each([{ status: 'OPEN' }, { size: '0.01' }, { subaccountNumber: 1 }, { realizedPnl: 'NaN' },
  { createdAtHeight: null }, { closedAt: null }])('rejects malformed or out-of-scope rows %j', async patch => {
  const h = new ClosedAccountHistory(async () => [{ ...position(1), ...patch }]);
  await expect(h.forMarket(market)).rejects.toThrow();
});

test('does not silently fill in missing P&L, and keeps zero distinct', async () => {
  const h = new ClosedAccountHistory(async (_, cursor) => {
    return [{ ...position(2), realizedPnl: null }, { ...position(1), realizedPnl: '0' }].filter(x => !cursor || x.createdAt <= cursor);
  });
  expect((await h.forMarket(market)).positions.map(p => p.realizedPnl)).toEqual([null, '0']);
  expect((await h.forMarket('ZEC-USD')).positions).toEqual([]);
});

test('deduplicates identical records but rejects conflicting duplicates or a full tied page', async () => {
  const row = position(1);
  const h = new ClosedAccountHistory(async (_, cursor) => cursor && cursor < row.createdAt ? [] : [row, row]);
  expect((await h.forMarket(market)).positions).toHaveLength(1);
  await expect(new ClosedAccountHistory(async () => [row, { ...row, realizedPnl: '0' }]).forMarket(market))
    .rejects.toThrow('Conflicting');
  await expect(new ClosedAccountHistory(async n => Array(n).fill(row)).forMarket(market)).rejects.toThrow('Saturated');
});
