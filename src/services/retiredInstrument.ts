// Match complete dashboard aliases only; never filter by a substring of a ticker.
const retired = new Set([
  'GOLD', 'PAXG', 'XAU', 'PAXG-USD', 'XAU-USD', 'PAXGUSDT', 'XAUUSDT',
  'SILVER', 'XAG', 'XAG-USD', 'XAGUSDT', 'SOL', 'SOL-USD', 'SOLUSDT',
  'IMX', 'IMX-USD', 'IMXUSDT'
]);

export function retiredInstrument(value: unknown): boolean {
  if (typeof value !== 'string') return false;
  const key = value.trim().toUpperCase().replace(/_/g, '-').replace(/^OPEN-V2-/, '');
  return retired.has(key);
}
