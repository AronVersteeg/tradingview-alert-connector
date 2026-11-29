type EquityTier = { usdTncRequired: Uint8Array; limit: number };

export function estimateEquityTierLimit(equityUsd: unknown, tiers: readonly EquityTier[] | undefined): number | undefined {
  if (!Array.isArray(tiers) || !tiers.length ||
    (typeof equityUsd !== 'number' && (typeof equityUsd !== 'string' || !equityUsd.trim()))) return;

  const equityQuantums = Math.round(Number(equityUsd) * 1_000_000);
  if (!Number.isSafeInteger(equityQuantums)) return;

  let threshold: bigint | undefined;
  let limit = 0;
  for (const tier of tiers) {
    // The chain's SerializableInt uses Go big.Int GobEncode: version/sign byte, then big-endian magnitude.
    const bytes = tier?.usdTncRequired;
    if (!(bytes instanceof Uint8Array) || ![2, 3].includes(bytes[0]) ||
      !Number.isInteger(tier.limit) || tier.limit < 0) return;
    let required = BigInt(0);
    for (const byte of bytes.subarray(1)) required = (required << BigInt(8)) + BigInt(byte);
    if (bytes[0] === 3) required = -required;
    if (required <= BigInt(equityQuantums) && (threshold === undefined || required > threshold)) {
      threshold = required;
      limit = tier.limit;
    }
  }
  return limit;
}
