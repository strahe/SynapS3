export interface ObjectFeeRange {
  min: string
  max: string
}

// One commit pays the base fee once for all its pieces, so an object's share
// ranges from base/commitMaxPieces in a full commit to the whole fee when
// committed alone.
export function objectFeeRange(
  fees: Record<string, string>,
  copies: number,
  commitMaxPieces: number
): ObjectFeeRange | null {
  if (!Number.isInteger(copies) || copies < 1 || !Number.isInteger(commitMaxPieces) || commitMaxPieces < 1) {
    return null
  }
  const perPiece = parseBaseUnits(fees.add_pieces_per_piece)
  const base = parseBaseUnits(fees.add_pieces_base)
  if (perPiece == null || base == null) return null
  const batch = BigInt(commitMaxPieces)
  const sharedBase = (base + batch - 1n) / batch
  const replicas = BigInt(copies)
  return {
    min: (replicas * (perPiece + sharedBase)).toString(),
    max: (replicas * (perPiece + base)).toString(),
  }
}

function parseBaseUnits(raw: string | undefined) {
  return raw != null && /^\d+$/.test(raw) ? BigInt(raw) : null
}
