/**
 * Numeric normalisation for the mapepire backend.
 *
 * Goal: return numeric columns with the same JS type and string format as the
 * idb backend, whatever the mapepire-js or Node version.
 *
 * idb-connector (with enableNumericTypeConversion) decides by column type only:
 *   - SMALLINT, INTEGER, REAL, FLOAT, DOUBLE      → number
 *   - DECIMAL / NUMERIC with precision <= 15      → number
 *   - DECIMAL / NUMERIC with precision > 15       → string, e.g. "12.00", ".50", "-.50"
 *   - BIGINT, DECFLOAT                            → string, exact
 *
 * mapepire-js >= 1.0 instead decides per value: on Node 22+ it keeps the raw
 * JSON text as a string whenever String(number) differs from it ("489.50",
 * "0.00", values past 2^53), and returns a number otherwise. On older Node it
 * always returns numbers. This module maps either shape onto idb's rule.
 */

const NUMBER_TYPES = new Set(['SMALLINT', 'INTEGER', 'REAL', 'FLOAT', 'DOUBLE']);
const DECIMAL_TYPES = new Set(['DECIMAL', 'NUMERIC']);
const STRING_TYPES = new Set(['BIGINT', 'DECFLOAT']);

/** idb returns DECIMAL/NUMERIC as a number up to this precision. */
export const IDB_MAX_NUMERIC_PRECISION = 15;

type ColumnMeta = { name: string; type: string; precision?: number; scale?: number };

type Target =
  | { kind: 'number' }
  | { kind: 'decimalString'; scale: number }
  | { kind: 'string' };

function targetFor(col: ColumnMeta): Target | undefined {
  const type = (col.type || '').toUpperCase();
  if (NUMBER_TYPES.has(type)) return { kind: 'number' };
  if (STRING_TYPES.has(type)) return { kind: 'string' };
  if (DECIMAL_TYPES.has(type)) {
    if ((col.precision ?? 0) <= IDB_MAX_NUMERIC_PRECISION) return { kind: 'number' };
    return { kind: 'decimalString', scale: col.scale ?? 0 };
  }
  return undefined;
}

/**
 * Format a large DECIMAL/NUMERIC value the way DB2 CLI (idb) does: exactly
 * `scale` fractional digits and no leading zero before the decimal point
 * ("0.50" → ".50", "-0.50" → "-.50", "12" with scale 2 → "12.00").
 */
export function toDb2DecimalString(value: string | number, scale: number): string {
  let s = typeof value === 'number' ? numberToPlainString(value) : value.trim();
  let sign = '';
  if (s.startsWith('-') || s.startsWith('+')) {
    sign = s[0] === '-' ? '-' : '';
    s = s.slice(1);
  }
  let [intPart, fracPart = ''] = s.split('.');
  if (scale > 0) {
    // Pad only; never truncate digits the server sent.
    if (fracPart.length < scale) fracPart = fracPart.padEnd(scale, '0');
  }
  intPart = intPart.replace(/^0+(?=\d)/, '');
  if (intPart === '0' && fracPart.length > 0) intPart = '';
  return sign + intPart + (fracPart.length > 0 ? '.' + fracPart : '');
}

/** String(n) without exponent notation for integers beyond 1e21. */
function numberToPlainString(n: number): string {
  const s = String(n);
  if (!/e/i.test(s)) return s;
  if (Number.isInteger(n)) return BigInt(n).toString();
  return s;
}

/**
 * Normalise numeric columns in place. Rows are mutated; `columns` is the
 * mapepire result metadata (`result.metadata.columns`).
 */
export function normaliseNumericColumns(
  columns: ColumnMeta[] | undefined,
  rows: Record<string, any>[] | undefined,
): void {
  if (!columns || !rows || rows.length === 0) return;

  const targets: [string, Target][] = [];
  for (const col of columns) {
    const t = targetFor(col);
    if (t) targets.push([col.name, t]);
  }
  if (targets.length === 0) return;

  for (const row of rows) {
    for (const [name, t] of targets) {
      const v = row[name];
      if (v == null) continue;
      switch (t.kind) {
        case 'number':
          if (typeof v === 'string') row[name] = Number(v);
          break;
        case 'string':
          if (typeof v === 'number') row[name] = numberToPlainString(v);
          break;
        case 'decimalString':
          if (typeof v === 'number' || typeof v === 'string') row[name] = toDb2DecimalString(v, t.scale);
          break;
      }
    }
  }
}
