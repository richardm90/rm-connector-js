import { normaliseNumericColumns, toDb2DecimalString } from '../src/backends/numeric';

const col = (name: string, type: string, precision = 0, scale = 0) => ({ name, type, precision, scale });

describe('normaliseNumericColumns (mapepire → idb parity)', () => {
  it('turns mapepire-js 1.x decimal strings back into numbers for precision <= 15', () => {
    const rows = [{ D: '489.50' }, { D: 58.75 }, { D: '0.00' }, { D: '-0.50' }];
    normaliseNumericColumns([col('D', 'DECIMAL', 9, 2)], rows);
    expect(rows.map(r => r.D)).toEqual([489.5, 58.75, 0, -0.5]);
  });

  it('turns strings into numbers for SMALLINT, INTEGER, REAL, FLOAT, DOUBLE', () => {
    const rows = [{ S: '1', I: '700', R: '3.14', F: '2.5', D: '1.0E20' }];
    normaliseNumericColumns(
      [col('S', 'SMALLINT'), col('I', 'INTEGER'), col('R', 'REAL'), col('F', 'FLOAT'), col('D', 'DOUBLE')],
      rows,
    );
    expect(rows[0]).toEqual({ S: 1, I: 700, R: 3.14, F: 2.5, D: 1e20 });
  });

  it('returns BIGINT as an exact string', () => {
    const rows = [{ B: 42 }, { B: -42 }, { B: '9007199254740993' }, { B: 0 }];
    normaliseNumericColumns([col('B', 'BIGINT', 19)], rows);
    expect(rows.map(r => r.B)).toEqual(['42', '-42', '9007199254740993', '0']);
  });

  it('returns DECFLOAT as a string, keeping the server text when given', () => {
    const rows = [{ F: '98765432101234.5678901234567890' }, { F: '1.0' }, { F: '1E+3' }, { F: 1000 }];
    normaliseNumericColumns([col('F', 'DECFLOAT', 34)], rows);
    expect(rows.map(r => r.F)).toEqual(['98765432101234.5678901234567890', '1.0', '1E+3', '1000']);
  });

  it('formats DECIMAL/NUMERIC with precision > 15 the way DB2 CLI does', () => {
    const rows = [
      { D: '0.50' }, { D: '-0.50' }, { D: '0.00' }, { D: '12.00' }, { D: 12 },
      { D: '123456789012345678.12' }, { D: '-123.40' },
    ];
    normaliseNumericColumns([col('D', 'DECIMAL', 31, 2)], rows);
    expect(rows.map(r => r.D)).toEqual(['.50', '-.50', '.00', '12.00', '12.00', '123456789012345678.12', '-123.40']);
  });

  it('handles scale 0 large NUMERIC, including values beyond 2^53', () => {
    const rows = [{ N: 42 }, { N: '123456789012345678901' }];
    normaliseNumericColumns([col('N', 'NUMERIC', 21, 0)], rows);
    expect(rows.map(r => r.N)).toEqual(['42', '123456789012345678901']);
  });

  it('leaves nulls, non-numeric columns and unknown metadata alone', () => {
    const rows = [{ D: null, V: '0.50', B: null }];
    normaliseNumericColumns([col('D', 'DECIMAL', 9, 2), col('V', 'VARCHAR', 10), col('B', 'BIGINT', 19)], rows);
    expect(rows[0]).toEqual({ D: null, V: '0.50', B: null });

    const untouched = [{ D: '1.50' }];
    normaliseNumericColumns(undefined, untouched);
    expect(untouched[0].D).toBe('1.50');
  });
});

describe('toDb2DecimalString', () => {
  it.each([
    ['0.5', 2, '.50'],
    ['-0.5', 2, '-.50'],
    ['0', 2, '.00'],
    ['007.1', 3, '7.100'],
    ['12.345', 2, '12.345'], // never truncates digits the server sent
    ['+5', 0, '5'],
  ])('%s with scale %d → %s', (input, scale, expected) => {
    expect(toDb2DecimalString(input, scale)).toBe(expected);
  });
});
