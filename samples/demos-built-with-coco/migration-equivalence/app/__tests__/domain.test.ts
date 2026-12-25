import { describe, expect, it } from 'vitest';
import { aimMisses, doneCount, fillSql, parseConvert, parseVerdict, toRoutine, verdictLabel, view, type Score } from '@/lib/domain';
describe('domain helpers', () => {
  it('parseConvert accepts only allow-listed routines and strategies', () => {
    expect(parseConvert({ routine: 'R09', strategy: 'LITERAL' })).toEqual({ ok: true, routine: 'R09', strategy: 'LITERAL' });
    expect(parseConvert({ routine: "R09'; DROP TABLE ORDERS --", strategy: 'LITERAL' }).ok).toBe(false);
    expect(parseConvert({ routine: 'R13', strategy: 'LITERAL' }).ok).toBe(false);
    expect(parseConvert({ routine: 'R01', strategy: 'anything' }).ok).toBe(false);
    expect(parseConvert(null).ok).toBe(false);
    // AIM is a CLI that ran before load; the live step only calls AI_COMPLETE prompts
    expect(parseConvert({ routine: 'R01', strategy: 'AIM' }).ok).toBe(false);
  });
  it('parseVerdict reads a JSON string or object', () => {
    const v = parseVerdict({ CONVERT_AND_CHECK: '{"sql":"SELECT 1","compiles":true,"equivalent":false,"ref_rows":1,"conv_rows":1,"diff_rows":2,"ai_ms":3000,"total_ms":3500}' });
    expect(v).toMatchObject({ sql: 'SELECT 1', compiles: true, equivalent: false, diffRows: 2, aiMs: 3000, totalMs: 3500 });
    expect(parseVerdict({ X: { compiles: false, error: 'blocked by IS_SAFE_SELECT' } }).error).toBe('blocked by IS_SAFE_SELECT');
  });
  it('doneCount changes with the metric', () => {
    const s = { CONVERTED: 12, COMPILES: 11, EQUIVALENT: 7 } as Score;
    expect([doneCount(s, 'converted'), doneCount(s, 'compiles'), doneCount(s, 'equivalent')]).toEqual([12, 11, 7]);
  });
  it('verdict labels are plain', () => { expect(verdictLabel(true, true)).toBe('same answer'); expect(verdictLabel(true, false)).toBe('runs, wrong answer'); expect(verdictLabel(false, false)).toBe('does not run'); });
  it('toRoutine parses booleans and nulls', () => { const r = toRoutine({ ROUTINE_ID: 'R02', LITERAL_COMPILES: true, LITERAL_EQUIVALENT: false, LITERAL_DIFF_ROWS: '2', SEMANTICS_DIFF_ROWS: null }); expect(r.LITERAL_DIFF_ROWS).toBe(2); expect(r.SEMANTICS_DIFF_ROWS).toBeNull(); expect(r.LITERAL_EQUIVALENT).toBe(false); });
  it('toRoutine reads AIM columns and splits EWI codes', () => {
    const r = toRoutine({ ROUTINE_ID: 'R02', AIM_SQL: 'SELECT 1', AIM_COMPILES: true, AIM_EQUIVALENT: false, AIM_DIFF_ROWS: '2', AIM_EWIS: 'SSC-FDM-TS0191, SSC-FDM-0007' });
    expect(r.AIM_EWIS).toEqual(['SSC-FDM-TS0191', 'SSC-FDM-0007']); expect(r.AIM_DIFF_ROWS).toBe(2);
    expect(toRoutine({ ROUTINE_ID: 'R03', AIM_EWIS: null }).AIM_EWIS).toEqual([]);
  });
  it('view picks one strategy and aimMisses splits flagged from silent', () => {
    const rows = [
      toRoutine({ ROUTINE_ID: 'R02', AIM_COMPILES: true, AIM_EQUIVALENT: false, AIM_EWIS: 'SSC-FDM-TS0191', LITERAL_SQL: 'L', LITERAL_EQUIVALENT: true }),
      toRoutine({ ROUTINE_ID: 'R03', AIM_COMPILES: true, AIM_EQUIVALENT: false, AIM_EWIS: null }),
      toRoutine({ ROUTINE_ID: 'R04', AIM_COMPILES: true, AIM_EQUIVALENT: true, AIM_EWIS: null }),
    ];
    expect(view(rows[0], 'LITERAL')).toMatchObject({ sql: 'L', equivalent: true });
    expect(view(rows[0], 'AIM')).toMatchObject({ compiles: true, equivalent: false, ewis: ['SSC-FDM-TS0191'] });
    expect(view(rows[0], 'LITERAL').ewis).toEqual([]);
    const m = aimMisses(rows);
    expect(m.flagged.map((r) => r.ROUTINE_ID)).toEqual(['R02']); expect(m.silent.map((r) => r.ROUTINE_ID)).toEqual(['R03']);
  });
  it('fillSql escapes quotes', () => { expect(fillSql('CALL X(?, ?)', ['A', "it's"])).toBe("CALL X('A', 'it''s')"); });
});
