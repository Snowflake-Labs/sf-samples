import { describe, expect, it } from 'vitest';
import { fillSql, fmt, parseAsk, parseAskRow, scoreOf, type Attempt } from '@/lib/domain';
describe('domain helpers', () => {
  it('parseAsk trims and caps', () => { expect(parseAsk({ question: ' hi ' })).toEqual({ ok: true, question: 'hi' }); expect(parseAsk({}).ok).toBe(false); });
  it('parseAskRow reads a JSON string or object', () => {
    expect(parseAskRow({ ASK: '{"sql":"SELECT 1","result":3,"ms":9}' })).toEqual({ sql: 'SELECT 1', result: 3, error: null, ms: 9 });
    expect(parseAskRow({ ASK: { sql: 'q', result: null, error: 'blocked by guard' } }).error).toBe('blocked by guard');
  });
  it('fmt is honest about missing answers', () => { expect(fmt(null)).toBe('no answer'); expect(fmt(0.097046, 6)).toBe('9.7%'); expect(fmt(18192.38)).toBe('$18,192'); expect(fmt(81)).toBe('81'); expect(fmt(103)).toBe('103'); });
  it('scoreOf counts per arm', () => {
    const rows = [{ ARM: 'RAW_TABLE', VERDICT: 'PASS' }, { ARM: 'RAW_TABLE', VERDICT: 'WRONG' }, { ARM: 'SEMANTIC_VIEW', VERDICT: 'PASS' }] as Attempt[];
    expect(scoreOf(rows, 'RAW_TABLE')).toEqual({ passed: 1, total: 2, wrong: 1 });
  });
  it('fillSql escapes quotes', () => { expect(fillSql('CALL X(?, ?)', ['A', "it's"])).toBe("CALL X('A', 'it''s')"); });
});
