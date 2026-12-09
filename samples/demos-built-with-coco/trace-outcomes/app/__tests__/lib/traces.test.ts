import { describe, expect, it } from 'vitest';
import { clampInt, parsePattern, validateReply, renderSql, PATTERN_IDS, MAX_REPLY } from '@/lib/traces';

describe('input guards', () => {
  it('only allow-listed patterns pass', () => {
    expect(parsePattern('REFUND_WITHOUT_LOOKUP')).toBe('REFUND_WITHOUT_LOOKUP');
    expect(parsePattern("x'; DROP TABLE t;--")).toBeNull();
    expect(PATTERN_IDS.length).toBe(5);
  });
  it('clamps integers', () => {
    expect(clampInt('999', 1, 50, 10)).toBe(50);
    expect(clampInt('abc', 1, 50, 10)).toBe(10);
    expect(clampInt(-4, 1, 50, 10)).toBe(1);
  });
  it('caps reply length and rejects empty', () => {
    expect(validateReply('')).toEqual({ ok: false, error: expect.any(String) });
    expect(validateReply('x'.repeat(MAX_REPLY + 1)).ok).toBe(false);
    expect(validateReply(' hi ')).toEqual({ ok: true, value: 'hi' });
  });
  it('renders binds for display', () => {
    expect(renderSql('SELECT ?, ?', ["a'b", 3])).toBe("SELECT 'a''b', 3");
  });
});
