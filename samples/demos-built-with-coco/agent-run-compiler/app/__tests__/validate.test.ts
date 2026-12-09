import { describe, expect, it } from 'vitest';
import { parseDecideInput, clampRepeats, MAX_TEXT } from '@/lib/validate';

describe('parseDecideInput', () => {
  it('accepts a valid request', () => {
    expect(parseDecideInput({ amount: 120, days: 12, condition: 'new', tier: 'gold' })).toEqual({ ok: true, value: { amount: 120, days: 12, condition: 'new', tier: 'gold' } });
  });
  it('clamps numbers into range', () => {
    const r = parseDecideInput({ amount: 999999, days: -5, condition: 'opened', tier: 'standard' });
    expect(r.ok && r.value).toEqual({ amount: 5000, days: 0, condition: 'opened', tier: 'standard' });
  });
  it('rejects values outside the allow-list', () => {
    expect(parseDecideInput({ amount: 1, days: 1, condition: "new'; DROP TABLE x", tier: 'gold' }).ok).toBe(false);
    expect(parseDecideInput({ amount: 1, days: 1, condition: 'new', tier: 'platinum' }).ok).toBe(false);
  });
  it('rejects non-numeric and oversize input', () => {
    expect(parseDecideInput({ amount: 'abc', days: 1, condition: 'new', tier: 'gold' }).ok).toBe(false);
    expect(parseDecideInput({ amount: 1, days: 1, condition: 'x'.repeat(MAX_TEXT + 1), tier: 'gold' }).ok).toBe(false);
  });
  it('clamps repeats', () => { expect(clampRepeats(0)).toBe(1); expect(clampRepeats(1e9)).toBe(1000); });
});
