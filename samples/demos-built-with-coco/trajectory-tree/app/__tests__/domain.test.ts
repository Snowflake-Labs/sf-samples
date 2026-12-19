import { describe, expect, it } from 'vitest';
import { fillSql, NO_CAP, parseClassify, parsePolicy, parseRunId, pct } from '@/lib/domain';
describe('domain', () => {
  it('run ids are allow-listed', () => {
    expect(parseRunId('R07')).toEqual({ ok: true, value: 'R07' });
    expect(parseRunId("R07' OR 1=1").ok).toBe(false); expect(parseRunId(null).ok).toBe(false);
  });
  it('policy clamps retries to 0..5, above means no cap', () => {
    expect(parsePolicy({ maxRetries: -3, skipNonRetryable: true })).toEqual({ ok: true, value: { maxRetries: 0, skipNonRetryable: true } });
    expect(parsePolicy({ maxRetries: 6 })).toEqual({ ok: true, value: { maxRetries: NO_CAP, skipNonRetryable: false } });
    expect(parsePolicy({ maxRetries: 2.7, skipNonRetryable: 'yes' })).toEqual({ ok: true, value: { maxRetries: 2, skipNonRetryable: false } });
    expect(parsePolicy(null).ok).toBe(false);
  });
  it('classify input is length-capped', () => {
    expect(parseClassify({ text: 'hi' }).ok).toBe(false);
    expect(parseClassify({ text: 'x'.repeat(4001) }).ok).toBe(false);
    expect(parseClassify({ text: '  429 Too Many Requests ' })).toEqual({ ok: true, value: { text: '429 Too Many Requests' } });
  });
  it('fillSql quotes strings for display', () => { expect(fillSql('f(?, ?)', ["it's", 3])).toBe("f('it''s', 3)"); });
  it('pct rounds to one decimal and handles zero', () => { expect(pct(494704, 1851641)).toBe(26.7); expect(pct(1, 0)).toBe(0); });
});
