import { describe, expect, it } from 'vitest';
import { validateQuestion, validateRevokeRequest, AGENTS, MAX_AI_CALLS_PER_CLICK } from '@/lib/validate';

describe('validateQuestion', () => {
  it('accepts and trims normal text', () => {
    expect(validateQuestion('  Do refunds count?  ')).toEqual({ ok: true, value: 'Do refunds count?' });
  });
  it('rejects empty and non-string input', () => {
    expect(validateQuestion('   ').ok).toBe(false);
    expect(validateQuestion(42 as unknown).ok).toBe(false);
  });
  it('caps length at 4000 characters', () => {
    const r = validateQuestion('a'.repeat(5000));
    expect(r.ok && r.value.length).toBe(4000);
  });
});

describe('validateRevokeRequest', () => {
  const known = ['K-REFUND-OLD', 'S-QBR'];
  it('accepts a known item and action', () => {
    expect(validateRevokeRequest({ itemId: 'K-REFUND-OLD', action: 'revoke' }, known).ok).toBe(true);
  });
  it('rejects unknown ids, injection attempts and bad actions', () => {
    expect(validateRevokeRequest({ itemId: 'X-NOPE', action: 'revoke' }, known).ok).toBe(false);
    expect(validateRevokeRequest({ itemId: "S-QBR'; DROP TABLE x;--", action: 'revoke' }, known).ok).toBe(false);
    expect(validateRevokeRequest({ itemId: 'S-QBR', action: 'drop' }, known).ok).toBe(false);
  });
});

describe('AI call cap', () => {
  it('asks at most 5 agents per click', () => {
    expect(AGENTS.length).toBeLessThanOrEqual(MAX_AI_CALLS_PER_CLICK);
    expect(MAX_AI_CALLS_PER_CLICK).toBeLessThanOrEqual(5);
  });
});
