import { describe, expect, it } from 'vitest';
import { parsePropose, parseReview, fillSql, MAX_MEMO, ACCOUNTS, MAX_AI_CALLS } from '@/lib/domain';

describe('parsePropose (try-it input)', () => {
  it('accepts a memo and clamps amount', () => {
    const r = parsePropose({ memo: 'FIGMA SEATS', amount: 99999999 });
    expect(r.ok).toBe(true);
    if (r.ok) expect(r.value.amount).toBe(1_000_000);
  });
  it('rejects empty and overlong memos', () => {
    expect(parsePropose({ memo: '  ' }).ok).toBe(false);
    expect(parsePropose({ memo: 'x'.repeat(MAX_MEMO + 1) }).ok).toBe(false);
  });
  it('caps AI calls per click', () => { expect(MAX_AI_CALLS).toBeLessThanOrEqual(5); });
});

describe('parseReview (approval action)', () => {
  it('accepts approve with an allow-listed override', () => {
    expect(parseReview({ id: 3, decision: 'APPROVE', override: ACCOUNTS[0] }).ok).toBe(true);
  });
  it('rejects unknown decisions, accounts and ids', () => {
    expect(parseReview({ id: 3, decision: 'POST' }).ok).toBe(false);
    expect(parseReview({ id: 3, decision: 'APPROVE', override: "x'; DROP TABLE" }).ok).toBe(false);
    expect(parseReview({ id: 0, decision: 'REJECT' }).ok).toBe(false);
    expect(parseReview({ id: 9999, decision: 'REJECT' }).ok).toBe(false);
  });
});

describe('fillSql (show-me-the-code)', () => {
  it('fills binds as quoted literals', () => {
    expect(fillSql('SELECT ?, ?', ["it's", 5])).toBe("SELECT 'it''s', 5");
  });
});
