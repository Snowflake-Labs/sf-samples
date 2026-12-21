import { describe, expect, it } from 'vitest';
import { fillSql, MODELS, parseCheck, proposeSql, shipOutcome, toReview, toScore } from '@/lib/domain';
describe('parseCheck', () => {
  it('accepts a stored query and allowed models', () => {
    const p = parseCheck({ queryId: 'Q01', models: ['claude-haiku-4-5'] });
    expect(p.ok && p.value.models).toEqual(['claude-haiku-4-5']);
  });
  it('rejects unknown queries and free-form SQL', () => {
    expect(parseCheck({ queryId: 'DROP TABLE X', models: ['claude-haiku-4-5'] }).ok).toBe(false);
    expect(parseCheck({ queryId: 'Q99', models: ['claude-haiku-4-5'] }).ok).toBe(false);
    expect(parseCheck(null).ok).toBe(false);
  });
  it('drops unknown models and caps AI calls at 2', () => {
    const p = parseCheck({ queryId: 'Q02', models: ['evil-model', ...MODELS, ...MODELS] });
    expect(p.ok && p.value.models.length).toBe(2);
    expect(parseCheck({ queryId: 'Q02', models: ['evil-model'] }).ok).toBe(false);
  });
});
describe('proposeSql', () => {
  it('only builds SQL for allow-listed models and binds the query id', () => {
    expect(proposeSql('claude-haiku-4-5')).toContain("model => 'claude-haiku-4-5'");
    expect(proposeSql('claude-haiku-4-5')).toContain('query_id = ?');
    expect(() => proposeSql("x') --" as never)).toThrow();
  });
});
describe('shipOutcome', () => {
  const rows = [
    { CLAIMS_EQUIVALENT: true, STATUS: 'SAME' as const }, { CLAIMS_EQUIVALENT: true, STATUS: 'DIFFERS' as const },
    { CLAIMS_EQUIVALENT: false, STATUS: 'SAME' as const }, { CLAIMS_EQUIVALENT: false, STATUS: 'DIFFERS' as const },
  ];
  it('trusting the claim ships the wrong rewrite and holds back a good one', () => expect(shipOutcome(rows, 'trust_claim')).toEqual({ shipped: 2, wrongShipped: 1, goodHeldBack: 1 }));
  it('the verifier ships only SAME', () => expect(shipOutcome(rows, 'verifier')).toEqual({ shipped: 2, wrongShipped: 0, goodHeldBack: 0 }));
});
describe('normalisers', () => {
  it('turn driver strings into numbers', () => {
    expect(toScore({ MODEL: 'm', PROPOSALS: '12', CLAIMED_SAME: '12', VERIFIED_SAME: '10', FALSE_CLAIMS: '2', REJECTED: '0' }).FALSE_CLAIMS).toBe(2);
    expect(toReview({ CLAIMS_EQUIVALENT: true, ORIG_ROWS: '5', REWRITE_ROWS: null, DIFF_ROWS: '' }).ORIG_ROWS).toBe(5);
  });
  it('fillSql quotes bound values', () => expect(fillSql('CALL X(?, ?)', ["a'b", 'c'])).toBe("CALL X('a''b', 'c')"));
});
