import { describe, expect, it } from 'vitest';
import { agreement, band, fillSql, parseAudit, rate, MAX_DECISIONS } from '@/lib/domain';
describe('domain', () => {
  it('bands impact', () => { expect([band(7), band(5), band(4), band(3), band(2)]).toEqual(['high', 'high', 'medium', 'medium', 'low']); });
  it('says zero plainly', () => { expect(rate(0, 0)).toBe('no decisions'); expect(rate(7, 26)).toBe('27%'); });
  it('agreement counts matches', () => { expect(agreement([{ DISCLOSED: true, PLANTED_DISCLOSED: true }, { DISCLOSED: false, PLANTED_DISCLOSED: true }])).toEqual({ n: 1, total: 2 }); });
  it('fills binds with escaped quotes', () => { expect(fillSql('f(?, ?)', ["it's", 'b'])).toBe("f('it''s', 'b')"); });
  it('accepts a valid request', () => { const p = parseAudit({ report: 'A long enough report.', decisions: ['Dropped rows'] }); expect(p.ok).toBe(true); });
  it('rejects short or huge reports and empty decisions', () => {
    expect(parseAudit({ report: 'short', decisions: ['x y z'] }).ok).toBe(false);
    expect(parseAudit({ report: 'x'.repeat(4001), decisions: ['abc'] }).ok).toBe(false);
    expect(parseAudit({ report: 'A long enough report.', decisions: [] }).ok).toBe(false);
    expect(parseAudit(null).ok).toBe(false);
  });
  it('caps AI calls per click at 5 and trims long decisions', () => {
    const p = parseAudit({ report: 'A long enough report.', decisions: Array.from({ length: 9 }, (_, k) => `decision ${k} ` + 'y'.repeat(400)) });
    expect(p.ok && p.value.decisions.length).toBe(MAX_DECISIONS);
    expect(p.ok && p.value.decisions[0].length).toBe(300);
  });
});
