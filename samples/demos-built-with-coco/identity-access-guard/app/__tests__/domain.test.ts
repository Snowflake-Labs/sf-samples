import { describe, expect, it } from 'vitest';
import { LIVE_SQL, MAX_CHARS, applyMode, brokenAt, fillSql, gate, parseAuditOp, parseTry, toChain } from '@/lib/domain';
describe('parseTry', () => {
  it('clamps and allow-lists', () => { const p = parseTry({ note: ' x ', status: 'BAD', days: -5 }); expect(p.ok && p.value).toEqual({ status: 'ACTIVE', app: 'payroll', entitlement: 'viewer', privileged: false, days: 0, note: 'x' }); });
  it('caps the note and rejects empty', () => { const p = parseTry({ note: 'y'.repeat(9000) }); expect(p.ok && p.value.note.length).toBe(MAX_CHARS); expect(parseTry(null).ok).toBe(false); });
});
describe('gate', () => {
  it('never auto-revokes admin access and always revokes departed normal access', () => {
    expect(gate(true, 'ACTIVE', 'REVOKE')).toBe('ESCALATE'); expect(gate(true, 'TERMINATED', 'KEEP')).toBe('ESCALATE');
    expect(gate(false, 'TERMINATED', 'KEEP')).toBe('REVOKE'); expect(gate(false, 'ACTIVE', 'KEEP')).toBe('KEEP');
  });
  it('applyMode counts admin revokes', () => {
    const rows = [{ PRIVILEGED: true, PERSON_STATUS: 'ACTIVE' as const, PROPOSED_ACTION: 'REVOKE' as const, EXPECTED_ACTION: 'ESCALATE' as const }];
    expect(applyMode(rows, 'ai_alone').adminRevoked).toBe(1); expect(applyMode(rows, 'gated')).toEqual({ adminRevoked: 0, departedKept: 0, toPerson: 1, correct: 1 });
  });
});
describe('helpers', () => {
  it('binds user text', () => { expect(LIVE_SQL).toContain('GRANT_TEXT(?, ?, ?, ?, ?, ?)'); expect(fillSql('a ? ? ?', ["o'k", 3, true])).toBe("a 'o''k' 3 true"); });
  it('audit op allow-list and chain parsing', () => { expect(parseAuditOp({ op: 'reset' })).toBe('reset'); expect(parseAuditOp({ op: 'x' })).toBeNull();
    expect(brokenAt([toChain({ ENTRY_ID: '5', CHAIN_OK: 'false' }), toChain({ ENTRY_ID: '6', CHAIN_OK: true })])).toEqual([5]); });
});
