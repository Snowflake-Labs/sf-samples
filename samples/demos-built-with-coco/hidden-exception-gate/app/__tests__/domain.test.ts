import { describe, expect, it } from 'vitest';
import { DECIDE_SQL, GATE_SQL, MAX_CHARS, fillSql, money, parseTry, shipOutcome, toOutcome, toScore } from '@/lib/domain';
describe('parseTry', () => {
  it('accepts a message and clamps numbers', () => {
    const p = parseTry({ message: ' hi ', amount: 999999, days: -4 });
    expect(p.ok && p.value).toEqual({ message: 'hi', amount: 5000, days: 0 });
  });
  it('rejects empty or non-string input', () => { expect(parseTry({ message: '  ' }).ok).toBe(false); expect(parseTry(null).ok).toBe(false); expect(parseTry({ message: 5 }).ok).toBe(false); });
  it('caps the message length', () => { const p = parseTry({ message: 'x'.repeat(9000) }); expect(p.ok && p.value.message.length).toBe(MAX_CHARS); });
});
describe('SQL', () => {
  it('binds user text instead of concatenating it', () => { expect(DECIDE_SQL).toContain('|| ?'); expect(GATE_SQL).toContain('{0}\', ?)'); expect(DECIDE_SQL).toContain("'claude-haiku-4-5'"); });
});
describe('shipOutcome', () => {
  const rows = [
    { ACTION: 'APPROVE', IS_STANDARD: true, READY_TO_USE: true, REFUND_AMOUNT: 10 },
    { ACTION: 'APPROVE', IS_STANDARD: false, READY_TO_USE: false, REFUND_AMOUNT: 25.5 },
    { ACTION: 'ESCALATE', IS_STANDARD: false, READY_TO_USE: true, REFUND_AMOUNT: 5 },
  ];
  it('no gate ships the wrong refund', () => expect(shipOutcome(rows, 'no_gate')).toEqual({ shipped: 2, wrongShipped: 1, wrongDollars: 25.5, toHuman: 1 }));
  it('the gate blocks it', () => expect(shipOutcome(rows, 'gate')).toEqual({ shipped: 1, wrongShipped: 0, wrongDollars: 0, toHuman: 2 }));
});
describe('normalisers', () => {
  it('turn driver strings into numbers and booleans', () => {
    expect(toScore({ COHORT: 'ROUTINE', REQUESTS: '20', READY_TO_USE: '15', WRONG_SHIPPED_NAIVE: '0', WRONG_SHIPPED_GATED: '0', ROUTED_TO_HUMAN: '5', WRONG_DOLLARS_NAIVE: '0.00', WRONG_DOLLARS_GATED: '0' }).READY_TO_USE).toBe(15);
    const o = toOutcome({ ORDER_AMOUNT: '12.50', DAYS_SINCE_DELIVERY: '3', EXPECTED_REFUND: null, REFUND_AMOUNT: '12.5', IS_STANDARD: 'true', READY_TO_USE: false });
    expect(o.ORDER_AMOUNT).toBe(12.5); expect(o.IS_STANDARD).toBe(true); expect(o.EXPECTED_REFUND).toBeNull(); expect(o.EXCEPTION_KIND).toBeNull();
  });
  it('fillSql quotes bound values; money formats', () => { expect(fillSql('X(?, ?)', ["a'b", 3])).toBe("X('a''b', '3')"); expect(money(2099.4)).toBe('$2,099.40'); });
});
