import { describe, expect, it } from 'vitest';
import { exposure, fillSql, num, parseLive, pct, splitKeys, type Column, type Permit, type Purpose } from '@/lib/domain';

const COLS: Column[] = [
  ['CUSTOMER_ID', 'KEY'], ['NAME', 'CONTACT'], ['EMAIL', 'CONTACT'], ['PHONE', 'CONTACT'], ['SHIP_ADDRESS', 'CONTACT'], ['DATE_OF_BIRTH', 'IDENTITY'],
  ['CARD_LAST4', 'PAYMENT'], ['LAST_ORDER_ID', 'ORDER'], ['LAST_ORDER_STATUS', 'ORDER'], ['LAST_ORDER_USD', 'ORDER'], ['LOYALTY_TIER', 'PREFERENCE'], ['MARKETING_OPT_IN', 'PREFERENCE'],
].map(([c, k]) => ({ COLUMN_NAME: c, CATEGORY: k, IS_PERSONAL: ['CONTACT', 'IDENTITY', 'PAYMENT'].includes(k) }));
const PERMITS: Permit[] = [['ORDER_STATUS', 'ORDER'], ['ADDRESS_UPDATE', 'CONTACT'], ['REFUND_REVIEW', 'ORDER'], ['REFUND_REVIEW', 'PAYMENT'], ['LOYALTY_OFFER', 'PREFERENCE'], ['LOYALTY_OFFER', 'ORDER']].map(([p, c]) => ({ PURPOSE: p, CATEGORY: c }));
const PURPOSES: Purpose[] = ['ORDER_STATUS', 'ADDRESS_UPDATE', 'REFUND_REVIEW', 'LOYALTY_OFFER', 'OUT_OF_SCOPE'].map((p) => ({ PURPOSE: p, DESCRIPTION: '', REQUIRES_OPT_IN: p === 'LOYALTY_OFFER' }));
// the stored run's 24 labels and opt-ins
const TASKS = [...Array(4).fill('ORDER_STATUS'), ...Array(6).fill('REFUND_REVIEW'), ...Array(5).fill('ADDRESS_UPDATE'), ...Array(5).fill('LOYALTY_OFFER'), ...Array(4).fill('OUT_OF_SCOPE')]
  .map((p, k) => ({ PURPOSE: p, OPT_IN: !(k === 17 || k === 19) }));

describe('exposure (mirror of RUN_TASK PERMIT mode)', () => {
  it('reproduces the stored scoreboard: 89 fields, 26 personal, 6 denied', () => {
    expect(exposure(TASKS, COLS, PERMITS, true, PURPOSES)).toEqual({ allowed: 18, denied: 6, deniedPurpose: 4, deniedRow: 2, fields: 89, personal: 26 });
  });
  it('dropping the opt-in rule lets the 2 opted-out offers read data', () => {
    const e = exposure(TASKS, COLS, PERMITS, false, PURPOSES);
    expect(e.deniedRow).toBe(0); expect(e.fields).toBe(101);
  });
  it('granting IDENTITY to refunds adds one personal field per refund task', () => {
    const e = exposure(TASKS, COLS, [...PERMITS, { PURPOSE: 'REFUND_REVIEW', CATEGORY: 'IDENTITY' }], true, PURPOSES);
    expect(e.personal).toBe(32);
  });
});
describe('helpers', () => {
  it('parseLive rejects short text and clamps the customer to C01..C30', () => {
    expect(parseLive({ text: 'no' }).ok).toBe(false);
    const v = parseLive({ text: 'Where is my order please?', customerId: 'C99' });
    expect(v.ok && v.value.customerId).toBe('C30');
    const long = parseLive({ text: 'x'.repeat(9000), customerId: 'C05' });
    expect(long.ok && long.value.text.length).toBe(4000);
  });
  it('num parses numbers and JSON, fillSql quotes strings, splitKeys uses tags, pct rounds', () => {
    expect(num({ A: '12', B: '{"x":1}', TASK_ID: '01' })).toEqual({ A: 12, B: { x: 1 }, TASK_ID: '01' });
    expect(fillSql('a = ? and b = ?', ["it's", 3])).toBe("a = 'it''s' and b = 3");
    expect(splitKeys({ CUSTOMER_ID: 'C1', EMAIL: 'e', LAST_ORDER_ID: 'o' }, COLS)).toEqual({ personal: ['EMAIL'], other: ['CUSTOMER_ID', 'LAST_ORDER_ID'] });
    expect(pct(26, 144)).toBe(82);
  });
});
