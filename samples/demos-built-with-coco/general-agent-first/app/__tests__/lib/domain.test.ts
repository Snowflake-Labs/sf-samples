import { describe, expect, it } from 'vitest';
import { num, orderTotal, parseLive, parseOrder, promoted, verdict, type Score } from '@/lib/domain';

const sc = (v: string, g: number, b: number) => ({ VERTICAL: v, GENERAL_CORRECT: g, BESPOKE_CORRECT: b } as unknown as Score);
describe('promotion rule', () => {
  it('matches PROMOTION_VERDICT', () => {
    expect(verdict(5, 6, 1)).toBe('PROMOTE_BESPOKE'); expect(verdict(6, 6, 1)).toBe('KEEP_GENERAL');
    expect(verdict(4, 6, 3)).toBe('KEEP_GENERAL'); expect(verdict(6, 4, 1)).toBe('KEEP_GENERAL'); expect(verdict(0, 6, 0)).toBe('PROMOTE_BESPOKE');
  });
  it('reproduces the stored run: only MATH is promoted', () => {
    const s = [sc('TRIAGE', 6, 4), sc('EXTRACT', 6, 6), sc('POLICY', 6, 6), sc('MATH', 0, 6)];
    expect(promoted(s, 1)).toEqual(['MATH']); expect(promoted(s, 7)).toEqual([]);
  });
});
describe('order parsing', () => {
  it('parses lines, discount and tax and totals them like ORDER_TOTAL', () => {
    const o = parseOrder('Lines: 3 x 19.99, 2 x 7.45, 7 x 3.19. Discount 15%. Sales tax 8.875%.')!;
    expect(o.lines).toEqual([[3, 19.99], [2, 7.45], [7, 3.19]]); expect(o.discount).toBe(0.15); expect(o.tax).toBeCloseTo(0.08875);
    expect(orderTotal(o)).toBe(89.95);
    expect(orderTotal(parseOrder('23 x 3.33, 2 x 64.50. Discount 30%. Sales tax 9.125%')!)).toBe(157.04);
  });
  it('rejects text with no order lines', () => { expect(parseOrder('hello there')).toBeNull(); });
});
describe('live input', () => {
  it('allow-lists the vertical, caps length, checks MATH', () => {
    expect(parseLive({ vertical: 'DROP', text: 'hello world' }).ok).toBe(false);
    expect(parseLive({ vertical: 'TRIAGE', text: 'hi' }).ok).toBe(false);
    const long = parseLive({ vertical: 'TRIAGE', text: 'x'.repeat(9000) });
    expect(long.ok && long.value.text.length).toBe(4000);
    expect(parseLive({ vertical: 'MATH', text: 'just words here' }).ok).toBe(false);
  });
  it('num keeps answers as strings and turns counts into numbers', () => {
    expect(num({ G_ANSWER: '89.95', GENERAL_CORRECT: '6', G_OK: 'true' })).toEqual({ G_ANSWER: '89.95', GENERAL_CORRECT: 6, G_OK: true });
  });
});
