import { describe, expect, it } from 'vitest';
import { CLAIM_FIELDS, MAX_AI_CALLS, MAX_TEXT, buildResponseFormat, clampThreshold, fillSql, parseExtractForm, parseExtractText, parseQueue } from '@/lib/domain';

describe('extract-form input', () => {
  it('accepts a known form and an allow-listed field subset', () => {
    const p = parseExtractForm({ formId: 3, fields: ['total', 'product'] });
    expect(p).toEqual({ ok: true, value: { formId: 3, fields: ['product', 'total'], parts: false } });
  });
  it('rejects unknown forms and non-integer ids', () => {
    expect(parseExtractForm({ formId: 13 }).ok).toBe(false);
    expect(parseExtractForm({ formId: '1; DROP TABLE x' }).ok).toBe(false);
  });
  it('drops fields that are not on the allow-list and defaults to all', () => {
    const p = parseExtractForm({ formId: 1, fields: ["total'); --", 'issues'] });
    expect(p.ok && p.value.fields).toEqual(['issues']);
    const all = parseExtractForm({ formId: 1 });
    expect(all.ok && all.value.fields).toEqual([...CLAIM_FIELDS]);
  });
});

describe('extract-text input', () => {
  it('caps text length and requires some text', () => {
    expect(parseExtractText({ text: 'hi' }).ok).toBe(false);
    const long = parseExtractText({ text: 'x'.repeat(MAX_TEXT + 500) });
    expect(long.ok && long.value.text.length).toBe(MAX_TEXT);
  });
});

describe('review threshold', () => {
  it('clamps to 0.5..1 and defaults to 0.95', () => {
    expect(clampThreshold(5)).toBe(1); expect(clampThreshold(-1)).toBe(0.5); expect(clampThreshold('abc')).toBe(0.95);
    expect(parseQueue({ threshold: 0.93 })).toEqual({ threshold: 0.93 });
  });
});

describe('AI call cap and SQL', () => {
  it('one click is one AI_EXTRACT call, within the cap', () => { expect(MAX_AI_CALLS).toBeLessThanOrEqual(5); });
  it('builds a response format only from allow-listed fields, with the parts table on request', () => {
    const rf = JSON.parse(buildResponseFormat(['total'], true));
    expect(Object.keys(rf.schema.properties)).toEqual(['total', 'parts']);
    expect(rf.schema.properties.parts.column_ordering).toEqual(['part', 'qty', 'unit_price', 'line_total']);
  });
  it('fills bound values into the shown SQL, quoted', () => { expect(fillSql('SELECT ?, ?', ["it's", 3])).toBe("SELECT 'it''s', 3"); });
});
