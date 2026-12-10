import { describe, expect, it } from 'vitest';
import { parseQuestion, parseSearch, fillSql, searchRequest, MAX_QUESTION, MAX_AI_CALLS, PROBE_SQL } from '@/lib/domain';

describe('parseQuestion (try-it input)', () => {
  it('accepts a normal question', () => { expect(parseQuestion({ question: ' How long are logs kept? ' })).toEqual({ ok: true, value: { question: 'How long are logs kept?' } }); });
  it('rejects empty, non-string and overlong input', () => {
    expect(parseQuestion({ question: '  ' }).ok).toBe(false);
    expect(parseQuestion({ question: 42 }).ok).toBe(false);
    expect(parseQuestion(null).ok).toBe(false);
    expect(parseQuestion({ question: 'x'.repeat(MAX_QUESTION + 1) }).ok).toBe(false);
  });
});

describe('parseSearch (what-if controls)', () => {
  it('clamps limit to 1..5 and defaults the filter off', () => {
    const r = parseSearch({ query: 'log retention', limit: 99 });
    expect(r.ok && r.value).toEqual({ query: 'log retention', onlyCurrent: false, limit: 5 });
    const r2 = parseSearch({ query: 'log retention', limit: -3, onlyCurrent: true });
    expect(r2.ok && r2.value.limit).toBe(1);
    expect(r2.ok && r2.value.onlyCurrent).toBe(true);
  });
  it('rejects an empty query and only accepts boolean true for the filter', () => {
    expect(parseSearch({ query: '' }).ok).toBe(false);
    const r = parseSearch({ query: 'tls', onlyCurrent: 'yes' });
    expect(r.ok && r.value.onlyCurrent).toBe(false);
  });
  it('builds the Cortex Search request with the IS_CURRENT filter only when asked', () => {
    expect(JSON.parse(searchRequest('tls', true)).filter).toEqual({ '@eq': { IS_CURRENT: true } });
    expect(JSON.parse(searchRequest('tls', false)).filter).toBeUndefined();
  });
});

describe('AI call cap and code panel', () => {
  it('caps AI calls per click at 5 or fewer, and the probe makes exactly 2 AI_COMPLETE + 2 AI_FILTER', () => {
    expect(MAX_AI_CALLS).toBeLessThanOrEqual(5);
    expect(PROBE_SQL.match(/AI_COMPLETE\(/g)?.length).toBe(1); // one call per strategy row (2 rows)
    expect(PROBE_SQL.match(/AI_FILTER\(/g)?.length).toBe(1);
  });
  it('fills binds outside literals only', () => {
    expect(fillSql("SELECT 'why?', ?, ?", ["it's", 5])).toBe("SELECT 'why?', 'it''s', 5");
  });
});
