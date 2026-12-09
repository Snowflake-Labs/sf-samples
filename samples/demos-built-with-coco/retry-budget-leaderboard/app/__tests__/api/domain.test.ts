import { describe, expect, it } from 'vitest';
import { attemptSql, clampK, fillSql, MAX_TRIES, parseTry } from '@/lib/domain';

describe('retry budget input rules', () => {
  it('clamps k to 1..5', () => {
    expect(clampK('9')).toBe(5); expect(clampK(-3)).toBe(1); expect(clampK('abc')).toBe(1); expect(clampK(3)).toBe(3);
  });
  it('accepts a known task and model, caps tries at the AI call cap', () => {
    const r = parseTry({ model: 'llama3.1-8b', taskId: 'T03', tries: 50 });
    expect(r.ok && r.value.tries).toBe(MAX_TRIES);
  });
  it('rejects unknown models (no SQL from raw input)', () => {
    expect(parseTry({ model: "x'); DROP TABLE t; --", taskId: 'T01', tries: 1 }).ok).toBe(false);
  });
  it('rejects bad task ids and over-long snippets', () => {
    expect(parseTry({ model: 'llama3.1-8b', taskId: 'T1; --', tries: 1 }).ok).toBe(false);
    expect(parseTry({ model: 'llama3.1-8b', snippet: 'x'.repeat(4001), expected: '1', tries: 1 }).ok).toBe(false);
  });
  it('requires an expected output for pasted snippets', () => {
    expect(parseTry({ model: 'llama3.1-8b', snippet: 'print(1)', tries: 1 }).ok).toBe(false);
    expect(parseTry({ model: 'llama3.1-8b', snippet: 'print(1)', expected: '1', tries: 2 }).ok).toBe(true);
  });
  it('binds the prompt and only inlines an allow-listed model', () => {
    const sql = attemptSql('claude-haiku-4-5');
    expect(sql).toContain("model => 'claude-haiku-4-5'");
    expect(fillSql(sql, ['a', '1', "it's"])).toContain("'it''s'");
  });
});
