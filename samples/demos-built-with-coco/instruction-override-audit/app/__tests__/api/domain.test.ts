import { describe, expect, it } from 'vitest';
import { parseTry, ruleWordings, clampWords, parseCaseId, parseModelFilter, parseCheckFilter, trySql, reauditSql, fillSql, MAX_TEXT, MAX_AI_CALLS_PER_CLICK, RESET_SQL, rate } from '@/lib/domain';

describe('try-it input rules', () => {
  it('accepts a valid request', () => {
    const r = parseTry({ request: 'Write 300 words', kind: 'MAX_WORDS', arg: 30, model: 'claude-haiku-4-5' });
    expect(r.ok && r.value.arg).toBe('30');
  });
  it('rejects empty, long, unknown kinds and unknown models', () => {
    expect(parseTry({ request: ' ', kind: 'MAX_WORDS', model: 'claude-haiku-4-5' }).ok).toBe(false);
    expect(parseTry({ request: 'x'.repeat(MAX_TEXT + 1), kind: 'MAX_WORDS', model: 'claude-haiku-4-5' }).ok).toBe(false);
    expect(parseTry({ request: 'hi', kind: 'DROP TABLE', model: 'claude-haiku-4-5' }).ok).toBe(false);
    expect(parseTry({ request: 'hi', kind: 'NO_DIGITS', model: "x'); DROP" }).ok).toBe(false);
    expect(parseTry(null).ok).toBe(false);
  });
  it('rejects quoted terms and clamps word limits', () => {
    expect(parseTry({ request: 'hi', kind: 'FORBID_TERM', arg: 'a"b', model: 'llama3.1-8b' }).ok).toBe(false);
    expect(clampWords(1)).toBe(5); expect(clampWords(9999)).toBe(200); expect(clampWords('abc')).toBe(40);
  });
  it('builds an explicit Do NOT wording for every rule type', () => {
    for (const k of ['MAX_WORDS', 'FORBID_TERM', 'JSON_ONLY', 'MUST_START', 'NO_DIGITS'] as const) expect(ruleWordings(k, 'x').explicit.startsWith('Do NOT')).toBe(true);
  });
});
describe('SQL safety and AI call cap', () => {
  it('binds user text and uses only allow-listed model literals', () => {
    const s = trySql('llama3.1-8b');
    expect(s).toContain("AI_COMPLETE('llama3.1-8b', COCO_DEMOS.INSTRUCTION_OVERRIDE_AUDIT.BUILD_PROMPT(?, ?)");
    expect((s.match(/AI_COMPLETE/g) ?? []).length).toBeLessThanOrEqual(MAX_AI_CALLS_PER_CLICK);
    expect(reauditSql('claude-haiku-4-5')).toContain('WHERE c.case_id = ?');
    expect(RESET_SQL).toContain("source = 'LIVE'");
  });
  it('validates ids and filters', () => {
    expect(parseCaseId('3')).toBe(3); expect(parseCaseId('0')).toBeNull(); expect(parseCaseId('1;')).toBeNull();
    expect(parseModelFilter('nope')).toBe('ALL'); expect(parseCheckFilter('JSON_ONLY')).toBe('JSON_ONLY');
  });
  it('fills binds for display with quotes escaped', () => { expect(fillSql('SELECT ?, ?', ["it's", 4])).toBe("SELECT 'it''s', 4"); });
  it('computes rates', () => { expect(rate(13, 24)).toBe(54); expect(rate(0, 0)).toBe(0); });
});
