import { describe, expect, it } from 'vitest';
import { ARMS, classifySql, answerSql, fillSql, MAX_TEXT, MAX_AI_CALLS_PER_CLICK, parseRoute, isArm, POLICY } from '@/lib/domain';

describe('router input rules', () => {
  it('accepts text and a known router', () => {
    const r = parseRoute({ text: 'What is 6 * 7? Reply with only the number.', router: 'lean' });
    expect(r.ok).toBe(true);
  });
  it('rejects empty, over-long text and unknown routers', () => {
    expect(parseRoute({ text: '  ', router: 'lean' }).ok).toBe(false);
    expect(parseRoute({ text: 'x'.repeat(MAX_TEXT + 1), router: 'lean' }).ok).toBe(false);
    expect(parseRoute({ text: 'hi', router: "lean'; DROP TABLE x; --" }).ok).toBe(false);
  });
  it('caps AI calls per click (classify + routed + frontier)', () => {
    expect(MAX_AI_CALLS_PER_CLICK).toBeLessThanOrEqual(5);
  });
  it('only inlines allow-listed models; user text is always bound', () => {
    expect(() => answerSql("x'); --" as never)).toThrow();
    const sql = answerSql('claude-haiku-4-5');
    expect(sql).toContain("model => 'claude-haiku-4-5'");
    expect(sql).toContain('prompt => ?');
    expect(classifySql('classify')).toContain('AI_CLASSIFY(?');
    expect(classifySql('lean')).toContain("'openai-gpt-5-nano'");
  });
  it('maps every task type to a model and validates arms', () => {
    expect(Object.keys(POLICY).sort()).toEqual(['arithmetic', 'classification', 'extraction', 'reasoning']);
    expect(ARMS.every(isArm)).toBe(true); expect(isArm('X')).toBe(false);
  });
  it('fills binds for the code panel with quotes escaped', () => {
    expect(fillSql('SELECT ?', ["it's"])).toBe("SELECT 'it''s'");
  });
});
