import { describe, expect, it } from 'vitest';
import { clampThreshold, fillSql, mineSql, parseMine, toConjectures, verdict, AI_CALLS_PER_CLICK } from '@/lib/domain';

const corr = { ORX2: { r: 0.51, n: 240 }, TMB4: { r: -0.4, n: 240 }, SULF9: { r: 0.06, n: 240 } };
describe('domain', () => {
  it('confirms only conjectures whose sign matches and |r| clears the bar', () => {
    expect(verdict({ gene: 'orx2', direction: 'up', rationale: '' }, corr)!.confirmed).toBe(true);
    expect(verdict({ gene: 'TMB4', direction: 'down', rationale: '' }, corr)!.confirmed).toBe(true);
    expect(verdict({ gene: 'TMB4', direction: 'up', rationale: '' }, corr)!.confirmed).toBe(false);
    expect(verdict({ gene: 'SULF9', direction: 'up', rationale: '' }, corr)!.confirmed).toBe(false);
    expect(verdict({ gene: 'ORX2', direction: 'up', rationale: '' }, corr, 0.6)!.confirmed).toBe(false);
    expect(verdict({ gene: 'NOPE', direction: 'up', rationale: '' }, corr)).toBeNull();
  });
  it('clamps the threshold', () => {
    expect(clampThreshold(5)).toBe(0.6); expect(clampThreshold(-1)).toBe(0.1); expect(clampThreshold('x')).toBe(0.3); expect(clampThreshold(0.456)).toBe(0.46);
  });
  it('validates live input: lens length and model allow-list', () => {
    expect(parseMine({ lens: 'drug uptake', model: 'claude-haiku-4-5' }).ok).toBe(true);
    expect(parseMine({ lens: 'x', model: 'claude-haiku-4-5' }).ok).toBe(false);
    expect(parseMine({ lens: 'a'.repeat(401), model: 'claude-haiku-4-5' }).ok).toBe(false);
    expect(parseMine({ lens: 'drug uptake', model: "x'); DROP TABLE T; --" }).ok).toBe(false);
    expect(parseMine(null).ok).toBe(false);
  });
  it('binds the lens and caps one model call per click', () => {
    expect(mineSql('claude-haiku-4-5')).toContain("PROPOSE_CONJECTURES('claude-haiku-4-5', ?)");
    expect(AI_CALLS_PER_CLICK).toBeLessThanOrEqual(5);
    expect(fillSql('SELECT ?', ["it's"])).toBe("SELECT 'it''s'");
  });
  it('parses at most 3 conjectures and the token usage', () => {
    const v = JSON.stringify({ conjectures: [1, 2, 3, 4].map(() => ({ gene: 'orx2', direction: 'UP', rationale: 'r' })), usage: { prompt_tokens: 10, completion_tokens: 5 } });
    const p = toConjectures(v);
    expect(p.list.length).toBe(3); expect(p.list[0]).toEqual({ gene: 'ORX2', direction: 'up', rationale: 'r' }); expect(p.tokens).toEqual({ prompt: 10, completion: 5 });
  });
});
