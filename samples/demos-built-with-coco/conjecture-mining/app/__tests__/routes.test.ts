import { describe, expect, it, vi } from 'vitest';
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: vi.fn(async (sql: string) => sql.includes('PROPOSE_CONJECTURES')
  ? { rows: [{ V: { conjectures: [{ gene: 'ORX2', direction: 'up', rationale: 'r' }, { gene: 'SULF9', direction: 'up', rationale: 'r' }], usage: { prompt_tokens: 900, completion_tokens: 100 } } }] }
  : sql.includes('CORR(') && !sql.includes('ABS(R)') ? { rows: [{ GENE: 'ORX2', R: 0.51, N: 240 }, { GENE: 'SULF9', R: 0.06, N: 240 }] }
  : { rows: [{ MODEL: 'claude-haiku-4-5', LEADS: 3 }] }) } }));
import { POST as mine } from '@/app/api/mine/route';
import { POST as threshold } from '@/app/api/threshold/route';
import { snowflake } from '@/lib/snowflake';
const req = (url: string, body: unknown) => new Request(url, { method: 'POST', body: JSON.stringify(body) });

describe('routes', () => {
  it('mine: one model call, verdicts from the data', async () => {
    const r = await (await mine(req('http://x/api/mine', { lens: 'drug uptake', model: 'claude-haiku-4-5' }))).json();
    expect(r.aiCalls).toBe(1);
    expect(r.verdicts.map((v: { gene: string; confirmed: boolean }) => [v.gene, v.confirmed])).toEqual([['ORX2', true], ['SULF9', false]]);
    const calls = (snowflake.query as unknown as { mock: { calls: [string, { binds?: unknown[] }?][] } }).mock.calls;
    const m = calls.find((c) => c[0].includes('PROPOSE_CONJECTURES'))!;
    expect(m[1]!.binds).toEqual(['drug uptake']);
    expect(calls.filter((c) => c[0].includes('PROPOSE_CONJECTURES')).length).toBe(1);
  });
  it('mine: rejects bad input with 400 and no query', async () => {
    const n = (snowflake.query as unknown as { mock: { calls: unknown[] } }).mock.calls.length;
    expect((await mine(req('http://x/api/mine', { lens: 'ok lens', model: 'gpt-evil' }))).status).toBe(400);
    expect((await mine(req('http://x/api/mine', { lens: 'a'.repeat(5000), model: 'claude-haiku-4-5' }))).status).toBe(400);
    expect((snowflake.query as unknown as { mock: { calls: unknown[] } }).mock.calls.length).toBe(n);
  });
  it('threshold: clamps and binds', async () => {
    const r = await (await threshold(req('http://x/api/threshold', { t: 9 }))).json();
    expect(r.t).toBe(0.6); expect(r.sql).toContain('>= 0.6');
  });
});
