import { beforeEach, describe, expect, it, vi } from 'vitest';
const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
import { POST as decide } from '@/app/api/decide/route';
import { GET as scoreboard } from '@/app/api/scoreboard/route';
import { POST as recompile } from '@/app/api/recompile/route';
import { resetRecompileBudget } from '@/lib/budget';

const req = (body: unknown) => new Request('http://x/api/decide', { method: 'POST', body: JSON.stringify(body) });
beforeEach(() => { query.mockReset(); resetRecompileBudget(); });

describe('/api/decide', () => {
  it('runs one AI call plus one compiled query with bound parameters and returns both paths', async () => {
    query.mockResolvedValueOnce({ rows: [{ AGENT: '{"decision":"approve","reasoning":"ok"}' }] }).mockResolvedValueOnce({ rows: [{ COMPILED: 'APPROVE', EXPECTED: 'APPROVE' }] });
    const res = await decide(req({ amount: 50, days: 3, condition: 'new', tier: 'standard' }));
    const j = await res.json();
    expect(res.status).toBe(200);
    expect(j.agent.decision).toBe('APPROVE');
    expect(j.compiled.decision).toBe('APPROVE');
    expect(query).toHaveBeenCalledTimes(2);
    expect(query.mock.calls[1][0]).not.toContain('AI_COMPLETE');
    const [sql, opts] = query.mock.calls[0];
    expect(sql).not.toContain('50');
    expect(opts.binds).toContain(50);
    expect(j.code).toContain('AI_COMPLETE');
  });
  it('rejects bad input without calling Snowflake', async () => {
    const res = await decide(req({ amount: 5, days: 3, condition: 'evil', tier: 'standard' }));
    expect(res.status).toBe(400);
    expect(query).not.toHaveBeenCalled();
  });
});

describe('/api/scoreboard', () => {
  it('returns the scoreboard row and requests', async () => {
    query.mockResolvedValueOnce({ rows: [{ TOTAL_REQUESTS: 40 }] }).mockResolvedValueOnce({ rows: [{ REQUEST_ID: 1 }] }).mockResolvedValueOnce({ rows: [{ SPEC: '{}' }] });
    const j = await (await scoreboard()).json();
    expect(j.scoreboard.TOTAL_REQUESTS).toBe(40);
    expect(j.requests).toHaveLength(1);
  });
});

describe('/api/recompile', () => {
  it('caps AI calls per server process window', async () => {
    query.mockResolvedValue({ rows: [{ COMPILE_WORKFLOW: '{}' }] });
    for (let i = 0; i < 5; i++) expect((await recompile()).status).toBe(200);
    expect((await recompile()).status).toBe(429);
  });
});
