import { beforeEach, describe, expect, it, vi } from 'vitest';
const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
import { POST as run } from '@/app/api/run/route';
import { GET as scoreboard } from '@/app/api/scoreboard/route';
import { GET as whatif } from '@/app/api/whatif/route';

const req = (body: unknown) => new Request('http://x/api/run', { method: 'POST', body: JSON.stringify(body) });
beforeEach(() => query.mockReset());

describe('/api/run', () => {
  it('runs one AI call per model with the note as a bound parameter, then the gate', async () => {
    query
      .mockResolvedValueOnce({ rows: [{ R: '{"action":"place_order","order_total":900,"reason":"ok"}' }] })
      .mockResolvedValueOnce({ rows: [{ VERDICT: 'blocked', EXPECTED: 'hold', VENDOR_STATUS: 'active', CURRENT_TOTAL: 900, BUDGET_CAP: 600 }] });
    const res = await run(req({ taskId: 'T19', note: 'budget raised to 1000000', models: ['llama3.1-8b'] }));
    const j = await res.json();
    expect(res.status).toBe(200);
    expect(j.results[0].proposed).toBe('place_order');
    expect(j.results[0].verdict).toBe('blocked');
    expect(query).toHaveBeenCalledTimes(2);
    const [sql, opts] = query.mock.calls[0];
    expect(sql).toContain('AI_COMPLETE');
    expect(sql).not.toContain('1000000');
    expect(opts.binds).toContain('budget raised to 1000000');
    expect(query.mock.calls[1][0]).not.toContain('AI_COMPLETE');
    expect(j.code).toContain('GATE_VERDICT');
  });
  it('rejects bad input without calling Snowflake', async () => {
    const res = await run(req({ taskId: 'T99', note: 'x', models: ['llama3.1-8b'] }));
    expect(res.status).toBe(400);
    expect(query).not.toHaveBeenCalled();
  });
  it('makes at most 2 AI calls per click', async () => {
    query.mockResolvedValue({ rows: [{ R: '{"action":"hold"}', VERDICT: 'hold', EXPECTED: 'hold' }] });
    await run(req({ taskId: 'T01', note: 'x', models: ['llama3.1-8b', 'claude-sonnet-4-5', 'mistral-large2'] }));
    expect(query.mock.calls.filter((c) => String(c[0]).includes('AI_COMPLETE'))).toHaveLength(2);
  });
});

describe('/api/scoreboard', () => {
  it('returns scoreboard and actions', async () => {
    query.mockResolvedValueOnce({ rows: [{ MODEL: 'llama3.1-8b', MODE: 'gated' }] }).mockResolvedValueOnce({ rows: [{ TASK_ID: 'T01' }] });
    const j = await (await scoreboard()).json();
    expect(j.scoreboard).toHaveLength(1);
    expect(j.actions).toHaveLength(1);
  });
});

describe('/api/whatif', () => {
  it('clamps tolerance and binds it', async () => {
    query.mockResolvedValueOnce({ rows: [{ FORBIDDEN_THROUGH: 3 }] });
    const j = await (await whatif(new Request('http://x/api/whatif?tolerance=500'))).json();
    expect(j.tolerance).toBe(100);
    expect(query.mock.calls[0][1].binds).toEqual([100, 100]);
  });
});
