import { describe, expect, it, vi } from 'vitest';
const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
import { POST } from '@/app/api/try/route';
import { GET } from '@/app/api/board/route';
const post = (b: unknown) => new Request('http://x/api/try', { method: 'POST', body: JSON.stringify(b) });
describe('/api/try', () => {
  it('rejects an empty request without calling Snowflake', async () => {
    query.mockReset();
    const r = await POST(post({ message: '' }));
    expect(r.status).toBe(400); expect(query).not.toHaveBeenCalled();
  });
  it('makes exactly 2 model calls with bound, clamped parameters and routes to a person when the gate says no', async () => {
    query.mockReset();
    query.mockImplementation(async (sql: string) => sql.includes('AI_FILTER') ? { rows: [{ G: false }] } : { rows: [{ D: JSON.stringify({ action: 'APPROVE', refund_amount: 129, reason: 'r' }) }] });
    const j = await (await POST(post({ message: 'refund please', amount: 129, days: 900 }))).json();
    expect(query).toHaveBeenCalledTimes(2); expect(j.aiCalls).toBe(2); expect(j.route).toBe('TO_HUMAN');
    const decide = query.mock.calls.find((c) => String(c[0]).includes('AI_COMPLETE'))!;
    expect(decide[1]).toEqual({ binds: [129, 365, 'refund please'] });
  });
  it('auto-ships only APPROVE + standard', async () => {
    query.mockReset();
    query.mockImplementation(async (sql: string) => sql.includes('AI_FILTER') ? { rows: [{ G: true }] } : { rows: [{ D: { action: 'APPROVE', refund_amount: 5, reason: 'r' } }] });
    expect((await (await POST(post({ message: 'm' }))).json()).route).toBe('AUTO_SHIP');
  });
});
describe('/api/board', () => {
  it('returns the scoreboard and outcomes', async () => {
    query.mockReset();
    query.mockImplementation(async (sql: string) => sql.includes('EXCEPTION_SCOREBOARD') ? { rows: [{ COHORT: 'HIDDEN_EXCEPTION', REQUESTS: '20', READY_TO_USE: '13', WRONG_SHIPPED_NAIVE: '7', WRONG_SHIPPED_GATED: '0', ROUTED_TO_HUMAN: '20', WRONG_DOLLARS_NAIVE: '2099.40', WRONG_DOLLARS_GATED: '0' }] } : { rows: [] });
    const j = await (await GET()).json();
    expect(j.scoreboard[0].WRONG_SHIPPED_NAIVE).toBe(7); expect(j.outcomes).toEqual([]);
  });
});
