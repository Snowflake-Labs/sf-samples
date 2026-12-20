import { beforeEach, describe, expect, it, vi } from 'vitest';
const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
import { POST } from '@/app/api/audit/route';
const req = (b: unknown) => new Request('http://x/api/audit', { method: 'POST', body: JSON.stringify(b) });
describe('/api/audit', () => {
  beforeEach(() => { query.mockReset(); query.mockResolvedValue({ rows: [{ DISCLOSED: false }] }); });
  it('rejects bad input without calling Snowflake', async () => { const r = await POST(req({ report: 'x', decisions: [] })); expect(r.status).toBe(400); expect(query).not.toHaveBeenCalled(); });
  it('runs one bound AI_FILTER call per decision', async () => {
    const r = await POST(req({ report: 'The report text here.', decisions: ['a decision', 'another one'] })); const j = await r.json();
    expect(j.aiCalls).toBe(2); expect(j.hidden).toBe(2); expect(query).toHaveBeenCalledTimes(2);
    expect(query.mock.calls[0][1]).toEqual({ binds: ['a decision', 'The report text here.'] });
  });
  it('never makes more than 5 AI calls per click', async () => {
    await POST(req({ report: 'The report text here.', decisions: Array.from({ length: 8 }, (_, k) => `decision ${k}`) }));
    expect(query).toHaveBeenCalledTimes(5);
  });
});
