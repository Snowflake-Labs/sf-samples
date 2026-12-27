import { beforeEach, describe, expect, it, vi } from 'vitest';
const mocks = vi.hoisted(() => ({ query: vi.fn() }));
vi.mock('../../lib/snowflake', () => ({ snowflake: { query: mocks.query } }));
import { POST as live } from '../../app/api/live/route';
import { GET as run } from '../../app/api/run/route';
import { POST as reset } from '../../app/api/reset/route';

const req = (body: unknown) => new Request('http://x/api/live', { method: 'POST', body: JSON.stringify(body) });
describe('POST /api/live', () => {
  beforeEach(() => { mocks.query.mockReset(); });
  it('rejects input that is too short, with no Snowflake call', async () => {
    const r = await live(req({ text: 'no' }));
    expect(r.status).toBe(400); expect(mocks.query).not.toHaveBeenCalled();
  });
  it('binds the text, clamps the crash point and stays within the AI call cap', async () => {
    mocks.query.mockImplementation(async (sql: string) => {
      if (sql.includes('TOOL_EFFECT')) return { rows: [
        { LANE: 'ATTEMPT1', TOOL: 'classify_request', KIND: 'model' }, { LANE: 'RESTART', TOOL: 'classify_request', KIND: 'model' },
        { LANE: 'ATTEMPT1', TOOL: 'issue_refund', KIND: 'side_effect' }, { LANE: 'RESTART', TOOL: 'issue_refund', KIND: 'side_effect' }] };
      if (sql.startsWith('CALL')) return { rows: [{ X: 'completed' }] };
      return { rows: [] };
    });
    const r = await live(req({ text: "Refund it'; DROP TABLE T; --", crashAfter: 42 }));
    const j = await r.json();
    expect(r.status).toBe(200);
    expect(j.crashAfter).toBe(4);
    expect(j.aiCalls).toBeLessThanOrEqual(3);
    expect(j.restart.refunds).toBe(1); expect(j.resumed.refunds).toBe(0);
    const insert = mocks.query.mock.calls.find((c) => String(c[0]).startsWith('INSERT'))!;
    expect(insert[0]).not.toContain('DROP TABLE'); expect(insert[1].binds[1]).toContain('DROP TABLE');
    expect(mocks.query.mock.calls.filter((c) => String(c[0]).startsWith('CALL')).length).toBe(3);
  });
});
describe('GET /api/run', () => {
  it('rejects unknown ids', async () => {
    mocks.query.mockReset();
    const r = await run(new Request('http://x/api/run?id=R1%27%20OR%201%3D1'));
    expect(r.status).toBe(400); expect(mocks.query).not.toHaveBeenCalled();
  });
});
describe('POST /api/reset', () => {
  it('deletes only live rows', async () => {
    mocks.query.mockReset(); mocks.query.mockResolvedValue({ rows: [] });
    const r = await reset();
    expect(r.status).toBe(200);
    for (const [sql] of mocks.query.mock.calls) expect(String(sql)).toMatch(/LIKE 'L%'|SOURCE = 'live'/);
  });
});
