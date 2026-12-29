import { beforeEach, describe, expect, it, vi } from 'vitest';
const mocks = vi.hoisted(() => ({ query: vi.fn() }));
vi.mock('../../lib/snowflake', () => ({ snowflake: { query: mocks.query } }));
import { POST as live } from '../../app/api/live/route';
import { POST as reset } from '../../app/api/reset/route';
import { GET as board } from '../../app/api/board/route';

const req = (body: unknown) => new Request('http://x/api/live', { method: 'POST', body: JSON.stringify(body) });
const fake = async (sql: string) => {
  if (sql.includes('AI_COMPLETE')) return { rows: [{ ANSWER: 'billing' }] };
  if (sql.includes('AI_CLASSIFY')) return { rows: [{ ANSWER: 'billing' }] };
  if (sql.includes('ORDER_TOTAL')) return { rows: [{ ANSWER: '89.95' }] };
  return { rows: [] };
};
const aiCalls = () => mocks.query.mock.calls.filter((c) => /AI_(CLASSIFY|COMPLETE|EXTRACT|FILTER)\(/.test(String(c[0]))).length;
describe('POST /api/live', () => {
  beforeEach(() => { mocks.query.mockReset(); mocks.query.mockImplementation(fake); });
  it('rejects an unknown vertical with no Snowflake call', async () => {
    const r = await live(req({ vertical: 'ADMIN', text: 'do something big' }));
    expect(r.status).toBe(400); expect(mocks.query).not.toHaveBeenCalled();
  });
  it('binds the text and makes at most 2 model calls', async () => {
    const r = await live(req({ vertical: 'TRIAGE', text: "charged twice'; DROP TABLE ATTEMPT; --" }));
    const j = await r.json();
    expect(r.status).toBe(200); expect(j.general.answer).toBe('billing'); expect(j.bespoke.answer).toBe('billing'); expect(j.agree).toBe(true);
    for (const c of mocks.query.mock.calls) expect(String(c[0])).not.toContain('DROP TABLE');
    expect(aiCalls()).toBeLessThanOrEqual(2); expect(j.aiCalls).toBe(2);
  });
  it('MATH bespoke is plain SQL: 1 model call total', async () => {
    const j = await (await live(req({ vertical: 'MATH', text: '3 x 19.99, 2 x 7.45, 7 x 3.19. Discount 15%. Sales tax 8.875%.' }))).json();
    expect(j.bespoke.answer).toBe('89.95'); expect(j.aiCalls).toBe(1); expect(aiCalls()).toBe(1);
  });
});
describe('reset and board', () => {
  it('reset deletes only live attempts', async () => {
    mocks.query.mockReset(); mocks.query.mockResolvedValue({ rows: [] });
    const j = await (await reset()).json();
    expect(j.statements).toBe(1);
    for (const c of mocks.query.mock.calls) expect(String(c[0])).toMatch(/RUN_ID = 'live'/);
  });
  it('board returns scoreboard and items', async () => {
    mocks.query.mockReset(); mocks.query.mockResolvedValue({ rows: [{ VERTICAL: 'MATH', GENERAL_CORRECT: '0' }] });
    const j = await (await board()).json();
    expect(j.scoreboard[0].GENERAL_CORRECT).toBe(0); expect(Array.isArray(j.items)).toBe(true);
  });
});
