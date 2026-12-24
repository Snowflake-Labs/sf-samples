import { describe, expect, it, vi } from 'vitest';
const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
import { POST } from '@/app/api/ask/route';
import { GET } from '@/app/api/board/route';
const post = (b: unknown) => new Request('http://x/api/ask', { method: 'POST', body: JSON.stringify(b) });
describe('/api/ask', () => {
  it('rejects an empty question without calling Snowflake', async () => {
    query.mockReset();
    const r = await POST(post({ question: '  ' }));
    expect(r.status).toBe(400); expect(query).not.toHaveBeenCalled();
  });
  it('makes exactly 2 model calls (one per arm) with bound, length-capped input', async () => {
    query.mockReset();
    query.mockImplementation(async (_s: string, o: { binds: unknown[] }) => ({ rows: [{ ASK: JSON.stringify({ sql: 'SELECT 1', result: o.binds[0] === 'RAW_TABLE' ? 1 : 2, ms: 5 }) }] }));
    const j = await (await POST(post({ question: "x'; DROP TABLE ORDERS --" + 'a'.repeat(900) }))).json();
    expect(query).toHaveBeenCalledTimes(2); expect(j.aiCalls).toBe(2);
    expect(query.mock.calls[0][0]).toBe('CALL COCO_DEMOS.RULES_NOT_SCREENS.ASK(?, ?)');
    expect((query.mock.calls[0][1].binds[1] as string).length).toBe(500);
    expect(j.arms.map((a: { result: number }) => a.result)).toEqual([1, 2]);
  });
});
describe('/api/board', () => {
  it('returns scores and attempts with numbers parsed', async () => {
    query.mockReset();
    query.mockImplementation(async (sql: string) => sql.includes('SCOREBOARD') ? { rows: [{ ARM: 'SEMANTIC_VIEW', PASSED: '8', TOTAL: '8', AVG_MS: '2400' }] } : { rows: [{ ARM: 'RAW_TABLE', QUESTION_ID: '4', RESULT: '119', EXPECTED: '66', VERDICT: 'WRONG' }] });
    const j = await (await GET()).json();
    expect(j.scores[0].PASSED).toBe(8); expect(j.attempts[0].RESULT).toBe(119);
  });
});
