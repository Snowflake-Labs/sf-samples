import { describe, expect, it, vi } from 'vitest';
const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
import { POST } from '@/app/api/convert/route';
import { GET } from '@/app/api/board/route';
const post = (b: unknown) => new Request('http://x/api/convert', { method: 'POST', body: JSON.stringify(b) });
describe('/api/convert', () => {
  it('rejects input outside the allow-list without calling Snowflake', async () => {
    query.mockReset();
    expect((await POST(post({ routine: 'SELECT 1', strategy: 'LITERAL' }))).status).toBe(400);
    expect((await POST(post({ routine: 'R01', strategy: 'FREEFORM' }))).status).toBe(400);
    expect(query).not.toHaveBeenCalled();
  });
  it('makes exactly 1 model call through a bound CALL', async () => {
    query.mockReset();
    query.mockResolvedValue({ rows: [{ CONVERT_AND_CHECK: JSON.stringify({ sql: 'SELECT 1', compiles: true, equivalent: true, ref_rows: 1, conv_rows: 1, diff_rows: 0, ai_ms: 10, total_ms: 20 }) }] });
    const j = await (await POST(post({ routine: 'R02', strategy: 'SEMANTICS' }))).json();
    expect(query).toHaveBeenCalledTimes(1); expect(j.aiCalls).toBe(1);
    expect(query.mock.calls[0][0]).toBe('CALL COCO_DEMOS.MIGRATION_EQUIVALENCE.CONVERT_AND_CHECK(?, ?)');
    expect(query.mock.calls[0][1].binds).toEqual(['R02', 'SEMANTICS']);
    expect(j.equivalent).toBe(true);
  });
});
describe('/api/board', () => {
  it('returns scores and routines with numbers parsed', async () => {
    query.mockReset();
    query.mockImplementation(async (sql: string) => sql.includes('SCOREBOARD') ? { rows: [{ STRATEGY: 'LITERAL', CONVERTED: '12', COMPILES: '11', EQUIVALENT: '7', SILENT_WRONG: '4', TRAPS: '8', TRAPS_CAUGHT_OK: '3' }] } : { rows: [{ ROUTINE_ID: 'R02', LITERAL_DIFF_ROWS: '2' }] });
    const j = await (await GET()).json();
    expect(j.scores[0].EQUIVALENT).toBe(7); expect(j.routines[0].LITERAL_DIFF_ROWS).toBe(2);
  });
});
