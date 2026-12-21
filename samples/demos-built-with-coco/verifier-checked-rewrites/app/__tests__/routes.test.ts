import { describe, expect, it, vi } from 'vitest';
const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
import { POST } from '@/app/api/check/route';
import { GET } from '@/app/api/board/route';
const post = (b: unknown) => new Request('http://x/api/check', { method: 'POST', body: JSON.stringify(b) });
describe('/api/check', () => {
  it('rejects a query outside the allow-list without calling Snowflake', async () => {
    query.mockReset();
    const r = await POST(post({ queryId: 'SELECT 1', models: ['claude-haiku-4-5'] }));
    expect(r.status).toBe(400); expect(query).not.toHaveBeenCalled();
  });
  it('makes at most 2 AI calls and verifies each proposal with bound parameters', async () => {
    query.mockReset();
    query.mockImplementation(async (sql: string) => sql.startsWith('CALL')
      ? { rows: [{ CHECK_PAIR: JSON.stringify({ status: 'DIFFERS', orig_rows: 0, rewrite_rows: 10 }) }] }
      : { rows: [{ R: JSON.stringify({ rewrite_sql: 'SELECT 1;', claims_equivalent: true, reason: 'r' }), O: 'SELECT 2' }] });
    const r = await POST(post({ queryId: 'Q01', models: ['claude-haiku-4-5', 'openai-gpt-5.4-nano', 'claude-haiku-4-5'] }));
    const j = await r.json();
    expect(j.aiCalls).toBe(2); expect(j.results).toHaveLength(2);
    expect(j.results[0].verdict.status).toBe('DIFFERS'); expect(j.results[0].rewrite).toBe('SELECT 1');
    const calls = query.mock.calls.filter((c) => String(c[0]).startsWith('CALL'));
    expect(calls[0][1]).toEqual({ binds: ['SELECT 2', 'SELECT 1'], format: 'native' });
  });
});
describe('/api/board', () => {
  it('returns the scoreboard and reviews', async () => {
    query.mockReset();
    query.mockImplementation(async (sql: string) => sql.includes('REVIEW_SCOREBOARD') ? { rows: [{ MODEL: 'm', PROPOSALS: '12', CLAIMED_SAME: '12', VERIFIED_SAME: '10', FALSE_CLAIMS: '2', REJECTED: '0' }] } : { rows: [] });
    const j = await (await GET()).json();
    expect(j.scoreboard[0].FALSE_CLAIMS).toBe(2); expect(j.reviews).toEqual([]);
  });
});
