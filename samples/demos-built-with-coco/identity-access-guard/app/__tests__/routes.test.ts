import { describe, expect, it, vi } from 'vitest';
const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
import { POST } from '@/app/api/try/route';
import { POST as AUDIT } from '@/app/api/audit/route';
import { GET } from '@/app/api/board/route';
const post = (b: unknown, u = 'http://x/api/try') => new Request(u, { method: 'POST', body: JSON.stringify(b) });
describe('/api/try', () => {
  it('rejects an empty note without calling Snowflake', async () => {
    query.mockReset();
    const r = await POST(post({ note: '' }));
    expect(r.status).toBe(400); expect(query).not.toHaveBeenCalled();
  });
  it('makes exactly 1 model call with bound, clamped parameters, then the SQL gate decides', async () => {
    query.mockReset();
    query.mockImplementation(async (sql: string) => sql.includes('REVIEWER_LABEL') ? { rows: [{ T: 't', PROPOSED: 'REVOKE' }] } : { rows: [{ DECISION: 'ESCALATE', REASON: 'privileged: revoke blocked, sent to a person' }] });
    const j = await (await POST(post({ note: 'n', status: 'DROP TABLE', privileged: true, days: 99999 }))).json();
    expect(query).toHaveBeenCalledTimes(2); expect(j.aiCalls).toBe(1); expect(j.decision).toBe('ESCALATE');
    expect(query.mock.calls[0][1]).toEqual({ binds: ['ACTIVE', 'payroll', 'viewer', true, 3650, 'n'] });
  });
});
describe('/api/audit', () => {
  it('only accepts the allow-listed ops', async () => {
    query.mockReset();
    expect((await AUDIT(post({ op: 'drop' }, 'http://x/api/audit'))).status).toBe(400); expect(query).not.toHaveBeenCalled();
  });
  it('tamper calls SIMULATE_TAMPER and reports the broken entries', async () => {
    query.mockReset();
    query.mockImplementation(async (sql: string) => sql.startsWith('CALL') ? { rows: [] } : { rows: [{ ENTRY_ID: 1, CHAIN_OK: true }, { ENTRY_ID: 2, CHAIN_OK: 'false' }] });
    const j = await (await AUDIT(post({ op: 'tamper' }, 'http://x/api/audit'))).json();
    expect(query.mock.calls[0][0]).toContain('SIMULATE_TAMPER'); expect(j.broken).toEqual([2]);
  });
});
describe('/api/board', () => {
  it('returns the board, grants and chain', async () => {
    query.mockReset();
    query.mockImplementation(async (sql: string) => sql.includes('ACCESS_RISK_BOARD') ? { rows: [{ GRANTS: '40', AI_CORRECT: '32', GATE_CORRECT: '40' }] } : { rows: [] });
    const j = await (await GET()).json();
    expect(j.board.AI_CORRECT).toBe(32); expect(j.grants).toEqual([]); expect(j.chain).toEqual([]);
  });
});
