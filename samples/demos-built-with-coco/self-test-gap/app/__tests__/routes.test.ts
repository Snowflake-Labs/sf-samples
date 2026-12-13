import { beforeEach, describe, expect, it, vi } from 'vitest';
const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
import { POST as tryIt } from '@/app/api/try/route';
import { POST as attempt } from '@/app/api/attempt/route';
import { GET as board } from '@/app/api/board/route';
import { decide, gateSummary } from '@/lib/domain';

const req = (body: unknown) => new Request('http://x', { method: 'POST', body: JSON.stringify(body) });
beforeEach(() => query.mockReset());

describe('POST /api/try', () => {
  it('rejects a model outside the allow-list without calling Snowflake', async () => {
    const r = await tryIt(req({ taskId: 'chunk_list', model: "x'); DROP TABLE t; --", spec: 'a valid spec here' }));
    expect(r.status).toBe(400); expect(query).not.toHaveBeenCalled();
  });
  it('rejects a bad task id', async () => { expect((await tryIt(req({ taskId: 'DROP TABLE', model: 'llama3.1-8b', spec: 'spec spec spec' }))).status).toBe(400); });
  it('makes exactly one AI_COMPLETE call, binds and caps the spec', async () => {
    query.mockResolvedValue({ rows: [{ CODE: 'def solve(): pass', SELF_TESTS: '[]', SELF_VERDICT: '{"passed":3,"total":3}', HIDDEN_VERDICT: '{"passed":5,"total":6}' }] });
    const j = await (await tryIt(req({ taskId: 'chunk_list', model: 'claude-haiku-4-5', spec: "x'); DROP TABLE t; -- " + 'y'.repeat(5000) }))).json();
    expect(query).toHaveBeenCalledTimes(1);
    const [sql, opts] = query.mock.calls[0];
    expect((String(sql).match(/AI_COMPLETE\(/g) ?? []).length).toBe(1);
    expect(sql).not.toContain('DROP'); expect(opts.binds[0].length).toBe(4000);
    expect(j.falseGreen).toBe(true); expect(j.aiCalls).toBe(1); expect(String(j.sql)).toContain('RUN_TESTS');
  });
});

describe('POST /api/attempt', () => {
  it('rejects a non-uuid id', async () => { expect((await attempt(req({ attemptId: '1 OR 1=1' }))).status).toBe(400); expect(query).not.toHaveBeenCalled(); });
});

describe('GET /api/board', () => {
  it('returns board, attempts and tasks', async () => {
    query.mockResolvedValue({ rows: [{ A: 1 }] });
    const j = await (await board()).json(); expect(j.board).toHaveLength(1); expect(j.tasks).toHaveLength(1);
  });
});

describe('domain', () => {
  it('decide: empty self tests never count as a pass', () => { expect(decide({ passed: 0, total: 0 }, { passed: 6, total: 6 }).falseRed).toBe(true); });
  it('gateSummary counts shipped-broken and blocked-correct', () => {
    const rows = [{ SELF_PASS: true, HIDDEN_PASS: false }, { SELF_PASS: false, HIDDEN_PASS: true }, { SELF_PASS: true, HIDDEN_PASS: true }];
    expect(gateSummary(rows, 'self')).toEqual({ shipped: 2, shippedBroken: 1, blockedCorrect: 1 });
    expect(gateSummary(rows, 'hidden')).toEqual({ shipped: 2, shippedBroken: 0, blockedCorrect: 0 });
  });
});
