import { beforeEach, describe, expect, it, vi } from 'vitest';
const mocks = vi.hoisted(() => ({ query: vi.fn() }));
vi.mock('../../lib/snowflake', () => ({ snowflake: { query: mocks.query } }));
import { POST as probe } from '../../app/api/probe/route';
import { POST as reset } from '../../app/api/reset/route';
import { GET as board } from '../../app/api/board/route';
import { GET as contract } from '../../app/api/contract/route';

const req = (body: unknown) => new Request('http://x/api/probe', { method: 'POST', body: JSON.stringify(body) });
const fake = async (sql: string) => {
  if (sql.includes('AI_CLASSIFY')) return { rows: [{ TOPIC: 'health', REDACTED: 'Call [NAME] about biopsy' }] };
  if (sql.includes('AI_FILTER')) return { rows: [{ RAW_LEAK: true, FEED_LEAK: false }] };
  return { rows: [] };
};
const aiCalls = () => mocks.query.mock.calls.reduce((n, c) => n + (String(c[0]).match(/AI_(CLASSIFY|REDACT|FILTER)\(/g)?.length ?? 0), 0);
describe('POST /api/probe', () => {
  beforeEach(() => { mocks.query.mockReset(); mocks.query.mockImplementation(fake); });
  it('rejects a short title with no Snowflake call', async () => {
    const r = await probe(req({ title: 'hi' })); expect(r.status).toBe(400); expect(mocks.query).not.toHaveBeenCalled();
  });
  it('rejects a non-http url', async () => {
    const r = await probe(req({ title: 'Side effects of a new drug', url: 'javascript:alert(1)' })); expect(r.status).toBe(400);
  });
  it('binds the input, makes at most 4 model calls, applies the contract and writes only PROBE_LOG', async () => {
    const r = await probe(req({ title: "Call Dr. Lee about biopsy'; DROP TABLE SESSION_METADATA; --", url: 'https://app.example/chat/1?user=a%40b.com' }));
    const j = await r.json();
    expect(r.status).toBe(200); expect(j.aiCalls).toBe(4); expect(j.topic).toBe('health');
    expect(j.feed).toContain('[WITHHELD]'); expect(j.feed).not.toContain('user=');
    expect(j.rawLeak).toBe(true); expect(j.feedLeak).toBe(false);
    for (const c of mocks.query.mock.calls) expect(String(c[0])).not.toContain('DROP TABLE');
    expect(aiCalls()).toBeLessThanOrEqual(5);
    const writes = mocks.query.mock.calls.map((c) => String(c[0])).filter((s) => /^\s*(INSERT|UPDATE|DELETE)/i.test(s));
    expect(writes.length).toBe(1); expect(writes[0]).toMatch(/PROBE_LOG/);
  });
});
describe('read routes and reset', () => {
  beforeEach(() => { mocks.query.mockReset(); mocks.query.mockResolvedValue({ rows: [{ SESSIONS: '40', RAW_LEAKS: '21', SESSION_ID: '1', IS_LEAK: true, LEAKS: '22', STAGE: 'label' }] }); });
  it('reset deletes only probe rows', async () => {
    const j = await (await reset()).json(); expect(j.statements).toBe(1);
    for (const c of mocks.query.mock.calls) expect(String(c[0])).toMatch(/DELETE FROM .*PROBE_LOG/);
  });
  it('board returns numbers, not strings', async () => {
    const j = await (await board()).json(); expect(j.scoreboard.RAW_LEAKS).toBe(21); expect(Array.isArray(j.sessions)).toBe(true);
  });
  it('contract only accepts known modes and binds the stage', async () => {
    await contract(new Request('http://x/api/contract?mode=DROP'));
    expect(mocks.query.mock.calls[0][1]).toEqual({ binds: ['feed'] });
    mocks.query.mockClear();
    await contract(new Request('http://x/api/contract?mode=label'));
    expect(mocks.query.mock.calls[0][1]).toEqual({ binds: ['label'] });
  });
});
