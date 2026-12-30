import { beforeEach, describe, expect, it, vi } from 'vitest';
const mocks = vi.hoisted(() => ({ query: vi.fn() }));
vi.mock('../../lib/snowflake', () => ({ snowflake: { query: mocks.query } }));
import { POST as probe } from '../../app/api/probe/route';
import { POST as reset } from '../../app/api/reset/route';
import { GET as board } from '../../app/api/board/route';
import { GET as threshold } from '../../app/api/threshold/route';

const req = (body: unknown) => new Request('http://x/api/probe', { method: 'POST', body: JSON.stringify(body) });
const fake = async (sql: string) => {
  if (sql.includes('NEIGHBOURS')) return { rows: [1, 2, 3].map((k) => ({ RECORD_ID: `C0${k}`, NAME: `N${k}`, RECORD_TEXT: `t${k}`, SIMILARITY: String(0.9 - k / 10) })) };
  if (sql.includes('AI_FILTER')) return { rows: [{ M1: true, M2: false, M3: false }] };
  return { rows: [] };
};
const aiCalls = () => mocks.query.mock.calls.reduce((n, c) => n + (String(c[0]).match(/AI_(EMBED|FILTER)\(/g)?.length ?? 0), 0);
describe('POST /api/probe', () => {
  beforeEach(() => { mocks.query.mockReset(); mocks.query.mockImplementation(fake); });
  it('rejects short input with no Snowflake call', async () => {
    const r = await probe(req({ text: 'hi' })); expect(r.status).toBe(400); expect(mocks.query).not.toHaveBeenCalled();
  });
  it('binds the text, makes 1 embed + 3 filter calls, and writes only PROBE_LOG', async () => {
    const r = await probe(req({ text: "NORTHWIND TRDRS'; DROP TABLE PARTY_RECORD; --" }));
    const j = await r.json();
    expect(r.status).toBe(200); expect(j.aiCalls).toBe(4); expect(j.neighbours.length).toBe(3); expect(j.neighbours[0].isMatch).toBe(true);
    for (const c of mocks.query.mock.calls) expect(String(c[0])).not.toContain('DROP TABLE');
    expect(aiCalls()).toBeLessThanOrEqual(5);
    const writes = mocks.query.mock.calls.map((c) => String(c[0])).filter((s) => /^\s*(INSERT|UPDATE|DELETE)/i.test(s));
    expect(writes.length).toBeGreaterThan(0); for (const w of writes) expect(w).toMatch(/PROBE_LOG/);
  });
});
describe('read routes and reset', () => {
  beforeEach(() => { mocks.query.mockReset(); mocks.query.mockResolvedValue({ rows: [{ APPROACH: 'blocked_ai_filter', AI_CALLS: '176', BEST_RANK: '1', GOLD: true }] }); });
  it('reset deletes only probe rows', async () => {
    const j = await (await reset()).json(); expect(j.statements).toBe(1);
    for (const c of mocks.query.mock.calls) expect(String(c[0])).toMatch(/DELETE FROM .*PROBE_LOG/);
  });
  it('board returns numbers, not strings', async () => {
    const j = await (await board()).json(); expect(j.scoreboard[0].AI_CALLS).toBe(176); expect(Array.isArray(j.pairs)).toBe(true);
  });
  it('threshold clamps the input and binds it', async () => {
    await threshold(new Request('http://x/api/threshold?t=9'));
    expect(mocks.query.mock.calls[0][1]).toEqual({ binds: [0.95, 0.95] });
  });
});
