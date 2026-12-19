import { describe, expect, it, vi } from 'vitest';
vi.mock('@/lib/snowflake', () => ({ snowflake: {
  query: vi.fn(async (sql: string) =>
    sql.includes('AI_CLASSIFY') ? { rows: [{ CAUSE: 'bad_arguments' }] }
    : sql.includes('CAUSE_POLICY WHERE CAUSE') ? { rows: [{ RETRYABLE: false }] }
    : sql.includes('RETRY_POLICY_SAVINGS') ? { rows: [{ SAVED_TOKENS: 154545, RETRIES_SKIPPED: 142, LOST_RECOVERIES: 0 }] }
    : sql.includes('STEP_LINEAGE') ? { rows: [{ STEP_ID: 1, DEPTH: 0 }] }
    : { rows: [{ TOTAL: 1 }] }),
} }));
import { POST as classify } from '@/app/api/classify/route';
import { POST as policy } from '@/app/api/policy/route';
import { GET as run } from '@/app/api/run/route';
import { GET as board } from '@/app/api/board/route';
import { snowflake } from '@/lib/snowflake';
const req = (url: string, body: unknown) => new Request(url, { method: 'POST', body: JSON.stringify(body) });
const calls = () => (snowflake.query as unknown as { mock: { calls: [string, { binds?: unknown[] }?][] } }).mock.calls;

describe('routes', () => {
  it('classify: one AI_CLASSIFY call with the text bound, then the policy lookup', async () => {
    const r = await (await classify(req('http://x/api/classify', { text: "400 Bad Request: bad 'date'" }))).json();
    expect(r).toMatchObject({ cause: 'bad_arguments', retryable: false, aiCalls: 1 });
    const ai = calls().filter((c) => c[0].includes('AI_CLASSIFY'));
    expect(ai.length).toBe(1); expect(ai[0][1]!.binds).toEqual(["400 Bad Request: bad 'date'"]); expect(ai[0][0]).not.toContain('Bad Request');
  });
  it('classify: streams the three phases as NDJSON', async () => {
    const txt = await (await classify(req('http://x/api/classify?stream=1', { text: 'timed out after 30s' }))).text();
    const ev = txt.trim().split('\n').map((l) => JSON.parse(l));
    expect(ev.filter((e) => e.type === 'phase').map((e) => e.id)).toEqual(['sent', 'model', 'policy']);
    expect(ev.at(-1).type).toBe('done');
  });
  it('classify: rejects empty and oversize input with no query', async () => {
    const q = calls().length;
    expect((await classify(req('http://x/api/classify', { text: '' }))).status).toBe(400);
    expect((await classify(req('http://x/api/classify', { text: 'x'.repeat(5000) }))).status).toBe(400);
    expect(calls().length).toBe(q);
  });
  it('policy: clamps and binds', async () => {
    const r = await (await policy(req('http://x/api/policy', { maxRetries: 40, skipNonRetryable: true }))).json();
    expect(r.maxRetries).toBe(99); expect(calls().at(-1)![1]!.binds).toEqual([99, true]); expect(r.result.LOST_RECOVERIES).toBe(0);
  });
  it('run: allow-lists the run id', async () => {
    expect((await run(new Request('http://x/api/run?id=R1;DROP'))).status).toBe(400);
    const r = await (await run(new Request('http://x/api/run?id=R05'))).json();
    expect(r.steps.length).toBe(1); expect(calls().at(-1)![1]!.binds).toEqual(['R05']);
  });
  it('board: reads stored results only', async () => {
    const r = await (await board()).json();
    expect(r.totals).toBeDefined(); expect(calls().some((c) => c[0].includes('AI_CLASSIFY') && !c[1])).toBe(false);
  });
});
