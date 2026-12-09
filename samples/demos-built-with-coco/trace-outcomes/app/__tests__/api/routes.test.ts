import { beforeEach, describe, expect, it, vi } from 'vitest';
const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
import { POST as classify } from '@/app/api/classify/route';
import { GET as runs } from '@/app/api/runs/route';
import { GET as trace } from '@/app/api/trace/route';
import { POST as emit } from '@/app/api/emit/route';
beforeEach(() => query.mockReset());
const post = (b: unknown) => new Request('http://x', { method: 'POST', body: JSON.stringify(b) });

describe('POST /api/classify', () => {
  it('makes exactly one AI_CLASSIFY call and returns the label + SQL', async () => {
    query.mockResolvedValue({ rows: [{ LABEL: 'resolved with refund' }] });
    const res = await classify(post({ reply: 'I refunded you.' }));
    const j = await res.json();
    expect(res.status).toBe(200);
    expect(j.label).toBe('resolved with refund');
    expect(j.aiCalls).toBe(1);
    expect(query).toHaveBeenCalledTimes(1);
    expect(query.mock.calls[0][0]).toContain('AI_CLASSIFY');
    expect(query.mock.calls[0][1].binds).toEqual(['I refunded you.']);
  });
  it('rejects oversized input without calling Snowflake', async () => {
    const res = await classify(post({ reply: 'x'.repeat(5000) }));
    expect(res.status).toBe(400);
    expect(query).not.toHaveBeenCalled();
  });
});
describe('GET /api/runs', () => {
  it('rejects unknown patterns', async () => {
    const res = await runs(new Request('http://x/api/runs?pattern=EVIL'));
    expect(res.status).toBe(400);
    expect(query).not.toHaveBeenCalled();
  });
  it('uses the allow-listed column', async () => {
    query.mockResolvedValue({ rows: [] });
    await runs(new Request('http://x/api/runs?pattern=TOOL_RETRIES_2PLUS'));
    expect(query.mock.calls[0][0]).toContain('s.tool_retries_2plus');
  });
});
describe('GET /api/trace', () => {
  it('binds a clamped run id', async () => {
    query.mockResolvedValue({ rows: [] });
    await trace(new Request('http://x/api/trace?run=abc'));
    expect(query.mock.calls[0][1].binds).toEqual([1]);
  });
});
describe('POST /api/emit', () => {
  it('clamps the batch to 50 runs', async () => {
    query.mockResolvedValue({ rows: [{ EMIT_RUNS: 50 }] });
    await emit(post({ n: 1000 }));
    expect(query.mock.calls[0][1].binds).toEqual([50]);
  });
});
