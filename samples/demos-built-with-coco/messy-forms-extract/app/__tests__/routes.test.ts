import { beforeEach, describe, expect, it, vi } from 'vitest';
const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
import { POST as extract } from '@/app/api/extract/route';
import { POST as extractText } from '@/app/api/extract-text/route';
import { POST as queue } from '@/app/api/queue/route';

const req = (body: unknown) => new Request('http://x', { method: 'POST', body: JSON.stringify(body) });
beforeEach(() => query.mockReset());

describe('POST /api/extract', () => {
  it('rejects a bad form id without calling Snowflake', async () => {
    const r = await extract(req({ formId: 99 })); expect(r.status).toBe(400); expect(query).not.toHaveBeenCalled();
  });
  it('makes exactly one AI_EXTRACT call and compares to the answer key', async () => {
    let aiCalls = 0;
    query.mockImplementation(async (sql: string) => { const q = String(sql); if (q.includes('AI_EXTRACT')) aiCalls++; return q.includes('AI_EXTRACT')
      ? { rows: [{ RESULT: { response: { total: '292.00', product: 'Laptop' }, scoring: { scores: { total: { score: 0.95 }, product: { score: 0.97 } } } } }] }
      : q.includes('PART_LINE_KEY') ? { rows: [] } : { rows: [{ FIELD_NAME: 'total', EXPECTED_VALUE: '292.00' }, { FIELD_NAME: 'product', EXPECTED_VALUE: 'Laptop' }] }; });
    const j = await (await extract(req({ formId: 1, fields: ['total', 'product'] }))).json();
    expect(aiCalls).toBe(1);
    expect(j.fields.every((f: { correct: boolean }) => f.correct)).toBe(true);
    expect(String(j.sql)).toContain('AI_EXTRACT');
  });
});

describe('POST /api/extract-text', () => {
  it('rejects empty text', async () => { expect((await extractText(req({ text: '' }))).status).toBe(400); });
  it('binds the capped text instead of inlining it', async () => {
    query.mockResolvedValue({ rows: [{ RESULT: { response: { total: '1' }, scoring: { scores: { total: { score: 0.5 } } } } }] });
    await extractText(req({ text: "Robert'); DROP TABLE x; -- " + 'y'.repeat(5000), fields: ['total'] }));
    const [sql, opts] = query.mock.calls[0];
    expect(sql).not.toContain('DROP'); expect(opts.binds[0].length).toBe(4000);
  });
});

describe('POST /api/queue', () => {
  it('clamps the threshold before binding it', async () => {
    query.mockResolvedValue({ rows: [] });
    await queue(req({ threshold: 7 })); expect(query.mock.calls[0][1].binds).toEqual([1]);
  });
});
