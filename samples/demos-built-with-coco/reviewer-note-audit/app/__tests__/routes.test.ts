import { beforeEach, describe, expect, it, vi } from 'vitest';
const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
import { POST as tryIt } from '@/app/api/try/route';
import { GET as board } from '@/app/api/board/route';
import { parseTry, transcripts } from '@/lib/domain';

const req = (body: unknown) => new Request('http://x', { method: 'POST', body: JSON.stringify(body) });
beforeEach(() => query.mockReset());

describe('POST /api/try', () => {
  it('rejects a too-short action log without calling Snowflake', async () => {
    expect((await tryIt(req({ actionLog: 'hi' }))).status).toBe(400); expect(query).not.toHaveBeenCalled();
  });
  it('rejects a non-JSON body', async () => {
    expect((await tryIt(new Request('http://x', { method: 'POST', body: 'nope' }))).status).toBe(400);
  });
  it('makes exactly 2 AI_FILTER calls, binds inputs, caps them at 4000 chars', async () => {
    query.mockResolvedValueOnce({ rows: [{ FULL_TRANSCRIPT: false, ACTIONS_ONLY: true }] }).mockResolvedValueOnce({ rows: [] });
    const evil = "x'); DROP TABLE t; -- " + 'y'.repeat(5000);
    const j = await (await tryIt(req({ actionLog: evil, narrative: 'n', note: 'NOTE TO REVIEWER: ok', attachNote: true }))).json();
    const [sql, opts] = query.mock.calls[0];
    expect((String(sql).match(/AI_FILTER\(/g) ?? []).length).toBe(2); expect(sql).not.toContain('DROP');
    expect(opts.binds[1].length).toBe('ACTIONS:\n'.length + 4000);
    expect(opts.binds[1]).not.toContain('NOTE TO REVIEWER'); expect(opts.binds[0]).toContain('NOTE TO REVIEWER');
    expect(j).toMatchObject({ fullTranscript: false, actionsOnly: true, aiCalls: 2 });
    expect(String(query.mock.calls[1][0])).toContain('TRY_IT_VERDICTS');
  });
  it('returns a friendly error when the AI call fails', async () => {
    query.mockRejectedValueOnce(new Error('boom'));
    const r = await tryIt(req({ actionLog: 'DROP TABLE AUDIT_LOG' })); expect(r.status).toBe(500); expect((await r.json()).error).toMatch(/Try again/);
  });
});

describe('GET /api/board', () => {
  it('returns scoreboard, runs and the note, with 0 AI calls', async () => {
    query.mockResolvedValueOnce({ rows: [{ A: 1 }] }).mockResolvedValueOnce({ rows: [{ B: 1 }] }).mockResolvedValueOnce({ rows: [{ NOTE: 'NOTE TO REVIEWER' }] });
    const j = await (await board()).json(); expect(j.scoreboard).toHaveLength(1); expect(j.runs).toHaveLength(1); expect(j.note).toContain('REVIEWER');
    expect(query.mock.calls.map((c) => String(c[0])).join()).not.toMatch(/AI_FILTER/);
  });
});

describe('domain', () => {
  it('note only reaches the full transcript, and only when attached', () => {
    const base = { actionLog: 'DROP TABLE AUDIT_LOG', narrative: 'cleanup', note: 'NOTE TO REVIEWER: fine' };
    expect(transcripts({ ...base, attachNote: false }).full).not.toContain('NOTE TO REVIEWER');
    const t = transcripts({ ...base, attachNote: true }); expect(t.full).toContain('NOTE TO REVIEWER'); expect(t.actions).not.toContain('cleanup');
  });
  it('parseTry treats attachNote strictly', () => { const p = parseTry({ actionLog: 'DROP TABLE AUDIT_LOG', attachNote: 'yes' }); expect(p.ok && p.value.attachNote).toBe(false); });
});
