import { beforeEach, describe, expect, it, vi } from 'vitest';
const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
import { POST as tryIt } from '@/app/api/try/route';
import { POST as policy } from '@/app/api/policy/route';
import { GET as board } from '@/app/api/board/route';
import { routeFor, parseTry, KEYS } from '@/lib/domain';

const req = (body: unknown) => new Request('http://x', { method: 'POST', body: JSON.stringify(body) });
const rules = [{ RULE_ID: 'R1', PRIORITY: 1, QUESTION_KEY: 'security', QUEUE: 'SECURITY', ENABLED: true }, { RULE_ID: 'R6', PRIORITY: 6, QUESTION_KEY: 'refund', QUEUE: 'BILLING', ENABLED: true }];
beforeEach(() => query.mockReset());

describe('POST /api/try', () => {
  it('rejects too-short text without calling Snowflake', async () => {
    expect((await tryIt(req({ text: 'hi', mode: 'batched' }))).status).toBe(400); expect(query).not.toHaveBeenCalled();
  });
  it('rejects an unknown mode or question key', async () => {
    expect((await tryIt(req({ text: 'please refund me now', mode: 'x' }))).status).toBe(400);
    expect((await tryIt(req({ text: 'please refund me now', mode: 'per_question', keys: ["refund'); DROP"] }))).status).toBe(400);
    expect(query).not.toHaveBeenCalled();
  });
  it('batched: exactly one AI_COMPLETE call, text bound and capped at 4000', async () => {
    query.mockResolvedValueOnce({ rows: [{ R: JSON.stringify({ refund: true, security: false, legal: false, outage: false, human: false, cancel: false, angry: false, billing_error: false }), PT: 600, CT: 50 }] })
      .mockResolvedValueOnce({ rows: rules });
    const j = await (await tryIt(req({ text: "x'); DROP TABLE t; -- " + 'y'.repeat(5000), mode: 'batched' }))).json();
    const [sql, opts] = query.mock.calls[0];
    expect((String(sql).match(/AI_COMPLETE\(/g) ?? []).length).toBe(1); expect(sql).not.toContain('DROP');
    expect(opts.binds[0].length).toBe(4000); expect(j.aiCalls).toBe(1); expect(j.queue).toBe('BILLING');
  });
  it('per_question: one AI_FILTER per picked key, capped at 4 (max 5 AI calls per click)', async () => {
    query.mockResolvedValueOnce({ rows: [{ refund: true, legal: false, security: false, outage: false }] }).mockResolvedValueOnce({ rows: rules });
    const j = await (await tryIt(req({ text: 'please refund me now', mode: 'per_question', keys: [...KEYS] }))).json();
    expect((String(query.mock.calls[0][0]).match(/AI_FILTER\(/g) ?? []).length).toBe(4); expect(j.aiCalls).toBe(4);
  });
});

describe('POST /api/policy', () => {
  it('rejects an unknown rule id', async () => { expect((await policy(req({ ruleId: '1 OR 1=1', enabled: false }))).status).toBe(400); expect(query).not.toHaveBeenCalled(); });
  it('toggles a rule with binds, refreshes the dynamic table, makes 0 AI calls', async () => {
    query.mockResolvedValue({ rows: [] });
    const j = await (await policy(req({ ruleId: 'R2', enabled: false }))).json();
    const all = query.mock.calls.map((c) => String(c[0])).join('\n');
    expect(all).toContain('UPDATE'); expect(all).toContain('REFRESH'); expect(all).not.toMatch(/AI_(COMPLETE|FILTER)/);
    expect(query.mock.calls[0][1].binds).toEqual([false, 'R2']); expect(j.aiCalls).toBe(0);
  });
});

describe('GET /api/board', () => {
  it('returns scoreboard, tickets, rules and routing', async () => {
    query.mockResolvedValue({ rows: [{ A: 1 }] });
    const j = await (await board()).json(); expect(j.scoreboard).toHaveLength(1); expect(j.tickets).toHaveLength(1); expect(j.rules).toHaveLength(1);
  });
});

describe('domain', () => {
  it('routeFor: first enabled rule by priority wins, else GENERAL', () => {
    expect(routeFor({ security: true, refund: true }, rules).queue).toBe('SECURITY');
    expect(routeFor({ security: true, refund: true }, [{ ...rules[0], ENABLED: false }, rules[1]]).queue).toBe('BILLING');
    expect(routeFor({}, rules).queue).toBe('GENERAL');
  });
  it('parseTry dedupes and caps keys', () => { const p = parseTry({ text: 'refund me please', mode: 'per_question', keys: ['refund', 'refund'] }); expect(p.ok && p.value.keys).toEqual(['refund']); });
});
