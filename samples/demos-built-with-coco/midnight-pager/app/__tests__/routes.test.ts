import { beforeEach, describe, expect, it, vi } from 'vitest';
import { EventEmitter } from 'node:events';
import { PassThrough } from 'node:stream';

const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
const spawn = vi.fn();
vi.mock('node:child_process', () => ({ spawn: (...a: unknown[]) => spawn(...a) }));

import { eventLines, lock } from '@/lib/agent';
import { POST as run } from '@/app/api/run/route';
import { POST as reset } from '@/app/api/reset/route';
import { GET as state } from '@/app/api/state/route';

function fakeChild(lines: string[], code = 0) {
  const child = Object.assign(new EventEmitter(), { stdout: new PassThrough(), stderr: new PassThrough(), kill: vi.fn() });
  setTimeout(() => { child.stdout.write(lines.join('\n') + '\n'); child.stdout.end(); setTimeout(() => child.emit('close', code), 5); }, 5);
  return child;
}
beforeEach(() => { query.mockReset(); spawn.mockReset(); lock.busy = false; });

describe('eventLines', () => {
  it('keeps agent events and drops log noise and partial lines', () => {
    const carry = { rest: '' };
    const out = eventLines('WARNING foo\n{"type":"tool","name":"shell"}\n{"other":1}\n{"type":"do', carry);
    expect(out).toEqual(['{"type":"tool","name":"shell"}']);
    expect(eventLines('ne","text":"x"}\n', carry)).toEqual(['{"type":"done","text":"x"}']);
  });
});

describe('/api/run', () => {
  it('starts the agent with fixed arguments and streams its events', async () => {
    spawn.mockReturnValue(fakeChild(['noise', JSON.stringify({ type: 'tool', name: 'query_snowflake', input: { sql: 'SELECT 1' } }), JSON.stringify({ type: 'done', text: 'ok' })]));
    const res = await run();
    const body = await res.text();
    const [cmd, args] = spawn.mock.calls[0];
    expect(cmd).toBe('python3');
    expect(args[0]).toMatch(/src[\\/]pager\.py$/);
    expect(args.slice(1)).toEqual(['--jsonl']);
    expect(body.trim().split('\n').map((l) => JSON.parse(l).type)).toEqual(['tool', 'done']);
    expect(lock.busy).toBe(false);
  });
  it('allows one run at a time', async () => {
    lock.busy = true;
    const res = await run();
    expect(res.status).toBe(409);
    expect(spawn).not.toHaveBeenCalled();
  });
  it('reports a failed agent as an error event', async () => {
    spawn.mockReturnValue(fakeChild([], 1));
    const lines = (await (await run()).text()).trim().split('\n');
    expect(JSON.parse(lines.at(-1)!).type).toBe('error');
  });
});

describe('/api/reset', () => {
  it('calls the seed procedure and refuses while the agent runs', async () => {
    query.mockResolvedValueOnce({ rows: [{ SEED_INCIDENT: 'seeded 14010 orders and 32 FX rows' }] });
    const res = await reset();
    expect(res.status).toBe(200);
    expect(query.mock.calls[0][0]).toBe('CALL COCO_DEMOS.MIDNIGHT_PAGER.SEED_INCIDENT()');
    expect((await res.json()).result).toContain('14010');
    expect(spawn).not.toHaveBeenCalled();
    lock.busy = true;
    expect((await reset()).status).toBe(409);
    expect(query).toHaveBeenCalledTimes(1);
  });
});

describe('/api/state', () => {
  it('reads status, the latest handoff and the revenue gap', async () => {
    query
      .mockResolvedValueOnce({ rows: [{ TS: '08:01:00', SEVERITY: 'P1', MESSAGE: 'Investigating' }] })
      .mockResolvedValueOnce({ rows: [{ TITLE: 'FCT_REVENUE dropped EUR/GBP/JPY' }] })
      .mockResolvedValueOnce({ rows: [{ CURRENCY: 'EUR', ORDERS_DROPPED: 299 }] });
    const j = await (await state()).json();
    expect(j.status).toHaveLength(1);
    expect(j.handoff.TITLE).toContain('EUR');
    expect(j.gap[0].ORDERS_DROPPED).toBe(299);
    expect(query.mock.calls.every((c) => /^SELECT/.test(String(c[0])))).toBe(true);
    expect(j.code.gap).toContain('REVENUE_GAP');
  });
  it('returns a friendly error', async () => {
    query.mockRejectedValue(new Error('boom'));
    const res = await state();
    expect(res.status).toBe(500);
    expect((await res.json()).error).not.toContain('boom');
  });
});
