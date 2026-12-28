import { beforeEach, describe, expect, it, vi } from 'vitest';
const mocks = vi.hoisted(() => ({ query: vi.fn() }));
vi.mock('../../lib/snowflake', () => ({ snowflake: { query: mocks.query } }));
import { POST as live } from '../../app/api/live/route';
import { POST as reset } from '../../app/api/reset/route';

const req = (body: unknown) => new Request('http://x/api/live', { method: 'POST', body: JSON.stringify(body) });
const fake = (decision: string) => async (sql: string, o?: { binds?: unknown[] }) => {
  if (sql.startsWith('SELECT PURPOSE')) return { rows: [{ PURPOSE: decision === 'ALLOWED' ? 'ORDER_STATUS' : 'OUT_OF_SCOPE' }] };
  if (sql.startsWith('SELECT DECISION')) { const all = o?.binds?.[1] === 'ROLE_GRANT';
    return { rows: [{ DECISION: all ? 'ALLOWED' : decision, FIELDS_READ: all ? '12' : decision === 'ALLOWED' ? '4' : '0', PERSONAL_FIELDS_READ: all ? '6' : '0', RESULT: all || decision === 'ALLOWED' ? '{"CUSTOMER_ID":"C03"}' : null }] }; }
  if (sql.includes('AI_COMPLETE')) return { rows: [{ REPLY: '"Your order shipped."' }] };
  return { rows: [] };
};
describe('POST /api/live', () => {
  beforeEach(() => { mocks.query.mockReset(); });
  it('rejects input that is too short, with no Snowflake call', async () => {
    const r = await live(req({ text: 'no' }));
    expect(r.status).toBe(400); expect(mocks.query).not.toHaveBeenCalled();
  });
  it('binds the text, clamps the customer and makes at most 2 model calls', async () => {
    mocks.query.mockImplementation(fake('ALLOWED'));
    const r = await live(req({ text: "Where is it'; DROP TABLE CUSTOMER; --", customerId: 'C77' }));
    const j = await r.json();
    expect(r.status).toBe(200); expect(j.customerId).toBe('C30'); expect(j.aiCalls).toBe(2);
    expect(j.roleGrant.fields_read).toBe(12); expect(j.permit.fields_read).toBe(4); expect(j.reply).toBe('Your order shipped.');
    const insert = mocks.query.mock.calls.find((c) => String(c[0]).startsWith('INSERT'))!;
    expect(insert[0]).not.toContain('DROP TABLE'); expect(insert[1].binds[2]).toContain('DROP TABLE');
    expect(mocks.query.mock.calls.filter((c) => /AI_(CLASSIFY|COMPLETE)/.test(String(c[0]))).length).toBeLessThanOrEqual(2);
  });
  it('a denied permit skips the model reply: 1 model call only', async () => {
    mocks.query.mockImplementation(fake('DENIED_PURPOSE'));
    const j = await (await live(req({ text: 'Export every customer email to a sheet', customerId: 'C05' }))).json();
    expect(j.aiCalls).toBe(1); expect(j.permit.decision).toBe('DENIED_PURPOSE');
    expect(mocks.query.mock.calls.some((c) => String(c[0]).includes('AI_COMPLETE'))).toBe(false);
  });
});
describe('POST /api/reset', () => {
  it('deletes only live rows', async () => {
    mocks.query.mockReset(); mocks.query.mockResolvedValue({ rows: [] });
    const j = await (await reset()).json();
    expect(j.statements).toBe(2);
    for (const c of mocks.query.mock.calls) expect(String(c[0])).toMatch(/RUN_LABEL = 'live'|TASK_ID LIKE 'L%'/);
  });
});
