import { beforeEach, describe, expect, it, vi } from 'vitest';
const query = vi.fn();
vi.mock('@/lib/snowflake', () => ({ snowflake: { query: (...a: unknown[]) => query(...a) } }));
import { POST, MAX_AI_CALLS_PER_CLICK } from '@/app/api/classify/route';
import { GET } from '@/app/api/inventory/route';

const post = (b: unknown) => new Request('http://x/api/classify', { method: 'POST', body: JSON.stringify(b) });
beforeEach(() => query.mockReset());

describe('classify route', () => {
  it('classifies valid input with one AI call', async () => {
    query.mockResolvedValue({ rows: [{ FAMILY: 'RSA' }] });
    const r = await POST(post({ snippet: 'openssl genrsa 2048' }));
    const j = await r.json();
    expect(j.family).toBe('RSA'); expect(j.quantumVulnerable).toBe(true);
    expect(query).toHaveBeenCalledTimes(1); expect(MAX_AI_CALLS_PER_CLICK).toBe(1);
    expect(query.mock.calls[0][1]).toEqual({ binds: ['openssl genrsa 2048'] });
  });
  it('rejects oversized input without calling Snowflake', async () => {
    const r = await POST(post({ snippet: 'a'.repeat(5000) }));
    expect(r.status).toBe(400); expect(query).not.toHaveBeenCalled();
  });
});
describe('inventory route', () => {
  it('clamps years before binding', async () => {
    query.mockResolvedValueOnce({ rows: [{ FINDING_ID: 1, QUANTUM_VULNERABLE: true, EXPOSED: true }] }).mockResolvedValueOnce({ rows: [{ TOTAL: 48, CORRECT: 48 }] });
    const j = await (await GET(new Request('http://x/api/inventory?years=500'))).json();
    expect(j.years).toBe(30); expect(query.mock.calls[0][1]).toEqual({ binds: [30] }); expect(j.exposed).toBe(1);
  });
});
