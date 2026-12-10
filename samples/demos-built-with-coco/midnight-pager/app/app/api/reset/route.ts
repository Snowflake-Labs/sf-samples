import { lock } from '@/lib/agent';
import { snowflake } from '@/lib/snowflake';
import { RESET_SQL } from '@/lib/sql';

export const dynamic = 'force-dynamic';

// Restores the seed data and clears the incident record (status updates, handoffs).
export async function POST() {
  if (lock.busy) return Response.json({ error: 'Wait for the agent to finish before resetting.' }, { status: 409 });
  lock.busy = true;
  try {
    const r = await snowflake.query<Record<string, unknown>>(RESET_SQL);
    return Response.json({ ok: true, result: Object.values(r.rows[0] ?? {})[0] ?? null, code: RESET_SQL });
  } catch (e) {
    console.error('reset failed', e);
    return Response.json({ error: 'Reset failed. Did you run sql/02_seed.sql?' }, { status: 500 });
  } finally {
    lock.busy = false;
  }
}
