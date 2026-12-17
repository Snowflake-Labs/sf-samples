import { RUNS_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Every stored run with the step each judge blamed (no AI calls).
export async function GET() {
  try {
    const { rows } = await snowflake.query<Record<string, unknown>>(RUNS_SQL);
    const num = (v: unknown) => (v == null ? null : Number(v));
    return Response.json({ rows: rows.map((r) => ({ ...r, RUN_ID: num(r.RUN_ID), ROOT_CAUSE_STEP: num(r.ROOT_CAUSE_STEP), LAST_STEP: num(r.LAST_STEP), SMALL: num(r.SMALL), LARGE: num(r.LARGE) })), sql: RUNS_SQL });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not load runs.' }, { status: 500 }); }
}
