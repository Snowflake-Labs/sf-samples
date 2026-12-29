import { RESET_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Removes only the attempts the live panel wrote (run_id 'live'). The stored run is never touched.
export async function POST() {
  const t0 = Date.now();
  try {
    for (const q of RESET_SQL) await snowflake.query(q);
    return Response.json({ ok: true, ms: Date.now() - t0, statements: RESET_SQL.length });
  } catch (e) {
    console.error(e);
    return Response.json({ error: 'Reset failed.' }, { status: 500 });
  }
}
