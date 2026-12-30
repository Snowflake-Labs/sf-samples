import { SCHEMA } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Reset removes only the app's live probe rows; the stored run's seed and decisions are never touched.
export async function POST() {
  try {
    const t0 = Date.now();
    await snowflake.query(`DELETE FROM ${SCHEMA}.PROBE_LOG`);
    return Response.json({ statements: 1, ms: Date.now() - t0 });
  } catch (e) {
    console.error(e);
    return Response.json({ error: 'Reset failed.' }, { status: 500 });
  }
}
