import { REFRESH_SQL, RESET_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function POST() {
  try { await snowflake.query(RESET_SQL); await snowflake.query(REFRESH_SQL); return Response.json({ ok: true }); }
  catch (e) { console.error(e); return Response.json({ error: 'Reset failed.' }, { status: 500 }); }
}
