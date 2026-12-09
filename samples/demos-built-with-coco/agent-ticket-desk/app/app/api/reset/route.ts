import { RESET_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function POST() {
  try { await snowflake.query(RESET_SQL); return Response.json({ ok: true, sql: RESET_SQL }); }
  catch (e) { console.error(e); return Response.json({ error: 'Reset failed.' }, { status: 500 }); }
}
