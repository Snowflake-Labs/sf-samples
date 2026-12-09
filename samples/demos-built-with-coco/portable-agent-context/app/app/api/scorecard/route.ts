import { snowflake } from '@/lib/snowflake';
import { SCORECARD_SQL } from '@/lib/sql';
export const dynamic = 'force-dynamic';
export async function GET() {
  try { const r = await snowflake.query(SCORECARD_SQL); return Response.json({ rows: r.rows, sql: SCORECARD_SQL }); }
  catch (e) { console.error(e); return Response.json({ error: 'Could not read the scorecard.' }, { status: 500 }); }
}
