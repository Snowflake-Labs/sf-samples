import { CASE_SQL, fillSql, parseCaseId } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function GET(req: Request) {
  const id = parseCaseId(new URL(req.url).searchParams.get('id'));
  if (!id) return Response.json({ error: 'Unknown case.' }, { status: 400 });
  try { const r = await snowflake.query(CASE_SQL, { binds: [id] }); return Response.json({ rows: r.rows, sql: fillSql(CASE_SQL, [id]) }); }
  catch (e) { console.error(e); return Response.json({ error: 'Could not load the case.' }, { status: 500 }); }
}
