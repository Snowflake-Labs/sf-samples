import { fillSql, TICKET_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function GET(req: Request) {
  const id = Math.trunc(Number(new URL(req.url).searchParams.get('id')));
  if (!Number.isFinite(id) || id < 1 || id > 1000) return Response.json({ error: 'Bad ticket id.' }, { status: 400 });
  try {
    const { rows } = await snowflake.query(TICKET_SQL, { binds: [id] });
    return Response.json({ rows, sql: fillSql(TICKET_SQL, [id]) });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not load the ticket.' }, { status: 500 }); }
}
