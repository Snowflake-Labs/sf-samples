import { DDL_SQL, fillSql, parseView, SCHEMA } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Drill-down: the DDL of one allow-listed semantic view.
export async function GET(req: Request) {
  const v = parseView(new URL(req.url).searchParams.get('view'));
  if (!v.ok) return Response.json({ error: v.error }, { status: 400 });
  try {
    const name = `${SCHEMA}.${v.value}`;
    const { rows } = await snowflake.query<{ DDL: string }>(DDL_SQL, { binds: [name] });
    return Response.json({ ddl: rows[0].DDL, sql: fillSql(DDL_SQL, [name]) });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not read the view definition.' }, { status: 500 }); }
}
