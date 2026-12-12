import { CLAIM_FIELDS, FIELD_DETAIL_SQL, fillSql } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Drill-down: every form's value for one allow-listed claim field.
export async function GET(req: Request) {
  const f = new URL(req.url).searchParams.get('name') ?? '';
  if (!(CLAIM_FIELDS as readonly string[]).includes(f)) return Response.json({ error: 'Unknown field.' }, { status: 400 });
  try {
    const { rows } = await snowflake.query(FIELD_DETAIL_SQL, { binds: [f] });
    return Response.json({ rows, sql: fillSql(FIELD_DETAIL_SQL, [f]) });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not read field detail.' }, { status: 500 }); }
}
