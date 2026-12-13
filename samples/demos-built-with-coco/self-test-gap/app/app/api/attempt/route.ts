import { DETAIL_SQL, fillSql, parseAttemptId } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Read-only drill-down into one graded attempt.
export async function POST(req: Request) {
  const p = parseAttemptId(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  try {
    const { rows } = await snowflake.query(DETAIL_SQL, { binds: [p.value] });
    if (!rows.length) return Response.json({ error: 'Unknown attempt.' }, { status: 404 });
    return Response.json({ attempt: rows[0], sql: fillSql(DETAIL_SQL, [p.value]) });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not load that attempt.' }, { status: 500 }); }
}
