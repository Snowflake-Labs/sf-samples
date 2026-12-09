import { clampThreshold, fillSql, MERGE_SQL, MERGE_TICKETS_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function GET(req: Request) {
  const t = clampThreshold(new URL(req.url).searchParams.get('threshold'));
  try {
    const t0 = Date.now();
    const [q, tk] = await Promise.all([snowflake.query(MERGE_SQL, { binds: [t] }), snowflake.query(MERGE_TICKETS_SQL, { binds: [t] })]);
    return Response.json({ threshold: t, quality: q.rows[0], tickets: tk.rows, sql: fillSql(MERGE_SQL, [t]), ms: Date.now() - t0 });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not run the merge policy.' }, { status: 500 }); }
}
