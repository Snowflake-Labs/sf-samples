import { QUEUE_SQL, fillSql, parseQueue } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// What-if: fields whose AI_EXTRACT score is under the review threshold (clamped 0.5..1).
export async function POST(req: Request) {
  const { threshold } = parseQueue(await req.json().catch(() => null));
  try {
    const { rows } = await snowflake.query(QUEUE_SQL, { binds: [threshold] });
    return Response.json({ rows, threshold, sql: fillSql(QUEUE_SQL, [threshold]) });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not read the review queue.' }, { status: 500 }); }
}
