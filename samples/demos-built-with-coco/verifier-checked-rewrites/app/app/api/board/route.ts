import { REVIEWS_SQL, SCOREBOARD_SQL, toReview, toScore } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Stored run: the per-model scoreboard (dynamic table) and every proposal with its verdict. Read-only.
export async function GET() {
  try {
    const t0 = Date.now();
    const [s, r] = await Promise.all([snowflake.query<Record<string, unknown>>(SCOREBOARD_SQL), snowflake.query<Record<string, unknown>>(REVIEWS_SQL)]);
    return Response.json({ scoreboard: s.rows.map(toScore), reviews: r.rows.map(toReview), ms: Date.now() - t0 });
  } catch (e) { console.error(e); return Response.json({ error: String((e as Error).message ?? e) }, { status: 500 }); }
}
