import { clampK, fillSql, LEADERBOARD_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function GET(req: Request) {
  const k = clampK(new URL(req.url).searchParams.get('k'));
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<Record<string, unknown>>(LEADERBOARD_SQL, { binds: [k] });
    return Response.json({ k, rows, ms: Date.now() - t0, sql: fillSql(LEADERBOARD_SQL, [k]) });
  } catch (e) {
    console.error(e);
    return Response.json({ error: 'Could not read the leaderboard.' }, { status: 500 });
  }
}
