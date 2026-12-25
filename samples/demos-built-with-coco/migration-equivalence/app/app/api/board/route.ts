import { ROUTINES_SQL, SCOREBOARD_SQL, toRoutine, toScore } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Stored run: the scoreboard (dynamic table) and one row per routine with both conversions. Read-only.
export async function GET() {
  try {
    const t0 = Date.now();
    const [s, r] = await Promise.all([snowflake.query<Record<string, unknown>>(SCOREBOARD_SQL), snowflake.query<Record<string, unknown>>(ROUTINES_SQL)]);
    return Response.json({ scores: s.rows.map(toScore), routines: r.rows.map(toRoutine), ms: Date.now() - t0 });
  } catch (e) { console.error(e); return Response.json({ error: String((e as Error).message ?? e) }, { status: 500 }); }
}
