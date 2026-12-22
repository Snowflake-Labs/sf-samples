import { OUTCOMES_SQL, SCOREBOARD_SQL, toOutcome, toScore } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Stored run: the scoreboard (dynamic table) and every graded outcome. Read-only.
export async function GET() {
  try {
    const t0 = Date.now();
    const [s, o] = await Promise.all([snowflake.query<Record<string, unknown>>(SCOREBOARD_SQL), snowflake.query<Record<string, unknown>>(OUTCOMES_SQL)]);
    return Response.json({ scoreboard: s.rows.map(toScore), outcomes: o.rows.map(toOutcome), ms: Date.now() - t0 });
  } catch (e) { console.error(e); return Response.json({ error: String((e as Error).message ?? e) }, { status: 500 }); }
}
