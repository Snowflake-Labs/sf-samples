import { ATTEMPTS_SQL, SCOREBOARD_SQL, toAttempt, toScore } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Stored run: the scoreboard (dynamic table) and the latest attempt per question and arm. Read-only.
export async function GET() {
  try {
    const t0 = Date.now();
    const [s, a] = await Promise.all([snowflake.query<Record<string, unknown>>(SCOREBOARD_SQL), snowflake.query<Record<string, unknown>>(ATTEMPTS_SQL)]);
    return Response.json({ scores: s.rows.map(toScore), attempts: a.rows.map(toAttempt), ms: Date.now() - t0 });
  } catch (e) { console.error(e); return Response.json({ error: String((e as Error).message ?? e) }, { status: 500 }); }
}
