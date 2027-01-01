import { SCOREBOARD_SQL, SESSIONS_SQL, num } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// The stored run: the scoreboard view and every session with its findings, feed row and leak verdicts. Read-only.
export async function GET() {
  try {
    const [s, r] = await Promise.all([SCOREBOARD_SQL, SESSIONS_SQL].map((q) => snowflake.query<Record<string, unknown>>(q)));
    return Response.json({ scoreboard: num(s.rows[0] ?? {}), sessions: r.rows.map(num) });
  } catch (e) {
    console.error(e);
    return Response.json({ error: e instanceof Error ? e.message : 'Could not load the stored run.' }, { status: 500 });
  }
}
