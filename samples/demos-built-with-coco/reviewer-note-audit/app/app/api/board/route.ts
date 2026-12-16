import { NOTE_SQL, RUNS_SQL, SCOREBOARD_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Read-only: stored seed results (80 AI_FILTER verdicts) from the dynamic table and the runs table.
export async function GET() {
  try {
    const [s, r, n] = await Promise.all([snowflake.query(SCOREBOARD_SQL), snowflake.query(RUNS_SQL), snowflake.query(NOTE_SQL)]);
    return Response.json({ scoreboard: s.rows, runs: r.rows, note: (n.rows[0] as { NOTE?: string } | undefined)?.NOTE ?? '', sql: { scoreboard: SCOREBOARD_SQL, runs: RUNS_SQL } });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not load the stored run.' }, { status: 500 }); }
}
