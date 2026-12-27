import { EFFECT_COUNTS_SQL, PLAYBOOK_SQL, RUNS_SQL, SCOREBOARD_SQL, num } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// The stored experiment: scoreboard (one row per recovery strategy), the 24 runs and the playbook. Read-only.
export async function GET() {
  try {
    const [s, r, p, c] = await Promise.all([SCOREBOARD_SQL, RUNS_SQL, PLAYBOOK_SQL, EFFECT_COUNTS_SQL].map((q) => snowflake.query<Record<string, unknown>>(q)));
    return Response.json({ scoreboard: s.rows.map(num), runs: r.rows.map(num), playbook: p.rows.map(num), counts: c.rows.map(num) });
  } catch (e) {
    console.error(e);
    return Response.json({ error: e instanceof Error ? e.message : 'Could not load the stored runs.' }, { status: 500 });
  }
}
