import { COLUMNS_SQL, PERMITS_SQL, PURPOSES_SQL, SCOREBOARD_SQL, TASKS_SQL, num } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// The stored run: scoreboard (one row per access mode), the 24 tasks with both log entries, tags, permits. Read-only.
export async function GET() {
  try {
    const [s, t, c, p, u] = await Promise.all([SCOREBOARD_SQL, TASKS_SQL, COLUMNS_SQL, PERMITS_SQL, PURPOSES_SQL].map((q) => snowflake.query<Record<string, unknown>>(q)));
    return Response.json({ scoreboard: s.rows.map(num), tasks: t.rows.map(num), columns: c.rows.map(num), permits: p.rows.map(num), purposes: u.rows.map(num) });
  } catch (e) {
    console.error(e);
    return Response.json({ error: e instanceof Error ? e.message : 'Could not load the stored run.' }, { status: 500 });
  }
}
