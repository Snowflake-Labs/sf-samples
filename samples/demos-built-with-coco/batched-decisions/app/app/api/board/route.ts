import { RULES_SQL, SCOREBOARD_SQL, TICKETS_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Read-only: stored run results, the rules, and the current routing.
export async function GET() {
  try {
    const [s, t, r] = await Promise.all([snowflake.query(SCOREBOARD_SQL), snowflake.query(TICKETS_SQL), snowflake.query(RULES_SQL)]);
    return Response.json({ scoreboard: s.rows, tickets: t.rows, rules: r.rows, sql: { scoreboard: SCOREBOARD_SQL, tickets: TICKETS_SQL } });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not load the demo data.' }, { status: 500 }); }
}
