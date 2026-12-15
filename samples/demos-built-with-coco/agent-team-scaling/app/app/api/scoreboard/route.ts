import { snowflake } from '@/lib/snowflake';
import { SCHEMA } from '@/lib/team';
export const dynamic = 'force-dynamic';
const BOARD = `SELECT team_size, final_solved, wall_ms, ms_to_95pct FROM ${SCHEMA}.TEAM_SCOREBOARD ORDER BY team_size`;
const RUN = `SELECT items, solved, wall_ms, run_at FROM ${SCHEMA}.SET_BASED_RUN ORDER BY run_at DESC LIMIT 1`;
const ITEMS = `SELECT item_id, latency_ms, passed FROM ${SCHEMA}.AGENT_ATTEMPT WHERE run_id = (SELECT MAX(run_id) FROM ${SCHEMA}.AGENT_ATTEMPT) ORDER BY item_id`;
export async function GET() {
  try {
    const [b, r, i] = await Promise.all([snowflake.query(BOARD), snowflake.query(RUN), snowflake.query(ITEMS)]);
    return Response.json({ board: b.rows, setBased: r.rows[0] ?? null, items: i.rows, sql: BOARD });
  } catch (e) {
    console.error(e);
    return Response.json({ error: 'Could not load the scoreboard.' }, { status: 500 });
  }
}
