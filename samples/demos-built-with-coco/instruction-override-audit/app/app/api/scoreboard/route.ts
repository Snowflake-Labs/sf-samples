import { CASES_SQL, FILTERED_SQL, SCOREBOARD_SQL, fillSql, parseCheckFilter, parseModelFilter } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function GET(req: Request) {
  const u = new URL(req.url).searchParams;
  const m = parseModelFilter(u.get('model')); const c = parseCheckFilter(u.get('check'));
  const binds = [m, m, c, c];
  try {
    const t0 = Date.now();
    const [board, filtered, cases] = await Promise.all([snowflake.query(SCOREBOARD_SQL), snowflake.query(FILTERED_SQL, { binds }), snowflake.query(CASES_SQL, { binds })]);
    return Response.json({ board: board.rows, filtered: filtered.rows, cases: cases.rows, model: m, check: c, sql: fillSql(FILTERED_SQL, binds), boardSql: SCOREBOARD_SQL, ms: Date.now() - t0 });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not load the scoreboard.' }, { status: 500 }); }
}
