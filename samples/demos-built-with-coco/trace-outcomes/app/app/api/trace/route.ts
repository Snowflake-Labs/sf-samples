import { clampInt, renderSql, TRACE_SQL } from '@/lib/traces';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function GET(req: Request) {
  const run = clampInt(new URL(req.url).searchParams.get('run'), 1, 100000, 1);
  try {
    const { rows } = await snowflake.query<Record<string, unknown>>(TRACE_SQL, { binds: [run] });
    return Response.json({ rows, run, sql: renderSql(TRACE_SQL, [run]) });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not load the trace.' }, { status: 500 }); }
}
