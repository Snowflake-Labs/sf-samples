import { PATTERNS_SQL } from '@/lib/traces';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function GET() {
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<Record<string, unknown>>(PATTERNS_SQL);
    const c = await snowflake.query<{ RUNS: number; SPANS: number }>(`SELECT (SELECT COUNT(*) FROM COCO_DEMOS.TRACE_OUTCOMES.AGENT_RUN) AS runs, (SELECT COUNT(*) FROM COCO_DEMOS.TRACE_OUTCOMES.TRACE_SPAN) AS spans`);
    return Response.json({ rows, counts: c.rows[0], ms: Date.now() - t0, sql: PATTERNS_SQL });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not load the scoreboard.' }, { status: 500 }); }
}
