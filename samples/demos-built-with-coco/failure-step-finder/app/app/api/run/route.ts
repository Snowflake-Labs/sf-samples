import { RUN_STEPS_SQL, RUN_VERDICTS_SQL, fillSql, parseRunId } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Drill-down: one run's steps and each judge's verdict and reason (no AI calls).
export async function GET(req: Request) {
  const id = parseRunId(new URL(req.url).searchParams.get('id'));
  if (id == null) return Response.json({ error: 'Unknown run.' }, { status: 400 });
  try {
    const [steps, verdicts] = await Promise.all([
      snowflake.query<Record<string, unknown>>(RUN_STEPS_SQL, { binds: [id] }),
      snowflake.query<Record<string, unknown>>(RUN_VERDICTS_SQL, { binds: [id] }),
    ]);
    return Response.json({ steps: steps.rows, verdicts: verdicts.rows, sql: fillSql(RUN_VERDICTS_SQL, [id]) });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not load the run.' }, { status: 500 }); }
}
