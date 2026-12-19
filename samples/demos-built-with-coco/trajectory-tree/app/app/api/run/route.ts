import { parseRunId, RUN_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// One trajectory as a tree (recursive view), each step with its bucket and AI-labelled cause.
export async function GET(req: Request) {
  const p = parseRunId(new URL(req.url).searchParams.get('id'));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<Record<string, unknown>>(RUN_SQL, { binds: [p.value] });
    return Response.json({ runId: p.value, steps: rows, ms: Date.now() - t0 });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not load that run.' }, { status: 500 }); }
}
