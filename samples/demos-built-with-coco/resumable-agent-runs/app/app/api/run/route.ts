import { CONTEXT_SQL, EFFECTS_SQL, JOURNAL_SQL, isRunId, num } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Drill-down for one run: every journal event and every real-world effect, plus the raw agent context
// (synthetic, with a fake credential) so the viewer can compare it to the redacted journal. Read-only.
export async function GET(req: Request) {
  const id = new URL(req.url).searchParams.get('id');
  if (!isRunId(id)) return Response.json({ error: 'Unknown run id.' }, { status: 400 });
  try {
    const [j, e, c] = await Promise.all([JOURNAL_SQL, EFFECTS_SQL, CONTEXT_SQL].map((q) => snowflake.query<Record<string, unknown>>(q, { binds: [id] })));
    return Response.json({ journal: j.rows.map(num), effects: e.rows.map(num), context: String(c.rows[0]?.AGENT_CONTEXT ?? '') });
  } catch (err) {
    console.error(err);
    return Response.json({ error: 'Could not load the run.' }, { status: 500 });
  }
}
