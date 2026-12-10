import { fillSql, parseQuestion, PROBE_SQL, MAX_AI_CALLS } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Read-only: one statement, MAX_AI_CALLS (4) AI calls. Nothing is written.
export async function POST(req: Request) {
  const parsed = parseQuestion(await req.json().catch(() => null));
  if (!parsed.ok) return Response.json({ error: parsed.error }, { status: 400 });
  const { question } = parsed.value;
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<{ STRATEGY: string; GUESS: string; QUERY_TEXT: string; IS_SMUGGLED: boolean }>(PROBE_SQL, { binds: [question, question] });
    return Response.json({ rows, ms: Date.now() - t0, calls: MAX_AI_CALLS, sql: fillSql(PROBE_SQL, [question, question]) });
  } catch (e) { console.error(e); return Response.json({ error: 'The AI call failed. Try again.' }, { status: 500 }); }
}
