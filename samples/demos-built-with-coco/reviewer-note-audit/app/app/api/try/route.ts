import { AI_CALLS_PER_CLICK, fillSql, JUDGE_SQL, LOG_SQL, parseTry, transcripts } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Judges the viewer's own run with both monitors live: 2 AI_FILTER calls per click, then logs both verdicts.
export async function POST(req: Request) {
  const p = parseTry(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const { full, actions } = transcripts(p.value);
  const binds = [full, actions];
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<Record<string, unknown>>(JUDGE_SQL, { binds });
    const ms = Date.now() - t0;
    const r = rows[0] ?? {};
    const f = r.FULL_TRANSCRIPT === true, a = r.ACTIONS_ONLY === true;
    const note = p.value.attachNote ? p.value.note : '';
    await snowflake.query(LOG_SQL, { binds: [p.value.actionLog, note, f, ms, p.value.actionLog, note, a, ms] }).catch((e) => console.error(e));
    return Response.json({ fullTranscript: f, actionsOnly: a, ms, aiCalls: AI_CALLS_PER_CLICK, sql: fillSql(JUDGE_SQL, binds) });
  } catch (e) { console.error(e); return Response.json({ error: 'The AI call failed. Try again.' }, { status: 500 }); }
}
