import { batchedSql, fillSql, parseTry, perQuestionSql, routeFor, RULES_SQL, type Decisions, type Rule } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Live decisions on the viewer's own ticket: batched = 1 AI_COMPLETE call; per-question = up to 4 AI_FILTER calls. Read-only.
export async function POST(req: Request) {
  const p = parseTry(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const { text, mode, keys } = p.value;
  const sql = mode === 'batched' ? batchedSql() : perQuestionSql(keys);
  const binds = mode === 'batched' ? [text] : keys.map(() => text);
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<Record<string, unknown>>(sql, { binds });
    const ms = Date.now() - t0;
    const r = rows[0] ?? {};
    const decisions: Decisions = mode === 'batched' ? JSON.parse(String(r.R ?? '{}')) : Object.fromEntries(keys.map((k) => [k, r[k] === true]));
    const rules = (await snowflake.query<Rule>(RULES_SQL)).rows;
    return Response.json({ mode, decisions, ...routeFor(decisions, rules), aiCalls: mode === 'batched' ? 1 : keys.length,
      tokens: mode === 'batched' ? { prompt: r.PT, completion: r.CT } : null, ms, sql: fillSql(sql, binds) });
  } catch (e) { console.error(e); return Response.json({ error: 'The AI call failed. Try again.' }, { status: 500 }); }
}
