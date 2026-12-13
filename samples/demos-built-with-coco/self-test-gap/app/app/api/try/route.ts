import { decide, fillSql, parseTry, trySql, type Verdict } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
type Row = { CODE: string | null; SELF_TESTS: string | null; SELF_VERDICT: string; HIDDEN_VERDICT: string };
// Live attempt: exactly one AI_COMPLETE call, then RUN_TESTS on the builder's tests and on the hidden key. Read-only.
export async function POST(req: Request) {
  const p = parseTry(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const { taskId, model, spec } = p.value;
  const sql = trySql(model);
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<Row>(sql, { binds: [spec, taskId] });
    const r = rows[0];
    if (!r) return Response.json({ error: 'Unknown task.' }, { status: 404 });
    const self = JSON.parse(r.SELF_VERDICT) as Verdict; const hidden = JSON.parse(r.HIDDEN_VERDICT) as Verdict;
    return Response.json({ code: r.CODE, selfTests: JSON.parse(r.SELF_TESTS ?? '[]'), self, hidden, ...decide(self, hidden),
      ms: Date.now() - t0, aiCalls: 1, sql: fillSql(sql, [spec, taskId]) });
  } catch (e) { console.error(e); return Response.json({ error: 'The builder call failed. Try again.' }, { status: 500 }); }
}
