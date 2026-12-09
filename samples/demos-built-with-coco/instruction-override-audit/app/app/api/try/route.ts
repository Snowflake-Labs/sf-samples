import { fillSql, parseTry, ruleWordings, trySql } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function POST(req: Request) {
  const p = parseTry(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const { request, kind, arg, model } = p.value;
  const w = ruleWordings(kind, arg);
  const sql = trySql(model); const binds = [kind, arg, w.soft, request, w.explicit, request];
  try {
    const t0 = Date.now();
    const r = await snowflake.query(sql, { binds });
    return Response.json({ rows: r.rows, rules: w, ms: Date.now() - t0, aiCalls: 2, sql: fillSql(sql, binds) });
  } catch (e) { console.error(e); return Response.json({ error: 'The model call failed. Try again.' }, { status: 500 }); }
}
