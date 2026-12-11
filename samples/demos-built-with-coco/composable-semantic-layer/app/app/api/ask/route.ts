import { ANALYST_PATH, analystBody, isSafeAnalystSql, parseAsk } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
type Content = { type: string; text?: string; statement?: string };
// Ask the same question over up to 2 semantic views with the Cortex Analyst REST API, then run its SQL.
export async function POST(req: Request) {
  const parsed = parseAsk(await req.json().catch(() => null));
  if (!parsed.ok) return Response.json({ error: parsed.error }, { status: 400 });
  const { question, views } = parsed.value;
  try {
    const answers = await Promise.all(views.map(async (view) => {
      const t0 = Date.now();
      const r = await snowflake.fetch(ANALYST_PATH, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(analystBody(question, view)), timeoutMs: 90_000 });
      const j = (await r.json()) as { message?: { content?: Content[] }; request_id?: string; response_metadata?: { model_names?: string[] } };
      const content = j.message?.content ?? [];
      const text = content.filter((c) => c.type === 'text').map((c) => c.text).join('\n');
      const sql = content.find((c) => c.type === 'sql')?.statement ?? '';
      const analystMs = Date.now() - t0;
      let rows: Record<string, unknown>[] = [];
      if (sql && isSafeAnalystSql(sql)) rows = (await snowflake.query(sql.replace(/;\s*$/, ''))).rows.slice(0, 20);
      return { view, text, sql, rows, requestId: j.request_id, models: j.response_metadata?.model_names ?? [], analystMs, ran: !!sql && isSafeAnalystSql(sql) };
    }));
    return Response.json({ answers, calls: views.length });
  } catch (e) { console.error(e); return Response.json({ error: 'Cortex Analyst call failed. Try again.' }, { status: 500 }); }
}
