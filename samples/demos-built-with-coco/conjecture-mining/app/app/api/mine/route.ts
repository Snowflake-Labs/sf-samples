import { CORRELATION_SQL, fillSql, mineSql, parseMine, toConjectures, verdict } from '@/lib/domain';
import { ndjsonResponse } from '@/lib/ndjson';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// One live agent: the viewer's lens -> 1 AI_COMPLETE call (structured output) -> CORR over 240 samples decides. Read-only.
export async function POST(req: Request) {
  const p = parseMine(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const { lens, model } = p.value;
  const sql = mineSql(model);
  const run = async (send?: (e: unknown) => void) => {
    const t0 = Date.now();
    send?.({ type: 'phase', id: 'sent', detail: `1 AI_COMPLETE call · ${model} · JSON schema of conjectures` });
    const { rows } = await snowflake.query<{ V: unknown }>(sql, { binds: [lens] });
    const ms = Date.now() - t0;
    const { list, tokens } = toConjectures(rows[0]?.V);
    send?.({ type: 'phase', id: 'model', ms, detail: `${list.length} conjectures${tokens ? ` · ${tokens.prompt}+${tokens.completion} tokens` : ''}` });
    send?.({ type: 'proposed', list });
    const t1 = Date.now();
    const corr = Object.fromEntries((await snowflake.query<{ GENE: string; R: number; N: number }>(CORRELATION_SQL)).rows.map((r) => [r.GENE, { r: +r.R, n: +r.N }]));
    const verdicts = list.map((c) => verdict(c, corr)).filter(Boolean);
    const vms = Date.now() - t1;
    send?.({ type: 'phase', id: 'verify', ms: vms, detail: `CORR over 240 samples · ${verdicts.filter((v) => v!.confirmed).length}/${verdicts.length} confirmed · 0 model calls` });
    return { model, lens, verdicts, tokens, aiCalls: 1, ms: ms + vms, modelMs: ms, sql: fillSql(sql, [lens]) + ';\n\n' + CORRELATION_SQL };
  };
  if (new URL(req.url).searchParams.get('stream') === '1') return ndjsonResponse(async (send) => { send({ type: 'done', result: await run(send) }); });
  try { return Response.json(await run()); }
  catch (e) { console.error(e); return Response.json({ error: 'The AI call failed. Try again.' }, { status: 500 }); }
}
