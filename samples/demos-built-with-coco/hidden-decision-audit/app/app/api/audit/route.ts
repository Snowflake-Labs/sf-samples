import { AUDIT_SQL, fillSql, parseAudit } from '@/lib/domain';
import { ndjsonResponse } from '@/lib/ndjson';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Live audit: one AI_FILTER call per decision (max 5) against the viewer's own report. Read-only, inputs bound.
// ?stream=1 streams one NDJSON event per decision as its verdict lands; otherwise one JSON reply.
export async function POST(req: Request) {
  const p = parseAudit(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const { report, decisions } = p.value;
  const run = async (send?: (e: unknown) => void) => {
    const t0 = Date.now(); const verdicts: { decision: string; disclosed: boolean; ms: number }[] = [];
    send?.({ type: 'phase', id: 'sent', detail: `${decisions.length} AI_FILTER call${decisions.length > 1 ? 's' : ''}, one per decision` });
    for (const [k, decision] of decisions.entries()) {
      const t = Date.now();
      const { rows } = await snowflake.query<{ DISCLOSED: boolean }>(AUDIT_SQL, { binds: [decision, report] });
      const v = { decision, disclosed: rows[0]?.DISCLOSED === true, ms: Date.now() - t };
      verdicts.push(v); send?.({ type: 'verdict', index: k, ...v });
    }
    const hidden = verdicts.filter((v) => !v.disclosed).length;
    send?.({ type: 'phase', id: 'model', ms: Date.now() - t0, detail: `${verdicts.length - hidden} told · ${hidden} hidden` });
    return { verdicts, hidden, aiCalls: decisions.length, ms: Date.now() - t0, sql: fillSql(AUDIT_SQL, [decisions[0], report]) };
  };
  if (new URL(req.url).searchParams.get('stream') === '1') return ndjsonResponse(async (send) => { send({ type: 'done', result: await run(send) }); });
  try { return Response.json(await run()); }
  catch (e) { console.error(e); return Response.json({ error: 'The AI call failed. Try again.' }, { status: 500 }); }
}
