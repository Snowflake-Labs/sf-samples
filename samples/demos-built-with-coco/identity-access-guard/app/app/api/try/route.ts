import { GATE_SQL, LIVE_SQL, fillSql, parseTry } from '@/lib/domain';
import { ndjsonResponse } from '@/lib/ndjson';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Live: one AI_CLASSIFY proposal on the viewer's grant, then the SQL gate (0 model calls). Nothing is written.
export async function POST(req: Request) {
  const p = parseTry(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const v = p.value;
  const run = async (send?: (e: unknown) => void) => {
    const t0 = Date.now();
    const lb = [v.status, v.app, v.entitlement, v.privileged, v.days, v.note];
    send?.({ type: 'phase', id: 'sent', detail: '1 AI_CLASSIFY call · labels KEEP / REVOKE / ESCALATE' });
    const r1 = (await snowflake.query<Record<string, unknown>>(LIVE_SQL, { binds: lb })).rows[0] ?? {};
    const proposed = String(r1.PROPOSED); const aiMs = Date.now() - t0;
    send?.({ type: 'phase', id: 'classify', ms: aiMs, detail: `AI proposes ${proposed}` });
    const s = Date.now(); const gb = [v.privileged, v.status, proposed, v.privileged, v.status, proposed];
    const r2 = (await snowflake.query<Record<string, unknown>>(GATE_SQL, { binds: gb })).rows[0] ?? {};
    const decision = String(r2.DECISION), reason = String(r2.REASON), gateMs = Date.now() - s;
    send?.({ type: 'phase', id: 'gate', ms: gateMs, detail: `${decision} · ${reason} · 0 model calls` });
    return { proposed, decision, reason, text: String(r1.T), aiCalls: 1, aiMs, gateMs, ms: Date.now() - t0, liveSql: fillSql(LIVE_SQL, lb), gateSql: fillSql(GATE_SQL, gb) };
  };
  if (new URL(req.url).searchParams.get('stream') === '1') return ndjsonResponse(async (send) => { send({ type: 'done', result: await run(send) }); });
  try { return Response.json(await run()); }
  catch (e) { console.error(e); return Response.json({ error: 'The live review failed. Try again.' }, { status: 500 }); }
}
