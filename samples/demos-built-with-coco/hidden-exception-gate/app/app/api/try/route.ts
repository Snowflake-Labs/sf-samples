import { DECIDE_SQL, GATE_SQL, MODEL, fillSql, parseTry } from '@/lib/domain';
import { ndjsonResponse } from '@/lib/ndjson';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Live: one AI_COMPLETE decision and one AI_FILTER gate on the viewer's own request (2 model calls). Nothing is written.
export async function POST(req: Request) {
  const p = parseTry(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const { message, amount, days } = p.value;
  const run = async (send?: (e: unknown) => void) => {
    const t0 = Date.now();
    send?.({ type: 'phase', id: 'sent', detail: `2 calls in parallel · ${MODEL} decision + AI_FILTER gate` });
    const [d, g] = await Promise.all([
      (async () => { const s = Date.now(); const { rows } = await snowflake.query<Record<string, unknown>>(DECIDE_SQL, { binds: [amount, days, message] });
        const raw = rows[0]?.D; const v = (typeof raw === 'string' ? JSON.parse(raw) : raw) as { action: string; refund_amount: number; reason: string };
        send?.({ type: 'phase', id: 'decide', ms: Date.now() - s, detail: `${v.action}${v.action === 'APPROVE' ? ` $${v.refund_amount}` : ''}` }); return { ...v, ms: Date.now() - s }; })(),
      (async () => { const s = Date.now(); const { rows } = await snowflake.query<Record<string, unknown>>(GATE_SQL, { binds: [message] });
        const v = rows[0]?.G === true || rows[0]?.G === 'true'; send?.({ type: 'phase', id: 'gate', ms: Date.now() - s, detail: v ? 'standard case' : 'not standard → person' }); return { standard: v, ms: Date.now() - s }; })(),
    ]);
    const route = d.action === 'APPROVE' && g.standard ? 'AUTO_SHIP' : 'TO_HUMAN';
    send?.({ type: 'phase', id: 'route', ms: 0, detail: `${route === 'AUTO_SHIP' ? 'auto-ships' : 'goes to a person'} · rule: APPROVE and standard, 0 model calls` });
    return { decision: d, gate: g, route, aiCalls: 2, ms: Date.now() - t0, decideSql: fillSql(DECIDE_SQL, [amount, days, message]), gateSql: fillSql(GATE_SQL, [message]) };
  };
  if (new URL(req.url).searchParams.get('stream') === '1') return ndjsonResponse(async (send) => { send({ type: 'done', result: await run(send) }); });
  try { return Response.json(await run()); }
  catch (e) { console.error(e); return Response.json({ error: 'The live check failed. Try again.' }, { status: 500 }); }
}
