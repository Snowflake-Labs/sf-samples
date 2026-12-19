import { CLASSIFY_SQL, fillSql, parseClassify, RETRYABLE_SQL } from '@/lib/domain';
import { ndjsonResponse } from '@/lib/ndjson';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Live: 1 AI_CLASSIFY call on the viewer's error text (bound), then a plain lookup decides retry or stop.
// ?stream=1 streams each real phase as NDJSON; otherwise one JSON reply.
export async function POST(req: Request) {
  const p = parseClassify(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const run = async (send?: (e: unknown) => void) => {
    const t0 = Date.now();
    send?.({ type: 'phase', id: 'sent', detail: '1 AI_CLASSIFY call · 5 labels' });
    const { rows } = await snowflake.query<{ CAUSE: string }>(CLASSIFY_SQL, { binds: [p.value.text] });
    const cause = rows[0]?.CAUSE ?? 'unknown';
    const ms = Date.now() - t0;
    send?.({ type: 'phase', id: 'model', ms, detail: `label: ${cause}` });
    const t1 = Date.now();
    const r = await snowflake.query<{ RETRYABLE: boolean }>(RETRYABLE_SQL, { binds: [cause] });
    const retryable = r.rows[0]?.RETRYABLE === true;
    send?.({ type: 'phase', id: 'policy', ms: Date.now() - t1, detail: `CAUSE_POLICY → ${retryable ? 'retry' : 'stop, do not retry'} · 0 model calls` });
    return { cause, retryable, aiCalls: 1, ms: Date.now() - t0, sql: fillSql(CLASSIFY_SQL, [p.value.text]) };
  };
  if (new URL(req.url).searchParams.get('stream') === '1') return ndjsonResponse(async (send) => { send({ type: 'done', result: await run(send) }); });
  try { return Response.json(await run()); }
  catch (e) { console.error(e); return Response.json({ error: 'The AI call failed. Try again.' }, { status: 500 }); }
}
