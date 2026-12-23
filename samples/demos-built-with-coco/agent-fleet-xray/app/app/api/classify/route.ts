import { CLASSIFY_SQL, LANES } from '@/lib/domain';
import { ndjsonResponse } from '@/lib/ndjson';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';

// Live: label a new ensemble's job description with AI_CLASSIFY (one real call).
// With ?stream=1 the real phases stream as NDJSON; without it, a plain JSON reply (for tests).
export async function POST(req: Request) {
  const { description } = (await req.json().catch(() => ({}))) as { description?: string };
  const text = (description ?? '').trim().slice(0, 600);
  if (!text) return Response.json({ error: 'Describe what the ensemble does.' }, { status: 400 });

  const run = async (send?: (e: unknown) => void) => {
    const t0 = Date.now();
    send?.({ type: 'phase', id: 'sent', ms: 0, detail: 'AI_CLASSIFY with 4 lanes' });
    const { rows } = await snowflake.query(CLASSIFY_SQL, { binds: [text] });
    const ms = Date.now() - t0;
    const lane = String((rows[0] as { LANE?: string })?.LANE ?? '');
    send?.({ type: 'phase', id: 'model', ms, detail: lane });
    return { lane, ms, known: (LANES as readonly string[]).includes(lane), sql: CLASSIFY_SQL, modelCalls: 1 };
  };

  if (new URL(req.url).searchParams.get('stream') !== '1') {
    try { return Response.json(await run()); }
    catch (e) { console.error(e); return Response.json({ error: e instanceof Error ? e.message : 'AI_CLASSIFY failed.' }, { status: 500 }); }
  }
  return ndjsonResponse(async (send) => { const r = await run(send); send({ type: 'done', result: r }); });
}
