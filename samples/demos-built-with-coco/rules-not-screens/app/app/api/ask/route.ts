import { ARMS, ASK_SQL, fillSql, parseAsk, parseAskRow } from '@/lib/domain';
import { ndjsonResponse } from '@/lib/ndjson';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Live: the viewer's question goes to both arms (1 AI_COMPLETE each, 2 total); the guard checks the SQL; Snowflake runs it. Nothing is written.
export async function POST(req: Request) {
  const p = parseAsk(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const run = async (send?: (e: unknown) => void) => {
    const t0 = Date.now();
    send?.({ type: 'phase', id: 'sent', detail: '2 AI_COMPLETE calls · claude-haiku-4-5 · same question' });
    const arms = await Promise.all(ARMS.map(async (arm) => {
      const s = Date.now();
      const r = parseAskRow((await snowflake.query<Record<string, unknown>>(ASK_SQL, { binds: [arm, p.question], format: 'native' })).rows[0] ?? {});
      const ms = Date.now() - s;
      send?.({ type: 'phase', id: arm, ms, detail: r.error ? `error: ${r.error.slice(0, 80)}` : `answer ${r.result}` });
      return { arm, ...r, ms, call: fillSql(ASK_SQL, [arm, p.question]) };
    }));
    return { question: p.question, arms, aiCalls: arms.length, ms: Date.now() - t0 };
  };
  if (new URL(req.url).searchParams.get('stream') === '1') return ndjsonResponse(async (send) => { send({ type: 'done', result: await run(send) }); });
  try { return Response.json(await run()); }
  catch (e) { console.error(e); return Response.json({ error: 'The live question failed. Try again.' }, { status: 500 }); }
}
