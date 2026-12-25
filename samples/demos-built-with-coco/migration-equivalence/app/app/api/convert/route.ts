import { CONVERT_SQL, MODEL, fillSql, parseConvert, parseVerdict } from '@/lib/domain';
import { ndjsonResponse } from '@/lib/ndjson';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Live: convert one allow-listed routine (1 AI_COMPLETE call) and run the equivalence check. Nothing is written.
export async function POST(req: Request) {
  const p = parseConvert(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const run = async (send?: (e: unknown) => void) => {
    send?.({ type: 'phase', id: 'sent', detail: `1 AI_COMPLETE call · ${MODEL} · ${p.strategy} prompt` });
    const t0 = Date.now();
    const v = parseVerdict((await snowflake.query<Record<string, unknown>>(CONVERT_SQL, { binds: [p.routine, p.strategy], format: 'native' })).rows[0] ?? {});
    send?.({ type: 'phase', id: 'ai', ms: v.aiMs, detail: v.sql ? `${v.sql.length} chars of Snowflake SQL` : 'no SQL returned' });
    send?.({ type: 'phase', id: 'check', ms: Math.max(0, v.totalMs - v.aiMs), detail: v.error ? v.error.slice(0, 90) : `${v.convRows} vs ${v.refRows} rows · ${v.diffRows} diff rows` });
    return { routine: p.routine, strategy: p.strategy, ...v, aiCalls: 1, ms: Date.now() - t0, call: fillSql(CONVERT_SQL, [p.routine, p.strategy]) };
  };
  if (new URL(req.url).searchParams.get('stream') === '1') return ndjsonResponse(async (send) => { send({ type: 'done', result: await run(send) }); });
  try { return Response.json(await run()); }
  catch (e) { console.error(e); return Response.json({ error: 'The live conversion failed. Try again.' }, { status: 500 }); }
}
