import { CHECK_SQL, fillSql, parseCheck, proposeSql, type Model } from '@/lib/domain';
import { ndjsonResponse } from '@/lib/ndjson';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Live: each picked model (max 2 AI_COMPLETE calls) proposes a rewrite of one stored query, then CHECK_PAIR verifies it.
// Nothing is written. ?stream=1 streams each real phase as NDJSON; otherwise one JSON reply.
type Result = { model: Model; rewrite: string; claim: boolean; reason: string; verdict: Record<string, unknown>; aiMs: number; verifyMs: number; sql: string };
export async function POST(req: Request) {
  const p = parseCheck(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const { queryId, models } = p.value;
  const run = async (send?: (e: unknown) => void) => {
    const t0 = Date.now();
    send?.({ type: 'phase', id: 'sent', detail: `${models.length} AI_COMPLETE call${models.length > 1 ? 's' : ''} · JSON schema {rewrite_sql, claims_equivalent, reason}` });
    const proposals = await Promise.all(models.map(async (m) => {
      const s = Date.now();
      const { rows } = await snowflake.query<Record<string, unknown>>(proposeSql(m), { binds: [queryId] });
      const raw = rows[0]?.R; const r = (typeof raw === 'string' ? JSON.parse(raw) : raw) as { rewrite_sql: string; claims_equivalent: boolean; reason: string };
      return { m, r, original: String(rows[0]?.O ?? ''), ms: Date.now() - s };
    }));
    send?.({ type: 'phase', id: 'model', ms: Date.now() - t0, detail: proposals.map((x) => `${x.m}: ${x.r.claims_equivalent ? 'claims same' : 'not sure'}`).join(' · ') });
    const t1 = Date.now();
    const results: Result[] = [];
    for (const x of proposals) {
      const rewrite = String(x.r.rewrite_sql ?? '').trim().replace(/;+\s*$/, '');
      const s = Date.now();
      const { rows } = await snowflake.query<Record<string, unknown>>(CHECK_SQL, { binds: [x.original, rewrite], format: 'native' });
      const v0 = Object.values(rows[0] ?? {})[0]; const verdict = (typeof v0 === 'string' ? JSON.parse(v0) : v0) as Record<string, unknown>;
      results.push({ model: x.m, rewrite, claim: !!x.r.claims_equivalent, reason: String(x.r.reason ?? ''), verdict, aiMs: x.ms, verifyMs: Date.now() - s, sql: fillSql(CHECK_SQL, ['<original from ORIGINAL_QUERIES>', rewrite]) });
    }
    send?.({ type: 'phase', id: 'verify', ms: Date.now() - t1, detail: results.map((r) => `${r.model}: ${String(r.verdict.status)}`).join(' · ') + ' · 0 model calls' });
    return { queryId, aiCalls: models.length, ms: Date.now() - t0, results, proposeSql: fillSql(proposeSql(models[0]), [queryId]) };
  };
  if (new URL(req.url).searchParams.get('stream') === '1') return ndjsonResponse(async (send) => { send({ type: 'done', result: await run(send) }); });
  try { return Response.json(await run()); }
  catch (e) { console.error(e); return Response.json({ error: 'The live check failed. Try again.' }, { status: 500 }); }
}
