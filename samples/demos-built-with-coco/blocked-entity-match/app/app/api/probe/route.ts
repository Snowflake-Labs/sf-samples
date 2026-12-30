import { EMBED_MODEL, MATCH_PROMPT, SCHEMA, fillSql, parseProbe } from '@/lib/domain';
import { ndjsonResponse } from '@/lib/ndjson';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';

// 1 model call: embed the new record and rank all 60 stored records by cosine similarity (plain SQL after the embed).
const NEIGHBOURS = `WITH NEIGHBOURS AS (SELECT AI_EMBED('${EMBED_MODEL}', ?) AS V)
SELECT r.RECORD_ID, r.NAME, r.RECORD_TEXT, VECTOR_COSINE_SIMILARITY(e.EMBEDDING, n.V) AS SIMILARITY
FROM ${SCHEMA}.RECORD_EMBEDDING e JOIN ${SCHEMA}.PARTY_RECORD r USING (RECORD_ID), NEIGHBOURS n
ORDER BY SIMILARITY DESC LIMIT 3`;
// 3 model calls: one AI_FILTER per blocked pair. Every text is bound.
const DECIDE = `SELECT ${[1, 2, 3].map((k) => `AI_FILTER(PROMPT('${MATCH_PROMPT}', ?, ?)) AS M${k}`).join(',\n  ')}`;
const LOG = `INSERT INTO ${SCHEMA}.PROBE_LOG (PROBE_ID, PROBE_TEXT, NEIGHBOUR_ID, SIMILARITY, IS_MATCH, AI_CALLS, ELAPSED_MS)
SELECT ?, ?, ?, ?, ?, ?, ?`;
type Row = Record<string, unknown>;

export async function POST(req: Request) {
  const p = parseProbe(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const { text } = p.value;
  const id = `P${String(Date.now()).slice(-10)}`;
  const run = async (send?: (e: unknown) => void) => {
    const t0 = Date.now(); let t = Date.now();
    send?.({ type: 'phase', id: 'embed' });
    const nb = (await snowflake.query<Row>(NEIGHBOURS, { binds: [text] })).rows
      .map((r) => ({ id: String(r.RECORD_ID), name: String(r.NAME), text: String(r.RECORD_TEXT), similarity: Number(r.SIMILARITY) }));
    if (nb.length < 3) throw new Error('No stored embeddings to compare against.');
    send?.({ type: 'phase', id: 'embed', ms: Date.now() - t, detail: `1 AI_EMBED call · 60 records ranked in SQL · kept ${nb.map((n) => n.id).join(', ')}` });
    send?.({ type: 'neighbours', neighbours: nb });
    t = Date.now();
    const d = (await snowflake.query<Row>(DECIDE, { binds: nb.flatMap((n) => [text, n.text]) })).rows[0] ?? {};
    const neighbours = nb.map((n, k) => ({ ...n, isMatch: d[`M${k + 1}`] === true || d[`M${k + 1}`] === 'true' }));
    const yes = neighbours.filter((n) => n.isMatch).length;
    send?.({ type: 'phase', id: 'decide', ms: Date.now() - t, detail: `3 AI_FILTER calls · ${yes === 0 ? 'no match' : `${yes} match${yes > 1 ? 'es' : ''}`}` });
    t = Date.now();
    const ms = Date.now() - t0;
    for (const n of neighbours) await snowflake.query(LOG, { binds: [id, text, n.id, n.similarity, n.isMatch, 4, ms] });
    send?.({ type: 'phase', id: 'log', ms: Date.now() - t, detail: '3 PROBE_LOG rows written' });
    return { id, neighbours, aiCalls: 4, ms: Date.now() - t0,
      sql: `${fillSql(NEIGHBOURS, [text])};\n${fillSql(DECIDE, nb.flatMap((n) => [text, n.text]))};` };
  };
  if (new URL(req.url).searchParams.get('stream') === '1') {
    return ndjsonResponse(async (send) => { send({ type: 'done', result: await run(send) }); });
  }
  try { return Response.json(await run()); }
  catch (e) { console.error(e); return Response.json({ error: 'The live probe failed. Try again.' }, { status: 500 }); }
}
