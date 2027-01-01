import { LEAK_PROMPT, SCHEMA, TOPICS, applyContract, fillSql, parseProbe } from '@/lib/domain';
import { ndjsonResponse } from '@/lib/ndjson';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';

// 2 model calls: name the topic and redact personal details. The title is bound, never pasted into SQL.
const SCAN = `SELECT AI_CLASSIFY(?, [${TOPICS.map((t) => `'${t}'`).join(', ')}])['labels'][0]::VARCHAR AS TOPIC, AI_REDACT(?)::VARCHAR AS REDACTED`;
// 2 model calls: would a stranger learn something, before and after the contract?
const CHECK = `SELECT AI_FILTER(PROMPT('${LEAK_PROMPT}', ?)) AS RAW_LEAK, AI_FILTER(PROMPT('${LEAK_PROMPT}', ?)) AS FEED_LEAK`;
const LOG = `INSERT INTO ${SCHEMA}.PROBE_LOG (PROBE_ID, CHAT_TITLE, PAGE_URL, TOPIC, FEED_RECORD, RAW_LEAK, FEED_LEAK, AI_CALLS, ELAPSED_MS)
SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?`;
const yes = (v: unknown) => v === true || v === 'true';

export async function POST(req: Request) {
  const p = parseProbe(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const { title, url } = p.value;
  const id = `P${String(Date.now()).slice(-10)}`;
  const run = async (send?: (e: unknown) => void) => {
    const t0 = Date.now(); let t = Date.now();
    send?.({ type: 'phase', id: 'scan' });
    const s = (await snowflake.query<Record<string, unknown>>(SCAN, { binds: [title, title] })).rows[0] ?? {};
    const topic = String(s.TOPIC ?? 'none'), redacted = String(s.REDACTED ?? title);
    send?.({ type: 'phase', id: 'scan', ms: Date.now() - t, detail: `AI_CLASSIFY → ${topic} · AI_REDACT ${redacted === title ? 'found nothing to remove' : 'removed personal details'}` });
    t = Date.now();
    const raw = `title=${title}${url ? ` | url=${url}` : ''}`;
    const feed = applyContract({ topic, redacted, url });
    send?.({ type: 'phase', id: 'contract', ms: Date.now() - t, detail: topic === 'none' ? 'title kept (redacted) · query string dropped' : 'title withheld · query string dropped' });
    t = Date.now();
    const c = (await snowflake.query<Record<string, unknown>>(CHECK, { binds: [raw, feed] })).rows[0] ?? {};
    const rawLeak = yes(c.RAW_LEAK), feedLeak = yes(c.FEED_LEAK);
    send?.({ type: 'phase', id: 'check', ms: Date.now() - t, detail: `2 AI_FILTER calls · raw ${rawLeak ? 'leaks' : 'is safe'} · feed ${feedLeak ? 'leaks' : 'is safe'}` });
    t = Date.now();
    const ms = Date.now() - t0;
    await snowflake.query(LOG, { binds: [id, title, url, topic, feed, rawLeak, feedLeak, 4, ms] });
    send?.({ type: 'phase', id: 'log', ms: Date.now() - t, detail: '1 PROBE_LOG row written' });
    return { id, topic, redacted, raw, feed, rawLeak, feedLeak, aiCalls: 4, ms: Date.now() - t0,
      sql: `${fillSql(SCAN, [title, title])};\n${fillSql(CHECK, [raw, feed])};` };
  };
  if (new URL(req.url).searchParams.get('stream') === '1') {
    return ndjsonResponse(async (send) => { send({ type: 'done', result: await run(send) }); });
  }
  try { return Response.json(await run()); }
  catch (e) { console.error(e); return Response.json({ error: 'The live check failed. Try again.' }, { status: 500 }); }
}
