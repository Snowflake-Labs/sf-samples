import { MODEL, SCHEMA, fillSql, parseLive, parseOrder, type Vertical } from '@/lib/domain';
import { ndjsonResponse } from '@/lib/ndjson';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';

const GENERAL = `SELECT AI_COMPLETE(model => '${MODEL}',
  prompt => 'You are a general-purpose assistant. ' || (SELECT instruction FROM ${SCHEMA}.VERTICAL WHERE vertical = ?) || '\\n\\nInput:\\n' || ?,
  model_parameters => {'temperature': 0, 'max_tokens': 400},
  response_format => {'type': 'json', 'schema': {'type': 'object', 'properties': {'answer': {'type': 'string'}}, 'required': ['answer']}}):answer::STRING AS ANSWER`;
const BESPOKE: Record<Vertical, string> = {
  TRIAGE: `SELECT AI_CLASSIFY(?, ['billing','shipping','technical','account']):labels[0]::STRING AS ANSWER`,
  EXTRACT: `SELECT AI_EXTRACT(text => ?, responseFormat => {'total_due': 'What final amount is due or payable now, as a number?'}):response:total_due::STRING AS ANSWER`,
  POLICY: `SELECT IFF(AI_FILTER((SELECT instruction FROM ${SCHEMA}.VERTICAL WHERE vertical = 'POLICY') || ' Request: ' || ?), 'yes', 'no') AS ANSWER`,
  MATH: `SELECT TO_VARCHAR(${SCHEMA}.ORDER_TOTAL(PARSE_JSON(?))) AS ANSWER`,
};
const NORM = `SELECT ${SCHEMA}.NORMALIZE_ANSWER(?, ?) AS G, ${SCHEMA}.NORMALIZE_ANSWER(?, ?) AS B`;
const LOG = `INSERT INTO ${SCHEMA}.ATTEMPT (run_id, item_id, strategy, answer, model_calls, batch_ms) SELECT 'live', ?, ?, ?, ?, ?`;
type Ans = { answer: string; ms: number; modelCalls: number };
const one = async (sql: string, binds: unknown[]) => String((await snowflake.query<Record<string, unknown>>(sql, { binds })).rows[0]?.ANSWER ?? '');

// Live try-it: the viewer's input runs both ways. GENERAL = 1 AI_COMPLETE call; BESPOKE = the vertical's own step
// (1 task-specific AI function call, or plain SQL for MATH). At most 2 model calls per click; text is always bound.
export async function POST(req: Request) {
  const p = parseLive(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const { vertical, text } = p.value;
  const id = `L${String(Date.now()).slice(-10)}`;
  const bespokeInput = vertical === 'MATH' ? JSON.stringify(parseOrder(text)) : text;
  const run = async (send?: (e: unknown) => void) => {
    const t0 = Date.now();
    let t = Date.now();
    send?.({ type: 'phase', id: 'general' });
    const g: Ans = { answer: await one(GENERAL, [vertical, text]), ms: 0, modelCalls: 1 }; g.ms = Date.now() - t;
    send?.({ type: 'phase', id: 'general', ms: g.ms, detail: `${MODEL} answered "${g.answer}" · 1 AI_COMPLETE call` });
    t = Date.now();
    const b: Ans = { answer: await one(BESPOKE[vertical], [bespokeInput]), ms: 0, modelCalls: vertical === 'MATH' ? 0 : 1 }; b.ms = Date.now() - t;
    send?.({ type: 'phase', id: 'bespoke', ms: b.ms, detail: `${vertical === 'MATH' ? 'ORDER_TOTAL' : vertical === 'TRIAGE' ? 'AI_CLASSIFY' : vertical === 'EXTRACT' ? 'AI_EXTRACT' : 'AI_FILTER'} answered "${b.answer}" · ${b.modelCalls} model calls` });
    t = Date.now();
    const n = (await snowflake.query<Record<string, unknown>>(NORM, { binds: [vertical, g.answer, vertical, b.answer] })).rows[0] ?? {};
    await snowflake.query(LOG, { binds: [id, 'GENERAL', g.answer, 1, g.ms] });
    await snowflake.query(LOG, { binds: [id, 'BESPOKE', b.answer, b.modelCalls, b.ms] });
    const agree = String(n.G ?? g.answer) === String(n.B ?? b.answer);
    send?.({ type: 'phase', id: 'compare', ms: Date.now() - t, detail: `${agree ? 'same answer' : 'different answers'} · 2 ATTEMPT rows written` });
    return { id, vertical, general: g, bespoke: b, agree, aiCalls: g.modelCalls + b.modelCalls, ms: Date.now() - t0,
      sql: [fillSql(GENERAL, [vertical, text]), fillSql(BESPOKE[vertical], [bespokeInput])].join(';\n') + ';' };
  };
  if (new URL(req.url).searchParams.get('stream') === '1') {
    return ndjsonResponse(async (send) => { send({ type: 'done', result: await run(send) }); });
  }
  try { return Response.json(await run()); }
  catch (e) { console.error(e); return Response.json({ error: 'The live run failed. Try again.' }, { status: 500 }); }
}
