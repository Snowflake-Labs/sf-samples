import { CLASSIFY_SQL, MODEL, SCHEMA, fillSql, num, parseLive } from '@/lib/domain';
import { ndjsonResponse } from '@/lib/ndjson';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';

const INSERT_TASK = `INSERT INTO ${SCHEMA}.AGENT_TASK (TASK_ID, CUSTOMER_ID, REQUEST) SELECT ?, ?, ?`;
const RUN = `CALL ${SCHEMA}.RUN_TASK(?, ?, 'live')`;
const REPLY = `SELECT AI_COMPLETE('${MODEL}', CONCAT('You are a customer-service agent for an outdoor retailer. Reply to the request in at most 2 sentences, using only the customer data given. If a field you would need is missing, say you cannot see it. Request: ', ?, ' Customer data: ', ?), OBJECT_CONSTRUCT('temperature', 0, 'max_tokens', 120)) AS REPLY`;
const LOGGED = `SELECT DECISION, FIELDS_READ, PERSONAL_FIELDS_READ, RESULT::VARIANT AS RESULT FROM ${SCHEMA}.EXECUTION_LOG WHERE TASK_ID = ? AND MODE = ? AND RUN_LABEL = 'live'`;
type Out = { decision: string; fields_read: number; personal_fields_read: number; result: Record<string, unknown> | null };
// CALL RUN_TASK writes the log row; read it back so the reply is exactly what was logged
const runTask = async (taskId: string, mode: string): Promise<Out> => {
  await snowflake.query(RUN, { binds: [taskId, mode], format: 'native' });
  const r = num((await snowflake.query<Record<string, unknown>>(LOGGED, { binds: [taskId, mode] })).rows[0] ?? {});
  return { decision: String(r.DECISION), fields_read: Number(r.FIELDS_READ), personal_fields_read: Number(r.PERSONAL_FIELDS_READ), result: (r.RESULT as Record<string, unknown>) ?? null };
};

// Live task on the viewer's own request: AI_CLASSIFY labels its purpose (1 call), RUN_TASK reads the customer both ways,
// and AI_COMPLETE drafts a reply from the permitted fields only (1 call, skipped when denied). At most 2 model calls per click.
export async function POST(req: Request) {
  const p = parseLive(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const { text, customerId } = p.value;
  const taskId = `L${String(Date.now()).slice(-10)}`;
  const run = async (send?: (e: unknown) => void) => {
    const t0 = Date.now();
    let t = Date.now();
    send?.({ type: 'phase', id: 'classify' });
    await snowflake.query(INSERT_TASK, { binds: [taskId, customerId, text] });
    await snowflake.query(CLASSIFY_SQL, { binds: [taskId] });
    const lab = await snowflake.query<Record<string, unknown>>(`SELECT PURPOSE FROM ${SCHEMA}.AGENT_TASK WHERE TASK_ID = ?`, { binds: [taskId] });
    const purpose = String(lab.rows[0]?.PURPOSE ?? '');
    send?.({ type: 'phase', id: 'classify', ms: Date.now() - t, detail: `purpose: ${purpose} · 1 AI_CLASSIFY call` });
    t = Date.now();
    const rg = await runTask(taskId, 'ROLE_GRANT');
    const pm = await runTask(taskId, 'PERMIT');
    send?.({ type: 'phase', id: 'permit', ms: Date.now() - t, detail: `role grant: ${rg.fields_read} fields · permit: ${pm.decision}, ${pm.fields_read} fields · 2 log rows` });
    t = Date.now();
    let reply = '', aiCalls = 1;
    if (pm.decision === 'ALLOWED') {
      const r = await snowflake.query<Record<string, unknown>>(REPLY, { binds: [text, JSON.stringify(pm.result)] });
      reply = String(num(r.rows[0] ?? {}).REPLY ?? '').replace(/^"|"$/g, '').replace(/\\n/g, ' ');
      aiCalls = 2;
      send?.({ type: 'phase', id: 'reply', ms: Date.now() - t, detail: `${MODEL} saw ${pm.fields_read} fields · 1 AI_COMPLETE call` });
    } else {
      reply = pm.decision === 'DENIED_ROW' ? 'Not sent: this customer has not opted in to marketing.' : 'Not run: no permit covers this purpose. The request is logged for a person to review.';
      send?.({ type: 'phase', id: 'reply', ms: Date.now() - t, detail: 'no model call: the permit denied the read' });
    }
    return { taskId, customerId, purpose, roleGrant: rg, permit: pm, reply, aiCalls, ms: Date.now() - t0,
      sql: [fillSql(INSERT_TASK, [taskId, customerId, text]), fillSql(CLASSIFY_SQL, [taskId]), fillSql(RUN, [taskId, 'ROLE_GRANT']), fillSql(RUN, [taskId, 'PERMIT'])].join(';\n') + ';' };
  };
  if (new URL(req.url).searchParams.get('stream') === '1') {
    return ndjsonResponse(async (send) => { send({ type: 'done', result: await run(send) }); });
  }
  try { return Response.json(await run()); }
  catch (e) { console.error(e); return Response.json({ error: 'The live task failed. Try again.' }, { status: 500 }); }
}
