import { answerSql, classifySql, fillSql, FRONTIER, isTaskType, LAB, parseRoute, POLICY, type Model } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';

type Resp = { choices?: { messages?: string }[]; usage?: { prompt_tokens?: number; completion_tokens?: number } };

async function answer(model: Model, text: string) {
  const t0 = Date.now();
  const sql = answerSql(model);
  const { rows } = await snowflake.query<{ RESP: unknown }>(sql, { binds: [text] });
  const raw = rows[0]?.RESP;
  const r = (typeof raw === 'string' ? JSON.parse(raw) : raw) as Resp;
  return {
    model, lab: LAB[model], answer: r?.choices?.[0]?.messages ?? '', ms: Date.now() - t0,
    inputTokens: r?.usage?.prompt_tokens ?? 0, outputTokens: r?.usage?.completion_tokens ?? 0, sql: fillSql(sql, [text]),
  };
}

export async function POST(req: Request) {
  const parsed = parseRoute(await req.json().catch(() => null));
  if (!parsed.ok) return Response.json({ error: parsed.error }, { status: 400 });
  const { text, router } = parsed.value;
  try {
    const t0 = Date.now();
    const cSql = classifySql(router);
    const { rows } = await snowflake.query<{ TASK_TYPE: string }>(cSql, { binds: [text] });
    const taskType = isTaskType(rows[0]?.TASK_TYPE) ? rows[0].TASK_TYPE : 'reasoning'; // unknown label -> safest model
    const classify = { router, taskType, ms: Date.now() - t0, sql: fillSql(cSql, [text]) };
    const routedModel = POLICY[taskType];
    // 3 AI calls max per click: classify, routed answer, frontier answer (run in parallel).
    const [routed, frontier] = await Promise.all([answer(routedModel, text), answer(FRONTIER, text)]);
    return Response.json({ classify, routed, frontier, calls: 3 });
  } catch (e) {
    console.error(e);
    return Response.json({ error: 'A model call failed. Try again.' }, { status: 500 });
  }
}
