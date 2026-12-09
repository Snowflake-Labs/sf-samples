import { attemptSql, fillSql, parseTry, PROMPT_PREFIX, SCHEMA } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';

export async function POST(req: Request) {
  const parsed = parseTry(await req.json().catch(() => null));
  if (!parsed.ok) return Response.json({ error: parsed.error }, { status: 400 });
  const { model, tries } = parsed.value;
  let snippet = parsed.value.snippet ?? '';
  let expected = parsed.value.expected ?? '';
  try {
    if (parsed.value.taskId) {
      const { rows } = await snowflake.query<{ SNIPPET: string; EXPECTED_OUTPUT: string }>(
        `SELECT SNIPPET, EXPECTED_OUTPUT FROM ${SCHEMA}.CODING_TASK WHERE TASK_ID = ?`, { binds: [parsed.value.taskId] });
      if (!rows[0]) return Response.json({ error: 'Unknown task.' }, { status: 400 });
      snippet = rows[0].SNIPPET; expected = rows[0].EXPECTED_OUTPUT;
    }
    const sql = attemptSql(model);
    const attempts = [];
    let calls = 0;
    for (let n = 1; n <= tries; n++) {
      const t0 = Date.now();
      const { rows } = await snowflake.query<{ RESP: unknown }>(sql, { binds: [PROMPT_PREFIX, String(n), snippet] });
      calls++;
      const resp = (typeof rows[0]?.RESP === 'string' ? JSON.parse(rows[0].RESP as string) : rows[0]?.RESP) as
        { choices?: { messages?: string }[]; usage?: { total_tokens?: number } };
      const raw = resp?.choices?.[0]?.messages ?? '';
      const { rows: g } = await snowflake.query<{ ANSWER: string; OK: boolean }>(
        `SELECT ${SCHEMA}.NORMALIZE_ANSWER(?) AS ANSWER, ${SCHEMA}.NORMALIZE_ANSWER(?) = ? AS OK`, { binds: [raw, raw, expected] });
      attempts.push({ n, answer: g[0]?.ANSWER ?? raw, correct: Boolean(g[0]?.OK), tokens: resp?.usage?.total_tokens ?? 0, ms: Date.now() - t0 });
      if (g[0]?.OK) break; // stop at the first success: retries only spend tokens until they work
    }
    return Response.json({ model, expected, attempts, calls, sql: fillSql(sql, [PROMPT_PREFIX, '1', snippet]) });
  } catch (e) {
    console.error(e);
    return Response.json({ error: 'The model call failed. Try again.' }, { status: 500 });
  }
}
