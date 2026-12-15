import { snowflake } from '@/lib/snowflake';
import { clampItemId, SCHEMA } from '@/lib/team';
export const dynamic = 'force-dynamic';
const SQL = `SELECT w.item_id, w.invoice_text, w.expected_total, a.answer, a.latency_ms, a.passed
FROM ${SCHEMA}.WORK_ITEM w JOIN ${SCHEMA}.AGENT_ATTEMPT a ON a.item_id = w.item_id
WHERE a.run_id = (SELECT MAX(run_id) FROM ${SCHEMA}.AGENT_ATTEMPT) AND w.item_id = ?`;
export async function GET(req: Request) {
  const id = clampItemId(new URL(req.url).searchParams.get('id'));
  if (id === null) return Response.json({ error: 'Unknown work item.' }, { status: 400 });
  try {
    const { rows } = await snowflake.query(SQL, { binds: [id] });
    return Response.json({ item: rows[0] ?? null, sql: SQL.replace('?', String(id)) });
  } catch (e) {
    console.error(e);
    return Response.json({ error: 'Could not load that item.' }, { status: 500 });
  }
}
