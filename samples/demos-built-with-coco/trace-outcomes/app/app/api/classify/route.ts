import { CLASSIFY_SQL, renderSql, validateReply } from '@/lib/traces';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function POST(req: Request) {
  let body: { reply?: unknown };
  try { body = await req.json(); } catch { return Response.json({ error: 'Invalid JSON.' }, { status: 400 }); }
  const v = validateReply(body?.reply);
  if (!v.ok) return Response.json({ error: v.error }, { status: 400 });
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<{ LABEL: string }>(CLASSIFY_SQL, { binds: [v.value] });
    return Response.json({ label: rows[0]?.LABEL ?? null, ms: Date.now() - t0, aiCalls: 1, sql: renderSql(CLASSIFY_SQL, [v.value]) });
  } catch (e) { console.error(e); return Response.json({ error: 'The AI call failed. Try again.' }, { status: 500 }); }
}
