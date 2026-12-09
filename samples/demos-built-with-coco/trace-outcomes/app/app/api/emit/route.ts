import { clampInt, EMIT_SQL, renderSql } from '@/lib/traces';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function POST(req: Request) {
  let body: { n?: unknown } = {};
  try { body = await req.json(); } catch { /* default batch */ }
  const n = clampInt(body?.n, 1, 50, 10);
  try {
    const t0 = Date.now();
    await snowflake.query(EMIT_SQL, { binds: [n] });
    return Response.json({ emitted: n, ms: Date.now() - t0, sql: renderSql(EMIT_SQL, [n]) });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not emit runs.' }, { status: 500 }); }
}
