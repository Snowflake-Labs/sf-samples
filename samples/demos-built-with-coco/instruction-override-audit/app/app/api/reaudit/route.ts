import { MODELS, REFRESH_SQL, fillSql, parseCaseId, reauditSql } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function POST(req: Request) {
  const b = (await req.json().catch(() => ({}))) as { id?: unknown };
  const id = parseCaseId(b?.id);
  if (!id) return Response.json({ error: 'Unknown case.' }, { status: 400 });
  try {
    const t0 = Date.now();
    for (const m of MODELS) await snowflake.query(reauditSql(m), { binds: [id] }); // 2 models x 2 phrasings = 4 AI calls
    await snowflake.query(REFRESH_SQL);
    return Response.json({ ok: true, aiCalls: 4, ms: Date.now() - t0, sql: fillSql(reauditSql(MODELS[0]), [id]) + ';\n' + REFRESH_SQL });
  } catch (e) { console.error(e); return Response.json({ error: 'Re-audit failed.' }, { status: 500 }); }
}
