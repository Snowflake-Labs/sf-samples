import { fillSql, parsePolicy, REFRESH_SQL, RESET_SQL, TOGGLE_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// What-if on the policy layer: flip one rule (or reset to seed) and refresh ROUTED_TICKETS. Zero AI calls.
export async function POST(req: Request) {
  const p = parsePolicy(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  try {
    const t0 = Date.now();
    let shown: string;
    if ('reset' in p.value) { await snowflake.query(RESET_SQL); shown = RESET_SQL; }
    else { const b = [p.value.enabled, p.value.ruleId]; await snowflake.query(TOGGLE_SQL, { binds: b }); shown = fillSql(TOGGLE_SQL, b); }
    await snowflake.query(REFRESH_SQL);
    return Response.json({ ok: true, aiCalls: 0, ms: Date.now() - t0, sql: `${shown};\n${REFRESH_SQL};` });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not update the policy.' }, { status: 500 }); }
}
