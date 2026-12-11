import { fillSql, parseRule, RESET_RULE_SQL, SET_RULE_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Change the revenue rule once (demo table REVENUE_RULE only), or reset it to seed values.
export async function POST(req: Request) {
  const parsed = parseRule(await req.json().catch(() => null));
  if (!parsed.ok) return Response.json({ error: parsed.error }, { status: 400 });
  try {
    if ('reset' in parsed.value) { await snowflake.query(RESET_RULE_SQL); return Response.json({ ok: true, sql: RESET_RULE_SQL }); }
    const { status, counts } = parsed.value;
    await snowflake.query(SET_RULE_SQL, { binds: [counts, status] });
    return Response.json({ ok: true, sql: fillSql(SET_RULE_SQL, [counts, status]) });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not update the revenue rule.' }, { status: 500 }); }
}
