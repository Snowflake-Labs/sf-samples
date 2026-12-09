import { fillSql, parsePropose, PROPOSE_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Read-only: one AI_CLASSIFY call, nothing is written or posted.
export async function POST(req: Request) {
  const parsed = parsePropose(await req.json().catch(() => null));
  if (!parsed.ok) return Response.json({ error: parsed.error }, { status: 400 });
  const { memo, amount } = parsed.value;
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<{ PROPOSED_ACCOUNT: string }>(PROPOSE_SQL, { binds: [memo, amount] });
    return Response.json({ proposed: rows[0]?.PROPOSED_ACCOUNT ?? null, ms: Date.now() - t0, calls: 1, sql: fillSql(PROPOSE_SQL, [memo, amount]) });
  } catch (e) { console.error(e); return Response.json({ error: 'The AI call failed. Try again.' }, { status: 500 }); }
}
