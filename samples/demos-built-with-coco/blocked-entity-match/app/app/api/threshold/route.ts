import { THRESHOLD_SQL, clampThreshold, fillSql, num } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// What-if: match on similarity alone at threshold t (clamped 0.50-0.95, bound). Zero model calls, read-only.
export async function GET(req: Request) {
  const t = clampThreshold(new URL(req.url).searchParams.get('t'));
  try {
    const t0 = Date.now();
    const r = num((await snowflake.query<Record<string, unknown>>(THRESHOLD_SQL, { binds: [t, t] })).rows[0] ?? {}) as Record<string, number>;
    return Response.json({ t, called: r.CALLED ?? 0, tp: r.TP ?? 0, gold: r.GOLD ?? 0, ms: Date.now() - t0, sql: fillSql(THRESHOLD_SQL, [t, t]) });
  } catch (e) {
    console.error(e);
    return Response.json({ error: e instanceof Error ? e.message : 'Query failed.' }, { status: 500 });
  }
}
