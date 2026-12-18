import { THRESHOLD_SQL, clampThreshold, fillSql } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// What-if: re-grade the stored conjectures at a different |r| bar (clamped 0.1-0.6, bound). 0 model calls.
export async function POST(req: Request) {
  const b = (await req.json().catch(() => ({}))) as { t?: unknown };
  const t = clampThreshold(b.t);
  const t0 = Date.now();
  try {
    const { rows } = await snowflake.query<Record<string, unknown>>(THRESHOLD_SQL, { binds: [t, t] });
    return Response.json({ t, rows, ms: Date.now() - t0, sql: fillSql(THRESHOLD_SQL, [t, t]) });
  } catch (e) { console.error(e); return Response.json({ error: 'The re-grade failed. Try again.' }, { status: 500 }); }
}
