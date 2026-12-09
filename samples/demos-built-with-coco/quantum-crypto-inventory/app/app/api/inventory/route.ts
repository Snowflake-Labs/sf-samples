import { ACCURACY_SQL, BACKLOG_SQL, clampYears, fillBinds } from '@/lib/inventory';
import { snowflake } from '@/lib/snowflake';

export const dynamic = 'force-dynamic';

export async function GET(req: Request) {
  const years = clampYears(new URL(req.url).searchParams.get('years') ?? 10);
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<Record<string, unknown>>(BACKLOG_SQL, { binds: [years] });
    const ms = Date.now() - t0;
    const acc = (await snowflake.query<Record<string, unknown>>(ACCURACY_SQL)).rows[0] ?? {};
    const findings = rows.map((r) => Object.fromEntries(Object.entries(r).map(([k, v]) => [k.toLowerCase(), v])));
    return Response.json({
      years, ms, findings,
      total: findings.length,
      vulnerable: findings.filter((f) => f.quantum_vulnerable).length,
      exposed: findings.filter((f) => f.exposed).length,
      accuracy: { total: Number(acc.TOTAL ?? 0), correct: Number(acc.CORRECT ?? 0) },
      sql: fillBinds(BACKLOG_SQL, [years]),
    });
  } catch (e) {
    console.error('inventory error', e);
    return Response.json({ error: 'Could not load the inventory.' }, { status: 500 });
  }
}
