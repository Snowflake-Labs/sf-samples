import { fillSql, parsePolicy, POLICY_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// What-if: replay the stored retries under a policy. Read-only, 0 model calls.
export async function POST(req: Request) {
  const p = parsePolicy(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const binds = [p.value.maxRetries, p.value.skipNonRetryable];
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<Record<string, unknown>>(POLICY_SQL, { binds });
    return Response.json({ ...p.value, result: rows[0], ms: Date.now() - t0, sql: fillSql(POLICY_SQL, binds) });
  } catch (e) { console.error(e); return Response.json({ error: 'The policy query failed.' }, { status: 500 }); }
}
