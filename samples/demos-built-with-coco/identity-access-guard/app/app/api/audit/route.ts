import { AUDIT_CALLS, CHAIN_SQL, brokenAt, parseAuditOp, toChain } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Allow-listed writes only: SIMULATE_TAMPER (edit one audit entry) or RESET_AUDIT (restore the seed trail). 0 model calls.
export async function POST(req: Request) {
  const op = parseAuditOp(await req.json().catch(() => null));
  if (!op) return Response.json({ error: 'Unknown action.' }, { status: 400 });
  try {
    const t0 = Date.now();
    await snowflake.query(AUDIT_CALLS[op]);
    const writeMs = Date.now() - t0;
    const chain = (await snowflake.query<Record<string, unknown>>(CHAIN_SQL)).rows.map(toChain);
    return Response.json({ op, sql: AUDIT_CALLS[op], writeMs, ms: Date.now() - t0, chain, broken: brokenAt(chain) });
  } catch (e) { console.error(e); return Response.json({ error: 'The audit action failed. Try again.' }, { status: 500 }); }
}
