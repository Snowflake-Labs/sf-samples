import { ACCURACY_SQL, CAUSE_SQL, RUNS_SQL, TOTALS_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Stored results only: the ledger dynamic table, AI cause labels and their grade. 0 model calls.
export async function GET() {
  try {
    const t0 = Date.now();
    const [totals, runs, causes, acc] = await Promise.all([TOTALS_SQL, RUNS_SQL, CAUSE_SQL, ACCURACY_SQL].map((q) => snowflake.query<Record<string, unknown>>(q)));
    return Response.json({ totals: totals.rows[0], runs: runs.rows, causes: causes.rows, accuracy: acc.rows[0], ms: Date.now() - t0 });
  } catch (e) { console.error(e); return Response.json({ error: String((e as Error).message ?? e) }, { status: 500 }); }
}
