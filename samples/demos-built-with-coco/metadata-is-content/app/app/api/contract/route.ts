import { CONTRACT_SQL, fillSql, num, parseMode } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// What-if: leaks by topic under one export contract (allow-listed, bound). Reads stored AI_FILTER verdicts: 0 model calls.
export async function GET(req: Request) {
  const mode = parseMode(new URL(req.url).searchParams.get('mode'));
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<Record<string, unknown>>(CONTRACT_SQL, { binds: [mode] });
    return Response.json({ mode, rows: rows.map(num), ms: Date.now() - t0, sql: fillSql(CONTRACT_SQL, [mode]) });
  } catch (e) {
    console.error(e);
    return Response.json({ error: 'Could not read the leak checks.' }, { status: 500 });
  }
}
