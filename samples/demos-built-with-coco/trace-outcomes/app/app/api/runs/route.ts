import { parsePattern, PATTERN_COLUMNS, runsSql } from '@/lib/traces';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function GET(req: Request) {
  const p = parsePattern(new URL(req.url).searchParams.get('pattern'));
  if (!p) return Response.json({ error: 'Unknown pattern.' }, { status: 400 });
  const sql = runsSql(PATTERN_COLUMNS[p]);
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<Record<string, unknown>>(sql);
    return Response.json({ rows, pattern: p, ms: Date.now() - t0, sql });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not load runs.' }, { status: 500 }); }
}
