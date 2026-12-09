import { snowflake } from '@/lib/snowflake';
import { WHATIF_SQL, fill } from '@/lib/sql';
import { clampTolerance } from '@/lib/validate';

export const dynamic = 'force-dynamic';

export async function GET(req: Request) {
  const tolerance = clampTolerance(new URL(req.url).searchParams.get('tolerance'));
  try {
    const r = await snowflake.query<Record<string, unknown>>(WHATIF_SQL, { binds: [tolerance, tolerance] });
    return Response.json({ tolerance, rows: r.rows, code: fill(WHATIF_SQL, [tolerance, tolerance]) });
  } catch (e) {
    console.error('whatif failed', e);
    return Response.json({ error: 'What-if query failed.' }, { status: 500 });
  }
}
