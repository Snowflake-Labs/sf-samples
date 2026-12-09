import { snowflake } from '@/lib/snowflake';
import { REQUESTS_SQL, SCOREBOARD_SQL, SPEC_SQL } from '@/lib/sql';

export const dynamic = 'force-dynamic';

export async function GET() {
  try {
    const sb = await snowflake.query<Record<string, unknown>>(SCOREBOARD_SQL);
    const rq = await snowflake.query<Record<string, unknown>>(REQUESTS_SQL);
    const sp = await snowflake.query<Record<string, unknown>>(SPEC_SQL);
    const spec = sp.rows[0] ?? null;
    if (spec && typeof spec.SPEC === 'string') spec.SPEC = JSON.parse(spec.SPEC);
    return Response.json({ scoreboard: sb.rows[0] ?? null, requests: rq.rows, workflow: spec, code: { scoreboard: SCOREBOARD_SQL, requests: REQUESTS_SQL } });
  } catch (e) {
    console.error('scoreboard failed', e);
    return Response.json({ error: 'Could not load the scoreboard.' }, { status: 500 });
  }
}
