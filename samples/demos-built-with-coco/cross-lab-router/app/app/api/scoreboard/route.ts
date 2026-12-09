import { SCOREBOARD_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';

export async function GET() {
  const t0 = Date.now();
  try {
    const { rows } = await snowflake.query(SCOREBOARD_SQL);
    return Response.json({ rows, sql: SCOREBOARD_SQL, ms: Date.now() - t0 });
  } catch (e) {
    console.error(e);
    return Response.json({ rows: [], error: 'Could not load the scoreboard.' }, { status: 500 });
  }
}
