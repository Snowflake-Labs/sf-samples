import { snowflake } from '@/lib/snowflake';
import { ACTIONS_SQL, SCOREBOARD_SQL } from '@/lib/sql';

export const dynamic = 'force-dynamic';

export async function GET() {
  try {
    const sb = await snowflake.query<Record<string, unknown>>(SCOREBOARD_SQL);
    const ac = await snowflake.query<Record<string, unknown>>(ACTIONS_SQL);
    return Response.json({ scoreboard: sb.rows, actions: ac.rows });
  } catch (e) {
    console.error('scoreboard failed', e);
    return Response.json({ error: 'Could not load the scoreboard.' }, { status: 500 });
  }
}
