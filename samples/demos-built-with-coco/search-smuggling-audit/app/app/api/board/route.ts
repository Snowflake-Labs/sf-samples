import { BOARD_SQL, SCOREBOARD_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function GET() {
  try {
    const [b, s] = await Promise.all([snowflake.query(BOARD_SQL), snowflake.query(SCOREBOARD_SQL)]);
    return Response.json({ rows: b.rows, scoreboard: s.rows, sql: SCOREBOARD_SQL });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not load results.' }, { status: 500 }); }
}
