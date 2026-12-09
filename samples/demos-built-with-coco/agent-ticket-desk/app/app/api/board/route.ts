import { BOARD_SQL, TICKETS_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function GET() {
  try {
    const t0 = Date.now();
    const [board, tickets] = await Promise.all([snowflake.query(BOARD_SQL), snowflake.query(TICKETS_SQL)]);
    return Response.json({ rows: board.rows, tickets: tickets.rows, sql: BOARD_SQL, ms: Date.now() - t0 });
  } catch (e) { console.error(e); return Response.json({ rows: [], tickets: [], error: 'Could not load the board.' }, { status: 500 }); }
}
