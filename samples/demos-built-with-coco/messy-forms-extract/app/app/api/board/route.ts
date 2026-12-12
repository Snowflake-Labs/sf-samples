import { BOARD_SQL, CELLS_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function GET() {
  try {
    const [board, cells] = await Promise.all([snowflake.query(BOARD_SQL), snowflake.query(CELLS_SQL)]);
    return Response.json({ board: board.rows, cells: cells.rows, sql: BOARD_SQL });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not read the scoreboard.' }, { status: 500 }); }
}
