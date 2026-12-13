import { ATTEMPTS_SQL, BOARD_SQL, TASKS_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Read-only: scoreboard, every graded attempt, and the task list.
export async function GET() {
  try {
    const [board, attempts, tasks] = await Promise.all([snowflake.query(BOARD_SQL), snowflake.query(ATTEMPTS_SQL), snowflake.query(TASKS_SQL)]);
    return Response.json({ board: board.rows, attempts: attempts.rows, tasks: tasks.rows, sql: { board: BOARD_SQL, attempts: ATTEMPTS_SQL } });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not load the scoreboard.' }, { status: 500 }); }
}
