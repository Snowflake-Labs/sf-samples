import { BY_KIND_SQL, SCOREBOARD_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// The stored eval: JUDGE_SCOREBOARD (dynamic table) plus hits per failure kind (no AI calls).
export async function GET() {
  try {
    const t = Date.now();
    const [board, kinds] = await Promise.all([snowflake.query<Record<string, unknown>>(SCOREBOARD_SQL), snowflake.query<Record<string, unknown>>(BY_KIND_SQL)]);
    // The driver returns NUMBER columns as strings
    const num = (r: Record<string, unknown>) => Object.fromEntries(Object.entries(r).map(([k, v]) => [k, typeof v === 'string' && /^\d+$/.test(v) ? Number(v) : v]));
    return Response.json({ judges: board.rows.map(num), kinds: kinds.rows.map(num), ms: Date.now() - t, sql: SCOREBOARD_SQL });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not load the scoreboard.' }, { status: 500 }); }
}
