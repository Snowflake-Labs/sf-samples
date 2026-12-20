import { DECISIONS_SQL, SCOREBOARD_SQL, SESSIONS_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Read-only: the stored audit (scoreboard dynamic table, every decision with its verdict, the sessions).
export async function GET() {
  try {
    const [s, d, x] = await Promise.all([snowflake.query(SCOREBOARD_SQL), snowflake.query(DECISIONS_SQL), snowflake.query(SESSIONS_SQL)]);
    const num = (r: Record<string, unknown>) => Object.fromEntries(Object.entries(r).map(([k, v]) => [k, typeof v === 'string' && /^-?\d+(\.\d+)?$/.test(v) && k !== 'SESSION_ID' ? Number(v) : v]));
    return Response.json({ scoreboard: s.rows.map(num), decisions: d.rows.map(num), sessions: x.rows });
  } catch (e) { console.error(e); return Response.json({ error: String((e as Error).message ?? e) }, { status: 500 }); }
}
