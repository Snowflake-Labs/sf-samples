import { snowflake } from '@/lib/snowflake';
import { clampTeamSize, msTo95, TEAM_SQL } from '@/lib/team';
export const dynamic = 'force-dynamic';
export async function GET(req: Request) {
  const size = clampTeamSize(new URL(req.url).searchParams.get('size'));
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<{ FINISH_MS: number; SOLVED: number }>(TEAM_SQL, { binds: [size] });
    const points = rows.map((r) => ({ finish_ms: Number(r.FINISH_MS), solved: Number(r.SOLVED) }));
    return Response.json({ size, points, ms_to_95pct: msTo95(points), wall_ms: points.at(-1)?.finish_ms ?? 0, query_ms: Date.now() - t0, sql: TEAM_SQL.replaceAll('?', String(size)) });
  } catch (e) {
    console.error(e);
    return Response.json({ error: 'Could not compute that team.' }, { status: 500 });
  }
}
