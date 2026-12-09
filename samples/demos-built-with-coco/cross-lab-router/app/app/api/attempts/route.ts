import { ATTEMPTS_SQL, fillSql, isArm } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';

export async function GET(req: Request) {
  const arm = new URL(req.url).searchParams.get('arm');
  if (!isArm(arm)) return Response.json({ rows: [], error: 'Unknown arm.' }, { status: 400 });
  try {
    const { rows } = await snowflake.query(ATTEMPTS_SQL, { binds: [arm] });
    return Response.json({ rows, sql: fillSql(ATTEMPTS_SQL, [arm]) });
  } catch (e) {
    console.error(e);
    return Response.json({ rows: [], error: 'Could not load attempts.' }, { status: 500 });
  }
}
