import { ATTEMPTS_SQL, fillSql, isModel } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function GET(req: Request) {
  const model = new URL(req.url).searchParams.get('model');
  if (!isModel(model)) return Response.json({ error: 'Unknown model.' }, { status: 400 });
  try {
    const { rows } = await snowflake.query<Record<string, unknown>>(ATTEMPTS_SQL, { binds: [model] });
    return Response.json({ model, rows, sql: fillSql(ATTEMPTS_SQL, [model]) });
  } catch (e) {
    console.error(e);
    return Response.json({ error: 'Could not read attempts.' }, { status: 500 });
  }
}
