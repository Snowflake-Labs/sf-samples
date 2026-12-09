import { snowflake } from '@/lib/snowflake';
import { RECOMPILE_SQL } from '@/lib/sql';
import { MAX_RECOMPILES, takeRecompile } from '@/lib/budget';

export const dynamic = 'force-dynamic';


export async function POST() {
  if (!takeRecompile()) return Response.json({ error: `Recompile limit (${MAX_RECOMPILES}) reached for this session.` }, { status: 429 });
  try {
    const t = Date.now();
    const c = await snowflake.query<Record<string, unknown>>(RECOMPILE_SQL[0]);
    const b = await snowflake.query<Record<string, unknown>>(RECOMPILE_SQL[1]);
    const parse = (v: unknown) => (typeof v === 'string' ? JSON.parse(v) : v);
    return Response.json({ compile: parse(c.rows[0]?.COMPILE_WORKFLOW), batch: parse(b.rows[0]?.RUN_COMPILED_BATCH), ms: Date.now() - t, aiCalls: 1, code: RECOMPILE_SQL.join(';\n') + ';' });
  } catch (e) {
    console.error('recompile failed', e);
    return Response.json({ error: 'Recompile failed.' }, { status: 500 });
  }
}
