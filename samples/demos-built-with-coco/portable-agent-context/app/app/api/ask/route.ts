import { snowflake } from '@/lib/snowflake';
import { askSql, display } from '@/lib/sql';
import { AGENTS, MAX_AI_CALLS_PER_CLICK, validateQuestion } from '@/lib/validate';
export const dynamic = 'force-dynamic';
export async function POST(req: Request) {
  const body = await req.json().catch(() => ({}));
  const q = validateQuestion(body?.question);
  if (!q.ok) return Response.json({ error: q.error }, { status: 400 });
  try {
    const agents = AGENTS.slice(0, MAX_AI_CALLS_PER_CLICK);
    const results = await Promise.all(agents.map(async (agent) => {
      const { sql, binds } = askSql(agent, q.value);
      const t0 = Date.now();
      const r = await snowflake.query<Record<string, unknown>>(sql, { binds, format: 'native' });
      const raw = r.rows[0]?.ASK_AGENT;
      const out = typeof raw === 'string' ? JSON.parse(raw) : raw;
      return { ...out, round_trip_ms: Date.now() - t0, sql: display(sql, binds) };
    }));
    return Response.json({ results, aiCalls: agents.length });
  } catch (e) { console.error(e); return Response.json({ error: 'The agents could not answer right now.' }, { status: 500 }); }
}
