import { AGENTS, CLAIM_SQL, fillSql, parseClaim, QUEUES } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
async function claim(agent: string, queue: string) {
  const { rows } = await snowflake.query<{ CLAIM_NEXT_TICKET: unknown }>(CLAIM_SQL, { binds: [agent, queue], format: 'native' } as never);
  const v = rows[0]?.CLAIM_NEXT_TICKET;
  return { agent, ...(typeof v === 'string' ? JSON.parse(v) : (v as object)), sql: fillSql(CLAIM_SQL, [agent, queue]) };
}
export async function POST(req: Request) {
  const body = await req.json().catch(() => null);
  try {
    // "race": all four agents ask the same queue for work at the same moment.
    if ((body as { race?: unknown })?.race === true) {
      const queue = (body as { queue?: string }).queue;
      if (!QUEUES.includes(queue as never)) return Response.json({ error: 'Unknown queue.' }, { status: 400 });
      const results = await Promise.all(AGENTS.map((a) => claim(a, queue!)));
      return Response.json({ results });
    }
    const p = parseClaim(body);
    if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
    return Response.json({ results: [await claim(p.value.agent, p.value.queue)] });
  } catch (e) { console.error(e); return Response.json({ error: 'Claim failed. Try again.' }, { status: 500 }); }
}
