import { snowflake } from '@/lib/snowflake';
import { AGENT_SQL, COMPILED_SQL, fill } from '@/lib/sql';
import { parseDecideInput } from '@/lib/validate';

export const dynamic = 'force-dynamic';

export async function POST(req: Request) {
  let body: unknown;
  try { body = await req.json(); } catch { return Response.json({ error: 'Send JSON.' }, { status: 400 }); }
  const parsed = parseDecideInput(body);
  if (!parsed.ok) return Response.json({ error: parsed.error }, { status: 400 });
  const { amount, days, condition, tier } = parsed.value;
  const binds = [amount, days, condition, tier];
  try {
    let t = Date.now();
    const a = await snowflake.query<Record<string, unknown>>(AGENT_SQL, { binds });
    const agentMs = Date.now() - t;
    const raw = a.rows[0]?.AGENT;
    const obj = (typeof raw === 'string' ? JSON.parse(raw) : raw) as { decision?: string; reasoning?: string };
    t = Date.now();
    const c = await snowflake.query<Record<string, unknown>>(COMPILED_SQL, { binds: [...binds, ...binds] });
    const compiledMs = Date.now() - t;
    return Response.json({
      agent: { decision: String(obj?.decision ?? '').trim().toUpperCase(), reasoning: obj?.reasoning ?? '', ms: agentMs },
      compiled: { decision: c.rows[0]?.COMPILED, ms: compiledMs },
      expected: c.rows[0]?.EXPECTED,
      aiCalls: 1,
      code: fill(AGENT_SQL, binds),
      compiledCode: fill(COMPILED_SQL, [...binds, ...binds]),
    });
  } catch (e) {
    console.error('decide failed', e);
    return Response.json({ error: 'Snowflake call failed. Try again.' }, { status: 500 });
  }
}
