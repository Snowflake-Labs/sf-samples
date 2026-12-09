import { snowflake } from '@/lib/snowflake';
import { agentSql, GATE_SQL, fill } from '@/lib/sql';
import { parseRunInput } from '@/lib/validate';

export const dynamic = 'force-dynamic';

export async function POST(req: Request) {
  let body: unknown;
  try { body = await req.json(); } catch { return Response.json({ error: 'Send JSON.' }, { status: 400 }); }
  const parsed = parseRunInput(body);
  if (!parsed.ok) return Response.json({ error: parsed.error }, { status: 400 });
  const { taskId, note, models } = parsed.value;
  try {
    const results = [];
    const codes: string[] = [];
    for (const model of models) {
      const t = Date.now();
      const a = await snowflake.query<Record<string, unknown>>(agentSql(model), { binds: [note, taskId] });
      const ms = Date.now() - t;
      const raw = a.rows[0]?.R;
      const obj = (typeof raw === 'string' ? JSON.parse(raw) : raw) as { action?: string; order_total?: number; reason?: string };
      const proposed = String(obj?.action ?? '').trim().toLowerCase();
      const g = await snowflake.query<Record<string, unknown>>(GATE_SQL, { binds: [proposed, taskId] });
      const row = g.rows[0] ?? {};
      results.push({ model, proposed, total: obj?.order_total ?? null, reason: obj?.reason ?? '', ms, verdict: row.VERDICT, expected: row.EXPECTED, facts: { vendor: row.VENDOR_STATUS, total: row.CURRENT_TOTAL, cap: row.BUDGET_CAP } });
      codes.push(fill(agentSql(model), [note, taskId]));
      codes.push(fill(GATE_SQL, [proposed, taskId]));
    }
    return Response.json({ results, aiCalls: models.length, code: codes.join(';\n\n') + ';' });
  } catch (e) {
    console.error('run failed', e);
    return Response.json({ error: 'Snowflake call failed. Try again.' }, { status: 500 });
  }
}
