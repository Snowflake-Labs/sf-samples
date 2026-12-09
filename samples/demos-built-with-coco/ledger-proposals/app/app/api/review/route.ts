import { fillSql, parseReview, REVIEW_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
export async function POST(req: Request) {
  const parsed = parseReview(await req.json().catch(() => null));
  if (!parsed.ok) return Response.json({ error: parsed.error }, { status: 400 });
  const { id, decision, override } = parsed.value;
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<Record<string, string>>(REVIEW_SQL, { binds: [id, decision, override] });
    await snowflake.query('ALTER DYNAMIC TABLE COCO_DEMOS.LEDGER_PROPOSALS.TRIAL_BALANCE REFRESH');
    return Response.json({ result: Object.values(rows[0] ?? {})[0], ms: Date.now() - t0, sql: fillSql(REVIEW_SQL, [id, decision, override]) + ';\nALTER DYNAMIC TABLE COCO_DEMOS.LEDGER_PROPOSALS.TRIAL_BALANCE REFRESH;' });
  } catch (e) { console.error(e); return Response.json({ error: 'Review failed. Try again.' }, { status: 500 }); }
}
