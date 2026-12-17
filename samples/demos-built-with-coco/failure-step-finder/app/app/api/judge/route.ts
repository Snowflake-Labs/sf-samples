import { JUDGE_MODEL, fillSql, judgeSql, parseJudgeRequest, toVerdict } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Try it: judge the viewer's own trace live, one AI_COMPLETE call per judge (at most 2 per click).
export async function POST(req: Request) {
  const parsed = parseJudgeRequest(await req.json().catch(() => null));
  if (!parsed.ok) return Response.json({ error: parsed.error }, { status: 400 });
  const { transcript, judges } = parsed.value;
  try {
    const results = await Promise.all(judges.map(async (j) => {
      const t = Date.now();
      const { rows } = await snowflake.query<{ V: string }>(judgeSql(j), { binds: [transcript] });
      return { judge: j, model: JUDGE_MODEL[j], ...toVerdict(rows[0]?.V), ms: Date.now() - t };
    }));
    return Response.json({ results, transcript, sql: judges.map((j) => fillSql(judgeSql(j), [transcript])).join(';\n\n') });
  } catch (e) { console.error(e); return Response.json({ error: 'The judge call failed. Try again.' }, { status: 500 }); }
}
