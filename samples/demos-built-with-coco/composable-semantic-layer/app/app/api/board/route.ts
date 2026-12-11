import { driftVsCore, fillSql, IMPORTS_SQL, parseQuarter, QUALITY_SQL, revenueSql, RULE_SQL, VIEWS, type RegionRow } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Same question, four semantic views: net revenue by region for one quarter (allow-listed).
export async function GET(req: Request) {
  const quarter = parseQuarter(new URL(req.url).searchParams.get('quarter'));
  try {
    const t0 = Date.now();
    const byView: Record<string, RegionRow[]> = {};
    for (const v of VIEWS) byView[v] = (await snowflake.query<RegionRow>(revenueSql(v), { binds: [quarter, quarter] })).rows;
    const ms = Date.now() - t0;
    const rule = (await snowflake.query(RULE_SQL)).rows;
    const imports = (await snowflake.query<Record<string, unknown>>(IMPORTS_SQL)).rows.map((r) => ({ name: r.NAME, imports: String(r.IMPORTS || '').split(',').filter(Boolean), comment: r.COMMENT }));
    const quality = (await snowflake.query(QUALITY_SQL)).rows[0];
    return Response.json({ quarter, byView, drift: driftVsCore(byView), rule, imports, quality, ms, queries: VIEWS.length, sql: fillSql(revenueSql('SV_FINANCE'), [quarter, quarter]) });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not read the semantic views.' }, { status: 500 }); }
}
