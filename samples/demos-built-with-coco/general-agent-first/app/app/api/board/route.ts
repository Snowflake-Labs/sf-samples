import { ITEMS_SQL, SCOREBOARD_SQL, num } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// The stored run: one scoreboard row per vertical and the 24 work items with both graded attempts. Read-only.
export async function GET() {
  try {
    const [s, i] = await Promise.all([SCOREBOARD_SQL, ITEMS_SQL].map((q) => snowflake.query<Record<string, unknown>>(q)));
    return Response.json({ scoreboard: s.rows.map(num), items: i.rows.map(num) });
  } catch (e) {
    console.error(e);
    return Response.json({ error: e instanceof Error ? e.message : 'Could not load the stored run.' }, { status: 500 });
  }
}
