import { snowflake } from '@/lib/snowflake';
import { PACK_SQL, REVOKED_SQL } from '@/lib/sql';
export const dynamic = 'force-dynamic';
export async function GET() {
  try {
    const [items, revoked] = await Promise.all([snowflake.query<Record<string, string>>(PACK_SQL), snowflake.query<Record<string, string>>(REVOKED_SQL)]);
    return Response.json({ items: items.rows, revoked: revoked.rows.map((r) => r.ITEM_ID), sql: PACK_SQL });
  } catch (e) { console.error(e); return Response.json({ error: 'Could not read the context pack.' }, { status: 500 }); }
}
