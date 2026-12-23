/**
 * Health check for the `health_check` key in app.yml.
 *
 * GET /status
 *
 * On serverless compute, Snowflake decides a new version is ready from this route, and each
 * check gives up after about 100 ms. Answer at once: don't query Snowflake or do other slow work.
 */

export const dynamic = 'force-dynamic';

export function GET() {
  return Response.json({ status: 'ok' }, { headers: { 'Cache-Control': 'no-store' } });
}
