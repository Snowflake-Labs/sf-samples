import { describe, expect, it, vi } from 'vitest';
import { GET } from '../app/status/route';

// The health check must answer without Snowflake, so importing the client fails the test.
vi.mock('../lib/snowflake', () => {
  throw new Error('app/status must not use Snowflake');
});

describe('GET /status', () => {
  it('answers 200 at once, uncached', async () => {
    const response = GET();

    expect(response.status).toBe(200);
    expect(response.headers.get('cache-control')).toBe('no-store');
    expect(await response.json()).toEqual({ status: 'ok' });
  });
});
