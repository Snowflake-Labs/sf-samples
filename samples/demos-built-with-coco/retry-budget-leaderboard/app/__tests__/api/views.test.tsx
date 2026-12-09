import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { CodePanel, HowItWorks } from '@/components/demo';

describe('tech story views', () => {
  it('renders the How it works diagram with real object names', () => {
    const html = renderToString(<HowItWorks />);
    expect(html).toContain('RETRY_LEADERBOARD'); expect(html).toContain('AI_COMPLETE');
  });
  it('renders the code panel toggle when SQL is present', () => {
    expect(renderToString(<CodePanel sql="SELECT 1" />)).toContain('code-toggle');
    expect(renderToString(<CodePanel />)).toBe('');
  });
});
