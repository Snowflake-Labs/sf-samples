import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { CodePanel, HowItWorks } from '@/components/demo';

describe('tech story views', () => {
  it('renders the How it works diagram with real object names', () => {
    const html = renderToString(<HowItWorks />);
    for (const s of ['AGENT_REPORT', 'AI_CLASSIFY', 'AI_EMBED', 'CLAIM_NEXT_TICKET', 'TICKET_BOARD']) expect(html).toContain(s);
  });
  it('renders the code panel toggle only when SQL is present', () => {
    expect(renderToString(<CodePanel sql="SELECT 1" />)).toContain('code-toggle');
    expect(renderToString(<CodePanel />)).toBe('');
  });
});
