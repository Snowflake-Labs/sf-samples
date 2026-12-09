import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { CodePanel, HowItWorks } from '@/components/demo';

describe('tech story views', () => {
  it('renders How it works with real object names', () => {
    const html = renderToString(<HowItWorks />);
    for (const s of ['BANK_LINE', 'AI_CLASSIFY', 'GL_PROPOSAL', 'REVIEW_PROPOSAL', 'GL_ENTRY', 'TRIAL_BALANCE']) expect(html).toContain(s);
  });
  it('renders the code panel only with SQL', () => {
    expect(renderToString(<CodePanel sql="SELECT 1" />)).toContain('code-panel');
    expect(renderToString(<CodePanel />)).toBe('');
  });
});
