import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks } from '@/components/how-it-works';
import { CodePanel } from '@/components/code-panel';

describe('tech story views', () => {
  it('renders the How it works diagram with real object names', () => {
    const html = renderToString(<HowItWorks />);
    for (const s of ['CONTEXT_ITEM', 'CONTEXT_ACCESS', 'REVENUE_METRICS', 'ASK_AGENT', 'AI_COMPLETE']) expect(html).toContain(s);
  });
  it('renders the code panel with the SQL that ran', () => {
    const html = renderToString(<CodePanel title="Ask" sql={"CALL ASK_AGENT('SALES_COPILOT', 'q', NULL, 'live')"} />);
    expect(html).toContain('ASK_AGENT');
    expect(html).toContain('data-testid="code-panel"');
  });
});
