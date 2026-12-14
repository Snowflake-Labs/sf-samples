import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { CodePanel, HowItWorks } from '@/components/demo';

describe('views', () => {
  it('How it works names the real objects', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['TICKETS', 'AI_FILTER', 'AI_COMPLETE', 'POLICY_RULES', 'ROUTED_TICKETS', 'DECISION_SCOREBOARD']) expect(html).toContain(n);
  });
  it('code panel renders its toggle', () => { expect(renderToString(<CodePanel title="t" sql="SELECT 1" />)).toContain('Show me the code'); });
});
