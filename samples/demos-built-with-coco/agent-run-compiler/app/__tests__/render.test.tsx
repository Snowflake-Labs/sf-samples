import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks } from '@/components/how-it-works';
import { CodePanel } from '@/components/code-panel';

describe('story views render', () => {
  it('How it works shows real object names', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['REFUND_REQUESTS', 'AI_COMPLETE', 'COMPILED_WORKFLOWS', 'APPLY_COMPILED_WORKFLOW', 'PARITY_SCOREBOARD']) expect(html).toContain(n);
  });
  it('code panel shows the SQL', () => {
    const html = renderToString(<CodePanel title="t" code="SELECT AI_COMPLETE(1)" />);
    expect(html).toContain('AI_COMPLETE');
  });
});
