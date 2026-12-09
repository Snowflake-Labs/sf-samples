import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks } from '@/components/how-it-works';
import { CodePanel } from '@/components/code-panel';

describe('story views render', () => {
  it('How it works shows real object names', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['APPROVED_FACTS', 'AI_COMPLETE', 'AGENT_PROPOSALS', 'GATE_VERDICT', 'GATE_SCOREBOARD']) expect(html).toContain(n);
  });
  it('code panel shows the SQL', () => {
    const html = renderToString(<CodePanel title="t" code="SELECT GATE_VERDICT(1)" />);
    expect(html).toContain('GATE_VERDICT');
  });
});
