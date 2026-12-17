import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { CodePanel, HowItWorks } from '@/components/demo';

describe('tech story views', () => {
  it('renders How it works with the real object names and features', () => {
    const html = renderToString(<HowItWorks />);
    for (const s of ['RUN_STEP', 'RUN_TRANSCRIPT', 'FIND_FAILURE_STEP_SMALL', 'AI_COMPLETE', 'claude-haiku-4-5', 'claude-opus-4-5', 'STEP_VERDICT', 'JUDGE_SCOREBOARD', 'dynamic table']) expect(html).toContain(s);
  });
  it('renders the code panel only with SQL', () => {
    expect(renderToString(<CodePanel sql="SELECT 1" />)).toContain('code-panel');
    expect(renderToString(<CodePanel />)).toBe('');
  });
});
