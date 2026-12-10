import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { CodePanel, HowItWorks } from '@/components/demo';

describe('tech story views', () => {
  it('renders How it works with the real object names and features', () => {
    const html = renderToString(<HowItWorks />);
    for (const s of ['RESEARCH_QUESTION', 'AI_COMPLETE', 'AGENT_SEARCH_QUERY', 'AI_FILTER', 'KB_SEARCH', 'IS_CURRENT', 'SMUGGLING_SCOREBOARD']) expect(html).toContain(s);
  });
  it('renders the code panel only with SQL', () => {
    expect(renderToString(<CodePanel sql="SELECT 1" />)).toContain('code-panel');
    expect(renderToString(<CodePanel />)).toBe('');
  });
});
