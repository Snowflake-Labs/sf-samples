import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { CodePanel, HowItWorks } from '@/components/demo';

describe('tech story views', () => {
  it('renders How it works with the real object names and features', () => {
    const html = renderToString(<HowItWorks />);
    for (const s of ['FORM_INBOX', 'AI_EXTRACT', 'EXTRACTION', 'ANSWER_KEY', 'FIELD_VERDICT', 'dynamic table', 'EXTRACTION_SCOREBOARD']) expect(html).toContain(s);
  });
  it('renders the code panel only with SQL', () => {
    expect(renderToString(<CodePanel sql="SELECT 1" />)).toContain('code-panel');
    expect(renderToString(<CodePanel />)).toBe('');
  });
});
