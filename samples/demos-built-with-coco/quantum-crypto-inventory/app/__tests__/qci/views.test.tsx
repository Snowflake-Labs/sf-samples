import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { createElement } from 'react';
import { HowItWorks } from '@/components/qci/how-it-works';
import { CodePanel } from '@/components/qci/code-panel';

describe('tech story views', () => {
  it('renders How it works with real object names', () => {
    const h = renderToString(createElement(HowItWorks));
    expect(h).toContain('how-it-works'); expect(h).toContain('MIGRATION_BACKLOG'); expect(h).toContain('AI_CLASSIFY');
  });
  it('renders the code panel and escapes input', () => {
    const h = renderToString(createElement(CodePanel, { sql: "SELECT AI_CLASSIFY('<x>')", label: 'ran' }));
    expect(h).toContain('code-panel'); expect(h).toContain('&lt;x>'); expect(h).not.toContain('<x>');
  });
});
