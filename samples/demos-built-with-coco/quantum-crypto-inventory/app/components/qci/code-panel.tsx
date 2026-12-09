export function CodePanel({ sql, label }: { sql: string; label: string }) {
  const html = sql
    .replace(/&/g, '&amp;').replace(/</g, '&lt;')
    .replace(/\b(SELECT|FROM|WHERE|AND|AS|ORDER BY|DESC|JOIN|USING|COUNT_IF|COUNT)\b/g, '<span style="color:#b48eff">$1</span>')
    .replace(/\b(AI_CLASSIFY)\b/g, '<span style="color:#ffb86b;font-weight:700">$1</span>');
  return (
    <div data-testid="code-panel" className="rounded-lg bg-[#16131f] p-3 text-[#e8e6f0]">
      <div className="mb-1 text-xs uppercase tracking-wide text-[#a9a3bf]">{label}</div>
      <pre className="overflow-x-auto whitespace-pre-wrap font-mono text-sm" dangerouslySetInnerHTML={{ __html: html }} />
    </div>
  );
}
