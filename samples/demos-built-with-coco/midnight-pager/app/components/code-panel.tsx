const KW = /\b(SELECT|FROM|WHERE|WITH|AS|ORDER BY|LIMIT|JOIN|LEFT|INNER|ON|AND|OR|USING|QUALIFY|OVER|PARTITION BY|SUM|COUNT|COALESCE|ROUND|GROUP BY|CASE|WHEN|THEN|ELSE|END|DESC|create_harness|OpenAIModel)\b/g;
function highlight(code: string) {
  const esc = code.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
  return esc.replace(/('[^']*')/g, '<span class="tok-str">$1</span>').replace(KW, '<span class="tok-kw">$1</span>');
}
export function CodePanel({ title, code }: { title: string; code: string }) {
  return (
    <div className="code-panel" data-testid="code-panel">
      <div className="code-title">{title}</div>
      <pre><code dangerouslySetInnerHTML={{ __html: highlight(code) }} /></pre>
    </div>
  );
}
