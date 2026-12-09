const KW = /\b(SELECT|FROM|WHERE|ORDER BY|INSERT INTO|AS|AND|JOIN|GROUP BY|CREATE|DYNAMIC TABLE|TYPE OBJECT|TARGET_LAG|COUNT_IF|UPPER|AI_CLASSIFY|CALL|BOOLOR_AGG|LEFT JOIN|USING|ON|COUNT)\b/g;

function highlight(sql: string) {
  const esc = sql.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
  return esc
    .replace(/('(?:[^']|'')*')/g, '<span style="color:#b5891f">$1</span>')
    .replace(KW, '<span style="color:#8b7cf0;font-weight:600">$1</span>');
}

export function CodePanel({ sql, title }: { sql: string; title: string }) {
  return (
    <div data-testid="code-panel" className="rounded-lg border bg-zinc-950 text-zinc-100 p-3 text-xs">
      <div className="mb-2 text-[11px] uppercase tracking-wide text-zinc-400">{title}</div>
      <pre className="whitespace-pre-wrap font-mono leading-relaxed" dangerouslySetInnerHTML={{ __html: highlight(sql) }} />
    </div>
  );
}
