/**
 * Labeled form field with optional hint or error. Use group for fields that
 * contain several controls (a <label> may only wrap one).
 */
export function Field({
  label,
  error,
  hint,
  group = false,
  children,
}: {
  label: string;
  error?: string;
  hint?: string;
  group?: boolean;
  children: React.ReactNode;
}) {
  const Tag = group ? "div" : "label";
  return (
    <Tag className={`field ${error ? "field--error" : ""}`} role={group ? "group" : undefined} aria-label={group ? label : undefined}>
      <span className="field-label">{label}</span>
      {children}
      {error ? <span className="field-error">{error}</span> : hint && <span className="field-hint">{hint}</span>}
    </Tag>
  );
}
