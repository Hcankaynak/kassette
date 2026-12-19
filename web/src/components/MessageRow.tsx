import { formatBytes, type MessagePreview } from "../api";

export const ROW_HEIGHT = 34;

// Column template shared by the header and rows of message lists.
export const messageGrid = (withCheck: boolean, withTape: boolean) =>
  [withCheck ? "32px" : "", "70px", withTape ? "minmax(140px,1.2fr)" : "", "minmax(110px,1fr)", "44px", "84px", "164px", "minmax(90px,1fr)", "minmax(200px,3fr)", "64px"]
    .filter(Boolean)
    .join(" ");

function ts(ms: number) {
  const d = new Date(ms);
  return `${d.toLocaleDateString(undefined, { month: "short", day: "numeric" })} ${d.toLocaleTimeString(undefined, { hour12: false })}.${String(d.getMilliseconds()).padStart(3, "0")}`;
}

export function MessageHeader(props: { withCheck?: boolean; tapeCol?: boolean; check?: React.ReactNode }) {
  return (
    <div className="mrow mrow--head" style={{ gridTemplateColumns: messageGrid(!!props.withCheck, !!props.tapeCol) }}>
      {props.withCheck && <span>{props.check}</span>}
      <span className="num">#</span>
      {props.tapeCol && <span>Tape</span>}
      <span>Topic</span>
      <span className="num">P</span>
      <span className="num">Offset</span>
      <span>Timestamp</span>
      <span>Key</span>
      <span>Value</span>
      <span className="num">Size</span>
    </div>
  );
}

export function MessageRow(props: {
  m: MessagePreview;
  active?: boolean;
  selected?: boolean;
  withCheck?: boolean;
  tapeName?: string;
  tapeEdited?: boolean;
  onClick?: (e: React.MouseEvent) => void;
  onCheck?: (e: React.MouseEvent) => void;
}) {
  const { m } = props;
  return (
    <div
      className={`mrow ${props.active ? "mrow--active" : ""} ${props.selected ? "mrow--selected" : ""}`}
      style={{ gridTemplateColumns: messageGrid(!!props.withCheck, props.tapeName !== undefined) }}
      onClick={props.onClick}
    >
      {props.withCheck && (
        <span
          onClick={(e) => {
            e.stopPropagation();
            props.onCheck?.(e);
          }}
        >
          <input type="checkbox" readOnly checked={!!props.selected} aria-label={`Select message ${m.seq}`} />
        </span>
      )}
      <span className="num muted">{m.seq}</span>
      {props.tapeName !== undefined && (
        <span className="ellipsis small" title={props.tapeName}>
          {props.tapeEdited && <span className="pill pill--edited">edited</span>} {props.tapeName}
        </span>
      )}
      <span className="ellipsis mono" title={m.topic}>
        {m.topic}
      </span>
      <span className="num">{m.partition}</span>
      <span className="num mono">{m.offset}</span>
      <span className="mono small">{ts(m.timestamp_ms)}</span>
      <span className="ellipsis mono" title={m.key_preview}>
        {m.key_null ? <span className="muted">null</span> : m.key_binary ? <span className="bin">{m.key_preview}</span> : m.key_preview}
      </span>
      <span className="ellipsis mono" title={m.value_binary ? "binary" : m.value_preview}>
        {m.value_null ? (
          <span className="pill pill--muted">tombstone</span>
        ) : m.value_binary ? (
          <>
            <span className="pill pill--muted">bin</span> <span className="bin">{m.value_preview}</span>
          </>
        ) : (
          m.value_preview
        )}
      </span>
      <span className="num small muted">{formatBytes(m.value_size)}</span>
    </div>
  );
}
