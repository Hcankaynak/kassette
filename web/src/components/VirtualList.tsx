import { useEffect, useRef, useState, type ReactNode } from "react";

// Fixed-row-height windowed list. Only the visible rows (plus overscan) are
// in the DOM, so tapes with millions of messages scroll smoothly. Calls
// onNearEnd when the user scrolls close to the loaded end.
export function VirtualList<T>(props: {
  items: T[];
  rowHeight: number;
  height: number | string;
  row: (item: T, index: number) => ReactNode;
  onNearEnd?: () => void;
  footer?: ReactNode;
  scrollToIndex?: number;
}) {
  const { items, rowHeight, row, onNearEnd } = props;
  const ref = useRef<HTMLDivElement>(null);
  const [scrollTop, setScrollTop] = useState(0);
  const [viewport, setViewport] = useState(600);

  useEffect(() => {
    const el = ref.current;
    if (!el) return;
    const ro = new ResizeObserver(() => setViewport(el.clientHeight));
    ro.observe(el);
    setViewport(el.clientHeight);
    return () => ro.disconnect();
  }, []);

  useEffect(() => {
    if (!onNearEnd) return;
    if ((scrollTop + viewport) / rowHeight > items.length - 40) onNearEnd();
  }, [scrollTop, viewport, items.length, rowHeight, onNearEnd]);

  useEffect(() => {
    const el = ref.current;
    const i = props.scrollToIndex;
    if (!el || i === undefined || i < 0) return;
    const top = i * rowHeight;
    if (top < el.scrollTop) el.scrollTop = top;
    else if (top + rowHeight > el.scrollTop + el.clientHeight) el.scrollTop = top + rowHeight - el.clientHeight;
  }, [props.scrollToIndex, rowHeight]);

  const overscan = 10;
  const first = Math.max(0, Math.floor(scrollTop / rowHeight) - overscan);
  const last = Math.min(items.length, Math.ceil((scrollTop + viewport) / rowHeight) + overscan);
  const visible = [];
  for (let i = first; i < last; i++) {
    visible.push(
      <div key={i} className="vrow" style={{ top: i * rowHeight, height: rowHeight }}>
        {row(items[i], i)}
      </div>,
    );
  }
  return (
    <div ref={ref} className="vlist" style={{ height: props.height }} onScroll={(e) => setScrollTop(e.currentTarget.scrollTop)}>
      <div style={{ height: items.length * rowHeight, position: "relative" }}>{visible}</div>
      {props.footer}
    </div>
  );
}
