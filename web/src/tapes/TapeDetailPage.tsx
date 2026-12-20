import { useCallback, useEffect, useMemo, useState } from "react";
import { Link, useNavigate, useParams } from "react-router";
import { useInfiniteQuery, useQuery } from "@tanstack/react-query";
import { api, formatBytes, formatNumber, formatTime, type Message, type MessageFilter, type MixtapePart } from "../api";
import { StatusPill } from "../components/StatusPill";
import { VirtualList } from "../components/VirtualList";
import { MessageHeader, MessageRow, ROW_HEIGHT } from "../components/MessageRow";
import { SaveToMixtapeDialog } from "../mixtapes/SaveToMixtapeDialog";
import { EditCopyDialog } from "./EditCopyDialog";
import { MessagePanel } from "./MessagePanel";
import { TapeEditDrawer, useTapeActions } from "./actions";
import { contains, emptyFilter, isEmptyFilter, selectRange, size, toFilter, toLocalInput, toggle, type FilterForm, type Ranges } from "./browse";

function FilterBar(props: { topics: string[]; tsMin: number; tsMax: number; onApply: (f: MessageFilter) => void }) {
  const [f, setF] = useState<FilterForm>(emptyFilter);
  const [more, setMore] = useState(false);
  const set = <K extends keyof FilterForm>(k: K, v: FilterForm[K]) => setF({ ...f, [k]: v });
  const apply = (next = f) => props.onApply(toFilter(next));
  return (
    <form
      className="filter-bar"
      onSubmit={(e) => {
        e.preventDefault();
        apply();
      }}
    >
      <div className="filter-row">
        <select
          value={f.topics[0] ?? ""}
          onChange={(e) => {
            const next = { ...f, topics: e.target.value ? [e.target.value] : [] };
            setF(next);
            apply(next);
          }}
          aria-label="Topic"
          style={{ maxWidth: 220 }}
        >
          <option value="">All topics</option>
          {props.topics.map((t) => (
            <option key={t}>{t}</option>
          ))}
        </select>
        <input style={{ width: 90 }} placeholder="Partition" value={f.partition} onChange={(e) => set("partition", e.target.value)} inputMode="numeric" />
        <div className="joined">
          <select value={f.keyMode} onChange={(e) => set("keyMode", e.target.value as FilterForm["keyMode"])} aria-label="Key match">
            <option value="exact">Key is</option>
            <option value="prefix">Key starts with</option>
            <option value="contains">Key contains</option>
          </select>
          <input className="mono" placeholder="key" value={f.key} onChange={(e) => set("key", e.target.value)} />
        </div>
        <input className="grow" placeholder="Value contains text…" value={f.text} onChange={(e) => set("text", e.target.value)} />
        <button className="btn btn--ghost btn--sm" type="button" onClick={() => setMore(!more)}>
          {more ? "Fewer filters" : "More filters"}
        </button>
        <button className="btn btn--primary" type="submit">
          Apply
        </button>
        <button
          className="btn"
          type="button"
          onClick={() => {
            setF(emptyFilter);
            apply(emptyFilter);
          }}
        >
          Clear
        </button>
      </div>
      {more && (
        <div className="filter-row">
          <label className="inline-label">
            From
            <input type="datetime-local" step="1" value={f.from} min={props.tsMin ? toLocalInput(props.tsMin) : undefined} onChange={(e) => set("from", e.target.value)} />
          </label>
          <label className="inline-label">
            Before
            <input type="datetime-local" step="1" value={f.to} onChange={(e) => set("to", e.target.value)} />
          </label>
          <div className="joined grow">
            <input className="mono" placeholder="JSONPath, e.g. $.order.status" value={f.jsonpath} onChange={(e) => set("jsonpath", e.target.value)} />
            <label className="check small joined-check">
              <input type="checkbox" checked={f.jsonEqOn} onChange={(e) => set("jsonEqOn", e.target.checked)} /> equals
            </label>
            <input className="mono" placeholder={f.jsonEqOn ? "value" : "(exists)"} disabled={!f.jsonEqOn} value={f.jsonEq} onChange={(e) => set("jsonEq", e.target.value)} />
          </div>
        </div>
      )}
    </form>
  );
}

export function TapeDetailPage() {
  const id = Number(useParams().id);
  const navigate = useNavigate();
  const tape = useQuery({
    queryKey: ["tape", id],
    queryFn: () => api.tapes.get(id),
    refetchInterval: (q) => (q.state.data?.status === "recording" ? 2000 : false),
  });
  const [filter, setFilter] = useState<MessageFilter>({});
  const [activeSeq, setActiveSeq] = useState<number | null>(null);
  const [sel, setSel] = useState<Ranges>([]);
  const [allMatching, setAllMatching] = useState(false);
  const [anchor, setAnchor] = useState<number | null>(null);
  const [editing, setEditing] = useState<Message | null>(null);
  const [editMeta, setEditMeta] = useState(false);
  const [saveParts, setSaveParts] = useState<{ parts: MixtapePart[]; count: number } | null>(null);
  const [notice, setNotice] = useState<React.ReactNode>(null);
  const { remove, duplicate } = useTapeActions(() => navigate("/tapes"));

  const filterKey = JSON.stringify(filter);
  const pages = useInfiniteQuery({
    queryKey: ["tape-messages", id, filterKey],
    queryFn: ({ pageParam }) => api.tapes.messages(id, filter, pageParam),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor,
  });
  const count = useQuery({ queryKey: ["tape-count", id, filterKey], queryFn: () => api.tapes.count(id, filter) });
  const items = useMemo(() => pages.data?.pages.flatMap((p) => p.items) ?? [], [pages.data]);
  const visibleSeqs = useMemo(() => items.map((m) => m.seq), [items]);

  const { hasNextPage, isFetchingNextPage, fetchNextPage } = pages;
  const loadMore = useCallback(() => {
    if (hasNextPage && !isFetchingNextPage) fetchNextPage();
  }, [hasNextPage, isFetchingNextPage, fetchNextPage]);

  // Reset selection when the filter changes.
  useEffect(() => {
    setAllMatching(false);
    setSel([]);
    setAnchor(null);
  }, [filterKey]);

  // Arrow keys move through messages while the detail panel is open.
  const activeIndex = activeSeq === null ? -1 : items.findIndex((m) => m.seq === activeSeq);
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (activeSeq === null || editing || (e.target as HTMLElement).closest("input, textarea, select")) return;
      if (e.key === "Escape") setActiveSeq(null);
      if (e.key !== "ArrowDown" && e.key !== "ArrowUp") return;
      e.preventDefault();
      const next = items[activeIndex + (e.key === "ArrowDown" ? 1 : -1)];
      if (next) setActiveSeq(next.seq);
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [activeSeq, activeIndex, items, editing]);

  const t = tape.data;
  if (tape.error) return <div className="alert alert--error">{tape.error.message}</div>;
  if (!t) return <div className="muted">Loading…</div>;

  const selectedCount = allMatching ? (count.data ?? 0) : size(sel);
  const onCheck = (seq: number, shift: boolean) => {
    if (allMatching) {
      setAllMatching(false);
      setSel([]);
      return;
    }
    setSel(shift && anchor !== null ? selectRange(sel, visibleSeqs, anchor, seq) : toggle(sel, seq));
    setAnchor(seq);
  };
  const selectionParts = (): MixtapePart[] => [{ tape_id: id, filter: allMatching ? filter : { seqs: sel } }];
  const loadedAllSelected = !allMatching && items.length > 0 && items.every((m) => contains(sel, m.seq));

  return (
    <div className="page page--browser">
      <div className="page-head">
        <div>
          <div className="small muted">
            <Link to="/tapes">Tapes</Link> /
          </div>
          <h1 className="row-inline">
            {t.name} <StatusPill status={t.status} />
            {t.kind !== "recorded" && <span className="pill pill--muted">{t.kind}</span>}
          </h1>
          {t.description && <p className="muted">{t.description}</p>}
          {t.parent_tape_id && (
            <p className="small muted">
              {t.kind === "edited" ? "Edited copies from " : "Copy of "}
              <Link to={`/tapes/${t.parent_tape_id}`}>tape #{t.parent_tape_id}</Link>
            </p>
          )}
        </div>
        <div className="row-inline">
          <button
            className="btn btn--primary"
            disabled={t.status === "recording" || t.status === "importing" || t.record_count === 0}
            onClick={() => navigate(`/play?tape=${t.id}`)}
          >
            ▶ Play
          </button>
          {t.status === "recording" || t.status === "importing" ? (
            <button className="btn" disabled>
              Export
            </button>
          ) : (
            <a className="btn" href={api.tapes.exportUrl(t.id)} download title="Download as Parquet (readable with DuckDB)">
              Export
            </a>
          )}
          <button className="btn" onClick={() => setEditMeta(true)}>
            Rename / tags
          </button>
          <button
            className="btn"
            disabled={duplicate.isPending || t.status === "recording"}
            onClick={() => duplicate.mutate(t, { onSuccess: (d) => navigate(`/tapes/${d.id}`) })}
          >
            Duplicate
          </button>
          <button className="btn btn--danger" disabled={remove.isPending || t.status === "recording"} onClick={() => remove.mutate(t)}>
            Delete
          </button>
        </div>
      </div>
      {(remove.error || duplicate.error) && <div className="alert alert--error">{(remove.error || duplicate.error)!.message}</div>}

      <div className="stats">
        <div className="stat">
          <span className="stat-label">Messages</span>
          <span className="stat-value">{formatNumber(t.record_count)}</span>
        </div>
        <div className="stat">
          <span className="stat-label">Size</span>
          <span className="stat-value">{formatBytes(t.size_bytes)}</span>
        </div>
        <div className="stat">
          <span className="stat-label">Topics</span>
          <span className="stat-value">{t.topics.length}</span>
          <span className="stat-sub mono">{t.topics.map((x) => `${x.topic} (${formatNumber(x.record_count)})`).join(" · ")}</span>
        </div>
        <div className="stat">
          <span className="stat-label">Message time range</span>
          <span className="stat-sub">{t.ts_min_ms ? `${formatTime(t.ts_min_ms)} → ${formatTime(t.ts_max_ms)}` : "—"}</span>
        </div>
        <div className="stat">
          <span className="stat-label">Source</span>
          <span className="stat-sub">{t.source_connection_name || "—"}</span>
          <span className="stat-sub muted">recorded {formatTime(t.created_at)}</span>
        </div>
      </div>

      <FilterBar topics={t.topics.map((x) => x.topic)} tsMin={t.ts_min_ms} tsMax={t.ts_max_ms} onApply={setFilter} />

      <div className="sel-bar">
        <span className="small">
          {count.isFetching && count.data === undefined ? (
            "Counting…"
          ) : count.error ? (
            <span className="bad">{count.error.message}</span>
          ) : (
            <>
              <strong>{formatNumber(count.data ?? 0)}</strong> {isEmptyFilter(filter) ? "messages" : "match the filter"}
            </>
          )}
        </span>
        {selectedCount > 0 && (
          <span className="small">
            · <strong>{formatNumber(selectedCount)}</strong> selected{allMatching && " (all matching)"}
          </span>
        )}
        {loadedAllSelected && (count.data ?? 0) > items.length && (
          <button className="btn btn--sm btn--link" onClick={() => setAllMatching(true)}>
            Select all {formatNumber(count.data ?? 0)} matching
          </button>
        )}
        <div className="spacer" />
        {notice && <span className="small ok">{notice}</span>}
        {selectedCount > 0 && (
          <button
            className="btn btn--sm"
            onClick={() => {
              setSel([]);
              setAllMatching(false);
            }}
          >
            Clear selection
          </button>
        )}
        <button
          className="btn btn--sm"
          disabled={!count.data}
          title="Save every message that matches the current filter"
          onClick={() => setSaveParts({ parts: [{ tape_id: id, filter }], count: count.data ?? 0 })}
        >
          Save {isEmptyFilter(filter) ? "all" : "filtered"} to mixtape
        </button>
        <button className="btn btn--sm btn--primary" disabled={selectedCount === 0} onClick={() => setSaveParts({ parts: selectionParts(), count: selectedCount })}>
          Save selection to mixtape
        </button>
      </div>

      {pages.error && <div className="alert alert--error">{pages.error.message}</div>}
      <div className={`browser ${activeSeq !== null ? "browser--split" : ""}`}>
        <div className="browser-list">
          <MessageHeader
            withCheck
            check={
              <input
                type="checkbox"
                aria-label="Select all loaded"
                checked={allMatching || loadedAllSelected}
                onChange={(e) => {
                  setAllMatching(false);
                  setSel(e.target.checked ? selectRange([], visibleSeqs, visibleSeqs[0], visibleSeqs[visibleSeqs.length - 1]) : []);
                }}
              />
            }
          />
          {items.length === 0 && !pages.isLoading ? (
            <div className="empty empty--flat">{isEmptyFilter(filter) ? "This tape has no messages." : "No messages match the filter."}</div>
          ) : (
            <VirtualList
              items={items}
              rowHeight={ROW_HEIGHT}
              height="calc(100vh - 380px)"
              onNearEnd={loadMore}
              scrollToIndex={activeIndex}
              row={(m) => (
                <MessageRow
                  m={m}
                  withCheck
                  active={m.seq === activeSeq}
                  selected={allMatching || contains(sel, m.seq)}
                  onClick={(e) => (e.shiftKey || e.metaKey || e.ctrlKey ? onCheck(m.seq, e.shiftKey) : setActiveSeq(m.seq))}
                  onCheck={(e) => onCheck(m.seq, e.shiftKey)}
                />
              )}
              footer={
                (pages.isLoading || isFetchingNextPage) && <div className="small muted" style={{ padding: 10 }}>Loading…</div>
              }
            />
          )}
        </div>
        {activeSeq !== null && <MessagePanel tapeId={id} seq={activeSeq} onClose={() => setActiveSeq(null)} onEdit={setEditing} />}
      </div>
      <p className="small muted">Click a row for details (↑/↓ to move). Use the checkbox, Shift-click for a range, ⌘/Ctrl-click to toggle.</p>

      {editMeta && <TapeEditDrawer tape={t} onClose={() => setEditMeta(false)} />}
      {editing && (
        <EditCopyDialog
          tape={t}
          message={editing}
          onClose={() => setEditing(null)}
          onSaved={(et, seq) => {
            setEditing(null);
            setNotice(
              <>
                Saved copy as #{seq} in <Link to={`/tapes/${et.id}`}>{et.name}</Link>
              </>,
            );
          }}
        />
      )}
      {saveParts && (
        <SaveToMixtapeDialog
          parts={saveParts.parts}
          count={saveParts.count}
          onClose={() => setSaveParts(null)}
          onSaved={(m) => {
            setSaveParts(null);
            setSel([]);
            setAllMatching(false);
            setNotice(
              <>
                Saved to mixtape <Link to={`/mixtapes/${m.id}`}>{m.name}</Link> ({formatNumber(m.record_count)} messages)
              </>,
            );
          }}
        />
      )}
    </div>
  );
}
