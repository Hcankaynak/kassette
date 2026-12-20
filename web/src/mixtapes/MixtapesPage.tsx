import { useCallback, useMemo, useState } from "react";
import { Link, useNavigate, useParams } from "react-router";
import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { api, formatNumber, formatTime, type Mixtape } from "../api";
import { VirtualList } from "../components/VirtualList";
import { MessageHeader, MessageRow, ROW_HEIGHT } from "../components/MessageRow";
import { MessagePanel } from "../tapes/MessagePanel";
import { describeFilter } from "../tapes/browse";

function useTapes() {
  const tapes = useQuery({ queryKey: ["tapes", ""], queryFn: () => api.tapes.list() });
  return useMemo(() => new Map(tapes.data?.map((t) => [t.id, t]) ?? []), [tapes.data]);
}

function useTapeNames() {
  const tapes = useTapes();
  return useMemo(() => new Map([...tapes].map(([id, t]) => [id, t.name])), [tapes]);
}

export function MixtapesPage() {
  const navigate = useNavigate();
  const mixtapes = useQuery({ queryKey: ["mixtapes"], queryFn: api.mixtapes.list });
  const names = useTapeNames();
  return (
    <div className="page">
      <div className="page-head">
        <div>
          <h1>Mixtapes</h1>
          <p className="muted">Hand-picked selections of messages from one or more tapes, replayed in timestamp order.</p>
        </div>
      </div>
      {mixtapes.error && <div className="alert alert--error">{mixtapes.error.message}</div>}
      {mixtapes.data?.length === 0 ? (
        <div className="empty">
          No mixtapes yet. Open a <Link to="/tapes">tape</Link>, filter or select messages, then choose <em>Save to mixtape</em>.
        </div>
      ) : (
        <div className="table-wrap">
          <table className="table table--clickable">
            <thead>
              <tr>
                <th>Name</th>
                <th>From tapes</th>
                <th className="num">Messages</th>
                <th>Updated</th>
              </tr>
            </thead>
            <tbody>
              {mixtapes.data?.map((m) => (
                <tr key={m.id} onClick={() => navigate(`/mixtapes/${m.id}`)}>
                  <td>
                    <Link to={`/mixtapes/${m.id}`} className="strong" onClick={(e) => e.stopPropagation()}>
                      {m.name}
                    </Link>
                    {m.description && <div className="small muted">{m.description}</div>}
                  </td>
                  <td className="small">{[...new Set(m.parts.map((p) => names.get(p.tape_id) ?? `#${p.tape_id}`))].join(", ")}</td>
                  <td className="num">{formatNumber(m.record_count)}</td>
                  <td className="small">{formatTime(m.updated_at)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}

function MixtapeEditDrawer(props: { m: Mixtape; onClose: () => void }) {
  const qc = useQueryClient();
  const names = useTapeNames();
  const [name, setName] = useState(props.m.name);
  const [description, setDescription] = useState(props.m.description);
  const [parts, setParts] = useState(props.m.parts);
  const count = useQuery({ queryKey: ["mixtape-count", JSON.stringify(parts)], queryFn: () => api.mixtapes.count(parts), enabled: parts.length > 0 });
  const save = useMutation({
    mutationFn: () => api.mixtapes.update(props.m.id, { name, description, parts }),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["mixtapes"] });
      qc.invalidateQueries({ queryKey: ["mixtape", props.m.id] });
      qc.invalidateQueries({ queryKey: ["mixtape-messages", props.m.id] });
      props.onClose();
    },
  });
  return (
    <div className="drawer-backdrop" onClick={props.onClose}>
      <div className="drawer" onClick={(e) => e.stopPropagation()}>
        <div className="drawer-head">
          <h2>Edit mixtape</h2>
          <button className="btn btn--ghost" onClick={props.onClose} aria-label="Close">
            ✕
          </button>
        </div>
        <div className="drawer-body">
          <label className="field">
            <span className="field-label">Name</span>
            <input value={name} onChange={(e) => setName(e.target.value)} />
          </label>
          <label className="field">
            <span className="field-label">Description</span>
            <textarea rows={3} value={description} onChange={(e) => setDescription(e.target.value)} />
          </label>
          <div className="field">
            <span className="field-label">Parts</span>
            {parts.map((p, i) => (
              <div key={i} className="part-row">
                <div>
                  <div className="strong small">{names.get(p.tape_id) ?? `Tape #${p.tape_id}`}</div>
                  <div className="small muted">{describeFilter(p.filter)}</div>
                </div>
                <button className="btn btn--sm btn--ghost" onClick={() => setParts(parts.filter((_, j) => j !== i))}>
                  Remove
                </button>
              </div>
            ))}
            <span className="field-hint">{parts.length ? `${formatNumber(count.data ?? 0)} messages after this change` : "A mixtape needs at least one part."}</span>
          </div>
          {save.error && <div className="alert alert--error">{save.error.message}</div>}
        </div>
        <div className="drawer-foot">
          <button className="btn btn--primary" disabled={save.isPending || parts.length === 0} onClick={() => save.mutate()}>
            Save
          </button>
          <button className="btn" onClick={props.onClose}>
            Cancel
          </button>
        </div>
      </div>
    </div>
  );
}

export function MixtapePage() {
  const id = Number(useParams().id);
  const navigate = useNavigate();
  const qc = useQueryClient();
  const tapes = useTapes();
  const names = useTapeNames();
  const mix = useQuery({ queryKey: ["mixtape", id], queryFn: () => api.mixtapes.get(id) });
  const pages = useInfiniteQuery({
    queryKey: ["mixtape-messages", id, mix.data?.updated_at],
    queryFn: ({ pageParam }) => api.mixtapes.messages(id, pageParam),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor,
    enabled: !!mix.data,
  });
  const items = useMemo(() => pages.data?.pages.flatMap((p) => p.items) ?? [], [pages.data]);
  const [active, setActive] = useState<{ tape: number; seq: number } | null>(null);
  const [editing, setEditing] = useState(false);
  const remove = useMutation({
    mutationFn: () => api.mixtapes.remove(id),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["mixtapes"] });
      navigate("/mixtapes");
    },
  });
  const { hasNextPage, isFetchingNextPage, fetchNextPage } = pages;
  const loadMore = useCallback(() => {
    if (hasNextPage && !isFetchingNextPage) fetchNextPage();
  }, [hasNextPage, isFetchingNextPage, fetchNextPage]);

  const m = mix.data;
  if (mix.error) return <div className="alert alert--error">{mix.error.message}</div>;
  if (!m) return <div className="muted">Loading…</div>;
  const activeIndex = active ? items.findIndex((x) => x.tape_id === active.tape && x.seq === active.seq) : -1;

  return (
    <div className="page page--browser">
      <div className="page-head">
        <div>
          <div className="small muted">
            <Link to="/mixtapes">Mixtapes</Link> /
          </div>
          <h1>{m.name}</h1>
          {m.description && <p className="muted">{m.description}</p>}
        </div>
        <div className="row-inline">
          <button className="btn btn--primary" onClick={() => navigate(`/play?mixtape=${m.id}`)}>
            ▶ Play
          </button>
          <a className="btn" href={api.mixtapes.exportUrl(m.id)} download title="Download in play order as Parquet">
            Export
          </a>
          <button className="btn" onClick={() => setEditing(true)}>
            Edit
          </button>
          <button
            className="btn btn--danger"
            disabled={remove.isPending}
            onClick={() => confirm(`Delete mixtape "${m.name}"? Its tapes are not affected.`) && remove.mutate()}
          >
            Delete
          </button>
        </div>
      </div>
      <div className="stats">
        <div className="stat">
          <span className="stat-label">Messages</span>
          <span className="stat-value">{formatNumber(m.record_count)}</span>
        </div>
        <div className="stat stat--wide">
          <span className="stat-label">Parts</span>
          {m.parts.map((p, i) => (
            <span key={i} className="stat-sub">
              <Link to={`/tapes/${p.tape_id}`}>{names.get(p.tape_id) ?? `Tape #${p.tape_id}`}</Link>: {describeFilter(p.filter)}
            </span>
          ))}
        </div>
      </div>
      {remove.error && <div className="alert alert--error">{remove.error.message}</div>}
      {pages.error && <div className="alert alert--error">{pages.error.message}</div>}
      <p className="small muted">Messages in replay order: by timestamp across all tapes.</p>
      <div className={`browser ${active ? "browser--split" : ""}`}>
        <div className="browser-list">
          <MessageHeader tapeCol />
          <VirtualList
            items={items}
            rowHeight={ROW_HEIGHT}
            height="calc(100vh - 330px)"
            onNearEnd={loadMore}
            scrollToIndex={activeIndex}
            row={(x) => (
              <MessageRow
                m={x}
                tapeName={names.get(x.tape_id) ?? `#${x.tape_id}`}
                tapeEdited={tapes.get(x.tape_id)?.kind === "edited"}
                active={active?.tape === x.tape_id && active.seq === x.seq}
                onClick={() => setActive({ tape: x.tape_id, seq: x.seq })}
              />
            )}
            footer={(pages.isLoading || isFetchingNextPage) && <div className="small muted" style={{ padding: 10 }}>Loading…</div>}
          />
        </div>
        {active && <MessagePanel tapeId={active.tape} seq={active.seq} onClose={() => setActive(null)} />}
      </div>
      {editing && <MixtapeEditDrawer m={m} onClose={() => setEditing(false)} />}
    </div>
  );
}
