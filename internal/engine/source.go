package engine

import (
	"container/heap"
	"context"
	"fmt"
	"sort"

	"kassette/internal/store"
)

// SourceRef names what to play: exactly one of a tape or a mixtape.
type SourceRef struct {
	TapeID    int64 `json:"tape_id,omitempty"`
	MixtapeID int64 `json:"mixtape_id,omitempty"`
}

// Validate checks that exactly one source is set.
func (r SourceRef) Validate() error {
	if (r.TapeID > 0) == (r.MixtapeID > 0) {
		return &store.ValidationError{Field: "source", Message: "choose a tape or a mixtape"}
	}
	return nil
}

// SourceTopic summarizes one source topic.
type SourceTopic struct {
	Topic string `json:"topic"`
	// Partitions is the highest source partition used + 1: the number of
	// partitions a target topic needs when partitions are kept.
	Partitions int   `json:"partitions"`
	Count      int64 `json:"count"`
}

// Source is a resolved tape or mixtape, ready to be read in play order.
type Source struct {
	Ref     SourceRef     `json:"ref"`
	Kind    string        `json:"kind"` // tape | mixtape
	Name    string        `json:"name"`
	Count   int64         `json:"count"`
	TsMinMs int64         `json:"ts_min_ms"`
	TsMaxMs int64         `json:"ts_max_ms"`
	Topics  []SourceTopic `json:"topics"`

	Parts   []store.MixtapePart `json:"-"`
	Streams []store.Stream      `json:"-"`
}

// SpanMs is the time range covered by the source.
func (s *Source) SpanMs() int64 { return s.TsMaxMs - s.TsMinMs }

// LoadSource resolves ref and lists its streams.
func LoadSource(ctx context.Context, st store.Store, ref SourceRef) (Source, error) {
	if err := ref.Validate(); err != nil {
		return Source{}, err
	}
	src := Source{Ref: ref}
	tapeIDs := []int64{}
	if ref.TapeID > 0 {
		src.Kind = "tape"
		src.Parts = []store.MixtapePart{{TapeID: ref.TapeID}}
		tapeIDs = append(tapeIDs, ref.TapeID)
	} else {
		m, err := st.Mixtapes().Get(ctx, ref.MixtapeID)
		if err != nil {
			return src, err
		}
		src.Kind, src.Name, src.Parts = "mixtape", m.Name, m.Parts
		seen := map[int64]bool{}
		for _, p := range m.Parts {
			if !seen[p.TapeID] {
				seen[p.TapeID] = true
				tapeIDs = append(tapeIDs, p.TapeID)
			}
		}
	}
	for _, id := range tapeIDs {
		t, err := st.Tapes().Get(ctx, id)
		if err != nil {
			return src, fmt.Errorf("tape %d: %w", id, err)
		}
		if t.Status == store.TapeRecording || t.Status == store.TapeImporting {
			return src, &store.ValidationError{Field: "source",
				Message: fmt.Sprintf("tape %q is still %s; wait until it finishes", t.Name, t.Status)}
		}
		if ref.TapeID > 0 {
			src.Name = t.Name
		}
	}

	streams, err := st.Mixtapes().Streams(ctx, src.Parts)
	if err != nil {
		return src, err
	}
	src.Streams = streams
	byTopic := map[string]*SourceTopic{}
	for i, s := range streams {
		src.Count += s.Count
		if i == 0 || s.TsMinMs < src.TsMinMs {
			src.TsMinMs = s.TsMinMs
		}
		if i == 0 || s.TsMaxMs > src.TsMaxMs {
			src.TsMaxMs = s.TsMaxMs
		}
		t := byTopic[s.Topic]
		if t == nil {
			t = &SourceTopic{Topic: s.Topic}
			byTopic[s.Topic] = t
		}
		t.Count += s.Count
		if int(s.Partition)+1 > t.Partitions {
			t.Partitions = int(s.Partition) + 1
		}
	}
	src.Topics = make([]SourceTopic, 0, len(byTopic))
	for _, t := range byTopic {
		src.Topics = append(src.Topics, *t)
	}
	sort.Slice(src.Topics, func(i, j int) bool { return src.Topics[i].Topic < src.Topics[j].Topic })
	return src, nil
}

// StreamReader reads one stream in seq order. store.MixtapeRepo satisfies it.
type StreamReader interface {
	StreamMessages(ctx context.Context, parts []store.MixtapePart, s store.StreamKey, afterSeq int64, limit int) ([]store.Message, error)
}

// Merger yields a source's messages in play order.
//
// Each stream (tape, topic, partition) is read in its own recorded order,
// and the streams are merged by timestamp with a heap. Ties are broken by
// topic, partition and tape. This gives cross-topic timestamp order while
// never reordering messages within a partition, even when producer
// timestamps inside a partition go backwards.
type Merger struct {
	r       StreamReader
	parts   []store.MixtapePart
	page    int
	h       cursorHeap
	pending []*cursor // not loaded yet
}

type cursor struct {
	key   store.StreamKey
	buf   []store.Message
	pos   int
	after int64
	eof   bool
}

func (c *cursor) head() *store.Message { return &c.buf[c.pos] }

// fill loads the next page; it reports false when the stream is exhausted.
func (c *cursor) fill(ctx context.Context, m *Merger) (bool, error) {
	if c.eof {
		return false, nil
	}
	msgs, err := m.r.StreamMessages(ctx, m.parts, c.key, c.after, m.page)
	if err != nil {
		return false, err
	}
	if len(msgs) < m.page {
		c.eof = true
	}
	if len(msgs) == 0 {
		return false, nil
	}
	c.buf, c.pos, c.after = msgs, 0, msgs[len(msgs)-1].Seq
	return true, nil
}

// NewMerger opens a merge over the source's streams. pageSize is the number
// of messages buffered per stream (0 picks a size from the stream count).
func NewMerger(r StreamReader, src *Source, pageSize int) *Merger {
	if pageSize <= 0 {
		// Bound memory: about 64k buffered messages in all.
		pageSize = 65536 / max(1, len(src.Streams))
		pageSize = min(max(pageSize, 100), 5000)
	}
	m := &Merger{r: r, parts: src.Parts, page: pageSize}
	for _, s := range src.Streams {
		m.pending = append(m.pending, &cursor{key: s.StreamKey, after: -1})
	}
	return m
}

// Next returns the next message in play order; ok is false at the end.
// The returned message is valid until the following call.
func (m *Merger) Next(ctx context.Context) (msg store.Message, ok bool, err error) {
	if m.pending != nil {
		for _, c := range m.pending {
			has, err := c.fill(ctx, m)
			if err != nil {
				return msg, false, err
			}
			if has {
				m.h = append(m.h, c)
			}
		}
		m.pending = nil
		heap.Init(&m.h)
	}
	if len(m.h) == 0 {
		return msg, false, nil
	}
	c := m.h[0]
	msg = *c.head()
	c.pos++
	if c.pos == len(c.buf) {
		has, err := c.fill(ctx, m)
		if err != nil {
			return msg, false, err
		}
		if !has {
			heap.Pop(&m.h)
			return msg, true, nil
		}
	}
	heap.Fix(&m.h, 0)
	return msg, true, nil
}

type cursorHeap []*cursor

func (h cursorHeap) Len() int { return len(h) }
func (h cursorHeap) Less(i, j int) bool {
	a, b := h[i].head(), h[j].head()
	switch {
	case a.TimestampMs != b.TimestampMs:
		return a.TimestampMs < b.TimestampMs
	case a.Topic != b.Topic:
		return a.Topic < b.Topic
	case a.Partition != b.Partition:
		return a.Partition < b.Partition
	case a.TapeID != b.TapeID:
		return a.TapeID < b.TapeID
	}
	return a.Seq < b.Seq
}
func (h cursorHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *cursorHeap) Push(x any)   { *h = append(*h, x.(*cursor)) }
func (h *cursorHeap) Pop() any {
	old := *h
	c := old[len(old)-1]
	*h = old[:len(old)-1]
	return c
}
