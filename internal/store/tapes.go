package store

import (
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"time"
)

// TapeStatus is the lifecycle state of a tape.
type TapeStatus string

const (
	TapeRecording  TapeStatus = "recording"
	TapeComplete   TapeStatus = "complete"
	TapeIncomplete TapeStatus = "incomplete" // cancelled, failed or interrupted; data kept
	TapeImporting  TapeStatus = "importing"
)

// TapeKind says how a tape was created.
type TapeKind string

const (
	KindRecorded  TapeKind = "recorded"
	KindImported  TapeKind = "imported"
	KindEdited    TapeKind = "edited"
	KindDuplicate TapeKind = "duplicate"
)

// TapeTopic holds per-topic statistics of a tape.
type TapeTopic struct {
	Topic       string `json:"topic"`
	Partitions  int    `json:"partitions"` // source partition count at record time
	RecordCount int64  `json:"record_count"`
	SizeBytes   int64  `json:"size_bytes"`
}

// Tape is a recording. Its messages are immutable once the tape is closed.
type Tape struct {
	ID             int64
	Name           string
	Description    string
	Status         TapeStatus
	Kind           TapeKind
	SourceConnID   int64 // 0 = none / deleted
	SourceConnName string
	ParentTapeID   int64
	TsMinMs        int64 // 0 when the tape is empty
	TsMaxMs        int64
	RecordCount    int64
	SizeBytes      int64
	Tags           []string
	Topics         []TapeTopic
	CreatedAt      time.Time
}

// Normalize trims and de-duplicates user input.
func (t *Tape) Normalize() {
	t.Name = strings.TrimSpace(t.Name)
	t.Description = strings.TrimSpace(t.Description)
	seen := map[string]bool{}
	tags := []string{}
	for _, tg := range t.Tags {
		tg = strings.TrimSpace(tg)
		if tg != "" && !seen[tg] {
			seen[tg] = true
			tags = append(tags, tg)
		}
	}
	t.Tags = tags
	if t.Kind == "" {
		t.Kind = KindRecorded
	}
	if t.Status == "" {
		t.Status = TapeRecording
	}
}

// Validate checks required fields.
func (t *Tape) Validate() error {
	if t.Name == "" {
		return &ValidationError{"name", "is required"}
	}
	if len(t.Name) > 200 {
		return &ValidationError{"name", "must be at most 200 characters"}
	}
	return nil
}

// Header is a Kafka record header. A nil Value is a null header value.
type Header struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

// Message is one recorded Kafka record. A nil Key/Value is null (distinct from empty).
type Message struct {
	TapeID      int64
	Seq         int64
	Topic       string
	Partition   int32
	Offset      int64
	TimestampMs int64
	Key         []byte
	Value       []byte
	Headers     []Header
}

// Size is the payload size used for tape statistics.
func (m *Message) Size() int64 {
	n := len(m.Key) + len(m.Value)
	for _, h := range m.Headers {
		n += len(h.Key) + len(h.Value)
	}
	return int64(n)
}

// TapeFilter filters tape listings.
type TapeFilter struct {
	Query string // substring of name or description
	Tag   string
}

// MessageQuery selects messages of one tape in seq order.
type MessageQuery struct {
	AfterSeq int64 // exclusive; -1 = from the start
	Limit    int
}

// TapeRepo persists tapes and their messages.
type TapeRepo interface {
	Create(ctx context.Context, t Tape) (Tape, error)
	Get(ctx context.Context, id int64) (Tape, error)
	List(ctx context.Context, f TapeFilter) ([]Tape, error)
	Delete(ctx context.Context, id int64) error
	// NewWriter appends messages to a tape in batched transactions. topics
	// seeds the per-topic stats (partition counts) before any message arrives.
	NewWriter(ctx context.Context, tapeID int64, topics []TapeTopic) (MessageWriter, error)
	Messages(ctx context.Context, tapeID int64, q MessageQuery) ([]Message, error)
	// MarkInterrupted sets tapes left in "recording" to "incomplete" (startup recovery).
	MarkInterrupted(ctx context.Context) (int64, error)
}

// MessageWriter appends messages; seq numbers are assigned by the writer.
// Each Append runs in one transaction and also updates the tape statistics.
type MessageWriter interface {
	Append(ctx context.Context, msgs []Message) error
	// Close sets the final status and returns the updated tape.
	Close(ctx context.Context, status TapeStatus) (Tape, error)
}

// ---------------------------------------------------------------- headers codec

// EncodeHeaders packs headers as: uvarint count, then per header
// uvarint len(key), key, uvarint len(value)+1 (0 = null), value.
// Returns nil for no headers.
func EncodeHeaders(hs []Header) []byte {
	if len(hs) == 0 {
		return nil
	}
	n := binary.MaxVarintLen64
	for _, h := range hs {
		n += 2*binary.MaxVarintLen64 + len(h.Key) + len(h.Value)
	}
	b := make([]byte, 0, n)
	b = binary.AppendUvarint(b, uint64(len(hs)))
	for _, h := range hs {
		b = binary.AppendUvarint(b, uint64(len(h.Key)))
		b = append(b, h.Key...)
		if h.Value == nil {
			b = binary.AppendUvarint(b, 0)
		} else {
			b = binary.AppendUvarint(b, uint64(len(h.Value))+1)
			b = append(b, h.Value...)
		}
	}
	return b
}

var errBadHeaders = errors.New("corrupt header encoding")

// DecodeHeaders reverses EncodeHeaders.
func DecodeHeaders(b []byte) ([]Header, error) {
	if len(b) == 0 {
		return nil, nil
	}
	read := func() (uint64, error) {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			return 0, errBadHeaders
		}
		b = b[n:]
		return v, nil
	}
	cnt, err := read()
	if err != nil || cnt > uint64(len(b)) {
		return nil, errBadHeaders
	}
	hs := make([]Header, 0, cnt)
	for i := uint64(0); i < cnt; i++ {
		kl, err := read()
		if err != nil || kl > uint64(len(b)) {
			return nil, errBadHeaders
		}
		k := string(b[:kl])
		b = b[kl:]
		vl, err := read()
		if err != nil {
			return nil, err
		}
		var v []byte
		if vl > 0 {
			vl--
			if vl > uint64(len(b)) {
				return nil, errBadHeaders
			}
			v = append([]byte{}, b[:vl]...)
			b = b[vl:]
		}
		hs = append(hs, Header{Key: k, Value: v})
	}
	if len(b) != 0 {
		return nil, errBadHeaders
	}
	return hs, nil
}
