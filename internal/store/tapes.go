package store

import (
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"time"

	"kassette/internal/jsonpath"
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
	Filter   MessageFilter
}

// KeyMode says how MessageFilter.Key is matched.
type KeyMode string

const (
	KeyExact    KeyMode = "exact"
	KeyPrefix   KeyMode = "prefix"
	KeyContains KeyMode = "contains"
)

// MessageFilter narrows messages. Zero fields do not filter. It is also
// stored inside mixtape definitions, so its JSON form is persistent.
type MessageFilter struct {
	Topics    []string   `json:"topics,omitempty"`
	Partition *int32     `json:"partition,omitempty"`
	Key       string     `json:"key,omitempty"`
	KeyMode   KeyMode    `json:"key_mode,omitempty"` // default exact
	FromMs    int64      `json:"from_ms,omitempty"`  // inclusive
	ToMs      int64      `json:"to_ms,omitempty"`    // exclusive
	Text      string     `json:"text,omitempty"`     // substring of the value, ASCII case-insensitive
	JSONPath  string     `json:"jsonpath,omitempty"` // value must be JSON and have this path
	JSONEq    *string    `json:"jsonpath_eq,omitempty"`
	SeqRanges [][2]int64 `json:"seqs,omitempty"` // inclusive [from, to] ranges
}

// IsZero reports whether the filter matches everything.
func (f MessageFilter) IsZero() bool {
	return len(f.Topics) == 0 && f.Partition == nil && f.Key == "" && f.FromMs == 0 && f.ToMs == 0 &&
		f.Text == "" && f.JSONPath == "" && f.JSONEq == nil && len(f.SeqRanges) == 0
}

// Validate checks the filter.
func (f *MessageFilter) Validate() error {
	switch f.KeyMode {
	case "":
		f.KeyMode = KeyExact
	case KeyExact, KeyPrefix, KeyContains:
	default:
		return &ValidationError{"key_mode", "must be exact, prefix or contains"}
	}
	if f.FromMs < 0 || f.ToMs < 0 || (f.ToMs > 0 && f.FromMs >= f.ToMs) {
		return &ValidationError{"to_ms", "time range is empty or negative"}
	}
	if f.JSONEq != nil && f.JSONPath == "" {
		return &ValidationError{"jsonpath", "is required with jsonpath_eq"}
	}
	if f.JSONPath != "" {
		p, err := jsonpath.Parse(f.JSONPath)
		if err != nil {
			return &ValidationError{"jsonpath", err.Error()}
		}
		f.JSONPath = p.String()
	}
	if len(f.SeqRanges) > 10000 {
		return &ValidationError{"seqs", "too many ranges (max 10000)"}
	}
	for _, r := range f.SeqRanges {
		if r[0] < 0 || r[1] < r[0] {
			return &ValidationError{"seqs", "each range must be [from, to] with 0 <= from <= to"}
		}
	}
	return nil
}

// TapeUpdate changes tape metadata; nil fields are unchanged. Messages never change.
type TapeUpdate struct {
	Name        *string
	Description *string
	Tags        *[]string
}

// EditedMessage is a hand-edited copy of a message.
type EditedMessage struct {
	Key     []byte
	Value   []byte
	Headers []Header
}

// TapeRepo persists tapes and their messages.
type TapeRepo interface {
	Create(ctx context.Context, t Tape) (Tape, error)
	Get(ctx context.Context, id int64) (Tape, error)
	List(ctx context.Context, f TapeFilter) ([]Tape, error)
	Update(ctx context.Context, id int64, u TapeUpdate) (Tape, error)
	// Delete removes a tape and its messages. It fails with ErrConflict while
	// the tape is recording, or while mixtapes use it unless force is set
	// (force removes those mixtape parts).
	Delete(ctx context.Context, id int64, force bool) error
	// Duplicate copies a tape (metadata and messages) under a new name.
	Duplicate(ctx context.Context, id int64, name string) (Tape, error)
	CountMessages(ctx context.Context, tapeID int64, f MessageFilter) (int64, error)
	GetMessage(ctx context.Context, tapeID, seq int64) (Message, error)
	// SaveEdit stores an edited copy of message seq of tape tapeID in the
	// tape's companion "(edits)" tape, created on first use. The source tape
	// is never changed. Returns the edits tape and the new message.
	SaveEdit(ctx context.Context, tapeID, seq int64, e EditedMessage) (Tape, Message, error)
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
