package store

import (
	"context"
	"strings"
	"time"
)

// MixtapePart selects messages of one tape: everything matching Filter
// (seq ranges included). A mixtape is the union of its parts; a message
// selected by two parts appears once.
type MixtapePart struct {
	TapeID int64         `json:"tape_id"`
	Filter MessageFilter `json:"filter"`
}

// Mixtape is a saved selection of messages from one or more tapes.
type Mixtape struct {
	ID          int64
	Name        string
	Description string
	Parts       []MixtapePart
	RecordCount int64 // cached at save time
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// Validate normalizes and checks the mixtape.
func (m *Mixtape) Validate() error {
	m.Name = strings.TrimSpace(m.Name)
	m.Description = strings.TrimSpace(m.Description)
	if m.Name == "" {
		return &ValidationError{"name", "is required"}
	}
	if len(m.Name) > 200 {
		return &ValidationError{"name", "must be at most 200 characters"}
	}
	if len(m.Parts) == 0 {
		return &ValidationError{"parts", "select at least one message"}
	}
	for i := range m.Parts {
		if m.Parts[i].TapeID <= 0 {
			return &ValidationError{"parts.tape_id", "is required"}
		}
		if err := m.Parts[i].Filter.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// MixtapeCursor is the keyset position in a mixtape's merged order
// (timestamp, tape, seq).
type MixtapeCursor struct {
	TimestampMs int64 `json:"ts"`
	TapeID      int64 `json:"tape"`
	Seq         int64 `json:"seq"`
}

// MixtapeRepo persists mixtapes.
type MixtapeRepo interface {
	List(ctx context.Context) ([]Mixtape, error)
	Get(ctx context.Context, id int64) (Mixtape, error)
	Create(ctx context.Context, m Mixtape) (Mixtape, error)
	// Update replaces name, description and parts.
	Update(ctx context.Context, m Mixtape) (Mixtape, error)
	Delete(ctx context.Context, id int64) error
	// Messages lists the mixtape's messages merged by (timestamp, tape, seq),
	// after the cursor (nil = from the start).
	Messages(ctx context.Context, id int64, after *MixtapeCursor, limit int) ([]Message, error)
	// Count counts the distinct messages the parts select.
	Count(ctx context.Context, parts []MixtapePart) (int64, error)

	// Streams lists the ordered streams the parts select: one per
	// (tape, topic, partition), sorted by tape, topic and partition.
	// A tape source is played as a single part with an empty filter.
	Streams(ctx context.Context, parts []MixtapePart) ([]Stream, error)
	// StreamMessages reads one stream in seq order after afterSeq (-1 = from the start).
	StreamMessages(ctx context.Context, parts []MixtapePart, s StreamKey, afterSeq int64, limit int) ([]Message, error)
}

// StreamKey identifies one ordered stream of a play source.
type StreamKey struct {
	TapeID    int64  `json:"tape_id"`
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
}

// Stream describes one stream of a play source.
type Stream struct {
	StreamKey
	Count   int64 `json:"count"`
	TsMinMs int64 `json:"ts_min_ms"`
	TsMaxMs int64 `json:"ts_max_ms"`
}
