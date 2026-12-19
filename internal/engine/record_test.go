package engine

import (
	"errors"
	"strings"
	"testing"
	"time"

	"kassette/internal/store"
)

func TestRecordParamsValidate(t *testing.T) {
	now := time.UnixMilli(1_000_000)
	base := func() RecordParams {
		return RecordParams{Name: "t", Topics: []string{" a ", ""}, Start: StartEarliest}
	}
	ok := base()
	if err := ok.Validate(now); err != nil {
		t.Fatal(err)
	}
	if len(ok.Topics) != 1 || ok.Topics[0] != "a" {
		t.Fatalf("topics not trimmed: %q", ok.Topics)
	}
	def := base()
	def.Start = ""
	if err := def.Validate(now); err != nil || def.Start != StartLatest {
		t.Fatalf("default start: %v %s", err, def.Start)
	}

	cases := []struct {
		name  string
		mod   func(*RecordParams)
		field string
	}{
		{"no name", func(p *RecordParams) { p.Name = " " }, "name"},
		{"no topics", func(p *RecordParams) { p.Topics = nil }, "topics"},
		{"both", func(p *RecordParams) { p.TopicRegex = "x" }, "topics"},
		{"bad regex", func(p *RecordParams) { p.Topics, p.TopicRegex = nil, "(" }, "topic_regex"},
		{"bad start", func(p *RecordParams) { p.Start = "middle" }, "start"},
		{"ts without from", func(p *RecordParams) { p.Start = StartTimestamp }, "from_ms"},
		{"to before from", func(p *RecordParams) { p.Start, p.FromMs, p.Stop.ToMs = StartTimestamp, 500, 400 }, "stop.to_ms"},
		{"latest + at end", func(p *RecordParams) { p.Start, p.Stop.AtEnd = StartLatest, true }, "stop.at_end"},
		{"latest + past to", func(p *RecordParams) { p.Start, p.Stop.ToMs = StartLatest, 999_000 }, "stop.to_ms"},
		{"negative", func(p *RecordParams) { p.Stop.MaxMessages = -1 }, "stop"},
	}
	for _, c := range cases {
		p := base()
		c.mod(&p)
		err := p.Validate(now)
		var ve *store.ValidationError
		if !errors.As(err, &ve) || ve.Field != c.field {
			t.Errorf("%s: want field %q, got %v", c.name, c.field, err)
		}
	}

	future := base()
	future.Start, future.Stop.ToMs = StartLatest, 2_000_000
	if err := future.Validate(now); err != nil {
		t.Fatalf("latest + future to should be valid: %v", err)
	}
	rx := base()
	rx.Topics, rx.TopicRegex = nil, `^gw\.`
	if err := rx.Validate(now); err != nil || !strings.HasPrefix(rx.TopicRegex, "^") {
		t.Fatal(err)
	}
}
