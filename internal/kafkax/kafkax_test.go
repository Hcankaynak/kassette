package kafkax

import (
	"context"
	"strings"
	"testing"
	"time"

	"kassette/internal/store"
)

func TestTopicMatcher(t *testing.T) {
	m, err := TopicMatcher("ORDERS", false)
	if err != nil || !m("prod.orders.v1") || m("payments") {
		t.Fatal("substring match failed")
	}
	m, err = TopicMatcher(`^gw\.(a|b)$`, true)
	if err != nil || !m("gw.a") || m("gw.c") || m("xgw.a") {
		t.Fatal("regex match failed")
	}
	if _, err := TopicMatcher("(", true); err == nil {
		t.Fatal("expected regex error")
	}
}

func TestClientOptsBuild(t *testing.T) {
	for _, sec := range []store.SecurityProtocol{store.SecPlaintext, store.SecSSL, store.SecSASLPlain, store.SecSASLScram256, store.SecSASLScram512} {
		c := store.Connection{BootstrapServers: []string{"localhost:9092"}, Security: sec, SASLUsername: "u"}
		if _, err := ClientOpts(c); err != nil {
			t.Fatalf("%s: %v", sec, err)
		}
	}
	c := store.Connection{BootstrapServers: []string{"localhost:9092"}, Security: store.SecSSL, CACert: "garbage"}
	if _, err := ClientOpts(c); err == nil || !strings.Contains(err.Error(), "ca_cert") {
		t.Fatalf("want ca_cert error, got %v", err)
	}
}

func TestUnreachableBrokerFailsFast(t *testing.T) {
	c := store.Connection{BootstrapServers: []string{"127.0.0.1:1"}, Security: store.SecPlaintext}
	a, err := NewAdmin(c)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	if _, err := a.Test(ctx); err == nil {
		t.Fatal("expected error")
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("test did not respect context deadline")
	}
}
