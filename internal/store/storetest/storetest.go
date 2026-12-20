// Package storetest is a conformance suite for store.Store implementations.
// Every implementation (sqlite now, postgres later) runs Run from its tests.
package storetest

import (
	"context"
	"errors"
	"testing"

	"kassette/internal/store"
)

// Factory returns a fresh, empty store for one subtest.
type Factory func(t *testing.T) store.Store

// Run executes all conformance tests.
func Run(t *testing.T, newStore Factory) {
	t.Run("Connections", func(t *testing.T) { testConnections(t, newStore(t)) })
	t.Run("Settings", func(t *testing.T) { testSettings(t, newStore(t)) })
	t.Run("Tapes", func(t *testing.T) { testTapes(t, newStore(t)) })
	t.Run("TapesBigBatch", func(t *testing.T) { testBigBatch(t, newStore(t)) })
	t.Run("Jobs", func(t *testing.T) { testJobs(t, newStore(t)) })
	t.Run("Browse", func(t *testing.T) { testBrowse(t, newStore(t)) })
	t.Run("TapeMaintenanceAndMixtapes", func(t *testing.T) { testTapeMaintenance(t, newStore(t)) })
	t.Run("Streams", func(t *testing.T) { testStreams(t, newStore(t)) })
	t.Run("PingAndStats", func(t *testing.T) {
		s := newStore(t)
		if err := s.Ping(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Stats(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

func sample(name string) store.Connection {
	return store.Connection{
		Name:             name,
		Environment:      store.EnvTest,
		BootstrapServers: []string{"broker-1:9092, broker-2:9092"},
		Security:         store.SecSASLScram512,
		TLS:              true,
		SASLUsername:     "svc",
		Secrets:          store.ConnectionSecrets{SASLPassword: "s3cret", SchemaRegistryPassword: "srpw"},
	}
}

func testConnections(t *testing.T, s store.Store) {
	ctx := context.Background()
	repo := s.Connections()

	c, err := repo.Create(ctx, sample("alpha"))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if c.ID == 0 || c.CreatedAt.IsZero() {
		t.Fatalf("create did not set id/created_at: %+v", c)
	}
	if len(c.BootstrapServers) != 2 || c.BootstrapServers[1] != "broker-2:9092" {
		t.Fatalf("bootstrap not normalized: %q", c.BootstrapServers)
	}

	got, err := repo.Get(ctx, c.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Secrets.SASLPassword != "s3cret" || got.Secrets.SchemaRegistryPassword != "srpw" {
		t.Fatalf("secrets not round-tripped: %+v", got.Secrets)
	}
	if got.Security != store.SecSASLScram512 || !got.TLS || got.SASLUsername != "svc" || got.Environment != store.EnvTest {
		t.Fatalf("fields not round-tripped: %+v", got)
	}

	if _, err := repo.Create(ctx, sample("alpha")); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("duplicate name: want ErrConflict, got %v", err)
	}

	var ve *store.ValidationError
	bad := sample("bad")
	bad.Environment = "qa"
	if _, err := repo.Create(ctx, bad); !errors.As(err, &ve) || ve.Field != "environment" {
		t.Fatalf("want environment validation error, got %v", err)
	}
	bad = sample("bad")
	bad.BootstrapServers = []string{"nohostport"}
	if _, err := repo.Create(ctx, bad); !errors.As(err, &ve) || ve.Field != "bootstrap_servers" {
		t.Fatalf("want bootstrap validation error, got %v", err)
	}

	// Plaintext connections drop SASL fields.
	p := sample("plain")
	p.Security = store.SecPlaintext
	p, err = repo.Create(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	if p.SASLUsername != "" || p.TLS || p.Secrets.SASLPassword != "" {
		t.Fatalf("plaintext not normalized: %+v", p)
	}

	got.Name = "alpha-renamed"
	got.Environment = store.EnvProd
	got.Secrets.SASLPassword = "new"
	upd, err := repo.Update(ctx, got)
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if upd.Name != "alpha-renamed" || upd.Environment != store.EnvProd || upd.Secrets.SASLPassword != "new" {
		t.Fatalf("update not applied: %+v", upd)
	}

	list, err := repo.List(ctx)
	if err != nil || len(list) != 2 {
		t.Fatalf("list: %d, %v", len(list), err)
	}
	if list[0].Name != "alpha-renamed" || list[1].Name != "plain" {
		t.Fatalf("list not sorted by name: %s, %s", list[0].Name, list[1].Name)
	}

	if err := repo.Delete(ctx, c.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Get(ctx, c.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("get deleted: want ErrNotFound, got %v", err)
	}
	if err := repo.Delete(ctx, c.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("delete twice: want ErrNotFound, got %v", err)
	}
	missing := sample("missing")
	missing.ID = 9999
	if _, err := repo.Update(ctx, missing); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("update missing: want ErrNotFound, got %v", err)
	}
}

func testSettings(t *testing.T, s store.Store) {
	ctx := context.Background()
	r := s.Settings()
	if _, ok, err := r.Get(ctx, "x"); ok || err != nil {
		t.Fatalf("missing key: ok=%v err=%v", ok, err)
	}
	if err := r.Set(ctx, "x", "1"); err != nil {
		t.Fatal(err)
	}
	if err := r.Set(ctx, "x", "2"); err != nil {
		t.Fatal(err)
	}
	if v, ok, _ := r.Get(ctx, "x"); !ok || v != "2" {
		t.Fatalf("got %q %v", v, ok)
	}
	all, err := r.All(ctx)
	if err != nil || all["x"] != "2" {
		t.Fatalf("all: %v %v", all, err)
	}
}
