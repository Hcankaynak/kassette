package sqlite

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"kassette/internal/secrets"
	"kassette/internal/store"
	"kassette/internal/store/storetest"
)

func testCipher(t *testing.T) secrets.Cipher {
	c, err := secrets.New(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func open(t *testing.T, path string, c secrets.Cipher) *DB {
	t.Helper()
	db, err := Open(context.Background(), path, c)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func TestConformance(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store {
		db := open(t, filepath.Join(t.TempDir(), "k.db"), testCipher(t))
		t.Cleanup(func() { db.Close() })
		return db
	})
}

func TestReopenKeepsDataAndMigrationsIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "k.db")
	c := testCipher(t)
	db := open(t, path, c)
	conn, err := db.Connections().Create(context.Background(), store.Connection{
		Name: "x", Environment: store.EnvLocal, BootstrapServers: []string{"localhost:9092"},
		Security: store.SecSASLPlain, SASLUsername: "u", Secrets: store.ConnectionSecrets{SASLPassword: "pw"},
	})
	if err != nil {
		t.Fatal(err)
	}
	db.Close()

	db = open(t, path, c)
	defer db.Close()
	got, err := db.Connections().Get(context.Background(), conn.ID)
	if err != nil || got.Secrets.SASLPassword != "pw" {
		t.Fatalf("after reopen: %+v %v", got, err)
	}
	var mode string
	db.r.QueryRow("PRAGMA journal_mode").Scan(&mode)
	if mode != "wal" {
		t.Fatalf("journal_mode = %q, want wal", mode)
	}
}

func TestSecretsEncryptedOnDisk(t *testing.T) {
	path := filepath.Join(t.TempDir(), "k.db")
	db := open(t, path, testCipher(t))
	_, err := db.Connections().Create(context.Background(), store.Connection{
		Name: "x", Environment: store.EnvLocal, BootstrapServers: []string{"localhost:9092"},
		Security: store.SecSASLPlain, SASLUsername: "u", Secrets: store.ConnectionSecrets{SASLPassword: "very-secret-password"},
	})
	if err != nil {
		t.Fatal(err)
	}
	db.Close() // checkpoints WAL into the main file
	for _, p := range []string{path, path + "-wal"} {
		b, _ := os.ReadFile(p)
		if bytes.Contains(b, []byte("very-secret-password")) {
			t.Fatalf("plaintext secret found in %s", p)
		}
	}
}

func TestSecretsWithoutKey(t *testing.T) {
	db := open(t, filepath.Join(t.TempDir(), "k.db"), nil)
	defer db.Close()
	base := store.Connection{Name: "nokey", Environment: store.EnvLocal, BootstrapServers: []string{"localhost:9092"}}
	if _, err := db.Connections().Create(context.Background(), base); err != nil {
		t.Fatalf("connection without secrets should work without a key: %v", err)
	}
	base.Name, base.Security, base.SASLUsername = "withsecret", store.SecSASLPlain, "u"
	base.Secrets.SASLPassword = "pw"
	if _, err := db.Connections().Create(context.Background(), base); err == nil {
		t.Fatal("expected ErrNoKey")
	}
}
