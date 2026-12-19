package secrets

import (
	"bytes"
	"errors"
	"testing"
)

func key(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }

func TestRoundTrip(t *testing.T) {
	c, err := New(key(1))
	if err != nil {
		t.Fatal(err)
	}
	ct, err := c.Encrypt([]byte("hunter2"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(ct, []byte("hunter2")) {
		t.Fatal("ciphertext contains plaintext")
	}
	pt, err := c.Decrypt(c.KeyID(), ct)
	if err != nil || string(pt) != "hunter2" {
		t.Fatalf("got %q, %v", pt, err)
	}
	ct2, _ := c.Encrypt([]byte("hunter2"))
	if bytes.Equal(ct, ct2) {
		t.Fatal("nonce reuse: identical ciphertexts")
	}
}

func TestWrongKey(t *testing.T) {
	a, _ := New(key(1))
	b, _ := New(key(2))
	ct, _ := a.Encrypt([]byte("x"))
	if _, err := b.Decrypt(a.KeyID(), ct); err == nil {
		t.Fatal("expected key-id mismatch error")
	}
	if _, err := b.Decrypt("", ct); err == nil {
		t.Fatal("expected authentication failure")
	}
}

func TestNoKey(t *testing.T) {
	c, err := New(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Encrypt([]byte("x")); !errors.Is(err, ErrNoKey) {
		t.Fatalf("want ErrNoKey, got %v", err)
	}
}

func TestBadKeyLength(t *testing.T) {
	if _, err := New([]byte("short")); err == nil {
		t.Fatal("expected error")
	}
}
