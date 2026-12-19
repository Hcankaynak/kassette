// Package secrets encrypts small secret blobs (connection passwords) at rest
// with AES-256-GCM using the key from KASSETTE_SECRET_KEY.
package secrets

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

// ErrNoKey is returned when a secret must be encrypted or decrypted but no key is configured.
var ErrNoKey = errors.New("KASSETTE_SECRET_KEY is not set; cannot store or read connection secrets")

// Cipher encrypts and decrypts secret blobs.
type Cipher interface {
	// KeyID identifies the key, stored next to ciphertext to detect key changes.
	KeyID() string
	Encrypt(plaintext []byte) ([]byte, error)
	Decrypt(keyID string, ciphertext []byte) ([]byte, error)
}

type aesGCM struct {
	aead  cipher.AEAD
	keyID string
}

// New returns an AES-256-GCM cipher. A nil/empty key yields a cipher that
// fails every operation with ErrNoKey.
func New(key []byte) (Cipher, error) {
	if len(key) == 0 {
		return noKey{}, nil
	}
	if len(key) != 32 {
		return nil, fmt.Errorf("secret key must be 32 bytes, got %d", len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(append([]byte("kassette-key-id:"), key...))
	return &aesGCM{aead: aead, keyID: hex.EncodeToString(sum[:4])}, nil
}

func (c *aesGCM) KeyID() string { return c.keyID }

// Encrypt returns nonce || ciphertext.
func (c *aesGCM) Encrypt(plaintext []byte) ([]byte, error) {
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return c.aead.Seal(nonce, nonce, plaintext, nil), nil
}

func (c *aesGCM) Decrypt(keyID string, ct []byte) ([]byte, error) {
	if keyID != "" && keyID != c.keyID {
		return nil, fmt.Errorf("secret was encrypted with key %s but the current key is %s (KASSETTE_SECRET_KEY changed?)", keyID, c.keyID)
	}
	ns := c.aead.NonceSize()
	if len(ct) < ns {
		return nil, errors.New("ciphertext too short")
	}
	pt, err := c.aead.Open(nil, ct[:ns], ct[ns:], nil)
	if err != nil {
		return nil, fmt.Errorf("decrypt secret: %w", err)
	}
	return pt, nil
}

type noKey struct{}

func (noKey) KeyID() string                          { return "" }
func (noKey) Encrypt([]byte) ([]byte, error)         { return nil, ErrNoKey }
func (noKey) Decrypt(string, []byte) ([]byte, error) { return nil, ErrNoKey }
