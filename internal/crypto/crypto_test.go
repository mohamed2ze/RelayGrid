package crypto

import (
	"bytes"
	"crypto/rand"
	"strings"
	"testing"
	"time"
)

func TestVault_RoundTripAndAADBinding(t *testing.T) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	vault, err := NewVault(key)
	if err != nil {
		t.Fatal(err)
	}
	secret, err := GenerateWebhookSecret()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(secret, WebhookSecretPrefix) {
		t.Fatalf("expected whsec_ prefix, got %q", secret)
	}

	aad := []byte("endpoint-123")
	ct, nonce, err := vault.Encrypt([]byte(secret), aad)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(ct, []byte(secret)) {
		t.Fatal("ciphertext must not contain plaintext secret")
	}

	got, err := vault.Decrypt(ct, nonce, aad)
	if err != nil {
		t.Fatalf("decrypt failed: %v", err)
	}
	if string(got) != secret {
		t.Fatalf("expected %q, got %q", secret, string(got))
	}

	if _, err := vault.Decrypt(ct, nonce, []byte("endpoint-999")); err == nil {
		t.Fatal("expected AAD mismatch decrypt error")
	}

	// Nonces must differ across encryptions of the same secret.
	_, nonce2, err := vault.Encrypt([]byte(secret), aad)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(nonce, nonce2) {
		t.Fatal("expected unique random nonces")
	}
}

func TestVault_RejectsWrongKeySize(t *testing.T) {
	if _, err := NewVault(make([]byte, 16)); err == nil {
		t.Fatal("expected error for 16-byte key")
	}
}

func TestKeyHasher_AndGenerateAPIKey(t *testing.T) {
	pepper := make([]byte, 32)
	if _, err := rand.Read(pepper); err != nil {
		t.Fatal(err)
	}
	hasher, err := NewKeyHasher(pepper)
	if err != nil {
		t.Fatal(err)
	}
	raw, prefix, err := GenerateAPIKey()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(raw, APIKeyPrefix) {
		t.Fatalf("expected %s prefix, got %q", APIKeyPrefix, raw)
	}
	if !strings.HasPrefix(raw, prefix) || len(prefix) >= len(raw) {
		t.Fatalf("unexpected prefix %q for key len %d", prefix, len(raw))
	}

	h1 := hasher.Hash(raw)
	h2 := hasher.Hash(raw)
	if !EqualHash(h1, h2) {
		t.Fatal("expected deterministic HMAC hash")
	}
	if EqualHash(h1, hasher.Hash(raw+"x")) {
		t.Fatal("expected different keys to produce different hashes")
	}
	if _, err := NewKeyHasher(make([]byte, 10)); err == nil {
		t.Fatal("expected error for short pepper")
	}
}

func TestWebhookSignature_VerifyAndReplayBounds(t *testing.T) {
	secret := "whsec_" + "test_signing_secret"
	body := []byte(`{"id":"evt_1","type":"order.paid","data":{"amount":4990}}`)
	now := time.Unix(1733500000, 0).UTC()

	header, ts := SignWebhook(secret, now, body)
	if ts != "1733500000" {
		t.Fatalf("unexpected ts %q", ts)
	}

	if err := VerifyWebhookSignature(secret, header, body, now.Add(2*time.Minute), DefaultMaxSkew); err != nil {
		t.Fatalf("expected valid signature, got %v", err)
	}

	if err := VerifyWebhookSignature(secret, header, []byte(`{"tampered":true}`), now, DefaultMaxSkew); err != ErrInvalidSignature {
		t.Fatalf("expected ErrInvalidSignature, got %v", err)
	}

	if err := VerifyWebhookSignature("whsec_wrong", header, body, now, DefaultMaxSkew); err != ErrInvalidSignature {
		t.Fatalf("expected ErrInvalidSignature for wrong secret, got %v", err)
	}

	if err := VerifyWebhookSignature(secret, header, body, now.Add(6*time.Minute), DefaultMaxSkew); err != ErrTimestampSkew {
		t.Fatalf("expected ErrTimestampSkew for stale signature, got %v", err)
	}

	if err := VerifyWebhookSignature(secret, header, body, now.Add(-6*time.Minute), DefaultMaxSkew); err != ErrTimestampSkew {
		t.Fatalf("expected ErrTimestampSkew for future signature, got %v", err)
	}

	if err := VerifyWebhookSignature(secret, "bad-header", body, now, DefaultMaxSkew); err != ErrMalformedHeader {
		t.Fatalf("expected ErrMalformedHeader, got %v", err)
	}
}
