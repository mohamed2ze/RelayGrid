package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	APIKeyPrefix        = "rg_live_"
	WebhookSecretPrefix = "whsec_"
	DefaultMaxSkew      = 5 * time.Minute
	nonceSize           = 12
)

var (
	ErrInvalidKeyLength    = errors.New("master key must be exactly 32 bytes for AES-256-GCM")
	ErrInvalidPepperLength = errors.New("pepper must be at least 32 bytes")
	ErrInvalidSignature    = errors.New("invalid webhook signature")
	ErrTimestampSkew       = errors.New("webhook signature timestamp outside replay window")
	ErrMalformedHeader     = errors.New("malformed X-Relay-Signature header")
)

// Vault encrypts and decrypts webhook signing secrets using AES-256-GCM.
type Vault struct {
	aead cipher.AEAD
}

// NewVault constructs an AES-256-GCM Vault from a 32-byte master key.
func NewVault(masterKey []byte) (*Vault, error) {
	if len(masterKey) != 32 {
		return nil, ErrInvalidKeyLength
	}
	block, err := aes.NewCipher(masterKey)
	if err != nil {
		return nil, fmt.Errorf("create aes cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("create gcm: %w", err)
	}
	return &Vault{aead: aead}, nil
}

// Encrypt encrypts plaintext with a fresh random 12-byte nonce and optional AAD
// (pass endpoint ID bytes to bind ciphertext to its owning row).
func (v *Vault) Encrypt(plaintext, aad []byte) (ciphertext, nonce []byte, err error) {
	nonce = make([]byte, nonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, nil, fmt.Errorf("generate nonce: %w", err)
	}
	ciphertext = v.aead.Seal(nil, nonce, plaintext, aad)
	return ciphertext, nonce, nil
}

// Decrypt authenticates and decrypts ciphertext using nonce and optional AAD.
func (v *Vault) Decrypt(ciphertext, nonce, aad []byte) ([]byte, error) {
	if len(nonce) != nonceSize {
		return nil, fmt.Errorf("invalid nonce length %d", len(nonce))
	}
	plain, err := v.aead.Open(nil, nonce, ciphertext, aad)
	if err != nil {
		return nil, fmt.Errorf("decrypt secret: %w", err)
	}
	return plain, nil
}

// KeyHasher computes keyed HMAC-SHA256 digests for API keys.
type KeyHasher struct {
	pepper []byte
}

// NewKeyHasher creates a KeyHasher using at least 32 bytes of server pepper.
func NewKeyHasher(pepper []byte) (*KeyHasher, error) {
	if len(pepper) < 32 {
		return nil, ErrInvalidPepperLength
	}
	copied := make([]byte, len(pepper))
	copy(copied, pepper)
	return &KeyHasher{pepper: copied}, nil
}

// Hash returns the HMAC-SHA256 digest of rawKey.
func (h *KeyHasher) Hash(rawKey string) []byte {
	mac := hmac.New(sha256.New, h.pepper)
	_, _ = mac.Write([]byte(rawKey))
	return mac.Sum(nil)
}

// Equal performs constant-time comparison between expected and candidate hashes.
func EqualHash(a, b []byte) bool {
	return hmac.Equal(a, b)
}

// GenerateAPIKey generates a cryptographically random API key and its short display prefix.
func GenerateAPIKey() (rawKey, prefix string, err error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", "", fmt.Errorf("generate api key entropy: %w", err)
	}
	rawKey = APIKeyPrefix + base64.RawURLEncoding.EncodeToString(buf)
	prefix = rawKey[:14]
	return rawKey, prefix, nil
}

// GenerateWebhookSecret generates a new random whsec_ signing secret.
func GenerateWebhookSecret() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate webhook secret entropy: %w", err)
	}
	return WebhookSecretPrefix + base64.RawURLEncoding.EncodeToString(buf), nil
}

// SignWebhook computes the X-Relay-Signature header value: t=<unix>,v1=<hex>.
func SignWebhook(secret string, ts time.Time, rawBody []byte) (header string, unixStr string) {
	unixStr = strconv.FormatInt(ts.UTC().Unix(), 10)
	sig := computeWebhookMAC(secret, unixStr, rawBody)
	return fmt.Sprintf("t=%s,v1=%s", unixStr, hex.EncodeToString(sig)), unixStr
}

// VerifyWebhookSignature validates X-Relay-Signature (t=<unix>,v1=<hex>) within maxSkew.
func VerifyWebhookSignature(secret, header string, rawBody []byte, now time.Time, maxSkew time.Duration) error {
	if maxSkew <= 0 {
		maxSkew = DefaultMaxSkew
	}
	tsStr, sigHexes, err := parseSignatureHeader(header)
	if err != nil {
		return err
	}
	tsUnix, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil {
		return ErrMalformedHeader
	}
	diff := now.UTC().Sub(time.Unix(tsUnix, 0).UTC())
	if diff < 0 {
		diff = -diff
	}
	if diff > maxSkew {
		return ErrTimestampSkew
	}
	expected := computeWebhookMAC(secret, tsStr, rawBody)
	for _, candidateHex := range sigHexes {
		candidate, err := hex.DecodeString(candidateHex)
		if err != nil {
			continue
		}
		if hmac.Equal(expected, candidate) {
			return nil
		}
	}
	return ErrInvalidSignature
}

func computeWebhookMAC(secret, unixStr string, rawBody []byte) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(unixStr))
	_, _ = mac.Write([]byte{'.'})
	_, _ = mac.Write(rawBody)
	return mac.Sum(nil)
}

func parseSignatureHeader(header string) (ts string, v1Sigs []string, err error) {
	parts := strings.Split(strings.TrimSpace(header), ",")
	for _, part := range parts {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || v == "" {
			continue
		}
		switch k {
		case "t":
			if ts != "" {
				return "", nil, ErrMalformedHeader
			}
			ts = v
		case "v1":
			v1Sigs = append(v1Sigs, v)
		}
	}
	if ts == "" || len(v1Sigs) == 0 {
		return "", nil, ErrMalformedHeader
	}
	return ts, v1Sigs, nil
}
