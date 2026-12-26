package sdk

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

const (
	// EnvelopeAlgKey marks a JSON object as a Piton E2EE encrypted payload.
	EnvelopeAlgKey = "_piton_enc"
	// AlgAES256GCM is the standard cross-language Piton E2EE algorithm identifier.
	AlgAES256GCM = "aes-256-gcm"
)

// PayloadCodec encrypts/decrypts workflow inputs, step outputs, and checkpoints
// on the client side so Piton Control Plane and PostgreSQL only store ciphertext.
type PayloadCodec interface {
	Encode(value any) (any, error)
	Decode(value any) (any, error)
}

// AESGCMCodec implements cross-language AES-256-GCM payload encryption with
// key-ID (kid) support for zero-downtime key rotation.
type AESGCMCodec struct {
	primaryKID string
	keys       map[string]cipher.AEAD
}

// NewAESGCMCodec creates an AES-256-GCM PayloadCodec using primaryKID/primaryKey
// for encryption and optional additionalKeys (kid -> 32-byte key) for decrypting
// payloads encrypted with previous keys.
func NewAESGCMCodec(primaryKID string, primaryKey []byte, additionalKeys map[string][]byte) (*AESGCMCodec, error) {
	if primaryKID == "" {
		primaryKID = "default"
	}
	aead, err := newAES256GCM(primaryKey)
	if err != nil {
		return nil, fmt.Errorf("piton/sdk: primary key %q: %w", primaryKID, err)
	}
	keys := map[string]cipher.AEAD{primaryKID: aead}
	for kid, raw := range additionalKeys {
		if kid == "" || kid == primaryKID {
			continue
		}
		k, err := newAES256GCM(raw)
		if err != nil {
			return nil, fmt.Errorf("piton/sdk: additional key %q: %w", kid, err)
		}
		keys[kid] = k
	}
	return &AESGCMCodec{
		primaryKID: primaryKID,
		keys:       keys,
	}, nil
}

func newAES256GCM(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, fmt.Errorf("AES-256-GCM requires a 32-byte key, got %d bytes", len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// Encode JSON-marshals value and encrypts it into a Piton E2EE envelope object.
func (c *AESGCMCodec) Encode(value any) (any, error) {
	if value == nil {
		return nil, nil
	}
	if IsEncryptedEnvelope(value) {
		return value, nil
	}
	plaintext, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("piton/sdk: marshal payload for encryption: %w", err)
	}
	aead := c.keys[c.primaryKID]
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("piton/sdk: generate nonce: %w", err)
	}
	ciphertext := aead.Seal(nil, nonce, plaintext, nil)
	return map[string]any{
		EnvelopeAlgKey: AlgAES256GCM,
		"kid":          c.primaryKID,
		"nonce":        base64.StdEncoding.EncodeToString(nonce),
		"ct":           base64.StdEncoding.EncodeToString(ciphertext),
	}, nil
}

// Decode decrypts a Piton E2EE envelope object back into its original JSON value.
// Non-envelope values are returned unchanged so plaintext and encrypted runs coexist smoothly.
func (c *AESGCMCodec) Decode(value any) (any, error) {
	m, ok := value.(map[string]any)
	if !ok {
		return value, nil
	}
	alg, hasAlg := m[EnvelopeAlgKey].(string)
	if !hasAlg {
		return value, nil
	}
	if alg != AlgAES256GCM {
		return nil, fmt.Errorf("piton/sdk: unsupported encryption algorithm %q", alg)
	}
	kid, _ := m["kid"].(string)
	aead, ok := c.keys[kid]
	if !ok {
		return nil, fmt.Errorf("piton/sdk: unknown encryption key id %q", kid)
	}
	nonceStr, _ := m["nonce"].(string)
	ctStr, _ := m["ct"].(string)
	nonce, err := base64.StdEncoding.DecodeString(nonceStr)
	if err != nil {
		return nil, fmt.Errorf("piton/sdk: decode nonce: %w", err)
	}
	if len(nonce) != aead.NonceSize() {
		return nil, fmt.Errorf("piton/sdk: invalid nonce length %d", len(nonce))
	}
	ct, err := base64.StdEncoding.DecodeString(ctStr)
	if err != nil {
		return nil, fmt.Errorf("piton/sdk: decode ciphertext: %w", err)
	}
	plaintext, err := aead.Open(nil, nonce, ct, nil)
	if err != nil {
		return nil, errors.New("piton/sdk: decrypt payload failed (wrong key or tampered ciphertext)")
	}
	var out any
	if err := json.Unmarshal(plaintext, &out); err != nil {
		return nil, fmt.Errorf("piton/sdk: unmarshal decrypted payload: %w", err)
	}
	return out, nil
}

// IsEncryptedEnvelope reports whether value is a Piton E2EE envelope map.
func IsEncryptedEnvelope(value any) bool {
	m, ok := value.(map[string]any)
	if !ok {
		return false
	}
	_, ok = m[EnvelopeAlgKey].(string)
	return ok
}
