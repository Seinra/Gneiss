// Ed25519 manifest signing (stdlib crypto/ed25519 — no new deps).
//
// Signer is the seam: production loads a file-backed keypair,
// tests use deterministic ephemeral keys. A nil signer means an
// explicitly unsigned store (manifest KeyID "unsigned", empty
// signature) — the unsigned field + hook the v2 plan allows when
// signing does not fit; here signing fits, so unsigned is only the
// default for tests and tools that opt out on purpose.
package vector

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"os"
)

// Signer signs manifest-core bytes and verifies them. KeyID names the
// key in the manifest.
type Signer interface {
	KeyID() string
	Sign(msg []byte) []byte
	Verify(msg, sig []byte) bool
}

type edSigner struct {
	priv ed25519.PrivateKey
	pub  ed25519.PublicKey
	id   string
}

// NewEphemeralSigner builds a deterministic signer from a 32-byte seed.
// Test keys only: production uses GenerateSeedFile/LoadSigner.
func NewEphemeralSigner(seed [32]byte) Signer {
	priv := ed25519.NewKeyFromSeed(seed[:])
	pub := priv.Public().(ed25519.PublicKey)
	return &edSigner{priv: priv, pub: pub, id: hex.EncodeToString(pub[:8])}
}

func (s *edSigner) KeyID() string { return s.id }

func (s *edSigner) Sign(msg []byte) []byte {
	return ed25519.Sign(s.priv, msg)
}

func (s *edSigner) Verify(msg, sig []byte) bool {
	return ed25519.Verify(s.pub, msg, sig)
}

// GenerateSeedFile writes 32 random seed bytes to path with mode 0600.
// It refuses to overwrite an existing file.
func GenerateSeedFile(path string) error {
	seed := make([]byte, ed25519.SeedSize)
	if _, err := rand.Read(seed); err != nil {
		return fmt.Errorf("vector: seed entropy: %w", err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return fmt.Errorf("vector: seed create: %w", err)
	}
	if _, err := f.Write(seed); err != nil {
		_ = f.Close()
		return fmt.Errorf("vector: seed write: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("vector: seed close: %w", err)
	}
	return nil
}

// LoadSigner loads a file-backed signer from a 32-byte seed file.
func LoadSigner(seedPath string) (Signer, error) {
	seed, err := os.ReadFile(seedPath)
	if err != nil {
		return nil, fmt.Errorf("vector: seed read: %w", err)
	}
	if len(seed) != ed25519.SeedSize {
		return nil, fmt.Errorf("%w: seed file %q: %d bytes",
			ErrCorrupt, seedPath, len(seed))
	}
	var fixed [32]byte
	copy(fixed[:], seed)
	return NewEphemeralSigner(fixed), nil
}

// signingBytes returns the deterministic bytes a manifest signature
// covers: the canonical envelope with Signature blanked.
func signingBytes(m Manifest) ([]byte, error) {
	clone := m
	clone.Signature = ""
	return clone.CanonicalBytes()
}

func encodeSig(sig []byte) string { return base64.StdEncoding.EncodeToString(sig) }

func decodeSig(s string) ([]byte, error) {
	if s == "" {
		return nil, nil
	}
	raw, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("%w: signature: %v", ErrCorrupt, err)
	}
	return raw, nil
}
