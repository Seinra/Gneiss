// Package vector is the T6 vector sidecar (VISION sustrato mínimo
// close-out): an Index/Search/Rebuild interface over chunk-level IDs
// with an exact brute-force cosine backend (normalized f32).
//
// Non-goals, by the approved v2 plan: no HNSW/IVF (gated to measured
// need), no ANN, no server, no goroutines or background threads on any
// path. Every mutation goes through the atomic double-buffer path
// (Stage builds gen N+1, Commit swaps the pointer); readers pin
// snapshots, so a crash before the swap or a refused commit leaves
// readers on gen N. Dim-mismatched, corrupt, NaN/Inf, and empty-ID
// inputs are quarantined into the reject log while the store keeps
// serving last-good. Vec files are checksummed before use (sha256 in
// the manifest; bytes enter through mmap where the platform allows).
// Manifests may be Ed25519-signed (Signer + file-backed keys); unsigned
// stores carry the explicit "unsigned" key marker.
package vector

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
)

const (
	// ManifestVersion pins the on-disk envelope. Bump only with a
	// migration path; Open fails closed on mismatch.
	ManifestVersion = 1

	// UnsignedKeyID marks manifests written without a signer. The
	// Signature field stays empty; verification is a no-op by
	// explicit convention, not by omission.
	UnsignedKeyID = "unsigned"
)

var (
	ErrEmptyID           = errors.New("vector: empty id")
	ErrDimMismatch       = errors.New("vector: dimension mismatch")
	ErrBadValue          = errors.New("vector: NaN, Inf, or zero-norm value")
	ErrCorrupt           = errors.New("vector: corrupt data")
	ErrChecksumMismatch  = errors.New("vector: checksum mismatch")
	ErrSignatureMismatch = errors.New("vector: signature mismatch")
	ErrNeedSigner        = errors.New("vector: signed manifest needs a signer")
)

// Vector is one indexed item. ID is the chunk-level ID (the chunks
// content-hash the vector was derived from); Values are the raw
// components — the store normalizes a copy on write.
type Vector struct {
	ID     string
	Values []float32
}

// Hit is one search result. Score is cosine similarity in [-1, 1];
// a self-query over normalized storage scores ~1.0.
type Hit struct {
	ID    string
	Score float32
}

// Rejected is one quarantined input: stable Reason code plus the
// offending ID. Reasons: "empty-id", "dim-mismatch", "bad-value".
type Rejected struct {
	ID     string
	Reason string
}

// SourceInfo links a generation to its source: the engine write tx (or
// harness run) that produced the vectors plus the corpus fingerprint
// covering the indexed bytes.
type SourceInfo struct {
	SourceTxID        string
	CorpusFingerprint string
}

// Manifest is the versioned sidecar envelope. CanonicalBytes is the
// deterministic JSON encoding (struct field order); signing covers the
// same bytes with Signature blanked.
type Manifest struct {
	Version           int    `json:"version"`
	Gen               uint64 `json:"gen"`
	SourceTxID        string `json:"source_tx_id"`
	CorpusFingerprint string `json:"corpus_fingerprint"`
	FileHash          string `json:"file_hash"`
	Dim               int    `json:"dim"`
	Count             int    `json:"count"`
	KeyID             string `json:"key_id"`
	Signature         string `json:"signature"`
}

// CanonicalBytes returns the deterministic envelope encoding.
func (m Manifest) CanonicalBytes() ([]byte, error) {
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("vector: manifest encode: %w", err)
	}
	return raw, nil
}

// UnmarshalCanonical decodes CanonicalBytes output.
func (m *Manifest) UnmarshalCanonical(raw []byte) error {
	dec := json.NewDecoder(bytesReader(raw))
	dec.DisallowUnknownFields()
	var tmp Manifest
	if err := dec.Decode(&tmp); err != nil {
		return fmt.Errorf("%w: manifest: %v", ErrCorrupt, err)
	}
	if err := dec.Decode(new(any)); err == nil {
		return fmt.Errorf("%w: manifest trailing bytes", ErrCorrupt)
	}
	*m = tmp
	return nil
}

// Normalize validates one vector and returns its unit-length copy.
// It rejects NaN/Inf components and zero-norm inputs so stored data is
// always safe for cosine scoring.
func Normalize(vec []float32) ([]float32, error) {
	var sum float64
	for _, v := range vec {
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return nil, fmt.Errorf("%w: non-finite component", ErrBadValue)
		}
		sum += float64(v) * float64(v)
	}
	norm := math.Sqrt(sum)
	if norm == 0 {
		return nil, fmt.Errorf("%w: zero norm", ErrBadValue)
	}
	out := make([]float32, len(vec))
	for i, v := range vec {
		out[i] = float32(float64(v) / norm)
	}
	return out, nil
}

// cosine scores two normalized same-dim vectors.
func cosine(a, b []float32) float32 {
	var sum float64
	for i := range a {
		sum += float64(a[i]) * float64(b[i])
	}
	return float32(sum)
}

// Fingerprint derives a corpus fingerprint from content: sha256 over
// sorted (id, f32 bits). Used when the caller supplies no explicit
// fingerprint claim.
func Fingerprint(vecs []Vector) string {
	return fingerprintVecs(vecs)
}
