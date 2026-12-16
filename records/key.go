package records

import (
	"crypto/sha256"
	"encoding/hex"
)

// Key returns the engine storage key for a record: its ULID in canonical
// string form (26 bytes, time-ordered). One canonical derivation avoids
// every caller inventing its own key format.
func (r Record) Key() []byte {
	return []byte(r.ID.String())
}

// ChunkKey derives the content address of one chunk: hex SHA-256 over the
// chunk bytes (T4 need). Identical content yields identical keys in every
// process, order, and timing; one canonical derivation keeps chunk
// producers and verifiers from inventing their own hash format.
func ChunkKey(piece []byte) string {
	sum := sha256.Sum256(piece)
	return hex.EncodeToString(sum[:])
}
