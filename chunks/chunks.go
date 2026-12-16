// Package chunks implements content-addressed chunk storage with refcount
// garbage collection (T4, S1-S3) on top of the gneiss engine.
//
// A payload (a record's raw Data) splits into fixed-size pieces; each
// piece is stored once under its content hash (records.ChunkKey, hex
// SHA-256) and every storing record (its ULID string via Record.Key) joins
// that chunk's referrer set. Dropping a referrer never deletes bytes: an
// explicit Collect pass deletes only chunks whose referrer set is empty.
// No background goroutines: single-writer discipline, the caller invokes
// Collect on its own write tx.
//
// Storage layout (flat top-level buckets via the public Tx API only, no
// engine changes; precedent: the _idx_ flat buckets in index.go and the
// _ridx nested root in index/index.go — flat wins here because chunk keys
// are fixed 64-byte hex with no escaping needs):
//
//	_chunk_<namespace>_c: chunkID (hex) -> chunk bytes (stored once).
//	_chunk_<namespace>_r: chunkID (hex) -> uvarint-framed sorted referrers
//	                   (framing precedent: index.EncodeValues).
//
// Decisions (documented per T4 spec):
//
//   - Chunk over raw Record.Data, not records.Marshal output: the envelope
//     carries the ULID plus timestamps, unique per record, so hashing the
//     envelope would hash differently for identical payloads and defeat
//     dedup. Marshal stays the record-identity layer; chunks address the
//     shareable content.
//   - Referrer set, not a bare counter: re-Put of the same referrer is
//     idempotent (a counter would double-count), Drop is safe against
//     ghosts, and Collect can attribute survivors. Count = set size.
//   - Namespace is the record bucket, which is the Type identity
//     (index.BucketForType): one Type per bucket keeps per-bucket schema
//     versions sound (T3), so chunks inherit the partition and identical
//     bytes under different Types never share rows.
//   - Every mutating path validates everything (namespace, referrer,
//     chunk size, corrupt ref rows) before the first write, so rejections
//     leave chunk and ref bytes untouched.
//
// Follow-up owner (no unwired prod caller ships here; precedent:
// records.go "Follow-up owner: T3"): T5 owns the record->chunks manifest
// (which chunk IDs each record holds), TTL interplay, and the
// rebuild/verifier story. Reason: manifests ride beside history/TTL state
// in T5 scope, and this package's surfaces stay usable without them.
package chunks

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/records"
)

const (
	// DefaultChunkSize is the production split size: 4 KiB pieces keep
	// chunk rows far below engine limits while deduplicating repeated
	// spans. Tests pin smaller sizes explicitly.
	DefaultChunkSize = 4096
)

var (
	// ErrEmptyNamespace refuses chunk writes without a partition: an
	// unpartitioned chunk row would mix Types and break T3's one-Type
	// per bucket invariant.
	ErrEmptyNamespace = errors.New("chunks: empty namespace")
	// ErrEmptyReferrer refuses writes without an owner: an unowned
	// reference could never be dropped, leaking the chunk forever.
	ErrEmptyReferrer = errors.New("chunks: empty referrer")
	// ErrInvalidChunkSize refuses non-positive or unstoreable split
	// sizes before anything is read or written.
	ErrInvalidChunkSize = errors.New("chunks: invalid chunk size")
	// ErrCorruptRefs fails closed on a ref row that does not decode:
	// the mutation aborts with chunk bytes untouched.
	ErrCorruptRefs = errors.New("chunks: corrupt referrer set")
	// ErrNoSuchChunk fails Get for a missing chunk ID.
	ErrNoSuchChunk = errors.New("chunks: no such chunk")
)

// Split cuts payload into fixed-size pieces (the last piece holds the
// remainder). The split is deterministic: the same bytes always yield the
// same pieces in the same order, regardless of call order or timing.
// Empty payloads yield no pieces, so Put stores nothing. Non-positive
// sizes yield no pieces; Put fails closed on them separately.
func Split(payload []byte, pieceSize int) [][]byte {
	if len(payload) == 0 || pieceSize <= 0 {
		return nil
	}
	pieces := make([][]byte, 0, (len(payload)+pieceSize-1)/pieceSize)
	for offset := 0; offset < len(payload); offset += pieceSize {
		end := offset + pieceSize
		if end > len(payload) {
			end = len(payload)
		}
		piece := make([]byte, end-offset)
		_ = copy(piece, payload[offset:end])
		pieces = append(pieces, piece)
	}
	return pieces
}

// DataBucketName derives the chunk-bytes bucket for a namespace.
func DataBucketName(namespace string) []byte {
	return []byte("_chunk_" + namespace + "_c")
}

// RefsBucketName derives the referrer-set bucket for a namespace.
func RefsBucketName(namespace string) []byte {
	return []byte("_chunk_" + namespace + "_r")
}

// bucketNames validates the namespace and derives both bucket names,
// refusing oversized names before any bucket is created.
func bucketNames(namespace string) (chunkBytes, refSets []byte, err error) {
	if namespace == "" {
		return nil, nil, ErrEmptyNamespace
	}
	chunkBytes, refSets = DataBucketName(namespace), RefsBucketName(namespace)
	if len(chunkBytes) > gneiss.MaxKeySize || len(refSets) > gneiss.MaxKeySize {
		return nil, nil, fmt.Errorf("%w: namespace bucket names exceed limit", ErrEmptyNamespace)
	}
	return chunkBytes, refSets, nil
}

// checkWritable validates the shared Put/Drop/Collect preconditions
// before anything is read or written.
func checkWritable(namespace, referrer string, pieceSize int) error {
	if namespace == "" {
		return ErrEmptyNamespace
	}
	if referrer == "" {
		return ErrEmptyReferrer
	}
	if pieceSize <= 0 || pieceSize > gneiss.MaxValueSize {
		return fmt.Errorf("%w: %d", ErrInvalidChunkSize, pieceSize)
	}
	return nil
}

// encodeRefSet frames a sorted referrer set as uvarint(len) || bytes
// each (precedent: index.EncodeValues). Empty sets encode to nil; absent
// and empty decode identically.
func encodeRefSet(members []string) []byte {
	if len(members) == 0 {
		return nil
	}
	sorted := append([]string(nil), members...)
	sort.Strings(sorted)
	var framed []byte
	var width [binary.MaxVarintLen64]byte
	for _, member := range sorted {
		n := binary.PutUvarint(width[:], uint64(len(member)))
		framed = append(framed, width[:n]...)
		framed = append(framed, member...)
	}
	return framed
}

// decodeRefSet inverts encodeRefSet; malformed bytes fail closed with
// ErrCorruptRefs and leave the caller responsible for aborting before any
// mutation.
func decodeRefSet(framed []byte) (map[string]struct{}, error) {
	set := make(map[string]struct{})
	rest := framed
	for len(rest) > 0 {
		length, width := binary.Uvarint(rest)
		if width <= 0 {
			return nil, fmt.Errorf("%w: bad length prefix", ErrCorruptRefs)
		}
		rest = rest[width:]
		if uint64(len(rest)) < length {
			return nil, fmt.Errorf("%w: member overruns buffer", ErrCorruptRefs)
		}
		set[string(rest[:length])] = struct{}{}
		rest = rest[length:]
	}
	return set, nil
}

// Put splits payload, stores each missing piece once under its content
// hash, and adds referrer to every piece's referrer set in the SAME tx.
// It returns the chunk IDs in payload order (the caller's manifest row:
// T5 owns persisting it). Re-putting the same payload under the same or
// a new referrer is idempotent and never duplicates bytes. Empty
// payloads store nothing and return nil. Requires a write tx.
func Put(tx *gneiss.Tx, namespace, referrer string, payload []byte, pieceSize int) ([]string, error) {
	if err := checkWritable(namespace, referrer, pieceSize); err != nil {
		return nil, err
	}
	pieces := Split(payload, pieceSize)
	if len(pieces) == 0 {
		return nil, nil
	}
	chunkBytesName, refSetsName, err := bucketNames(namespace)
	if err != nil {
		return nil, err
	}
	ids := make([]string, len(pieces))
	for i, piece := range pieces {
		ids[i] = records.ChunkKey(piece)
	}
	chunkBytes, err := tx.CreateBucketIfNotExists(chunkBytesName)
	if err != nil {
		return nil, err
	}
	refSets, err := tx.CreateBucketIfNotExists(refSetsName)
	if err != nil {
		return nil, err
	}
	// Validate every ref row before the first mutation: a corrupt row
	// aborts with chunk and ref bytes untouched.
	sets := make([]map[string]struct{}, len(ids))
	for i, id := range ids {
		sets[i], err = decodeRefSet(refSets.Get([]byte(id)))
		if err != nil {
			return nil, err
		}
	}
	for i, id := range ids {
		key := []byte(id)
		if chunkBytes.Get(key) == nil {
			if err := chunkBytes.Put(key, pieces[i]); err != nil {
				return nil, err
			}
		}
		if _, present := sets[i][referrer]; !present {
			sets[i][referrer] = struct{}{}
			members := make([]string, 0, len(sets[i]))
			for member := range sets[i] {
				members = append(members, member)
			}
			if err := refSets.Put(key, encodeRefSet(members)); err != nil {
				return nil, err
			}
		}
	}
	return ids, nil
}

// Drop removes referrer from every listed chunk's referrer set in the
// SAME tx. It never deletes chunk bytes: emptied chunks wait for Collect.
// Dropping a missing referrer or an unknown chunk ID is a no-op nil.
// Requires a write tx.
func Drop(tx *gneiss.Tx, namespace, referrer string, ids []string) error {
	if namespace == "" {
		return ErrEmptyNamespace
	}
	if referrer == "" {
		return ErrEmptyReferrer
	}
	if len(ids) == 0 {
		return nil
	}
	if _, _, err := bucketNames(namespace); err != nil {
		return err
	}
	refSets := tx.Bucket(RefsBucketName(namespace))
	if refSets == nil {
		return nil // idempotent: no ref rows, nothing to drop
	}
	// Decode every row before the first write: corruption aborts with
	// all ref rows untouched.
	sets := make([]map[string]struct{}, len(ids))
	present := make([]bool, len(ids))
	for i, id := range ids {
		framed := refSets.Get([]byte(id))
		if framed == nil {
			continue
		}
		present[i] = true
		var err error
		sets[i], err = decodeRefSet(framed)
		if err != nil {
			return err
		}
	}
	for i, id := range ids {
		if !present[i] {
			continue
		}
		if _, member := sets[i][referrer]; !member {
			continue
		}
		delete(sets[i], referrer)
		members := make([]string, 0, len(sets[i]))
		for member := range sets[i] {
			members = append(members, member)
		}
		if err := refSets.Put([]byte(id), encodeRefSet(members)); err != nil {
			return err
		}
	}
	return nil
}

// Collect deletes every chunk in namespace whose referrer set is empty
// or absent, plus its ref row, in the SAME tx. Referenced chunks survive
// untouched. It returns the number of collected chunks; a second pass
// over a clean namespace collects zero. Requires a write tx.
func Collect(tx *gneiss.Tx, namespace string) (int, error) {
	if namespace == "" {
		return 0, ErrEmptyNamespace
	}
	if _, _, err := bucketNames(namespace); err != nil {
		return 0, err
	}
	chunkBytes := tx.Bucket(DataBucketName(namespace))
	if chunkBytes == nil {
		return 0, nil // idempotent: no chunks, nothing to collect
	}
	refSets := tx.Bucket(RefsBucketName(namespace))
	// Snapshot keys first: the cursor must never see our own deletes.
	var ids []string
	if err := chunkBytes.ForEach(func(key, _ []byte) error {
		duplicated := make([]byte, len(key))
		_ = copy(duplicated, key)
		ids = append(ids, string(duplicated))
		return nil
	}); err != nil {
		return 0, err
	}
	// Validate every ref row before the first delete: corruption aborts
	// with all chunk bytes intact.
	empty := make([]bool, len(ids))
	for i, id := range ids {
		var framed []byte
		if refSets != nil {
			framed = refSets.Get([]byte(id))
		}
		set, err := decodeRefSet(framed)
		if err != nil {
			return 0, err
		}
		empty[i] = len(set) == 0
	}
	collected := 0
	for i, id := range ids {
		if !empty[i] {
			continue
		}
		if err := chunkBytes.Delete([]byte(id)); err != nil {
			return collected, err
		}
		if refSets != nil {
			if err := refSets.Delete([]byte(id)); err != nil {
				return collected, err
			}
		}
		collected++
	}
	return collected, nil
}

// Get returns the chunk bytes stored under id in namespace. The slice
// aliases the mmap like Bucket.Get: valid only during tx. Missing
// buckets and missing IDs fail closed with ErrNoSuchChunk. Works in a
// read or write tx.
func Get(tx *gneiss.Tx, namespace, id string) ([]byte, error) {
	if namespace == "" {
		return nil, ErrEmptyNamespace
	}
	chunkBytes := tx.Bucket(DataBucketName(namespace))
	if chunkBytes == nil {
		return nil, fmt.Errorf("%w: %s", ErrNoSuchChunk, id)
	}
	framed := chunkBytes.Get([]byte(id))
	if framed == nil {
		return nil, fmt.Errorf("%w: %s", ErrNoSuchChunk, id)
	}
	return framed, nil
}
