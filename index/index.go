// Package index implements declarative secondary indexes over typed
// records (T3, S1-S3) on top of the gneiss engine.
//
// A Definition declares one index over one record bucket: a name, the
// source bucket (always BucketForType of the record Type), a uniqueness
// flag, and an extractor mapping a decoded records.Record to its sorted
// index values. Definitions live in process memory and must be re-declared
// after every restart (same precedent as gneiss.RegisterExtract): the
// engine persists entry rows, never the declarations.
//
// Storage layout (nested buckets under the reserved top-level root; the
// starting sketch said idx/<bucket>/<name>/<value>/<record_id>, adjusted
// with reason: the leading underscore follows the engine internal-bucket
// precedent _idx_, _fts_, _records_schema and can never collide with a
// record Type literally named "idx"):
//
//	_ridx/<bucket>/<name>/v/<value>/<record_id> -> nil
//	_ridx/<bucket>/<name>/bykey/<record_id> -> uvarint-framed sorted values
//
// Nesting (rather than flat framed keys) needs no escaping: value bytes
// ride as bucket names verbatim. Entry rows carry nil so a value scan is
// one bucket iteration; the bykey row records exactly what was indexed for
// a record, so overwrite-prune and DeleteRecord never need the extractor
// (precedent: _idx_<name>_bykey in index.go). Framing inside bykey reuses
// the uvarint-length scheme (precedent: idxEncodeValues).
//
// Decisions (Type <-> bucket mapping lives here):
//
//   - BucketForType is the identity: the record Type names its bucket, one
//     Type per bucket. Per-bucket schema versions (records.Registry) stay
//     sound only under single-type buckets, so the engine wiring derives
//     the bucket from rec.Type structurally instead of taking a bucket
//     parameter that could disagree. Bucket "_ridx" is reserved (it is the
//     index root) and refused at Define and at write time.
//   - Empty extracted values are not indexed (the engine forbids empty
//     bucket names); seeks for "" always miss. Values longer than the
//     engine MaxKeySize are refused before any mutation.
//   - Unique indexes fail closed with ErrIndexConflict when a value bucket
//     already holds a different record id; re-putting the same record is
//     idempotent, never a conflict.
//   - Writes validate everything (definitions, old bykey codecs, unique
//     occupants, value sizes) before the first mutation, so rejections
//     leave data, index, and schema-snapshot bytes untouched.
//
// Follow-ups (owning T + reason, no unwired seams here): T5 owns the
// rebuild/verifier story (re-extract every record after an extractor
// change) and TTL interplay; record buckets are plain buckets with no TTL
// sidecars (same rationale as index.go having no PutIndexedWithTTL).
package index

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"

	berrors "github.com/Seinra/gneiss/v2/errors"
	"github.com/Seinra/gneiss/v2/records"
)

// RootBucket is the reserved top-level engine bucket holding every
// declarative record index. Record Types may not name it.
const RootBucket = "_ridx"

// ValuesSegment namespaces entry rows under one index; ByKeySegment
// namespaces per-record indexed-value rows. Both are structural levels,
// never user input, so they cannot collide with index or value names.
const (
	ValuesSegment = "v"
	ByKeySegment  = "bykey"
)

var (
	// ErrIndexConflict fails a record write whose unique-index value is
	// already carried by a different record.
	ErrIndexConflict = errors.New("ridx-conflict: unique index value already indexed for another record")
	// ErrNoSuchIndex fails reads/writes/seeks naming an index with no
	// live Definition for the bucket (declare first, fail closed).
	ErrNoSuchIndex = errors.New("ridx-no-index: no declared index for bucket")
	// ErrRecordNotFound fails GetRecord for a missing record key.
	ErrRecordNotFound = errors.New("ridx-not-found: no such record")
)

// ExtractFunc derives index values from one decoded record. It must be
// deterministic: the same record must always yield the same values, or
// overwrite-prune diverges from what was indexed.
type ExtractFunc func(records.Record) ([]string, error)

// Definition declares one secondary index over one record bucket.
type Definition struct {
	// Name identifies the index inside its bucket.
	Name string
	// Bucket is the record bucket (always BucketForType of the Type).
	Bucket string
	// Unique refuses two records sharing one value with ErrIndexConflict.
	Unique bool
	// Extract maps a record to its index values. Required.
	Extract ExtractFunc
}

// defID keys the declaration registry: one name may repeat across
// buckets, never inside one.
type defID struct {
	bucket, name string
}

var (
	defsMu sync.RWMutex
	defs   = make(map[defID]Definition)
)

// BucketForType maps a record Type to its engine bucket: the identity.
// One Type per bucket keeps per-bucket schema versions sound.
func BucketForType(recordType string) string {
	return recordType
}

// Define declares (or re-declares, replacing) one index. Re-declaration
// is the normal restart path: definitions are process memory, so every
// boot re-runs the same Define calls. Programmer errors panic fast
// (precedent: Registry.Register): empty name or bucket, the reserved root
// bucket, or a nil extractor.
func Define(d Definition) {
	switch {
	case d.Name == "":
		panic("index: Define: empty index name")
	case d.Bucket == "":
		panic("index: Define: empty bucket")
	case d.Bucket == RootBucket:
		panic("index: Define: bucket reserved for the index root")
	case d.Extract == nil:
		panic("index: Define: nil extractor")
	}
	defsMu.Lock()
	defer defsMu.Unlock()
	defs[defID{bucket: d.Bucket, name: d.Name}] = d
}

// Undefine drops the declaration for bucket/name, if present.
func Undefine(bucket, name string) {
	defsMu.Lock()
	defer defsMu.Unlock()
	delete(defs, defID{bucket: bucket, name: name})
}

// Lookup returns the live declaration for bucket/name.
func Lookup(bucket, name string) (Definition, bool) {
	defsMu.RLock()
	defer defsMu.RUnlock()
	d, ok := defs[defID{bucket: bucket, name: name}]
	return d, ok
}

// Definitions snapshots every live declaration sourcing bucket, sorted by
// name for deterministic write plans.
func Definitions(bucket string) []Definition {
	defsMu.RLock()
	defer defsMu.RUnlock()
	var out []Definition
	for id, d := range defs {
		if id.bucket == bucket {
			out = append(out, d)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// NormalizeValues sorts + dedupes extractor output so bykey rows and
// entry plans are deterministic and re-put is idempotent.
func NormalizeValues(vals []string) []string {
	if len(vals) == 0 {
		return nil
	}
	sorted := append([]string(nil), vals...)
	sort.Strings(sorted)
	out := sorted[:1]
	for _, v := range sorted[1:] {
		if v != out[len(out)-1] {
			out = append(out, v)
		}
	}
	return out
}

// EncodeValues frames sorted values as uvarint(len) || bytes each. Empty
// input encodes to nil; absent and empty decode identically.
func EncodeValues(vals []string) []byte {
	var out []byte
	var tmp [binary.MaxVarintLen64]byte
	for _, v := range vals {
		n := binary.PutUvarint(tmp[:], uint64(len(v)))
		out = append(out, tmp[:n]...)
		out = append(out, v...)
	}
	return out
}

// DecodeValues inverts EncodeValues; malformed bytes fail closed with
// berrors.ErrIdxCorrupt (the canonical bykey-failure sentinel, shared with
// the native indexes).
func DecodeValues(raw []byte) ([]string, error) {
	var out []string
	for len(raw) > 0 {
		n, m := binary.Uvarint(raw)
		if m <= 0 {
			return nil, fmt.Errorf("%w: bad length prefix", berrors.ErrIdxCorrupt)
		}
		raw = raw[m:]
		if uint64(len(raw)) < n {
			return nil, fmt.Errorf("%w: value overruns buffer", berrors.ErrIdxCorrupt)
		}
		out = append(out, string(raw[:n]))
		raw = raw[n:]
	}
	return out, nil
}

// DiffValues returns normalized (remove, add) to move from old to new:
// values in old but not new must be pruned, values in new but not old
// must be added. Both inputs are normalized inside, so callers may pass
// raw extractor output.
func DiffValues(old, new []string) (remove, add []string) {
	o, n := NormalizeValues(old), NormalizeValues(new)
	i, j := 0, 0
	for i < len(o) && j < len(n) {
		switch {
		case o[i] < n[j]:
			remove = append(remove, o[i])
			i++
		case o[i] > n[j]:
			add = append(add, n[j])
			j++
		default:
			i++
			j++
		}
	}
	remove = append(remove, o[i:]...)
	add = append(add, n[j:]...)
	return remove, add
}
