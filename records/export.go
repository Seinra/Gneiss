package records

import "errors"

var (
	// ErrNonJSONPayload fails a dump closed when a record payload is
	// not JSON-representable under the documented policy: non-empty
	// Data that does not decode via DecodePayload to a CBOR map, or a
	// decoded value encoding/json cannot marshal (NaN, ±Inf). A failed
	// dump writes zero bytes; records are never silently converted
	// (no lossy base64/replacement wrapping) — opaque-payload types
	// must not use Tx.ExportJSONL.
	ErrNonJSONPayload = errors.New("records: payload is not JSON-representable")
	// ErrRecordTypeMismatch fails a dump closed when a bucket row
	// decodes to a record whose Type differs from the requested type.
	// Buckets hold exactly one type (index.BucketForType identity), so
	// a mismatch means a hand-corrupted row, never a filterable record.
	ErrRecordTypeMismatch = errors.New("records: record type mismatch")
	// ErrRecordKeyMismatch fails a dump closed when a bucket row is
	// stored under a key other than the decoded record's Key(). Rows
	// are written under Key() by PutRecord, so a mismatch means a
	// hand-corrupted or misplaced row, never a filterable record.
	ErrRecordKeyMismatch = errors.New("records: record key mismatch")
)
