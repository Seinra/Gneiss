// Package errors defines the error variables that may be returned
// during bbolt operations.
package errors

import "errors"

// These errors can be returned when opening or calling methods on a DB.
var (
	// ErrDatabaseNotOpen is returned when a DB instance is accessed before it
	// is opened or after it is closed.
	ErrDatabaseNotOpen = errors.New("database not open")

	// ErrInvalid is returned when both meta pages on a database are invalid.
	// This typically occurs when a file is not a bolt database.
	ErrInvalid = errors.New("invalid database")

	// ErrInvalidMapping is returned when the database file fails to get mapped.
	ErrInvalidMapping = errors.New("database isn't correctly mapped")

	// ErrVersionMismatch is returned when the data file was created with a
	// different version of Bolt.
	ErrVersionMismatch = errors.New("version mismatch")

	// ErrChecksum is returned when a checksum mismatch occurs on either of the two meta pages.
	ErrChecksum = errors.New("checksum error")

	// ErrTimeout is returned when a database cannot obtain an exclusive lock
	// on the data file after the timeout passed to Open().
	ErrTimeout = errors.New("timeout")
)

// These errors can occur when beginning or committing a Tx.
var (
	// ErrTxNotWritable is returned when performing a write operation on a
	// read-only transaction.
	ErrTxNotWritable = errors.New("tx not writable")

	// ErrTxClosed is returned when committing or rolling back a transaction
	// that has already been committed or rolled back.
	ErrTxClosed = errors.New("tx closed")

	// ErrDatabaseReadOnly is returned when a mutating transaction is started on a
	// read-only database.
	ErrDatabaseReadOnly = errors.New("database is in read-only mode")

	// ErrFreePagesNotLoaded is returned when a readonly transaction without
	// preloading the free pages is trying to access the free pages.
	ErrFreePagesNotLoaded = errors.New("free pages are not pre-loaded")
)

// These errors can occur when putting or deleting a value or a bucket.
var (
	// ErrBucketNotFound is returned when trying to access a bucket that has
	// not been created yet.
	ErrBucketNotFound = errors.New("bucket not found")

	// ErrBucketExists is returned when creating a bucket that already exists.
	ErrBucketExists = errors.New("bucket already exists")

	// ErrBucketNameRequired is returned when creating a bucket with a blank name.
	ErrBucketNameRequired = errors.New("bucket name required")

	// ErrKeyRequired is returned when inserting a zero-length key.
	ErrKeyRequired = errors.New("key required")

	// ErrKeyTooLarge is returned when inserting a key that is larger than MaxKeySize.
	ErrKeyTooLarge = errors.New("key too large")

	// ErrValueTooLarge is returned when inserting a value that is larger than MaxValueSize.
	ErrValueTooLarge = errors.New("value too large")

	// ErrMaxSizeReached is returned when the configured maximum size of the data file is reached.
	ErrMaxSizeReached = errors.New("database reached maximum size")

	// ErrIncompatibleValue is returned when trying to create or delete a bucket
	// on an existing non-bucket key or when trying to create or delete a
	// non-bucket key on an existing bucket key.
	ErrIncompatibleValue = errors.New("incompatible value")

	// ErrSameBuckets is returned when trying to move a sub-bucket between
	// source and target buckets, while source and target buckets are the same.
	ErrSameBuckets = errors.New("the source and target are the same bucket")

	// ErrDifferentDB is returned when trying to move a sub-bucket between
	// source and target buckets, while source and target buckets are in different database files.
	ErrDifferentDB = errors.New("the source and target buckets are in different database files")

	// ErrCyclicBucketMove is returned when trying to move a sub-bucket into
	// its own subtree, i.e. the target bucket is the sub-bucket itself or one
	// of its descendants.
	ErrCyclicBucketMove = errors.New("the target bucket is the same as or a descendant of the bucket being moved")
)

// ErrCASConflict is returned when a compare-and-swap write finds an
// unexpected current value. The transaction is rolled back and the stored
// value is left intact; the caller decides (merge, retry, rekey). It is
// retryable and propagates through Batch to the caller (see cas.go).
var ErrCASConflict = errors.New("cas conflict: current value does not match expected")

// ErrSeqConflict is returned when an append-only log write (see append.go)
// loses its sequence to a concurrent writer. Every sequence conflict is
// also a CAS conflict: match with either ErrSeqConflict or ErrCASConflict.
var ErrSeqConflict = errors.New("seq conflict: log sequence already claimed by a concurrent append")

// ErrCorrupt is returned when append-only log data (see append.go) fails
// closed: truncated records, missing or orphaned sequences, foreign keys
// in a log bucket, or a malformed counter. WAL and pagecodec keep their
// own corruption sentinels; this one covers the log chain only.
var ErrCorrupt = errors.New("corrupt data: truncated, orphaned, or unlinked log record")

// TTL expiry sentinels (see ttl.go). The ttl-* namespace is shared: T3
// reuses it for secondary-index sentinels.
var (
	// ErrTTLCorrupt is returned when a TTL sidecar entry fails closed:
	// a malformed at-entry (length != 8) or an at/byexp deadline
	// disagreement. The batch commits zero deletes.
	ErrTTLCorrupt = errors.New("ttl-corrupt: malformed expiry entry")

	// ErrTTLRefused is returned when SweepTTL is called on an append-log
	// bucket (see append.go): deleting log records would break
	// VerifyAppendChain, so the sweep is refused with nothing deleted.
	ErrTTLRefused = errors.New("ttl-refused: sweep on append-log bucket")

	// ErrTTLKeyNotFound is returned when SetExpiry/ClearExpiry targets a
	// key with no data record in an existing bucket.
	ErrTTLKeyNotFound = errors.New("ttl-missing: key not found")
)

// Secondary-index sentinels (see index.go). The idx-* namespace parallels
// ttl-* above; appended sequentially so no existing message collides.
var (
	// ErrIdxCorrupt is returned when a secondary-index bykey entry fails
	// closed: a malformed uvarint-framed value list. The batch commits
	// zero writes.
	ErrIdxCorrupt = errors.New("idx-corrupt: malformed index entry")

	// ErrIdxNoExtractor is returned when PutIndexed/ReindexIndex targets a
	// bucket whose index has no registered extractor (see RegisterExtract).
	// Nothing is written.
	ErrIdxNoExtractor = errors.New("idx-no-extractor: no extractor registered for index")

	// ErrIdxNeedsReindex is returned when CreateIndex names an existing
	// index with a different source bucket or version key: the stored
	// index was built by another pipeline and must be reindexed, not
	// silently reused.
	ErrIdxNeedsReindex = errors.New("idx-needs-reindex: index version mismatch: reindex required")
)
