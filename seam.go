// Seam for Astrin T2b (additive over v1 frozen, E2 style).
//
// Principle: v1 stays frozen — everything new lives in this file, no
// existing file is modified. Same package, so new methods on DB/Tx access
// the unexported core without touching its declaration.
//
// Buckets: registry, delivery_queue, idempotency are NEW buckets created
// by this seam. Old readers ignore them (D1 intact, no page/meta change).
// Values are opaque []byte; order is lexicographic only (no SQL, no
// secondary index, no query language).
//
// Tx-level primitives compose inside ONE db.Update (e.g.
// IdempotencyCreateOnly + DeliveryEnqueue atomically). DB-level wrappers
// open their own Update each and MUST NOT be called from inside another
// Update/View (same rule as cas.go helpers). All writes use bare Put,
// never PutAndIndex (no auto-FTS in these buckets).
package gneiss

import (
	"bytes"
	"fmt"
	"iter"

	berrors "github.com/Seinra/gneiss/v2/errors"
)

// Seam bucket names (new buckets, ignored by old readers).
var (
	SeamRegistryBucket      = []byte("registry")
	SeamDeliveryQueueBucket = []byte("delivery_queue")
	SeamIdempotencyBucket   = []byte("idempotency")
)

// EnsureSeamBuckets creates each named bucket when missing (idempotent).
// RW-tx only: calling from a read-only tx returns ErrTxNotWritable.
// Precedent: ftsCreateBuckets; same CreateBucketIfNotExists loop.
func EnsureSeamBuckets(tx *Tx, names ...[]byte) error {
	for _, name := range names {
		if _, err := tx.CreateBucketIfNotExists(name); err != nil {
			return WrapE2("seam-ensure", name, nil, err)
		}
	}
	return nil
}

// RegistryUpsert writes val to key in bucket inside the ongoing tx
// (bare Put inline, no read-modify, no retry). Fail-closed: missing
// bucket → ErrBucketNotFound. Use RegistryUpsertMerge when the next
// value depends on the current one.
func (tx *Tx) RegistryUpsert(bucket, key, val []byte) error {
	bkt := tx.Bucket(bucket)
	if bkt == nil {
		return WrapE2("seam-registry-upsert", bucket, key, berrors.ErrBucketNotFound)
	}
	if err := bkt.Put(key, val); err != nil {
		return WrapE2("seam-registry-upsert", bucket, key, err)
	}
	return nil
}

// RegistryUpsertMerge reads the current value once, lets updateFn combine
// it into the next value, and writes it back inside the ongoing tx
// (single attempt, no retry: base == cur by construction, conflict policy
// lives in updateFn — return ErrCASConflict to abort the outer tx).
// updateFn must not retain or alias cur/next slices outside the tx (same
// mmap rule as SeamScan: slices are valid only inside the tx).
// Fail-closed: missing bucket → ErrBucketNotFound.
func (tx *Tx) RegistryUpsertMerge(bucket, key []byte, updateFn func(cur []byte) (next []byte, err error)) error {
	bkt := tx.Bucket(bucket)
	if bkt == nil {
		return WrapE2("seam-registry-upsert-merge", bucket, key, berrors.ErrBucketNotFound)
	}
	cur := append([]byte(nil), bkt.Get(key)...)
	next, err := updateFn(cur)
	if err != nil {
		return WrapE2("seam-registry-upsert-merge", bucket, key, err)
	}
	if err := bkt.Put(key, next); err != nil {
		return WrapE2("seam-registry-upsert-merge", bucket, key, err)
	}
	return nil
}

// SeamScan returns the SeekPrefix/All iterator for bucket (cursor fresh
// per iteration, same Seq re-rangable). Fail-closed: missing bucket →
// ErrBucketNotFound. Rule (same as E2 iterators): do NOT mutate the bucket
// during iteration (invalidates the cursor, like ForEach); K/V slices alias
// the mmap and are valid only inside the tx.
func (tx *Tx) SeamScan(bucket, prefix []byte) (iter.Seq[KV], error) {
	bkt := tx.Bucket(bucket)
	if bkt == nil {
		return nil, WrapE2("seam-scan", bucket, prefix, berrors.ErrBucketNotFound)
	}
	if len(prefix) == 0 {
		return bkt.All(), nil
	}
	return bkt.SeekPrefix(prefix), nil
}

// RegistryScan is a compat alias for SeamScan (same contract).
func (tx *Tx) RegistryScan(bucket, prefix []byte) (iter.Seq[KV], error) {
	return tx.SeamScan(bucket, prefix)
}

// DeliveryEnqueue appends val under a fresh unique key in queue and returns
// the generated key. The key is the bucket sequence formatted as 20
// zero-padded decimal digits (same encoding as PutAutoKey), so keys sort
// lexicographically in insertion order (FIFO via SeamScan). The
// bucket is created when missing (same precedent as PutAutoKey).
func (tx *Tx) DeliveryEnqueue(queue, val []byte) ([]byte, error) {
	bkt, err := tx.CreateBucketIfNotExists(queue)
	if err != nil {
		return nil, WrapE2("seam-enqueue", queue, nil, err)
	}
	seq, err := bkt.NextSequence()
	if err != nil {
		return nil, WrapE2("seam-enqueue", queue, nil, err)
	}
	key := []byte(fmt.Sprintf("%0*d", autoKeyWidth, seq))
	if err := bkt.Put(key, val); err != nil {
		return nil, WrapE2("seam-enqueue", queue, key, err)
	}
	return key, nil
}

// DeliveryClaim writes newVal to key in queue only when the current value
// equals expected (bytes.Equal; nil and empty both match a missing key).
// On mismatch the outer tx decides (return this error to abort); the
// stored value is left intact and ErrCASConflict (wrapped in E2Error) is
// returned. Convention (Astrin side, not engine): value = fixed-size state
// prefix + opaque payload; Astrin composes the full next value and CASes
// with the observed bytes (option B, zero engine change).
func (tx *Tx) DeliveryClaim(queue, key, expected, newVal []byte) error {
	bkt := tx.Bucket(queue)
	if bkt == nil {
		return WrapE2("seam-claim", queue, key, berrors.ErrBucketNotFound)
	}
	if !bytes.Equal(bkt.Get(key), expected) {
		return WrapE2("seam-claim", queue, key, berrors.ErrCASConflict)
	}
	if err := bkt.Put(key, newVal); err != nil {
		return WrapE2("seam-claim", queue, key, err)
	}
	return nil
}

// IdempotencyCreateOnly writes val to key in bucket only when the key does
// not exist yet (cursor Seek existence check, no value comparison). Scope
// is (bucket, key); there is no TTL — the record lives for the DB lifetime.
// Create-only: when the key already exists ErrCASConflict (wrapped in
// E2Error) is returned and the stored value is left intact.
func (tx *Tx) IdempotencyCreateOnly(bucket, key, val []byte) error {
	bkt := tx.Bucket(bucket)
	if bkt == nil {
		return WrapE2("seam-idempotency", bucket, key, berrors.ErrBucketNotFound)
	}
	if k, _ := bkt.Cursor().Seek(key); bytes.Equal(k, key) {
		return WrapE2("seam-idempotency", bucket, key, berrors.ErrCASConflict)
	}
	if err := bkt.Put(key, val); err != nil {
		return WrapE2("seam-idempotency", bucket, key, err)
	}
	return nil
}

// DB-level wrappers: each opens its own Update. Do NOT call from inside
// another Update/View (same rule as cas.go helpers).

// DBRegistryUpsert opens its own Update for a single upsert.
func (db *DB) DBRegistryUpsert(bucket, key, val []byte) error {
	return db.Update(func(tx *Tx) error {
		return tx.RegistryUpsert(bucket, key, val)
	})
}

// DBRegistryUpsertMerge opens its own Update for a single merge upsert.
func (db *DB) DBRegistryUpsertMerge(bucket, key []byte, updateFn func(cur []byte) (next []byte, err error)) error {
	return db.Update(func(tx *Tx) error {
		return tx.RegistryUpsertMerge(bucket, key, updateFn)
	})
}

// DBDeliveryEnqueue opens its own Update for a single enqueue.
func (db *DB) DBDeliveryEnqueue(queue, val []byte) ([]byte, error) {
	var key []byte
	if err := db.Update(func(tx *Tx) error {
		k, err := tx.DeliveryEnqueue(queue, val)
		if err != nil {
			return err
		}
		key = append([]byte(nil), k...)
		return nil
	}); err != nil {
		return nil, err
	}
	return key, nil
}

// DBDeliveryClaim opens its own Update for a single claim.
func (db *DB) DBDeliveryClaim(queue, key, expected, newVal []byte) error {
	return db.Update(func(tx *Tx) error {
		return tx.DeliveryClaim(queue, key, expected, newVal)
	})
}

// DBIdempotencyCreateOnly opens its own Update for a single create-only.
func (db *DB) DBIdempotencyCreateOnly(bucket, key, val []byte) error {
	return db.Update(func(tx *Tx) error {
		return tx.IdempotencyCreateOnly(bucket, key, val)
	})
}

// DBEnsureSeamBuckets opens its own Update to create each named bucket
// when missing (idempotent one-time setup).
func (db *DB) DBEnsureSeamBuckets(names ...[]byte) error {
	return db.Update(func(tx *Tx) error {
		return EnsureSeamBuckets(tx, names...)
	})
}
