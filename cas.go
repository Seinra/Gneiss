package gneiss

import (
	"bytes"
	"errors"
	"fmt"

	berrors "github.com/Seinra/gneiss/v2/errors"
)

// CAS helpers (T6, S2): compare-and-swap on plain keys with no format,
// table, or lock changes. The engine detects (abort + ErrCASConflict);
// the application decides (merge, retry, rekey).
//
// Batch rule: ErrCASConflict is retryable and propagates. A Batch function
// must do the Get+compare inline and return ErrCASConflict on mismatch —
// Batch re-runs the failing call solo and the caller observes the sentinel
// via errors.Is, exactly as with Update. These helpers themselves must not
// be called from inside a Batch/Update/View function (they open their own
// transactions).
//
// Comparison semantics differ per helper: UpdateCAS compares stored values
// with bytes.Equal (nil and empty both match a missing key; any non-empty
// expected never matches it); CreateOnly checks key existence via cursor
// Seek and performs no value comparison; PutAutoKey performs no comparison
// and always allocates a fresh key.

// UpdateCAS writes newVal to key in bucket only when the current value
// equals expected. On mismatch the transaction rolls back, the stored
// value is left intact, and ErrCASConflict is returned.
func (db *DB) UpdateCAS(bucket, key, expected, newVal []byte) error {
	return db.Update(func(tx *Tx) error {
		b := tx.Bucket(bucket)
		if b == nil {
			return berrors.ErrBucketNotFound
		}
		if !bytes.Equal(b.Get(key), expected) {
			return berrors.ErrCASConflict
		}
		return b.Put(key, newVal)
	})
}

// CreateOnly writes val to key in bucket only when the key does not exist
// yet. When the key already exists the transaction rolls back, the stored
// value is left intact, and ErrCASConflict is returned.
func (db *DB) CreateOnly(bucket, key, val []byte) error {
	return db.Update(func(tx *Tx) error {
		b := tx.Bucket(bucket)
		if b == nil {
			return berrors.ErrBucketNotFound
		}
		if k, _ := b.Cursor().Seek(key); bytes.Equal(k, key) {
			return berrors.ErrCASConflict
		}
		return b.Put(key, val)
	})
}

// autoKeyWidth is the zero-padded decimal width of PutAutoKey keys: 20 is
// the digit count of math.MaxUint64 (18446744073709551615), so every
// sequence value fits and keys sort lexicographically in insertion order.
const autoKeyWidth = 20

// PutAutoKey appends val under a fresh unique key in bucket and returns the
// generated key. The key is the bucket sequence formatted as autoKeyWidth
// zero-padded decimal digits, so keys sort lexicographically in insertion
// order and concurrent appends never collide (single writer + NextSequence).
// The bucket is created when missing.
func (db *DB) PutAutoKey(bucket, val []byte) ([]byte, error) {
	var autoKey []byte
	err := db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucketIfNotExists(bucket)
		if err != nil {
			return err
		}
		seq, err := b.NextSequence()
		if err != nil {
			return err
		}
		autoKey = []byte(fmt.Sprintf("%0*d", autoKeyWidth, seq))
		return b.Put(autoKey, val)
	})
	if err != nil {
		return nil, err
	}
	return autoKey, nil
}

// UpdateCASWithRetry reads the current value of key, lets updateFn merge it
// into the next value, and writes it back with UpdateCAS. On ErrCASConflict
// it re-reads and retries, up to maxRetries retries after the first attempt.
// A nil updateFn result error aborts immediately without retry; when retries
// are exhausted the last ErrCASConflict is returned. Non-positive maxRetries
// means a single attempt.
func (db *DB) UpdateCASWithRetry(bucket, key []byte, updateFn func(current []byte) (next []byte, err error), maxRetries int) error {
	var current []byte
	if err := db.View(func(tx *Tx) error {
		if b := tx.Bucket(bucket); b != nil {
			current = append([]byte(nil), b.Get(key)...)
		}
		return nil
	}); err != nil {
		return err
	}

	attempts := maxRetries + 1
	if attempts < 1 {
		attempts = 1
	}
	var lastErr error
	for i := 0; i < attempts; i++ {
		next, err := updateFn(append([]byte(nil), current...))
		if err != nil {
			return err
		}
		if uerr := db.UpdateCAS(bucket, key, current, next); uerr == nil {
			return nil
		} else if !isCASConflict(uerr) {
			return uerr
		} else {
			lastErr = uerr
		}
		if i < attempts-1 {
			if verr := db.View(func(tx *Tx) error {
				current = current[:0]
				if b := tx.Bucket(bucket); b != nil {
					current = append(current, b.Get(key)...)
				}
				return nil
			}); verr != nil {
				return verr
			}
		}
	}
	return lastErr
}

func isCASConflict(err error) bool {
	return errors.Is(err, berrors.ErrCASConflict)
}
