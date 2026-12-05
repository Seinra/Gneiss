package gneiss

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	berrors "github.com/Seinra/gneiss/v2/errors"
)

// Append-only log with hash chain (S1-S5).
//
// Each log stream lives in its own bucket, owned by the log: keys are
// 8-byte big-endian sequence numbers starting at 1, plus one counter key.
// Do not mix application keys into a log bucket; VerifyAppendChain treats
// every non-counter key as a record and fails closed on anything malformed.
//
// Record layout (value): prevHash[32] | hash[32] | payload, where
// hash = SHA256(prevHash | seqBE | payload) and the genesis prevHash is
// 32 zero bytes. The next sequence is a counter key guarded by compare: a
// concurrent append that lands first makes the loser fail with
// ErrSeqConflict instead of forking the log (same read-then-guarded-write
// shape as UpdateCAS in cas.go).

// appendCounterKey holds the last assigned sequence of a log bucket. It is
// deliberately not 8 bytes long so it can never collide with a seq key.
var appendCounterKey = []byte("\x00seq")

// appendHashLen is the SHA-256 digest size used by the chain.
const appendHashLen = 32

// appendGenesisHash is the prevHash of the first record: a zero array (not
// a slice) so no caller can mutate the shared value through append.
var appendGenesisHash [appendHashLen]byte

// SeqConflictError reports a lost race for a log sequence. It matches both
// berrors.ErrSeqConflict and berrors.ErrCASConflict via errors.Is, so
// handlers written against the older CAS sentinel keep working.
type SeqConflictError struct {
	// Seq is the disputed sequence number.
	Seq uint64
}

// Error implements the error interface.
func (e *SeqConflictError) Error() string {
	return fmt.Sprintf("append conflict: sequence %d already claimed", e.Seq)
}

// Is reports a match for ErrSeqConflict and, for backward compatibility,
// ErrCASConflict: every sequence conflict is a CAS conflict.
func (e *SeqConflictError) Is(target error) bool {
	return target == berrors.ErrSeqConflict || target == berrors.ErrCASConflict
}

// newSeqConflict builds the typed conflict for the disputed sequence.
func newSeqConflict(seq uint64) *SeqConflictError {
	return &SeqConflictError{Seq: seq}
}

// encodeAppendRecord builds the stored value for seq.
func encodeAppendRecord(seq uint64, prevHash, payload []byte) []byte {
	var seqBE [8]byte
	binary.BigEndian.PutUint64(seqBE[:], seq)
	h := sha256.New()
	h.Write(prevHash)
	h.Write(seqBE[:])
	h.Write(payload)
	sum := h.Sum(nil)
	rec := make([]byte, 0, 2*appendHashLen+len(payload))
	rec = append(rec, prevHash...)
	rec = append(rec, sum...)
	return append(rec, payload...)
}

// decodeAppendRecord splits a stored value, failing closed on truncation.
func decodeAppendRecord(rec []byte) (prevHash, hash, payload []byte, err error) {
	if len(rec) < 2*appendHashLen {
		return nil, nil, nil, fmt.Errorf("%w: truncated record (%d bytes)", berrors.ErrCorrupt, len(rec))
	}
	return rec[:appendHashLen], rec[appendHashLen : 2*appendHashLen], rec[2*appendHashLen:], nil
}

// seqKey encodes seq as an 8-byte big-endian key (lexicographic == numeric).
func seqKey(seq uint64) []byte {
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], seq)
	return key[:]
}

// readAppendCounter returns the last assigned sequence of bucket b and
// whether the counter key exists. A present-but-malformed counter fails
// closed instead of reading as zero (zero would clobber record 1).
func readAppendCounter(b *Bucket) (last uint64, present bool, err error) {
	if b == nil {
		return 0, false, nil
	}
	raw := b.Get(appendCounterKey)
	if raw == nil {
		return 0, false, nil
	}
	if len(raw) != 8 {
		return 0, true, fmt.Errorf("%w: malformed log counter (%d bytes)", berrors.ErrCorrupt, len(raw))
	}
	return binary.BigEndian.Uint64(raw), true, nil
}

// appendNext resolves the next sequence and its prevHash from bucket b,
// failing closed when the counter or the head record is corrupt.
func appendNext(b *Bucket) (next uint64, prevHash []byte, err error) {
	last, _, err := readAppendCounter(b)
	if err != nil {
		return 0, nil, err
	}
	next = last + 1
	if last == 0 {
		return next, appendGenesisHash[:], nil
	}
	rec := b.Get(seqKey(last))
	if rec == nil {
		return 0, nil, fmt.Errorf("%w: missing record for seq %d", berrors.ErrCorrupt, last)
	}
	_, hash, _, err := decodeAppendRecord(rec)
	if err != nil {
		return 0, nil, err
	}
	return next, hash, nil
}

// Append atomically appends event to the log stream in bucket (created when
// missing) and returns the assigned sequence number, or a *SeqConflictError
// when a concurrent append won the race. It performs a single attempt: use
// AppendWithRetry to retry.
//
// The read and the guarded write happen in separate transactions (the
// UpdateCAS shape): the counter is compared inside the write transaction,
// so a concurrent commit in between fails closed instead of forking the log.
func (db *DB) Append(bucket, event []byte) (uint64, error) {
	var current []byte
	var viewNext uint64 = 1
	if err := db.View(func(tx *Tx) error {
		b := tx.Bucket(bucket)
		next, _, err := appendNext(b)
		if err != nil {
			return err
		}
		// Snapshot the counter bytes for the compare below. An absent
		// counter reads as nil and matches an untouched bucket.
		if b != nil {
			current = append([]byte(nil), b.Get(appendCounterKey)...)
		}
		viewNext = next
		return nil
	}); err != nil {
		return 0, err
	}

	var assigned uint64
	err := db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucketIfNotExists(bucket)
		if err != nil {
			return err
		}
		if !bytes.Equal(b.Get(appendCounterKey), current) {
			disputed := viewNext
			if rival := b.Get(appendCounterKey); len(rival) == 8 {
				disputed = binary.BigEndian.Uint64(rival) + 1
			}
			return newSeqConflict(disputed)
		}
		next, prev, err := appendNext(b)
		if err != nil {
			return err
		}
		if err := b.Put(seqKey(next), encodeAppendRecord(next, prev, event)); err != nil {
			return err
		}
		var counter [8]byte
		binary.BigEndian.PutUint64(counter[:], next)
		if err := b.Put(appendCounterKey, counter[:]); err != nil {
			return err
		}
		assigned = next
		return nil
	})
	if err != nil {
		return 0, err
	}
	return assigned, nil
}

// AppendWithRetry appends event like Append, retrying on sequence conflicts
// up to maxRetries retries after the first attempt. A nil event is stored
// as an empty payload. Non-positive maxRetries means a single attempt.
func (db *DB) AppendWithRetry(bucket, event []byte, maxRetries int) (uint64, error) {
	attempts := maxRetries + 1
	if attempts < 1 {
		attempts = 1
	}
	var lastErr error
	for i := 0; i < attempts; i++ {
		seq, err := db.Append(bucket, event)
		if err == nil {
			return seq, nil
		}
		var conflict *SeqConflictError
		if !errors.As(err, &conflict) {
			return 0, err
		}
		lastErr = err
	}
	return 0, lastErr
}

// AppendAt writes event at the explicit sequence seq for replays: an
// occupied slot holding the identical recomputed record returns nil, an
// occupied slot holding anything else returns a *SeqConflictError, and an
// empty slot is filled only when its predecessor exists (or seq is 1),
// advancing the counter to max(counter, seq). An empty slot with no
// predecessor fails closed with a *SeqConflictError, and seq 0 is a plain
// programmer error with no sentinel.
func (db *DB) AppendAt(bucket []byte, seq uint64, event []byte) error {
	if seq == 0 {
		return fmt.Errorf("append: seq must start at 1, got 0")
	}
	return db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucketIfNotExists(bucket)
		if err != nil {
			return err
		}
		prev, err := appendPrevHash(b, seq)
		if err != nil {
			return err
		}
		if stored := b.Get(seqKey(seq)); stored != nil {
			if bytes.Equal(stored, encodeAppendRecord(seq, prev, event)) {
				return nil
			}
			return newSeqConflict(seq)
		}
		if err := b.Put(seqKey(seq), encodeAppendRecord(seq, prev, event)); err != nil {
			return err
		}
		last, _, err := readAppendCounter(b)
		if err != nil {
			return err
		}
		if seq > last {
			var counter [8]byte
			binary.BigEndian.PutUint64(counter[:], seq)
			if err := b.Put(appendCounterKey, counter[:]); err != nil {
				return err
			}
		}
		return nil
	})
}

// appendPrevHash resolves the prevHash for seq: genesis for seq 1, the head
// hash of seq-1 otherwise. A missing predecessor fails closed with a
// *SeqConflictError so replays can never punch a gap in the chain.
func appendPrevHash(b *Bucket, seq uint64) ([]byte, error) {
	if seq == 1 {
		return appendGenesisHash[:], nil
	}
	rec := b.Get(seqKey(seq - 1))
	if rec == nil {
		return nil, newSeqConflict(seq)
	}
	_, hash, _, err := decodeAppendRecord(rec)
	if err != nil {
		return nil, err
	}
	return hash, nil
}

// VerifyAppendChain checks the record chain of the log stream in bucket:
// the key set must be exactly {counter} ∪ {1..last} with no orphans or
// foreign keys, and every record must link by matching prevHash/hash pairs
// recomputed over the stored payload. It returns nil on a healthy log
// (including a missing-counter empty bucket) and a fail-closed error
// otherwise; short records never panic.
func (db *DB) VerifyAppendChain(bucket []byte) error {
	return db.View(func(tx *Tx) error {
		b := tx.Bucket(bucket)
		if b == nil {
			return fmt.Errorf("%w: missing log bucket", berrors.ErrBucketNotFound)
		}
		last, present, err := readAppendCounter(b)
		if err != nil {
			return err
		}
		records := make(map[uint64][]byte)
		cursor := b.Cursor()
		for key, val := cursor.First(); key != nil; key, val = cursor.Next() {
			if bytes.Equal(key, appendCounterKey) {
				continue
			}
			if len(key) != 8 {
				return fmt.Errorf("%w: foreign key in log bucket", berrors.ErrCorrupt)
			}
			seq := binary.BigEndian.Uint64(key)
			if !present || seq < 1 || seq > last {
				return fmt.Errorf("%w: orphan record for seq %d", berrors.ErrCorrupt, seq)
			}
			records[seq] = append([]byte(nil), val...)
		}
		if !present {
			if len(records) != 0 {
				return fmt.Errorf("%w: records without counter", berrors.ErrCorrupt)
			}
			return nil
		}
		if uint64(len(records)) != last {
			return fmt.Errorf("%w: want %d records, found %d", berrors.ErrCorrupt, last, len(records))
		}
		prev := appendGenesisHash[:]
		for seq := uint64(1); seq <= last; seq++ {
			rec, ok := records[seq]
			if !ok {
				return fmt.Errorf("%w: missing record for seq %d", berrors.ErrCorrupt, seq)
			}
			prevHash, _, payload, err := decodeAppendRecord(rec)
			if err != nil {
				return err
			}
			if !bytes.Equal(prevHash, prev) {
				return fmt.Errorf("%w: chain break at seq %d", berrors.ErrCorrupt, seq)
			}
			var seqBE [8]byte
			binary.BigEndian.PutUint64(seqBE[:], seq)
			h := sha256.New()
			h.Write(prevHash)
			h.Write(seqBE[:])
			h.Write(payload)
			stored := rec[appendHashLen : 2*appendHashLen]
			if !bytes.Equal(stored, h.Sum(nil)) {
				return fmt.Errorf("%w: hash mismatch at seq %d", berrors.ErrCorrupt, seq)
			}
			prev = append([]byte(nil), stored...)
		}
		return nil
	})
}
