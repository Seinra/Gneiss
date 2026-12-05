package gneiss_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	gerr "github.com/Seinra/gneiss/v2/errors"
)

func openAppendTestDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, err := gneiss.Open(filepath.Join(t.TempDir(), "append.db"), 0600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

var appendBucket = []byte("log")

func appendRecordPayload(t *testing.T, db *gneiss.DB, bucket []byte, seq uint64) []byte {
	t.Helper()
	var out []byte
	err := db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket(bucket)
		if b == nil {
			return fmt.Errorf("missing bucket")
		}
		var key [8]byte
		binary.BigEndian.PutUint64(key[:], seq)
		rec := b.Get(key[:])
		if rec == nil {
			return fmt.Errorf("missing seq %d", seq)
		}
		out = append([]byte(nil), rec...)
		return nil
	})
	require.NoError(t, err)
	// value layout: prevHash[32] | hash[32] | payload
	require.GreaterOrEqual(t, len(out), 64)
	return out[64:]
}

func TestAppend_SequentialDense(t *testing.T) {
	db := openAppendTestDB(t)
	const total = 16
	for want := uint64(1); want <= total; want++ {
		event := []byte(fmt.Sprintf("event-%d", want))
		got, err := db.Append(appendBucket, event)
		require.NoError(t, err)
		require.Equal(t, want, got, "seq must be dense starting at 1")
	}
	for want := uint64(1); want <= total; want++ {
		payload := appendRecordPayload(t, db, appendBucket, want)
		require.Equal(t, []byte(fmt.Sprintf("event-%d", want)), payload)
	}
	require.NoError(t, db.VerifyAppendChain(appendBucket))
}

func TestAppend_NilEvent(t *testing.T) {
	db := openAppendTestDB(t)
	seq, err := db.Append(appendBucket, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(1), seq)
	require.Equal(t, []byte{}, appendRecordPayload(t, db, appendBucket, 1))
	require.NoError(t, db.VerifyAppendChain(appendBucket))
}

func TestAppend_ConflictIsDual(t *testing.T) {
	db := openAppendTestDB(t)
	_, err := db.Append(appendBucket, []byte("first"))
	require.NoError(t, err)
	// Occupied slot with a different payload is the deterministic
	// conflict source: it must match both sentinels.
	err = db.AppendAt(appendBucket, 1, []byte("different"))
	require.Error(t, err)
	require.ErrorIs(t, err, gerr.ErrSeqConflict)
	require.ErrorIs(t, err, gerr.ErrCASConflict)
	var typed *gneiss.SeqConflictError
	require.True(t, errors.As(err, &typed), "expected *SeqConflictError, got %T", err)
	require.Equal(t, uint64(1), typed.Seq)
}

func TestVerifyAppendChain_Tamper(t *testing.T) {
	seed := func(t *testing.T) *gneiss.DB {
		t.Helper()
		db := openAppendTestDB(t)
		for i := 1; i <= 4; i++ {
			_, err := db.Append(appendBucket, []byte(fmt.Sprintf("event-%d", i)))
			require.NoError(t, err)
		}
		return db
	}
	seqKey := func(seq uint64) []byte {
		var key [8]byte
		binary.BigEndian.PutUint64(key[:], seq)
		return key[:]
	}

	t.Run("flipped payload breaks linkage", func(t *testing.T) {
		db := seed(t)
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			b := tx.Bucket(appendBucket)
			rec := append([]byte(nil), b.Get(seqKey(2))...)
			rec[len(rec)-1] ^= 0xFF
			return b.Put(seqKey(2), rec)
		}))
		err := db.VerifyAppendChain(appendBucket)
		require.ErrorIs(t, err, gerr.ErrCorrupt)
	})

	t.Run("truncated record never panics", func(t *testing.T) {
		db := seed(t)
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.Bucket(appendBucket).Put(seqKey(3), []byte{1, 2, 3})
		}))
		err := db.VerifyAppendChain(appendBucket)
		require.ErrorIs(t, err, gerr.ErrCorrupt)
	})

	t.Run("deleted record is missing", func(t *testing.T) {
		db := seed(t)
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.Bucket(appendBucket).Delete(seqKey(2))
		}))
		err := db.VerifyAppendChain(appendBucket)
		require.ErrorIs(t, err, gerr.ErrCorrupt)
	})

	t.Run("orphan seq beyond counter", func(t *testing.T) {
		db := seed(t)
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.Bucket(appendBucket).Put(seqKey(99), bytes.Repeat([]byte{7}, 70))
		}))
		err := db.VerifyAppendChain(appendBucket)
		require.ErrorIs(t, err, gerr.ErrCorrupt)
	})

	t.Run("foreign key rejected", func(t *testing.T) {
		db := seed(t)
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.Bucket(appendBucket).Put([]byte("user"), []byte("intruder"))
		}))
		err := db.VerifyAppendChain(appendBucket)
		require.ErrorIs(t, err, gerr.ErrCorrupt)
	})

	t.Run("malformed counter fails closed", func(t *testing.T) {
		db := seed(t)
		var before []byte
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			before = append([]byte(nil), tx.Bucket(appendBucket).Get(seqKey(1))...)
			return nil
		}))
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.Bucket(appendBucket).Put([]byte("\x00seq"), []byte{1, 2, 3})
		}))
		err := db.VerifyAppendChain(appendBucket)
		require.ErrorIs(t, err, gerr.ErrCorrupt)
		// A racing Append must fail closed too and must not overwrite record 1.
		_, err = db.Append(appendBucket, []byte("racer"))
		require.ErrorIs(t, err, gerr.ErrCorrupt)
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			after := tx.Bucket(appendBucket).Get(seqKey(1))
			require.Equal(t, before, after, "corrupt counter must not clobber record 1")
			return nil
		}))
	})
}

func TestAppendAt_Matrix(t *testing.T) {
	t.Run("first seq on fresh bucket", func(t *testing.T) {
		db := openAppendTestDB(t)
		require.NoError(t, db.AppendAt(appendBucket, 1, []byte("genesis")))
		require.Equal(t, []byte("genesis"), appendRecordPayload(t, db, appendBucket, 1))
		require.NoError(t, db.VerifyAppendChain(appendBucket))
	})

	t.Run("idempotent replay returns nil", func(t *testing.T) {
		db := openAppendTestDB(t)
		require.NoError(t, db.AppendAt(appendBucket, 1, []byte("genesis")))
		require.NoError(t, db.AppendAt(appendBucket, 1, []byte("genesis")))
		require.NoError(t, db.VerifyAppendChain(appendBucket))
	})

	t.Run("occupied different conflicts", func(t *testing.T) {
		db := openAppendTestDB(t)
		require.NoError(t, db.AppendAt(appendBucket, 1, []byte("genesis")))
		err := db.AppendAt(appendBucket, 1, []byte("other"))
		require.ErrorIs(t, err, gerr.ErrSeqConflict)
		require.ErrorIs(t, err, gerr.ErrCASConflict)
	})

	t.Run("gap without predecessor conflicts", func(t *testing.T) {
		db := openAppendTestDB(t)
		err := db.AppendAt(appendBucket, 3, []byte("gap"))
		require.ErrorIs(t, err, gerr.ErrSeqConflict)
	})

	t.Run("seq zero is plain programmer error", func(t *testing.T) {
		db := openAppendTestDB(t)
		err := db.AppendAt(appendBucket, 0, []byte("nope"))
		require.Error(t, err)
		require.NotErrorIs(t, err, gerr.ErrSeqConflict)
		require.NotErrorIs(t, err, gerr.ErrCASConflict)
	})

	t.Run("counter keeps max on replay", func(t *testing.T) {
		db := openAppendTestDB(t)
		for i := 1; i <= 3; i++ {
			_, err := db.Append(appendBucket, []byte(fmt.Sprintf("event-%d", i)))
			require.NoError(t, err)
		}
		require.NoError(t, db.AppendAt(appendBucket, 2, []byte("event-2")))
		next, err := db.Append(appendBucket, []byte("event-4"))
		require.NoError(t, err)
		require.Equal(t, uint64(4), next, "replay must not move the counter backwards")
		require.NoError(t, db.VerifyAppendChain(appendBucket))
	})
}

func TestAppendWithRetry_Concurrent(t *testing.T) {
	db := openAppendTestDB(t)
	const workers = 8
	const perWorker = 25
	const total = workers * perWorker

	seqs := make(chan uint64, total)
	errs := make(chan error, total)
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				seq, err := db.AppendWithRetry(appendBucket, []byte(fmt.Sprintf("w%d-%d", worker, i)), 500)
				if err != nil {
					errs <- err
					return
				}
				seqs <- seq
			}
		}(worker)
	}
	wg.Wait()
	close(seqs)
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	var got []uint64
	for seq := range seqs {
		got = append(got, seq)
	}
	require.NotEmpty(t, got, "at least one append must land")
	sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
	require.Len(t, got, total)
	for i, seq := range got {
		require.Equal(t, uint64(i+1), seq, "seqs must be dense with no duplicates")
	}
	require.NoError(t, db.VerifyAppendChain(appendBucket))
}

func TestAppend_SingleAttemptConcurrentProperties(t *testing.T) {
	db := openAppendTestDB(t)
	const workers = 8
	const perWorker = 25

	type outcome struct {
		seq uint64
		err error
	}
	outcomes := make(chan outcome, workers*perWorker)
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				seq, err := db.Append(appendBucket, []byte(fmt.Sprintf("w%d-%d", worker, i)))
				outcomes <- outcome{seq: seq, err: err}
			}
		}(worker)
	}
	wg.Wait()
	close(outcomes)

	var landed []uint64
	for res := range outcomes {
		if res.err != nil {
			// Property: every single-attempt failure is a typed seq conflict.
			require.ErrorIs(t, res.err, gerr.ErrSeqConflict)
			require.ErrorIs(t, res.err, gerr.ErrCASConflict)
			continue
		}
		landed = append(landed, res.seq)
	}
	sort.Slice(landed, func(i, j int) bool { return landed[i] < landed[j] })
	for i := 1; i < len(landed); i++ {
		require.NotEqual(t, landed[i-1], landed[i], "assigned seqs must be unique")
	}
	for i, seq := range landed {
		require.Equal(t, uint64(i+1), seq, "landed seqs must stay dense from 1")
	}
	require.NoError(t, db.VerifyAppendChain(appendBucket))
}
