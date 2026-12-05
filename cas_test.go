package gneiss_test

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	gerr "github.com/Seinra/gneiss/v2/errors"
)

func openCASTestDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, err := gneiss.Open(filepath.Join(t.TempDir(), "cas.db"), 0600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func seedCASBucket(t *testing.T, db *gneiss.DB, bucket string, kv map[string]string) {
	t.Helper()
	err := db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte(bucket))
		if err != nil {
			return err
		}
		for k, v := range kv {
			if err := b.Put([]byte(k), []byte(v)); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)
}

func getCASValue(t *testing.T, db *gneiss.DB, bucket, key string) []byte {
	t.Helper()
	var out []byte
	err := db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket([]byte(bucket))
		if b == nil {
			return nil
		}
		out = append([]byte(nil), b.Get([]byte(key))...)
		return nil
	})
	require.NoError(t, err)
	return out
}

func TestUpdateCAS(t *testing.T) {
	t.Run("happy replaces on match", func(t *testing.T) {
		db := openCASTestDB(t)
		seedCASBucket(t, db, "s", map[string]string{"k": "v0"})

		require.NoError(t, db.UpdateCAS([]byte("s"), []byte("k"), []byte("v0"), []byte("v1")))
		require.Equal(t, []byte("v1"), getCASValue(t, db, "s", "k"))
	})

	t.Run("happy creates on nil expected when missing", func(t *testing.T) {
		db := openCASTestDB(t)
		seedCASBucket(t, db, "s", map[string]string{})

		require.NoError(t, db.UpdateCAS([]byte("s"), []byte("new"), nil, []byte("v")))
		require.Equal(t, []byte("v"), getCASValue(t, db, "s", "new"))
	})

	t.Run("empty expected matches missing key like nil", func(t *testing.T) {
		db := openCASTestDB(t)
		seedCASBucket(t, db, "s", map[string]string{})

		require.NoError(t, db.UpdateCAS([]byte("s"), []byte("new"), []byte{}, []byte("v")))
		require.Equal(t, []byte("v"), getCASValue(t, db, "s", "new"))
	})

	t.Run("conflict aborts leaving value intact", func(t *testing.T) {
		db := openCASTestDB(t)
		seedCASBucket(t, db, "s", map[string]string{"k": "v0"})

		err := db.UpdateCAS([]byte("s"), []byte("k"), []byte("stale"), []byte("v1"))
		require.Error(t, err)
		require.True(t, errors.Is(err, gerr.ErrCASConflict), "expected ErrCASConflict, got %v", err)
		require.Equal(t, []byte("v0"), getCASValue(t, db, "s", "k"))
	})

	t.Run("missing bucket returns ErrBucketNotFound", func(t *testing.T) {
		db := openCASTestDB(t)

		err := db.UpdateCAS([]byte("nope"), []byte("k"), nil, []byte("v"))
		require.Error(t, err)
		require.True(t, errors.Is(err, gerr.ErrBucketNotFound), "expected ErrBucketNotFound, got %v", err)
	})
}

func TestCreateOnly(t *testing.T) {
	t.Run("creates when missing", func(t *testing.T) {
		db := openCASTestDB(t)
		seedCASBucket(t, db, "s", map[string]string{})

		require.NoError(t, db.CreateOnly([]byte("s"), []byte("k"), []byte("v")))
		require.Equal(t, []byte("v"), getCASValue(t, db, "s", "k"))
	})

	t.Run("rejects existing leaving value intact", func(t *testing.T) {
		db := openCASTestDB(t)
		seedCASBucket(t, db, "s", map[string]string{"k": "v0"})

		err := db.CreateOnly([]byte("s"), []byte("k"), []byte("v1"))
		require.Error(t, err)
		require.True(t, errors.Is(err, gerr.ErrCASConflict), "expected ErrCASConflict, got %v", err)
		require.Equal(t, []byte("v0"), getCASValue(t, db, "s", "k"))
	})

	t.Run("missing bucket returns ErrBucketNotFound", func(t *testing.T) {
		db := openCASTestDB(t)

		err := db.CreateOnly([]byte("nope"), []byte("k"), []byte("v"))
		require.Error(t, err)
		require.True(t, errors.Is(err, gerr.ErrBucketNotFound), "expected ErrBucketNotFound, got %v", err)
	})
}

func TestPutAutoKey(t *testing.T) {
	db := openCASTestDB(t)

	const n = 25
	keys := make([]string, 0, n)
	seen := map[string]struct{}{}
	for i := 0; i < n; i++ {
		k, err := db.PutAutoKey([]byte("log"), []byte(fmt.Sprintf("v%02d", i)))
		require.NoError(t, err)
		require.Len(t, k, 20, "auto key must be 20 zero-padded digits, got %q", string(k))
		_, dup := seen[string(k)]
		require.False(t, dup, "duplicate auto key %q", string(k))
		seen[string(k)] = struct{}{}
		keys = append(keys, string(k))
	}

	for i := 1; i < len(keys); i++ {
		require.Greater(t, keys[i], keys[i-1], "auto keys must be monotonically increasing")
	}
	for i := 0; i < n; i++ {
		require.Equal(t, []byte(fmt.Sprintf("v%02d", i)), getCASValue(t, db, "log", keys[i]))
	}
}

func TestUpdateCASWithRetry(t *testing.T) {
	t.Run("converges after a conflict", func(t *testing.T) {
		db := openCASTestDB(t)
		seedCASBucket(t, db, "s", map[string]string{"k": "v0"})

		calls := 0
		err := db.UpdateCASWithRetry([]byte("s"), []byte("k"), func(current []byte) ([]byte, error) {
			calls++
			if calls == 1 {
				// Sabotage the first attempt: move the value under the
				// retry loop so the first UpdateCAS sees a conflict.
				if err := db.Update(func(tx *gneiss.Tx) error {
					return tx.Bucket([]byte("s")).Put([]byte("k"), []byte("v1"))
				}); err != nil {
					return nil, err
				}
			}
			next := append(append([]byte(nil), current...), []byte("+")...)
			return next, nil
		}, 3)
		require.NoError(t, err)
		require.GreaterOrEqual(t, calls, 2, "expected at least one retry")
		require.Equal(t, []byte("v1+"), getCASValue(t, db, "s", "k"))
	})

	t.Run("surfaces conflict when retries exhausted", func(t *testing.T) {
		db := openCASTestDB(t)
		seedCASBucket(t, db, "s", map[string]string{"k": "v0"})

		err := db.UpdateCASWithRetry([]byte("s"), []byte("k"), func(current []byte) ([]byte, error) {
			// Always move the target so every attempt conflicts.
			if werr := db.Update(func(tx *gneiss.Tx) error {
				return tx.Bucket([]byte("s")).Put([]byte("k"), append(append([]byte(nil), current...), []byte("x")...))
			}); werr != nil {
				return nil, werr
			}
			return []byte("never"), nil
		}, 2)
		require.Error(t, err)
		require.True(t, errors.Is(err, gerr.ErrCASConflict), "expected ErrCASConflict, got %v", err)
	})

	t.Run("non-positive maxRetries means a single attempt", func(t *testing.T) {
		for _, maxRetries := range []int{-1, 0} {
			db := openCASTestDB(t)
			seedCASBucket(t, db, "s", map[string]string{"k": "v0"})

			calls := 0
			err := db.UpdateCASWithRetry([]byte("s"), []byte("k"), func(current []byte) ([]byte, error) {
				calls++
				if werr := db.Update(func(tx *gneiss.Tx) error {
					return tx.Bucket([]byte("s")).Put([]byte("k"), append(append([]byte(nil), current...), []byte("x")...))
				}); werr != nil {
					return nil, werr
				}
				return []byte("never"), nil
			}, maxRetries)
			require.Error(t, err, "maxRetries=%d", maxRetries)
			require.True(t, errors.Is(err, gerr.ErrCASConflict), "maxRetries=%d: expected ErrCASConflict, got %v", maxRetries, err)
			require.Equal(t, 1, calls, "maxRetries=%d must attempt exactly once", maxRetries)
		}
	})

	t.Run("updateFn error aborts without retry", func(t *testing.T) {
		db := openCASTestDB(t)
		seedCASBucket(t, db, "s", map[string]string{"k": "v0"})

		boom := errors.New("merge failed")
		calls := 0
		err := db.UpdateCASWithRetry([]byte("s"), []byte("k"), func(current []byte) ([]byte, error) {
			calls++
			return nil, boom
		}, 3)
		require.ErrorIs(t, err, boom)
		require.Equal(t, 1, calls)
		require.Equal(t, []byte("v0"), getCASValue(t, db, "s", "k"))
	})
}

func TestBatchPropagatesCASConflict(t *testing.T) {
	db := openCASTestDB(t)
	seedCASBucket(t, db, "s", map[string]string{"k": "v0"})

	err := db.Batch(func(tx *gneiss.Tx) error {
		v := tx.Bucket([]byte("s")).Get([]byte("k"))
		if !bytes.Equal(v, []byte("stale")) {
			return gerr.ErrCASConflict
		}
		return tx.Bucket([]byte("s")).Put([]byte("k"), []byte("v1"))
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, gerr.ErrCASConflict), "expected ErrCASConflict, got %v", err)
	require.Equal(t, []byte("v0"), getCASValue(t, db, "s", "k"))
}
