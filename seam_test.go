package gneiss_test

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	gerr "github.com/Seinra/gneiss/v2/errors"
)

func openSeamTestDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, err := gneiss.Open(filepath.Join(t.TempDir(), "seam.db"), 0600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func requireCASConflict(t *testing.T, err error, bucket, key string) {
	t.Helper()
	require.Error(t, err)
	require.True(t, errors.Is(err, gerr.ErrCASConflict), "expected ErrCASConflict, got %v", err)
	var e2 *gneiss.E2Error
	require.True(t, errors.As(err, &e2), "expected *E2Error, got %T", err)
	require.Equal(t, bucket, string(e2.Bucket))
	if key != "" {
		require.Equal(t, key, string(e2.Key))
	}
}

func TestSeamRegistryUpsertScan(t *testing.T) {
	db := openSeamTestDB(t)

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return gneiss.EnsureSeamBuckets(tx, gneiss.SeamRegistryBucket)
	}))

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.RegistryUpsert(gneiss.SeamRegistryBucket, []byte("svc/a"), []byte("v1"))
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.RegistryUpsertMerge(gneiss.SeamRegistryBucket, []byte("svc/b"), func(cur []byte) ([]byte, error) {
			if len(cur) == 0 {
				return []byte("v1"), nil
			}
			return append(append([]byte(nil), cur...), []byte("+v2")...), nil
		})
	}))
	// Second merge must observe the first write (read-modify-write, not fixed value).
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.RegistryUpsertMerge(gneiss.SeamRegistryBucket, []byte("svc/b"), func(cur []byte) ([]byte, error) {
			if len(cur) == 0 {
				return []byte("v1"), nil
			}
			return append(append([]byte(nil), cur...), []byte("+v2")...), nil
		})
	}))

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		seq, err := tx.SeamScan(gneiss.SeamRegistryBucket, []byte("svc/"))
		require.NoError(t, err)
		var keys []string
		want := map[string]string{"svc/a": "v1", "svc/b": "v1+v2"}
		for kv := range seq {
			keys = append(keys, string(kv.K))
			// Slices alias mmap: copy before use outside tx is caller duty;
			// here we only record strings inside the iteration.
			require.Equal(t, want[string(kv.K)], string(kv.V))
		}
		require.Equal(t, []string{"svc/a", "svc/b"}, keys)
		return nil
	}))

	// Compat alias delegates to SeamScan (same contract).
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		seq, err := tx.RegistryScan(gneiss.SeamRegistryBucket, []byte("svc/"))
		require.NoError(t, err)
		n := 0
		for range seq {
			n++
		}
		require.Equal(t, 2, n)
		return nil
	}))

	// Missing bucket fail-closed.
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, err := tx.SeamScan([]byte("nope"), nil)
		require.True(t, errors.Is(err, gerr.ErrBucketNotFound))
		return nil
	}))
}

func TestSeamDeliveryEnqueueClaim(t *testing.T) {
	db := openSeamTestDB(t)

	var key []byte
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		k, err := tx.DeliveryEnqueue(gneiss.SeamDeliveryQueueBucket, []byte("PENDING|payload-1"))
		require.NoError(t, err)
		key = append([]byte(nil), k...)
		return nil
	}))
	require.Len(t, key, 20)

	// Happy claim: PENDING -> CLAIMED.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.DeliveryClaim(gneiss.SeamDeliveryQueueBucket, key, []byte("PENDING|payload-1"), []byte("CLAIMED|payload-1"))
	}))

	// Double-claim with stale expected → ErrCASConflict, value intact.
	claimErr := db.Update(func(tx *gneiss.Tx) error {
		return tx.DeliveryClaim(gneiss.SeamDeliveryQueueBucket, key, []byte("PENDING|payload-1"), []byte("CLAIMED|payload-1"))
	})
	requireCASConflict(t, claimErr, "delivery_queue", string(key))

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		got := tx.Bucket(gneiss.SeamDeliveryQueueBucket).Get(key)
		require.True(t, bytes.Equal(got, []byte("CLAIMED|payload-1")))
		return nil
	}))
}

func TestSeamIdempotencyCreateOnly(t *testing.T) {
	db := openSeamTestDB(t)

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return gneiss.EnsureSeamBuckets(tx, gneiss.SeamIdempotencyBucket)
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.IdempotencyCreateOnly(gneiss.SeamIdempotencyBucket, []byte("hash-1"), []byte("enqueued"))
	}))
	dupErr := db.Update(func(tx *gneiss.Tx) error {
		return tx.IdempotencyCreateOnly(gneiss.SeamIdempotencyBucket, []byte("hash-1"), []byte("enqueued"))
	})
	requireCASConflict(t, dupErr, "idempotency", "hash-1")
}

func TestSeamCompositionAtomic(t *testing.T) {
	db := openSeamTestDB(t)

	// Idempotency + enqueue in ONE Update (Pin-4 composition).
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		if err := gneiss.EnsureSeamBuckets(tx, gneiss.SeamIdempotencyBucket); err != nil {
			return err
		}
		if err := tx.IdempotencyCreateOnly(gneiss.SeamIdempotencyBucket, []byte("hash-9"), []byte("seen")); err != nil {
			return err
		}
		_, err := tx.DeliveryEnqueue(gneiss.SeamDeliveryQueueBucket, []byte("PENDING|p9"))
		return err
	}))

	// Retry with same idempotency key must abort the whole tx: no second enqueue.
	conflict := db.Update(func(tx *gneiss.Tx) error {
		if err := tx.IdempotencyCreateOnly(gneiss.SeamIdempotencyBucket, []byte("hash-9"), []byte("seen")); err != nil {
			return err
		}
		_, err := tx.DeliveryEnqueue(gneiss.SeamDeliveryQueueBucket, []byte("PENDING|p9-dup"))
		return err
	})
	requireCASConflict(t, conflict, "idempotency", "hash-9")

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		seq, err := tx.SeamScan(gneiss.SeamDeliveryQueueBucket, nil)
		// SeamScan on queue bucket: same iterator contract (empty prefix = All).
		require.NoError(t, err)
		n := 0
		for range seq {
			n++
		}
		require.Equal(t, 1, n, "conflicted composition must not enqueue a duplicate")
		return nil
	}))
}

func TestSeamDBWrappers(t *testing.T) {
	db := openSeamTestDB(t)

	require.NoError(t, db.DBEnsureSeamBuckets(gneiss.SeamRegistryBucket, gneiss.SeamDeliveryQueueBucket, gneiss.SeamIdempotencyBucket))
	require.NoError(t, db.DBEnsureSeamBuckets(gneiss.SeamRegistryBucket))

	require.NoError(t, db.DBRegistryUpsert(gneiss.SeamRegistryBucket, []byte("k"), []byte("w1")))
	require.NoError(t, db.DBRegistryUpsertMerge(gneiss.SeamRegistryBucket, []byte("k2"), func(cur []byte) ([]byte, error) {
		return []byte("w2"), nil
	}))

	k, err := db.DBDeliveryEnqueue(gneiss.SeamDeliveryQueueBucket, []byte("PENDING|w"))
	require.NoError(t, err)
	require.Len(t, k, 20)
	require.NoError(t, db.DBDeliveryClaim(gneiss.SeamDeliveryQueueBucket, k, []byte("PENDING|w"), []byte("CLAIMED|w")))
	require.NoError(t, db.DBIdempotencyCreateOnly(gneiss.SeamIdempotencyBucket, []byte("h"), []byte("v")))
}
