package gneiss_test

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	gerr "github.com/Seinra/gneiss/v2/errors"
)

// T2 TTL tests (D6 R1-R3, R5-sweep, R6-ttl). Table-driven + TempDir.
// TTLNow is process-global: no t.Parallel anywhere in this file.

func openTTLTestDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, err := gneiss.Open(filepath.Join(t.TempDir(), "ttl.db"), 0o600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func pinTTLNow(t *testing.T, now time.Time) {
	t.Helper()
	old := gneiss.TTLNow
	gneiss.TTLNow = func() time.Time { return now }
	t.Cleanup(func() { gneiss.TTLNow = old })
}

func ttlSidecars(bucket string) (at, byexp []byte) {
	return []byte("__ttl_" + bucket + "_at"), []byte("__ttl_" + bucket + "_byexp")
}

// ttlCount counts keys in bucket; exists=false when the bucket is absent.
func ttlCount(t *testing.T, db *gneiss.DB, bucket []byte) (n int, exists bool) {
	t.Helper()
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket(bucket)
		if b == nil {
			return nil
		}
		exists = true
		return b.ForEach(func(_, _ []byte) error { n++; return nil })
	}))
	return n, exists
}

func ttlCounts(t *testing.T, db *gneiss.DB, bucket string) (data, at, byexp int) {
	t.Helper()
	atName, byexpName := ttlSidecars(bucket)
	data, _ = ttlCount(t, db, []byte(bucket))
	at, _ = ttlCount(t, db, atName)
	byexp, _ = ttlCount(t, db, byexpName)
	return data, at, byexp
}

func requireE2Op(t *testing.T, err error, op string, sentinel error) {
	t.Helper()
	require.Error(t, err)
	var e2 *gneiss.E2Error
	require.True(t, errors.As(err, &e2), "expected *E2Error, got %T (%v)", err, err)
	require.Equal(t, op, e2.Op)
	require.ErrorIs(t, err, sentinel)
}

// R1: expiry boundary via fake TTLNow. Deadline is exclusive: live just
// before, gone at/after.
func TestTTL_R1_ExpiryBoundary(t *testing.T) {
	db := openTTLTestDB(t)
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	pinTTLNow(t, base)

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("r1"))
		return err
	}))
	require.NoError(t, db.PutWithTTL([]byte("r1"), []byte("k"), []byte("v"), time.Hour))
	deadline := base.Add(time.Hour)

	cases := []struct {
		name     string
		now      time.Time
		wantLive bool
	}{
		{"just-before deadline live", deadline.Add(-time.Nanosecond), true},
		{"at deadline expired", deadline, false},
		{"after deadline expired", deadline.Add(time.Second), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pinTTLNow(t, tc.now)
			require.NoError(t, db.View(func(tx *gneiss.Tx) error {
				got := tx.GetLive([]byte("r1"), []byte("k"))
				if tc.wantLive {
					require.Equal(t, []byte("v"), got)
				} else {
					require.Nil(t, got)
				}
				return nil
			}))
		})
	}

	t.Run("get expiry deadline and presence", func(t *testing.T) {
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			at, ok, err := tx.GetExpiry([]byte("r1"), []byte("k"))
			require.NoError(t, err)
			require.True(t, ok)
			require.True(t, at.Equal(deadline), "got %v want %v", at, deadline)
			return nil
		}))
	})

	t.Run("plain key has no expiry", func(t *testing.T) {
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.Bucket([]byte("r1")).Put([]byte("plain"), []byte("p"))
		}))
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			at, ok, err := tx.GetExpiry([]byte("r1"), []byte("plain"))
			require.NoError(t, err)
			require.False(t, ok)
			require.True(t, at.IsZero())
			require.Equal(t, []byte("p"), tx.GetLive([]byte("r1"), []byte("plain")))
			return nil
		}))
	})

	t.Run("missing key live nil", func(t *testing.T) {
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			require.Nil(t, tx.GetLive([]byte("r1"), []byte("nope")))
			at, ok, err := tx.GetExpiry([]byte("r1"), []byte("nope"))
			require.NoError(t, err)
			require.False(t, ok)
			require.True(t, at.IsZero())
			return nil
		}))
	})

	t.Run("missing bucket live nil", func(t *testing.T) {
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			require.Nil(t, tx.GetLive([]byte("absent"), []byte("k")))
			return nil
		}))
	})

	t.Run("bare get sees bytes identical", func(t *testing.T) {
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			require.Equal(t, []byte("v"), tx.Bucket([]byte("r1")).Get([]byte("k")))
			return nil
		}))
	})
}

func TestTTL_R1_PutWithTTL_MissingBucket(t *testing.T) {
	db := openTTLTestDB(t)
	err := db.PutWithTTL([]byte("absent"), []byte("k"), []byte("v"), time.Hour)
	requireE2Op(t, err, "ttl-put", gerr.ErrBucketNotFound)
	// Rejection leaves nothing behind.
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.Nil(t, tx.Bucket([]byte("absent")))
		at, byexp := ttlSidecars("absent")
		require.Nil(t, tx.Bucket(at))
		require.Nil(t, tx.Bucket(byexp))
		return nil
	}))
}

// R2: re-PutWithTTL keeps exactly one byexp entry.
func TestTTL_R2_OverwriteDiscipline(t *testing.T) {
	db := openTTLTestDB(t)
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	pinTTLNow(t, base)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("r2"))
		return err
	}))

	require.NoError(t, db.PutWithTTL([]byte("r2"), []byte("k"), []byte("v1"), time.Hour))
	require.NoError(t, db.PutWithTTL([]byte("r2"), []byte("k"), []byte("v2"), 2*time.Hour))

	data, at, byexp := ttlCounts(t, db, "r2")
	require.Equal(t, 1, data)
	require.Equal(t, 1, at, "exactly one at entry after overwrite")
	require.Equal(t, 1, byexp, "exactly one byexp entry after overwrite")

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		dl, ok, err := tx.GetExpiry([]byte("r2"), []byte("k"))
		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, dl.Equal(base.Add(2*time.Hour)))
		require.Equal(t, []byte("v2"), tx.GetLive([]byte("r2"), []byte("k")))
		return nil
	}))
}

// R2: bare Put over a TTL key keeps the old deadline (discipline contract).
func TestTTL_R2_BarePutKeepsDeadline(t *testing.T) {
	db := openTTLTestDB(t)
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	pinTTLNow(t, base)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("r2b"))
		return err
	}))
	require.NoError(t, db.PutWithTTL([]byte("r2b"), []byte("k"), []byte("v1"), time.Hour))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("r2b")).Put([]byte("k"), []byte("v2"))
	}))

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		dl, ok, err := tx.GetExpiry([]byte("r2b"), []byte("k"))
		require.NoError(t, err)
		require.True(t, ok, "bare Put must not clear the deadline")
		require.True(t, dl.Equal(base.Add(time.Hour)))
		return nil
	}))

	pinTTLNow(t, base.Add(2*time.Hour))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.Nil(t, tx.GetLive([]byte("r2b"), []byte("k")), "deadline still applies after bare Put")
		require.Equal(t, []byte("v2"), tx.Bucket([]byte("r2b")).Get([]byte("k")), "untouched read path still sees bytes")
		return nil
	}))
}

// R2: bare Delete orphans converge on next sweep.
func TestTTL_R2_BareDeleteOrphanConverges(t *testing.T) {
	db := openTTLTestDB(t)
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	pinTTLNow(t, base)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("r2c"))
		return err
	}))
	require.NoError(t, db.PutWithTTL([]byte("r2c"), []byte("k"), []byte("v"), time.Hour))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("r2c")).Delete([]byte("k"))
	}))

	data, at, byexp := ttlCounts(t, db, "r2c")
	require.Equal(t, 0, data)
	require.Equal(t, 1, at, "stale sidecar survives bare Delete")
	require.Equal(t, 1, byexp)

	swept, next, err := db.SweepTTL([]byte("r2c"), 10, base.Add(2*time.Hour))
	require.NoError(t, err)
	require.Equal(t, 1, swept, "orphan sidecars count as swept")
	require.Nil(t, next)
	// R3-tail: a full sweep converges to exactly (data, at, byexp) = (0, 0, 0).
	data, at, byexp = ttlCounts(t, db, "r2c")
	require.Equal(t, 0, data)
	require.Equal(t, 0, at)
	require.Equal(t, 0, byexp)

	swept, next, err = db.SweepTTL([]byte("r2c"), 10, base.Add(3*time.Hour))
	require.NoError(t, err)
	require.Equal(t, 0, swept)
	require.Nil(t, next)
}

// R2: ClearExpiry removes both sidecars and restores plain-key behavior.
func TestTTL_R2_ClearExpiry(t *testing.T) {
	db := openTTLTestDB(t)
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	pinTTLNow(t, base)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("r2d"))
		return err
	}))
	require.NoError(t, db.PutWithTTL([]byte("r2d"), []byte("k"), []byte("v"), time.Hour))
	require.NoError(t, db.ClearExpiry([]byte("r2d"), []byte("k")))

	data, at, byexp := ttlCounts(t, db, "r2d")
	require.Equal(t, 1, data)
	require.Equal(t, 0, at)
	require.Equal(t, 0, byexp)

	pinTTLNow(t, base.Add(2*time.Hour))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.Equal(t, []byte("v"), tx.GetLive([]byte("r2d"), []byte("k")))
		_, ok, err := tx.GetExpiry([]byte("r2d"), []byte("k"))
		require.NoError(t, err)
		require.False(t, ok)
		return nil
	}))
}

// R2: SetExpiry deadline-only change; missing key/bucket rejected with
// stored data + sidecars unchanged.
func TestTTL_R2_SetExpiry(t *testing.T) {
	db := openTTLTestDB(t)
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	pinTTLNow(t, base)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("r2e"))
		if err != nil {
			return err
		}
		return b.Put([]byte("plain"), []byte("p"))
	}))

	at := base.Add(30 * time.Minute)
	require.NoError(t, db.SetExpiry([]byte("r2e"), []byte("plain"), at))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		dl, ok, err := tx.GetExpiry([]byte("r2e"), []byte("plain"))
		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, dl.Equal(at))
		require.Equal(t, []byte("p"), tx.Bucket([]byte("r2e")).Get([]byte("plain")), "value bytes untouched")
		return nil
	}))

	t.Run("missing key rejected state unchanged", func(t *testing.T) {
		d0, a0, b0 := ttlCounts(t, db, "r2e")
		err := db.SetExpiry([]byte("r2e"), []byte("nope"), at)
		requireE2Op(t, err, "ttl-set-expiry", gerr.ErrTTLKeyNotFound)
		d1, a1, b1 := ttlCounts(t, db, "r2e")
		require.Equal(t, [3]int{d0, a0, b0}, [3]int{d1, a1, b1}, "rejection must not mutate data or sidecars")
	})

	t.Run("missing bucket rejected", func(t *testing.T) {
		err := db.SetExpiry([]byte("absent"), []byte("k"), at)
		requireE2Op(t, err, "ttl-set-expiry", gerr.ErrBucketNotFound)
	})
}

// R3: batched sweep with resume, live keys untouched.
func TestTTL_R3_SweepBatching(t *testing.T) {
	db := openTTLTestDB(t)
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	pinTTLNow(t, base)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("r3"))
		return err
	}))

	for i := 0; i < 5; i++ {
		k := []byte{byte('e'), byte('0' + i)}
		require.NoError(t, db.PutWithTTL([]byte("r3"), k, []byte("x"), time.Hour))
	}
	for i := 0; i < 2; i++ {
		k := []byte{byte('l'), byte('0' + i)}
		require.NoError(t, db.PutWithTTL([]byte("r3"), k, []byte("live"), 24*time.Hour))
	}
	now := base.Add(2 * time.Hour)

	// next is report-only: non-nil means work remains, nil means done.
	// There is no resume cursor to feed back; each call re-scans from the head.
	swept, next, err := db.SweepTTL([]byte("r3"), 2, now)
	require.NoError(t, err)
	require.Equal(t, 2, swept)
	require.NotNil(t, next, "more due entries remain")

	swept, next, err = db.SweepTTL([]byte("r3"), 2, now)
	require.NoError(t, err)
	require.Equal(t, 2, swept)
	require.NotNil(t, next)

	swept, next, err = db.SweepTTL([]byte("r3"), 2, now)
	require.NoError(t, err)
	require.Equal(t, 1, swept)
	require.Nil(t, next, "done: no unvisited byexp key")

	data, at, byexp := ttlCounts(t, db, "r3")
	require.Equal(t, 2, data, "live keys survive")
	require.Equal(t, 2, at, "live sidecars untouched")
	require.Equal(t, 2, byexp)

	pinTTLNow(t, now)
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		for i := 0; i < 2; i++ {
			k := []byte{byte('l'), byte('0' + i)}
			require.Equal(t, []byte("live"), tx.GetLive([]byte("r3"), k))
		}
		for i := 0; i < 5; i++ {
			k := []byte{byte('e'), byte('0' + i)}
			require.Nil(t, tx.Bucket([]byte("r3")).Get(k))
		}
		return nil
	}))
}

func TestTTL_R3_SweepEdgeCases(t *testing.T) {
	db := openTTLTestDB(t)
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	pinTTLNow(t, base)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("r3e"))
		if err != nil {
			return err
		}
		return b.Put([]byte("plain"), []byte("p"))
	}))
	require.NoError(t, db.PutWithTTL([]byte("r3e"), []byte("k"), []byte("v"), 24*time.Hour))

	t.Run("sweep with nothing due", func(t *testing.T) {
		swept, next, err := db.SweepTTL([]byte("r3e"), 10, base.Add(time.Hour))
		require.NoError(t, err)
		require.Equal(t, 0, swept)
		require.Nil(t, next)
		d, a, b := ttlCounts(t, db, "r3e")
		require.Equal(t, [3]int{2, 1, 1}, [3]int{d, a, b})
	})

	t.Run("non-positive limit no-op", func(t *testing.T) {
		for _, limit := range []int{0, -3} {
			swept, next, err := db.SweepTTL([]byte("r3e"), limit, base.Add(48*time.Hour))
			require.NoError(t, err)
			require.Equal(t, 0, swept)
			require.Nil(t, next)
		}
		d, a, b := ttlCounts(t, db, "r3e")
		require.Equal(t, [3]int{2, 1, 1}, [3]int{d, a, b}, "limit<=0 must not mutate")
	})

	t.Run("plain bucket sweep no-op", func(t *testing.T) {
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			_, err := tx.CreateBucketIfNotExists([]byte("plainb"))
			return err
		}))
		swept, next, err := db.SweepTTL([]byte("plainb"), 10, base.Add(time.Hour))
		require.NoError(t, err)
		require.Equal(t, 0, swept)
		require.Nil(t, next)
	})

	t.Run("missing bucket", func(t *testing.T) {
		_, _, err := db.SweepTTL([]byte("absent"), 10, base)
		requireE2Op(t, err, "ttl-sweep", gerr.ErrBucketNotFound)
	})

	t.Run("read-only tx refused state unchanged", func(t *testing.T) {
		d0, a0, b0 := ttlCounts(t, db, "r3e")
		err := db.View(func(tx *gneiss.Tx) error {
			_, _, err := tx.SweepTTL([]byte("r3e"), 10, base.Add(48*time.Hour))
			return err
		})
		requireE2Op(t, err, "ttl-sweep", gerr.ErrTxNotWritable)
		d1, a1, b1 := ttlCounts(t, db, "r3e")
		require.Equal(t, [3]int{d0, a0, b0}, [3]int{d1, a1, b1})
	})

	t.Run("closed tx refused", func(t *testing.T) {
		tx, err := db.Begin(false)
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
		_, _, err = tx.SweepTTL([]byte("r3e"), 10, base)
		require.ErrorIs(t, err, gerr.ErrTxClosed)
	})

	t.Run("mutating ops refused read-only", func(t *testing.T) {
		err := db.View(func(tx *gneiss.Tx) error {
			return tx.PutWithTTL([]byte("r3e"), []byte("z"), []byte("z"), time.Hour)
		})
		requireE2Op(t, err, "ttl-put", gerr.ErrTxNotWritable)
		err = db.View(func(tx *gneiss.Tx) error {
			return tx.SetExpiry([]byte("r3e"), []byte("plain"), base)
		})
		requireE2Op(t, err, "ttl-set-expiry", gerr.ErrTxNotWritable)
		err = db.View(func(tx *gneiss.Tx) error {
			return tx.ClearExpiry([]byte("r3e"), []byte("plain"))
		})
		requireE2Op(t, err, "ttl-clear-expiry", gerr.ErrTxNotWritable)
		d, a, b := ttlCounts(t, db, "r3e")
		require.Equal(t, [3]int{2, 1, 1}, [3]int{d, a, b})
	})

	t.Run("sweep composes inside Batch", func(t *testing.T) {
		require.NoError(t, db.Batch(func(tx *gneiss.Tx) error {
			swept, _, err := tx.SweepTTL([]byte("r3e"), 10, base.Add(time.Hour))
			require.NoError(t, err)
			require.Equal(t, 0, swept)
			return nil
		}))
	})
}

// R5: sweep refuses append-log buckets, fail-closed with nothing deleted.
func TestTTL_R5_SweepRefusesAppendLog(t *testing.T) {
	db := openTTLTestDB(t)
	_, err := db.Append([]byte("logb"), []byte("evt1"))
	require.NoError(t, err)

	d0, _, _ := ttlCounts(t, db, "logb")
	require.Greater(t, d0, 0)
	require.NoError(t, db.VerifyAppendChain([]byte("logb")))

	_, _, err = db.SweepTTL([]byte("logb"), 10, time.Now())
	requireE2Op(t, err, "ttl-sweep", gerr.ErrTTLRefused)

	d1, _, _ := ttlCounts(t, db, "logb")
	require.Equal(t, d0, d1, "refusal must not delete log records")
	require.NoError(t, db.VerifyAppendChain([]byte("logb")), "chain intact after refusal")
}

// R5: corrupt at-entry fails closed with zero deletes committed.
func TestTTL_R5_CorruptAtEntry(t *testing.T) {
	db := openTTLTestDB(t)
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	pinTTLNow(t, base)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("r5"))
		return err
	}))
	require.NoError(t, db.PutWithTTL([]byte("r5"), []byte("a"), []byte("1"), time.Hour))
	require.NoError(t, db.PutWithTTL([]byte("r5"), []byte("b"), []byte("2"), time.Hour))

	atName, _ := ttlSidecars("r5")
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket(atName).Put([]byte("a"), []byte("bogus"))
	}))

	d0, a0, b0 := ttlCounts(t, db, "r5")
	swept, next, err := db.SweepTTL([]byte("r5"), 10, base.Add(2*time.Hour))
	requireE2Op(t, err, "ttl-sweep", gerr.ErrTTLCorrupt)
	require.Equal(t, 0, swept, "zero deletes committed on corrupt entry")
	require.Nil(t, next)
	d1, a1, b1 := ttlCounts(t, db, "r5")
	require.Equal(t, [3]int{d0, a0, b0}, [3]int{d1, a1, b1}, "data + sidecars unchanged")

	// The corruption also surfaces on GetExpiry; GetLive fail-closes to nil.
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, _, err := tx.GetExpiry([]byte("r5"), []byte("a"))
		require.ErrorIs(t, err, gerr.ErrTTLCorrupt)
		require.Nil(t, tx.GetLive([]byte("r5"), []byte("a")))
		return nil
	}))
}

// R5: at/byexp deadline disagreement fails closed with zero deletes.
func TestTTL_R5_SidecarMismatch(t *testing.T) {
	db := openTTLTestDB(t)
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	pinTTLNow(t, base)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("r5m"))
		return err
	}))
	require.NoError(t, db.PutWithTTL([]byte("r5m"), []byte("k"), []byte("v"), time.Hour))

	atName, _ := ttlSidecars("r5m")
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		var raw [8]byte
		// Valid 8-byte encoding, but a different deadline than byexp holds.
		raw[7] = 7
		return tx.Bucket(atName).Put([]byte("k"), raw[:])
	}))

	swept, _, err := db.SweepTTL([]byte("r5m"), 10, base.Add(2*time.Hour))
	requireE2Op(t, err, "ttl-sweep", gerr.ErrTTLCorrupt)
	require.Equal(t, 0, swept)
	d, a, b := ttlCounts(t, db, "r5m")
	require.Equal(t, [3]int{1, 1, 1}, [3]int{d, a, b})
}

// R6-ttl: read APIs compose; SeekLivePrefix filters expired, honors prefix.
func TestTTL_R6_SeekLivePrefix(t *testing.T) {
	db := openTTLTestDB(t)
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	pinTTLNow(t, base)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("r6"))
		return err
	}))
	require.NoError(t, db.PutWithTTL([]byte("r6"), []byte("a/1"), []byte("v1"), time.Hour))
	require.NoError(t, db.PutWithTTL([]byte("r6"), []byte("a/2"), []byte("v2"), 24*time.Hour))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("r6")).Put([]byte("b/1"), []byte("plain"))
	}))

	pinTTLNow(t, base.Add(2*time.Hour))
	collect := func(seq func(func(gneiss.KV) bool), t *testing.T) map[string]string {
		t.Helper()
		out := map[string]string{}
		if seq == nil {
			return out
		}
		for kv := range seq {
			out[string(kv.K)] = string(kv.V)
		}
		return out
	}

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		seq, err := tx.SeekLivePrefix([]byte("r6"), []byte("a/"))
		require.NoError(t, err)
		require.Equal(t, map[string]string{"a/2": "v2"}, collect(seq, t))

		seq, err = tx.SeekLivePrefix([]byte("r6"), nil)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"a/2": "v2", "b/1": "plain"}, collect(seq, t))
		return nil
	}))

	t.Run("missing bucket", func(t *testing.T) {
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			_, err := tx.SeekLivePrefix([]byte("absent"), []byte("a/"))
			requireE2Op(t, err, "ttl-seek-live", gerr.ErrBucketNotFound)
			return nil
		}))
	})

	t.Run("closed tx", func(t *testing.T) {
		tx, err := db.Begin(false)
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
		_, err = tx.SeekLivePrefix([]byte("r6"), nil)
		require.ErrorIs(t, err, gerr.ErrTxClosed)
	})
}

// R6-ttl: DB wrappers round-trip without nesting.
func TestTTL_R6_DBWrappers(t *testing.T) {
	db := openTTLTestDB(t)
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	pinTTLNow(t, base)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("w"))
		return err
	}))

	require.NoError(t, db.PutWithTTL([]byte("w"), []byte("k"), []byte("v"), time.Hour))
	require.Equal(t, []byte("v"), db.GetLive([]byte("w"), []byte("k")))
	at, ok, err := db.GetExpiry([]byte("w"), []byte("k"))
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, at.Equal(base.Add(time.Hour)))
	swept, next, err := db.SweepTTL([]byte("w"), 10, base.Add(2*time.Hour))
	require.NoError(t, err)
	require.Equal(t, 1, swept)
	require.Nil(t, next)
	require.Nil(t, db.GetLive([]byte("w"), []byte("k")))
}

func TestTTL_R6_GetExpiryWrapE2(t *testing.T) {
	db := openTTLTestDB(t)
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, _, err := tx.GetExpiry([]byte("absent"), []byte("k"))
		requireE2Op(t, err, "ttl-get-expiry", gerr.ErrBucketNotFound)
		return nil
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.Nil(t, tx.GetLive([]byte("absent"), []byte("k")))
		return nil
	}))
}

// ClearExpiry rejection pins: missing bucket / missing key, state unchanged.
func TestTTL_R2_ClearExpiryRejections(t *testing.T) {
	db := openTTLTestDB(t)
	err := db.ClearExpiry([]byte("absent"), []byte("k"))
	requireE2Op(t, err, "ttl-clear-expiry", gerr.ErrBucketNotFound)

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("r2f"))
		return err
	}))
	err = db.ClearExpiry([]byte("r2f"), []byte("nope"))
	requireE2Op(t, err, "ttl-clear-expiry", gerr.ErrTTLKeyNotFound)

	// Value bytes stay byte-identical through SetExpiry/ClearExpiry churn.
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	pinTTLNow(t, base)
	payload := bytes.Repeat([]byte{0xAB}, 64)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("r2f")).Put([]byte("k"), payload)
	}))
	require.NoError(t, db.SetExpiry([]byte("r2f"), []byte("k"), base.Add(time.Hour)))
	require.NoError(t, db.ClearExpiry([]byte("r2f"), []byte("k")))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.Equal(t, payload, tx.Bucket([]byte("r2f")).Get([]byte("k")))
		return nil
	}))
}

// T2 verifiers (S2): VerifyTTL read-only triple-consistency (D2 layout +
// D6 R2/R3). Table-driven + TempDir; no t.Parallel (TTLNow is global).
// Every rejection asserts the tree is unchanged (read-only proof).
func TestVerifyTTL_Healthy(t *testing.T) {
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

	t.Run("plain bucket without sidecars", func(t *testing.T) {
		db := openTTLTestDB(t)
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte("plain"))
			if err != nil {
				return err
			}
			return b.Put([]byte("k"), []byte("v"))
		}))
		require.NoError(t, db.VerifyTTL([]byte("plain")))
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			return tx.VerifyTTL([]byte("plain"))
		}))
		d, a, b := ttlCounts(t, db, "plain")
		require.Equal(t, [3]int{1, 0, 0}, [3]int{d, a, b})
	})

	t.Run("ttl keys healthy", func(t *testing.T) {
		db := openTTLTestDB(t)
		pinTTLNow(t, base)
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			_, err := tx.CreateBucketIfNotExists([]byte("h"))
			return err
		}))
		require.NoError(t, db.PutWithTTL([]byte("h"), []byte("k1"), []byte("v1"), time.Hour))
		require.NoError(t, db.PutWithTTL([]byte("h"), []byte("k2"), []byte("v2"), 24*time.Hour))
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.Bucket([]byte("h")).Put([]byte("plain"), []byte("p"))
		}))
		d0, a0, b0 := ttlCounts(t, db, "h")
		require.Equal(t, [3]int{3, 2, 2}, [3]int{d0, a0, b0})
		require.NoError(t, db.VerifyTTL([]byte("h")))
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			return tx.VerifyTTL([]byte("h"))
		}))
		d1, a1, b1 := ttlCounts(t, db, "h")
		require.Equal(t, [3]int{d0, a0, b0}, [3]int{d1, a1, b1}, "healthy verify must not write")
	})

	t.Run("post-sweep converged", func(t *testing.T) {
		db := openTTLTestDB(t)
		pinTTLNow(t, base)
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			_, err := tx.CreateBucketIfNotExists([]byte("s"))
			return err
		}))
		require.NoError(t, db.PutWithTTL([]byte("s"), []byte("k"), []byte("v"), time.Hour))
		_, _, err := db.SweepTTL([]byte("s"), 10, base.Add(2*time.Hour))
		require.NoError(t, err)
		require.NoError(t, db.VerifyTTL([]byte("s")))
		// R3-tail: an all-due bucket swept clean reads exactly (0, 0, 0).
		d, a, b := ttlCounts(t, db, "s")
		require.Equal(t, [3]int{0, 0, 0}, [3]int{d, a, b})
	})
}

func TestVerifyTTL_CorruptFixtures(t *testing.T) {
	base := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

	seed := func(t *testing.T) *gneiss.DB {
		t.Helper()
		db := openTTLTestDB(t)
		pinTTLNow(t, base)
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			_, err := tx.CreateBucketIfNotExists([]byte("v"))
			return err
		}))
		require.NoError(t, db.PutWithTTL([]byte("v"), []byte("k"), []byte("val"), time.Hour))
		require.NoError(t, db.VerifyTTL([]byte("v")), "seed must verify clean")
		return db
	}

	cases := []struct {
		name     string
		breakIt  func(t *testing.T, db *gneiss.DB)
		sentinel error
	}{
		{
			name: "corrupt at-entry",
			breakIt: func(t *testing.T, db *gneiss.DB) {
				t.Helper()
				require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
					return tx.Bucket([]byte("__ttl_v_at")).Put([]byte("k"), []byte("bogus"))
				}))
			},
			sentinel: gerr.ErrTTLCorrupt,
		},
		{
			name: "orphan sidecars after bare delete",
			breakIt: func(t *testing.T, db *gneiss.DB) {
				t.Helper()
				require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
					return tx.Bucket([]byte("v")).Delete([]byte("k"))
				}))
			},
			sentinel: gerr.ErrTTLCorrupt,
		},
		{
			name: "orphan byexp without at",
			breakIt: func(t *testing.T, db *gneiss.DB) {
				t.Helper()
				require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
					return tx.Bucket([]byte("__ttl_v_at")).Delete([]byte("k"))
				}))
			},
			sentinel: gerr.ErrTTLCorrupt,
		},
		{
			name: "at/byexp deadline skew",
			breakIt: func(t *testing.T, db *gneiss.DB) {
				t.Helper()
				require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
					var raw [8]byte
					raw[7] = 9 // valid 8-byte encoding, wrong deadline
					return tx.Bucket([]byte("__ttl_v_at")).Put([]byte("k"), raw[:])
				}))
			},
			sentinel: gerr.ErrTTLCorrupt,
		},
		{
			name: "malformed byexp key",
			breakIt: func(t *testing.T, db *gneiss.DB) {
				t.Helper()
				require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
					return tx.Bucket([]byte("__ttl_v_byexp")).Put([]byte("bad-byexp-key"), nil)
				}))
			},
			sentinel: gerr.ErrTTLCorrupt,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := seed(t)
			tc.breakIt(t, db)
			d0, a0, b0 := ttlCounts(t, db, "v")
			err := db.VerifyTTL([]byte("v"))
			requireE2Op(t, err, "ttl-verify", tc.sentinel)
			require.NoError(t, db.View(func(tx *gneiss.Tx) error {
				verr := tx.VerifyTTL([]byte("v"))
				require.ErrorIs(t, verr, tc.sentinel)
				var e2 *gneiss.E2Error
				require.True(t, errors.As(verr, &e2), "expected *E2Error, got %T", verr)
				require.Equal(t, "ttl-verify", e2.Op)
				return nil
			}))
			d1, a1, b1 := ttlCounts(t, db, "v")
			require.Equal(t, [3]int{d0, a0, b0}, [3]int{d1, a1, b1}, "verifier must not write")
		})
	}

	t.Run("missing bucket", func(t *testing.T) {
		db := openTTLTestDB(t)
		err := db.VerifyTTL([]byte("absent"))
		requireE2Op(t, err, "ttl-verify", gerr.ErrBucketNotFound)
		err = db.View(func(tx *gneiss.Tx) error {
			return tx.VerifyTTL([]byte("absent"))
		})
		requireE2Op(t, err, "ttl-verify", gerr.ErrBucketNotFound)
	})

	t.Run("closed tx", func(t *testing.T) {
		db := openTTLTestDB(t)
		tx, err := db.Begin(false)
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
		err = tx.VerifyTTL([]byte("v"))
		requireE2Op(t, err, "ttl-verify", gerr.ErrTxClosed)
	})
}
