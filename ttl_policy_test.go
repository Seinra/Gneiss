package gneiss_test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
)

// T5 S2: per-domain expiry policy registry (established by T5; no T3
// decision record existed in-repo). Default is drop with zero retention.
func TestT5PolicyDefaultAndSet(t *testing.T) {
	require.Equal(t, gneiss.ExpiryPolicy{Action: gneiss.ExpiryDrop}, gneiss.ExpiryPolicyFor("unconfigured-domain"))
	gneiss.SetExpiryPolicy("d1", gneiss.ExpiryPolicy{Action: gneiss.ExpiryTombstone, HistoryRetention: time.Hour})
	t.Cleanup(func() { gneiss.SetExpiryPolicy("d1", gneiss.ExpiryPolicy{}) })
	got := gneiss.ExpiryPolicyFor("d1")
	require.Equal(t, gneiss.ExpiryTombstone, got.Action)
	require.Equal(t, time.Hour, got.HistoryRetention)
}

func openPolicyTestDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, err := gneiss.Open(filepath.Join(t.TempDir(), "policy.db"), 0o600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func policyPut(t *testing.T, db *gneiss.DB, bucket, key, val string) {
	t.Helper()
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bkt, err := tx.CreateBucketIfNotExists([]byte(bucket))
		if err != nil {
			return err
		}
		return bkt.Put([]byte(key), []byte(val))
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.SetExpiry([]byte(bucket), []byte(key), time.Date(2026, 12, 1, 10, 1, 0, 0, time.UTC))
	}))
}

// T5 S2: drop action deletes data + sidecars; the hook runs before the
// record delete (GC-before-delete ordering).
func TestT5SweepDomainDrop(t *testing.T) {
	db := openPolicyTestDB(t)
	policyPut(t, db, "sess", "k1", "v1")
	policyPut(t, db, "sess", "k2", "v2")

	var hookOrder []string
	hook := func(tx *gneiss.Tx, bucket, key []byte, _ time.Time) error {
		if tx.Bucket(bucket).Get(key) == nil {
			hookOrder = append(hookOrder, "after:"+string(key))
		} else {
			hookOrder = append(hookOrder, "before:"+string(key))
		}
		return nil
	}
	now := time.Date(2026, 12, 1, 10, 2, 0, 0, time.UTC)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		swept, next, err := tx.SweepDomain([]byte("sess"), 1, now, hook)
		require.NoError(t, err)
		require.Equal(t, 1, swept)
		require.NotNil(t, next)
		return nil
	}))
	require.Equal(t, []string{"before:k1"}, hookOrder)
	// One key swept, one still due.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		swept, next, err := tx.SweepDomain([]byte("sess"), 10, now, hook)
		require.NoError(t, err)
		require.Equal(t, 1, swept)
		require.Nil(t, next)
		return nil
	}))
	data, at, byexp := ttlCounts(t, db, "sess")
	require.Equal(t, 0, data)
	require.Equal(t, 0, at)
	require.Equal(t, 0, byexp)
}

// T5 S2: tombstone action replaces the value; live reads miss it and the
// verifier stays clean.
func TestT5SweepDomainTombstone(t *testing.T) {
	db := openPolicyTestDB(t)
	gneiss.SetExpiryPolicy("sess", gneiss.ExpiryPolicy{Action: gneiss.ExpiryTombstone})
	t.Cleanup(func() { gneiss.SetExpiryPolicy("sess", gneiss.ExpiryPolicy{}) })
	policyPut(t, db, "sess", "k1", "v1")

	now := time.Date(2026, 12, 1, 10, 2, 0, 0, time.UTC)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		swept, _, err := tx.SweepDomain([]byte("sess"), 10, now, nil)
		require.NoError(t, err)
		require.Equal(t, 1, swept)
		return nil
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.Nil(t, tx.GetLive([]byte("sess"), []byte("k1")))
		require.Equal(t, gneiss.TombstoneValue, tx.Bucket([]byte("sess")).Get([]byte("k1")))
		live, err := tx.SeekLivePrefix([]byte("sess"), nil)
		require.NoError(t, err)
		for range live {
			t.Fatal("tombstoned key must not surface in SeekLivePrefix")
		}
		return tx.VerifyTTL([]byte("sess"))
	}))
}

// T5 S2: a failing hook aborts the batch with zero deletes committed
// (collect-then-mutate preserved across the new path).
func TestT5SweepDomainHookErrorAborts(t *testing.T) {
	db := openPolicyTestDB(t)
	policyPut(t, db, "sess", "k1", "v1")

	now := time.Date(2026, 12, 1, 10, 2, 0, 0, time.UTC)
	boom := &testHookError{}
	require.ErrorIs(t, db.Update(func(tx *gneiss.Tx) error {
		_, _, err := tx.SweepDomain([]byte("sess"), 10, now, func(*gneiss.Tx, []byte, []byte, time.Time) error {
			return boom
		})
		return err
	}), boom)
	data, at, byexp := ttlCounts(t, db, "sess")
	require.Equal(t, 1, data)
	require.Equal(t, 1, at)
	require.Equal(t, 1, byexp)
}

type testHookError struct{}

func (e *testHookError) Error() string { return "hook boom" }
