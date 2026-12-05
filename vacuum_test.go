package gneiss_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
)

// seedVacuumDB creates a deterministic DB: a small "keep" bucket whose
// content is verified after vacuum, plus a "bulk" bucket with nBig 1MiB
// values used to induce fragmentation. It returns the expected keep keys.
func seedVacuumDB(t *testing.T, db *gneiss.DB, nBig int) map[string]string {
	t.Helper()
	keep := make(map[string]string)
	err := db.Update(func(tx *gneiss.Tx) error {
		kb, err := tx.CreateBucket([]byte("keep"))
		if err != nil {
			return err
		}
		if err := kb.SetSequence(99); err != nil {
			return err
		}
		for i := 0; i < 10; i++ {
			k := fmt.Sprintf("k%02d", i)
			v := fmt.Sprintf("v%02d", i)
			if err := kb.Put([]byte(k), []byte(v)); err != nil {
				return err
			}
			keep[k] = v
		}
		bb, err := tx.CreateBucket([]byte("bulk"))
		if err != nil {
			return err
		}
		big := make([]byte, 1<<20)
		for i := range big {
			big[i] = byte(i % 251)
		}
		for i := 0; i < nBig; i++ {
			if err := bb.Put([]byte(fmt.Sprintf("big%02d", i)), big); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)
	return keep
}

func assertKeepIntact(t *testing.T, db *gneiss.DB, keep map[string]string) {
	t.Helper()
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		kb := tx.Bucket([]byte("keep"))
		require.NotNil(t, kb)
		require.Equal(t, uint64(99), kb.Sequence())
		for k, v := range keep {
			require.Equal(t, v, string(kb.Get([]byte(k))), "key %q", k)
		}
		return nil
	}))
}

// TestVacuumGCWindow pins T5 behavior 1: a long-lived reader pins the live
// txid window so freed pages camp in pending, and they drain on the first
// write after the reader closes (T3 releaseBatched + runtime window, nothing
// serialized).
func TestVacuumGCWindow(t *testing.T) {
	dir := t.TempDir()
	db, err := gneiss.Open(filepath.Join(dir, "gc.db"), 0600, nil)
	require.NoError(t, err)
	defer db.Close()

	// Seed 100 deterministic 2KiB keys in one tx.
	const nKeys = 100
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucket([]byte("data"))
		if err != nil {
			return err
		}
		for i := 0; i < nKeys; i++ {
			v := make([]byte, 2048)
			for j := range v {
				v[j] = byte((i + j) % 251)
			}
			if err := b.Put([]byte(fmt.Sprintf("k%03d", i)), v); err != nil {
				return err
			}
		}
		return nil
	}))

	// Long reader pins the window.
	longR, err := db.Begin(false)
	require.NoError(t, err)

	// Massive writes: delete 80 keys across 16 write txs.
	const nDeleteTxs = 16
	for w := 0; w < nDeleteTxs; w++ {
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			b := tx.Bucket([]byte("data"))
			for i := w * 5; i < w*5+5; i++ {
				if err := b.Delete([]byte(fmt.Sprintf("k%03d", i))); err != nil {
					return err
				}
			}
			return nil
		}))
	}

	// Pending camps while the reader is open.
	camped := db.Stats()
	require.Greater(t, camped.PendingPageN, 0, "pending must camp while the long reader pins the window")

	// Reader still sees the pre-delete snapshot.
	require.NotNil(t, longR.Bucket([]byte("data")).Get([]byte("k000")), "long reader must still see pre-delete snapshot")
	require.NoError(t, longR.Rollback())

	// Writes after close drain the window (16 pending txids < batch cap).
	// Steady state is not zero: every commit leaves its own freed freelist
	// pages pending until the next write, so the drain proof is relative:
	// pending collapses and the released pages show up as free.
	for i := 0; i < 2; i++ {
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.Bucket([]byte("data")).Put([]byte("after"), []byte("close"))
		}))
	}
	drained := db.Stats()
	require.Less(t, drained.PendingPageN, camped.PendingPageN, "pending must drain once the reader closes")
	require.Greater(t, drained.FreePageN, camped.FreePageN, "drained pages must show up as free")

	// Survivors intact + Check clean.
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket([]byte("data"))
		for i := 80; i < nKeys; i++ {
			require.NotNil(t, b.Get([]byte(fmt.Sprintf("k%03d", i))), "key k%03d", i)
		}
		require.Equal(t, []byte("close"), b.Get([]byte("after")))
		return nil
	}))
	checkClean(t, db)
}

// TestVacuumInPlaceMatrix covers the T5 fase (a) contract as a table:
// vacuum with an empty reader window succeeds (strict and opt-in), and
// vacuum with open readers is rejected with the explicit sentinel error
// (per-generation isolation ships in fase b).
func TestVacuumInPlaceMatrix(t *testing.T) {
	tests := []struct {
		name             string
		openReader       bool
		allowOpenReaders bool
		wantErr          error
	}{
		{name: "empty window strict", openReader: false, allowOpenReaders: false, wantErr: nil},
		{name: "empty window opt-in", openReader: false, allowOpenReaders: true, wantErr: nil},
		{name: "open readers rejected", openReader: true, allowOpenReaders: false, wantErr: gneiss.ErrVacuumOpenReaders},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "m.db")
			db, err := gneiss.Open(path, 0600, nil)
			require.NoError(t, err)
			defer db.Close()
			keep := seedVacuumDB(t, db, 2)
			before, err := os.Stat(path)
			require.NoError(t, err)

			var r *gneiss.Tx
			if tc.openReader {
				r, err = db.Begin(false)
				require.NoError(t, err)
				defer func() { _ = r.Rollback() }()
			}

			err = db.VacuumInPlace(tc.allowOpenReaders)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				// Rejection leaves the file untouched.
				after, statErr := os.Stat(path)
				require.NoError(t, statErr)
				require.Equal(t, before.Size(), after.Size(), "rejected vacuum must not touch the file")
				assertKeepIntact(t, db, keep)
				return
			}
			require.NoError(t, err)
			assertKeepIntact(t, db, keep)
			checkClean(t, db)
			// The post-swap probe is a real commit, so its own freed pages
			// camp as pending (steady state: every commit leaves its residue
			// until the next write). Pin the bound relatively: probe residue
			// drains on the next write instead of accumulating, and the
			// drained pages show up as free.
			post := db.Stats()
			require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
				return tx.Bucket([]byte("keep")).Put([]byte("drain"), []byte("x"))
			}))
			drained := db.Stats()
			require.LessOrEqual(t, drained.PendingPageN, post.PendingPageN,
				"probe residue must drain on the next write, not accumulate")
			require.GreaterOrEqual(t, drained.FreePageN, post.FreePageN,
				"drained probe pages must show up as free")
		})
	}
}

// TestVacuumInPlaceShrinks pins T5 behavior 2: vacuum on an empty window
// leaves Check clean, data intact, and a smaller file; the image stays valid
// across close/reopen (which replays the WAL, so a stale sidecar would show).
func TestVacuumInPlaceShrinks(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "v.db")
	db, err := gneiss.Open(path, 0600, nil)
	require.NoError(t, err)
	keep := seedVacuumDB(t, db, 8)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.DeleteBucket([]byte("bulk"))
	}))
	before, err := os.Stat(path)
	require.NoError(t, err)

	require.NoError(t, db.VacuumInPlace(false))

	after, err := os.Stat(path)
	require.NoError(t, err)
	require.Less(t, after.Size(), before.Size(), "vacuum must shrink the file after induced fragmentation")

	assertKeepIntact(t, db, keep)
	checkClean(t, db)
	require.Nil(t, db.View(func(tx *gneiss.Tx) error {
		require.Nil(t, tx.Bucket([]byte("bulk")))
		return nil
	}))

	// Durable + WAL-clean across reopen.
	require.NoError(t, db.Close())
	db2, err := gneiss.Open(path, 0600, nil)
	require.NoError(t, err)
	defer db2.Close()
	assertKeepIntact(t, db2, keep)
	checkClean(t, db2)
}

// TestVacuumInPlaceCleansTemp pins S1 durable: temp removed on success + WAL reset.
func TestVacuumInPlaceCleansTemp(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "p.db")
	db, err := gneiss.Open(path, 0600, nil)
	require.NoError(t, err)
	defer db.Close()
	keep := seedVacuumDB(t, db, 2)
	require.NoError(t, db.VacuumInPlace(false))
	assertKeepIntact(t, db, keep)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range entries {
		require.NotContains(t, e.Name(), ".gneiss-vacuum-")
		if e.Name() == "p.db.wal" {
			fi, serr := os.Stat(filepath.Join(dir, e.Name()))
			require.NoError(t, serr)
			require.Zero(t, fi.Size())
		}
	}
	// WAL boundary: the sidecar is either absent or truncated to zero.
	walFi, walErr := os.Stat(path + ".wal")
	if walErr != nil {
		require.True(t, os.IsNotExist(walErr), "unexpected WAL stat error: %v", walErr)
	} else {
		require.Zero(t, walFi.Size(), "vacuum must leave a zero-size WAL")
	}
	// (a) v1 pin: the post-swap writability probe committed inside
	// vacuum, so a plain Update must succeed afterwards.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		kb := tx.Bucket([]byte("keep"))
		require.NotNil(t, kb)
		return kb.Put([]byte("post-vacuum"), []byte("writable"))
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.Equal(t, "writable", string(tx.Bucket([]byte("keep")).Get([]byte("post-vacuum"))))
		return nil
	}))
}
