package failpoint

import (
	crand "crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	gofail "go.etcd.io/gofail/runtime"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/errors"
	"github.com/Seinra/gneiss/v2/internal/btesting"
	"github.com/Seinra/gneiss/v2/internal/common"
	"github.com/Seinra/gneiss/v2/internal/guts_cli"
)

func TestFailpoint_MapFail(t *testing.T) {
	err := gofail.Enable("mapError", `return("map somehow failed")`)
	require.NoError(t, err)
	defer func() {
		err = gofail.Disable("mapError")
		require.NoError(t, err)
	}()

	f := filepath.Join(t.TempDir(), "db")
	_, err = gneiss.Open(f, 0600, nil)
	require.Error(t, err)
	require.ErrorContains(t, err, "map somehow failed")
}

// ensures a meta-init write failure fails Open fail-closed with the injected error.
func TestFailpoint_MetaInitWriteError(t *testing.T) {
	err := gofail.Enable("metaInitWriteError", `return("meta init write failed")`)
	require.NoError(t, err)
	defer func() {
		err = gofail.Disable("metaInitWriteError")
		require.NoError(t, err)
	}()

	f := filepath.Join(t.TempDir(), "db")
	_, err = gneiss.Open(f, 0600, nil)
	require.Error(t, err)
	require.ErrorContains(t, err, "meta init write failed")
}

func TestFailpoint_UnmapFail_DbClose(t *testing.T) {
	//unmap error on close/remap.
	//we need to open the db first, and then enable the error:
	//a fresh open never unmaps, so enabling before open can never
	//fail the open and leaks the failpoint into later tests.
	db := btesting.MustCreateDB(t)

	err := gofail.Enable("unmapError", `return("unmap somehow failed")`)
	require.NoError(t, err)
	// Best-effort cleanup: the explicit Disable below already asserts
	// success, this only guards the early-failure paths from leaking
	// unmapError into the rest of the package.
	defer func() {
		_ = gofail.Disable("unmapError")
	}()

	// Force file growth so the remap path unmaps the old mapping;
	// the injected unmapError must fail the write.
	err = db.Fill([]byte("data"), 1, 10000,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	)
	require.Error(t, err)
	require.ErrorContains(t, err, "unmap somehow failed")

	//disable the error, and try to reopen the db:
	//a clean reopen proves the flock was released.
	err = gofail.Disable("unmapError")
	require.NoError(t, err)
	db.MustClose()
	db.MustReopen()

	err = db.Fill([]byte("data"), 1, 10000,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	)
	require.NoError(t, err)
	db.MustClose()
}

func TestFailpoint_mLockFail(t *testing.T) {
	err := gofail.Enable("mlockError", `return("mlock somehow failed")`)
	require.NoError(t, err)

	f := filepath.Join(t.TempDir(), "db")
	_, err = gneiss.Open(f, 0600, &gneiss.Options{Mlock: true})
	require.Error(t, err)
	require.ErrorContains(t, err, "mlock somehow failed")

	// It should work after disabling the failpoint.
	err = gofail.Disable("mlockError")
	require.NoError(t, err)

	_, err = gneiss.Open(f, 0600, &gneiss.Options{Mlock: true})
	require.NoError(t, err)
}

func TestFailpoint_mLockFail_When_remap(t *testing.T) {
	db := btesting.MustCreateDB(t)
	db.Mlock = true

	err := gofail.Enable("mlockError", `return("mlock somehow failed in allocate")`)
	require.NoError(t, err)

	err = db.Fill([]byte("data"), 1, 10000,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	)

	require.Error(t, err)
	require.ErrorContains(t, err, "mlock somehow failed in allocate")

	// It should work after disabling the failpoint.
	err = gofail.Disable("mlockError")
	require.NoError(t, err)
	db.MustClose()
	db.MustReopen()

	err = db.Fill([]byte("data"), 1, 10000,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	)

	require.NoError(t, err)
}

func TestFailpoint_ResizeFileFail(t *testing.T) {
	db := btesting.MustCreateDB(t)

	err := gofail.Enable("resizeFileError", `return("resizeFile somehow failed")`)
	require.NoError(t, err)

	err = db.Fill([]byte("data"), 1, 10000,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	)

	require.Error(t, err)
	require.ErrorContains(t, err, "resizeFile somehow failed")

	// It should work after disabling the failpoint.
	err = gofail.Disable("resizeFileError")
	require.NoError(t, err)
	db.MustClose()
	db.MustReopen()

	err = db.Fill([]byte("data"), 1, 10000,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	)

	require.NoError(t, err)
}

func TestFailpoint_LackOfDiskSpace(t *testing.T) {
	db := btesting.MustCreateDB(t)

	err := gofail.Enable("lackOfDiskSpace", `return("grow somehow failed")`)
	require.NoError(t, err)

	tx, err := db.Begin(true)
	require.NoError(t, err)

	err = tx.Commit()
	require.Error(t, err)
	require.ErrorContains(t, err, "grow somehow failed")

	err = tx.Rollback()
	require.Error(t, err)
	require.ErrorIs(t, err, errors.ErrTxClosed)

	// It should work after disabling the failpoint.
	err = gofail.Disable("lackOfDiskSpace")
	require.NoError(t, err)

	tx, err = db.Begin(true)
	require.NoError(t, err)

	err = tx.Commit()
	require.NoError(t, err)

	err = tx.Rollback()
	require.Error(t, err)
	require.ErrorIs(t, err, errors.ErrTxClosed)
}

// TestIssue72 reproduces issue 72.
//
// When bbolt is processing a `Put` invocation, the key might be concurrently
// updated by the application which calls the `Put` API (although it shouldn't).
// It might lead to a situation that bbolt use an old key to find a proper
// position to insert the key/value pair, but actually inserts a new key.
// Eventually it might break the rule that all keys should be sorted. In a
// worse case, it might cause page elements to point to already freed pages.
//
// REF: https://github.com/etcd-io/bbolt/issues/72
func TestIssue72(t *testing.T) {
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: 4096})

	bucketName := []byte(t.Name())
	err := db.Update(func(tx *gneiss.Tx) error {
		_, txerr := tx.CreateBucket(bucketName)
		return txerr
	})
	require.NoError(t, err)

	// The layout is like:
	//
	//         +--+--+--+
	//  +------+1 |3 |10+---+
	//  |      +-++--+--+   |
	//  |         |         |
	//  |         |         |
	// +v-+--+   +v-+--+  +-v+--+--+
	// |1 |2 |   |3 |4 |  |10|11|12|
	// +--+--+   +--+--+  +--+--+--+
	//
	err = db.Update(func(tx *gneiss.Tx) error {
		bk := tx.Bucket(bucketName)

		for _, id := range []int{1, 2, 3, 4, 10, 11, 12} {
			if txerr := bk.Put(idToBytes(id), make([]byte, 1000)); txerr != nil {
				return txerr
			}
		}
		return nil
	})
	require.NoError(t, err)

	require.NoError(t, gofail.Enable("beforeBucketPut", `sleep(5000)`))

	//         +--+--+--+
	//  +------+1 |3 |1 +---+
	//  |      +-++--+--+   |
	//  |         |         |
	//  |         |         |
	// +v-+--+   +v-+--+  +-v+--+--+--+
	// |1 |2 |   |3 |4 |  |1 |10|11|12|
	// +--+--+   +--+--+  +--+--+--+--+
	//
	key := idToBytes(13)
	updatedKey := idToBytes(1)
	err = db.Update(func(tx *gneiss.Tx) error {
		bk := tx.Bucket(bucketName)

		go func() {
			// Give the mutator goroutine time to race the in-flight Put (issue 72 repro).
			time.Sleep(3 * time.Second)
			copy(key, updatedKey)
		}()
		return bk.Put(key, make([]byte, 100))
	})
	require.NoError(t, err)

	require.NoError(t, gofail.Disable("beforeBucketPut"))

	// bbolt inserts 100 into last branch page. Since there are two `1`
	// keys in branch, spill operation will update first `1` pointer and
	// then last one won't be updated and continues to point to freed page.
	//
	//
	//                  +--+--+--+
	//  +---------------+1 |3 |1 +---------+
	//  |               +--++-+--+         |
	//  |                   |              |
	//  |                   |              |
	//  |        +--+--+   +v-+--+   +-----v-----+
	//  |        |1 |2 |   |3 |4 |   |freed page |
	//  |        +--+--+   +--+--+   +-----------+
	//  |
	// +v-+--+--+--+---+
	// |1 |10|11|12|100|
	// +--+--+--+--+---+
	err = db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket(bucketName).Put(idToBytes(100), make([]byte, 100))
	})
	require.NoError(t, err)

	defer func() {
		if r := recover(); r != nil {
			t.Logf("panic info:\n %v", r)
		}
	}()

	// Add more keys to ensure branch node to spill.
	err = db.Update(func(tx *gneiss.Tx) error {
		bk := tx.Bucket(bucketName)

		for _, id := range []int{101, 102, 103, 104, 105} {
			if txerr := bk.Put(idToBytes(id), make([]byte, 1000)); txerr != nil {
				return txerr
			}
		}
		return nil
	})
	require.NoError(t, err)
}

func TestTx_Rollback_Freelist(t *testing.T) {
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: 4096})

	bucketName := []byte("data")

	t.Log("Populate some data to have at least 5 leaf pages.")
	var keys []string
	err := db.Update(func(tx *gneiss.Tx) error {
		b, terr := tx.CreateBucket(bucketName)
		if terr != nil {
			return terr
		}
		for i := 0; i <= 10; i++ {
			k := fmt.Sprintf("t1_k%02d", i)
			keys = append(keys, k)

			v := make([]byte, 1500)
			if _, terr := crand.Read(v); terr != nil {
				return terr
			}

			if terr := b.Put([]byte(k), v); terr != nil {
				return terr
			}
		}
		return nil
	})
	require.NoError(t, err)

	t.Log("Remove some keys to have at least 3 more free pages.")
	err = db.Update(func(tx *gneiss.Tx) error {
		b := tx.Bucket(bucketName)
		for i := 0; i < 6; i++ {
			if terr := b.Delete([]byte(keys[i])); terr != nil {
				return terr
			}
		}
		return nil
	})
	require.NoError(t, err)

	t.Log("Close and then reopen the db to release all pending free pages.")
	db.MustClose()
	db.MustReopen()

	t.Log("Enable the `beforeWriteMetaError` failpoint.")
	require.NoError(t, gofail.Enable("beforeWriteMetaError", `return("writeMeta somehow failed")`))
	defer func() {
		t.Log("Disable the `beforeWriteMetaError` failpoint.")
		require.NoError(t, gofail.Disable("beforeWriteMetaError"))
	}()

	beforeFreelistPgids, err := readFreelistPageIds(db.Path())
	require.NoError(t, err)
	require.Greater(t, len(beforeFreelistPgids), 0)

	t.Log("Simulate TXN rollback")
	err = db.Update(func(tx *gneiss.Tx) error {
		b := tx.Bucket(bucketName)
		for i := 6; i < len(keys); i++ {
			v := make([]byte, 1500)
			if _, terr := crand.Read(v); terr != nil {
				return terr
			}
			// update the keys
			if terr := b.Put([]byte(keys[i]), v); terr != nil {
				return terr
			}
		}
		return nil
	})
	require.Error(t, err)

	afterFreelistPgids, err := readFreelistPageIds(db.Path())
	require.NoError(t, err)

	require.Equal(t, beforeFreelistPgids, afterFreelistPgids)
}

// TestFailpoint_VacuumCopyError pins the vacuum VerifyAfterCopy gate: an
// injected copy failure must fail closed — the live file is never
// truncated, the temp backup is retained, and the error cites the retained
// backup path for recovery.
func TestFailpoint_VacuumCopyError(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "vac.db")
	db, err := gneiss.Open(dbPath, 0600, nil)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bkt, cerr := tx.CreateBucket([]byte("data"))
		if cerr != nil {
			return cerr
		}
		for i := 0; i < 10; i++ {
			if cerr := bkt.Put([]byte(fmt.Sprintf("k%02d", i)), []byte(fmt.Sprintf("v%02d", i))); cerr != nil {
				return cerr
			}
		}
		return nil
	}))
	before, err := os.Stat(dbPath)
	require.NoError(t, err)

	require.NoError(t, gofail.Enable("vacuumCopyError", `return("injected copy failure")`))
	defer func() { _ = gofail.Disable("vacuumCopyError") }()

	vacErr := db.VacuumInPlace(false)
	require.Error(t, vacErr)
	require.ErrorContains(t, vacErr, ".gneiss-vacuum-")

	require.NoError(t, gofail.Disable("vacuumCopyError"))

	// The temp backup is retained on copy failure (recovery path).
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var retained string
	for _, e := range entries {
		if strings.Contains(e.Name(), ".gneiss-vacuum-") && !strings.HasSuffix(e.Name(), ".wal") {
			retained = e.Name()
		}
	}
	require.NotEmpty(t, retained, "failed vacuum must retain the temp backup, dir: %v", entries)
	require.ErrorContains(t, vacErr, retained, "error must cite the retained backup path")

	// No shrink: the live file keeps its pre-vacuum size...
	after, err := os.Stat(dbPath)
	require.NoError(t, err)
	require.Equal(t, before.Size(), after.Size(), "failed vacuum must not truncate the live file")

	// ...and its content intact.
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket([]byte("data"))
		require.NotNil(t, bkt)
		for i := 0; i < 10; i++ {
			require.Equal(t, fmt.Sprintf("v%02d", i), string(bkt.Get([]byte(fmt.Sprintf("k%02d", i)))))
		}
		return nil
	}))
}

func idToBytes(id int) []byte {
	return []byte(fmt.Sprintf("%010d", id))
}

func readFreelistPageIds(path string) ([]common.Pgid, error) {
	m, _, err := guts_cli.GetActiveMetaPage(path)
	if err != nil {
		return nil, err
	}

	p, _, err := guts_cli.ReadPage(path, uint64(m.Freelist()))
	if err != nil {
		return nil, err
	}

	return p.FreelistPageIds(), nil
}

// TestFailpoint_VacuumProbeFail pins the post-swap probe fail-closed path:
// an injected probe failure must cite the retained temp backup and leave
// the live database untouched. Requires gofail enable (failpoint suite).
func TestFailpoint_VacuumProbeFail(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "vac.db")
	db, err := gneiss.Open(dbPath, 0600, nil)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bkt, cerr := tx.CreateBucket([]byte("data"))
		if cerr != nil {
			return cerr
		}
		return bkt.Put([]byte("k"), []byte("v"))
	}))
	before, err := os.Stat(dbPath)
	require.NoError(t, err)

	require.NoError(t, gofail.Enable("vacuumProbeFail", `return("injected probe failure")`))
	defer func() { _ = gofail.Disable("vacuumProbeFail") }()

	probeErr := db.VacuumInPlace(false)
	require.Error(t, probeErr)
	require.ErrorContains(t, probeErr, ".gneiss-vacuum-")

	// The temp backup is retained on probe failure (recovery path).
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var retained string
	for _, e := range entries {
		if strings.Contains(e.Name(), ".gneiss-vacuum-") && !strings.HasSuffix(e.Name(), ".wal") {
			retained = e.Name()
		}
	}
	require.NotEmpty(t, retained, "failed vacuum must retain the temp backup, dir: %v", entries)
	require.ErrorContains(t, probeErr, retained, "error must cite the retained backup path")

	// The live file keeps its pre-vacuum size: the probe runs post-swap on
	// the rewritten image, and its failure changes no data file bytes.
	after, err := os.Stat(dbPath)
	require.NoError(t, err)
	require.Equal(t, before.Size(), after.Size(), "failed probe must not change the live file")
}
