package gneiss_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	berrors "github.com/Seinra/gneiss/v2/errors"
	"github.com/Seinra/gneiss/v2/internal/btesting"
	"github.com/Seinra/gneiss/v2/internal/common"
	"github.com/Seinra/gneiss/v2/internal/wal"
)

// pageSize is the size of one page in the data file.
const pageSize = 4096

// pageHeaderSize is the size of a page header.
const pageHeaderSize = 16

// meta represents a simplified version of a database meta page for testing.
type meta struct {
	_       uint32
	version uint32
	_       uint32
	_       uint32
	_       [16]byte
	_       uint64
	pgid    uint64
	_       uint64
	_       uint64
}

// Ensure that a database can be opened without error.
func TestOpen(t *testing.T) {
	path := tempfile()
	defer os.RemoveAll(path)

	db, err := gneiss.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	} else if db == nil {
		t.Fatal("expected db")
	}

	if s := db.Path(); s != path {
		t.Fatalf("unexpected path: %s", s)
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// Regression validation for https://github.com/etcd-io/bbolt/pull/122.
// Tests multiple goroutines simultaneously opening a database.
func TestOpen_MultipleGoroutines(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	const (
		instances  = 30
		iterations = 30
	)
	path := tempfile()
	defer os.RemoveAll(path)
	var wg sync.WaitGroup
	errCh := make(chan error, iterations*instances)
	for iteration := 0; iteration < iterations; iteration++ {
		for instance := 0; instance < instances; instance++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				db, err := gneiss.Open(path, 0600, nil)
				if err != nil {
					errCh <- err
					return
				}
				if err := db.Close(); err != nil {
					errCh <- err
					return
				}
			}()
		}
		wg.Wait()
	}
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("error from inside goroutine: %v", err)
		}
	}
}

// Ensure that opening a database with a blank path returns an error.
func TestOpen_ErrPathRequired(t *testing.T) {
	_, err := gneiss.Open("", 0600, nil)
	if err == nil {
		t.Fatalf("expected error")
	}
}

// Ensure that opening a database with a bad path returns an error.
func TestOpen_ErrNotExists(t *testing.T) {
	_, err := gneiss.Open(filepath.Join(tempfile(), "bad-path"), 0600, nil)
	if err == nil {
		t.Fatal("expected error")
	}
}

// Ensure that opening a file that is not a Bolt database returns ErrInvalid.
func TestOpen_ErrInvalid(t *testing.T) {
	path := tempfile()
	defer os.RemoveAll(path)

	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintln(f, "this is not a bolt database"); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := gneiss.Open(path, 0600, nil); err != berrors.ErrInvalid {
		t.Fatalf("unexpected error: %s", err)
	}
}

// Ensure that opening a file with two invalid versions returns ErrVersionMismatch.
func TestOpen_ErrVersionMismatch(t *testing.T) {
	if pageSize != os.Getpagesize() {
		t.Skip("page size mismatch")
	}

	// Create empty database.
	db := btesting.MustCreateDB(t)
	path := db.Path()

	// Close database.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Read data file.
	buf, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	// Rewrite meta pages.
	meta0 := (*meta)(unsafe.Pointer(&buf[pageHeaderSize]))
	meta0.version++
	meta1 := (*meta)(unsafe.Pointer(&buf[pageSize+pageHeaderSize]))
	meta1.version++
	if err := os.WriteFile(path, buf, 0666); err != nil {
		t.Fatal(err)
	}

	// Reopen data file.
	if _, err := gneiss.Open(path, 0600, nil); err != berrors.ErrVersionMismatch {
		t.Fatalf("unexpected error: %s", err)
	}
}

// Ensure that opening a file with two invalid checksums returns ErrChecksum.
func TestOpen_ErrChecksum(t *testing.T) {
	if pageSize != os.Getpagesize() {
		t.Skip("page size mismatch")
	}

	// Create empty database.
	db := btesting.MustCreateDB(t)
	path := db.Path()

	// Close database.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Read data file.
	buf, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	// Rewrite meta pages.
	meta0 := (*meta)(unsafe.Pointer(&buf[pageHeaderSize]))
	meta0.pgid++
	meta1 := (*meta)(unsafe.Pointer(&buf[pageSize+pageHeaderSize]))
	meta1.pgid++
	if err := os.WriteFile(path, buf, 0666); err != nil {
		t.Fatal(err)
	}

	// Reopen data file.
	if _, err := gneiss.Open(path, 0600, nil); err != berrors.ErrChecksum {
		t.Fatalf("unexpected error: %s", err)
	}
}

// Ensure that it can read the page size from the second meta page if the first one is invalid.
// The page size is expected to be the OS's page size in this case.
func TestOpen_ReadPageSize_FromMeta1_OS(t *testing.T) {
	// Create empty database.
	db := btesting.MustCreateDB(t)
	path := db.Path()
	// Close the database
	db.MustClose()

	// Read data file.
	buf, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	// Rewrite first meta page.
	meta0 := (*meta)(unsafe.Pointer(&buf[pageHeaderSize]))
	meta0.pgid++
	if err := os.WriteFile(path, buf, 0666); err != nil {
		t.Fatal(err)
	}

	// Reopen data file.
	db = btesting.MustOpenDBWithOption(t, path, nil)
	require.Equalf(t, os.Getpagesize(), db.Info().PageSize, "check page size failed")
}

// Ensure that it can read the page size from the second meta page if the first one is invalid.
// The page size is expected to be the given page size in this case.
func TestOpen_ReadPageSize_FromMeta1_Given(t *testing.T) {
	// test page size from 1KB (1024<<0) to 16MB(1024<<14)
	for i := 0; i <= 14; i++ {
		givenPageSize := 1024 << uint(i)
		t.Logf("Testing page size %d", givenPageSize)
		// Create empty database.
		db := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: givenPageSize})
		path := db.Path()
		// Close the database
		db.MustClose()

		// Read data file.
		buf, err := os.ReadFile(path)
		require.NoError(t, err)

		// Rewrite meta pages.
		if i%3 == 0 {
			t.Logf("#%d: Intentionally corrupt the first meta page for pageSize %d", i, givenPageSize)
			meta0 := (*meta)(unsafe.Pointer(&buf[pageHeaderSize]))
			meta0.pgid++
			err = os.WriteFile(path, buf, 0666)
			require.NoError(t, err)
		}

		// Reopen data file.
		db = btesting.MustOpenDBWithOption(t, path, nil)
		require.Equalf(t, givenPageSize, db.Info().PageSize, "check page size failed")
		db.MustClose()
	}
}

// Ensure that a first meta page with a zero page size but a matching checksum
// is treated as invalid, and the database is read through the second meta page.
func TestOpen_ZeroPageSizeInMeta0(t *testing.T) {
	db := btesting.MustCreateDB(t)
	path := db.Path()
	pageSize := db.Info().PageSize
	err := db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucket([]byte("widgets"))
		if err != nil {
			return err
		}
		return b.Put([]byte("foo"), []byte("bar"))
	})
	require.NoError(t, err)
	// A second commit writes to the second meta page, so it holds the newest txid.
	err = db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("widgets")).Put([]byte("baz"), []byte("qux"))
	})
	require.NoError(t, err)
	db.MustClose()

	buf, err := os.ReadFile(path)
	require.NoError(t, err)

	// Zero the page size of the first meta page and recompute its checksum.
	meta0 := (*common.Meta)(unsafe.Pointer(&buf[pageHeaderSize]))
	meta0.SetPageSize(0)
	meta0.SetChecksum(meta0.Sum64())
	require.NoError(t, os.WriteFile(path, buf, 0666))

	db = btesting.MustOpenDBWithOption(t, path, &gneiss.Options{ReadOnly: true})
	require.Equal(t, pageSize, db.Info().PageSize)
	err = db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket([]byte("widgets"))
		require.Equal(t, []byte("bar"), b.Get([]byte("foo")))
		require.Equal(t, []byte("qux"), b.Get([]byte("baz")))
		return nil
	})
	require.NoError(t, err)
}

// Ensure that opening a database does not increase its size.
// https://github.com/boltdb/bolt/issues/291
func TestOpen_Size(t *testing.T) {
	// Open a data file.
	db := btesting.MustCreateDB(t)

	pagesize := db.Info().PageSize

	// Insert until we get above the minimum 4MB size.
	err := db.Fill([]byte("data"), 1, 10000,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 1000) },
	)
	if err != nil {
		t.Fatal(err)
	}

	path := db.Path()
	db.MustClose()

	sz := fileSize(path)
	if sz == 0 {
		t.Fatalf("unexpected new file size: %d", sz)
	}

	db.MustReopen()
	if err := db.Update(func(tx *gneiss.Tx) error {
		if err := tx.Bucket([]byte("data")).Put([]byte{0}, []byte{0}); err != nil {
			t.Fatal(err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	newSz := fileSize(path)
	if newSz == 0 {
		t.Fatalf("unexpected new file size: %d", newSz)
	}

	// Compare the original size with the new size.
	// db size might increase by a few page sizes due to the new small update.
	if sz < newSz-5*int64(pagesize) {
		t.Fatalf("unexpected file growth: %d => %d", sz, newSz)
	}
}

// Ensure that opening a database beyond the max step size does not increase its size.
// https://github.com/boltdb/bolt/issues/303
func TestOpen_Size_Large(t *testing.T) {
	if testing.Short() {
		t.Skip("short mode")
	}

	// Open a data file.
	db := btesting.MustCreateDB(t)
	path := db.Path()

	pagesize := db.Info().PageSize

	// Insert until we get above the minimum 4MB size.
	var index uint64
	for i := 0; i < 10000; i++ {
		if err := db.Update(func(tx *gneiss.Tx) error {
			b, _ := tx.CreateBucketIfNotExists([]byte("data"))
			for j := 0; j < 1000; j++ {
				if err := b.Put(u64tob(index), make([]byte, 50)); err != nil {
					t.Fatal(err)
				}
				index++
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Close database and grab the size.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	sz := fileSize(path)
	if sz == 0 {
		t.Fatalf("unexpected new file size: %d", sz)
	} else if sz < (1 << 30) {
		t.Fatalf("expected larger initial size: %d", sz)
	}

	// Reopen database, update, and check size again.
	db0, err := gneiss.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db0.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("data")).Put([]byte{0}, []byte{0})
	}); err != nil {
		t.Fatal(err)
	}
	if err := db0.Close(); err != nil {
		t.Fatal(err)
	}

	newSz := fileSize(path)
	if newSz == 0 {
		t.Fatalf("unexpected new file size: %d", newSz)
	}

	// Compare the original size with the new size.
	// db size might increase by a few page sizes due to the new small update.
	if sz < newSz-5*int64(pagesize) {
		t.Fatalf("unexpected file growth: %d => %d", sz, newSz)
	}
}

// Ensure that a re-opened database is consistent.
func TestOpen_Check(t *testing.T) {
	path := tempfile()
	defer os.RemoveAll(path)

	db, err := gneiss.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.View(func(tx *gneiss.Tx) error { return <-tx.Check() }); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = gneiss.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *gneiss.Tx) error { return <-tx.Check() }); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// Ensure that a database that is too small returns an error.
func TestOpen_FileTooSmall(t *testing.T) {
	path := tempfile()
	defer os.RemoveAll(path)

	db, err := gneiss.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	pageSize := int64(db.Info().PageSize)
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}

	// corrupt the database
	if err = os.Truncate(path, pageSize); err != nil {
		t.Fatal(err)
	}

	_, err = gneiss.Open(path, 0600, nil)
	if err == nil || !strings.Contains(err.Error(), "file size too small") {
		t.Fatalf("unexpected error: %s", err)
	}
}

// TestDB_Open_InitialMmapSize tests if having InitialMmapSize large enough
// to hold data from concurrent write transaction resolves the issue that
// read transaction blocks the write transaction and causes deadlock.
// This is a very hacky test since the mmap size is not exposed.
func TestDB_Open_InitialMmapSize(t *testing.T) {
	tests := []struct {
		name       string
		withReadTx bool
	}{
		{
			name:       "with concurrent read transaction",
			withReadTx: true,
		},
		{
			name:       "without concurrent read transaction",
			withReadTx: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := tempfile()
			defer os.Remove(path)

			initMmapSize := 1 << 30  // 1GB
			testWriteSize := 1 << 27 // 134MB

			db, err := gneiss.Open(path, 0600, &gneiss.Options{InitialMmapSize: initMmapSize})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			var rtx *gneiss.Tx
			if tt.withReadTx {
				// create a long-running read transaction
				// that never gets closed while writing
				rtx, err = db.Begin(false)
				if err != nil {
					t.Fatal(err)
				}
			}

			// create a write transaction
			wtx, err := db.Begin(true)
			if err != nil {
				t.Fatal(err)
			}

			b, err := wtx.CreateBucket([]byte("test"))
			if err != nil {
				t.Fatal(err)
			}

			// commit a large write
			err = b.Put([]byte("foo"), make([]byte, testWriteSize))
			if err != nil {
				t.Fatal(err)
			}

			done := make(chan error, 1)
			start := time.Now()

			go func() {
				err := wtx.Commit()
				done <- err
			}()

			// Windows needs more time due to immediate file expansion to InitialMmapSize
			timeout := 5 * time.Second
			if runtime.GOOS == "windows" {
				timeout = 15 * time.Second
			}

			select {
			case <-time.After(timeout):
				t.Error("unexpected that the writer is blocked for a long time")
			case err := <-done:
				elapsed := time.Since(start)
				if err != nil {
					t.Fatal(err)
				}
				t.Logf("Write commit completed in %v", elapsed)
			}

			if rtx != nil {
				if err := rtx.Rollback(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// TestDB_Open_ReadOnly checks a database in read only mode can read but not write.
func TestDB_Open_ReadOnly(t *testing.T) {
	// Create a writable db, write k-v and close it.
	db := btesting.MustCreateDB(t)

	if err := db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucket([]byte("widgets"))
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Put([]byte("foo"), []byte("bar")); err != nil {
			t.Fatal(err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	f := db.Path()
	o := &gneiss.Options{ReadOnly: true}
	readOnlyDB, err := gneiss.Open(f, 0600, o)
	if err != nil {
		panic(err)
	}

	if !readOnlyDB.IsReadOnly() {
		t.Fatal("expect db in read only mode")
	}

	// Read from a read-only transaction.
	if err := readOnlyDB.View(func(tx *gneiss.Tx) error {
		value := tx.Bucket([]byte("widgets")).Get([]byte("foo"))
		if !bytes.Equal(value, []byte("bar")) {
			t.Fatal("expect value 'bar', got", value)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Can't launch read-write transaction.
	if _, err := readOnlyDB.Begin(true); err != berrors.ErrDatabaseReadOnly {
		t.Fatalf("unexpected error: %s", err)
	}

	if err := readOnlyDB.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDB_Open_ReadOnly_NoCreate(t *testing.T) {
	f := filepath.Join(t.TempDir(), "db")
	_, err := gneiss.Open(f, 0600, &gneiss.Options{ReadOnly: true})
	require.ErrorIs(t, err, os.ErrNotExist)
}

// TestOpen_BigPage checks the database uses bigger pages when
// changing PageSize.
func TestOpen_BigPage(t *testing.T) {
	pageSize := os.Getpagesize()

	db1 := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: pageSize * 2})

	db2 := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: pageSize * 4})

	if db1sz, db2sz := fileSize(db1.Path()), fileSize(db2.Path()); db1sz >= db2sz {
		t.Errorf("expected %d < %d", db1sz, db2sz)
	}
}

// TestOpen_RecoverFreeList tests opening the DB with free-list
// write-out after no free list sync will recover the free list
// and write it out.
func TestOpen_RecoverFreeList(t *testing.T) {
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{NoFreelistSync: true})

	// Write some pages.
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	wbuf := make([]byte, 8192)
	for i := 0; i < 100; i++ {
		s := fmt.Sprintf("%d", i)
		b, err := tx.CreateBucket([]byte(s))
		if err != nil {
			t.Fatal(err)
		}
		if err = b.Put([]byte(s), wbuf); err != nil {
			t.Fatal(err)
		}
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Generate free pages.
	if tx, err = db.Begin(true); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		s := fmt.Sprintf("%d", i)
		b := tx.Bucket([]byte(s))
		if b == nil {
			t.Fatal(err)
		}
		if err := b.Delete([]byte(s)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	db.MustClose()

	// Record freelist count from opening with NoFreelistSync.
	db.MustReopen()
	freepages := db.Stats().FreePageN
	if freepages == 0 {
		t.Fatalf("no free pages on NoFreelistSync reopen")
	}
	db.MustClose()

	// Check free page count is reconstructed when opened with freelist sync.
	db.SetOptions(&gneiss.Options{})
	db.MustReopen()
	// One less free page for syncing the free list on open.
	freepages--
	if fp := db.Stats().FreePageN; fp < freepages {
		t.Fatalf("closed with %d free pages, opened with %d", freepages, fp)
	}
}

// Ensure that a database cannot open a transaction when it's not open.
func TestDB_Begin_ErrDatabaseNotOpen(t *testing.T) {
	var db gneiss.DB
	if _, err := db.Begin(false); err != berrors.ErrDatabaseNotOpen {
		t.Fatalf("unexpected error: %s", err)
	}
}

// Ensure that a read-write transaction can be retrieved.
func TestDB_BeginRW(t *testing.T) {
	db := btesting.MustCreateDB(t)

	tx, err := db.Begin(true)
	require.NoError(t, err)
	require.NotNil(t, tx, "expected tx")
	defer func() { require.NoError(t, tx.Commit()) }()

	require.True(t, tx.Writable(), "expected writable tx")
	require.Same(t, db.DB, tx.DB())
}

// TestDB_Concurrent_WriteTo checks that issuing WriteTo operations concurrently
// with commits does not produce corrupted db files. It also verifies that all
// readonly transactions, which are created based on the same data view, should
// always read the same data.
func TestDB_Concurrent_WriteTo_and_ConsistentRead(t *testing.T) {
	o := &gneiss.Options{
		NoFreelistSync: false,
		PageSize:       4096,
	}
	db := btesting.MustCreateDBWithOption(t, o)

	wtxs, rtxs := 50, 5
	bucketName := []byte("data")

	var dataLock sync.Mutex
	dataCache := make(map[int][]map[string]string)

	var wg sync.WaitGroup
	wg.Add(wtxs * rtxs)
	f := func(round int, tx *gneiss.Tx) {
		defer wg.Done()
		// Jitter the rounds so concurrent CopyFile calls overlap in flight.
		time.Sleep(time.Duration(rand.Intn(200)+10) * time.Millisecond)
		f := filepath.Join(t.TempDir(), fmt.Sprintf("%d-bolt-", round))
		err := tx.CopyFile(f, 0600)
		require.NoError(t, err)

		// read all the data
		b := tx.Bucket(bucketName)
		data := make(map[string]string)
		err = b.ForEach(func(k, v []byte) error {
			data[string(k)] = string(v)
			return nil
		})
		require.NoError(t, err)

		// cache the data
		dataLock.Lock()
		dataSlice := dataCache[round]
		dataSlice = append(dataSlice, data)
		dataCache[round] = dataSlice
		dataLock.Unlock()

		err = tx.Rollback()
		require.NoError(t, err)

		copyOpt := *o
		snap := btesting.MustOpenDBWithOption(t, f, &copyOpt)
		defer snap.MustClose()
		snap.MustCheck()
	}

	err := db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucket(bucketName)
		return err
	})
	require.NoError(t, err)

	for i := 0; i < wtxs; i++ {
		tx, err := db.Begin(true)
		require.NoError(t, err)

		b := tx.Bucket(bucketName)

		for j := 0; j < rtxs; j++ {
			rtx, rerr := db.Begin(false)
			require.NoError(t, rerr)
			go f(i, rtx)

			for k := 0; k < 10; k++ {
				key, value := fmt.Sprintf("key_%d", rand.Intn(10)), fmt.Sprintf("value_%d", rand.Intn(100))
				perr := b.Put([]byte(key), []byte(value))
				require.NoError(t, perr)
			}
		}
		err = tx.Commit()
		require.NoError(t, err)
	}
	wg.Wait()

	// compare the data. The data generated in the same round
	// should be exactly the same.
	for round, dataSlice := range dataCache {
		data0 := dataSlice[0]

		for i := 1; i < len(dataSlice); i++ {
			datai := dataSlice[i]
			same := reflect.DeepEqual(data0, datai)
			require.True(t, same, fmt.Sprintf("found inconsistent data in round %d, data[0]: %v, data[%d] : %v", round, data0, i, datai))
		}
	}
}

// TestDB_WriteTo_and_Overwrite verifies that `(tx *Tx) WriteTo` can still
// work even the underlying file is overwritten between the time a read-only
// transaction is created and the time the file is actually opened
func TestDB_WriteTo_and_Overwrite(t *testing.T) {
	testCases := []struct {
		name      string
		writeFlag int
	}{
		{
			name:      "writeFlag not set",
			writeFlag: 0,
		},
		/* syscall.O_DIRECT not supported on some platforms, i.e. Windows and MacOS
		{
			name:      "writeFlag set",
			writeFlag: syscall.O_DIRECT,
		},*/
	}

	fRead := func(db *gneiss.DB, bucketName []byte) map[string]string {
		data := make(map[string]string)
		_ = db.View(func(tx *gneiss.Tx) error {
			b := tx.Bucket(bucketName)
			berr := b.ForEach(func(k, v []byte) error {
				data[string(k)] = string(v)
				return nil
			})
			require.NoError(t, berr)
			return nil
		})
		return data
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db := btesting.MustCreateDBWithOption(t, &gneiss.Options{
				PageSize: 4096,
			})
			filePathOfDb := db.Path()

			var (
				bucketName   = []byte("data")
				dataExpected map[string]string
				dataActual   map[string]string
			)

			t.Log("Populate some data")
			err := db.Update(func(tx *gneiss.Tx) error {
				b, berr := tx.CreateBucket(bucketName)
				if berr != nil {
					return berr
				}
				for k := 0; k < 10; k++ {
					key, value := fmt.Sprintf("key_%d", rand.Intn(10)), fmt.Sprintf("value_%d", rand.Intn(100))
					if perr := b.Put([]byte(key), []byte(value)); perr != nil {
						return perr
					}
				}
				return nil
			})
			require.NoError(t, err)

			t.Log("Read all the data before calling WriteTo")
			dataExpected = fRead(db.DB, bucketName)

			t.Log("Create a readonly transaction for WriteTo")
			rtx, rerr := db.Begin(false)
			require.NoError(t, rerr)

			// Some platforms (i.e. Windows) don't support renaming a file
			// when the target file already exist and is opened.
			if runtime.GOOS == "linux" {
				t.Log("Create another empty db file")
				db2 := btesting.MustCreateDBWithOption(t, &gneiss.Options{
					PageSize: 4096,
				})
				db2.MustClose()
				filePathOfDb2 := db2.Path()

				t.Logf("Renaming the new empty db file (%s) to the original db path (%s)", filePathOfDb2, filePathOfDb)
				err = os.Rename(filePathOfDb2, filePathOfDb)
				require.NoError(t, err)
			} else {
				t.Log("Ignore renaming step on non-Linux platform")
			}

			t.Logf("Call WriteTo to copy the data of the original db file")
			f := filepath.Join(t.TempDir(), "-backup-db")
			err = rtx.CopyFile(f, 0600)
			require.NoError(t, err)
			require.NoError(t, rtx.Rollback())

			t.Logf("Read all the data from the backup db after calling WriteTo")
			newDB, err := gneiss.Open(f, 0600, &gneiss.Options{
				ReadOnly: true,
			})
			require.NoError(t, err)
			dataActual = fRead(newDB, bucketName)
			err = newDB.Close()
			require.NoError(t, err)

			t.Log("Compare the dataExpected and dataActual")
			same := reflect.DeepEqual(dataExpected, dataActual)
			require.True(t, same, fmt.Sprintf("found inconsistent data, dataExpected: %v, ddataActual : %v", dataExpected, dataActual))
		})
	}
}

// Ensure that opening a transaction while the DB is closed returns an error.
func TestDB_BeginRW_Closed(t *testing.T) {
	var db gneiss.DB
	if _, err := db.Begin(true); err != berrors.ErrDatabaseNotOpen {
		t.Fatalf("unexpected error: %s", err)
	}
}

func TestDB_Close_PendingTx_RW(t *testing.T) { testDB_Close_PendingTx(t, true) }
func TestDB_Close_PendingTx_RO(t *testing.T) { testDB_Close_PendingTx(t, false) }

// Ensure that a database cannot close while transactions are open.
// R2 T4 split the contract: Close still waits for an open write transaction
// (RW case), but no longer waits for open read transactions — readers keep
// their snapshot and the pinned mapping is retired and drained once they
// close (RO case, pinned by TestCloseWithPinnedReaders_DrainsMapping).
func testDB_Close_PendingTx(t *testing.T, writable bool) {
	db := btesting.MustCreateDB(t)

	// Start transaction.
	tx, err := db.Begin(writable)
	if err != nil {
		t.Fatal(err)
	}

	// Open update in separate goroutine.
	startCh := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		startCh <- struct{}{}
		err := db.Close()
		done <- err
	}()
	// wait for the above goroutine to get scheduled.
	<-startCh

	if writable {
		// Close must block while the write tx is open: a single
		// deadline select fails fast if the close completes early and
		// otherwise gives the goroutine a bounded grace window (no
		// unconditional sleep). Same window as the old 100ms sleep.
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("error from inside goroutine: %v", err)
			}
			t.Fatal("database closed too early")
		case <-time.After(100 * time.Millisecond):
		}
	}

	// Commit/close transaction.
	if writable {
		err = tx.Commit()
	} else {
		err = tx.Rollback()
	}
	if err != nil {
		t.Fatal(err)
	}

	// Ensure database closed now.
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("error from inside goroutine: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("database did not close")
	}
}

// Ensure a database can provide a transactional block.
func TestDB_Update(t *testing.T) {
	db := btesting.MustCreateDB(t)
	if err := db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucket([]byte("widgets"))
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Put([]byte("foo"), []byte("bar")); err != nil {
			t.Fatal(err)
		}
		if err := b.Put([]byte("baz"), []byte("bat")); err != nil {
			t.Fatal(err)
		}
		if err := b.Delete([]byte("foo")); err != nil {
			t.Fatal(err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket([]byte("widgets"))
		if v := b.Get([]byte("foo")); v != nil {
			t.Fatalf("expected nil value, got: %v", v)
		}
		if v := b.Get([]byte("baz")); !bytes.Equal(v, []byte("bat")) {
			t.Fatalf("unexpected value: %v", v)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Ensure a closed database returns an error while running a transaction block
func TestDB_Update_Closed(t *testing.T) {
	var db gneiss.DB
	if err := db.Update(func(tx *gneiss.Tx) error {
		if _, err := tx.CreateBucket([]byte("widgets")); err != nil {
			t.Fatal(err)
		}
		return nil
	}); err != berrors.ErrDatabaseNotOpen {
		t.Fatalf("unexpected error: %s", err)
	}
}

// Ensure a panic occurs while trying to commit a managed transaction.
func TestDB_Update_ManualCommit(t *testing.T) {
	db := btesting.MustCreateDB(t)

	var panicked bool
	if err := db.Update(func(tx *gneiss.Tx) error {
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()

			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}()
		return nil
	}); err != nil {
		t.Fatal(err)
	} else if !panicked {
		t.Fatal("expected panic")
	}
}

// Ensure a panic occurs while trying to rollback a managed transaction.
func TestDB_Update_ManualRollback(t *testing.T) {
	db := btesting.MustCreateDB(t)

	var panicked bool
	if err := db.Update(func(tx *gneiss.Tx) error {
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()

			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}()
		return nil
	}); err != nil {
		t.Fatal(err)
	} else if !panicked {
		t.Fatal("expected panic")
	}
}

// Ensure a panic occurs while trying to commit a managed transaction.
func TestDB_View_ManualCommit(t *testing.T) {
	db := btesting.MustCreateDB(t)

	var panicked bool
	if err := db.View(func(tx *gneiss.Tx) error {
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()

			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}()
		return nil
	}); err != nil {
		t.Fatal(err)
	} else if !panicked {
		t.Fatal("expected panic")
	}
}

// Ensure a panic occurs while trying to rollback a managed transaction.
func TestDB_View_ManualRollback(t *testing.T) {
	db := btesting.MustCreateDB(t)

	var panicked bool
	if err := db.View(func(tx *gneiss.Tx) error {
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()

			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}()
		return nil
	}); err != nil {
		t.Fatal(err)
	} else if !panicked {
		t.Fatal("expected panic")
	}
}

// Ensure a write transaction that panics does not hold open locks.
func TestDB_Update_Panic(t *testing.T) {
	db := btesting.MustCreateDB(t)

	// Panic during update but recover.
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Log("recover: update", r)
			}
		}()

		if err := db.Update(func(tx *gneiss.Tx) error {
			if _, err := tx.CreateBucket([]byte("widgets")); err != nil {
				t.Fatal(err)
			}
			panic("omg")
		}); err != nil {
			t.Fatal(err)
		}
	}()

	// Verify we can update again.
	if err := db.Update(func(tx *gneiss.Tx) error {
		if _, err := tx.CreateBucket([]byte("widgets")); err != nil {
			t.Fatal(err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Verify that our change persisted.
	if err := db.Update(func(tx *gneiss.Tx) error {
		if tx.Bucket([]byte("widgets")) == nil {
			t.Fatal("expected bucket")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Ensure a database can return an error through a read-only transactional block.
func TestDB_View_Error(t *testing.T) {
	db := btesting.MustCreateDB(t)

	if err := db.View(func(tx *gneiss.Tx) error {
		return errors.New("xxx")
	}); err == nil || err.Error() != "xxx" {
		t.Fatalf("unexpected error: %s", err)
	}
}

// Ensure a read transaction that panics does not hold open locks.
func TestDB_View_Panic(t *testing.T) {
	db := btesting.MustCreateDB(t)

	if err := db.Update(func(tx *gneiss.Tx) error {
		if _, err := tx.CreateBucket([]byte("widgets")); err != nil {
			t.Fatal(err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Panic during view transaction but recover.
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Log("recover: view", r)
			}
		}()

		if err := db.View(func(tx *gneiss.Tx) error {
			if tx.Bucket([]byte("widgets")) == nil {
				t.Fatal("expected bucket")
			}
			panic("omg")
		}); err != nil {
			t.Fatal(err)
		}
	}()

	// Verify that we can still use read transactions.
	if err := db.View(func(tx *gneiss.Tx) error {
		if tx.Bucket([]byte("widgets")) == nil {
			t.Fatal("expected bucket")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Ensure that DB stats can be returned.
func TestDB_Stats(t *testing.T) {
	db := btesting.MustCreateDB(t)
	if err := db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucket([]byte("widgets"))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	stats := db.Stats()
	if stats.TxStats.GetPageCount() != 2 {
		t.Fatalf("unexpected TxStats.PageCount: %d", stats.TxStats.GetPageCount())
	} else if stats.FreePageN != 0 {
		t.Fatalf("unexpected FreePageN != 0: %d", stats.FreePageN)
	} else if stats.PendingPageN != 2 {
		t.Fatalf("unexpected PendingPageN != 2: %d", stats.PendingPageN)
	}
}

// Ensure that database pages are in expected order and type.
func TestDB_Consistency(t *testing.T) {
	db := btesting.MustCreateDB(t)
	if err := db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucket([]byte("widgets"))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 10; i++ {
		if err := db.Update(func(tx *gneiss.Tx) error {
			if err := tx.Bucket([]byte("widgets")).Put([]byte("foo"), []byte("bar")); err != nil {
				t.Fatal(err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	if err := db.Update(func(tx *gneiss.Tx) error {
		if p, _ := tx.Page(0); p == nil {
			t.Fatal("expected page")
		} else if p.Type != "meta" {
			t.Fatalf("unexpected page type: %s", p.Type)
		}

		if p, _ := tx.Page(1); p == nil {
			t.Fatal("expected page")
		} else if p.Type != "meta" {
			t.Fatalf("unexpected page type: %s", p.Type)
		}

		if p, _ := tx.Page(2); p == nil {
			t.Fatal("expected page")
		} else if p.Type != "free" {
			t.Fatalf("unexpected page type: %s", p.Type)
		}

		if p, _ := tx.Page(3); p == nil {
			t.Fatal("expected page")
		} else if p.Type != "free" {
			t.Fatalf("unexpected page type: %s", p.Type)
		}

		if p, _ := tx.Page(4); p == nil {
			t.Fatal("expected page")
		} else if p.Type != "leaf" {
			t.Fatalf("unexpected page type: %s", p.Type)
		}

		if p, _ := tx.Page(5); p == nil {
			t.Fatal("expected page")
		} else if p.Type != "freelist" {
			t.Fatalf("unexpected page type: %s", p.Type)
		}

		if p, _ := tx.Page(6); p != nil {
			t.Fatal("unexpected page")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Ensure that DB stats can be subtracted from one another.
func TestDBStats_Sub(t *testing.T) {
	var a, b gneiss.Stats
	a.TxStats.PageCount = 3
	a.FreePageN = 4
	b.TxStats.PageCount = 10
	b.FreePageN = 14
	diff := b.Sub(&a)
	if diff.TxStats.GetPageCount() != 7 {
		t.Fatalf("unexpected TxStats.PageCount: %d", diff.TxStats.GetPageCount())
	}

	// free page stats are copied from the receiver and not subtracted
	if diff.FreePageN != 14 {
		t.Fatalf("unexpected FreePageN: %d", diff.FreePageN)
	}
}

// Ensure two functions can perform updates in a single batch.
func TestDB_Batch(t *testing.T) {
	db := btesting.MustCreateDB(t)

	if err := db.Update(func(tx *gneiss.Tx) error {
		if _, err := tx.CreateBucket([]byte("widgets")); err != nil {
			t.Fatal(err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Iterate over multiple updates in separate goroutines.
	n := 2
	ch := make(chan error, n)
	for i := 0; i < n; i++ {
		go func(i int) {
			ch <- db.Batch(func(tx *gneiss.Tx) error {
				return tx.Bucket([]byte("widgets")).Put(u64tob(uint64(i)), []byte{})
			})
		}(i)
	}

	// Check all responses to make sure there's no error.
	for i := 0; i < n; i++ {
		if err := <-ch; err != nil {
			t.Fatal(err)
		}
	}

	// Ensure data is correct.
	if err := db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket([]byte("widgets"))
		for i := 0; i < n; i++ {
			if v := b.Get(u64tob(uint64(i))); v == nil {
				t.Errorf("key not found: %d", i)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDB_Batch_Panic(t *testing.T) {
	db := btesting.MustCreateDB(t)

	var sentinel int
	var bork = &sentinel
	var problem interface{}
	var err error

	// Execute a function inside a batch that panics.
	func() {
		defer func() {
			if p := recover(); p != nil {
				problem = p
			}
		}()
		err = db.Batch(func(tx *gneiss.Tx) error {
			panic(bork)
		})
	}()

	// Verify there is no error.
	if g, e := err, error(nil); g != e {
		t.Fatalf("wrong error: %v != %v", g, e)
	}
	// Verify the panic was captured.
	if g, e := problem, bork; g != e {
		t.Fatalf("wrong error: %v != %v", g, e)
	}
}

func TestDB_BatchFull(t *testing.T) {
	db := btesting.MustCreateDB(t)
	if err := db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucket([]byte("widgets"))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	const size = 3
	// buffered so we never leak goroutines
	ch := make(chan error, size)
	put := func(i int) {
		ch <- db.Batch(func(tx *gneiss.Tx) error {
			return tx.Bucket([]byte("widgets")).Put(u64tob(uint64(i)), []byte{})
		})
	}

	db.MaxBatchSize = size
	// high enough to never trigger here
	db.MaxBatchDelay = 1 * time.Hour

	go put(1)
	go put(2)

	// Give the batch a chance to exhibit bugs.
	time.Sleep(10 * time.Millisecond)

	// not triggered yet
	select {
	case err := <-ch:
		t.Fatalf("batch triggered too early (err: %v)", err)
	default:
	}

	go put(3)

	// Check all responses to make sure there's no error.
	for i := 0; i < size; i++ {
		if err := <-ch; err != nil {
			t.Fatal(err)
		}
	}

	// Ensure data is correct.
	if err := db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket([]byte("widgets"))
		for i := 1; i <= size; i++ {
			if v := b.Get(u64tob(uint64(i))); v == nil {
				t.Errorf("key not found: %d", i)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDB_BatchTime(t *testing.T) {
	db := btesting.MustCreateDB(t)
	if err := db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucket([]byte("widgets"))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	const size = 1
	// buffered so we never leak goroutines
	ch := make(chan error, size)
	put := func(i int) {
		ch <- db.Batch(func(tx *gneiss.Tx) error {
			return tx.Bucket([]byte("widgets")).Put(u64tob(uint64(i)), []byte{})
		})
	}

	db.MaxBatchSize = 1000
	db.MaxBatchDelay = 0

	go put(1)

	// Batch must trigger by time alone.

	// Check all responses to make sure there's no error.
	for i := 0; i < size; i++ {
		if err := <-ch; err != nil {
			t.Fatal(err)
		}
	}

	// Ensure data is correct.
	if err := db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket([]byte("widgets"))
		for i := 1; i <= size; i++ {
			if v := b.Get(u64tob(uint64(i))); v == nil {
				t.Errorf("key not found: %d", i)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestDB_Batch_GroupCommit_Pin locks R5 T2 S1+S4 opción A (Batch existente +
// WAL-aware): N Batch calls share one grouped Update (same Tx ID), the group
// appends exactly 1 WAL commit record (cero cambio formato), and a runtime
// NoSync toggle governs both files without error or data loss.
func TestDB_Batch_GroupCommit_Pin(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucket([]byte("widgets"))
		return err
	}))

	const size = 3
	db.MaxBatchSize = size
	db.MaxBatchDelay = time.Hour

	walPath := db.Path() + ".wal"
	pageSize := db.Info().PageSize
	countCommitted := func() int {
		records, err := wal.ReadCommitted(walPath, pageSize)
		require.NoError(t, err)
		return len(records)
	}

	runGrouped := func(base uint64) []int {
		ch := make(chan error, size)
		ids := make([]int, size)
		var mu sync.Mutex
		put := func(i int) {
			ch <- db.Batch(func(tx *gneiss.Tx) error {
				mu.Lock()
				ids[i] = tx.ID()
				mu.Unlock()
				return tx.Bucket([]byte("widgets")).Put(u64tob(base+uint64(i)), []byte{})
			})
		}
		for i := 0; i < size-1; i++ {
			go put(i)
		}
		// Let size-1 puts queue in the batch so the last one exercises coalescing.
		time.Sleep(10 * time.Millisecond)
		go put(size - 1)
		for i := 0; i < size; i++ {
			require.NoError(t, <-ch)
		}
		return ids
	}

	before := countCommitted()
	ids := runGrouped(1)
	require.Equal(t, ids[0], ids[1], "grouped batch must share one tx")
	require.Equal(t, ids[0], ids[2], "grouped batch must share one tx")
	require.Equal(t, 1, countCommitted()-before, "one group must append exactly 1 WAL commit record")

	// Runtime NoSync toggle (mutable after Open) governs both files.
	db.NoSync = true
	beforeNoSync := countCommitted()
	idsNoSync := runGrouped(100)
	require.Equal(t, idsNoSync[0], idsNoSync[1])
	require.Equal(t, idsNoSync[0], idsNoSync[2])
	require.Equal(t, 1, countCommitted()-beforeNoSync, "NoSync group must still append exactly 1 WAL commit record")

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket([]byte("widgets"))
		for _, k := range []uint64{1, 2, 3, 100, 101, 102} {
			require.NotNil(t, b.Get(u64tob(k)), "key %d missing", k)
		}
		return nil
	}))
}

// TestDB_BulkPut_ChunksOneTxPerBatch pins T1 S1+S2 (sequential bulk path):
// N pairs with batchSize B commit ceil(N/B) transactions, so one BulkPut
// pays 1 WAL commit record per batch instead of 1 per pair (S2 cause:
// 1 Update = 1 Tx = spill + double data+WAL write + 2 fsyncs).
func TestDB_BulkPut_ChunksOneTxPerBatch(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))

	const pairCount = 10
	const batchSize = 3
	pairs := make([]gneiss.BulkPair, pairCount)
	for i := range pairs {
		pairs[i] = gneiss.BulkPair{Key: u64tob(uint64(i)), Value: []byte(fmt.Sprintf("value-%d", i))}
	}

	walPath := db.Path() + ".wal"
	pageSize := db.Info().PageSize
	countCommitted := func() int {
		records, readError := wal.ReadCommitted(walPath, pageSize)
		require.NoError(t, readError)
		return len(records)
	}

	before := countCommitted()
	report, bulkError := db.BulkPut([]byte("widgets"), pairs, batchSize)
	require.NoError(t, bulkError)
	require.Equal(t, 4, report.CommittedBatches, "10 pairs at batchSize 3 must commit 4 batches")
	require.Equal(t, pairCount, report.CommittedKeys)
	require.Equal(t, 4, countCommitted()-before, "one BulkPut must append exactly 1 WAL commit record per batch")

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bucket := tx.Bucket([]byte("widgets"))
		require.NotNil(t, bucket)
		for i := 0; i < pairCount; i++ {
			require.Equal(t, []byte(fmt.Sprintf("value-%d", i)), bucket.Get(u64tob(uint64(i))), "key %d missing or wrong", i)
		}
		return nil
	}))
}

// TestDB_BulkPut_FailClosed pins T1 S2 fail-closed semantics: a Put
// failure rolls back its own batch, aborts the load, and reports the
// durable prefix. Earlier batches stay committed, the failing batch
// leaves no partial keys, and later pairs are never attempted.
func TestDB_BulkPut_FailClosed(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))

	// Batch layout at batchSize 2: [good,good] [blank,good] [good,good].
	// The blank key fails batch 1; batch 2 must never run.
	pairs := []gneiss.BulkPair{
		{Key: u64tob(1), Value: []byte("one")},
		{Key: u64tob(2), Value: []byte("two")},
		{Key: []byte{}, Value: []byte("blank-key-fails")},
		{Key: u64tob(4), Value: []byte("four")},
		{Key: u64tob(5), Value: []byte("five")},
		{Key: u64tob(6), Value: []byte("six")},
	}

	report, bulkError := db.BulkPut([]byte("widgets"), pairs, 2)
	require.Error(t, bulkError)
	require.ErrorIs(t, bulkError, berrors.ErrKeyRequired)
	require.Equal(t, 1, report.CommittedBatches, "only the first batch is durable")
	require.Equal(t, 2, report.CommittedKeys)

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bucket := tx.Bucket([]byte("widgets"))
		require.NotNil(t, bucket)
		require.Equal(t, []byte("one"), bucket.Get(u64tob(1)))
		require.Equal(t, []byte("two"), bucket.Get(u64tob(2)))
		require.Nil(t, bucket.Get(u64tob(4)), "failing batch must roll back its own good key")
		require.Nil(t, bucket.Get(u64tob(5)), "pairs after the failure must never be attempted")
		require.Nil(t, bucket.Get(u64tob(6)), "pairs after the failure must never be attempted")
		return nil
	}))
}

// TestDB_BulkPut_MissingBucket pins T1 fail-closed entry guard: an
// unknown bucket aborts before writing anything and commits zero batches.
func TestDB_BulkPut_MissingBucket(t *testing.T) {
	db := btesting.MustCreateDB(t)

	pairs := []gneiss.BulkPair{{Key: u64tob(1), Value: []byte("one")}}
	report, bulkError := db.BulkPut([]byte("no-such-bucket"), pairs, 10)
	require.ErrorIs(t, bulkError, berrors.ErrBucketNotFound)
	require.Equal(t, gneiss.BulkReport{}, report)
}

// TestDB_BulkPut_StatsObservable pins T1 S1+S4 observability: committed
// batches and keys accumulate in DB.Stats and diff cleanly through Sub,
// so a loader can prove the amortization instead of assuming it.
func TestDB_BulkPut_StatsObservable(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))

	before := db.Stats()
	pairs := []gneiss.BulkPair{
		{Key: u64tob(1), Value: []byte("one")},
		{Key: u64tob(2), Value: []byte("two")},
		{Key: u64tob(3), Value: []byte("three")},
	}
	report, bulkError := db.BulkPut([]byte("widgets"), pairs, 2)
	require.NoError(t, bulkError)
	require.Equal(t, 2, report.CommittedBatches)
	require.Equal(t, 3, report.CommittedKeys)

	diff := db.Stats()
	delta := diff.Sub(&before)
	require.Equal(t, 2, delta.BulkPutBatches, "stats must observe the 2 committed batches")
	require.Equal(t, 3, delta.BulkPutKeys, "stats must observe the 3 committed keys")
}

// TestDB_BulkPut_DurabilityDefault pins T1 S3: BulkPut changes nothing
// about durability. NoSync stays as the caller left it, and committed
// batches survive close/reopen like any Update commit (NoSync behavior
// itself is T4, explicitly out of scope here).
func TestDB_BulkPut_DurabilityDefault(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))

	require.False(t, db.NoSync, "precondition: default run has sync enabled")
	pairs := []gneiss.BulkPair{
		{Key: u64tob(1), Value: []byte("one")},
		{Key: u64tob(2), Value: []byte("two")},
		{Key: u64tob(3), Value: []byte("three")},
	}
	report, bulkError := db.BulkPut([]byte("widgets"), pairs, 2)
	require.NoError(t, bulkError)
	require.Equal(t, 2, report.CommittedBatches)
	require.False(t, db.NoSync, "BulkPut must not flip the NoSync durability knob")

	db.MustClose()
	db.MustReopen()
	require.False(t, db.NoSync)
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bucket := tx.Bucket([]byte("widgets"))
		require.NotNil(t, bucket)
		require.Equal(t, []byte("one"), bucket.Get(u64tob(1)))
		require.Equal(t, []byte("two"), bucket.Get(u64tob(2)))
		require.Equal(t, []byte("three"), bucket.Get(u64tob(3)))
		return nil
	}))
}

// TestDBUnmap verifes that `dataref`, `data` and `datasz` must be reset
// to zero values respectively after unmapping the db.
func TestDBUnmap(t *testing.T) {
	db := btesting.MustCreateDB(t)

	require.NoError(t, db.DB.Close())

	// ValueOf the pointer and Elem into the struct: an addressable
	// reflection view of the real DB, with no struct copy (vet copylocks
	// clean on every platform).
	v := reflect.ValueOf(db.DB).Elem()
	dataref := v.FieldByName("dataref")
	data := v.FieldByName("data")
	datasz := v.FieldByName("datasz")
	assert.True(t, dataref.IsNil())
	assert.True(t, data.IsNil())
	assert.True(t, datasz.IsZero())

	// Set db.DB to nil to prevent MustCheck from panicking.
	db.DB = nil
}

// Convenience function for inserting a bunch of keys with values of a specific size (in bytes)
func fillDBWithKeys(db *btesting.DB, numKeys, valueSize int) error {
	return db.Fill([]byte("data"), 1, numKeys,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, valueSize) },
	)
}

// Creates a new database size, forces a specific allocation size jump, and fills it with the number of keys specified
func createFilledDB(t testing.TB, o *gneiss.Options, allocSize int, numKeys int) *btesting.DB {
	// Open a data file.
	db := btesting.MustCreateDBWithOption(t, o)
	db.AllocSize = allocSize

	// Insert a reasonable amount of data below the max size.
	err := db.Fill([]byte("data"), 1, numKeys,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 1000) },
	)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

// Ensure that a database cannot exceed its maximum size
// https://github.com/etcd-io/bbolt/issues/928
func TestDB_MaxSizeNotExceeded(t *testing.T) {
	testCases := []struct {
		name    string
		options gneiss.Options
	}{
		{
			name: "Standard case",
			options: gneiss.Options{
				MaxSize:  5 * 1024 * 1024, // 5 MiB
				PageSize: 4096,
			},
		},
		{
			name: "NoGrowSync",
			options: gneiss.Options{
				MaxSize:    5 * 1024 * 1024, // 5 MiB
				PageSize:   4096,
				NoGrowSync: true,
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			db := createFilledDB(t,
				&testCase.options,
				4*1024*1024, // adjust allocation jumps to 4 MiB
				2000,
			)

			path := db.Path()

			// The data file should be 4 MiB now (expanded once from zero).
			// It should have space for roughly one more entry with value size 100kB before trying to grow
			// This next insert should be too big
			err := fillDBWithKeys(db, 2, 100000)
			assert.ErrorIs(t, err, berrors.ErrMaxSizeReached)

			newSz := fileSize(path)
			require.Greater(t, newSz, int64(0), "unexpected new file size: %d", newSz)
			assert.LessOrEqual(t, newSz, int64(db.MaxSize), "The size of the data file should not exceed db.MaxSize")

			// Now try another write that shouldn't increase the max size
			err = fillDBWithKeys(db, 1, 1)
			assert.NoError(t, err, "Adding an entry after a failed, oversized write should not error")

			err = db.Close()
			require.NoError(t, err, "Closing the re-opened database should succeed")
		})
	}
}

// Ensure that opening a database that is beyond the maximum size succeeds
// The maximum size should only apply to growing the data file
// https://github.com/etcd-io/bbolt/issues/928
func TestDB_MaxSizeExceededCanOpen(t *testing.T) {
	// Open a data file.
	db := createFilledDB(t, nil, 4*1024*1024, 2000) // adjust allocation jumps to 4 MiB, fill with 2000, 1KB keys
	path := db.Path()

	// Insert a reasonable amount of data below the max size.
	err := fillDBWithKeys(db, 2000, 1000)
	require.NoError(t, err, "fillDbWithKeys should succeed")

	err = db.Close()
	require.NoError(t, err, "Close should succeed")

	// The data file should be 4 MiB now (expanded once from zero).
	minimumSizeForTest := int64(1024 * 1024)
	newSz := fileSize(path)
	require.GreaterOrEqual(t, newSz, minimumSizeForTest, "unexpected new file size: %d. Expected at least %d", newSz, minimumSizeForTest)

	// Now try to re-open the database with an extremely small max size
	t.Logf("Reopening bbolt DB at: %s", path)
	db, err = btesting.OpenDBWithOption(t, path, &gneiss.Options{
		MaxSize: 1,
	})
	assert.NoError(t, err, "Should be able to open database bigger than MaxSize")

	err = db.Close()
	require.NoError(t, err, "Closing the re-opened database should succeed")
}

// Ensure that opening a database that is beyond the maximum size succeeds,
// even when InitialMmapSize is above the limit (mmaps should not affect file size)
// https://github.com/etcd-io/bbolt/issues/928
func TestDB_MaxSizeExceededCanOpenWithHighMmap(t *testing.T) {
	// Open a data file.
	db := createFilledDB(t, nil, 4*1024*1024, 2000) // adjust allocation jumps to 4 MiB, fill with 2000 1KB entries
	path := db.Path()

	err := db.Close()
	require.NoError(t, err, "Close should succeed")

	// The data file should be 4 MiB now (expanded once from zero).
	minimumSizeForTest := int64(1024 * 1024)
	newSz := fileSize(path)
	require.GreaterOrEqual(t, newSz, minimumSizeForTest, "unexpected new file size: %d. Expected at least %d", newSz, minimumSizeForTest)

	// Now try to re-open the database with an extremely small max size
	t.Logf("Reopening bbolt DB at: %s", path)
	db, err = btesting.OpenDBWithOption(t, path, &gneiss.Options{
		MaxSize:         1,
		InitialMmapSize: int(minimumSizeForTest) * 2,
	})
	assert.NoError(t, err, "Should be able to open database bigger than MaxSize when InitialMmapSize set high")

	err = db.Close()
	require.NoError(t, err, "Closing the re-opened database should succeed")
}

// Ensure that on Windows, mmap never expands the file speculatively via
// InitialMmapSize, and that the database remains fully usable after such an
// open. https://github.com/etcd-io/bbolt/issues/928
func TestDB_MaxSizeExceededDoesNotGrow(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("windows-only: the MaxSize growth regression of issue #928 lives in the Windows mmap accounting")
	}

	// Build a filled database to use as the base for all sub-tests.
	// 4 MiB allocation jumps, 2000 × 1 KB entries → file lands at ~4 MiB.
	base := createFilledDB(t, nil, 4*1024*1024, 2000)
	basePath := base.Path()
	require.NoError(t, base.Close())

	baseSize := fileSize(basePath)
	require.Greater(t, baseSize, int64(1024*1024), "base DB too small for test: %d", baseSize)

	// copyDB snapshots the base file into a fresh temp path so each sub-test
	// gets an independent copy.
	copyDB := func(t *testing.T) string {
		t.Helper()
		data, err := os.ReadFile(basePath)
		require.NoError(t, err)
		dst := filepath.Join(t.TempDir(), "db")
		require.NoError(t, os.WriteFile(dst, data, 0600))
		return dst
	}

	testCases := []struct {
		name            string
		initialMmapSize int // 0 means unset
		maxSize         int // 0 means unset
		// expected file size after re-open (0 means "same as baseSize")
		wantSize    int64
		wantOpenErr error
	}{
		{
			// On Windows, mmap expands the file to the mapped size immediately.
			// When InitialMmapSize > MaxSize, the mmap call itself would grow the
			// file past MaxSize, so Open is rejected with ErrMaxSizeReached rather
			// than silently exceeding the limit.
			name:            "InitialMmapSize larger than file does not grow",
			initialMmapSize: int(baseSize) * 2,
			maxSize:         1,
			wantSize:        baseSize,
			wantOpenErr:     berrors.ErrMaxSizeReached,
		},
		{
			name:            "InitialMmapSize equal to file size does not grow",
			initialMmapSize: int(baseSize),
			maxSize:         1,
			wantSize:        baseSize,
		},
		{
			name:            "InitialMmapSize smaller than file size does not shrink",
			initialMmapSize: int(baseSize) / 2,
			maxSize:         1,
			wantSize:        baseSize,
		},
		{
			name:            "no InitialMmapSize does not grow",
			initialMmapSize: 0,
			maxSize:         1,
			wantSize:        baseSize,
		},
		{
			name:            "no MaxSize with high InitialMmapSize grows to InitialMmapSize",
			initialMmapSize: int(baseSize) * 2,
			maxSize:         0,
			wantSize:        baseSize * 2,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			path := copyDB(t)

			opts := &gneiss.Options{InitialMmapSize: tc.initialMmapSize, MaxSize: tc.maxSize}

			db, err := btesting.OpenDBWithOption(t, path, opts)
			if tc.wantOpenErr != nil {
				require.ErrorIs(t, err, tc.wantOpenErr, "open should fail with expected error")
			} else {
				require.NoError(t, err, "open should succeed")
				db.MustClose()
			}

			got := fileSize(path)
			assert.Equal(t, tc.wantSize, got, "unexpected file size after re-open")
		})
	}
}

func TestDB_WindowsMMapReadsAndWritesWithMaxSize(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("windows-only: exercises reads and writes over a mapping opened at MaxSize, a Windows mmap path")
	}

	base := createFilledDB(t, nil, 4*1024*1024, 2000)
	basePath := base.Path()
	require.NoError(t, base.Close())
	baseSize := fileSize(basePath)

	copyDB := func(t *testing.T) string {
		t.Helper()
		data, err := os.ReadFile(basePath)
		require.NoError(t, err)
		dst := filepath.Join(t.TempDir(), "db")
		require.NoError(t, os.WriteFile(dst, data, 0600))
		return dst
	}

	testCases := []struct {
		name            string
		initialMMapSize int
		maxSize         int
		op              func(db *btesting.DB) error
		wantOpErr       error
	}{
		{
			name:            "reads succeed after open with InitialMMapSize equal to file size",
			initialMMapSize: int(baseSize),
			maxSize:         1,
			op: func(db *btesting.DB) error {
				return db.View(func(tx *gneiss.Tx) error {
					b := tx.Bucket([]byte("data"))
					require.NotNil(t, b, "bucket 'data' must exist")
					require.NotNil(t, b.Get([]byte("0001")), "key 0001 must be readable")
					return nil
				})
			},
		},
		{
			name:            "small writes succeed after open with high InitialMMapSize",
			initialMMapSize: int(baseSize) * 2,
			maxSize:         int(baseSize) * 4,
			op: func(db *btesting.DB) error {
				return fillDBWithKeys(db, 1, 1)
			},
		},
		{
			name:            "oversized writes return ErrMaxSizeReached",
			initialMMapSize: int(baseSize) / 2,
			maxSize:         int(baseSize),
			op: func(db *btesting.DB) error {
				return fillDBWithKeys(db, 2, 100000)
			},
			wantOpErr: berrors.ErrMaxSizeReached,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			path := copyDB(t)
			db, err := btesting.OpenDBWithOption(t, path, &gneiss.Options{
				MaxSize:         tc.maxSize,
				InitialMmapSize: tc.initialMMapSize,
			})
			require.NoError(t, err)
			defer db.MustClose()

			opErr := tc.op(db)
			if tc.wantOpErr != nil {
				require.ErrorIs(t, opErr, tc.wantOpErr)
			} else {
				require.NoError(t, opErr)
			}
		})
	}
}

func TestDB_MaxSizeWithHighInitialMMapDoesNotGrowOnWrite(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("skipped on Windows: Windows alloc-size accounting may let the file exceed MaxSize on write (see mmap accounting in db.go), so the no-grow invariant is Unix-only here")
	}

	maxSize := 64 * 1024 * 1024
	initialMMapSize := maxSize * 2
	valueSize := 50 * 1024 * 1024

	dbPath := filepath.Join(t.TempDir(), "db")
	db, err := gneiss.Open(dbPath, 0600, &gneiss.Options{
		MaxSize:         maxSize,
		InitialMmapSize: initialMMapSize,
	})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, db.Close())
	}()

	value := bytes.Repeat([]byte("v"), valueSize)
	err = db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucket([]byte("data"))
		if err != nil {
			return err
		}
		return b.Put([]byte("large-value"), value)
	})
	assert.ErrorIs(t, err, berrors.ErrMaxSizeReached)

	newSz := fileSize(dbPath)
	assert.Greater(t, newSz, int64(0), "unexpected new file size: %d", newSz)
	assert.LessOrEqual(t, newSz, int64(maxSize), "The size of the data file should not exceed MaxSize")
}

func TestDB_HugeValue(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "db")
	db, err := gneiss.Open(dbPath, 0600, nil)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, db.Close())
	}()

	maxSize := 0xFFFFFFF + 1
	// On 32 bit systems, the MaxAllocSize is 0xFFFFFFF (268435455,
	// roughly 256MB), and the test will fail for sure, so we reduce
	// the maxSize by half in such case.
	if maxSize > common.MaxAllocSize {
		maxSize = maxSize / 2
	}
	data := make([]byte, maxSize)

	_ = db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("data"))
		require.NoError(t, err)

		err = b.Put([]byte("key"), data)
		require.NoError(t, err)

		return nil
	})
}

func ExampleDB_Update() {
	// Open the database.
	db, err := gneiss.Open(tempfile(), 0600, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer os.Remove(db.Path())

	// Execute several commands within a read-write transaction.
	if err := db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucket([]byte("widgets"))
		if err != nil {
			return err
		}
		if err := b.Put([]byte("foo"), []byte("bar")); err != nil {
			return err
		}
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	// Read the value back from a separate read-only transaction.
	if err := db.View(func(tx *gneiss.Tx) error {
		value := tx.Bucket([]byte("widgets")).Get([]byte("foo"))
		fmt.Printf("The value of 'foo' is: %s\n", value)
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	// Close database to release the file lock.
	if err := db.Close(); err != nil {
		log.Fatal(err)
	}

	// Output:
	// The value of 'foo' is: bar
}

func ExampleDB_View() {
	// Open the database.
	db, err := gneiss.Open(tempfile(), 0600, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer os.Remove(db.Path())

	// Insert data into a bucket.
	if err := db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucket([]byte("people"))
		if err != nil {
			return err
		}
		if err := b.Put([]byte("john"), []byte("doe")); err != nil {
			return err
		}
		if err := b.Put([]byte("susy"), []byte("que")); err != nil {
			return err
		}
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	// Access data from within a read-only transactional block.
	if err := db.View(func(tx *gneiss.Tx) error {
		v := tx.Bucket([]byte("people")).Get([]byte("john"))
		fmt.Printf("John's last name is %s.\n", v)
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	// Close database to release the file lock.
	if err := db.Close(); err != nil {
		log.Fatal(err)
	}

	// Output:
	// John's last name is doe.
}

func ExampleDB_Begin() {
	// Open the database.
	db, err := gneiss.Open(tempfile(), 0600, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer os.Remove(db.Path())

	// Create a bucket using a read-write transaction.
	if err = db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucket([]byte("widgets"))
		return err
	}); err != nil {
		log.Fatal(err)
	}

	// Create several keys in a transaction.
	tx, err := db.Begin(true)
	if err != nil {
		log.Fatal(err)
	}
	b := tx.Bucket([]byte("widgets"))
	if err = b.Put([]byte("john"), []byte("blue")); err != nil {
		log.Fatal(err)
	}
	if err = b.Put([]byte("abby"), []byte("red")); err != nil {
		log.Fatal(err)
	}
	if err = b.Put([]byte("zephyr"), []byte("purple")); err != nil {
		log.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		log.Fatal(err)
	}

	// Iterate over the values in sorted key order.
	tx, err = db.Begin(false)
	if err != nil {
		log.Fatal(err)
	}
	c := tx.Bucket([]byte("widgets")).Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		fmt.Printf("%s likes %s\n", k, v)
	}

	if err = tx.Rollback(); err != nil {
		log.Fatal(err)
	}

	if err = db.Close(); err != nil {
		log.Fatal(err)
	}

	// Output:
	// abby likes red
	// john likes blue
	// zephyr likes purple
}

func BenchmarkDBBatchAutomatic(b *testing.B) {
	db := btesting.MustCreateDB(b)

	if err := db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucket([]byte("bench"))
		return err
	}); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := make(chan struct{})
		var wg sync.WaitGroup

		for round := 0; round < 1000; round++ {
			wg.Add(1)

			go func(id uint32) {
				defer wg.Done()
				<-start

				h := fnv.New32a()
				buf := make([]byte, 4)
				binary.LittleEndian.PutUint32(buf, id)
				_, _ = h.Write(buf[:])
				k := h.Sum(nil)
				insert := func(tx *gneiss.Tx) error {
					b := tx.Bucket([]byte("bench"))
					return b.Put(k, []byte("filler"))
				}
				if err := db.Batch(insert); err != nil {
					b.Error(err)
					return
				}
			}(uint32(round))
		}
		close(start)
		wg.Wait()
	}

	b.StopTimer()
	validateBatchBench(b, db)
}

func BenchmarkDBBatchSingle(b *testing.B) {
	db := btesting.MustCreateDB(b)
	if err := db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucket([]byte("bench"))
		return err
	}); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := make(chan struct{})
		var wg sync.WaitGroup

		for round := 0; round < 1000; round++ {
			wg.Add(1)
			go func(id uint32) {
				defer wg.Done()
				<-start

				h := fnv.New32a()
				buf := make([]byte, 4)
				binary.LittleEndian.PutUint32(buf, id)
				_, _ = h.Write(buf[:])
				k := h.Sum(nil)
				insert := func(tx *gneiss.Tx) error {
					b := tx.Bucket([]byte("bench"))
					return b.Put(k, []byte("filler"))
				}
				if err := db.Update(insert); err != nil {
					b.Error(err)
					return
				}
			}(uint32(round))
		}
		close(start)
		wg.Wait()
	}

	b.StopTimer()
	validateBatchBench(b, db)
}

func BenchmarkDBBatchManual10x100(b *testing.B) {
	db := btesting.MustCreateDB(b)
	if err := db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucket([]byte("bench"))
		return err
	}); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := make(chan struct{})
		var wg sync.WaitGroup
		errCh := make(chan error, 10)

		for major := 0; major < 10; major++ {
			wg.Add(1)
			go func(id uint32) {
				defer wg.Done()
				<-start

				insert100 := func(tx *gneiss.Tx) error {
					h := fnv.New32a()
					buf := make([]byte, 4)
					for minor := uint32(0); minor < 100; minor++ {
						binary.LittleEndian.PutUint32(buf, uint32(id*100+minor))
						h.Reset()
						_, _ = h.Write(buf[:])
						k := h.Sum(nil)
						b := tx.Bucket([]byte("bench"))
						if err := b.Put(k, []byte("filler")); err != nil {
							return err
						}
					}
					return nil
				}
				err := db.Update(insert100)
				errCh <- err
			}(uint32(major))
		}
		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			if err != nil {
				b.Fatal(err)
			}
		}
	}

	b.StopTimer()
	validateBatchBench(b, db)
}

func validateBatchBench(b *testing.B, db *btesting.DB) {
	var rollback = errors.New("sentinel error to cause rollback")
	validate := func(tx *gneiss.Tx) error {
		bucket := tx.Bucket([]byte("bench"))
		h := fnv.New32a()
		buf := make([]byte, 4)
		for id := uint32(0); id < 1000; id++ {
			binary.LittleEndian.PutUint32(buf, id)
			h.Reset()
			_, _ = h.Write(buf[:])
			k := h.Sum(nil)
			v := bucket.Get(k)
			if v == nil {
				b.Errorf("not found id=%d key=%x", id, k)
				continue
			}
			if g, e := v, []byte("filler"); !bytes.Equal(g, e) {
				b.Errorf("bad value for id=%d key=%x: %s != %q", id, k, g, e)
			}
			if err := bucket.Delete(k); err != nil {
				return err
			}
		}
		// should be empty now
		c := bucket.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			b.Errorf("unexpected key: %x = %q", k, v)
		}
		return rollback
	}
	if err := db.Update(validate); err != nil && err != rollback {
		b.Error(err)
	}
}

// tempfile returns a temporary file path.
func tempfile() string {
	f, err := os.CreateTemp("", "bolt-")
	if err != nil {
		panic(err)
	}
	if err := f.Close(); err != nil {
		panic(err)
	}
	if err := os.Remove(f.Name()); err != nil {
		panic(err)
	}
	return f.Name()
}

func trunc(b []byte, length int) []byte {
	if length < len(b) {
		return b[:length]
	}
	return b
}

func fileSize(path string) int64 {
	fi, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return fi.Size()
}

// u64tob converts a uint64 into an 8-byte slice.
func u64tob(v uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, v)
	return b
}

// TestDB_BulkPut_EmptyNoOp pins T1 S1 no-op guard: an empty pairs slice is a
// no-op returning a zero report and nil error, committing zero batches,
// observing zero stats, and appending zero WAL commit records.
func TestDB_BulkPut_EmptyNoOp(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))

	walPath := db.Path() + ".wal"
	pageSize := db.Info().PageSize
	countCommitted := func() int {
		records, readError := wal.ReadCommitted(walPath, pageSize)
		require.NoError(t, readError)
		return len(records)
	}

	beforeWAL := countCommitted()
	beforeStats := db.Stats()

	report, bulkError := db.BulkPut([]byte("widgets"), nil, 10)
	require.NoError(t, bulkError)
	require.Equal(t, gneiss.BulkReport{}, report)
	require.Equal(t, beforeWAL, countCommitted(), "empty BulkPut must append zero WAL commit records")

	afterStats := db.Stats()
	delta := afterStats.Sub(&beforeStats)
	require.Equal(t, 0, delta.BulkPutBatches, "empty BulkPut must observe zero batches")
	require.Equal(t, 0, delta.BulkPutKeys, "empty BulkPut must observe zero keys")

	reportEmpty, emptyError := db.BulkPut([]byte("widgets"), []gneiss.BulkPair{}, 10)
	require.NoError(t, emptyError)
	require.Equal(t, gneiss.BulkReport{}, reportEmpty)
	require.Equal(t, beforeWAL, countCommitted(), "empty slice BulkPut must append zero WAL commit records")
}

// TestDB_BulkPut_DefaultSize pins T1 S1+S4 default batching: a non-positive
// batchSize selects common.DefaultBulkBatchSize, so a small load commits a
// single batch instead of one transaction per pair.
func TestDB_BulkPut_DefaultSize(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))

	require.Equal(t, 500, common.DefaultBulkBatchSize, "default bulk batch size guard")
	require.Greater(t, common.DefaultBulkBatchSize, 3, "precondition: default must exceed probe load")

	pairs := []gneiss.BulkPair{
		{Key: u64tob(1), Value: []byte("one")},
		{Key: u64tob(2), Value: []byte("two")},
		{Key: u64tob(3), Value: []byte("three")},
	}
	report, bulkError := db.BulkPut([]byte("widgets"), pairs, 0)
	require.NoError(t, bulkError)
	require.Equal(t, 1, report.CommittedBatches, "3 pairs with default batch size must commit 1 batch")
	require.Equal(t, 3, report.CommittedKeys)

	next := []gneiss.BulkPair{
		{Key: u64tob(11), Value: []byte("eleven")},
		{Key: u64tob(12), Value: []byte("twelve")},
	}
	reportNeg, negError := db.BulkPut([]byte("widgets"), next, -1)
	require.NoError(t, negError)
	require.Equal(t, 1, reportNeg.CommittedBatches, "negative batch size must also select the default")
	require.Equal(t, 2, reportNeg.CommittedKeys)

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bucket := tx.Bucket([]byte("widgets"))
		require.NotNil(t, bucket)
		require.Equal(t, []byte("one"), bucket.Get(u64tob(1)))
		require.Equal(t, []byte("two"), bucket.Get(u64tob(2)))
		require.Equal(t, []byte("three"), bucket.Get(u64tob(3)))
		require.Equal(t, []byte("eleven"), bucket.Get(u64tob(11)))
		require.Equal(t, []byte("twelve"), bucket.Get(u64tob(12)))
		return nil
	}))
}

// TestDB_BulkPut_StatsZeroBase pins T1 S1+S4 zero base: a fresh DB observes
// zero bulk counters and diffing identical snapshots through Sub yields zero,
// so the first loader delta is measured from a clean base.
func TestDB_BulkPut_StatsZeroBase(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))

	base := db.Stats()
	require.Equal(t, 0, base.BulkPutBatches, "fresh DB must report zero bulk batches")
	require.Equal(t, 0, base.BulkPutKeys, "fresh DB must report zero bulk keys")

	snap := db.Stats()
	delta := snap.Sub(&base)
	require.Equal(t, 0, delta.BulkPutBatches, "identical snapshot must diff to zero batches")
	require.Equal(t, 0, delta.BulkPutKeys, "identical snapshot must diff to zero keys")
}

// TestDB_MaxReleaseBatch_Respected: Options.MaxReleaseBatch is opt-in tuning
// against file growth. A positive value is honored verbatim (smaller and
// larger than the default drain at different rates); zero selects the
// preserved default of 64. Durability is untouched: the sync flags stay as
// the caller left them; this knob changes none of them.
func TestDB_MaxReleaseBatch_Respected(t *testing.T) {
	smaller := btesting.MustCreateDBWithOption(t, &gneiss.Options{MaxReleaseBatch: 8})
	require.Equal(t, 8, smaller.MaxReleaseBatch, "smaller MaxReleaseBatch must be respected")

	larger := btesting.MustCreateDBWithOption(t, &gneiss.Options{MaxReleaseBatch: 128})
	require.Equal(t, 128, larger.MaxReleaseBatch, "larger MaxReleaseBatch must be respected")

	def := btesting.MustCreateDBWithOption(t, &gneiss.Options{})
	require.Equal(t, 64, def.MaxReleaseBatch, "zero MaxReleaseBatch must preserve the default 64")
}

// TestDB_AllocSize_Wiring: Options.AllocSize is opt-in growth-chunk tuning.
// A positive value is honored verbatim; zero selects the preserved 16MiB
// default. Durability is untouched: this knob changes none of the sync flags.
func TestDB_AllocSize_Wiring(t *testing.T) {
	const custom = 4 * 1024 * 1024
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{AllocSize: custom})
	require.Equal(t, custom, db.AllocSize, "custom AllocSize must be respected")

	defDB := btesting.MustCreateDBWithOption(t, &gneiss.Options{})
	require.Equal(t, common.DefaultAllocSize, defDB.AllocSize, "zero AllocSize must select DefaultAllocSize")
	require.Equal(t, 16*1024*1024, defDB.AllocSize, "default AllocSize preserved at 16MiB")
}

// TestDB_AllocSize_NegativeSelectsDefault pins R3-002 (T5 S1+S3): a negative
// Options.AllocSize takes the same branch as zero and selects
// DefaultAllocSize. The effective value is pinned at the public boundary
// (exported DB.AllocSize, same level as TestDB_AllocSize_Wiring) on every
// platform, plus behaviorally where the platform lets the chunk decide:
// under a MaxSize cap the default 16MiB chunk overshoots the growth
// accounting (ErrMaxSizeReached) while a 256KiB chunk fits the same commit.
// The behavioral leg runs only off-Windows: on Windows grow skips Truncate
// and the MaxSize path uses nextMmapSize verbatim, so the chunk has no
// file/error effect by construction (verified: all three legs trip-or-pass
// identically there). The small-chunk leg must succeed, proving the probe
// discriminates the chunk path; without it the equality would be vacuous.
func TestDB_AllocSize_NegativeSelectsDefault(t *testing.T) {
	negDB := btesting.MustCreateDBWithOption(t, &gneiss.Options{AllocSize: -1})
	require.Equal(t, common.DefaultAllocSize, negDB.AllocSize, "negative AllocSize must select DefaultAllocSize")

	if runtime.GOOS == "windows" {
		t.Skip("growth chunk has no file/error effect on Windows by construction (no Truncate; MaxSize path uses nextMmapSize verbatim)")
	}

	const (
		capSize      = 3 * 1024 * 1024
		smallChunk   = 256 * 1024
		bigValueSize = 2 * 1024 * 1024
	)
	bigValue := make([]byte, bigValueSize)
	putBig := func(db *btesting.DB) error {
		return db.Update(func(tx *gneiss.Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte("data"))
			if err != nil {
				return err
			}
			return b.Put([]byte("big"), bigValue)
		})
	}

	defDB := btesting.MustCreateDBWithOption(t, &gneiss.Options{MaxSize: capSize})
	defErr := putBig(defDB)
	require.ErrorIs(t, defErr, berrors.ErrMaxSizeReached, "default chunk must overshoot the cap (probe calibration)")

	negCapDB := btesting.MustCreateDBWithOption(t, &gneiss.Options{AllocSize: -1, MaxSize: capSize})
	negErr := putBig(negCapDB)
	require.ErrorIs(t, negErr, berrors.ErrMaxSizeReached, "negative AllocSize must behave like the default (DefaultAllocSize)")

	smallDB := btesting.MustCreateDBWithOption(t, &gneiss.Options{AllocSize: smallChunk, MaxSize: capSize})
	smallErr := putBig(smallDB)
	require.NoError(t, smallErr, "small chunk must fit under the same cap (probe must discriminate the chunk path)")
}

// TestDB_CheckpointIfNeeded_ThresholdAndGuard: the explicit CheckpointIfNeeded
// helper checkpoints only when the WAL size reaches the caller threshold,
// runs outside the hot path (commits never auto-truncate), and fails closed
// while a write transaction is active.
func TestDB_CheckpointIfNeeded_ThresholdAndGuard(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("widgets")).Put([]byte("k"), []byte("v"))
	}))

	// Hot path never auto-checkpoints: the WAL still holds commit records.
	walInfo, statError := os.Stat(db.Path() + ".wal")
	require.NoError(t, statError)
	require.Greater(t, walInfo.Size(), int64(0), "hot path must not auto-checkpoint")

	ran, checkpointError := db.CheckpointIfNeeded(0)
	require.NoError(t, checkpointError)
	require.True(t, ran, "threshold 0 must trigger a checkpoint")

	ran, checkpointError = db.CheckpointIfNeeded(1 << 62)
	require.NoError(t, checkpointError)
	require.False(t, ran, "unreachable threshold must skip the checkpoint")

	tx, beginError := db.Begin(true)
	require.NoError(t, beginError)
	ran, checkpointError = db.CheckpointIfNeeded(0)
	require.Error(t, checkpointError, "active writer must fail closed")
	require.False(t, ran, "failed checkpoint must report did-not-run")
	require.NoError(t, tx.Rollback())
}

// TestDB_CheckpointIfNeeded_NilWAL: the nil-WAL fail-closed branch. A
// read-only handle never opens the WAL sidecar, so even threshold 0 — which
// always triggers on a WAL handle — must report did-not-run with a nil
// error, matching CheckpointWAL.
func TestDB_CheckpointIfNeeded_NilWAL(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))
	path := db.Path()
	require.NoError(t, db.Close())

	ro, openError := gneiss.Open(path, 0600, &gneiss.Options{ReadOnly: true})
	require.NoError(t, openError)
	t.Cleanup(func() { require.NoError(t, ro.Close()) })

	ran, checkpointError := ro.CheckpointIfNeeded(0)
	require.NoError(t, checkpointError)
	require.False(t, ran, "nil WAL must report did-not-run with nil error")
}

// TestDB_CheckpointIfNeeded_RacingReaderWaits pins R3-001 (T5 S1+S3+S4):
// the active-writer check and the truncate must run under one exclusion
// with no window between them. A racing access that starts while
// CheckpointIfNeeded is inside its truncate must never run concurrently
// with it: it either fails closed or waits until the checkpoint
// finishes.
//
// The pin races a reader, not a writer, on purpose. A racing writer
// self-serializes on the WAL writer mutex (beginRWTx blocks in
// MarkSafeUpTo until the in-flight Truncate releases it), so
// writer-vs-truncate concurrency is not observable black-box. A racing
// reader, instead, takes only metalock: on the pre-fix code metalock is
// free during the truncate, so the reader runs concurrently with it
// (RED); with the exclusion the reader waits until the checkpoint
// finishes (GREEN). The writer fail-closed half stays pinned by the
// single-threaded guard tests.
//
// Placement inside the window is deterministic: the test grows a WAL
// whose kept tip is large enough that Truncate keeps its tmp sidecar for
// milliseconds, polls for that sidecar (which exists only mid-truncate),
// and only then starts the racing reader. The verdict races two events
// with no timestamps: if the reader returns while the sidecar is still
// present, it ran concurrently with the truncate (RED, R3-001); once the
// sidecar is gone while the reader is still pending, the checkpoint
// excluded it. The large kept tip is the last commit of every round, so
// the tmp rewrite always has megabytes to persist and the sidecar
// outlives the race.
func TestDB_CheckpointIfNeeded_RacingReaderWaits(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("racing"))
		return createError
	}))

	const (
		roundsPerTest   = 6
		smallValueBytes = 512 * 1024
		tipValueBytes   = 4 * 1024 * 1024
		pollInterval    = 200 * time.Microsecond
		decisionTimeout = 120 * time.Second
	)
	walTmpPath := db.Path() + ".wal.tmp"
	truncateSidecarPresent := func() bool {
		_, statError := os.Stat(walTmpPath)
		return statError == nil
	}

	for round := 0; round < roundsPerTest; round++ {
		smallKey := []byte(fmt.Sprintf("racing-small-%02d", round))
		smallValue := bytes.Repeat([]byte{byte(round)}, smallValueBytes)
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.Bucket([]byte("racing")).Put(smallKey, smallValue)
		}))
		tipKey := []byte(fmt.Sprintf("racing-tip-%02d", round))
		tipValue := bytes.Repeat([]byte{byte(round + 1)}, tipValueBytes)
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.Bucket([]byte("racing")).Put(tipKey, tipValue)
		}))

		type checkpointOutcome struct {
			ranCheckpoint bool
			checkpointErr error
		}
		checkpointDone := make(chan checkpointOutcome, 1)
		go func() {
			ranCheckpoint, checkpointErr := db.CheckpointIfNeeded(0)
			checkpointDone <- checkpointOutcome{ranCheckpoint, checkpointErr}
		}()

		sightingStart := time.Now()
		sightedTruncate := false
		sightingSettled := false
		for !sightingSettled {
			if time.Since(sightingStart) > decisionTimeout {
				t.Fatalf("round %d: checkpoint settled neither into truncate nor done within %v", round, decisionTimeout)
			}
			select {
			case outcome := <-checkpointDone:
				require.NoError(t, outcome.checkpointErr, "round %d: checkpoint must succeed", round)
				sightingSettled = true
			default:
				if truncateSidecarPresent() {
					sightedTruncate = true
					sightingSettled = true
				} else {
					time.Sleep(pollInterval)
				}
			}
		}
		require.True(t, sightedTruncate, "round %d: checkpoint finished without an observable truncate sidecar; grow a larger WAL", round)

		type readerOutcome struct {
			readerErr error
		}
		readerDone := make(chan readerOutcome, 1)
		go func() {
			readerDone <- readerOutcome{db.View(func(tx *gneiss.Tx) error { return nil })}
		}()

		decisionDeadline := time.Now().Add(decisionTimeout)
		joinSuccessfulRound := func(outcome readerOutcome) {
			require.NoError(t, outcome.readerErr, "round %d: racing reader must succeed (waiting counts)", round)
			checkpointOutcome := <-checkpointDone
			require.NoError(t, checkpointOutcome.checkpointErr, "round %d: checkpoint must succeed", round)
			require.True(t, checkpointOutcome.ranCheckpoint, "round %d: threshold 0 must trigger the checkpoint", round)
		}
		for {
			if time.Now().After(decisionDeadline) {
				t.Fatalf("round %d: checkpoint and racing reader did not settle within %v", round, decisionTimeout)
			}
			select {
			case outcome := <-readerDone:
				if truncateSidecarPresent() {
					require.NoError(t, outcome.readerErr, "round %d: racing reader must succeed", round)
					<-checkpointDone
					t.Fatalf("round %d: racing reader ran while the checkpoint truncate sidecar still exists; truncate ran without exclusion (R3-001)", round)
				}
				joinSuccessfulRound(outcome)
				goto roundDone
			default:
				if !truncateSidecarPresent() {
					select {
					case outcome := <-readerDone:
						joinSuccessfulRound(outcome)
					case <-time.After(decisionTimeout):
						t.Fatalf("round %d: racing reader never returned after the checkpoint finished", round)
					}
					goto roundDone
				}
				time.Sleep(pollInterval)
			}
		}
	roundDone:
	}

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		keyCount := 0
		cursor := tx.Bucket([]byte("racing")).Cursor()
		for firstKey, _ := cursor.First(); firstKey != nil; firstKey, _ = cursor.Next() {
			keyCount++
		}
		if keyCount != roundsPerTest*2 {
			return fmt.Errorf("racing bucket holds %d keys, want %d", keyCount, roundsPerTest*2)
		}
		return nil
	}), "all racing keys must survive the checkpointed rounds")
}

// TestDB_FillPercent_SplitRespected: Bucket.FillPercent is per-transaction
// split tuning with the default preserved. A lower fill splits earlier (more
// leaf pages) than the append-only preset (AppendOnlyFillPercent), so the
// same load observes different page counts by fill alone.
func TestDB_FillPercent_SplitRespected(t *testing.T) {
	require.Equal(t, 0.5, gneiss.DefaultFillPercent, "default FillPercent preserved at 0.5")

	fill := func(fillPercent float64) int {
		db := btesting.MustCreateDB(t)
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			b, createError := tx.CreateBucket([]byte("data"))
			if createError != nil {
				return createError
			}
			b.FillPercent = fillPercent
			for i := 0; i < 2000; i++ {
				if putError := b.Put(u64tob(uint64(i)), make([]byte, 100)); putError != nil {
					return putError
				}
			}
			return nil
		}))
		var leafPages int
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			leafPages = tx.Bucket([]byte("data")).Stats().LeafPageN
			return nil
		}))
		return leafPages
	}

	lowFillPages := fill(0.1)
	highFillPages := fill(0.9)
	require.Greater(t, lowFillPages, highFillPages, "lower FillPercent must split into more leaf pages (per-Tx respected)")
}

// TestDB_BulkPutNoSync_ReopenOkPostEpilogue pins T4 S1+S4 (bounded opt-in
// NoSync window, epilogue A): BulkPutNoSync commits through the window,
// restores NoSync to the caller value, runs the mandatory epilogue
// (data Sync + WAL sync + CheckpointWAL), and the loaded keys survive
// close/reopen. Durability against kill-9 is promised only here, after the
// epilogue returns nil -- a nil Commit inside the window is NOT durable.
func TestDB_BulkPutNoSync_ReopenOkPostEpilogue(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))

	require.False(t, db.NoSync, "precondition: default run has sync enabled")
	pairs := []gneiss.BulkPair{
		{Key: u64tob(1), Value: []byte("one")},
		{Key: u64tob(2), Value: []byte("two")},
		{Key: u64tob(3), Value: []byte("three")},
		{Key: u64tob(4), Value: []byte("four")},
		{Key: u64tob(5), Value: []byte("five")},
	}
	report, bulkError := db.BulkPutNoSync([]byte("widgets"), pairs, 2)
	require.NoError(t, bulkError)
	require.Equal(t, 3, report.CommittedBatches)
	require.Equal(t, 5, report.CommittedKeys)
	require.False(t, db.NoSync, "window must restore NoSync after the epilogue")

	// Epilogue observables: the mandatory checkpoint already ran, so a
	// second explicit checkpoint is an idempotent no-op success.
	require.NoError(t, db.CheckpointWAL(), "epilogue must have left the WAL checkpointable")

	db.MustClose()
	db.MustReopen()
	require.False(t, db.NoSync, "reopen must preserve the restored flag")
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bucket := tx.Bucket([]byte("widgets"))
		require.NotNil(t, bucket)
		require.Equal(t, []byte("one"), bucket.Get(u64tob(1)))
		require.Equal(t, []byte("two"), bucket.Get(u64tob(2)))
		require.Equal(t, []byte("three"), bucket.Get(u64tob(3)))
		require.Equal(t, []byte("four"), bucket.Get(u64tob(4)))
		require.Equal(t, []byte("five"), bucket.Get(u64tob(5)))
		return nil
	}))
}

// TestDB_WithNoSyncWindow_RestoresOnFnError pins T4 S3 (defer-restore): a
// failing window function still restores NoSync and still runs the
// epilogue, so the next steady write is fully synced and reopen-safe.
func TestDB_WithNoSyncWindow_RestoresOnFnError(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))

	sentinel := errors.New("window fn boom")
	windowError := db.WithNoSyncWindow(func() error {
		require.False(t, db.NoSync, "R4-001: the window no longer flips the global flag")
		return sentinel
	})
	require.ErrorIs(t, windowError, sentinel)
	require.False(t, db.NoSync, "flag must restore even when the window fn fails")

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("widgets")).Put(u64tob(1), []byte("one"))
	}))
	db.MustClose()
	db.MustReopen()
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.Equal(t, []byte("one"), tx.Bucket([]byte("widgets")).Get(u64tob(1)))
		return nil
	}))
}

// TestDB_WithNoSyncWindow_FailClosedActiveWriter pins T4 S3 (fail-closed
// entry): with a writer transaction active the window never opens and
// NoSync is left untouched.
func TestDB_WithNoSyncWindow_FailClosedActiveWriter(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))

	writer, beginError := db.Begin(true)
	require.NoError(t, beginError)
	windowError := db.WithNoSyncWindow(func() error { return nil })
	require.Error(t, windowError)
	require.Contains(t, windowError.Error(), "active write transaction")
	require.False(t, db.NoSync, "window must never open under an active writer")
	require.NoError(t, writer.Rollback())

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("widgets")).Put(u64tob(1), []byte("one"))
	}), "steady path must stay usable after the refused window")
}

// TestDB_WithNoSyncWindow_EpilogueFailClosed pins T4 S3 + R4-001: an inner
// begin fails closed, so no overlapping writer ever reaches the epilogue.
func TestDB_WithNoSyncWindow_EpilogueFailClosed(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))

	windowError := db.WithNoSyncWindow(func() error {
		_, beginError := db.Begin(true)
		return beginError
	})
	require.ErrorIs(t, windowError, gneiss.ErrNoSyncWindowActive)
	require.False(t, db.NoSync, "flag untouched: the window never flips it")

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("widgets")).Put(u64tob(1), []byte("one"))
	}), "steady path must stay usable after the failed-closed epilogue")
}

// TestDB_BulkPutNoSync_PreservesCallerNoSyncTrue pins T4 S4 (restore, not
// force): a caller that already runs with NoSync gets it back unchanged,
// and the epilogue still fsyncs unconditionally, so the loaded keys
// survive close/reopen either way.
func TestDB_BulkPutNoSync_PreservesCallerNoSyncTrue(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))

	db.NoSync = true
	pairs := []gneiss.BulkPair{
		{Key: u64tob(1), Value: []byte("one")},
		{Key: u64tob(2), Value: []byte("two")},
	}
	report, bulkError := db.BulkPutNoSync([]byte("widgets"), pairs, 2)
	require.NoError(t, bulkError)
	require.Equal(t, 1, report.CommittedBatches)
	require.True(t, db.NoSync, "window must restore the caller value, not force false")

	db.MustClose()
	db.MustReopen()
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bucket := tx.Bucket([]byte("widgets"))
		require.NotNil(t, bucket)
		require.Equal(t, []byte("one"), bucket.Get(u64tob(1)))
		require.Equal(t, []byte("two"), bucket.Get(u64tob(2)))
		return nil
	}))
}

// TestDB_WithNoSyncWindow_RestoresOnPanic pins T4 S1 (defer-restore): a
// panicking window function still restores NoSync -- the godoc promises
// "restore it with defer no matter what" -- so the next steady write is
// fully synced and reopen-safe. The panic itself propagates to the caller.
func TestDB_WithNoSyncWindow_RestoresOnPanic(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))

	require.False(t, db.NoSync, "precondition: default run has sync enabled")
	func() {
		defer func() {
			panicked := recover()
			require.NotNil(t, panicked, "window fn must propagate its panic")
		}()
		_ = db.WithNoSyncWindow(func() error {
			require.False(t, db.NoSync, "R4-001: the window no longer flips the global flag")
			panic("window fn boom")
		})
	}()
	require.False(t, db.NoSync, "flag must restore even when the window fn panics")

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("widgets")).Put(u64tob(1), []byte("one"))
	}))
	db.MustClose()
	db.MustReopen()
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.Equal(t, []byte("one"), tx.Bucket([]byte("widgets")).Get(u64tob(1)))
		return nil
	}))
}

// TestDB_WithNoSyncWindow_SteadyWriterFailClosed pins R4-001 (T4 S1): a
// steady Update racing an open window fails closed, never nil-silencioso.
// Overlap is deterministic: the window signals open, then waits.
func TestDB_WithNoSyncWindow_SteadyWriterFailClosed(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, createError := tx.CreateBucket([]byte("widgets"))
		return createError
	}))

	started, release := make(chan struct{}), make(chan struct{})
	var windowDone sync.WaitGroup
	windowDone.Add(1)
	var windowErr error
	go func() {
		defer windowDone.Done()
		windowErr = db.WithNoSyncWindow(func() error {
			close(started)
			<-release
			return nil
		})
	}()
	<-started
	steadyErr := db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("widgets")).Put(u64tob(1), []byte("one"))
	})
	require.ErrorIs(t, steadyErr, gneiss.ErrNoSyncWindowActive)
	close(release)
	windowDone.Wait()
	require.NoError(t, windowErr)
}
