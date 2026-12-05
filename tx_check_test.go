package gneiss_test

import (
	"bytes"
	"fmt"
	"math/rand"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/cmd/gneiss/command"
	"github.com/Seinra/gneiss/v2/internal/btesting"
	"github.com/Seinra/gneiss/v2/internal/common"
	"github.com/Seinra/gneiss/v2/internal/guts_cli"
	"github.com/Seinra/gneiss/v2/internal/pagecodec"
)

func TestTx_Check_CorruptPage(t *testing.T) {
	bucketName := []byte("data")

	t.Log("Creating db file.")
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: 4096})

	// Each page can hold roughly 20 key/values pair, so 100 such
	// key/value pairs will consume about 5 leaf pages.
	err := db.Fill(bucketName, 1, 100,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	)
	require.NoError(t, err)

	t.Log("Corrupting a random leaf page.")
	victimPageId, validPageIds := corruptRandomLeafPageInBucket(t, db.DB, bucketName)

	t.Log("Running consistency check.")
	vErr := db.View(func(tx *gneiss.Tx) error {
		var cErrs []error

		t.Log("Check corrupted page.")
		errChan := tx.Check(gneiss.WithPageId(uint64(victimPageId)))
		for cErr := range errChan {
			cErrs = append(cErrs, cErr)
		}
		require.Greater(t, len(cErrs), 0)

		t.Log("Check valid pages.")
		cErrs = cErrs[:0]
		for _, pgId := range validPageIds {
			errChan = tx.Check(gneiss.WithPageId(uint64(pgId)))
			for cErr := range errChan {
				cErrs = append(cErrs, cErr)
			}
			require.Equal(t, 0, len(cErrs))
		}
		return nil
	})
	require.NoError(t, vErr)
	t.Log("All check passed")

	// Manually close the db, otherwise the PostTestCleanup will
	// check the db again and accordingly fail the test.
	db.MustClose()
}

func TestTx_Check_WithNestBucket(t *testing.T) {
	parentBucketName := []byte("parentBucket")

	t.Log("Creating db file.")
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: 4096})

	err := db.Update(func(tx *gneiss.Tx) error {
		pb, bErr := tx.CreateBucket(parentBucketName)
		if bErr != nil {
			return bErr
		}

		t.Log("put some key/values under the parent bucket directly")
		for i := 0; i < 10; i++ {
			k, v := fmt.Sprintf("%04d", i), fmt.Sprintf("value_%4d", i)
			if pErr := pb.Put([]byte(k), []byte(v)); pErr != nil {
				return pErr
			}
		}

		t.Log("create a nested bucket and put some key/values under the nested bucket")
		cb, bErr := pb.CreateBucket([]byte("nestedBucket"))
		if bErr != nil {
			return bErr
		}

		for i := 0; i < 2000; i++ {
			k, v := fmt.Sprintf("%04d", i), fmt.Sprintf("value_%4d", i)
			if pErr := cb.Put([]byte(k), []byte(v)); pErr != nil {
				return pErr
			}
		}

		return nil
	})
	require.NoError(t, err)

	// Get the bucket's root page.
	bucketRootPageId := mustGetBucketRootPage(t, db.DB, parentBucketName)

	t.Logf("Running consistency check starting from pageId: %d", bucketRootPageId)
	vErr := db.View(func(tx *gneiss.Tx) error {
		var cErrs []error

		errChan := tx.Check(gneiss.WithPageId(uint64(bucketRootPageId)))
		for cErr := range errChan {
			cErrs = append(cErrs, cErr)
		}
		require.Equal(t, 0, len(cErrs))

		return nil
	})
	require.NoError(t, vErr)
	t.Log("All check passed")

	// Manually close the db, otherwise the PostTestCleanup will
	// check the db again and accordingly fail the test.
	db.MustClose()
}

func TestTx_Check_Panic(t *testing.T) {
	bucketName := []byte("data")
	t.Log("Creating db file.")
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: 4096})

	// Each page can hold roughly 20 key/values pair, so 100 such
	// key/value pairs will consume about 5 leaf pages.
	err := db.Fill(bucketName, 1, 100,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	)
	require.NoError(t, err)

	corruptRootPage(t, db.DB, bucketName)

	path := db.Path()

	require.NoError(t, db.Close())

	db = btesting.MustOpenDBWithOption(t, path, &gneiss.Options{PageSize: 4096})

	vErr := db.View(func(tx *gneiss.Tx) error {
		errChan := tx.Check()
		for cErr := range errChan {
			fmt.Println("cErr", cErr)
			return cErr
		}
		return nil
	})
	require.Error(t, vErr)
	require.ErrorContains(t, vErr, "has unexpected type/flags: 0")

	// Manually close the db, otherwise the PostTestCleanup will
	// check the db again and accordingly fail the test.
	db.MustClose()
}

// corruptRandomLeafPage corrupts one random leaf page.
func corruptRandomLeafPageInBucket(t testing.TB, db *gneiss.DB, bucketName []byte) (victimPageId common.Pgid, validPageIds []common.Pgid) {
	bucketRootPageId := mustGetBucketRootPage(t, db, bucketName)
	bucketRootPage, _, err := guts_cli.ReadPage(db.Path(), uint64(bucketRootPageId))
	require.NoError(t, err)
	require.True(t, bucketRootPage.IsBranchPage())

	// Retrieve all the leaf pages included in the branch page, and pick up random one from them.
	var bucketPageIds []common.Pgid
	for _, bpe := range bucketRootPage.BranchPageElements() {
		bucketPageIds = append(bucketPageIds, bpe.Pgid())
	}
	randomIdx := rand.Intn(len(bucketPageIds))
	victimPageId = bucketPageIds[randomIdx]
	validPageIds = append(bucketPageIds[:randomIdx], bucketPageIds[randomIdx+1:]...)

	victimPage, victimBuf, err := guts_cli.ReadPage(db.Path(), uint64(victimPageId))
	require.NoError(t, err)
	require.True(t, victimPage.IsLeafPage())
	require.True(t, victimPage.Count() > 1)

	// intentionally make the second key < the first key.
	element := victimPage.LeafPageElement(1)
	key := element.Key()
	key[0] = 0

	// Write the corrupt page to db file.
	err = guts_cli.WritePage(db.Path(), victimBuf)
	require.NoError(t, err)
	return victimPageId, validPageIds
}

func corruptRootPage(t testing.TB, db *gneiss.DB, bucketName []byte) {
	bucketRootPageId := mustGetBucketRootPage(t, db, bucketName)
	bucketRootPage, bucketRootPageBuf, err := guts_cli.ReadPage(db.Path(), uint64(bucketRootPageId))
	require.NoError(t, err)
	require.True(t, bucketRootPage.IsBranchPage())

	bucketRootPage.SetFlags(0)

	err = guts_cli.WritePage(db.Path(), bucketRootPageBuf)
	require.NoError(t, err)
}

// mustGetBucketRootPage returns the root page for the provided bucket.
func mustGetBucketRootPage(t testing.TB, db *gneiss.DB, bucketName []byte) common.Pgid {
	var rootPageId common.Pgid
	_ = db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket(bucketName)
		require.NotNil(t, b)
		rootPageId = b.RootPage()
		return nil
	})

	return rootPageId
}

func TestTx_Check_AbandonedReceiverDoesNotLeakGoroutine(t *testing.T) {
	bucketName := []byte("data")
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: 4096})

	err := db.Fill(bucketName, 1, 100,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	)
	require.NoError(t, err)

	corruptEveryLeafPageInBucket(t, db.DB, bucketName)

	// The checker must have more than one finding to report, otherwise it
	// never blocks on a second send and there is nothing to leak.
	var all []error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		for cErr := range tx.Check() {
			all = append(all, cErr)
		}
		return nil
	}))
	require.Greater(t, len(all), 1, "the corrupted db must report several errors")

	vErr := db.View(func(tx *gneiss.Tx) error {
		// Take only the first error and return, leaving the rest of the
		// channel unread.
		cErr := <-tx.Check()
		require.Error(t, cErr)
		return cErr
	})
	require.Error(t, vErr)

	// No goroutine may stay parked inside the checker once the caller is gone.
	require.Eventually(t, func() bool {
		return !checkerGoroutineRunning()
	}, 2*time.Second, 10*time.Millisecond, "the Check goroutine is still blocked after the caller stopped receiving")

	db.MustClose()
}

// corruptEveryLeafPageInBucket breaks the key order of every leaf page under
// the bucket's root, so a full check reports one error per leaf page.
func corruptEveryLeafPageInBucket(t testing.TB, db *gneiss.DB, bucketName []byte) {
	bucketRootPage, _, err := guts_cli.ReadPage(db.Path(), uint64(mustGetBucketRootPage(t, db, bucketName)))
	require.NoError(t, err)
	require.True(t, bucketRootPage.IsBranchPage())

	for _, bpe := range bucketRootPage.BranchPageElements() {
		leaf, buf, err := guts_cli.ReadPage(db.Path(), uint64(bpe.Pgid()))
		require.NoError(t, err)
		require.True(t, leaf.IsLeafPage())
		require.Greater(t, leaf.Count(), uint16(1))

		// Make the second key sort before the first.
		leaf.LeafPageElement(1).Key()[0] = 0
		require.NoError(t, guts_cli.WritePage(db.Path(), buf))
	}
}

// checkerGoroutineRunning reports whether any goroutine is executing Tx.check.
func checkerGoroutineRunning() bool {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Contains(string(buf[:n]), "github.com/Seinra/gneiss/v2.(*Tx).check(")
		}
		buf = make([]byte, 2*len(buf))
	}
}

func TestOpen_NoFreelistSyncCorruptReturnsError(t *testing.T) {
	bucketName := []byte("data")
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: 4096, NoFreelistSync: true})

	err := db.Fill(bucketName, 1, 100,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	)
	require.NoError(t, err)

	corruptRootPage(t, db.DB, bucketName)
	path := db.Path()
	require.NoError(t, db.Close())

	opened, oerr := gneiss.Open(path, 0666, &gneiss.Options{PageSize: 4096, NoFreelistSync: true})
	require.Error(t, oerr)
	require.Nil(t, opened)
	require.ErrorContains(t, oerr, "freepages")
}

func TestTx_Check_CorruptBranchPageReferenceCycle(t *testing.T) {
	bucketName := []byte("data")
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: 4096})
	require.NoError(t, db.Fill(bucketName, 1, 100,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	))

	rootPageId := mustGetBucketRootPage(t, db.DB, bucketName)
	rootPage, rootPageBuf, err := guts_cli.ReadPage(db.Path(), uint64(rootPageId))
	require.NoError(t, err)
	require.True(t, rootPage.IsBranchPage())
	require.NotZero(t, rootPage.Count())

	rootPage.BranchPageElement(0).SetPgid(rootPageId)
	require.NoError(t, guts_cli.WritePage(db.Path(), rootPageBuf))

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var checkErrors []error
		for checkErr := range tx.Check(gneiss.WithPageId(uint64(rootPageId))) {
			checkErrors = append(checkErrors, checkErr)
		}
		require.NotEmpty(t, checkErrors)
		require.ErrorContains(t, checkErrors[0], fmt.Sprintf("page %d: multiple references", rootPageId))
		return nil
	}))

	// The database was intentionally corrupted, so skip the cleanup check.
	db.MustClose()
}

func TestTx_Check_CorruptBranchPageReferenceHighWaterMark(t *testing.T) {
	bucketName := []byte("data")
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: 4096})
	require.NoError(t, db.Fill(bucketName, 1, 100,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	))

	rootPageId := mustGetBucketRootPage(t, db.DB, bucketName)
	rootPage, rootPageBuf, err := guts_cli.ReadPage(db.Path(), uint64(rootPageId))
	require.NoError(t, err)
	require.True(t, rootPage.IsBranchPage())
	require.NotZero(t, rootPage.Count())

	_, hwm, err := guts_cli.ReadPageAndHWMSize(db.Path())
	require.NoError(t, err)
	rootPage.BranchPageElement(0).SetPgid(hwm)
	require.NoError(t, guts_cli.WritePage(db.Path(), rootPageBuf))

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var checkErrors []error
		for checkErr := range tx.Check(gneiss.WithPageId(uint64(rootPageId))) {
			checkErrors = append(checkErrors, checkErr)
		}
		require.NotEmpty(t, checkErrors)
		require.ErrorContains(t, checkErrors[0], fmt.Sprintf("page %d: out of bounds", hwm))
		return nil
	}))

	// The database was intentionally corrupted, so skip the cleanup check.
	db.MustClose()
}

// F1 decode-aware fixtures. The r3 helpers live in the internal package and
// are not visible from this external test package, so the compressed
// fixtures are rebuilt here. Values are highly compressible so leaf frames
// are strictly smaller than the raw payload and pages are really encoded.
func f1CompressedValue(index int) []byte {
	head := []byte(fmt.Sprintf("key-%06d:", index))
	return append(head, bytes.Repeat([]byte("x"), 100)...)
}

func f1WriteCompressed(t *testing.T, db *btesting.DB, bucketName []byte, count int) {
	t.Helper()
	err := db.Update(func(tx *gneiss.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists(bucketName)
		if err != nil {
			return err
		}
		bucket.CompressLZ4 = true
		for i := 0; i < count; i++ {
			key := []byte(fmt.Sprintf("key-%06d", i))
			if err := bucket.Put(key, f1CompressedValue(i)); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)
}

func f1CollectCheck(t *testing.T, db *btesting.DB, opts ...gneiss.CheckOption) []error {
	t.Helper()
	var errs []error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		for err := range tx.Check(opts...) {
			errs = append(errs, err)
		}
		return nil
	}))
	return errs
}

// f1FirstEncodedLeaf returns a leaf pgid whose on-disk image holds a
// pagecodec frame, failing the test when no leaf is really encoded.
func f1FirstEncodedLeaf(t *testing.T, db *btesting.DB, bucketName []byte) common.Pgid {
	t.Helper()
	var root common.Pgid
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket(bucketName)
		require.NotNil(t, b)
		root = b.RootPage()
		return nil
	}))
	require.NotZero(t, uint64(root), "bucket %q must spill out of inline storage", bucketName)
	rootPage, _, err := guts_cli.ReadPage(db.Path(), uint64(root))
	require.NoError(t, err)
	if rootPage.IsLeafPage() {
		t.Fatalf("bucket %q root is a single leaf, want a branch with several encoded leaves", bucketName)
	}
	require.True(t, rootPage.IsBranchPage())
	for _, bpe := range rootPage.BranchPageElements() {
		leaf, buf, err := guts_cli.ReadPage(db.Path(), uint64(bpe.Pgid()))
		require.NoError(t, err)
		require.True(t, leaf.IsLeafPage())
		if pagecodec.IsEncoded(buf[int(common.PageHeaderSize):]) {
			return bpe.Pgid()
		}
	}
	t.Fatalf("no encoded leaf found under bucket %q", bucketName)
	return 0
}

// TestTx_Check_CompressedLeafClean (S1): a bucket written with CompressLZ4
// must check clean and read back intact.
func TestTx_Check_CompressedLeafClean(t *testing.T) {
	bucketName := []byte("data")
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: 4096})
	f1WriteCompressed(t, db, bucketName, 500)

	// Sanity: at least one leaf really is an on-disk frame.
	f1FirstEncodedLeaf(t, db, bucketName)

	errs := f1CollectCheck(t, db)
	require.Equal(t, 0, len(errs), "check on compressed bucket must be clean, got: %v", errs)

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket(bucketName)
		require.NotNil(t, b)
		count := 0
		require.NoError(t, b.ForEach(func(k, v []byte) error {
			require.Equal(t, fmt.Sprintf("key-%06d", count), string(k))
			require.Equal(t, f1CompressedValue(count), v)
			count++
			return nil
		}))
		require.Equal(t, 500, count)
		return nil
	}))
	// No explicit Close: PostTestCleanup runs MustCheck again, which must
	// also stay green on the compressed image.
}

// TestTx_Check_CompressedLeafCorruptFrame (S1 fail-closed): flipping one byte
// inside an encoded leaf frame must surface a corruption error, never silent
// garbage or a panic.
func TestTx_Check_CompressedLeafCorruptFrame(t *testing.T) {
	bucketName := []byte("data")
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: 4096})
	f1WriteCompressed(t, db, bucketName, 500)

	victim := f1FirstEncodedLeaf(t, db, bucketName)
	leaf, buf, err := guts_cli.ReadPage(db.Path(), uint64(victim))
	require.NoError(t, err)
	require.True(t, leaf.IsLeafPage())
	// flipOffset targets the compLen/checksum region of the frame
	// (magic u32 | version u32 | origLen u32 | compLen u32 | checksum u64):
	// PageHeaderSize+30 lands past the length fields inside checksum/lz4
	// bytes, so the header still parses and the failure surfaces as a
	// checksum/decode corruption rather than a short-frame error.
	const flipOffset = int(common.PageHeaderSize) + 30
	flip := flipOffset
	require.Less(t, flip, len(buf))
	buf[flip] ^= 0xff
	require.NoError(t, guts_cli.WritePage(db.Path(), buf))

	errs := f1CollectCheck(t, db)
	require.NotEmpty(t, errs, "corrupt frame must be reported")
	joined := fmt.Sprintf("%v", errs)
	require.Contains(t, joined, "corrupt", "fail-closed error must mention corruption, got: %v", errs)
	require.NotContains(t, joined, "panic", "corrupt frame must fail closed with an error, not a panic: %v", errs)

	// The database was intentionally corrupted, so skip the cleanup check.
	db.MustClose()
}

// TestCheckCommand_CompressedDB (S1+S2): the check/page/inspect CLI must stay
// green and show real values on a database with compressed leaves.
func TestCheckCommand_CompressedDB(t *testing.T) {
	bucketName := []byte("data")
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: 4096})
	f1WriteCompressed(t, db, bucketName, 500)
	f1FirstEncodedLeaf(t, db, bucketName)
	path := db.Path()
	require.NoError(t, db.Close())

	t.Run("check", func(t *testing.T) {
		rootCmd := command.NewRootCommand()
		outBuf := &bytes.Buffer{}
		rootCmd.SetOut(outBuf)
		rootCmd.SetArgs([]string{"check", path})
		require.NoError(t, rootCmd.Execute())
		require.Contains(t, outBuf.String(), "OK\n")
	})

	t.Run("page", func(t *testing.T) {
		rootCmd := command.NewRootCommand()
		outBuf := &bytes.Buffer{}
		rootCmd.SetOut(outBuf)
		rootCmd.SetArgs([]string{"page", path, "--all"})
		require.NoError(t, rootCmd.Execute())
		require.Contains(t, outBuf.String(), `"key-000007"`, "page output must show decoded keys")
	})

	t.Run("inspect", func(t *testing.T) {
		rootCmd := command.NewRootCommand()
		outBuf := &bytes.Buffer{}
		rootCmd.SetOut(outBuf)
		rootCmd.SetArgs([]string{"inspect", path})
		require.NoError(t, rootCmd.Execute())
	})
}

// TestVacuumAndWALReset_CompressedDB (S3): vacuum + WAL-reset on a compressed
// image must stay Check-clean with data intact across reopen.
func TestVacuumAndWALReset_CompressedDB(t *testing.T) {
	bucketName := []byte("data")
	db := btesting.MustCreateDBWithOption(t, &gneiss.Options{PageSize: 4096})
	f1WriteCompressed(t, db, bucketName, 500)
	f1FirstEncodedLeaf(t, db, bucketName)

	// Fragment: delete half so vacuum has free space to collapse.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		b := tx.Bucket(bucketName)
		require.NotNil(t, b)
		for i := 0; i < 250; i++ {
			require.NoError(t, b.Delete([]byte(fmt.Sprintf("key-%06d", i))))
		}
		return nil
	}))

	require.NoError(t, db.VacuumInPlace(false))

	errs := f1CollectCheck(t, db)
	require.Equal(t, 0, len(errs), "post-vacuum check on compressed image must be clean, got: %v", errs)

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket(bucketName)
		require.NotNil(t, b)
		count := 0
		require.NoError(t, b.ForEach(func(k, v []byte) error {
			idx := count + 250
			require.Equal(t, fmt.Sprintf("key-%06d", idx), string(k))
			require.Equal(t, f1CompressedValue(idx), v)
			count++
			return nil
		}))
		require.Equal(t, 250, count)
		return nil
	}))

	// WAL-reset + reopen: a stale sidecar would surface here.
	require.NoError(t, db.Close())
	db.MustReopen()
	errs = f1CollectCheck(t, db)
	require.Equal(t, 0, len(errs), "post-reopen check must be clean, got: %v", errs)
}
