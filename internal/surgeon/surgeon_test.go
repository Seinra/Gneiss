package surgeon_test

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/internal/btesting"
	"github.com/Seinra/gneiss/v2/internal/common"
	"github.com/Seinra/gneiss/v2/internal/guts_cli"
	"github.com/Seinra/gneiss/v2/internal/pagecodec"
	"github.com/Seinra/gneiss/v2/internal/surgeon"
)

func TestRevertMetaPage(t *testing.T) {
	db := btesting.MustCreateDB(t)
	assert.NoError(t,
		db.Fill([]byte("data"), 1, 500,
			func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
			func(tx int, k int) []byte { return make([]byte, 100) },
		))
	assert.NoError(t,
		db.Update(
			func(tx *gneiss.Tx) error {
				b := tx.Bucket([]byte("data"))
				assert.NoError(t, b.Put([]byte("0123"), []byte("new Value for 123")))
				assert.NoError(t, b.Put([]byte("1234b"), []byte("additional object")))
				assert.NoError(t, b.Delete([]byte("0246")))
				return nil
			}))

	assert.NoError(t,
		db.View(
			func(tx *gneiss.Tx) error {
				b := tx.Bucket([]byte("data"))
				assert.Equal(t, []byte("new Value for 123"), b.Get([]byte("0123")))
				assert.Equal(t, []byte("additional object"), b.Get([]byte("1234b")))
				assert.Nil(t, b.Get([]byte("0246")))
				return nil
			}))

	db.Close()

	// This causes the whole tree to be linked to the previous state
	assert.NoError(t, surgeon.RevertMetaPage(db.Path()))

	db.MustReopen()
	db.MustCheck()
	assert.NoError(t,
		db.View(
			func(tx *gneiss.Tx) error {
				b := tx.Bucket([]byte("data"))
				assert.Equal(t, make([]byte, 100), b.Get([]byte("0123")))
				assert.Nil(t, b.Get([]byte("1234b")))
				assert.Equal(t, make([]byte, 100), b.Get([]byte("0246")))
				return nil
			}))
}

// F1 decode-aware fixtures shared with xray_test.go (same test package).
// Values are highly compressible so leaf frames are strictly smaller than
// the raw payload and pages are really encoded.
func f1CompressedValue(index int) []byte {
	head := []byte(fmt.Sprintf("key-%06d:", index))
	return append(head, bytes.Repeat([]byte("x"), 100)...)
}

// mustCreateCompressedDB writes count compressible keys into bucketName with
// CompressLZ4, closes the database and returns its path.
func mustCreateCompressedDB(t *testing.T, bucketName []byte, count int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "compressed.db")
	db, err := gneiss.Open(path, 0600, &gneiss.Options{PageSize: 4096})
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucketIfNotExists(bucketName)
		if err != nil {
			return err
		}
		b.CompressLZ4 = true
		for i := 0; i < count; i++ {
			if err := b.Put([]byte(fmt.Sprintf("key-%06d", i)), f1CompressedValue(i)); err != nil {
				return err
			}
		}
		return nil
	}))
	require.NoError(t, db.Close())
	return path
}

// firstEncodedLeaf returns a leaf pgid whose on-disk image holds a pagecodec
// frame, failing the test when no leaf is really encoded.
func firstEncodedLeaf(t *testing.T, path string, bucketName []byte) common.Pgid {
	t.Helper()
	db, err := gneiss.Open(path, 0600, &gneiss.Options{PageSize: 4096, ReadOnly: true})
	require.NoError(t, err)
	var root common.Pgid
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket(bucketName)
		require.NotNil(t, b)
		root = b.RootPage()
		return nil
	}))
	require.NoError(t, db.Close())
	require.NotZero(t, uint64(root))

	rootPage, _, err := guts_cli.ReadPage(path, uint64(root))
	require.NoError(t, err)
	require.True(t, rootPage.IsBranchPage())
	for _, bpe := range rootPage.BranchPageElements() {
		leaf, buf, err := guts_cli.ReadPage(path, uint64(bpe.Pgid()))
		require.NoError(t, err)
		require.True(t, leaf.IsLeafPage())
		if pagecodec.IsEncoded(buf[int(common.PageHeaderSize):]) {
			return bpe.Pgid()
		}
	}
	t.Fatalf("no encoded leaf found under bucket %q", bucketName)
	return 0
}

// TestClearPageElements_CompressedLeaf (S2): clearing a middle range on an
// encoded leaf must decode first (indices address real elements), keep the
// frame valid, and leave every surviving key readable with its value.
func TestClearPageElements_CompressedLeaf(t *testing.T) {
	bucketName := []byte("data")
	const count = 500
	path := mustCreateCompressedDB(t, bucketName, count)
	victim := firstEncodedLeaf(t, path, bucketName)

	needAbandon, err := surgeon.ClearPageElements(path, victim, 1, 3, false)
	require.NoError(t, err)
	assert.False(t, needAbandon, "removing leaf elements must not shrink the page")

	db, err := gneiss.Open(path, 0600, &gneiss.Options{PageSize: 4096})
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket(bucketName)
		require.NotNil(t, b)
		// The victim leaf holds a contiguous key run; the first two keys of
		// that run are gone, the rest survive intact.
		var keys []string
		require.NoError(t, b.ForEach(func(k, v []byte) error {
			keys = append(keys, string(k))
			require.Equal(t, f1CompressedValue(mustAtoiKey(t, string(k))), v)
			return nil
		}))
		require.Len(t, keys, count-2)
		return nil
	}))

	// The operated image must still check clean.
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		for err := range tx.Check() {
			t.Fatalf("check after ClearPageElements: %v", err)
		}
		return nil
	}))
}

func mustAtoiKey(t *testing.T, key string) int {
	t.Helper()
	var n int
	_, err := fmt.Sscanf(key, "key-%06d", &n)
	require.NoError(t, err)
	return n
}
