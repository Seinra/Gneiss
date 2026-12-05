package surgeon_test

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/internal/btesting"
	"github.com/Seinra/gneiss/v2/internal/common"
	"github.com/Seinra/gneiss/v2/internal/guts_cli"
	"github.com/Seinra/gneiss/v2/internal/pagecodec"
	"github.com/Seinra/gneiss/v2/internal/surgeon"
)

func TestFindPathsToKey(t *testing.T) {
	db := btesting.MustCreateDB(t)
	assert.NoError(t,
		db.Fill([]byte("data"), 1, 500,
			func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
			func(tx int, k int) []byte { return make([]byte, 100) },
		))
	assert.NoError(t, db.Close())

	navigator := surgeon.NewXRay(db.Path())
	path1, err := navigator.FindPathsToKey([]byte("0451"))
	assert.NoError(t, err)
	assert.NotEmpty(t, path1)

	page := path1[0][len(path1[0])-1]
	p, _, err := guts_cli.ReadPage(db.Path(), uint64(page))
	assert.NoError(t, err)
	assert.GreaterOrEqual(t, []byte("0451"), p.LeafPageElement(0).Key())
	assert.LessOrEqual(t, []byte("0451"), p.LeafPageElement(p.Count()-1).Key())
}

// TestFindPathsToKey_CycleDetected corrupts the db so that a branch page
// points at its own ancestor, then verifies that FindPathsToKey returns an
// error instead of recursing until stack overflow. See issue #701 for the
// real-world corruption pattern (power-off creating a page cycle).
func TestFindPathsToKey_CycleDetected(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t,
		db.Fill([]byte("data"), 1, 500,
			func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
			func(tx int, k int) []byte { return make([]byte, 100) },
		))
	require.NoError(t, db.Close())

	// Find the path to an arbitrary key so we can pick a branch ancestor
	// and one of its leaf descendants to corrupt.
	navigator := surgeon.NewXRay(db.Path())
	paths, err := navigator.FindPathsToKey([]byte("0001"))
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	path := paths[0]
	require.GreaterOrEqual(t, len(path), 2, "need at least one branch above the leaf")

	// Overwrite the leaf page with a copy of its branch ancestor. The
	// rewritten page is still a branch and now references its own pgid
	// through the ancestor's element list, forming a cycle.
	ancestor := path[len(path)-2]
	leaf := path[len(path)-1]
	require.NoError(t, surgeon.CopyPage(db.Path(), ancestor, leaf))

	// Confirm the ancestor actually lists the leaf as one of its children,
	// so copying creates a real cycle rather than two disjoint branches.
	ancestorPage, _, err := guts_cli.ReadPage(db.Path(), uint64(ancestor))
	require.NoError(t, err)
	require.True(t, ancestorPage.IsBranchPage())
	var hasLeafAsChild bool
	for i := uint16(0); i < ancestorPage.Count(); i++ {
		if ancestorPage.BranchPageElement(i).Pgid() == common.Pgid(leaf) {
			hasLeafAsChild = true
			break
		}
	}
	require.True(t, hasLeafAsChild, "expected ancestor to reference the leaf directly")

	_, err = surgeon.NewXRay(db.Path()).FindPathsToKey([]byte("0001"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "cycle detected")
}

// TestFindPathsToKey_MultipleBuckets ensures the shared visited map in
// traverse does not suppress legitimate paths when the same key appears
// in more than one bucket. Each top-level bucket owns a disjoint page
// sub-tree, so both occurrences of the key must be returned.
func TestFindPathsToKey_MultipleBuckets(t *testing.T) {
	sharedKey := []byte("shared")
	bucketA := []byte("bucketA")
	bucketB := []byte("bucketB")

	db := btesting.MustCreateDB(t)
	// Fill each bucket with enough entries that it owns a real (non-inline)
	// root page and its own leaf pages, so the shared key lands on a pgid
	// the visited map actually tracks.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		for _, name := range [][]byte{bucketA, bucketB} {
			b, err := tx.CreateBucket(name)
			require.NoError(t, err)
			for i := 0; i < 500; i++ {
				k := []byte(fmt.Sprintf("%04d", i))
				require.NoError(t, b.Put(k, make([]byte, 100)))
			}
			require.NoError(t, b.Put(sharedKey, []byte("v")))
		}
		return nil
	}))
	require.NoError(t, db.Close())

	paths, err := surgeon.NewXRay(db.Path()).FindPathsToKey(sharedKey)
	require.NoError(t, err)
	require.Len(t, paths, 2, "expected one path per bucket containing the shared key")

	leafPgids := make(map[common.Pgid]struct{})
	for _, p := range paths {
		require.NotEmpty(t, p)
		leaf := p[len(p)-1]
		leafPgids[leaf] = struct{}{}

		page, _, err := guts_cli.ReadPage(db.Path(), uint64(leaf))
		require.NoError(t, err)
		require.True(t, page.IsLeafPage(), "terminal page in stack must be a leaf")
	}
	require.Len(t, leafPgids, 2, "the two paths must terminate on distinct leaf pages")
}

func TestFindPathsToKey_Bucket(t *testing.T) {
	rootBucket := []byte("data")
	subBucket := []byte("0451A")

	db := btesting.MustCreateDB(t)
	assert.NoError(t,
		db.Fill(rootBucket, 1, 500,
			func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
			func(tx int, k int) []byte { return make([]byte, 100) },
		))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		sb, err := tx.Bucket(rootBucket).CreateBucket(subBucket)
		require.NoError(t, err)
		require.NoError(t, sb.Put([]byte("foo"), []byte("bar")))
		return nil
	}))

	assert.NoError(t, db.Close())

	navigator := surgeon.NewXRay(db.Path())
	path1, err := navigator.FindPathsToKey(subBucket)
	assert.NoError(t, err)
	assert.NotEmpty(t, path1)

	page := path1[0][len(path1[0])-1]
	p, _, err := guts_cli.ReadPage(db.Path(), uint64(page))
	assert.NoError(t, err)
	assert.GreaterOrEqual(t, subBucket, p.LeafPageElement(0).Key())
	assert.LessOrEqual(t, subBucket, p.LeafPageElement(p.Count()-1).Key())
}

// TestFindPathsToKey_CompressedLeaf (S2): xray must traverse encoded leaves
// and report the page that really holds the key, with decoded boundaries.
func TestFindPathsToKey_CompressedLeaf(t *testing.T) {
	bucketName := []byte("data")
	path := mustCreateCompressedDB(t, bucketName, 500)
	firstEncodedLeaf(t, path, bucketName)

	key := []byte("key-000007")
	navigator := surgeon.NewXRay(path)
	paths, err := navigator.FindPathsToKey(key)
	require.NoError(t, err)
	require.NotEmpty(t, paths, "xray must find the key on a compressed image")

	leaf := paths[0][len(paths[0])-1]
	p, buf, err := guts_cli.ReadPage(path, uint64(leaf))
	require.NoError(t, err)
	require.True(t, p.IsLeafPage())
	// Raw bytes are a frame; decode through the same seam the library
	// uses and pin real values, not garbage.
	require.True(t, pagecodec.IsEncoded(buf[int(common.PageHeaderSize):]))
	dp, _, err := pagecodec.DecodeLeafFrameIfEncoded(p, buf)
	require.NoError(t, err)
	require.GreaterOrEqual(t, key, dp.LeafPageElement(0).Key())
	require.LessOrEqual(t, key, dp.LeafPageElement(dp.Count()-1).Key())
	found := false
	for i := uint16(0); i < dp.Count(); i++ {
		if bytes.Equal(dp.LeafPageElement(i).Key(), key) {
			found = true
			require.Equal(t, f1CompressedValue(7), dp.LeafPageElement(i).Value())
		}
	}
	require.True(t, found, "decoded leaf must contain the exact key")
}
