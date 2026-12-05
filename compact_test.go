package gneiss_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
)

// seedNested creates a deterministic DB with nested buckets and sequences.
// It returns the expected total entry count (buckets + keys, same unit the
// Compact progress callback reports).
func seedNested(t *testing.T, db *gneiss.DB) uint64 {
	t.Helper()
	err := db.Update(func(tx *gneiss.Tx) error {
		top, err := tx.CreateBucket([]byte("top"))
		if err != nil {
			return err
		}
		if err := top.SetSequence(42); err != nil {
			return err
		}
		for i := 0; i < 10; i++ {
			if err := top.Put([]byte(fmt.Sprintf("k%02d", i)), []byte(fmt.Sprintf("v%02d", i))); err != nil {
				return err
			}
		}
		child, err := top.CreateBucket([]byte("child"))
		if err != nil {
			return err
		}
		if err := child.SetSequence(7); err != nil {
			return err
		}
		for i := 0; i < 5; i++ {
			if err := child.Put([]byte(fmt.Sprintf("c%02d", i)), []byte(fmt.Sprintf("cv%02d", i))); err != nil {
				return err
			}
		}
		grand, err := child.CreateBucket([]byte("grand"))
		if err != nil {
			return err
		}
		if err := grand.Put([]byte("g0"), []byte("gv0")); err != nil {
			return err
		}
		other, err := tx.CreateBucket([]byte("other"))
		if err != nil {
			return err
		}
		if err := other.Put([]byte("o0"), []byte("ov0")); err != nil {
			return err
		}
		return nil
	})
	require.NoError(t, err)
	// Buckets: top, child, grand, other = 4; keys: 10 + 5 + 1 + 1 = 17.
	return 4 + 17
}

// countEntries recounts buckets + keys with the same unit Compact reports.
func countEntries(t *testing.T, db *gneiss.DB) uint64 {
	t.Helper()
	var n uint64
	err := db.View(func(tx *gneiss.Tx) error {
		return tx.ForEach(func(_ []byte, b *gneiss.Bucket) error {
			return countBucketEntries(b, &n)
		})
	})
	require.NoError(t, err)
	return n
}

func countBucketEntries(b *gneiss.Bucket, n *uint64) error {
	*n++
	return b.ForEach(func(k, v []byte) error {
		if v == nil {
			return countBucketEntries(b.Bucket(k), n)
		}
		*n++
		return nil
	})
}

// checkClean asserts tx.Check reports no error on db.
func checkClean(t *testing.T, db *gneiss.DB) {
	t.Helper()
	err := db.View(func(tx *gneiss.Tx) error {
		for err := range tx.Check() {
			return err
		}
		return nil
	})
	require.NoError(t, err)
}

func TestCompact(t *testing.T) {
	t.Run("nested buckets with sequences", func(t *testing.T) {
		dir := t.TempDir()
		srcPath := filepath.Join(dir, "src.db")
		src, err := gneiss.Open(srcPath, 0600, nil)
		require.NoError(t, err)
		wantTotal := seedNested(t, src)
		require.NoError(t, src.Close())

		srcRO, err := gneiss.Open(srcPath, 0600, &gneiss.Options{ReadOnly: true})
		require.NoError(t, err)
		defer srcRO.Close()
		dst, err := gneiss.Open(filepath.Join(dir, "dst.db"), 0600, nil)
		require.NoError(t, err)
		defer dst.Close()

		var got []uint64
		require.NoError(t, gneiss.Compact(dst, srcRO, 65536, func(entries uint64) {
			got = append(got, entries)
		}))
		require.NotEmpty(t, got)
		require.Equal(t, wantTotal, got[len(got)-1], "progress total must equal entries copied")
		for i := 1; i < len(got); i++ {
			require.Greater(t, got[i], got[i-1], "progress must be monotonic")
		}

		// Data + sequences preserved.
		require.NoError(t, srcRO.View(func(srcTx *gneiss.Tx) error {
			return dst.View(func(dstTx *gneiss.Tx) error {
				return compareTx(t, srcTx, dstTx)
			})
		}))
	})

	t.Run("backward compatible without progress", func(t *testing.T) {
		dir := t.TempDir()
		srcPath := filepath.Join(dir, "src.db")
		src, err := gneiss.Open(srcPath, 0600, nil)
		require.NoError(t, err)
		wantTotal := seedNested(t, src)
		require.NoError(t, src.Close())

		srcRO, err := gneiss.Open(srcPath, 0600, &gneiss.Options{ReadOnly: true})
		require.NoError(t, err)
		defer srcRO.Close()
		dst, err := gneiss.Open(filepath.Join(dir, "dst.db"), 0600, nil)
		require.NoError(t, err)
		defer dst.Close()

		require.NoError(t, gneiss.Compact(dst, srcRO, 65536))
		require.Equal(t, wantTotal, countEntries(t, dst))
	})

	t.Run("empty db", func(t *testing.T) {
		dir := t.TempDir()
		srcPath := filepath.Join(dir, "src.db")
		src, err := gneiss.Open(srcPath, 0600, nil)
		require.NoError(t, err)
		require.NoError(t, src.Close())

		srcRO, err := gneiss.Open(srcPath, 0600, &gneiss.Options{ReadOnly: true})
		require.NoError(t, err)
		defer srcRO.Close()
		dst, err := gneiss.Open(filepath.Join(dir, "dst.db"), 0600, nil)
		require.NoError(t, err)
		defer dst.Close()

		var total uint64
		var calls int
		require.NoError(t, gneiss.Compact(dst, srcRO, 65536, func(entries uint64) {
			calls++
			total = entries
		}))
		require.Equal(t, 0, calls)
		require.Equal(t, uint64(0), total)
		checkClean(t, dst)
	})

	t.Run("small tx-max-size forces intermittent commits", func(t *testing.T) {
		dir := t.TempDir()
		srcPath := filepath.Join(dir, "src.db")
		src, err := gneiss.Open(srcPath, 0600, nil)
		require.NoError(t, err)
		wantTotal := seedNested(t, src)
		require.NoError(t, src.Close())

		compactWith := func(txMaxSize int64) uint64 {
			srcRO, err := gneiss.Open(srcPath, 0600, &gneiss.Options{ReadOnly: true})
			require.NoError(t, err)
			defer srcRO.Close()
			dst, err := gneiss.Open(filepath.Join(t.TempDir(), "dst.db"), 0600, nil)
			require.NoError(t, err)
			defer dst.Close()
			var total uint64
			require.NoError(t, gneiss.Compact(dst, srcRO, txMaxSize, func(entries uint64) {
				total = entries
			}))
			require.Equal(t, wantTotal, countEntries(t, dst))
			checkClean(t, dst)
			return total
		}
		require.Equal(t, compactWith(65536), compactWith(1))
	})

	t.Run("fragmentation gain", func(t *testing.T) {
		dir := t.TempDir()
		srcPath := filepath.Join(dir, "src.db")
		src, err := gneiss.Open(srcPath, 0600, nil)
		require.NoError(t, err)
		seedNested(t, src)
		require.NoError(t, src.Update(func(tx *gneiss.Tx) error {
			b, err := tx.CreateBucket([]byte("bulk"))
			if err != nil {
				return err
			}
			big := make([]byte, 1<<20)
			for i := range big {
				big[i] = byte(i)
			}
			for i := 0; i < 8; i++ {
				if err := b.Put([]byte(fmt.Sprintf("big%02d", i)), big); err != nil {
					return err
				}
			}
			return nil
		}))
		require.NoError(t, src.Update(func(tx *gneiss.Tx) error {
			return tx.DeleteBucket([]byte("bulk"))
		}))
		require.NoError(t, src.Close())

		fiBefore, err := os.Stat(srcPath)
		require.NoError(t, err)

		srcRO, err := gneiss.Open(srcPath, 0600, &gneiss.Options{ReadOnly: true})
		require.NoError(t, err)
		defer srcRO.Close()
		dstPath := filepath.Join(dir, "dst.db")
		dst, err := gneiss.Open(dstPath, 0600, nil)
		require.NoError(t, err)
		require.NoError(t, gneiss.Compact(dst, srcRO, 65536))
		require.NoError(t, dst.Close())

		fiAfter, err := os.Stat(dstPath)
		require.NoError(t, err)
		require.Greater(t, float64(fiBefore.Size())/float64(fiAfter.Size()), 1.0, "compacted db must be smaller after induced fragmentation")
	})
}

func TestVerifyCompact(t *testing.T) {
	seeds := map[string]func(t *testing.T, db *gneiss.DB) uint64{
		"nested with sequences": seedNested,
		"empty": func(t *testing.T, db *gneiss.DB) uint64 {
			t.Helper()
			return 0
		},
	}
	for name, seed := range seeds {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			srcPath := filepath.Join(dir, "src.db")
			src, err := gneiss.Open(srcPath, 0600, nil)
			require.NoError(t, err)
			wantTotal := seed(t, src)
			require.NoError(t, src.Close())

			srcRO, err := gneiss.Open(srcPath, 0600, &gneiss.Options{ReadOnly: true})
			require.NoError(t, err)
			defer srcRO.Close()
			dst, err := gneiss.Open(filepath.Join(dir, "dst.db"), 0600, nil)
			require.NoError(t, err)
			defer dst.Close()

			var reported uint64
			require.NoError(t, gneiss.Compact(dst, srcRO, 65536, func(entries uint64) {
				reported = entries
			}))
			require.Equal(t, wantTotal, reported, "walk count is the verify baseline")
			checkClean(t, dst)
			require.Equal(t, wantTotal, countEntries(t, dst), "dst counts must equal src counts")
		})
	}

	t.Run("count mismatch is detectable", func(t *testing.T) {
		dir := t.TempDir()
		srcPath := filepath.Join(dir, "src.db")
		src, err := gneiss.Open(srcPath, 0600, nil)
		require.NoError(t, err)
		wantTotal := seedNested(t, src)
		require.NoError(t, src.Close())

		srcRO, err := gneiss.Open(srcPath, 0600, &gneiss.Options{ReadOnly: true})
		require.NoError(t, err)
		defer srcRO.Close()
		dst, err := gneiss.Open(filepath.Join(dir, "dst.db"), 0600, nil)
		require.NoError(t, err)
		defer dst.Close()

		require.NoError(t, gneiss.Compact(dst, srcRO, 65536))
		require.NoError(t, dst.Update(func(tx *gneiss.Tx) error {
			return tx.Bucket([]byte("top")).Put([]byte("extra"), []byte("x"))
		}))
		require.NotEqual(t, wantTotal, countEntries(t, dst), "mutating dst after copy must break count equality")
	})
}

// compareTx asserts dst holds the same buckets, keys, values and sequences as src.
func compareTx(t *testing.T, srcTx, dstTx *gneiss.Tx) error {
	t.Helper()
	var srcNames [][]byte
	require.NoError(t, srcTx.ForEach(func(name []byte, _ *gneiss.Bucket) error {
		srcNames = append(srcNames, append([]byte(nil), name...))
		return nil
	}))
	var dstNames [][]byte
	require.NoError(t, dstTx.ForEach(func(name []byte, _ *gneiss.Bucket) error {
		dstNames = append(dstNames, append([]byte(nil), name...))
		return nil
	}))
	require.Equal(t, srcNames, dstNames)
	for _, name := range srcNames {
		compareBuckets(t, srcTx.Bucket(name), dstTx.Bucket(name))
	}
	return nil
}

func compareBuckets(t *testing.T, srcB, dstB *gneiss.Bucket) {
	t.Helper()
	require.NotNil(t, dstB)
	require.Equal(t, srcB.Sequence(), dstB.Sequence())
	require.NoError(t, srcB.ForEach(func(k, v []byte) error {
		if v == nil {
			compareBuckets(t, srcB.Bucket(k), dstB.Bucket(k))
			return nil
		}
		require.Equal(t, v, dstB.Get(k), "key %q", k)
		return nil
	}))
	// No extra keys in dst.
	require.NoError(t, dstB.ForEach(func(k, v []byte) error {
		if v == nil {
			require.NotNil(t, srcB.Bucket(k), "bucket %q", k)
			return nil
		}
		require.NotNil(t, srcB.Get(k), "key %q", k)
		return nil
	}))
}
