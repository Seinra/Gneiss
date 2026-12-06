package gneiss_test

import (
	"errors"
	"iter"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	gerr "github.com/Seinra/gneiss/v2/errors"
)

// T3 secondary-index tests (D6 R4, R5-index, R6-index). Table-driven +
// TempDir (R-GOTEST). The extractor registry is process-global: no
// t.Parallel anywhere in this file, unique index names per test, cleanup
// unregisters.

func idxOpenDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, err := gneiss.Open(filepath.Join(t.TempDir(), "idx.db"), 0o600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// idxWords is the MVP extractor for tests: whitespace-separated tokens.
func idxWords(_, v []byte) ([]string, error) { return strings.Fields(string(v)), nil }

func idxRegister(t *testing.T, name string, fn gneiss.ExtractFunc) {
	t.Helper()
	gneiss.RegisterExtract([]byte(name), fn)
	t.Cleanup(func() { gneiss.RegisterExtract([]byte(name), nil) })
}

func idxBuckets(name string) (entry, bykey, cfg []byte) {
	return []byte("_idx_" + name + "_entry"),
		[]byte("_idx_" + name + "_bykey"),
		[]byte("_idx_" + name + "_cfg")
}

// idxCount counts keys in bucket; exists=false when the bucket is absent.
func idxCount(t *testing.T, db *gneiss.DB, bucket []byte) (n int, exists bool) {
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

// idxState snapshots data + index bucket counts.
func idxState(t *testing.T, db *gneiss.DB, bucket, name string) (data, entry, bykey, cfg int) {
	t.Helper()
	e, b, c := idxBuckets(name)
	data, _ = idxCount(t, db, []byte(bucket))
	entry, _ = idxCount(t, db, e)
	bykey, _ = idxCount(t, db, b)
	cfg, _ = idxCount(t, db, c)
	return data, entry, bykey, cfg
}

func idxCollect(seq iter.Seq[[]byte]) []string {
	var out []string
	if seq == nil {
		return nil
	}
	for k := range seq {
		out = append(out, string(k))
	}
	return out
}

func idxSeek(t *testing.T, db *gneiss.DB, name, value string) []string {
	t.Helper()
	var out []string
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		seq, err := tx.SeekIndex([]byte(name), []byte(value))
		require.NoError(t, err)
		out = idxCollect(seq)
		return nil
	}))
	return out
}

// idxCreate makes the data bucket, registers the words extractor, and
// creates the index.
func idxCreate(t *testing.T, db *gneiss.DB, name, bucket, version string) {
	t.Helper()
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte(bucket))
		return err
	}))
	idxRegister(t, name, idxWords)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.CreateIndex([]byte(name), []byte(bucket), gneiss.IndexOpts{VersionKey: version})
	}))
}

func idxPut(t *testing.T, db *gneiss.DB, bucket, key, val string) {
	t.Helper()
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.PutIndexed([]byte(bucket), []byte(key), []byte(val))
	}))
}

// R4: PutIndexed then SeekIndex hits; miss is empty.
func TestIndex_R4_PutSeekHit(t *testing.T) {
	db := idxOpenDB(t)
	idxCreate(t, db, "hit", "docs", "v1")

	for _, tc := range []struct{ key, val string }{
		{"k1", "alpha beta"},
		{"k2", "beta gamma"},
		{"k3", "delta"},
	} {
		idxPut(t, db, "docs", tc.key, tc.val)
	}

	for _, tc := range []struct {
		value string
		want  []string
	}{
		{"alpha", []string{"k1"}},
		{"beta", []string{"k1", "k2"}},
		{"gamma", []string{"k2"}},
		{"delta", []string{"k3"}},
		{"missing", nil},
	} {
		t.Run("seek "+tc.value, func(t *testing.T) {
			require.Equal(t, tc.want, idxSeek(t, db, "hit", tc.value))
		})
	}
}

// R4: overwrite prunes stale entries; no duplicate data-keys.
func TestIndex_R4_OverwritePrunes(t *testing.T) {
	db := idxOpenDB(t)
	idxCreate(t, db, "ow", "docs", "v1")

	idxPut(t, db, "docs", "k", "alpha beta")
	require.Equal(t, []string{"k"}, idxSeek(t, db, "ow", "alpha"))

	idxPut(t, db, "docs", "k", "beta gamma")
	require.Empty(t, idxSeek(t, db, "ow", "alpha"), "old value pruned")
	require.Equal(t, []string{"k"}, idxSeek(t, db, "ow", "beta"))
	require.Equal(t, []string{"k"}, idxSeek(t, db, "ow", "gamma"))

	data, entry, bykey, _ := idxState(t, db, "docs", "ow")
	require.Equal(t, 1, data)
	require.Equal(t, 2, entry, "exactly one entry per live value")
	require.Equal(t, 1, bykey)

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.Equal(t, []byte("beta gamma"), tx.Bucket([]byte("docs")).Get([]byte("k")))
		return nil
	}))
}

// R4: DeleteIndexed clears queries + bykey; shared values keep other keys.
func TestIndex_R4_Delete(t *testing.T) {
	db := idxOpenDB(t)
	idxCreate(t, db, "del", "docs", "v1")

	idxPut(t, db, "docs", "k1", "alpha beta")
	idxPut(t, db, "docs", "k2", "beta")

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.DeleteIndexed([]byte("docs"), []byte("k1"))
	}))
	require.Empty(t, idxSeek(t, db, "del", "alpha"))
	require.Equal(t, []string{"k2"}, idxSeek(t, db, "del", "beta"), "shared value keeps other key")

	data, _, bykey, _ := idxState(t, db, "docs", "del")
	require.Equal(t, 1, data)
	require.Equal(t, 1, bykey, "bykey entry gone")

	t.Run("idempotent second delete", func(t *testing.T) {
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.DeleteIndexed([]byte("docs"), []byte("k1"))
		}))
		require.Empty(t, idxSeek(t, db, "del", "alpha"))
	})

	t.Run("delete of missing key is nil", func(t *testing.T) {
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.DeleteIndexed([]byte("docs"), []byte("nope"))
		}))
	})
}

// R4: identical re-put is idempotent (entry-bucket count stable).
func TestIndex_R4_IdempotentReput(t *testing.T) {
	db := idxOpenDB(t)
	idxCreate(t, db, "idem", "docs", "v1")

	idxPut(t, db, "docs", "k", "alpha beta")
	_, e0, _, _ := idxState(t, db, "docs", "idem")
	idxPut(t, db, "docs", "k", "alpha beta")
	_, e1, _, _ := idxState(t, db, "docs", "idem")
	require.Equal(t, e0, e1, "entry count stable on identical re-put")
	require.Equal(t, 2, e1)
	require.Equal(t, []string{"k"}, idxSeek(t, db, "idem", "alpha"))
}

// R4: SeekIndex yields data keys in lexicographic order.
func TestIndex_R4_LexicographicOrder(t *testing.T) {
	db := idxOpenDB(t)
	idxCreate(t, db, "ord", "docs", "v1")

	for _, k := range []string{"k3", "k1", "k2"} {
		idxPut(t, db, "docs", k, "same")
	}
	require.Equal(t, []string{"k1", "k2", "k3"}, idxSeek(t, db, "ord", "same"))
}

// R5-index: ops on a missing index fail closed with ErrBucketNotFound;
// stored data + index buckets unchanged.
func TestIndex_R5_MissingIndex(t *testing.T) {
	db := idxOpenDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("plain"))
		if err != nil {
			return err
		}
		return b.Put([]byte("k"), []byte("v"))
	}))

	t.Run("seek unknown index", func(t *testing.T) {
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			_, err := tx.SeekIndex([]byte("nope"), []byte("v"))
			requireE2Op(t, err, "idx-seek", gerr.ErrBucketNotFound)
			return nil
		}))
	})

	t.Run("put on bucket with no index", func(t *testing.T) {
		err := db.Update(func(tx *gneiss.Tx) error {
			return tx.PutIndexed([]byte("plain"), []byte("k2"), []byte("x y"))
		})
		requireE2Op(t, err, "idx-put", gerr.ErrBucketNotFound)
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			require.Nil(t, tx.Bucket([]byte("plain")).Get([]byte("k2")), "rejection writes nothing")
			require.Equal(t, []byte("v"), tx.Bucket([]byte("plain")).Get([]byte("k")))
			return nil
		}))
	})

	t.Run("delete on bucket with no index", func(t *testing.T) {
		err := db.Update(func(tx *gneiss.Tx) error {
			return tx.DeleteIndexed([]byte("plain"), []byte("k"))
		})
		requireE2Op(t, err, "idx-delete", gerr.ErrBucketNotFound)
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			require.Equal(t, []byte("v"), tx.Bucket([]byte("plain")).Get([]byte("k")), "data intact")
			return nil
		}))
	})

	t.Run("reindex-clear unknown index", func(t *testing.T) {
		err := db.Update(func(tx *gneiss.Tx) error {
			return tx.ReindexIndexClear([]byte("nope"))
		})
		requireE2Op(t, err, "idx-reindex-clear", gerr.ErrBucketNotFound)
	})

	t.Run("reindex unknown index", func(t *testing.T) {
		err := db.Update(func(tx *gneiss.Tx) error {
			return tx.ReindexIndex([]byte("nope"))
		})
		requireE2Op(t, err, "idx-reindex", gerr.ErrBucketNotFound)
	})

	t.Run("no index buckets leaked", func(t *testing.T) {
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			return tx.ForEach(func(name []byte, _ *gneiss.Bucket) error {
				require.NotContains(t, string(name), "_idx_")
				return nil
			})
		}))
	})
}

// R5-index: PutIndexed without a registered extractor fails closed;
// nothing written. Same for ReindexIndex.
func TestIndex_R5_MissingExtractor(t *testing.T) {
	db := idxOpenDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("docs"))
		return err
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.CreateIndex([]byte("nx"), []byte("docs"), gneiss.IndexOpts{VersionKey: "v1"})
	}))

	t.Run("put without extractor", func(t *testing.T) {
		err := db.Update(func(tx *gneiss.Tx) error {
			return tx.PutIndexed([]byte("docs"), []byte("k"), []byte("a b"))
		})
		requireE2Op(t, err, "idx-put", gerr.ErrIdxNoExtractor)
		data, entry, bykey, cfg := idxState(t, db, "docs", "nx")
		require.Equal(t, [4]int{0, 0, 0, 2}, [4]int{data, entry, bykey, cfg}, "nothing written")
	})

	t.Run("reindex without extractor", func(t *testing.T) {
		err := db.Update(func(tx *gneiss.Tx) error {
			return tx.ReindexIndex([]byte("nx"))
		})
		requireE2Op(t, err, "idx-reindex", gerr.ErrIdxNoExtractor)
	})

	t.Run("failing extractor leaves data untouched", func(t *testing.T) {
		boom := errors.New("boom")
		idxRegister(t, "nx", func(_, _ []byte) ([]string, error) { return nil, boom })
		err := db.Update(func(tx *gneiss.Tx) error {
			return tx.PutIndexed([]byte("docs"), []byte("k"), []byte("a b"))
		})
		require.ErrorIs(t, err, boom)
		data, entry, bykey, _ := idxState(t, db, "docs", "nx")
		require.Equal(t, [3]int{0, 0, 0}, [3]int{data, entry, bykey})
	})
}

// R5-index: hand-corrupted bykey fails closed; data row untouched.
func TestIndex_R5_CorruptBykey(t *testing.T) {
	db := idxOpenDB(t)
	idxCreate(t, db, "cx", "docs", "v1")
	idxPut(t, db, "docs", "k", "alpha beta")

	_, bykeyBucket, _ := idxBuckets("cx")
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket(bykeyBucket).Put([]byte("k"), []byte{0x80})
	}))
	before := [4]int{}
	{
		d, e, b, c := idxState(t, db, "docs", "cx")
		before = [4]int{d, e, b, c}
	}

	t.Run("overwrite with corrupt bykey", func(t *testing.T) {
		err := db.Update(func(tx *gneiss.Tx) error {
			return tx.PutIndexed([]byte("docs"), []byte("k"), []byte("gamma"))
		})
		requireE2Op(t, err, "idx-put", gerr.ErrIdxCorrupt)
		d, e, b, c := idxState(t, db, "docs", "cx")
		require.Equal(t, before, [4]int{d, e, b, c}, "data + index unchanged")
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			require.Equal(t, []byte("alpha beta"), tx.Bucket([]byte("docs")).Get([]byte("k")))
			return nil
		}))
	})

	t.Run("delete with corrupt bykey", func(t *testing.T) {
		err := db.Update(func(tx *gneiss.Tx) error {
			return tx.DeleteIndexed([]byte("docs"), []byte("k"))
		})
		requireE2Op(t, err, "idx-delete", gerr.ErrIdxCorrupt)
		d, e, b, c := idxState(t, db, "docs", "cx")
		require.Equal(t, before, [4]int{d, e, b, c}, "data + index unchanged")
	})
}

// R5-index: CreateIndex idempotent on identical opts; bucket/version
// mismatch fails closed with ErrIdxNeedsReindex, cfg preserved.
func TestIndex_R5_CreateMismatch(t *testing.T) {
	db := idxOpenDB(t)
	idxCreate(t, db, "mm", "docs", "v1")

	t.Run("idempotent same opts", func(t *testing.T) {
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.CreateIndex([]byte("mm"), []byte("docs"), gneiss.IndexOpts{VersionKey: "v1"})
		}))
	})

	t.Run("different source bucket", func(t *testing.T) {
		err := db.Update(func(tx *gneiss.Tx) error {
			return tx.CreateIndex([]byte("mm"), []byte("other"), gneiss.IndexOpts{VersionKey: "v1"})
		})
		requireE2Op(t, err, "idx-create", gerr.ErrIdxNeedsReindex)
	})

	t.Run("different version", func(t *testing.T) {
		err := db.Update(func(tx *gneiss.Tx) error {
			return tx.CreateIndex([]byte("mm"), []byte("docs"), gneiss.IndexOpts{VersionKey: "v2"})
		})
		requireE2Op(t, err, "idx-create", gerr.ErrIdxNeedsReindex)
	})

	t.Run("empty name", func(t *testing.T) {
		err := db.Update(func(tx *gneiss.Tx) error {
			return tx.CreateIndex(nil, []byte("docs"), gneiss.IndexOpts{VersionKey: "v1"})
		})
		requireE2Op(t, err, "idx-create", gerr.ErrBucketNameRequired)
	})

	t.Run("cfg preserved, index still usable", func(t *testing.T) {
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			require.Nil(t, tx.Bucket([]byte("other")), "mismatch must not create the other bucket")
			return nil
		}))
		idxPut(t, db, "docs", "k", "hello world")
		require.Equal(t, []string{"k"}, idxSeek(t, db, "mm", "hello"))
	})
}

// R6-index: tx discipline — read-only refused, closed refused, read-tx
// seek works; rejections leave state unchanged.
func TestIndex_R6_TxDiscipline(t *testing.T) {
	db := idxOpenDB(t)
	idxCreate(t, db, "txd", "docs", "v1")
	idxPut(t, db, "docs", "k", "a b")

	snapshot := func() [4]int {
		d, e, b, c := idxState(t, db, "docs", "txd")
		return [4]int{d, e, b, c}
	}
	before := snapshot()

	t.Run("read-only refused", func(t *testing.T) {
		err := db.View(func(tx *gneiss.Tx) error {
			return tx.PutIndexed([]byte("docs"), []byte("z"), []byte("z"))
		})
		requireE2Op(t, err, "idx-put", gerr.ErrTxNotWritable)
		err = db.View(func(tx *gneiss.Tx) error {
			return tx.DeleteIndexed([]byte("docs"), []byte("k"))
		})
		requireE2Op(t, err, "idx-delete", gerr.ErrTxNotWritable)
		err = db.View(func(tx *gneiss.Tx) error {
			return tx.CreateIndex([]byte("txd"), []byte("docs"), gneiss.IndexOpts{VersionKey: "v1"})
		})
		requireE2Op(t, err, "idx-create", gerr.ErrTxNotWritable)
		err = db.View(func(tx *gneiss.Tx) error {
			return tx.ReindexIndexClear([]byte("txd"))
		})
		requireE2Op(t, err, "idx-reindex-clear", gerr.ErrTxNotWritable)
		err = db.View(func(tx *gneiss.Tx) error {
			return tx.ReindexIndex([]byte("txd"))
		})
		requireE2Op(t, err, "idx-reindex", gerr.ErrTxNotWritable)
		require.Equal(t, before, snapshot(), "refusals mutate nothing")
	})

	t.Run("closed tx refused", func(t *testing.T) {
		tx, err := db.Begin(false)
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
		_, err = tx.SeekIndex([]byte("txd"), []byte("a"))
		requireE2Op(t, err, "idx-seek", gerr.ErrTxClosed)
		require.ErrorIs(t, tx.PutIndexed([]byte("docs"), []byte("z"), []byte("z")), gerr.ErrTxClosed)
	})

	t.Run("read-tx seek works", func(t *testing.T) {
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			seq, err := tx.SeekIndex([]byte("txd"), []byte("a"))
			require.NoError(t, err)
			require.Equal(t, []string{"k"}, idxCollect(seq))
			return nil
		}))
	})
}

// R6-index: ReindexIndexClear empties entry+bykey, keeps data + cfg;
// manual re-PutIndexed restores hits.
func TestIndex_R6_ReindexClearAndRebuild(t *testing.T) {
	db := idxOpenDB(t)
	idxCreate(t, db, "rx", "docs", "v1")
	idxPut(t, db, "docs", "k1", "alpha beta")
	idxPut(t, db, "docs", "k2", "beta gamma")

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.ReindexIndexClear([]byte("rx"))
	}))
	require.Empty(t, idxSeek(t, db, "rx", "beta"))

	data, entry, bykey, cfg := idxState(t, db, "docs", "rx")
	require.Equal(t, 2, data, "data untouched by clear")
	require.Equal(t, 0, entry)
	require.Equal(t, 0, bykey)
	require.Equal(t, 2, cfg, "cfg preserved")

	idxPut(t, db, "docs", "k1", "alpha beta")
	idxPut(t, db, "docs", "k2", "beta gamma")
	require.Equal(t, []string{"k1", "k2"}, idxSeek(t, db, "rx", "beta"))
}

// R6-index: ReindexIndex rebuilds from a bare-Put data bucket in one tx.
func TestIndex_R6_ReindexFull(t *testing.T) {
	db := idxOpenDB(t)
	idxCreate(t, db, "rf", "docs", "v1")

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		b := tx.Bucket([]byte("docs"))
		if err := b.Put([]byte("k1"), []byte("alpha")); err != nil {
			return err
		}
		return b.Put([]byte("k2"), []byte("beta alpha"))
	}))
	require.Empty(t, idxSeek(t, db, "rf", "alpha"), "bare Put maintains nothing")

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.ReindexIndex([]byte("rf"))
	}))
	require.Equal(t, []string{"k1", "k2"}, idxSeek(t, db, "rf", "alpha"))
	require.Equal(t, []string{"k2"}, idxSeek(t, db, "rf", "beta"))
}

// T2 verifiers (S2): VerifyIndex read-only entry/bykey/data consistency
// (D4 layout). Table-driven + TempDir; no t.Parallel (extractor registry
// is process-global). Every rejection asserts the tree is unchanged.
func TestVerifyIndex_Healthy(t *testing.T) {
	t.Run("populated index verifies", func(t *testing.T) {
		db := idxOpenDB(t)
		idxCreate(t, db, "vx-h", "docs", "v1")
		idxPut(t, db, "docs", "k1", "alpha beta")
		idxPut(t, db, "docs", "k2", "beta gamma")
		idxPut(t, db, "docs", "k3", "delta")
		d0, e0, b0, c0 := idxState(t, db, "docs", "vx-h")
		require.Equal(t, [4]int{3, 5, 3, 2}, [4]int{d0, e0, b0, c0})
		require.NoError(t, db.VerifyIndex([]byte("vx-h")))
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			return tx.VerifyIndex([]byte("vx-h"))
		}))
		d1, e1, b1, c1 := idxState(t, db, "docs", "vx-h")
		require.Equal(t, [4]int{d0, e0, b0, c0}, [4]int{d1, e1, b1, c1}, "healthy verify must not write")
	})

	t.Run("empty index verifies", func(t *testing.T) {
		db := idxOpenDB(t)
		idxCreate(t, db, "vx-empty", "docs", "v1")
		require.NoError(t, db.VerifyIndex([]byte("vx-empty")))
		d, e, b, c := idxState(t, db, "docs", "vx-empty")
		require.Equal(t, [4]int{0, 0, 0, 2}, [4]int{d, e, b, c})
	})

	t.Run("post-delete verifies", func(t *testing.T) {
		db := idxOpenDB(t)
		idxCreate(t, db, "vx-del", "docs", "v1")
		idxPut(t, db, "docs", "k1", "alpha beta")
		idxPut(t, db, "docs", "k2", "beta")
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.DeleteIndexed([]byte("docs"), []byte("k1"))
		}))
		require.NoError(t, db.VerifyIndex([]byte("vx-del")))
		d, _, b, _ := idxState(t, db, "docs", "vx-del")
		require.Equal(t, 1, d)
		require.Equal(t, 1, b)
	})
}

func TestVerifyIndex_CorruptFixtures(t *testing.T) {
	seed := func(t *testing.T, name string) *gneiss.DB {
		t.Helper()
		db := idxOpenDB(t)
		idxCreate(t, db, name, "docs", "v1")
		idxPut(t, db, "docs", "k1", "alpha beta")
		idxPut(t, db, "docs", "k2", "beta gamma")
		require.NoError(t, db.VerifyIndex([]byte(name)), "seed must verify clean")
		return db
	}

	checkUnchanged := func(t *testing.T, db *gneiss.DB, name string, before [4]int) {
		t.Helper()
		d, e, b, c := idxState(t, db, "docs", name)
		require.Equal(t, before, [4]int{d, e, b, c}, "verifier must not write")
	}

	cases := []struct {
		name     string
		idx      string
		breakIt  func(t *testing.T, db *gneiss.DB, idx string)
		sentinel error
	}{
		{
			name: "corrupt bykey",
			idx:  "vx-c1",
			breakIt: func(t *testing.T, db *gneiss.DB, idx string) {
				t.Helper()
				_, by, _ := idxBuckets(idx)
				require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
					return tx.Bucket(by).Put([]byte("k1"), []byte{0x80})
				}))
			},
			sentinel: gerr.ErrIdxCorrupt,
		},
		{
			name: "orphan entry without bykey or data",
			idx:  "vx-c2",
			breakIt: func(t *testing.T, db *gneiss.DB, idx string) {
				t.Helper()
				en, _, _ := idxBuckets(idx)
				ghost := []byte{4, 'z', 'e', 't', 'a', 0, 'g', 'h', 'o', 's', 't'}
				require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
					return tx.Bucket(en).Put(ghost, nil)
				}))
			},
			sentinel: gerr.ErrIdxCorrupt,
		},
		{
			name: "orphan bykey without data",
			idx:  "vx-c3",
			breakIt: func(t *testing.T, db *gneiss.DB, idx string) {
				t.Helper()
				_, by, _ := idxBuckets(idx)
				raw := []byte{5, 'a', 'l', 'p', 'h', 'a'}
				require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
					return tx.Bucket(by).Put([]byte("ghost"), raw)
				}))
			},
			sentinel: gerr.ErrIdxCorrupt,
		},
		{
			name: "bykey/data skew after bare put",
			idx:  "vx-c4",
			breakIt: func(t *testing.T, db *gneiss.DB, idx string) {
				t.Helper()
				require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
					return tx.Bucket([]byte("docs")).Put([]byte("k1"), []byte("omega"))
				}))
			},
			sentinel: gerr.ErrIdxCorrupt,
		},
		{
			name: "missing entry for live value",
			idx:  "vx-c5",
			breakIt: func(t *testing.T, db *gneiss.DB, idx string) {
				t.Helper()
				en, _, _ := idxBuckets(idx)
				live := []byte{5, 'a', 'l', 'p', 'h', 'a', 0, 'k', '1'}
				require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
					return tx.Bucket(en).Delete(live)
				}))
			},
			sentinel: gerr.ErrIdxCorrupt,
		},
		{
			name: "extra entry value outside bykey",
			idx:  "vx-c6",
			breakIt: func(t *testing.T, db *gneiss.DB, idx string) {
				t.Helper()
				en, _, _ := idxBuckets(idx)
				extra := []byte{4, 'z', 'e', 't', 'a', 0, 'k', '1'}
				require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
					return tx.Bucket(en).Put(extra, nil)
				}))
			},
			sentinel: gerr.ErrIdxCorrupt,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := seed(t, tc.idx)
			tc.breakIt(t, db, tc.idx)
			d, e, b, c := idxState(t, db, "docs", tc.idx)
			before := [4]int{d, e, b, c}
			var valBefore []byte
			require.NoError(t, db.View(func(tx *gneiss.Tx) error {
				valBefore = append([]byte(nil), tx.Bucket([]byte("docs")).Get([]byte("k1"))...)
				return nil
			}))
			err := db.VerifyIndex([]byte(tc.idx))
			requireE2Op(t, err, "idx-verify", tc.sentinel)
			require.NoError(t, db.View(func(tx *gneiss.Tx) error {
				verr := tx.VerifyIndex([]byte(tc.idx))
				require.ErrorIs(t, verr, tc.sentinel)
				var e2 *gneiss.E2Error
				require.True(t, errors.As(verr, &e2), "expected *E2Error, got %T", verr)
				require.Equal(t, "idx-verify", e2.Op)
				return nil
			}))
			checkUnchanged(t, db, tc.idx, before)
			require.NoError(t, db.View(func(tx *gneiss.Tx) error {
				require.Equal(t, valBefore, tx.Bucket([]byte("docs")).Get([]byte("k1")), "data bytes intact")
				return nil
			}))
		})
	}

	t.Run("missing extractor", func(t *testing.T) {
		db := idxOpenDB(t)
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			if _, err := tx.CreateBucketIfNotExists([]byte("docs")); err != nil {
				return err
			}
			return tx.CreateIndex([]byte("vx-noext"), []byte("docs"), gneiss.IndexOpts{VersionKey: "v1"})
		}))
		d, e, b, c := idxState(t, db, "docs", "vx-noext")
		before := [4]int{d, e, b, c}
		err := db.VerifyIndex([]byte("vx-noext"))
		requireE2Op(t, err, "idx-verify", gerr.ErrIdxNoExtractor)
		d, e, b, c = idxState(t, db, "docs", "vx-noext")
		require.Equal(t, before, [4]int{d, e, b, c}, "verifier must not write")
	})

	t.Run("failing extractor surfaces", func(t *testing.T) {
		db := seed(t, "vx-boom")
		boom := errors.New("boom")
		idxRegister(t, "vx-boom", func(_, _ []byte) ([]string, error) { return nil, boom })
		d, e, b, c := idxState(t, db, "docs", "vx-boom")
		before := [4]int{d, e, b, c}
		err := db.VerifyIndex([]byte("vx-boom"))
		require.ErrorIs(t, err, boom)
		var e2 *gneiss.E2Error
		require.True(t, errors.As(err, &e2), "expected *E2Error, got %T", err)
		require.Equal(t, "idx-verify", e2.Op)
		checkUnchanged(t, db, "vx-boom", before)
	})

	t.Run("missing index", func(t *testing.T) {
		db := idxOpenDB(t)
		err := db.VerifyIndex([]byte("vx-absent"))
		requireE2Op(t, err, "idx-verify", gerr.ErrBucketNotFound)
		err = db.View(func(tx *gneiss.Tx) error {
			return tx.VerifyIndex([]byte("vx-absent"))
		})
		requireE2Op(t, err, "idx-verify", gerr.ErrBucketNotFound)
	})

	t.Run("closed tx", func(t *testing.T) {
		db := idxOpenDB(t)
		tx, err := db.Begin(false)
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
		err = tx.VerifyIndex([]byte("vx-h"))
		requireE2Op(t, err, "idx-verify", gerr.ErrTxClosed)
	})
}
