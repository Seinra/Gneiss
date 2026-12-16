package gneiss_test

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
)

func openPosTestDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, err := gneiss.Open(filepath.Join(t.TempDir(), "ftspos.db"), 0o600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func posIndex(t *testing.T, db *gneiss.DB, name string, docs map[uint64]string) {
	t.Helper()
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		if err := tx.CreateFTSIndex([]byte(name)); err != nil {
			return err
		}
		for id, text := range docs {
			if err := tx.FTSIndex([]byte(name), id, text); err != nil {
				return err
			}
		}
		return nil
	}))
}

// T5 S2: phrase queries match only docs with consecutive positions.
func TestT5FTSPhrase(t *testing.T) {
	db := openPosTestDB(t)
	posIndex(t, db, "docs", map[uint64]string{
		1: "the quick brown fox jumps",
		2: "quick brown",
		3: "brown quick fox",
	})
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		res, err := tx.FTSSearchPhrase([]byte("docs"), "quick brown")
		require.NoError(t, err)
		require.Len(t, res, 2)
		ids := []uint64{res[0].RowID, res[1].RowID}
		require.Contains(t, ids, uint64(1))
		require.Contains(t, ids, uint64(2))

		none, err := tx.FTSSearchPhrase([]byte("docs"), "fox quick")
		require.NoError(t, err)
		require.Empty(t, none)

		single, err := tx.FTSSearchPhrase([]byte("docs"), "jumps")
		require.NoError(t, err)
		require.Len(t, single, 1)
		require.Equal(t, uint64(1), single[0].RowID)
		return nil
	}))
}

// T5 S2: reindex replaces positions (stale phrase matches disappear).
func TestT5FTSPhraseReindexReplaces(t *testing.T) {
	db := openPosTestDB(t)
	posIndex(t, db, "docs", map[uint64]string{1: "quick brown fox"})
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.FTSIndex([]byte("docs"), 1, "slow green turtle")
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		old, err := tx.FTSSearchPhrase([]byte("docs"), "quick brown")
		require.NoError(t, err)
		require.Empty(t, old)
		fresh, err := tx.FTSSearchPhrase([]byte("docs"), "slow green")
		require.NoError(t, err)
		require.Len(t, fresh, 1)
		return nil
	}))
}

// T5 S2: snippets center on the first query-term occurrence with
// highlight markers.
func TestT5FTSSnippet(t *testing.T) {
	db := openPosTestDB(t)
	posIndex(t, db, "docs", map[uint64]string{
		1: "alpha beta gamma delta epsilon zeta eta theta",
	})
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		snip, err := tx.FTSSnippet([]byte("docs"), 1, "delta", "alpha beta gamma delta epsilon zeta eta theta", 2)
		require.NoError(t, err)
		require.Contains(t, snip, "**delta**")
		require.Contains(t, snip, "gamma")
		require.Contains(t, snip, "epsilon")

		_, err = tx.FTSSnippet([]byte("docs"), 1, "missing-term-xyz", "alpha beta gamma", 2)
		require.ErrorIs(t, err, gneiss.ErrFTSNoMatch)
		_, err = tx.FTSSnippet([]byte("docs"), 99, "delta", "alpha beta", 2)
		require.ErrorIs(t, err, gneiss.ErrFTSNoMatch)
		return nil
	}))
}

// T5 S2: indexes without positional postings (pre-v2) fail closed on
// the positional paths with the same reindex sentinel.
func TestT5FTSPositionalNeedsReindex(t *testing.T) {
	db := openPosTestDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		if err := tx.CreateFTSIndex([]byte("old")); err != nil {
			return err
		}
		// Simulate a pre-v2 index: version stamped old, no pos bucket.
		cfg := tx.Bucket([]byte("_fts_old_cfg"))
		if cfg == nil {
			t.Fatal("cfg bucket missing")
		}
		if err := cfg.Put([]byte("tokenizerVersion"), []byte("snowball-es-v1")); err != nil {
			return err
		}
		return tx.DeleteBucket([]byte("_fts_old_pos"))
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, err := tx.FTSSearchPhrase([]byte("old"), "anything here")
		require.ErrorIs(t, err, gneiss.ErrNeedsReindex)
		_, err = tx.FTSSnippet([]byte("old"), 1, "anything", "anything here", 2)
		require.ErrorIs(t, err, gneiss.ErrNeedsReindex)
		return nil
	}))
}

// T5 fix: FTSDelete prunes positional postings; delete clears phrase +
// snippet and drops the orphaned pos term key.
func TestT5FTSDeleteClearsPositions(t *testing.T) {
	db := openPosTestDB(t)
	posIndex(t, db, "docs", map[uint64]string{1: "quick brown fox", 2: "quick brown"})
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.FTSDelete([]byte("docs"), 1)
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		res, err := tx.FTSSearch([]byte("docs"), "fox")
		require.NoError(t, err)
		require.Empty(t, res)
		pres, err := tx.FTSSearchPhrase([]byte("docs"), "quick brown")
		require.NoError(t, err)
		require.Len(t, pres, 1)
		require.Equal(t, uint64(2), pres[0].RowID)
		_, err = tx.FTSSnippet([]byte("docs"), 1, "quick", "quick brown fox", 2)
		require.ErrorIs(t, err, gneiss.ErrFTSNoMatch)
		posBkt := tx.Bucket([]byte("_fts_docs_pos"))
		require.NotNil(t, posBkt)
		count := 0
		require.NoError(t, posBkt.ForEach(func(k, v []byte) error {
			count++
			return nil
		}))
		require.Equal(t, 2, count)
		return nil
	}))
}

// T5 fix: pre-v2 FTSDelete fails closed with the reindex sentinel.
func TestT5FTSDeletePreV2FailClosed(t *testing.T) {
	db := openPosTestDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		if err := tx.CreateFTSIndex([]byte("old")); err != nil {
			return err
		}
		cfg := tx.Bucket([]byte("_fts_old_cfg"))
		if cfg == nil {
			t.Fatal("cfg bucket missing")
		}
		if err := cfg.Put([]byte("tokenizerVersion"), []byte("snowball-es-v1")); err != nil {
			return err
		}
		return tx.DeleteBucket([]byte("_fts_old_pos"))
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		err := tx.FTSDelete([]byte("old"), 1)
		require.ErrorIs(t, err, gneiss.ErrNeedsReindex)
		return nil
	}))
}

// T5 fix: same-length divergent caller text fails closed.
func TestT5FTSSnippetDivergentSameLength(t *testing.T) {
	db := openPosTestDB(t)
	posIndex(t, db, "docs", map[uint64]string{1: "alpha beta gamma"})
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, err := tx.FTSSnippet([]byte("docs"), 1, "beta", "alpha delta gamma", 1)
		require.ErrorIs(t, err, gneiss.ErrFTSNoMatch)
		return nil
	}))
}

// T5 S2: ReindexFTSClear also clears positional postings; re-adding
// restores phrase search.
func TestT5FTSReindexClearsPositions(t *testing.T) {
	db := openPosTestDB(t)
	posIndex(t, db, "docs", map[uint64]string{1: "quick brown fox"})
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.ReindexFTSClear([]byte("docs"))
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		res, err := tx.FTSSearchPhrase([]byte("docs"), "quick brown")
		require.NoError(t, err)
		require.Empty(t, res)
		return nil
	}))
	posIndex(t, db, "docs", map[uint64]string{1: "quick brown fox"})
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		res, err := tx.FTSSearchPhrase([]byte("docs"), "quick brown")
		require.NoError(t, err)
		require.Len(t, res, 1)
		return nil
	}))
}
