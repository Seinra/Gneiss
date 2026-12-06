// Freeze pin L2: bare Bucket.Put MUST leave _idx_* / _fts_* sidecars
// untouched. The importer relies on write-bare-then-reindex (D4/D5), so
// this assumption is pinned here before any loader code exists.
package importsqlite_test

import (
	"encoding/json"
	"path/filepath"
	"testing"

	gneiss "github.com/Seinra/gneiss/v2"
)

func openTestDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, err := gneiss.Open(filepath.Join(t.TempDir(), "freeze.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func mustJSON(t *testing.T, v map[string]any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func countKeys(t *testing.T, b *gneiss.Bucket) int {
	t.Helper()
	n := 0
	if err := b.ForEach(func(k, v []byte) error { n++; return nil }); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestBarePutLeavesSidecarsUntouched proves the D4/D5 load strategy is
// sound: writing data rows with bare Bucket.Put does not maintain any
// secondary-index or FTS sidecar, so a post-load Reindex* is both
// necessary and sufficient.
func TestBarePutLeavesSidecarsUntouched(t *testing.T) {
	db := openTestDB(t)

	gneiss.RegisterExtract([]byte("byname"), func(key, val []byte) ([]string, error) {
		var obj map[string]any
		if err := json.Unmarshal(val, &obj); err != nil {
			return nil, err
		}
		s, _ := obj["name"].(string)
		if s == "" {
			return nil, nil
		}
		return []string{s}, nil
	})
	t.Cleanup(func() { gneiss.RegisterExtract([]byte("byname"), nil) })

	err := db.Update(func(tx *gneiss.Tx) error {
		data, err := tx.CreateBucketIfNotExists([]byte("users"))
		if err != nil {
			return err
		}
		if err := tx.CreateIndex([]byte("byname"), []byte("users"), gneiss.IndexOpts{VersionKey: "v1"}); err != nil {
			return err
		}
		if err := tx.CreateFTSIndex([]byte("docs")); err != nil {
			return err
		}
		// Bare write: the only write path the bulk loader uses.
		return data.Put([]byte("user:1"), mustJSON(t, map[string]any{"name": "ada", "age": 36}))
	})
	if err != nil {
		t.Fatal(err)
	}

	err = db.View(func(tx *gneiss.Tx) error {
		for _, name := range []string{"_idx_byname_entry", "_idx_byname_bykey", "_fts_docs_terms", "_fts_docs_docs"} {
			bkt := tx.Bucket([]byte(name))
			if bkt == nil {
				t.Fatalf("sidecar bucket %s missing: index creation must reserve it", name)
			}
			if n := countKeys(t, bkt); n != 0 {
				t.Fatalf("bare Put maintained sidecar %s: %d keys, want 0", name, n)
			}
		}
		// The stale sidecar must be *detectable*: VerifyIndex fails
		// closed on the unindexed row (proves reindex is necessary).
		if verr := tx.VerifyIndex([]byte("byname")); verr == nil {
			t.Fatal("VerifyIndex clean after bare Put: want mismatch (reindex necessary)")
		}
		// No TTL sidecars were created, so TTL verifies clean.
		if verr := tx.VerifyTTL([]byte("users")); verr != nil {
			t.Fatalf("VerifyTTL: %v", verr)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// And the rebuild path converges: reindex makes VerifyIndex clean
	// (proves reindex is sufficient).
	if err := db.Update(func(tx *gneiss.Tx) error {
		return tx.ReindexIndex([]byte("byname"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *gneiss.Tx) error {
		return tx.VerifyIndex([]byte("byname"))
	}); err != nil {
		t.Fatalf("VerifyIndex after ReindexIndex: %v", err)
	}
}
