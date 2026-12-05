package gneiss_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	gerr "github.com/Seinra/gneiss/v2/errors"
)

func mustFTS(err error) {
	if err != nil {
		panic(err)
	}
}

func ExampleDB_FTSSearch_spanish() {
	dir, err := os.MkdirTemp("", "fts-example")
	mustFTS(err)
	defer func() { mustFTS(os.RemoveAll(dir)) }()
	db, err := gneiss.Open(filepath.Join(dir, "ex.db"), 0600, nil)
	mustFTS(err)
	defer func() { mustFTS(db.Close()) }()
	mustFTS(db.CreateFTSIndex([]byte("docs")))
	mustFTS(db.FTSIndex([]byte("docs"), 1, "correr"))
	mustFTS(db.FTSIndex([]byte("docs"), 2, "corriendo"))
	res, err := db.FTSSearch([]byte("docs"), "corre")
	mustFTS(err)
	fmt.Println(len(res))
	// Output: 2
}

func openFTSTestDB(t *testing.T) (*gneiss.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fts.db")
	db, err := gneiss.Open(path, 0600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db, path
}

func ftsRowIDs(results []gneiss.FTSResult) []uint64 {
	ids := make([]uint64, 0, len(results))
	for _, r := range results {
		ids = append(ids, r.RowID)
	}
	return ids
}

func TestFTSRoundtrip(t *testing.T) {
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))

	docs := map[uint64]string{
		1: "hello world",
		2: "hello gneiss",
		3: "unrelated text here",
	}
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		for id, text := range docs {
			if err := tx.FTSIndex([]byte("docs"), id, text); err != nil {
				return err
			}
		}
		return nil
	}))

	cases := []struct {
		name  string
		query string
		want  []uint64
	}{
		{name: "shared term matches both", query: "hello", want: []uint64{1, 2}},
		{name: "unique term matches one", query: "world", want: []uint64{1}},
		{name: "case-insensitive", query: "HELLO", want: []uint64{1, 2}},
		{name: "separator splits query", query: "hello-world", want: []uint64{1, 2}},
		{name: "unknown term matches none", query: "missing", want: []uint64{}},
		{name: "empty query matches none", query: "", want: []uint64{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got []gneiss.FTSResult
			require.NoError(t, db.View(func(tx *gneiss.Tx) error {
				var err error
				got, err = tx.FTSSearch([]byte("docs"), tc.query)
				return err
			}))
			require.ElementsMatch(t, tc.want, ftsRowIDs(got))
		})
	}
}

func TestFTSDeletePrunesPostings(t *testing.T) {
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "alpha beta"))
	require.NoError(t, db.FTSIndex([]byte("docs"), 2, "alpha beta"))

	require.NoError(t, db.FTSDelete([]byte("docs"), 1))

	got, err := db.FTSSearch([]byte("docs"), "alpha")
	require.NoError(t, err)
	require.Equal(t, []uint64{2}, ftsRowIDs(got))

	// Deleting the last posting prunes the term key itself.
	require.NoError(t, db.FTSDelete([]byte("docs"), 2))
	got, err = db.FTSSearch([]byte("docs"), "alpha")
	require.NoError(t, err)
	require.Empty(t, got)
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		terms := tx.Bucket([]byte("_fts_docs_terms"))
		require.NotNil(t, terms)
		require.Nil(t, terms.Get([]byte("alpha")))
		require.Nil(t, terms.Get([]byte("beta")))
		return nil
	}))

	// Deleting an unknown rowid is idempotent.
	require.NoError(t, db.FTSDelete([]byte("docs"), 99))
}

func TestFTSBM25OrdersByTF(t *testing.T) {
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "dog cat"))
	require.NoError(t, db.FTSIndex([]byte("docs"), 2, "dog dog dog cat"))

	got, err := db.FTSSearch([]byte("docs"), "dog")
	require.NoError(t, err)
	require.Equal(t, []uint64{2, 1}, ftsRowIDs(got))
	require.Greater(t, got[0].Score, got[1].Score)
}

func TestFTSTieBreaksByRowID(t *testing.T) {
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.FTSIndex([]byte("docs"), 11, "same same"))
	require.NoError(t, db.FTSIndex([]byte("docs"), 10, "same same"))

	got, err := db.FTSSearch([]byte("docs"), "same")
	require.NoError(t, err)
	require.Equal(t, []uint64{10, 11}, ftsRowIDs(got))
}

func TestFTSReindexReplaces(t *testing.T) {
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "apple"))

	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "orange"))

	got, err := db.FTSSearch([]byte("docs"), "apple")
	require.NoError(t, err)
	require.Empty(t, got)
	got, err = db.FTSSearch([]byte("docs"), "orange")
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, ftsRowIDs(got))
}

func TestFTSCJKLimitation(t *testing.T) {
	// DOCUMENTADO FUERA DE SCOPE (S5): CJK corre como tokens (IsLetter los
	// agrupa); sin claim de calidad, solo garantia de no-crash. El run completo
	// es el token: la subcadena no matchea, el token exacto si.
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "日本語テスト"))

	got, err := db.FTSSearch([]byte("docs"), "日本語")
	require.NoError(t, err)
	require.Empty(t, got)

	got, err = db.FTSSearch([]byte("docs"), "日本語テスト")
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, ftsRowIDs(got))
}

func TestFTSPersistAndCheck(t *testing.T) {
	db, path := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "persistent hello"))
	require.NoError(t, db.FTSIndex([]byte("docs"), 2, "hello again hello"))
	require.NoError(t, db.Close())

	db2, err := gneiss.Open(path, 0600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db2.Close() })

	got, err := db2.FTSSearch([]byte("docs"), "hello")
	require.NoError(t, err)
	require.Equal(t, []uint64{2, 1}, ftsRowIDs(got))

	require.NoError(t, db2.View(func(tx *gneiss.Tx) error {
		for chkErr := range tx.Check() {
			return chkErr
		}
		return nil
	}))
}

func TestFTSMissingIndexFailsClosed(t *testing.T) {
	db, _ := openFTSTestDB(t)

	err := db.FTSIndex([]byte("nope"), 1, "hello")
	require.True(t, errors.Is(err, gerr.ErrBucketNotFound), "expected ErrBucketNotFound, got %v", err)

	err = db.FTSDelete([]byte("nope"), 1)
	require.True(t, errors.Is(err, gerr.ErrBucketNotFound), "expected ErrBucketNotFound, got %v", err)

	_, err = db.FTSSearch([]byte("nope"), "hello")
	require.True(t, errors.Is(err, gerr.ErrBucketNotFound), "expected ErrBucketNotFound, got %v", err)
}

func TestFTSWriteInReadTxFails(t *testing.T) {
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		err := tx.FTSIndex([]byte("docs"), 1, "hello")
		require.True(t, errors.Is(err, gerr.ErrTxNotWritable), "expected ErrTxNotWritable, got %v", err)
		err = tx.FTSDelete([]byte("docs"), 1)
		require.True(t, errors.Is(err, gerr.ErrTxNotWritable), "expected ErrTxNotWritable, got %v", err)
		return nil
	}))
}

func TestFTSAtomicWithAppPut(t *testing.T) {
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))

	// El índice es explícito: el app escribe su dato y el FTS en la
	// misma tx, así ambos son atómicos sin auto-trigger en el write path.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("app"))
		if err != nil {
			return err
		}
		if err := b.Put([]byte("user:1"), []byte("hello world")); err != nil {
			return err
		}
		return tx.FTSIndex([]byte("docs"), 1, "hello world")
	}))

	got, err := db.FTSSearch([]byte("docs"), "hello")
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, ftsRowIDs(got))
}

// TestFTSMalformedPostingsFailClosed pins the fail-closed decode branches
// (ftsDecodePostings rowid/tf): hand-corrupted posting bytes must surface
// an error from Search, never a panic and never silent garbage.
func TestFTSMalformedPostingsFailClosed(t *testing.T) {
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "alpha beta"))

	// Corrupt every term posting with undecodable bytes (0xFF alone is not
	// a complete uvarint). Collect keys first: no mutation mid-iteration.
	var keys [][]byte
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		terms := tx.Bucket([]byte("_fts_docs_terms"))
		require.NotNil(t, terms)
		return terms.ForEach(func(k, v []byte) error {
			keys = append(keys, append([]byte(nil), k...))
			return nil
		})
	}))
	require.NotEmpty(t, keys, "expected at least one indexed term")
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		terms := tx.Bucket([]byte("_fts_docs_terms"))
		for _, k := range keys {
			if err := terms.Put(k, []byte{0xff}); err != nil {
				return err
			}
		}
		return nil
	}))

	var serr error
	require.NotPanics(t, func() {
		_ = db.View(func(tx *gneiss.Tx) error {
			_, serr = tx.FTSSearch([]byte("docs"), "alpha")
			return nil
		})
	})
	require.Error(t, serr, "corrupt postings must fail closed with an error")
}

func TestFTSSpanishStemmingConverges(t *testing.T) {
	// Pines exactos del probe (TestStemProbe*): correr/corriendo/corre => corr;
	// cancion/canción/canciones => cancion; agresivo/agresiva/agresividad => agres.
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "correr"))
	require.NoError(t, db.FTSIndex([]byte("docs"), 2, "corriendo"))
	require.NoError(t, db.FTSIndex([]byte("docs"), 3, "corre"))
	for _, q := range []string{"correr", "corriendo", "corre", "corr"} {
		got, err := db.FTSSearch([]byte("docs"), q)
		require.NoError(t, err, "query %q", q)
		require.ElementsMatch(t, []uint64{1, 2, 3}, ftsRowIDs(got), "query %q", q)
	}
	require.NoError(t, db.CreateFTSIndex([]byte("songs")))
	require.NoError(t, db.FTSIndex([]byte("songs"), 1, "canción"))
	require.NoError(t, db.FTSIndex([]byte("songs"), 2, "cancion"))
	require.NoError(t, db.FTSIndex([]byte("songs"), 3, "canciones"))
	for _, q := range []string{"cancion", "canción", "canciones"} {
		got, err := db.FTSSearch([]byte("songs"), q)
		require.NoError(t, err, "query %q", q)
		require.ElementsMatch(t, []uint64{1, 2, 3}, ftsRowIDs(got), "query %q", q)
	}
	require.NoError(t, db.CreateFTSIndex([]byte("aggr")))
	require.NoError(t, db.FTSIndex([]byte("aggr"), 1, "agresivo"))
	require.NoError(t, db.FTSIndex([]byte("aggr"), 2, "agresiva"))
	require.NoError(t, db.FTSIndex([]byte("aggr"), 3, "agresividad"))
	for _, q := range []string{"agresivo", "agresiva", "agresividad", "agres"} {
		got, err := db.FTSSearch([]byte("aggr"), q)
		require.NoError(t, err, "query %q", q)
		require.ElementsMatch(t, []uint64{1, 2, 3}, ftsRowIDs(got), "query %q", q)
	}
	require.NoError(t, db.FTSIndex([]byte("aggr"), 4, "agresor"))
	got, err := db.FTSSearch([]byte("aggr"), "agresor")
	require.NoError(t, err)
	require.Equal(t, []uint64{4}, ftsRowIDs(got))
}

func TestFTSVersionMismatchFailClosed(t *testing.T) {
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "hola mundo"))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		cfg := tx.Bucket([]byte("_fts_docs_cfg"))
		if cfg == nil {
			return errors.New("missing cfg")
		}
		return cfg.Delete([]byte("tokenizerVersion"))
	}))
	err := db.FTSIndex([]byte("docs"), 2, "hola")
	require.True(t, errors.Is(err, gneiss.ErrNeedsReindex), "expected ErrNeedsReindex, got %v", err)
	_, err = db.FTSSearch([]byte("docs"), "hola")
	require.True(t, errors.Is(err, gneiss.ErrNeedsReindex), "expected ErrNeedsReindex, got %v", err)
	_, err = db.FTSSearch([]byte("docs"), "hola")
	require.True(t, errors.Is(err, gneiss.ErrNeedsReindex), "second attempt must still fail-closed")
	require.False(t, errors.Is(err, gerr.ErrBucketNotFound))
}

func TestFTSReindexClearRoundtrip(t *testing.T) {
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "correr"))
	require.NoError(t, db.FTSIndex([]byte("docs"), 2, "canción"))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("_fts_docs_cfg")).Delete([]byte("tokenizerVersion"))
	}))
	_, err := db.FTSSearch([]byte("docs"), "correr")
	require.True(t, errors.Is(err, gneiss.ErrNeedsReindex))
	require.NoError(t, db.ReindexFTSClear([]byte("docs")))
	got, err := db.FTSSearch([]byte("docs"), "correr")
	require.NoError(t, err)
	require.Empty(t, got)
	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "correr"))
	require.NoError(t, db.FTSIndex([]byte("docs"), 2, "canción"))
	got, err = db.FTSSearch([]byte("docs"), "corriendo")
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, ftsRowIDs(got))
	got, err = db.FTSSearch([]byte("docs"), "cancion")
	require.NoError(t, err)
	require.Equal(t, []uint64{2}, ftsRowIDs(got))
}

func TestFTSReindexClearFailsClosed(t *testing.T) {
	// Repair-path pins: missing index → ErrBucketNotFound; read-only tx →
	// ErrTxNotWritable. Fail-closed, no retry without fixing the cause.
	db, _ := openFTSTestDB(t)
	err := db.ReindexFTSClear([]byte("nope"))
	require.True(t, errors.Is(err, gerr.ErrBucketNotFound), "expected ErrBucketNotFound, got %v", err)

	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		err := tx.ReindexFTSClear([]byte("docs"))
		require.True(t, errors.Is(err, gerr.ErrTxNotWritable), "expected ErrTxNotWritable, got %v", err)
		return nil
	}))
}

func TestFTSTokenEdgeCasesNoCrash(t *testing.T) {
	// DOCUMENTED no-crash pins (no quality claim): invalid UTF-8,
	// numeric-only y punctuation-only no deben panicar; queries sin tokens
	// devuelven vacio.
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	invalid := string([]byte{0xff, 0xfe})
	require.NotPanics(t, func() {
		require.NoError(t, db.FTSIndex([]byte("docs"), 1, invalid))
		require.NoError(t, db.FTSIndex([]byte("docs"), 2, "123 456"))
		require.NoError(t, db.FTSIndex([]byte("docs"), 3, "!!! ..."))
		require.NoError(t, db.FTSIndex([]byte("docs"), 4, ""))
	})
	var got []gneiss.FTSResult
	var err error
	require.NotPanics(t, func() {
		got, err = db.FTSSearch([]byte("docs"), "!!! ...")
	})
	require.NoError(t, err)
	require.Empty(t, got)
	require.NotPanics(t, func() {
		got, err = db.FTSSearch([]byte("docs"), "")
	})
	require.NoError(t, err)
	require.Empty(t, got)
	require.NotPanics(t, func() {
		got, err = db.FTSSearch([]byte("docs"), invalid)
	})
	require.NoError(t, err)
	require.Empty(t, got)
	require.NotPanics(t, func() {
		got, err = db.FTSSearch([]byte("docs"), "123")
	})
	require.NoError(t, err)
	require.Equal(t, []uint64{2}, ftsRowIDs(got))
}

func TestFTSCorruptCfgFailClosed(t *testing.T) {
	// R2-001 pin: corrupt _cfg counter (truncated uvarint 0xFF) must
	// fail-closed with ErrNeedsReindex, not swallow to 0. Version key
	// stays intact to isolate the counter-decode path (a missing
	// version would already fail via ftsCheckTokenizerVersion).
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "hola mundo"))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		cfg := tx.Bucket([]byte("_fts_docs_cfg"))
		if cfg == nil {
			return errors.New("missing cfg")
		}
		return cfg.Put([]byte("docs"), []byte{0xFF})
	}))
	_, err := db.FTSSearch([]byte("docs"), "hola")
	require.True(t, errors.Is(err, gneiss.ErrNeedsReindex), "FTSSearch corrupt docs: expected ErrNeedsReindex, got %v", err)
}

func TestFTSCreateCorruptCfgFailClosed(t *testing.T) {
	// R2-001 pin (fresh-stamp path, fts.go CreateFTSIndex): corrupt docs
	// counter + missing version must fail-closed, not stamp a fresh
	// version over suspect metadata.
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "hola mundo"))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		cfg := tx.Bucket([]byte("_fts_docs_cfg"))
		if cfg == nil {
			return errors.New("missing cfg")
		}
		if err := cfg.Delete([]byte("tokenizerVersion")); err != nil {
			return err
		}
		return cfg.Put([]byte("docs"), []byte{0xFF})
	}))
	err := db.CreateFTSIndex([]byte("docs"))
	require.True(t, errors.Is(err, gneiss.ErrNeedsReindex), "CreateFTSIndex corrupt docs: expected ErrNeedsReindex, got %v", err)
}

func TestFTSIndexCorruptCfgFailClosed(t *testing.T) {
	// R3-001 pin: corrupt _cfg counter on the write path must fail-closed
	// with ErrNeedsReindex, not index over suspect metadata.
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "hola mundo"))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		cfg := tx.Bucket([]byte("_fts_docs_cfg"))
		if cfg == nil {
			return errors.New("missing cfg")
		}
		return cfg.Put([]byte("docs"), []byte{0xFF})
	}))
	err := db.FTSIndex([]byte("docs"), 2, "hola mundo")
	require.True(t, errors.Is(err, gneiss.ErrNeedsReindex), "FTSIndex corrupt docs: expected ErrNeedsReindex, got %v", err)
}

func TestFTSDeleteCorruptCfgFailClosed(t *testing.T) {
	// R3-002 pin: corrupt _cfg counter on the delete path must fail-closed
	// with ErrNeedsReindex.
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.FTSIndex([]byte("docs"), 1, "hola mundo"))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		cfg := tx.Bucket([]byte("_fts_docs_cfg"))
		if cfg == nil {
			return errors.New("missing cfg")
		}
		return cfg.Put([]byte("docs"), []byte{0xFF})
	}))
	err := db.FTSDelete([]byte("docs"), 1)
	require.True(t, errors.Is(err, gneiss.ErrNeedsReindex), "FTSDelete corrupt docs: expected ErrNeedsReindex, got %v", err)
}

func TestFTSCreateCorruptTokensCfgFailClosed(t *testing.T) {
	// R3-003 pin: corrupt tokens counter with missing version and zero docs
	// must fail-closed, not stamp the version and report success.
	db, _ := openFTSTestDB(t)
	require.NoError(t, db.CreateFTSIndex([]byte("docs")))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		cfg := tx.Bucket([]byte("_fts_docs_cfg"))
		if cfg == nil {
			return errors.New("missing cfg")
		}
		if err := cfg.Delete([]byte("tokenizerVersion")); err != nil {
			return err
		}
		return cfg.Put([]byte("tokens"), []byte{0xFF})
	}))
	err := db.CreateFTSIndex([]byte("docs"))
	require.True(t, errors.Is(err, gneiss.ErrNeedsReindex), "CreateFTSIndex corrupt tokens: expected ErrNeedsReindex, got %v", err)
}
