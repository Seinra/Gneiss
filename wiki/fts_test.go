package wiki_test

// T3 (S1-S3, D5, acta Log L16): positional FTS over wiki page
// fields. One composed index per namespace (Title + Tags + Body)
// lives in the substrate; rowids are the deterministic
// RowIDForPath(path), persisted as fts_rowid and resolved back to
// pages through the by_fts_rowid index. BM25 weights/rerank stay
// consumer-side — Search/SearchPhrase/SearchQ only generate
// candidates in substrate score order.
//
// RED applicability: new behavior with runnable deterministic
// tests through the public wiki surface — RED-first applies.
// These tests were written and observed failing (missing symbols)
// before any implementation existed.
//
// Sequential like wiki_test.go (process-global index registry, no
// t.Parallel), a unique namespace per test, TempDir DBs via the
// wiki-prefixed helpers from wiki_test.go.

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	gerr "github.com/Seinra/gneiss/v2/errors"
	"github.com/Seinra/gneiss/v2/records"
	"github.com/Seinra/gneiss/v2/wiki"
)

func wikiFTSSearchVerdict(t *testing.T, db *gneiss.DB, namespace, query string) ([]wiki.SearchHit, error) {
	t.Helper()
	var out []wiki.SearchHit
	var errSearch error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		out, errSearch = wiki.Search(tx, namespace, query)
		return nil
	}))
	return out, errSearch
}

func wikiFTSSearch(t *testing.T, db *gneiss.DB, namespace, query string) []wiki.SearchHit {
	t.Helper()
	out, errSearch := wikiFTSSearchVerdict(t, db, namespace, query)
	require.NoError(t, errSearch, "Search(%q)", query)
	return out
}

func wikiFTSSearchPhraseVerdict(t *testing.T, db *gneiss.DB, namespace, phrase string) ([]wiki.SearchHit, error) {
	t.Helper()
	var out []wiki.SearchHit
	var errSearch error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		out, errSearch = wiki.SearchPhrase(tx, namespace, phrase)
		return nil
	}))
	return out, errSearch
}

func wikiFTSSearchPhrase(t *testing.T, db *gneiss.DB, namespace, phrase string) []wiki.SearchHit {
	t.Helper()
	out, errSearch := wikiFTSSearchPhraseVerdict(t, db, namespace, phrase)
	require.NoError(t, errSearch, "SearchPhrase(%q)", phrase)
	return out
}

func wikiFTSSearchQVerdict(t *testing.T, db *gneiss.DB, namespace string, query gneiss.FTSQuery) ([]wiki.SearchHit, error) {
	t.Helper()
	var out []wiki.SearchHit
	var errSearch error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		out, errSearch = wiki.SearchQ(tx, namespace, query)
		return nil
	}))
	return out, errSearch
}

func wikiFTSSearchQ(t *testing.T, db *gneiss.DB, namespace string, query gneiss.FTSQuery) []wiki.SearchHit {
	t.Helper()
	out, errSearch := wikiFTSSearchQVerdict(t, db, namespace, query)
	require.NoError(t, errSearch, "SearchQ(%+v)", query)
	return out
}

func wikiFTSHitPaths(hits []wiki.SearchHit) []string {
	paths := make([]string, 0, len(hits))
	for _, hit := range hits {
		paths = append(paths, hit.Page.Path)
	}
	return paths
}

// Ingest the whole real producer fixture through PutPage (which
// also maintains FTS in the same tx) and pin the search surface:
// OR search over the composed title/tags/body text finds exactly
// the two substrate pages with substrate scores, the positional
// phrase search finds the graph-substrate page, and the builder
// query excludes by token.
func TestWikiFTSSearchFindsFixturePages(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-fts-fixture"
	wikiRegister(t, namespace)

	fixture := wikiLoadFixture(t)
	require.Len(t, fixture.Pages, 4)
	for _, fixturePage := range fixture.Pages {
		wikiPutPage(t, db, namespace, wikiProducerPage(fixturePage))
	}

	// "substrate" occurs in the graph-substrate-notes title/body
	// and in both substrate pages' tags, and in no other fixture
	// page field — the hit set is exactly those two pages.
	substrateHits := wikiFTSSearch(t, db, namespace, "substrate")
	require.ElementsMatch(t,
		[]string{"wiki/codegraph-schema.md", "wiki/graph-substrate-notes.md"},
		wikiFTSHitPaths(substrateHits), "Search(substrate) paths")
	require.Len(t, substrateHits, 2)
	for hitIndex, hit := range substrateHits {
		require.Positive(t, hit.Score, "hit %s score must be > 0", hit.Page.Path)
		if hitIndex > 0 {
			require.LessOrEqual(t, hit.Score, substrateHits[hitIndex-1].Score,
				"scores must be non-increasing in returned (substrate) order")
		}
		// Each hit resolves to the live page GetPage returns, and
		// carries the deterministic rowid of its path.
		storedPage, found := wikiGetPage(t, db, namespace, hit.Page.Path)
		require.True(t, found, "hit path %s must be a live page", hit.Page.Path)
		require.Equal(t, storedPage, hit.Page, "hit page for %s", hit.Page.Path)
		require.Equal(t, wiki.RowIDForPath(hit.Page.Path), hit.Page.FTSRowID, "FTSRowID for %s", hit.Page.Path)
		require.NotZero(t, hit.Page.FTSRowID, "FTSRowID for %s", hit.Page.Path)
	}

	// Positional phrase: "graph substrate" is consecutive in the
	// graph-substrate-notes title/body and nowhere else ("codegraph"
	// is a single token, never the token "graph").
	phraseHits := wikiFTSSearchPhrase(t, db, namespace, "graph substrate")
	require.Equal(t, []string{"wiki/graph-substrate-notes.md"}, wikiFTSHitPaths(phraseHits), "SearchPhrase(graph substrate)")

	// Builder query: All=["substrate"] Not=["graph"].
	//
	// Term choice verified against the fixture bodies: the token
	// "edges" occurs in BOTH substrate pages (graph-substrate-notes
	// body "edges as data"; codegraph-schema body "stored edges"),
	// so Not=["edges"] would exclude both All-hits and would not
	// discriminate the edges page at all (All already excludes
	// it). The token "graph" occurs only in graph-substrate-notes
	// among the substrate hits, so Not=["graph"] removes exactly
	// that one and leaves the codegraph-schema page.
	builderHits := wikiFTSSearchQ(t, db, namespace, gneiss.FTSQuery{
		All: []string{"substrate"},
		Not: []string{"graph"},
	})
	require.Equal(t, []string{"wiki/codegraph-schema.md"}, wikiFTSHitPaths(builderHits), "SearchQ(All=substrate, Not=graph)")
}

// Lifecycle through the public surface: PutPage indexes, a
// same-path replace prunes the old postings (rowid stable), and
// DeletePage removes the postings — all in the caller's tx.
func TestWikiFTSLifecycleReplaceAndDelete(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-fts-lifecycle"
	wikiRegister(t, namespace)

	const path = "wiki/fts-lifecycle.md"
	page := wiki.Page{
		Path:   path,
		Title:  "Lifecycle Notes",
		Status: "draft",
		Body:   "alpha beta gamma",
	}
	wikiPutPage(t, db, namespace, page)

	alphaHits := wikiFTSSearch(t, db, namespace, "alpha")
	require.Equal(t, []string{path}, wikiFTSHitPaths(alphaHits), "Search(alpha) after put")
	require.Equal(t, wiki.RowIDForPath(path), alphaHits[0].Page.FTSRowID)
	stableRowID := alphaHits[0].Page.FTSRowID
	require.Equal(t, stableRowID, wiki.RowIDForPath(path))

	replaced := page
	replaced.Body = "delta epsilon"
	wikiPutPage(t, db, namespace, replaced)

	require.Empty(t, wikiFTSSearch(t, db, namespace, "alpha"), "Search(alpha) after replace must be empty (old postings pruned)")
	deltaHits := wikiFTSSearch(t, db, namespace, "delta")
	require.Equal(t, []string{path}, wikiFTSHitPaths(deltaHits), "Search(delta) after replace")
	require.Equal(t, stableRowID, deltaHits[0].Page.FTSRowID, "rowid must be stable across replace")

	storedPage, found := wikiGetPage(t, db, namespace, path)
	require.True(t, found)
	require.Equal(t, stableRowID, storedPage.FTSRowID, "stored rowid must be stable across replace")

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return wiki.DeletePage(tx, namespace, path)
	}))
	require.Empty(t, wikiFTSSearch(t, db, namespace, "delta"), "Search(delta) after delete must be empty")

	wikiPutPage(t, db, namespace, replaced)
	require.Equal(t, []string{path}, wikiFTSHitPaths(wikiFTSSearch(t, db, namespace, "delta")), "Search(delta) after re-put")

	// A body holding one letter run longer than the engine key
	// limit (a giant unbroken token) still puts and round-trips
	// (Body is uncapped payload, D2): the substrate term-key bound
	// segments only the over-limit run in the indexed text, so the
	// page's ordinary tokens stay searchable.
	const giantPath = "wiki/fts-giant-token.md"
	giantBody := strings.Repeat("z", gneiss.MaxKeySize+5000) + " seekword"
	wikiPutPage(t, db, namespace, wiki.Page{
		Path:   giantPath,
		Title:  "Giant Token",
		Status: "draft",
		Body:   giantBody,
	})
	gotGiant, foundGiant := wikiGetPage(t, db, namespace, giantPath)
	require.True(t, foundGiant)
	require.Equal(t, giantBody, gotGiant.Body, "giant-token body must round-trip verbatim")
	require.Equal(t, []string{giantPath}, wikiFTSHitPaths(wikiFTSSearch(t, db, namespace, "seekword")), "ordinary token beside a giant run must stay searchable")
}

// A registered namespace that never saw a put has no FTS index:
// reads fail closed with the substrate sentinel wrapped, until
// EnsureFTSIndex creates the (empty) index in a write tx.
func TestWikiFTSEmptyAndMissingIndex(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-fts-empty"
	wikiRegister(t, namespace)

	_, errSearch := wikiFTSSearchVerdict(t, db, namespace, "anything")
	require.ErrorIs(t, errSearch, gerr.ErrBucketNotFound, "Search on missing index: got %v", errSearch)

	_, errPhrase := wikiFTSSearchPhraseVerdict(t, db, namespace, "anything")
	require.ErrorIs(t, errPhrase, gerr.ErrBucketNotFound, "SearchPhrase on missing index: got %v", errPhrase)

	_, errQuery := wikiFTSSearchQVerdict(t, db, namespace, gneiss.FTSQuery{Any: []string{"anything"}})
	require.ErrorIs(t, errQuery, gerr.ErrBucketNotFound, "SearchQ on missing index: got %v", errQuery)

	// Ensure requires a writable tx (wiki.ErrTxNotWritable
	// checked before delegating, like every other wiki write).
	var errEnsureRead error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		errEnsureRead = wiki.EnsureFTSIndex(tx, namespace)
		return nil
	}))
	require.ErrorIs(t, errEnsureRead, wiki.ErrTxNotWritable, "EnsureFTSIndex in read tx: got %v", errEnsureRead)

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return wiki.EnsureFTSIndex(tx, namespace)
	}))

	hits, errAfterEnsure := wikiFTSSearchVerdict(t, db, namespace, "anything")
	require.NoError(t, errAfterEnsure, "Search after EnsureFTSIndex: got %v", errAfterEnsure)
	require.Empty(t, hits, "Search on an ensured-but-empty index must be empty")
}

// Rowid discipline mirrors the body_sha256 discipline: a wrong
// caller-supplied rowid refuses the put with nothing written; a
// correct one is accepted; a hand-written payload without
// fts_rowid decodes with the computed fill; a present-but-wrong
// fts_rowid fails closed.
func TestWikiFTSRowIDDiscipline(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-fts-rowid"
	wikiRegister(t, namespace)

	putErr := func(page wiki.Page) error {
		return db.Update(func(tx *gneiss.Tx) error {
			_, errPut := wiki.PutPage(tx, namespace, page)
			return errPut
		})
	}

	// Wrong supplied rowid: refused, no record written.
	const wrongPath = "wiki/fts-wrong-rowid.md"
	correctRowID := wiki.RowIDForPath(wrongPath)
	require.NotZero(t, correctRowID, "computed rowid for %s", wrongPath)
	wrongRowID := correctRowID ^ 1
	if wrongRowID == 0 {
		wrongRowID = 1
	}
	require.NotEqual(t, correctRowID, wrongRowID)

	errWrongPut := putErr(wiki.Page{
		Path:     wrongPath,
		Title:    "Wrong Rowid",
		Status:   "draft",
		Body:     "wrong rowid body",
		FTSRowID: wrongRowID,
	})
	require.ErrorIs(t, errWrongPut, wiki.ErrRowIDMismatch, "wrong supplied FTSRowID: got %v", errWrongPut)
	require.Equal(t, 0, wikiPageCount(t, db, namespace), "refused put must write no record")
	_, foundWrong := wikiGetPage(t, db, namespace, wrongPath)
	require.False(t, foundWrong, "wrong-rowid page must not be stored")

	// Correct supplied rowid: accepted (the put-back-a-read-page
	// shape, mirroring the correct supplied body hash pin).
	errCorrectPut := putErr(wiki.Page{
		Path:     wrongPath,
		Title:    "Wrong Rowid",
		Status:   "draft",
		Body:     "wrong rowid body",
		FTSRowID: correctRowID,
	})
	require.NoError(t, errCorrectPut, "correct supplied FTSRowID must be accepted: got %v", errCorrectPut)
	gotCorrect, foundCorrect := wikiGetPage(t, db, namespace, wrongPath)
	require.True(t, foundCorrect)
	require.Equal(t, correctRowID, gotCorrect.FTSRowID)

	// Hand-written payload WITHOUT fts_rowid (and without
	// body_sha256): decode fills both computed values.
	const handPath = "wiki/fts-handwritten.md"
	handBody := "hand-written body"
	handWriteSeed := func(payload map[string]any) error {
		raw, errEncode := records.EncodePayload(payload)
		require.NoError(t, errEncode)
		return db.Update(func(tx *gneiss.Tx) error {
			_, errCreate := tx.CreateRecord(string(wiki.PagesBucketName(namespace)), raw, nil)
			return errCreate
		})
	}
	errHandSeed := handWriteSeed(map[string]any{
		"path":   handPath,
		"title":  "Hand Written",
		"status": "draft",
		"body":   handBody,
	})
	require.NoError(t, errHandSeed, "hand-written seed without fts_rowid: got %v", errHandSeed)

	gotHand, foundHand := wikiGetPage(t, db, namespace, handPath)
	require.True(t, foundHand)
	require.Equal(t, wiki.RowIDForPath(handPath), gotHand.FTSRowID, "absent fts_rowid must fill the computed value")
	require.NotZero(t, gotHand.FTSRowID)
	bodySum := sha256.Sum256([]byte(handBody))
	require.Equal(t, hex.EncodeToString(bodySum[:]), gotHand.BodySHA256, "absent body_sha256 must fill the computed hash")

	// Present-but-wrong fts_rowid: the seed itself fails closed
	// with ErrCorruptPage. Why: CreateRecord runs index
	// maintenance whose extractors decode the full payload (the
	// by_fts_rowid extractor included), so the corrupt row never
	// lands — the same codegraph/wiki corrupt-seed precedent as
	// the mistyped-title seed in TestWikiCorruptPayloadFailsClosed.
	const corruptPath = "wiki/fts-corrupt-rowid.md"
	corruptCorrectRowID := wiki.RowIDForPath(corruptPath)
	corruptWrongRowID := corruptCorrectRowID ^ 1
	if corruptWrongRowID == 0 {
		corruptWrongRowID = 1
	}
	require.NotEqual(t, corruptCorrectRowID, corruptWrongRowID)
	countBeforeCorruptSeed := wikiPageCount(t, db, namespace)
	errCorruptSeed := handWriteSeed(map[string]any{
		"path":      corruptPath,
		"title":     "Corrupt Rowid",
		"status":    "draft",
		"body":      "corrupt rowid body",
		"fts_rowid": corruptWrongRowID,
	})
	require.ErrorIs(t, errCorruptSeed, wiki.ErrCorruptPage, "present-but-wrong fts_rowid seed: got %v", errCorruptSeed)
	require.Equal(t, countBeforeCorruptSeed, wikiPageCount(t, db, namespace), "corrupt seed must leave no live row")
	_, foundCorrupt := wikiGetPage(t, db, namespace, corruptPath)
	require.False(t, foundCorrupt, "corrupt-rowid page must not be stored")
}
