package wiki_test

// Verifier pins for the T2+T3 candidate warnings W1-W4
// (odd/tasks/gneiss-wiki-consumption.md, Log L18). W2 and W3 pin
// already-correct behavior with independent oracles (no
// production RED applies); W1 (namespace-length fence extended
// to substrate FTS buckets) and W4 (FTS entry points enforce
// registration) change observable behavior at pathological
// boundaries, so their pins were written and observed failing
// on the pre-fix code before the production fixes.
//
// Sequential like wiki_test.go (process-global index registry,
// no t.Parallel), unique namespace per test, TempDir DBs and
// the wiki-prefixed helpers from wiki_test.go / links_test.go /
// fts_test.go.

import (
	"hash/fnv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/edges"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/wiki"
)

// W3 kill: ReplaceLinks pre-validates the whole replacement
// set before deleting anything. Returning nil from the Update
// closure commits the tx despite the captured error, so only
// pre-validation (not tx rollback) can keep the existing set,
// the links bucket, and the links history untouched.
func TestWikiReplaceLinksInvalidSetChangesNothing(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-t2t3-replace-invalid"
	wikiRegister(t, namespace)

	pageAPath := "wiki/verifier-a.md"
	pageBPath := "wiki/verifier-b.md"
	pageDPath := "wiki/verifier-d.md"
	linkToB := wiki.Link{From: pageAPath, To: pageBPath, Type: "links-to", Provenance: "extracted"}
	wikiPutLink(t, db, namespace, pageAPath, linkToB)
	require.Equal(t, []wiki.Link{linkToB}, wikiOutLinks(t, db, namespace, pageAPath))
	require.Equal(t, 1, wikiBucketCount(t, db, wiki.LinksBucketName(namespace)))
	require.Equal(t, 1, wikiBucketCount(t, db, history.HistoryBucketName(string(wiki.LinksBucketName(namespace)))))

	badCases := []struct {
		name      string
		links     []wiki.Link
		wantErrIs error
	}{
		{
			name: "valid link plus empty To",
			links: []wiki.Link{
				{To: pageDPath, Type: "links-to", Provenance: "extracted"},
				{To: "", Type: "links-to", Provenance: "extracted"},
			},
			wantErrIs: edges.ErrEmptyEdgeField,
		},
		{
			name: "empty Type",
			links: []wiki.Link{
				{To: pageDPath, Type: "", Provenance: "extracted"},
			},
			wantErrIs: edges.ErrEmptyEdgeField,
		},
		{
			name: "oversize To",
			links: []wiki.Link{
				{To: strings.Repeat("x", gneiss.MaxKeySize+1), Type: "links-to", Provenance: "extracted"},
			},
			wantErrIs: edges.ErrEdgeValueTooLarge,
		},
	}
	for _, tc := range badCases {
		var replaceErr error
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			replaceErr = wiki.ReplaceLinks(tx, namespace, pageAPath, tc.links)
			return nil
		}))
		require.ErrorIs(t, replaceErr, tc.wantErrIs, "ReplaceLinks %s: got %v", tc.name, replaceErr)
		require.Equal(t, []wiki.Link{linkToB}, wikiOutLinks(t, db, namespace, pageAPath), "out-links after %s", tc.name)
		require.Equal(t, []wiki.Link{linkToB}, wikiInLinks(t, db, namespace, pageBPath), "in-links to B after %s", tc.name)
		require.Equal(t, 1, wikiBucketCount(t, db, wiki.LinksBucketName(namespace)), "links bucket count after %s", tc.name)
		require.Equal(t, 1, wikiBucketCount(t, db, history.HistoryBucketName(string(wiki.LinksBucketName(namespace)))), "links history rows after %s", tc.name)
	}
}

// W2 kill: RowIDForPath is exactly FNV-1a 64 over the path
// bytes, checked against an independent hash/fnv oracle —
// never against the function under test itself.
func TestWikiRowIDForPathIsExactFNV1a(t *testing.T) {
	for _, path := range []string{"", "wiki/x.md", "wiki/fts-lifecycle.md"} {
		oracleHash := fnv.New64a()
		_, errWrite := oracleHash.Write([]byte(path))
		require.NoError(t, errWrite)
		wantRowID := oracleHash.Sum64()
		require.Equal(t, wantRowID, wiki.RowIDForPath(path), "RowIDForPath(%q)", path)
	}
}

// W1 disposition: the longest substrate FTS bucket name for a
// namespace is "_fts_<ns>_fts_terms" (ns+15 bytes, root
// ftsBucketNames), so namespaces at MaxKeySize-15 fit exactly
// and namespaces at MaxKeySize-14 refuse uniformly — Register
// panics, and every operation refuses typed with
// ErrFieldTooLarge before writing anything.
func TestWikiFTSNamespaceLengthBoundary(t *testing.T) {
	db := wikiOpenDB(t)

	okNamespace := strings.Repeat("n", gneiss.MaxKeySize-15)
	require.Len(t, okNamespace, gneiss.MaxKeySize-15)
	wiki.Register(okNamespace)
	defer wiki.Unregister(okNamespace)

	okPage := wiki.Page{
		Path:   "wiki/boundary-ok.md",
		Title:  "Boundary Ok",
		Status: "draft",
		Body:   "boundary ok body",
	}
	var okErrPut error
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, okErrPut = wiki.PutPage(tx, okNamespace, okPage)
		return okErrPut
	}))
	require.NoError(t, okErrPut, "PutPage at MaxKeySize-15 namespace: got %v", okErrPut)
	require.Equal(t, 1, wikiPageCount(t, db, okNamespace))
	wiki.Unregister(okNamespace)

	overNamespace := strings.Repeat("n", gneiss.MaxKeySize-14)
	require.Len(t, overNamespace, gneiss.MaxKeySize-14)
	defer wiki.Unregister(overNamespace)
	require.Panics(t, func() { wiki.Register(overNamespace) }, "Register at MaxKeySize-14 namespace must panic")

	overPage := wiki.Page{
		Path:   "wiki/boundary-over.md",
		Title:  "Boundary Over",
		Status: "draft",
		Body:   "boundary over body",
	}
	errPut := db.Update(func(tx *gneiss.Tx) error {
		_, errPutPage := wiki.PutPage(tx, overNamespace, overPage)
		return errPutPage
	})
	require.ErrorIs(t, errPut, wiki.ErrFieldTooLarge, "PutPage over-limit namespace: got %v", errPut)

	var errGet error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, _, errGet = wiki.GetPage(tx, overNamespace, overPage.Path)
		return nil
	}))
	require.ErrorIs(t, errGet, wiki.ErrFieldTooLarge, "GetPage over-limit namespace: got %v", errGet)

	errPutLink := db.Update(func(tx *gneiss.Tx) error {
		return wiki.PutLink(tx, overNamespace, overPage.Path, wiki.Link{To: "wiki/boundary-target.md", Type: "links-to", Provenance: "extracted"})
	})
	require.ErrorIs(t, errPutLink, wiki.ErrFieldTooLarge, "PutLink over-limit namespace: got %v", errPutLink)

	require.Equal(t, 0, wikiPageCount(t, db, overNamespace), "over-limit PutPage must write no page record")
	require.Equal(t, 0, wikiHistoryRowCount(t, db, overNamespace), "over-limit PutPage must write no history row")
	require.Equal(t, 0, wikiBucketCount(t, db, wiki.LinksBucketName(overNamespace)), "over-limit PutLink must write no link record")
}

// W4: FTS entry points enforce registration. A namespace that
// was never Registered refuses EnsureFTSIndex and every search
// with index.ErrNoSuchIndex before any substrate FTS call;
// after Register, EnsureFTSIndex succeeds and Search over the
// ensured-but-empty index returns empty with nil error.
func TestWikiFTSRegistrationEnforced(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-t2t3-fts-unregistered"

	errEnsure := db.Update(func(tx *gneiss.Tx) error {
		return wiki.EnsureFTSIndex(tx, namespace)
	})
	require.ErrorIs(t, errEnsure, index.ErrNoSuchIndex, "EnsureFTSIndex unregistered: got %v", errEnsure)

	_, errSearch := wikiFTSSearchVerdict(t, db, namespace, "anything")
	require.ErrorIs(t, errSearch, index.ErrNoSuchIndex, "Search unregistered: got %v", errSearch)

	_, errPhrase := wikiFTSSearchPhraseVerdict(t, db, namespace, "anything")
	require.ErrorIs(t, errPhrase, index.ErrNoSuchIndex, "SearchPhrase unregistered: got %v", errPhrase)

	_, errQuery := wikiFTSSearchQVerdict(t, db, namespace, gneiss.FTSQuery{Any: []string{"anything"}})
	require.ErrorIs(t, errQuery, index.ErrNoSuchIndex, "SearchQ unregistered: got %v", errQuery)

	wiki.Register(namespace)
	defer wiki.Unregister(namespace)

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return wiki.EnsureFTSIndex(tx, namespace)
	}), "EnsureFTSIndex after Register")

	hits, errAfterEnsure := wikiFTSSearchVerdict(t, db, namespace, "anything")
	require.NoError(t, errAfterEnsure, "Search after Register+Ensure: got %v", errAfterEnsure)
	require.Empty(t, hits, "Search on ensured-but-empty index must be empty")
}
