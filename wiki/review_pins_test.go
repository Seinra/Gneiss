package wiki_test

// Native-review advisories R3-001..R3-004 (odd/tasks/gneiss-wiki-consumption.md,
// Log L11) plus R2-004 (dead typed []string decoder branch removed
// from wiki.go: CBOR storage decodes lists as []any).
//
// RED applicability: these are regression pins for already-correct
// behavior — no failing-first RED applies. Each pin asserts the
// exact externally observable gap its advisory names (secondary-index
// contents after replace, correct caller-supplied hash acceptance,
// boundary read verdicts, fail-closed after Unregister) so a mutant
// in that behavior turns it red.
//
// Sequential like wiki_test.go / verifier_pins_test.go
// (process-global index registry, no t.Parallel), unique namespace
// per test, TempDir DBs via the wiki-prefixed helpers.

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/wiki"
)

// R3-001: a replace that changes Status/Tags must move the page in
// the secondary indexes — new values find it, old values do not —
// asserted before any delete can mask stale index rows.
func TestWikiReplaceUpdatesSecondaryIndexes(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-review-replace-indexes"
	wikiRegister(t, namespace)

	const path = "wiki/review-indexes.md"
	first := wiki.Page{
		Path:   path,
		Title:  "Review Indexes",
		Status: "draft",
		Tags:   []string{"alpha"},
		Body:   "review indexes body",
	}
	wikiPutPage(t, db, namespace, first)

	// Precondition: the first put is visible under the old values,
	// so the post-replace NotContains asserts below are a real
	// transition, not a vacuous miss.
	require.Contains(t, wikiPagePaths(wikiPagesByStatus(t, db, namespace, "draft")), path)
	require.Contains(t, wikiPagePaths(wikiPagesByTag(t, db, namespace, "alpha")), path)
	require.NotContains(t, wikiPagePaths(wikiPagesByStatus(t, db, namespace, "published")), path)
	require.NotContains(t, wikiPagePaths(wikiPagesByTag(t, db, namespace, "beta")), path)

	replacement := first
	replacement.Status = "published"
	replacement.Tags = []string{"beta"}
	wikiPutPage(t, db, namespace, replacement)

	// Before any delete: new status/tag seek finds the page, the
	// old draft/alpha seeks do not.
	require.Contains(t, wikiPagePaths(wikiPagesByStatus(t, db, namespace, "published")), path)
	require.NotContains(t, wikiPagePaths(wikiPagesByStatus(t, db, namespace, "draft")), path)
	require.Contains(t, wikiPagePaths(wikiPagesByTag(t, db, namespace, "beta")), path)
	require.NotContains(t, wikiPagePaths(wikiPagesByTag(t, db, namespace, "alpha")), path)
}

// R3-002: PutPage accepts a non-empty caller-supplied BodySHA256
// that correctly equals sha256(Body) — including the put-back of a
// page returned by a read after a metadata-only change.
func TestWikiPutAcceptsCorrectSuppliedHash(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-review-supplied-hash"
	wikiRegister(t, namespace)

	body := "supplied hash body"
	bodySum := sha256.Sum256([]byte(body))
	expected := hex.EncodeToString(bodySum[:])
	require.NotEmpty(t, expected)

	page := wiki.Page{
		Path:       "wiki/supplied-hash.md",
		Title:      "Supplied Hash",
		Status:     "draft",
		Body:       body,
		BodySHA256: expected,
	}
	gotHash := wikiPutPage(t, db, namespace, page)
	require.Equal(t, expected, gotHash)

	gotPage, found := wikiGetPage(t, db, namespace, page.Path)
	require.True(t, found)
	require.Equal(t, expected, gotPage.BodySHA256)

	modified := gotPage
	modified.Title = "Supplied Hash, Retitled"
	require.NotEmpty(t, modified.BodySHA256)
	putBackHash := wikiPutPage(t, db, namespace, modified)
	require.Equal(t, expected, putBackHash, "unchanged body must keep the same hash")

	gotAfter, found := wikiGetPage(t, db, namespace, page.Path)
	require.True(t, found)
	require.Equal(t, "Supplied Hash, Retitled", gotAfter.Title)
	require.Equal(t, expected, gotAfter.BodySHA256)
	require.Equal(t, body, gotAfter.Body)
}

// R3-003: at-limit Status/Tag/Path values read back through their
// lookups, and empty/oversize lookup values are clean misses
// (empty + nil error; found=false + nil error) instead of errors.
func TestWikiBoundaryReadVerdicts(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-review-boundary"
	wikiRegister(t, namespace)

	atLimitStatus := strings.Repeat("s", gneiss.MaxKeySize)
	atLimitTag := strings.Repeat("g", gneiss.MaxKeySize)
	atLimitPath := strings.Repeat("p", gneiss.MaxKeySize)
	require.Len(t, atLimitStatus, gneiss.MaxKeySize)
	require.Len(t, atLimitTag, gneiss.MaxKeySize)
	require.Len(t, atLimitPath, gneiss.MaxKeySize)

	statusPage := wiki.Page{
		Path:   "wiki/review-boundary-status.md",
		Title:  "Boundary Status",
		Status: atLimitStatus,
		Body:   "boundary status body",
	}
	wikiPutPage(t, db, namespace, statusPage)

	tagPage := wiki.Page{
		Path:   "wiki/review-boundary-tag.md",
		Title:  "Boundary Tag",
		Status: "draft",
		Tags:   []string{atLimitTag},
		Body:   "boundary tag body",
	}
	wikiPutPage(t, db, namespace, tagPage)

	pathPage := wiki.Page{
		Path:   atLimitPath,
		Title:  "Boundary Path",
		Status: "draft",
		Body:   "boundary path body",
	}
	wikiPutPage(t, db, namespace, pathPage)

	require.Contains(t, wikiPagePaths(wikiPagesByStatus(t, db, namespace, atLimitStatus)), statusPage.Path)
	require.Contains(t, wikiPagePaths(wikiPagesByTag(t, db, namespace, atLimitTag)), tagPage.Path)

	gotPathPage, found := wikiGetPage(t, db, namespace, atLimitPath)
	require.True(t, found)
	require.Equal(t, atLimitPath, gotPathPage.Path)
	require.Equal(t, "Boundary Path", gotPathPage.Title)

	oversize := strings.Repeat("x", gneiss.MaxKeySize+1)
	require.Len(t, oversize, gneiss.MaxKeySize+1)

	statusVerdict := func(value string) ([]wiki.Page, error) {
		t.Helper()
		var out []wiki.Page
		var errSeek error
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			out, errSeek = wiki.PagesByStatus(tx, namespace, value)
			return nil
		}))
		return out, errSeek
	}
	tagVerdict := func(value string) ([]wiki.Page, error) {
		t.Helper()
		var out []wiki.Page
		var errSeek error
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			out, errSeek = wiki.PagesByTag(tx, namespace, value)
			return nil
		}))
		return out, errSeek
	}
	getVerdict := func(path string) (wiki.Page, bool, error) {
		t.Helper()
		var out wiki.Page
		var found bool
		var errGet error
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			out, found, errGet = wiki.GetPage(tx, namespace, path)
			return nil
		}))
		return out, found, errGet
	}

	emptyStatus, errEmptyStatus := statusVerdict("")
	require.NoError(t, errEmptyStatus, "PagesByStatus(\"\")")
	require.Empty(t, emptyStatus, "PagesByStatus(\"\")")

	emptyTag, errEmptyTag := tagVerdict("")
	require.NoError(t, errEmptyTag, "PagesByTag(\"\")")
	require.Empty(t, emptyTag, "PagesByTag(\"\")")

	_, foundEmpty, errEmptyGet := getVerdict("")
	require.NoError(t, errEmptyGet, "GetPage(\"\")")
	require.False(t, foundEmpty, "GetPage(\"\")")

	oversizeStatus, errOversizeStatus := statusVerdict(oversize)
	require.NoError(t, errOversizeStatus, "PagesByStatus(oversize)")
	require.Empty(t, oversizeStatus, "PagesByStatus(oversize)")

	oversizeTag, errOversizeTag := tagVerdict(oversize)
	require.NoError(t, errOversizeTag, "PagesByTag(oversize)")
	require.Empty(t, oversizeTag, "PagesByTag(oversize)")

	_, foundOversize, errOversizeGet := getVerdict(oversize)
	require.NoError(t, errOversizeGet, "GetPage(oversize)")
	require.False(t, foundOversize, "GetPage(oversize)")
}

// R3-004: after Unregister, puts and seeks on the namespace fail
// closed with index.ErrNoSuchIndex instead of silently working off
// leaked declarations.
func TestWikiUnregisterFailsClosed(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-review-unregister"
	wikiRegister(t, namespace)

	page := wiki.Page{
		Path:   "wiki/review-unregister.md",
		Title:  "Review Unregister",
		Status: "draft",
		Body:   "review unregister body",
	}
	wikiPutPage(t, db, namespace, page)

	// Precondition: the namespace is live before Unregister, so
	// the fail-closed asserts below are caused by the drop.
	_, foundBefore := wikiGetPage(t, db, namespace, page.Path)
	require.True(t, foundBefore)

	wiki.Unregister(namespace)

	var errPut error
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, errPut = wiki.PutPage(tx, namespace, page)
		return nil
	}))
	require.ErrorIs(t, errPut, index.ErrNoSuchIndex, "PutPage after Unregister: got %v", errPut)

	var errGet error
	var foundAfter bool
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, foundAfter, errGet = wiki.GetPage(tx, namespace, page.Path)
		return nil
	}))
	require.ErrorIs(t, errGet, index.ErrNoSuchIndex, "GetPage after Unregister: got %v", errGet)
	require.False(t, foundAfter, "GetPage after Unregister must not find")

	var errSeek error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errSeek = wiki.PagesByStatus(tx, namespace, "draft")
		return nil
	}))
	require.ErrorIs(t, errSeek, index.ErrNoSuchIndex, "PagesByStatus after Unregister: got %v", errSeek)
}
