package wiki_test

// Advisory pins closing review R3-001..R3-005 for the T2+T3
// candidate (odd/tasks/gneiss-wiki-consumption.md, Log L20).
//
// RED applicability: R3-005 (Link.From) is new behavior — its
// pin leads this file and was observed failing on the pre-fix
// code (no From field / no source discrimination) before the
// production fix. R3-001..R3-004 pin already-correct behavior:
// no production RED applies; each pin characterizes the
// documented verdict so a regression turns it red.
//
// Sequential like wiki_test.go (process-global index registry,
// no t.Parallel), a unique namespace per test, TempDir DBs and
// the wiki-prefixed helpers from the sibling test files.

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	gerr "github.com/Seinra/gneiss/v2/errors"
	"github.com/Seinra/gneiss/v2/records"
	"github.com/Seinra/gneiss/v2/wiki"
)

// R3-005 fix pin (RED-first: new behavior). Link.From makes
// InLinks self-describing: inbound links from different
// source pages are distinguishable by their stored source,
// and OutLinks results carry their own source. The stored
// source always comes from the explicit from parameter — a
// caller-supplied Link.From is ignored on write — and
// DeleteLink stays keyed by its explicit from parameter.
func TestWikiInLinksCarrySource(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-advisory-inlinks-from"
	wikiRegister(t, namespace)

	sourceAPath := "wiki/advisory5-aaa.md"
	sourceBPath := "wiki/advisory5-bbb.md"
	targetPath := "wiki/advisory5-target.md"

	wikiPutLink(t, db, namespace, sourceAPath, wiki.Link{To: targetPath, Type: "links-to", Provenance: "extracted"})
	// Bogus caller-supplied From must be ignored: the explicit
	// from parameter (sourceBPath) is the stored source.
	wikiPutLink(t, db, namespace, sourceBPath, wiki.Link{From: "wiki/advisory5-bogus.md", To: targetPath, Type: "links-to", Provenance: "extracted"})

	inLinks := wikiInLinks(t, db, namespace, targetPath)
	require.Len(t, inLinks, 2, "two sources link to the target")
	// Canonical edges order (From, To, Type, Provenance): A < B.
	// Type and Provenance are identical, so From is the only
	// discriminator — exactly the R3-005 gap.
	require.Equal(t, sourceAPath, inLinks[0].From)
	require.Equal(t, targetPath, inLinks[0].To)
	require.Equal(t, "links-to", inLinks[0].Type)
	require.Equal(t, "extracted", inLinks[0].Provenance)
	require.Equal(t, sourceBPath, inLinks[1].From, "caller-supplied From must be ignored; explicit from wins")
	require.Equal(t, targetPath, inLinks[1].To)
	require.Equal(t, "links-to", inLinks[1].Type)
	require.Equal(t, "extracted", inLinks[1].Provenance)

	outLinksA := wikiOutLinks(t, db, namespace, sourceAPath)
	require.Len(t, outLinksA, 1)
	require.Equal(t, sourceAPath, outLinksA[0].From, "OutLinks carry their source page in From")
	require.Equal(t, targetPath, outLinksA[0].To)

	// DeleteLink remains keyed by its explicit from parameter,
	// independent of the returned Link.From value.
	wikiDeleteLink(t, db, namespace, sourceAPath, targetPath, "links-to")
	remainingInLinks := wikiInLinks(t, db, namespace, targetPath)
	require.Len(t, remainingInLinks, 1)
	require.Equal(t, sourceBPath, remainingInLinks[0].From)
	require.Empty(t, wikiOutLinks(t, db, namespace, sourceAPath))
}

// R3-002 characterization (no RED: already-correct behavior):
// ReplaceLinks retaining an existing triple resurrects it in
// the same tx with the new provenance, and duplicate triples
// in the replacement set resolve last-wins — the common
// recomputed-set overlap case.
func TestWikiReplaceLinksRetainAndDuplicates(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-advisory-replace-retain"
	wikiRegister(t, namespace)

	pageAPath := "wiki/advisory2-a.md"
	pageBPath := "wiki/advisory2-b.md"
	pageCPath := "wiki/advisory2-c.md"
	pageDPath := "wiki/advisory2-d.md"

	wikiPutLink(t, db, namespace, pageAPath, wiki.Link{To: pageBPath, Type: "links-to", Provenance: "first"})
	wikiPutLink(t, db, namespace, pageAPath, wiki.Link{To: pageCPath, Type: "links-to", Provenance: "first"})

	wikiReplaceLinks(t, db, namespace, pageAPath, []wiki.Link{
		{To: pageBPath, Type: "links-to", Provenance: "second"},
		{To: pageDPath, Type: "links-to", Provenance: "dup-first"},
		{To: pageDPath, Type: "links-to", Provenance: "dup-last"},
	})

	outLinks := wikiOutLinks(t, db, namespace, pageAPath)
	require.Len(t, outLinks, 2, "retain+duplicate replacement must yield exactly 2 links")
	// Canonical edges order (From, To, Type, Provenance): B < D.
	require.Equal(t, pageAPath, outLinks[0].From)
	require.Equal(t, pageBPath, outLinks[0].To)
	require.Equal(t, "links-to", outLinks[0].Type)
	require.Equal(t, "second", outLinks[0].Provenance, "retained triple takes the replacement provenance")
	require.Equal(t, pageAPath, outLinks[1].From)
	require.Equal(t, pageDPath, outLinks[1].To)
	require.Equal(t, "links-to", outLinks[1].Type)
	require.Equal(t, "dup-last", outLinks[1].Provenance, "duplicate triple resolves last-wins")

	inLinksToB := wikiInLinks(t, db, namespace, pageBPath)
	require.Len(t, inLinksToB, 1)
	require.Equal(t, pageAPath, inLinksToB[0].From)
	require.Equal(t, "second", inLinksToB[0].Provenance, "InLinks(B) provenance after retain")
}

// R3-003 characterization (no RED: already-correct behavior):
// empty / tokenless queries on an ensured index with one
// indexed page return empty verdicts, per the Search doc.
func TestWikiFTSEmptyQueryVerdicts(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-advisory-fts-empty-query"
	wikiRegister(t, namespace)

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return wiki.EnsureFTSIndex(tx, namespace)
	}))
	wikiPutPage(t, db, namespace, wiki.Page{
		Path:   "wiki/advisory3-indexed.md",
		Title:  "Indexed Page",
		Status: "draft",
		Body:   "indexed body seekword",
	})

	hits, errSearch := wikiFTSSearchVerdict(t, db, namespace, "")
	require.NoError(t, errSearch, "Search empty query: got %v", errSearch)
	require.Empty(t, hits, "Search(\"\") must be empty")

	hits, errSpaces := wikiFTSSearchVerdict(t, db, namespace, "   ")
	require.NoError(t, errSpaces, "Search tokenless query: got %v", errSpaces)
	require.Empty(t, hits, "Search(tokenless) must be empty")

	hits, errPhrase := wikiFTSSearchPhraseVerdict(t, db, namespace, "")
	require.NoError(t, errPhrase, "SearchPhrase empty query: got %v", errPhrase)
	require.Empty(t, hits, "SearchPhrase(\"\") must be empty")

	hits, errQuery := wikiFTSSearchQVerdict(t, db, namespace, gneiss.FTSQuery{})
	require.NoError(t, errQuery, "SearchQ zero query: got %v", errQuery)
	require.Empty(t, hits, "SearchQ(zero) must be empty")
}

// R3-004 characterization (no RED: already-correct behavior):
// a multibyte letter run crossing MaxKeySize BYTES (20000
// two-byte runes = 40000 bytes) segments byte-counted, so the
// page puts, its body round-trips byte-identical, and an
// ordinary token beside the run stays searchable. A
// rune-counted segmentation at the limit would emit a
// 40000-byte term key and fail the put.
func TestWikiFTSMultibyteSegmentation(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-advisory-fts-multibyte"
	wikiRegister(t, namespace)

	const path = "wiki/advisory4-multibyte.md"
	body := strings.Repeat("é", 20000) + " seekword"
	require.Greater(t, len(body), gneiss.MaxKeySize, "multibyte run must cross the byte limit")
	wikiPutPage(t, db, namespace, wiki.Page{
		Path:   path,
		Title:  "Multibyte Run",
		Status: "draft",
		Body:   body,
	})

	gotPage, found := wikiGetPage(t, db, namespace, path)
	require.True(t, found)
	require.Equal(t, body, gotPage.Body, "body must round-trip byte-identical")
	require.Equal(t,
		[]string{path},
		wikiFTSHitPaths(wikiFTSSearch(t, db, namespace, "seekword")),
		"ordinary token beside the multibyte run must stay searchable")
}

// R3-001 characterization (no RED: already-correct,
// documented fail-closed behavior): a hand-seeded live page in
// a Registered namespace whose FTS index was never created
// cannot be deleted — DeletePage tombstones first, then its
// unconditional FTSDelete propagates the substrate
// bucket-not-found sentinel, and returning that error from the
// Update closure rolls the tombstone back too. EnsureFTSIndex
// first makes the same delete succeed.
func TestWikiDeleteHandSeededPageFailsClosed(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-advisory-delete-handseeded"
	wikiRegister(t, namespace)

	const path = "wiki/advisory1-handseeded.md"
	rawSeed, errEncode := records.EncodePayload(map[string]any{
		"path":   path,
		"title":  "Hand Seeded",
		"status": "draft",
		"body":   "hand-seeded body",
	})
	require.NoError(t, errEncode)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, errCreate := tx.CreateRecord(string(wiki.PagesBucketName(namespace)), rawSeed, nil)
		return errCreate
	}))

	_, foundSeeded := wikiGetPage(t, db, namespace, path)
	require.True(t, foundSeeded, "hand-seeded page must be live before the delete attempt")

	errDelete := db.Update(func(tx *gneiss.Tx) error {
		return wiki.DeletePage(tx, namespace, path)
	})
	require.Error(t, errDelete, "DeletePage without an FTS index must fail")
	require.True(t, errors.Is(errDelete, gerr.ErrBucketNotFound),
		"DeletePage error must reach the substrate bucket-not-found sentinel: got %v", errDelete)

	_, foundAfterFail := wikiGetPage(t, db, namespace, path)
	require.True(t, foundAfterFail, "page must still be live after the rolled-back delete")

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return wiki.EnsureFTSIndex(tx, namespace)
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return wiki.DeletePage(tx, namespace, path)
	}), "DeletePage after EnsureFTSIndex must succeed")
	_, foundAfterDelete := wikiGetPage(t, db, namespace, path)
	require.False(t, foundAfterDelete, "page must be gone after the ensured delete")
}
