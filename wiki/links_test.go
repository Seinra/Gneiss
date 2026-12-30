package wiki_test

// T2 (S1-S3, D3): links over the edges primitive on the derived
// <ns>_links bucket. Consumer-fed explicit values only — this
// package never parses links; the recomputed union set arrives
// via ReplaceLinks (U4.5 contract, acta Log L13). The index
// registry is process-global: no t.Parallel anywhere in this
// file, a unique namespace per test, cleanup unregisters.

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/edges"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/wiki"
)

func wikiPutLink(t *testing.T, db *gneiss.DB, namespace, from string, link wiki.Link) {
	t.Helper()
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return wiki.PutLink(tx, namespace, from, link)
	}))
}

func wikiPutLinkErr(db *gneiss.DB, namespace, from string, link wiki.Link) error {
	return db.Update(func(tx *gneiss.Tx) error {
		return wiki.PutLink(tx, namespace, from, link)
	})
}

func wikiDeleteLink(t *testing.T, db *gneiss.DB, namespace, from, to, linkType string) {
	t.Helper()
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return wiki.DeleteLink(tx, namespace, from, to, linkType)
	}))
}

func wikiDeleteLinkErr(db *gneiss.DB, namespace, from, to, linkType string) error {
	return db.Update(func(tx *gneiss.Tx) error {
		return wiki.DeleteLink(tx, namespace, from, to, linkType)
	})
}

func wikiReplaceLinks(t *testing.T, db *gneiss.DB, namespace, from string, links []wiki.Link) {
	t.Helper()
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return wiki.ReplaceLinks(tx, namespace, from, links)
	}))
}

func wikiOutLinks(t *testing.T, db *gneiss.DB, namespace, from string) []wiki.Link {
	t.Helper()
	var out []wiki.Link
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = wiki.OutLinks(tx, namespace, from)
		return errSeek
	}))
	return out
}

func wikiInLinks(t *testing.T, db *gneiss.DB, namespace, to string) []wiki.Link {
	t.Helper()
	var out []wiki.Link
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = wiki.InLinks(tx, namespace, to)
		return errSeek
	}))
	return out
}

// Consumer shape: pages stored from the real fixture, links put
// explicitly over them. The second target is deliberately never
// stored as a Page (and a third target is a ghost): endpoint
// existence is never checked — unresolved targets are ordinary
// dangling-endpoint data.
func TestWikiLinksConsumerShape(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-links-shape"
	wikiRegister(t, namespace)

	pageOnePath := "wiki/graph-substrate-notes.md"
	pageTwoPath := "wiki/codegraph-schema.md"
	unstoredTargetPath := "wiki/edges-primitive.md"
	ghostTargetPath := "wiki/ghost-page.md"

	fixture := wikiLoadFixture(t)
	fixturePagesByPath := make(map[string]wikiFixturePage, len(fixture.Pages))
	for _, fixturePage := range fixture.Pages {
		fixturePagesByPath[fixturePage.Path] = fixturePage
	}
	for _, storedPath := range []string{pageOnePath, pageTwoPath} {
		fixturePage, present := fixturePagesByPath[storedPath]
		require.True(t, present, "fixture page %s missing", storedPath)
		wikiPutPage(t, db, namespace, wikiProducerPage(fixturePage))
	}

	_, unstoredFound := wikiGetPage(t, db, namespace, unstoredTargetPath)
	require.False(t, unstoredFound, "unstored target must not be a stored page")

	wikiPutLink(t, db, namespace, pageOnePath, wiki.Link{To: pageTwoPath, Type: "links-to", Provenance: "extracted"})
	wikiPutLink(t, db, namespace, pageOnePath, wiki.Link{To: unstoredTargetPath, Type: "links-to", Provenance: "extracted"})
	wikiPutLink(t, db, namespace, pageOnePath, wiki.Link{To: ghostTargetPath, Type: "links-to", Provenance: "ambiguous"})

	// Canonical edges order (From, To, Type, Provenance): targets
	// sort codegraph-schema < edges-primitive < ghost-page.
	require.Equal(t, []wiki.Link{
		{From: pageOnePath, To: pageTwoPath, Type: "links-to", Provenance: "extracted"},
		{From: pageOnePath, To: unstoredTargetPath, Type: "links-to", Provenance: "extracted"},
		{From: pageOnePath, To: ghostTargetPath, Type: "links-to", Provenance: "ambiguous"},
	}, wikiOutLinks(t, db, namespace, pageOnePath))

	require.Equal(t, []wiki.Link{
		{From: pageOnePath, To: pageTwoPath, Type: "links-to", Provenance: "extracted"},
	}, wikiInLinks(t, db, namespace, pageTwoPath))

	// Unresolved target recorded as data.
	require.Equal(t, []wiki.Link{
		{From: pageOnePath, To: ghostTargetPath, Type: "links-to", Provenance: "ambiguous"},
	}, wikiInLinks(t, db, namespace, ghostTargetPath))
}

// ReplaceLinks atomically rebuilds one source page's link set
// (the consumer's recomputed union apply); DeletePage never
// cascades links (dangling endpoints are data); DeleteLink is
// idempotent; a nil replacement clears the set.
func TestWikiReplaceLinksAndNoCascadeOnDelete(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-links-replace"
	wikiRegister(t, namespace)

	pageAPath := "wiki/links-a.md"
	pageBPath := "wiki/links-b.md"
	pageCPath := "wiki/links-c.md"
	pageDPath := "wiki/links-d.md"

	wikiPutPage(t, db, namespace, wiki.Page{
		Path:   pageAPath,
		Title:  "Links A",
		Status: "draft",
		Body:   "# Links A\n",
	})

	linkToB := wiki.Link{From: pageAPath, To: pageBPath, Type: "links-to", Provenance: "extracted"}
	linkToC := wiki.Link{From: pageAPath, To: pageCPath, Type: "links-to", Provenance: "extracted"}
	linkToD := wiki.Link{From: pageAPath, To: pageDPath, Type: "links-to", Provenance: "extracted"}

	wikiPutLink(t, db, namespace, pageAPath, linkToB)
	wikiPutLink(t, db, namespace, pageAPath, linkToC)
	require.Equal(t, []wiki.Link{linkToB, linkToC}, wikiOutLinks(t, db, namespace, pageAPath))

	wikiReplaceLinks(t, db, namespace, pageAPath, []wiki.Link{linkToD})
	require.Equal(t, []wiki.Link{linkToD}, wikiOutLinks(t, db, namespace, pageAPath))
	require.Empty(t, wikiInLinks(t, db, namespace, pageBPath))
	require.Equal(t, []wiki.Link{linkToD}, wikiInLinks(t, db, namespace, pageDPath))

	// No cascade: deleting the source page leaves its links.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return wiki.DeletePage(tx, namespace, pageAPath)
	}))
	require.Equal(t, []wiki.Link{linkToD}, wikiOutLinks(t, db, namespace, pageAPath))
	require.Equal(t, []wiki.Link{linkToD}, wikiInLinks(t, db, namespace, pageDPath))

	// Idempotent delete: twice, nil both.
	wikiDeleteLink(t, db, namespace, pageAPath, pageDPath, "links-to")
	wikiDeleteLink(t, db, namespace, pageAPath, pageDPath, "links-to")
	require.Empty(t, wikiOutLinks(t, db, namespace, pageAPath))

	// A nil replacement clears whatever is there.
	wikiPutLink(t, db, namespace, pageAPath, linkToB)
	wikiReplaceLinks(t, db, namespace, pageAPath, nil)
	require.Empty(t, wikiOutLinks(t, db, namespace, pageAPath))
	require.Empty(t, wikiInLinks(t, db, namespace, pageBPath))
}

// Every typed refusal leaves the legit namespace's links
// untouched: read-tx writes, the edges field sentinels through
// the wrap, the reserved-namespace refusal, and the
// unregistered-namespace fail-closed seek.
func TestWikiLinksValidationRefusals(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-links-validation"
	wikiRegister(t, namespace)

	fromPath := "wiki/links-source.md"
	toPath := "wiki/links-target.md"
	legitLink := wiki.Link{From: fromPath, To: toPath, Type: "links-to", Provenance: "extracted"}
	wikiPutLink(t, db, namespace, fromPath, legitLink)

	// Read-tx write refusals.
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		errPut := wiki.PutLink(tx, namespace, fromPath, wiki.Link{To: "wiki/links-other.md", Type: "links-to", Provenance: "extracted"})
		require.True(t, errors.Is(errPut, wiki.ErrTxNotWritable), "read-tx PutLink: got %v", errPut)
		errDelete := wiki.DeleteLink(tx, namespace, fromPath, toPath, "links-to")
		require.True(t, errors.Is(errDelete, wiki.ErrTxNotWritable), "read-tx DeleteLink: got %v", errDelete)
		errReplace := wiki.ReplaceLinks(tx, namespace, fromPath, nil)
		require.True(t, errors.Is(errReplace, wiki.ErrTxNotWritable), "read-tx ReplaceLinks: got %v", errReplace)
		return nil
	}))

	// Edges field sentinels reach through the wiki wrap.
	require.ErrorIs(t, wikiPutLinkErr(db, namespace, "", legitLink), edges.ErrEmptyEdgeField, "empty from")
	require.ErrorIs(t, wikiPutLinkErr(db, namespace, fromPath, wiki.Link{To: "", Type: "links-to", Provenance: "extracted"}), edges.ErrEmptyEdgeField, "empty To")
	require.ErrorIs(t, wikiPutLinkErr(db, namespace, fromPath, wiki.Link{To: toPath, Type: "", Provenance: "extracted"}), edges.ErrEmptyEdgeField, "empty Type")
	require.ErrorIs(t, wikiPutLinkErr(db, namespace, fromPath, wiki.Link{To: strings.Repeat("x", gneiss.MaxKeySize+1), Type: "links-to", Provenance: "extracted"}), edges.ErrEdgeValueTooLarge, "oversize To")
	require.ErrorIs(t, wikiDeleteLinkErr(db, namespace, fromPath, "", "links-to"), edges.ErrEmptyEdgeField, "empty To on delete")

	// Reserved namespace: deliberately NOT registered.
	require.ErrorIs(t, wikiPutLinkErr(db, "_history_wiki1", fromPath, legitLink), wiki.ErrReservedNamespace, "reserved namespace")

	// Unregistered namespace fails closed via the edges indexes.
	require.ErrorIs(t, wikiPutLinkErr(db, "wiki-links-unregistered", fromPath, legitLink), index.ErrNoSuchIndex, "unregistered namespace")

	// Nothing changed.
	require.Equal(t, []wiki.Link{legitLink}, wikiOutLinks(t, db, namespace, fromPath))
}
