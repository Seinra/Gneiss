package wiki_test

// Durable regression pins for the independent T1 verifier findings
// W1-W4 (odd/tasks/gneiss-wiki-consumption.md, Log L8). These tests
// pin behavior the verifier probed in scratch against the current
// implementation, so a future mutant in each named class goes red:
//
//   - W1: a delete+recreate replace mints a new record key and a
//     second history <id> prefix — identity must survive replace.
//   - W2: read-tx precedence over the no-index verdict, and typed
//     DeletePage namespace/path refusals.
//   - W3: strict decode of present-but-mistyped owned fields
//     (indexed and non-indexed alike) at seed time, tolerated
//     absent/correct body_sha256 and unknown keys, and the
//     nil-vs-empty list distinction end to end.
//   - W4: oversize refusal for every string/list field, at-limit
//     acceptance, 1 MiB body round-trip, and Register panics plus
//     typed bad-namespace refusals on every entry point.
//
// Sequential like wiki_test.go (process-global index registry, no
// t.Parallel), unique namespace per test, TempDir DBs and the
// wiki-prefixed helpers from wiki_test.go.

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/records"
	"github.com/Seinra/gneiss/v2/wiki"
)

// wikiVerifierSeekOnlyKey resolves path through the by_path index
// and returns its single live record key (copied out of the tx).
func wikiVerifierSeekOnlyKey(t *testing.T, db *gneiss.DB, namespace, path string) []byte {
	t.Helper()
	var foundKeys [][]byte
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		keys, errSeek := tx.SeekRecordIndex(wiki.PagesBucketName(namespace), []byte(wiki.IndexByPath), []byte(path))
		require.NoError(t, errSeek)
		for key := range keys {
			foundKeys = append(foundKeys, append([]byte(nil), key...))
		}
		return nil
	}))
	require.Len(t, foundKeys, 1, "exactly one live record for %s", path)
	return foundKeys[0]
}

// wikiVerifierHistoryKeys lists the raw history-bucket keys for
// namespace in bucket order (<id>/<seq fixed-width>).
func wikiVerifierHistoryKeys(t *testing.T, db *gneiss.DB, namespace string) []string {
	t.Helper()
	var keys []string
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket(history.HistoryBucketName(string(wiki.PagesBucketName(namespace))))
		if bkt == nil {
			return nil
		}
		return bkt.ForEach(func(key, _ []byte) error {
			keys = append(keys, string(key))
			return nil
		})
	}))
	return keys
}

// wikiVerifierValidPayload is a complete hand-written page payload.
// body_sha256 is deliberately absent: strict cases mutate owned
// fields, tolerated cases leave it absent, add a wrong one, or add
// the correct one per case.
func wikiVerifierValidPayload(path, body string) map[string]any {
	return map[string]any{
		"path":          path,
		"title":         "Decode Pin Title",
		"type":          "note",
		"tags":          []string{"alpha", "beta"},
		"links":         []string{"wiki/other.md"},
		"created":       int64(1700000000000),
		"updated":       int64(1700000001000),
		"status":        "draft",
		"origin":        "pin-origin",
		"pending_id":    "pending-1",
		"pending_at":    int64(1700000002000),
		"audited":       int64(1700000003000),
		"audit_verdict": "ok",
		"source":        "pin-source",
		"source_paths":  []string{"src/a.md"},
		"sources":       []string{"pin-source-1"},
		"citation_url":  "https://example.invalid/pin",
		"body":          body,
	}
}

// wikiVerifierSeedPayload hand-seeds payload as a raw record row and
// requires the seed to succeed.
func wikiVerifierSeedPayload(t *testing.T, db *gneiss.DB, namespace string, payload map[string]any) {
	t.Helper()
	raw, errEncode := records.EncodePayload(payload)
	require.NoError(t, errEncode)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, errCreate := tx.CreateRecord(string(wiki.PagesBucketName(namespace)), raw, nil)
		return errCreate
	}))
}

// W1: replace-on-path preserves the live record identity. Counts
// alone (the pre-existing pin) cannot tell replace-in-place from
// delete+recreate; the record key and the single history prefix
// can — a recreate mints a new ULID and a second <id> prefix.
func TestWikiReplacePreservesRecordIdentity(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-pin1-identity"
	wikiRegister(t, namespace)

	first := wiki.Page{
		Path:   "wiki/identity.md",
		Title:  "Identity",
		Status: "draft",
		Tags:   []string{"identity"},
		Body:   "first body",
	}
	wikiPutPage(t, db, namespace, first)
	firstKey := wikiVerifierSeekOnlyKey(t, db, namespace, first.Path)
	require.NotEmpty(t, firstKey)

	second := first
	second.Body = "second body, modified"
	second.Status = "published"
	wikiPutPage(t, db, namespace, second)

	secondKey := wikiVerifierSeekOnlyKey(t, db, namespace, second.Path)
	require.Equal(t, firstKey, secondKey, "replace must preserve the live record key")
	require.Equal(t, 1, wikiPageCount(t, db, namespace))

	got, found := wikiGetPage(t, db, namespace, first.Path)
	require.True(t, found)
	require.Equal(t, second.Body, got.Body)
	require.Equal(t, "published", got.Status)

	historyKeys := wikiVerifierHistoryKeys(t, db, namespace)
	require.Len(t, historyKeys, 2, "history keys: %v", historyKeys)
	prefixes := make(map[string]struct{})
	var seqs []string
	for _, historyKey := range historyKeys {
		prefix, seq, foundCut := strings.Cut(historyKey, "/")
		require.True(t, foundCut, "history key %q has no <id>/<seq> shape", historyKey)
		prefixes[prefix] = struct{}{}
		seqs = append(seqs, seq)
	}
	require.Len(t, prefixes, 1, "exactly one history <id> prefix, keys %v", historyKeys)
	_, prefixIsRecord := prefixes[string(firstKey)]
	require.True(t, prefixIsRecord, "history prefix must be the preserved record key %q, keys %v", string(firstKey), historyKeys)
	require.ElementsMatch(t, []string{"0000000001", "0000000002"}, seqs)
}

// W2: a read tx on a write op reports ErrTxNotWritable even when
// the namespace was never registered (writable check precedes the
// index lookup), and DeletePage refuses bad namespaces/paths with
// typed sentinels — all leaving stored state untouched.
func TestWikiDeletePagePrecedenceAndRefusals(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-pin2-delete"
	wikiRegister(t, namespace)

	legit := wiki.Page{
		Path:   "wiki/keep.md",
		Title:  "Keep Me",
		Status: "draft",
		Tags:   []string{"keep"},
		Body:   "keep body",
	}
	wantLegit := legit
	wantLegit.BodySHA256 = wikiPutPage(t, db, namespace, legit)

	unregistered := "wiki-pin2-unregistered"
	candidate := wiki.Page{
		Path:   "wiki/candidate.md",
		Title:  "Candidate",
		Status: "draft",
		Body:   "candidate body",
	}
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errPut := wiki.PutPage(tx, unregistered, candidate)
		require.ErrorIs(t, errPut, wiki.ErrTxNotWritable, "read-tx PutPage on unregistered namespace: got %v", errPut)
		require.NotErrorIs(t, errPut, index.ErrNoSuchIndex, "read-tx PutPage precedence must not surface no-index: got %v", errPut)
		errDelete := wiki.DeletePage(tx, unregistered, legit.Path)
		require.ErrorIs(t, errDelete, wiki.ErrTxNotWritable, "read-tx DeletePage on unregistered namespace: got %v", errDelete)
		require.NotErrorIs(t, errDelete, index.ErrNoSuchIndex, "read-tx DeletePage precedence must not surface no-index: got %v", errDelete)
		return nil
	}))

	deleteErr := func(ns, path string) error {
		t.Helper()
		var errDelete error
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			errDelete = wiki.DeletePage(tx, ns, path)
			return nil
		}))
		return errDelete
	}
	require.ErrorIs(t, deleteErr("", legit.Path), wiki.ErrEmptyNamespace, "DeletePage empty namespace")
	require.ErrorIs(t, deleteErr("_history_x", legit.Path), wiki.ErrReservedNamespace, "DeletePage history-derived namespace")
	oversizePath := strings.Repeat("p", gneiss.MaxKeySize+1)
	require.ErrorIs(t, deleteErr(namespace, oversizePath), wiki.ErrFieldTooLarge, "DeletePage oversize path")

	// Nothing changed: the legit page and its single history
	// version survive every refusal above, and no row landed in
	// the derived buckets of the refused namespaces.
	require.Equal(t, 1, wikiPageCount(t, db, namespace))
	require.Equal(t, 1, wikiHistoryRowCount(t, db, namespace))
	gotLegit, found := wikiGetPage(t, db, namespace, legit.Path)
	require.True(t, found)
	wikiRequirePageEqual(t, wantLegit, gotLegit)
	require.Equal(t, 0, wikiBucketCount(t, db, wiki.PagesBucketName("")))
	require.Equal(t, 0, wikiBucketCount(t, db, wiki.PagesBucketName("_history_x")))
}

// W3: present-but-mistyped owned fields fail closed at seed time
// with ErrCorruptPage and leave zero live rows — including the
// non-indexed fields (origin, created, pending_at, body) that a
// loosened extractor would wave through, and a present-but-wrong
// body_sha256. Absent hash (computed on read), correct hash, and
// unknown extra keys are tolerated; nil-vs-empty lists round-trip.
func TestWikiDecodeStrictnessAndTolerance(t *testing.T) {
	body := "decode pin body"
	strictCases := []struct {
		name      string
		namespace string
		mutate    func(map[string]any)
	}{
		{"title as int", "wiki-pin3-title-int", func(payload map[string]any) {
			payload["title"] = 42
		}},
		{"origin as int (non-indexed)", "wiki-pin3-origin-int", func(payload map[string]any) {
			payload["origin"] = 42
		}},
		{"created as string", "wiki-pin3-created-string", func(payload map[string]any) {
			payload["created"] = "2023-11-14T22:13:20Z"
		}},
		{"created as float64(1.5)", "wiki-pin3-created-float", func(payload map[string]any) {
			payload["created"] = float64(1.5)
		}},
		{"tags as []any{1}", "wiki-pin3-tags-int-entry", func(payload map[string]any) {
			payload["tags"] = []any{1}
		}},
		{"tags as scalar string", "wiki-pin3-tags-scalar", func(payload map[string]any) {
			payload["tags"] = "not-a-list"
		}},
		{"body as int", "wiki-pin3-body-int", func(payload map[string]any) {
			payload["body"] = 42
		}},
		{"pending_at as string", "wiki-pin3-pendingat-string", func(payload map[string]any) {
			payload["pending_at"] = "pending-time"
		}},
		{"body_sha256 present-but-wrong", "wiki-pin3-wrong-hash", func(payload map[string]any) {
			wrongSum := sha256.Sum256([]byte("something else"))
			payload["body_sha256"] = hex.EncodeToString(wrongSum[:])
		}},
	}
	for _, tc := range strictCases {
		t.Run(tc.name, func(t *testing.T) {
			db := wikiOpenDB(t)
			wikiRegister(t, tc.namespace)

			payload := wikiVerifierValidPayload("wiki/strict.md", body)
			tc.mutate(payload)
			raw, errEncode := records.EncodePayload(payload)
			require.NoError(t, errEncode)
			errSeed := db.Update(func(tx *gneiss.Tx) error {
				_, errCreate := tx.CreateRecord(string(wiki.PagesBucketName(tc.namespace)), raw, nil)
				return errCreate
			})
			require.ErrorIs(t, errSeed, wiki.ErrCorruptPage, "seed %s: got %v", tc.name, errSeed)
			require.Equal(t, 0, wikiPageCount(t, db, tc.namespace), "seed %s must leave zero live rows", tc.name)
		})
	}

	t.Run("absent body_sha256 is computed on read", func(t *testing.T) {
		db := wikiOpenDB(t)
		namespace := "wiki-pin3-absent-hash"
		wikiRegister(t, namespace)

		wikiVerifierSeedPayload(t, db, namespace, wikiVerifierValidPayload("wiki/absent-hash.md", body))

		got, found := wikiGetPage(t, db, namespace, "wiki/absent-hash.md")
		require.True(t, found)
		bodySum := sha256.Sum256([]byte(body))
		require.Equal(t, hex.EncodeToString(bodySum[:]), got.BodySHA256)
		require.Equal(t, body, got.Body)
	})

	t.Run("unknown extra key tolerated", func(t *testing.T) {
		db := wikiOpenDB(t)
		namespace := "wiki-pin3-unknown-key"
		wikiRegister(t, namespace)

		payload := wikiVerifierValidPayload("wiki/unknown-key.md", body)
		payload["x_future_unknown"] = "surprise"
		wikiVerifierSeedPayload(t, db, namespace, payload)

		got, found := wikiGetPage(t, db, namespace, "wiki/unknown-key.md")
		require.True(t, found)
		require.Equal(t, "wiki/unknown-key.md", got.Path)
		require.Equal(t, "Decode Pin Title", got.Title)
		require.Equal(t, "draft", got.Status)
		require.Equal(t, "pin-origin", got.Origin)
		require.Equal(t, []string{"alpha", "beta"}, got.Tags)
		require.Equal(t, int64(1700000000000), got.Created.UnixMilli())
		require.Equal(t, body, got.Body)
	})

	t.Run("present correct body_sha256 accepted", func(t *testing.T) {
		db := wikiOpenDB(t)
		namespace := "wiki-pin3-correct-hash"
		wikiRegister(t, namespace)

		bodySum := sha256.Sum256([]byte(body))
		wantHash := hex.EncodeToString(bodySum[:])
		payload := wikiVerifierValidPayload("wiki/correct-hash.md", body)
		payload["body_sha256"] = wantHash
		wikiVerifierSeedPayload(t, db, namespace, payload)

		got, found := wikiGetPage(t, db, namespace, "wiki/correct-hash.md")
		require.True(t, found)
		require.Equal(t, wantHash, got.BodySHA256)
		require.Equal(t, body, got.Body)
	})

	// Nil-vs-empty list round-trip, fixture-test style: one page
	// with all-nil lists, one with all-empty-non-nil lists.
	db := wikiOpenDB(t)
	namespace := "wiki-pin3-lists"
	wikiRegister(t, namespace)

	nilPage := wiki.Page{
		Path:   "wiki/nil-lists.md",
		Title:  "Nil Lists",
		Status: "draft",
		Body:   "nil lists body",
	}
	wikiPutPage(t, db, namespace, nilPage)
	gotNil, found := wikiGetPage(t, db, namespace, nilPage.Path)
	require.True(t, found)
	require.Equal(t, nilPage.Tags, gotNil.Tags, "Tags nil case")
	require.Equal(t, nilPage.Links, gotNil.Links, "Links nil case")
	require.Equal(t, nilPage.SourcePaths, gotNil.SourcePaths, "SourcePaths nil case")
	require.Equal(t, nilPage.Sources, gotNil.Sources, "Sources nil case")
	require.Nil(t, gotNil.Tags, "Tags nil case")
	require.Nil(t, gotNil.Links, "Links nil case")
	require.Nil(t, gotNil.SourcePaths, "SourcePaths nil case")
	require.Nil(t, gotNil.Sources, "Sources nil case")

	emptyPage := wiki.Page{
		Path:        "wiki/empty-lists.md",
		Title:       "Empty Lists",
		Status:      "draft",
		Tags:        []string{},
		Links:       []string{},
		SourcePaths: []string{},
		Sources:     []string{},
		Body:        "empty lists body",
	}
	wikiPutPage(t, db, namespace, emptyPage)
	gotEmpty, found := wikiGetPage(t, db, namespace, emptyPage.Path)
	require.True(t, found)
	require.Equal(t, emptyPage.Tags, gotEmpty.Tags, "Tags empty case")
	require.Equal(t, emptyPage.Links, gotEmpty.Links, "Links empty case")
	require.Equal(t, emptyPage.SourcePaths, gotEmpty.SourcePaths, "SourcePaths empty case")
	require.Equal(t, emptyPage.Sources, gotEmpty.Sources, "Sources empty case")
	require.NotNil(t, gotEmpty.Tags, "Tags empty case")
	require.NotNil(t, gotEmpty.Links, "Links empty case")
	require.NotNil(t, gotEmpty.SourcePaths, "SourcePaths empty case")
	require.NotNil(t, gotEmpty.Sources, "Sources empty case")
	require.Len(t, gotEmpty.Tags, 0, "Tags empty case")
	require.Len(t, gotEmpty.Links, 0, "Links empty case")
	require.Len(t, gotEmpty.SourcePaths, 0, "SourcePaths empty case")
	require.Len(t, gotEmpty.Sources, 0, "Sources empty case")
}

// W4: every string field and every list entry refuses oversize
// values with ErrFieldTooLarge; exactly-at-limit values store; a
// 1 MiB body round-trips byte-identical; bad namespaces panic in
// Register and refuse typed on PutPage/DeletePage/GetPage/
// PagesByStatus.
func TestWikiValidationCompleteness(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-pin4-validation"
	wikiRegister(t, namespace)

	validPage := func() wiki.Page {
		return wiki.Page{
			Path:   "wiki/pin4-valid.md",
			Title:  "Pin4 Valid",
			Status: "draft",
			Body:   "pin4 body",
		}
	}
	oversize := strings.Repeat("x", gneiss.MaxKeySize+1)
	oversizeCases := []struct {
		name   string
		mutate func(*wiki.Page)
	}{
		{"Path", func(page *wiki.Page) { page.Path = oversize }},
		{"Title", func(page *wiki.Page) { page.Title = oversize }},
		{"Type", func(page *wiki.Page) { page.Type = oversize }},
		{"Status", func(page *wiki.Page) { page.Status = oversize }},
		{"Origin", func(page *wiki.Page) { page.Origin = oversize }},
		{"PendingID", func(page *wiki.Page) { page.PendingID = oversize }},
		{"AuditVerdict", func(page *wiki.Page) { page.AuditVerdict = oversize }},
		{"Source", func(page *wiki.Page) { page.Source = oversize }},
		{"CitationURL", func(page *wiki.Page) { page.CitationURL = oversize }},
		{"Tags entry", func(page *wiki.Page) { page.Tags = []string{"ok", oversize} }},
		{"Links entry", func(page *wiki.Page) { page.Links = []string{"ok", oversize} }},
		{"SourcePaths entry", func(page *wiki.Page) { page.SourcePaths = []string{"ok", oversize} }},
		{"Sources entry", func(page *wiki.Page) { page.Sources = []string{"ok", oversize} }},
	}
	for _, tc := range oversizeCases {
		page := validPage()
		tc.mutate(&page)
		errPut := db.Update(func(tx *gneiss.Tx) error {
			_, errPutPage := wiki.PutPage(tx, namespace, page)
			return errPutPage
		})
		require.ErrorIs(t, errPut, wiki.ErrFieldTooLarge, "oversize %s: got %v", tc.name, errPut)
		require.Equal(t, 0, wikiPageCount(t, db, namespace), "oversize %s must change nothing", tc.name)
	}

	// Exactly-at-limit acceptance.
	titlePage := validPage()
	titlePage.Path = "wiki/pin4-atlimit-title.md"
	titlePage.Title = strings.Repeat("t", gneiss.MaxKeySize)
	wikiPutPage(t, db, namespace, titlePage)
	gotTitle, found := wikiGetPage(t, db, namespace, titlePage.Path)
	require.True(t, found)
	require.Equal(t, titlePage.Title, gotTitle.Title)

	statusPage := validPage()
	statusPage.Path = "wiki/pin4-atlimit-status.md"
	statusPage.Status = strings.Repeat("s", gneiss.MaxKeySize)
	wikiPutPage(t, db, namespace, statusPage)

	tagPage := validPage()
	tagPage.Path = "wiki/pin4-atlimit-tag.md"
	tagPage.Tags = []string{strings.Repeat("g", gneiss.MaxKeySize)}
	wikiPutPage(t, db, namespace, tagPage)

	pathPage := validPage()
	pathPage.Path = strings.Repeat("p", gneiss.MaxKeySize)
	wikiPutPage(t, db, namespace, pathPage)

	// Body rides as payload bytes, not a key: 1 MiB stores and
	// round-trips byte-identical.
	bigBody := strings.Repeat("0123456789abcdef", (1<<20)/16)
	require.Equal(t, 1<<20, len(bigBody))
	bigPage := validPage()
	bigPage.Path = "wiki/pin4-big-body.md"
	bigPage.Body = bigBody
	wikiPutPage(t, db, namespace, bigPage)
	gotBig, found := wikiGetPage(t, db, namespace, bigPage.Path)
	require.True(t, found)
	require.Equal(t, bigBody, gotBig.Body)

	// Four at-limit pages plus the big-body page; every refusal
	// below must leave that count untouched.
	require.Equal(t, 5, wikiPageCount(t, db, namespace))

	badNamespaces := []struct {
		label     string
		namespace string
		want      error
	}{
		{"empty", "", wiki.ErrEmptyNamespace},
		{"index root bucket", index.RootBucket, wiki.ErrReservedNamespace},
		{"records schema bucket", records.SchemaBucketName, wiki.ErrReservedNamespace},
		{"oversize namespace", strings.Repeat("n", gneiss.MaxKeySize), wiki.ErrFieldTooLarge},
		{"history-derived", "_history_x", wiki.ErrReservedNamespace},
		{"manifest-derived", "_manifest_x", wiki.ErrReservedNamespace},
	}
	for _, tc := range badNamespaces {
		require.Panics(t, func() { wiki.Register(tc.namespace) }, "Register(%s)", tc.label)
		// Hygiene: a panicking Register defines nothing, but drop
		// any partial/stale declaration like the register helper.
		wiki.Unregister(tc.namespace)

		candidate := validPage()
		errPut := db.Update(func(tx *gneiss.Tx) error {
			_, errPutPage := wiki.PutPage(tx, tc.namespace, candidate)
			return errPutPage
		})
		require.ErrorIs(t, errPut, tc.want, "PutPage %s: got %v", tc.label, errPut)

		errDelete := db.Update(func(tx *gneiss.Tx) error {
			return wiki.DeletePage(tx, tc.namespace, candidate.Path)
		})
		require.ErrorIs(t, errDelete, tc.want, "DeletePage %s: got %v", tc.label, errDelete)

		var errGet, errSeekPages error
		var foundGet bool
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			_, foundGet, errGet = wiki.GetPage(tx, tc.namespace, candidate.Path)
			_, errSeekPages = wiki.PagesByStatus(tx, tc.namespace, "draft")
			return nil
		}))
		require.ErrorIs(t, errGet, tc.want, "GetPage %s: got %v", tc.label, errGet)
		require.False(t, foundGet, "GetPage %s must not find", tc.label)
		require.ErrorIs(t, errSeekPages, tc.want, "PagesByStatus %s: got %v", tc.label, errSeekPages)
	}
	require.Equal(t, 5, wikiPageCount(t, db, namespace), "bad-namespace refusals must change nothing")
}
