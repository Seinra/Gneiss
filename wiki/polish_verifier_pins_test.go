package wiki_test

// Durable regression pins for the polish-slice verifier warnings
// W1/W2 (odd/tasks/gneiss-wiki-consumption.md, Log L27), plus locks
// for the R2-003 reserved-prefix derivation and the R2-001
// corrupt-sibling resolver:
//
//   - W1: Title-before-Status order in pageFields is load-bearing
//     first-error precedence in both validation and decode. Killing
//     the Title<->Status table order must turn this red (title is
//     reported first in both legs).
//   - W2: multi-mistyped decode precedence is accepted declared
//     drift (Log L27), locked deliberately as the candidate's
//     order: tags before body, created before body_sha256, body
//     before fts_rowid.
//   - R2-003: the reserved-prefix guard derives from the history
//     substrate constructors, byte-exact at the empty namespace.
//   - R2-001: one corrupt-before-match resolver serves GetPage,
//     DeletePage, and PutPage-replace alike — a corrupt sibling
//     sorting first fails every surface closed, storing nothing.
//
// RED applicability: these pins lock behavior the L27 verifier
// already proved correct by probe (no production change in this
// slice), so there is no failing-first RED to capture. Each pin
// instead asserts the exact observable its mutant flips (first
// error message, reserved/no-index sentinel, corrupt-first seek
// order plus per-op wrap strings), so a mutant cannot stay green.
//
// Sequential like wiki_test.go (process-global index registry, no
// t.Parallel), unique namespace per test/subcase, TempDir DBs and
// the wiki-prefixed helpers from wiki_test.go /
// verifier_pins_test.go reused where they exist.

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/records"
	"github.com/Seinra/gneiss/v2/wiki"
)

// wikiPolishVerifierReplaceRaw replaces one stored record's payload
// bytes in place via the raw bucket Put pattern from
// TestWikiCorruptPayloadFailsClosed (records.Marshal of the fetched
// record with rec.Data swapped), bypassing index maintenance so the
// corruption lands exactly where a read will meet it.
func wikiPolishVerifierReplaceRaw(t *testing.T, db *gneiss.DB, namespace string, recordKey, rawData []byte) {
	t.Helper()
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		rec, errGet := tx.GetRecord(wiki.PagesBucketName(namespace), recordKey)
		require.NoError(t, errGet)
		rec.Data = rawData
		rawRecord, errMarshal := records.Marshal(rec)
		require.NoError(t, errMarshal)
		return tx.Bucket(wiki.PagesBucketName(namespace)).Put(recordKey, rawRecord)
	}))
}

// wikiPolishVerifierReplacePayload encodes payload and plants it as
// the raw data of recordKey (see wikiPolishVerifierReplaceRaw).
func wikiPolishVerifierReplacePayload(t *testing.T, db *gneiss.DB, namespace string, recordKey []byte, payload map[string]any) {
	t.Helper()
	rawPayload, errEncode := records.EncodePayload(payload)
	require.NoError(t, errEncode)
	wikiPolishVerifierReplaceRaw(t, db, namespace, recordKey, rawPayload)
}

// wikiPolishVerifierSeekKeys returns every by_path key for path in
// seek (record-key) order, copied out of the tx.
func wikiPolishVerifierSeekKeys(t *testing.T, db *gneiss.DB, namespace, path string) [][]byte {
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
	return foundKeys
}

// wikiPolishVerifierGetPageError calls GetPage in a read tx and
// returns its (possibly nil) error uncaptured by the outer View.
func wikiPolishVerifierGetPageError(t *testing.T, db *gneiss.DB, namespace, path string) error {
	t.Helper()
	var errGet error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, _, errGet = wiki.GetPage(tx, namespace, path)
		return nil
	}))
	return errGet
}

// W1: Title precedes Status in pageFields, and that order is the
// first-error precedence for both oversize validation and
// mistyped-field decode. Swapping the Title and Status table
// entries must turn both legs red.
func TestWikiPageFieldPrecedencePins(t *testing.T) {
	t.Run("validation title oversize wins over status oversize", func(t *testing.T) {
		db := wikiOpenDB(t)
		namespace := "wiki-polishverifier-w1-validation"
		wikiRegister(t, namespace)

		oversize := strings.Repeat("x", gneiss.MaxKeySize+1)
		page := wiki.Page{
			Path:   "wiki/polish-w1-validation.md",
			Title:  oversize,
			Status: oversize,
			Body:   "w1 validation body",
		}
		var errPut error
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			_, errPut = wiki.PutPage(tx, namespace, page)
			return nil
		}))
		require.ErrorIs(t, errPut, wiki.ErrFieldTooLarge, "both-oversize PutPage: got %v", errPut)
		require.Contains(t, errPut.Error(), "title is", "title must win over status: got %v", errPut)
		require.Equal(t, 0, wikiPageCount(t, db, namespace), "refused put must store nothing")
	})

	t.Run("decode title mistyped wins over status mistyped", func(t *testing.T) {
		db := wikiOpenDB(t)
		namespace := "wiki-polishverifier-w1-decode"
		wikiRegister(t, namespace)

		path := "wiki/polish-w1-decode.md"
		page := wiki.Page{
			Path:   path,
			Title:  "W1 Decode Title",
			Status: "draft",
			Body:   "w1 decode body",
		}
		wikiPutPage(t, db, namespace, page)
		recordKey := wikiVerifierSeekOnlyKey(t, db, namespace, path)

		payload := wikiVerifierValidPayload(path, page.Body)
		payload["title"] = 42
		payload["status"] = 42
		wikiPolishVerifierReplacePayload(t, db, namespace, recordKey, payload)

		errGet := wikiPolishVerifierGetPageError(t, db, namespace, path)
		require.ErrorIs(t, errGet, wiki.ErrCorruptPage, "GetPage: got %v", errGet)
		require.Contains(t, errGet.Error(), `field "title" is not a string`, "title must win over status: got %v", errGet)
	})
}

// W2: accepted declared drift (Log L27) — with multiple mistyped
// fields the first decode error is the candidate's table order,
// never the loose body/body_sha256-first order. Each case runs in
// its own PutPage+corrupt cycle on its own path/namespace so the
// corruptions cannot leak between cases.
func TestWikiMultiMistypedDecodePrecedencePins(t *testing.T) {
	cases := []struct {
		name      string
		namespace string
		path      string
		mutate    func(map[string]any)
		want      string
	}{
		{
			name:      "body and tags mistyped reports tags",
			namespace: "wiki-polishverifier-w2-body-tags",
			path:      "wiki/polish-w2-body-tags.md",
			mutate: func(payload map[string]any) {
				payload["body"] = 42
				payload["tags"] = 42
			},
			want: `field "tags" is not a list`,
		},
		{
			name:      "body_sha256 and created mistyped reports created",
			namespace: "wiki-polishverifier-w2-sha-created",
			path:      "wiki/polish-w2-sha-created.md",
			mutate: func(payload map[string]any) {
				payload["body_sha256"] = 42
				payload["created"] = "oops"
			},
			want: `field "created" is not an integer`,
		},
		{
			name:      "body and fts_rowid mistyped reports body",
			namespace: "wiki-polishverifier-w2-body-rowid",
			path:      "wiki/polish-w2-body-rowid.md",
			mutate: func(payload map[string]any) {
				payload["body"] = 42
				payload["fts_rowid"] = "oops"
			},
			want: `field "body" is not a string`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := wikiOpenDB(t)
			wikiRegister(t, tc.namespace)

			page := wiki.Page{
				Path:   tc.path,
				Title:  "W2 Pin Title",
				Status: "draft",
				Tags:   []string{"w2"},
				Body:   "w2 pin body",
			}
			wikiPutPage(t, db, tc.namespace, page)
			recordKey := wikiVerifierSeekOnlyKey(t, db, tc.namespace, tc.path)

			payload := wikiVerifierValidPayload(tc.path, page.Body)
			tc.mutate(payload)
			wikiPolishVerifierReplacePayload(t, db, tc.namespace, recordKey, payload)

			errGet := wikiPolishVerifierGetPageError(t, db, tc.namespace, tc.path)
			require.ErrorIs(t, errGet, wiki.ErrCorruptPage, "GetPage %s: got %v", tc.name, errGet)
			require.Contains(t, errGet.Error(), tc.want, "GetPage %s: got %v", tc.name, errGet)
		})
	}
}

// R2-003 lock: the reserved prefixes are derived from the history
// substrate constructors (byte-exact at the empty namespace), so
// namespaces deriving _history_/_manifest_-prefixed buckets refuse
// as reserved while the one-byte-short "_histor" falls through to
// the unregistered-namespace verdict.
func TestWikiReservedPrefixDerivationPin(t *testing.T) {
	require.Equal(t, "_history_", string(history.HistoryBucketName("")))
	require.Equal(t, "_manifest_", string(history.ManifestBucketName("")))

	db := wikiOpenDB(t)
	for _, namespace := range []string{"_history", "_history_x", "_manifest", "_manifest_x"} {
		errGet := wikiPolishVerifierGetPageError(t, db, namespace, "wiki/reserved.md")
		require.ErrorIs(t, errGet, wiki.ErrReservedNamespace, "GetPage namespace %q: got %v", namespace, errGet)
	}

	errShort := wikiPolishVerifierGetPageError(t, db, "_histor", "wiki/reserved.md")
	require.ErrorIs(t, errShort, index.ErrNoSuchIndex, "GetPage namespace %q: got %v", "_histor", errShort)
}

// R2-001 lock: with a corrupt row and a valid row for the same
// path, the corrupt row sorts first (ULID order) and the shared
// resolver fails closed on every surface — GetPage, DeletePage,
// and PutPage-replace — under its own op wrap, leaving both rows
// stored. A resolver that skipped undecodable rows to reach the
// valid sibling would turn every leg green and must die here.
func TestWikiCorruptSiblingResolverPin(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-polishverifier-sibling"
	wikiRegister(t, namespace)

	path := "wiki/polish-corrupt-sibling.md"
	page := wiki.Page{
		Path:   path,
		Title:  "Sibling A",
		Status: "draft",
		Tags:   []string{"sibling"},
		Body:   "valid sibling body",
	}
	wikiPutPage(t, db, namespace, page)
	corruptKey := wikiVerifierSeekOnlyKey(t, db, namespace, path)
	require.NotEmpty(t, corruptKey)

	wikiPolishVerifierReplaceRaw(t, db, namespace, corruptKey, []byte{0xff, 0x00})

	// Brief sleep so the second row's ULID sorts strictly after
	// the corrupt row's.
	time.Sleep(5 * time.Millisecond)
	minimalPayload := map[string]any{
		"path":   path,
		"title":  "Sibling B",
		"status": "published",
		"body":   "second valid body",
	}
	rawMinimal, errEncode := records.EncodePayload(minimalPayload)
	require.NoError(t, errEncode)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, errCreate := tx.CreateRecord(string(wiki.PagesBucketName(namespace)), rawMinimal, nil)
		return errCreate
	}))

	seekKeys := wikiPolishVerifierSeekKeys(t, db, namespace, path)
	require.Len(t, seekKeys, 2, "exactly the corrupt row plus the valid sibling")
	require.Equal(t, corruptKey, seekKeys[0], "corrupt row must sort first")
	require.NotEqual(t, corruptKey, seekKeys[1], "valid sibling must sort second")

	errGet := wikiPolishVerifierGetPageError(t, db, namespace, path)
	require.ErrorIs(t, errGet, wiki.ErrCorruptPage, "GetPage: got %v", errGet)
	require.Contains(t, errGet.Error(), "wiki-get-page", "GetPage: got %v", errGet)

	var errDelete error
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		errDelete = wiki.DeletePage(tx, namespace, path)
		return nil
	}))
	require.ErrorIs(t, errDelete, wiki.ErrCorruptPage, "DeletePage: got %v", errDelete)
	require.Contains(t, errDelete.Error(), "wiki-delete-page", "DeletePage: got %v", errDelete)

	var errPut error
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, errPut = wiki.PutPage(tx, namespace, page)
		return nil
	}))
	require.ErrorIs(t, errPut, wiki.ErrCorruptPage, "PutPage: got %v", errPut)
	require.Contains(t, errPut.Error(), "wiki-put-page", "PutPage: got %v", errPut)

	require.Equal(t, 2, wikiPageCount(t, db, namespace), "both rows must survive every refusal")
}
