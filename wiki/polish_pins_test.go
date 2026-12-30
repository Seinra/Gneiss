package wiki_test

// Characterization golden for the R2-001/R2-002/R2-003 polish slice
// (odd/tasks/gneiss-wiki-consumption.md, Log L11): pins the exact
// stored page payload bytes and decoded field map of a
// fully-populated Page against the pre-refactor encoder, so the
// schema-inventory refactor in wiki.go (one page-field spec driving
// encode/decode/validate) must preserve byte-level payload
// equivalence. The expected map below is hand-derived from the
// pre-refactor encodePagePayload inventory: snake_case keys, times
// as Unix-millisecond integers, nil-vs-empty list distinction
// preserved, body_sha256 as lowercase hex sha256(body), and
// fts_rowid as the FNV-1a 64 rowid of the path (computed here with
// the stdlib hash/fnv oracle, independent of wiki.RowIDForPath).
//
// Sequential like wiki_test.go (process-global index registry, no
// t.Parallel), unique namespace, TempDir DB via the wiki-prefixed
// helpers from wiki_test.go.

import (
	"crypto/sha256"
	"encoding/hex"
	"hash/fnv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/records"
	"github.com/Seinra/gneiss/v2/wiki"
)

func TestWikiPagePayloadCharacterizationPin(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-polish-pin"
	wikiRegister(t, namespace)

	const pinPath = "wiki/polish-pin-page.md"
	const pinBody = "Polish pin body — café ☃ 日本語 🚀\nsecond line ünïcode\n"

	bodySum := sha256.Sum256([]byte(pinBody))
	wantBodyHash := hex.EncodeToString(bodySum[:])

	rowIDHash := fnv.New64a()
	_, errWrite := rowIDHash.Write([]byte(pinPath))
	require.NoError(t, errWrite)
	wantRowID := rowIDHash.Sum64()
	require.NotZero(t, wantRowID)

	const createdMs = int64(1700000001001)
	const updatedMs = int64(1700000002002)
	const pendingAtMs = int64(1700000003003)
	const auditedMs = int64(1700000004004)

	page := wiki.Page{
		Path:         pinPath,
		Title:        "Polish Pin Title",
		Type:         "pin-type",
		Status:       "pin-status",
		Origin:       "pin-origin",
		PendingID:    "pin-pending-42",
		AuditVerdict: "pin-verdict",
		Source:       "pin-source",
		CitationURL:  "https://example.invalid/pin-page?probe=1",
		Tags:         []string{"pin-tag-alpha", "pin-tag-beta"},
		Links:        []string{},
		SourcePaths:  nil,
		Sources:      []string{"pin-source-one"},
		Created:      time.UnixMilli(createdMs).UTC(),
		Updated:      time.UnixMilli(updatedMs).UTC(),
		PendingAt:    time.UnixMilli(pendingAtMs).UTC(),
		AuditedAt:    time.UnixMilli(auditedMs).UTC(),
		Body:         pinBody,
		BodySHA256:   wantBodyHash,
		FTSRowID:     wantRowID,
	}
	require.NotNil(t, page.Links)
	require.Nil(t, page.SourcePaths)

	returnedHash := wikiPutPage(t, db, namespace, page)
	require.Equal(t, wantBodyHash, returnedHash)

	// Read the RAW stored record payload: seek by_path, fetch the
	// record, and compare both the decoded field map and the
	// canonical-CBOR bytes against the hand-derived expectation.
	var storedData []byte
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		keys, errSeek := tx.SeekRecordIndex(wiki.PagesBucketName(namespace), []byte(wiki.IndexByPath), []byte(pinPath))
		require.NoError(t, errSeek)
		var foundKeys [][]byte
		for key := range keys {
			foundKeys = append(foundKeys, append([]byte(nil), key...))
		}
		require.Len(t, foundKeys, 1, "exactly one live record for %s", pinPath)
		rec, errGet := tx.GetRecord(wiki.PagesBucketName(namespace), foundKeys[0])
		require.NoError(t, errGet)
		storedData = append([]byte(nil), rec.Data...)
		return nil
	}))
	require.NotEmpty(t, storedData)

	// CBOR decodes unsigned integers into uint64 and arrays into
	// []any; the pre-refactor encoder writes int64 millisecond
	// times and uint64 rowids with identical canonical bytes (see
	// the byte-equality assert below), so the decoded expectation
	// uses the decoder's dynamic types.
	expectedPayload := map[string]any{
		"path":          pinPath,
		"title":         "Polish Pin Title",
		"type":          "pin-type",
		"tags":          []any{"pin-tag-alpha", "pin-tag-beta"},
		"links":         []any{},
		"created":       uint64(createdMs),
		"updated":       uint64(updatedMs),
		"status":        "pin-status",
		"origin":        "pin-origin",
		"pending_id":    "pin-pending-42",
		"pending_at":    uint64(pendingAtMs),
		"audited":       uint64(auditedMs),
		"audit_verdict": "pin-verdict",
		"source":        "pin-source",
		"source_paths":  nil,
		"sources":       []any{"pin-source-one"},
		"citation_url":  "https://example.invalid/pin-page?probe=1",
		"body":          pinBody,
		"body_sha256":   wantBodyHash,
		"fts_rowid":     wantRowID,
	}

	decodedPayload, errDecode := records.DecodePayload(storedData)
	require.NoError(t, errDecode)
	require.Equal(t, expectedPayload, decodedPayload)

	expectedBytes, errEncode := records.EncodePayload(expectedPayload)
	require.NoError(t, errEncode)
	require.Equal(t, expectedBytes, storedData, "canonical CBOR bytes must stay identical through the refactor")
}
