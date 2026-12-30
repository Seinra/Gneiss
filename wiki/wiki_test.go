package wiki_test

// T1 RED (S1-S3, D1-D5): wiki domain schema over the
// records/index/history substrate. Table/TempDir through the public
// wiki surface. The index registry is process-global: no
// t.Parallel anywhere in this file, a unique namespace per test,
// cleanup unregisters.
//
// Fixture provenance: wiki/testdata/crystallize-wiki-minimal.json is
// read-only producer output generated through Crystallize's own
// Compile (spike method); producer.commit is pinned below.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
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

type wikiFixtureFrontmatter struct {
	Title        string   `json:"title"`
	Type         string   `json:"type"`
	Tags         []string `json:"tags"`
	Links        []string `json:"links"`
	CreatedMs    int64    `json:"created_ms"`
	UpdatedMs    int64    `json:"updated_ms"`
	Status       string   `json:"status"`
	Origin       string   `json:"origin"`
	PendingID    string   `json:"pending_id"`
	PendingAtMs  int64    `json:"pending_at_ms"`
	AuditedMs    int64    `json:"audited_ms"`
	AuditVerdict string   `json:"audit_verdict"`
	Source       string   `json:"source"`
	SourcePaths  []string `json:"source_paths"`
	Sources      []string `json:"sources"`
	CitationURL  string   `json:"citation_url"`
}

type wikiFixturePage struct {
	Path        string                 `json:"path"`
	ContainerID string                 `json:"container_id"`
	Size        int64                  `json:"size"`
	Frontmatter wikiFixtureFrontmatter `json:"frontmatter"`
	Body        string                 `json:"body"`
}

type wikiFixture struct {
	Producer struct {
		Repo   string `json:"repo"`
		Commit string `json:"commit"`
		Branch string `json:"branch"`
	} `json:"producer"`
	Pages []wikiFixturePage `json:"pages"`
}

func wikiOpenDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, errOpen := gneiss.Open(filepath.Join(t.TempDir(), "wiki.db"), 0o600, nil)
	require.NoError(t, errOpen)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func wikiRegister(t *testing.T, namespace string) {
	t.Helper()
	wiki.Register(namespace)
	t.Cleanup(func() { wiki.Unregister(namespace) })
}

func wikiPutPage(t *testing.T, db *gneiss.DB, namespace string, page wiki.Page) string {
	t.Helper()
	var computedHash string
	var errPut error
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		computedHash, errPut = wiki.PutPage(tx, namespace, page)
		return errPut
	}))
	return computedHash
}

func wikiGetPage(t *testing.T, db *gneiss.DB, namespace, path string) (wiki.Page, bool) {
	t.Helper()
	var out wiki.Page
	var found bool
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errGet error
		out, found, errGet = wiki.GetPage(tx, namespace, path)
		return errGet
	}))
	return out, found
}

func wikiPagesByStatus(t *testing.T, db *gneiss.DB, namespace, status string) []wiki.Page {
	t.Helper()
	var out []wiki.Page
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = wiki.PagesByStatus(tx, namespace, status)
		return errSeek
	}))
	return out
}

func wikiPagesByTag(t *testing.T, db *gneiss.DB, namespace, tag string) []wiki.Page {
	t.Helper()
	var out []wiki.Page
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = wiki.PagesByTag(tx, namespace, tag)
		return errSeek
	}))
	return out
}

func wikiBucketCount(t *testing.T, db *gneiss.DB, bucket []byte) int {
	t.Helper()
	count := 0
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket(bucket)
		if bkt == nil {
			return nil
		}
		return bkt.ForEach(func(_, _ []byte) error { count++; return nil })
	}))
	return count
}

func wikiPageCount(t *testing.T, db *gneiss.DB, namespace string) int {
	t.Helper()
	return wikiBucketCount(t, db, wiki.PagesBucketName(namespace))
}

func wikiHistoryRowCount(t *testing.T, db *gneiss.DB, namespace string) int {
	t.Helper()
	return wikiBucketCount(t, db, history.HistoryBucketName(string(wiki.PagesBucketName(namespace))))
}

func wikiLoadFixture(t *testing.T) wikiFixture {
	t.Helper()
	fileHandle, errOpen := os.Open(filepath.Join("testdata", "crystallize-wiki-minimal.json"))
	require.NoError(t, errOpen)
	defer func() { _ = fileHandle.Close() }()
	decoder := json.NewDecoder(fileHandle)
	var fixture wikiFixture
	require.NoError(t, decoder.Decode(&fixture))
	// Framing pin: a second decode must hit io.EOF (trailing-token EOF
	// pin, spike pattern) — Decoder.More never proves completeness.
	var trailingValue any
	require.ErrorIs(t, decoder.Decode(&trailingValue), io.EOF)
	return fixture
}

func wikiTimeFromMs(msValue int64) time.Time {
	if msValue == 0 {
		return time.Time{}
	}
	return time.UnixMilli(msValue).UTC()
}

func wikiProducerPage(fixturePage wikiFixturePage) wiki.Page {
	frontmatter := fixturePage.Frontmatter
	return wiki.Page{
		Path:         fixturePage.Path,
		Title:        frontmatter.Title,
		Type:         frontmatter.Type,
		Status:       frontmatter.Status,
		Origin:       frontmatter.Origin,
		PendingID:    frontmatter.PendingID,
		AuditVerdict: frontmatter.AuditVerdict,
		Source:       frontmatter.Source,
		CitationURL:  frontmatter.CitationURL,
		Tags:         frontmatter.Tags,
		Links:        frontmatter.Links,
		SourcePaths:  frontmatter.SourcePaths,
		Sources:      frontmatter.Sources,
		Created:      wikiTimeFromMs(frontmatter.CreatedMs),
		Updated:      wikiTimeFromMs(frontmatter.UpdatedMs),
		PendingAt:    wikiTimeFromMs(frontmatter.PendingAtMs),
		AuditedAt:    wikiTimeFromMs(frontmatter.AuditedMs),
		Body:         fixturePage.Body,
	}
}

func wikiExpectedPage(fixturePage wikiFixturePage) wiki.Page {
	expected := wikiProducerPage(fixturePage)
	expected.BodySHA256 = fixturePage.ContainerID
	return expected
}

func wikiRequireStringSliceEqual(t *testing.T, fieldName string, want, got []string) {
	t.Helper()
	if want == nil {
		require.Nil(t, got, "%s: want nil slice, got %#v", fieldName, got)
		return
	}
	require.NotNil(t, got, "%s: want non-nil slice %#v", fieldName, want)
	require.Equal(t, want, got, fieldName)
}

func wikiRequirePageEqual(t *testing.T, want, got wiki.Page) {
	t.Helper()
	require.Equal(t, want.Path, got.Path, "Path")
	require.Equal(t, want.Title, got.Title, "Title")
	require.Equal(t, want.Type, got.Type, "Type")
	require.Equal(t, want.Status, got.Status, "Status")
	require.Equal(t, want.Origin, got.Origin, "Origin")
	require.Equal(t, want.PendingID, got.PendingID, "PendingID")
	require.Equal(t, want.AuditVerdict, got.AuditVerdict, "AuditVerdict")
	require.Equal(t, want.Source, got.Source, "Source")
	require.Equal(t, want.CitationURL, got.CitationURL, "CitationURL")
	wikiRequireStringSliceEqual(t, "Tags", want.Tags, got.Tags)
	wikiRequireStringSliceEqual(t, "Links", want.Links, got.Links)
	wikiRequireStringSliceEqual(t, "SourcePaths", want.SourcePaths, got.SourcePaths)
	wikiRequireStringSliceEqual(t, "Sources", want.Sources, got.Sources)
	require.Equal(t, want.Created.UnixMilli(), got.Created.UnixMilli(), "Created UnixMilli")
	require.Equal(t, want.Updated.UnixMilli(), got.Updated.UnixMilli(), "Updated UnixMilli")
	require.Equal(t, want.PendingAt.UnixMilli(), got.PendingAt.UnixMilli(), "PendingAt UnixMilli")
	require.Equal(t, want.AuditedAt.UnixMilli(), got.AuditedAt.UnixMilli(), "AuditedAt UnixMilli")
	require.Equal(t, want.Body, got.Body, "Body")
	require.Equal(t, want.BodySHA256, got.BodySHA256, "BodySHA256")
}

func wikiPagePaths(pages []wiki.Page) []string {
	paths := make([]string, 0, len(pages))
	for _, page := range pages {
		paths = append(paths, page.Path)
	}
	return paths
}

// Ingest the real producer fixture: container_id is sha256(body)
// computed by Crystallize, so PutPage's returned hash agreeing with
// it is a cross-implementation sha256 agreement pin.
func TestWikiIngestsRealProducerFixture(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-fixture"
	wikiRegister(t, namespace)

	fixture := wikiLoadFixture(t)
	require.Equal(t, "10ef607d9d9386b54ea249831c5fd5e92eb2db32", fixture.Producer.Commit)
	require.Len(t, fixture.Pages, 4)

	for _, fixturePage := range fixture.Pages {
		computedHash := wikiPutPage(t, db, namespace, wikiProducerPage(fixturePage))
		require.Equal(t, fixturePage.ContainerID, computedHash, "hash for %s", fixturePage.Path)
	}

	for _, fixturePage := range fixture.Pages {
		gotPage, found := wikiGetPage(t, db, namespace, fixturePage.Path)
		require.True(t, found, "page %s not found", fixturePage.Path)
		wikiRequirePageEqual(t, wikiExpectedPage(fixturePage), gotPage)
	}

	require.Equal(t,
		[]string{"wiki/codegraph-schema.md", "wiki/edges-primitive.md"},
		wikiPagePaths(wikiPagesByStatus(t, db, namespace, "published")))
	require.Equal(t,
		[]string{"wiki/codegraph-schema.md", "wiki/graph-substrate-notes.md"},
		wikiPagePaths(wikiPagesByTag(t, db, namespace, "substrate")))

	var missingFound bool
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errGet error
		_, missingFound, errGet = wiki.GetPage(tx, namespace, "wiki/does-not-exist.md")
		return errGet
	}))
	require.False(t, missingFound)
}

// Replace-in-place on path grows neither rows nor identity; delete
// tombstones with no history append and no seek leakage; re-put
// resurrects the same body hash.
func TestWikiReplaceDeleteResurrect(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-replace"
	wikiRegister(t, namespace)

	fixture := wikiLoadFixture(t)
	require.NotEmpty(t, fixture.Pages)
	original := wikiProducerPage(fixture.Pages[0])
	firstHash := wikiPutPage(t, db, namespace, original)
	require.Equal(t, fixture.Pages[0].ContainerID, firstHash)
	require.Equal(t, 1, wikiPageCount(t, db, namespace))
	require.Equal(t, 1, wikiHistoryRowCount(t, db, namespace))

	modified := original
	modified.Body = original.Body + "\nUpdated paragraph.\n"
	modified.Status = "published"
	bodySum := sha256.Sum256([]byte(modified.Body))
	wantModifiedHash := hex.EncodeToString(bodySum[:])
	modifiedHash := wikiPutPage(t, db, namespace, modified)
	require.Equal(t, wantModifiedHash, modifiedHash)
	require.Equal(t, 1, wikiPageCount(t, db, namespace))
	require.Equal(t, 2, wikiHistoryRowCount(t, db, namespace))

	gotModified, found := wikiGetPage(t, db, namespace, original.Path)
	require.True(t, found)
	require.Equal(t, modified.Body, gotModified.Body)
	require.Equal(t, "published", gotModified.Status)
	require.Equal(t, wantModifiedHash, gotModified.BodySHA256)

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return wiki.DeletePage(tx, namespace, original.Path)
	}))
	require.Equal(t, 0, wikiPageCount(t, db, namespace))
	_, foundAfterDelete := wikiGetPage(t, db, namespace, original.Path)
	require.False(t, foundAfterDelete)
	require.Equal(t, 2, wikiHistoryRowCount(t, db, namespace))
	require.Empty(t, wikiPagesByStatus(t, db, namespace, "published"))
	require.Empty(t, wikiPagesByTag(t, db, namespace, "substrate"))

	// Idempotent delete on a miss.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return wiki.DeletePage(tx, namespace, original.Path)
	}))

	resurrectedHash := wikiPutPage(t, db, namespace, original)
	require.Equal(t, firstHash, resurrectedHash)
}

// Every typed refusal leaves the one legit page untouched.
func TestWikiValidationRefusalsChangeNothing(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-validation"
	wikiRegister(t, namespace)

	legitPage := wiki.Page{
		Path:   "wiki/legit.md",
		Title:  "Legit Page",
		Status: "draft",
		Tags:   []string{"keep"},
		Body:   "# Legit Page\n\nOriginal body.\n",
	}
	legitHash := wikiPutPage(t, db, namespace, legitPage)
	wantLegit := legitPage
	wantLegit.BodySHA256 = legitHash

	putInUpdate := func(ns string, page wiki.Page) error {
		return db.Update(func(tx *gneiss.Tx) error {
			_, errPut := wiki.PutPage(tx, ns, page)
			return errPut
		})
	}
	deleteInUpdate := func(ns, path string) error {
		return db.Update(func(tx *gneiss.Tx) error {
			return wiki.DeletePage(tx, ns, path)
		})
	}
	validPage := func() wiki.Page {
		return wiki.Page{Path: "wiki/candidate.md", Title: "Candidate", Status: "draft", Body: "candidate body"}
	}

	// Read-tx write refusals.
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errPut := wiki.PutPage(tx, namespace, validPage())
		require.True(t, errors.Is(errPut, wiki.ErrTxNotWritable), "read-tx PutPage: got %v", errPut)
		errDelete := wiki.DeletePage(tx, namespace, legitPage.Path)
		require.True(t, errors.Is(errDelete, wiki.ErrTxNotWritable), "read-tx DeletePage: got %v", errDelete)
		return nil
	}))

	emptyPathPage := validPage()
	emptyPathPage.Path = ""
	require.True(t, errors.Is(putInUpdate(namespace, emptyPathPage), wiki.ErrEmptyField), "empty Path")

	emptyTitlePage := validPage()
	emptyTitlePage.Title = ""
	require.True(t, errors.Is(putInUpdate(namespace, emptyTitlePage), wiki.ErrEmptyField), "empty Title")

	emptyStatusPage := validPage()
	emptyStatusPage.Status = ""
	require.True(t, errors.Is(putInUpdate(namespace, emptyStatusPage), wiki.ErrEmptyField), "empty Status")

	oversizeTitlePage := validPage()
	oversizeTitlePage.Title = strings.Repeat("t", gneiss.MaxKeySize+1)
	require.True(t, errors.Is(putInUpdate(namespace, oversizeTitlePage), wiki.ErrFieldTooLarge), "oversize Title")

	oversizeTagPage := validPage()
	oversizeTagPage.Tags = []string{strings.Repeat("x", gneiss.MaxKeySize+1)}
	require.True(t, errors.Is(putInUpdate(namespace, oversizeTagPage), wiki.ErrFieldTooLarge), "oversize tag")

	mismatchedHashPage := validPage()
	mismatchedHashPage.BodySHA256 = strings.Repeat("0", 64)
	require.True(t, errors.Is(putInUpdate(namespace, mismatchedHashPage), wiki.ErrBodyHashMismatch), "BodySHA256 mismatch")

	// Reserved namespace: deliberately NOT registered.
	require.True(t, errors.Is(putInUpdate("_history_wiki1", validPage()), wiki.ErrReservedNamespace), "reserved namespace")

	unregisteredNamespace := "wiki-unregistered"
	require.True(t, errors.Is(putInUpdate(unregisteredNamespace, validPage()), index.ErrNoSuchIndex), "unregistered PutPage")
	require.True(t, errors.Is(deleteInUpdate(unregisteredNamespace, legitPage.Path), index.ErrNoSuchIndex), "unregistered DeletePage")

	// Nothing changed.
	require.Equal(t, 1, wikiPageCount(t, db, namespace))
	gotLegit, found := wikiGetPage(t, db, namespace, legitPage.Path)
	require.True(t, found)
	wikiRequirePageEqual(t, wantLegit, gotLegit)
}

// A raw-corrupted stored page payload fails closed on every read
// surface; a mistyped hand-seeded payload fails at seed time
// (index maintenance decodes the full payload).
func TestWikiCorruptPayloadFailsClosed(t *testing.T) {
	db := wikiOpenDB(t)
	namespace := "wiki-corrupt"
	wikiRegister(t, namespace)

	page := wiki.Page{
		Path:   "wiki/corrupt-me.md",
		Title:  "Corrupt Me",
		Status: "draft",
		Tags:   []string{"corrupt"},
		Body:   "body to corrupt",
	}
	wikiPutPage(t, db, namespace, page)

	var recordKey []byte
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		keys, errSeek := tx.SeekRecordIndex(wiki.PagesBucketName(namespace), []byte(wiki.IndexByPath), []byte(page.Path))
		require.NoError(t, errSeek)
		for key := range keys {
			recordKey = append([]byte(nil), key...)
		}
		return nil
	}))
	require.NotEmpty(t, recordKey)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		rec, errGet := tx.GetRecord(wiki.PagesBucketName(namespace), recordKey)
		require.NoError(t, errGet)
		rec.Data = []byte{0xff, 0x00}
		raw, errMarshal := records.Marshal(rec)
		require.NoError(t, errMarshal)
		return tx.Bucket(wiki.PagesBucketName(namespace)).Put(recordKey, raw)
	}))

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, _, errGet := wiki.GetPage(tx, namespace, page.Path)
		require.True(t, errors.Is(errGet, wiki.ErrCorruptPage), "GetPage: got %v", errGet)
		_, errSeek := wiki.PagesByStatus(tx, namespace, "draft")
		require.True(t, errors.Is(errSeek, wiki.ErrCorruptPage), "PagesByStatus: got %v", errSeek)
		_, errSeek = wiki.PagesByTag(tx, namespace, "corrupt")
		require.True(t, errors.Is(errSeek, wiki.ErrCorruptPage), "PagesByTag: got %v", errSeek)
		return nil
	}))

	rawMistyped, errEncode := records.EncodePayload(map[string]any{
		"path":   "wiki/bad.md",
		"title":  42,
		"status": "draft",
		"body":   "mistyped title",
	})
	require.NoError(t, errEncode)
	errSeed := db.Update(func(tx *gneiss.Tx) error {
		_, errCreate := tx.CreateRecord(string(wiki.PagesBucketName(namespace)), rawMistyped, nil)
		return errCreate
	})
	require.True(t, errors.Is(errSeed, wiki.ErrCorruptPage), "mistyped seed: got %v", errSeed)
}
