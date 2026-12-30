// Package wiki holds the wiki-store SCHEMA on the Gneiss substrate
// (T1, S1-S3, D1-D5): pages stored as ordinary records through the
// public Tx API, with secondary indexes and history inherited from
// the records/index substrate.
//
// Frontera (S3): the schema and its state live HERE in Gneiss; the
// producer behavior (frontmatter parsing, slug/title resolution,
// link scanning, BM25 ranking) stays in the consumer (Crystallize).
// This package contains no parsing of consumer formats and no link
// extraction: Links are payload data preserved verbatim (D3), and
// graph edges over them are written explicitly by the consumer
// through the edges primitive on the derived <ns>_links bucket
// (T2; PutLink/DeleteLink/ReplaceLinks/OutLinks/InLinks).
// Gneiss only ever receives explicit link values — it never
// parses them. Path shape beyond non-empty/size is likewise
// consumer territory — producer slug rules stay in Crystallize.
//
// Identity is the logical Path (wiki/<slug>.md), the producer's
// dedup key: re-putting a path replaces that record in place (D1).
// BodySHA256 (lowercase hex sha256 of Body, computed by PutPage) is
// stored as opaque provenance, never as identity. The Body rides
// inline in the record payload for v1 (D2). Status is a verbatim
// string with no closed enum (D4, the codegraph precedent): archive
// is a replace with a new status. DeletePage tombstones the live
// record (substrate prunes its index rows) with NO history append
// and NO cascade — history retains the last live version, link
// edges are never cascaded (T2), and the page's FTS postings are
// pruned in the same tx (T3).
//
// Links (T2, D3 as refined by the U4.5 contract, acta Log L13):
// the consumer derives ONE link set per page — caller-declared
// fm.Links first (order preserved), then body-derived targets
// not already present (union, caller-first) — and feeds it here
// as explicit Link values. That derivation is consumer behavior:
// Gneiss never parses bodies or frontmatter for links.
// ReplaceLinks is the atomic apply for a recomputed set: it
// deletes every existing out-link of the source page and puts
// the new set, in the same tx. PutPage/DeletePage never touch
// links — no cascade in either direction: deleting a page
// leaves its link edges stored, and putting a page neither
// creates nor removes links. Unresolved targets are ordinary
// dangling-endpoint strings; endpoint existence is never
// checked (the edges doctrine).
//
// FTS (T3, D5): one composed positional index per namespace
// over Title, Tags, and Body lives in the substrate under the
// derived <ns>_fts index name (FTSIndexName, wiki/fts.go).
// Rowids are RowIDForPath(Path) (FNV-1a 64), persisted in the
// payload as fts_rowid and resolved back to pages through the
// by_fts_rowid index. PutPage creates the index lazily
// (idempotent CreateFTSIndex) and indexes the composed text in
// the SAME tx as the record write and history append;
// DeletePage prunes the rowid in the same tx as the tombstone.
// Search/SearchPhrase/SearchQ are candidate generation only, in
// substrate BM25 order: per-field weights and reranking stay
// consumer-side (D5), a hit with no live page fails closed with
// ErrCorruptPage, and snippets are the consumer's job over the
// resolved Page.
//
// Storage layout: each namespace owns two record buckets derived
// from the namespace (PagesBucketName: <ns>_pages, and
// LinksBucketName: <ns>_links, the codegraph multi-bucket
// precedent) plus the one substrate FTS index above, mirroring
// the codegraph bucket-derivation argument. The suffixes
// (_pages, _links, _fts) are pairwise-distinct fixed strings, so
// the derivation is injective across bucket kinds and
// namespaces (the full FTS collision argument lives on
// FTSIndexName). A
// namespace whose derived bucket starts with
// _history_/_manifest_ would alias a history or manifest bucket
// of another namespace, so namespaceBuckets refuses it
// fail-closed — applied to BOTH derived names (typed error in
// operations, panic in Register). The longest substrate FTS
// bucket derived from the namespace ("_fts_<ns>_fts_terms",
// ns+15 bytes — see namespaceBuckets) is fenced the same way:
// a namespace over MaxKeySize-15 refuses uniformly in Register
// and every operation instead of failing late inside the
// substrate FTS calls. The literal "<ns>_pages", "<ns>_links",
// and "<ns>_fts" names are reserved by this derivation.
// Index definitions are process memory and must be re-declared after
// every restart (index.Define precedent): Register per process,
// before any Put or seek.
//
// Payload: canonical CBOR via records.EncodePayload with snake_case
// keys (path, title, type, tags, links, created, updated, status,
// origin, pending_id, pending_at, audited, audit_verdict, source,
// source_paths, sources, citation_url, body, body_sha256,
// fts_rowid). Times
// ride as int64 Unix milliseconds UTC (zero time encodes 0 and
// decodes back to time.Time{}). List fields preserve the
// nil-vs-empty distinction: nil encodes null and decodes to nil,
// empty non-nil encodes an empty list and decodes non-empty.
// Decode tolerates missing fields with zero defaults (hand-written
// rows) but fails closed with ErrCorruptPage on present-but-mistyped
// fields, on a stored body_sha256 that disagrees with sha256(body),
// and on a stored fts_rowid that disagrees with RowIDForPath(path);
// an absent body_sha256 or fts_rowid is computed and filled. Index
// extractors decode the full payload, so mistyped rows fail at
// seed/maintenance time, like codegraph.
//
// Validation fails closed before anything is read or written:
// empty or oversized namespace derivations, a read tx on a write
// op, empty Path/Title/Status, string fields and list entries over
// the engine key limit, and a caller-supplied BodySHA256 that
// disagrees with the computed hash all refuse with typed errors.
// Body itself is uncapped (it rides as payload bytes, not a key).
// Link writes share the same fail-closed shape (namespace
// derivation, writable tx checked before delegating), with
// from/to/type field validation delegated to the edges layer.
//
// No engine or disk-format changes, no new dependencies: storage
// rows are ordinary record envelopes in an ordinary bucket plus the
// standard _ridx index rows and _history_<bucket> version rows.
package wiki

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/edges"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/records"
)

// Index names declared by Register.
const (
	// IndexByPath indexes page records by payload path.
	IndexByPath = "by_path"
	// IndexByStatus indexes page records by payload status.
	IndexByStatus = "by_status"
	// IndexByTag indexes page records by each payload tag.
	IndexByTag = "by_tag"
	// IndexByFTSRowID indexes page records by their decimal
	// fts_rowid (RowIDForPath of the payload path), so FTS hits
	// resolve back to live pages.
	IndexByFTSRowID = "by_fts_rowid"
)

// pagesBucketSuffix separates the page-record bucket a namespace
// owns from the namespace itself.
const pagesBucketSuffix = "_pages"

// Derived-bucket prefixes owned by the history substrate,
// mechanically derived from its bucket constructors so a
// substrate prefix change moves this guard with it (R2-003):
// HistoryBucketName("") is exactly "_history_" and
// ManifestBucketName("") is exactly "_manifest_". A namespace
// deriving a bucket with either prefix would alias a history or
// manifest bucket, so namespaceBuckets refuses it fail-closed.
var (
	historyBucketPrefix  = string(history.HistoryBucketName(""))
	manifestBucketPrefix = string(history.ManifestBucketName(""))
)

// Payload field names in the canonical-CBOR page records. The
// payload is a closed shape owned by this package; format choices
// inside opaque values (status vocabulary, origin stamps) belong
// to the producer in the consumer.
const (
	fieldPath         = "path"
	fieldTitle        = "title"
	fieldType         = "type"
	fieldTags         = "tags"
	fieldLinks        = "links"
	fieldCreated      = "created"
	fieldUpdated      = "updated"
	fieldStatus       = "status"
	fieldOrigin       = "origin"
	fieldPendingID    = "pending_id"
	fieldPendingAt    = "pending_at"
	fieldAudited      = "audited"
	fieldAuditVerdict = "audit_verdict"
	fieldSource       = "source"
	fieldSourcePaths  = "source_paths"
	fieldSources      = "sources"
	fieldCitationURL  = "citation_url"
	fieldBody         = "body"
	fieldBodySHA256   = "body_sha256"
	fieldFTSRowID     = "fts_rowid"
)

var (
	// ErrEmptyNamespace refuses operations without a namespace: an
	// unpartitioned wiki row would mix stores in one bucket.
	ErrEmptyNamespace = errors.New("wiki: empty namespace")
	// ErrReservedNamespace refuses namespaces owned by the
	// substrate itself (the record-index root, the
	// schema-snapshot bucket) and namespaces whose derived
	// bucket would alias a history/manifest bucket
	// (_history_/_manifest_-prefixed derivations).
	ErrReservedNamespace = errors.New("wiki: reserved namespace")
	// ErrEmptyField refuses pages with an empty required string
	// field (Path, Title, Status): an empty indexed value can
	// never be seeked, so the row would be unreachable garbage.
	ErrEmptyField = errors.New("wiki: empty field")
	// ErrFieldTooLarge refuses string fields (and namespace-
	// derived bucket names) over the engine key limit before
	// anything is read or written: indexed values ride as bucket
	// names and oversized names cannot exist.
	ErrFieldTooLarge = errors.New("wiki: field too large")
	// ErrCorruptPage fails closed on a stored page payload that
	// does not decode to the closed shape, or whose stored
	// body_sha256 disagrees with sha256(body).
	ErrCorruptPage = errors.New("wiki: corrupt page payload")
	// ErrBodyHashMismatch refuses a caller-supplied BodySHA256
	// that disagrees with the hash computed from Body: accepting
	// it would store provenance the body does not produce.
	ErrBodyHashMismatch = errors.New("wiki: body hash mismatch")
	// ErrRowIDMismatch refuses a caller-supplied non-zero
	// FTSRowID that disagrees with RowIDForPath(Path): accepting
	// it would detach the page from its deterministic FTS rowid.
	ErrRowIDMismatch = errors.New("wiki: fts rowid mismatch")
	// ErrTxNotWritable fails closed when a mutating wiki call runs
	// in a read tx. Typed so callers match with errors.Is.
	ErrTxNotWritable = errors.New("wiki: write requires a writable tx")
)

// Page is one wiki-store record, mirroring the producer
// frontmatter plus the inline body and its computed hash. Path is
// the identity (wiki/<slug>.md); Title stays a free payload field
// (title-slug resolution is consumer behavior, D1). Type, Status,
// Origin, PendingID, AuditVerdict, Source, and CitationURL are
// opaque producer stamps stored verbatim — Status in particular
// has no closed enum here (D4). Links are the producer's fm.Links
// preserved verbatim (D3); this package never parses links out of
// Body. BodySHA256 is lowercase hex sha256(Body), populated by
// PutPage and on every decode; a caller-supplied value must match
// the computed hash or the put refuses with ErrBodyHashMismatch.
// FTSRowID is RowIDForPath(Path), populated by PutPage and on
// every decode; a caller-supplied non-zero value must match the
// computed rowid or the put refuses with ErrRowIDMismatch. List
// fields keep the nil-vs-empty distinction end to end.
type Page struct {
	Path         string
	Title        string
	Type         string
	Status       string
	Origin       string
	PendingID    string
	AuditVerdict string
	Source       string
	CitationURL  string
	Tags         []string
	Links        []string
	SourcePaths  []string
	Sources      []string
	Created      time.Time
	Updated      time.Time
	PendingAt    time.Time
	AuditedAt    time.Time
	Body         string
	BodySHA256   string
	FTSRowID     uint64
}

// PagesBucketName derives the page-record bucket for a namespace.
func PagesBucketName(namespace string) []byte {
	return []byte(namespace + pagesBucketSuffix)
}

// namespaceBuckets validates the namespace shape and derives
// both bucket names. The reserved check mirrors codegraph: the
// namespace itself may not name substrate-owned buckets, every
// derived bucket name must fit the engine key limit, and no
// derived bucket may start with _history_/_manifest_ (the
// history/manifest collision class) — applied to BOTH derived
// names. The longest substrate FTS bucket name for the
// namespace is fenced too (see below). Validation runs before
// any read or write.
func namespaceBuckets(namespace string) (pagesBucket, linksBucket string, errValidate error) {
	switch {
	case namespace == "":
		return "", "", ErrEmptyNamespace
	case namespace == index.RootBucket || namespace == records.SchemaBucketName:
		return "", "", fmt.Errorf("%w: %s", ErrReservedNamespace, namespace)
	}
	pagesBucket = string(PagesBucketName(namespace))
	linksBucket = string(LinksBucketName(namespace))
	// Longest substrate FTS bucket for this namespace, mirroring
	// the root ftsBucketNames derivation ("_fts_" + index name +
	// "_terms", the longest of the _terms/_docs/_cfg/_pos
	// buckets) applied to FTSIndexName(namespace): ns+15 bytes.
	longestFTSBucket := "_fts_" + string(FTSIndexName(namespace)) + "_terms"
	if len(pagesBucket) > gneiss.MaxKeySize || len(linksBucket) > gneiss.MaxKeySize || len(longestFTSBucket) > gneiss.MaxKeySize {
		return "", "", fmt.Errorf("%w: namespace bucket names exceed %d bytes", ErrFieldTooLarge, gneiss.MaxKeySize)
	}
	for _, derivedBucket := range []string{pagesBucket, linksBucket} {
		if strings.HasPrefix(derivedBucket, historyBucketPrefix) || strings.HasPrefix(derivedBucket, manifestBucketPrefix) {
			return "", "", fmt.Errorf("%w: %s derives reserved bucket %s", ErrReservedNamespace, namespace, derivedBucket)
		}
	}
	return pagesBucket, linksBucket, nil
}

// Register declares the by_path/by_status/by_tag/by_fts_rowid
// indexes on the pages bucket and, via edges.Register, the edges
// indexes on the links bucket for namespace. Re-declaration replaces (the normal
// restart path: definitions are process memory). It panics on
// programmer error — empty, reserved, or oversized namespace —
// mirroring codegraph.Register.
func Register(namespace string) {
	pagesBucket, linksBucket, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		panic(fmt.Sprintf("wiki: Register: %v", errValidate))
	}
	index.Define(index.Definition{Name: IndexByPath, Bucket: pagesBucket, Unique: false, Extract: pageIndexExtractor(fieldPath)})
	index.Define(index.Definition{Name: IndexByStatus, Bucket: pagesBucket, Unique: false, Extract: pageIndexExtractor(fieldStatus)})
	index.Define(index.Definition{Name: IndexByTag, Bucket: pagesBucket, Unique: false, Extract: pageIndexExtractor(fieldTags)})
	index.Define(index.Definition{Name: IndexByFTSRowID, Bucket: pagesBucket, Unique: false, Extract: pageIndexExtractor(fieldFTSRowID)})
	edges.Register(linksBucket)
}

// Unregister drops every index declaration for namespace, if
// present, including the edges indexes on the links bucket.
func Unregister(namespace string) {
	pagesBucket := string(PagesBucketName(namespace))
	index.Undefine(pagesBucket, IndexByPath)
	index.Undefine(pagesBucket, IndexByStatus)
	index.Undefine(pagesBucket, IndexByTag)
	index.Undefine(pagesBucket, IndexByFTSRowID)
	edges.Unregister(string(LinksBucketName(namespace)))
}

// pageIndexExtractor indexes one page payload field. Extractors
// decode the full payload, so mistyped rows fail at
// seed/maintenance time like codegraph. Missing or empty indexed
// fields index nothing.
func pageIndexExtractor(field string) index.ExtractFunc {
	return func(rec records.Record) ([]string, error) {
		page, errDecode := decodePagePayload(rec.Data)
		if errDecode != nil {
			return nil, errDecode
		}
		switch field {
		case fieldPath:
			return singleValueOrNil(page.Path), nil
		case fieldStatus:
			return singleValueOrNil(page.Status), nil
		case fieldTags:
			return tagValuesOrNil(page.Tags), nil
		case fieldFTSRowID:
			return []string{strconv.FormatUint(page.FTSRowID, 10)}, nil
		default:
			return nil, fmt.Errorf("%w: unknown index field %q", ErrCorruptPage, field)
		}
	}
}

func singleValueOrNil(value string) []string {
	if value == "" {
		return nil
	}
	return []string{value}
}

// tagValuesOrNil returns the record's tags as index values,
// dropping empty entries (empty values are never indexed).
func tagValuesOrNil(tags []string) []string {
	var values []string
	for _, tag := range tags {
		if tag != "" {
			values = append(values, tag)
		}
	}
	return values
}

// validateStringField checks one schema string field: required
// fields must be non-empty, and every field shares the engine key
// limit as its size bound.
func validateStringField(fieldName, value string, required bool) error {
	if required && value == "" {
		return fmt.Errorf("%w: %s", ErrEmptyField, fieldName)
	}
	if len(value) > gneiss.MaxKeySize {
		return fmt.Errorf("%w: %s is %d bytes, limit %d", ErrFieldTooLarge, fieldName, len(value), gneiss.MaxKeySize)
	}
	return nil
}

// pageFieldKind classifies one payload field in pageFields.
type pageFieldKind int

const (
	pageFieldKindString pageFieldKind = iota
	pageFieldKindTimeMs
	pageFieldKindStringList
	pageFieldKindUint64
)

// pageFieldSpec is one entry of the single page payload inventory
// (R2-002): every payload field except Body and BodySHA256
// appears exactly once in pageFields, and encode, decode, and
// validation all iterate that one table. Body stays outside the
// table — it is uncapped payload bytes, never key-validated —
// and BodySHA256 stays outside because the stored value is
// always the hash PutPage computes, never the caller-supplied
// Page field. required marks the string fields validation
// refuses when empty (Path, Title, Status). Table order is
// load-bearing for validation and decode first-error
// precedence: validated string fields first, then times, then
// lists, then fts_rowid.
type pageFieldSpec struct {
	payloadKey string
	kind       pageFieldKind
	required   bool
	getString  func(Page) string
	setString  func(*Page, string)
	getTime    func(Page) time.Time
	setTime    func(*Page, time.Time)
	getList    func(Page) []string
	setList    func(*Page, []string)
	setUint64  func(*Page, uint64)
}

func stringPageField(payloadKey string, required bool, getString func(Page) string, setString func(*Page, string)) pageFieldSpec {
	return pageFieldSpec{payloadKey: payloadKey, kind: pageFieldKindString, required: required, getString: getString, setString: setString}
}

func timePageField(payloadKey string, getTime func(Page) time.Time, setTime func(*Page, time.Time)) pageFieldSpec {
	return pageFieldSpec{payloadKey: payloadKey, kind: pageFieldKindTimeMs, getTime: getTime, setTime: setTime}
}

func stringListPageField(payloadKey string, getList func(Page) []string, setList func(*Page, []string)) pageFieldSpec {
	return pageFieldSpec{payloadKey: payloadKey, kind: pageFieldKindStringList, getList: getList, setList: setList}
}

func uint64PageField(payloadKey string, setUint64 func(*Page, uint64)) pageFieldSpec {
	return pageFieldSpec{payloadKey: payloadKey, kind: pageFieldKindUint64, setUint64: setUint64}
}

// pageFields is the one schema inventory driving encode, decode,
// and validation (R2-002). Adding a payload field is one entry
// here; Body and BodySHA256 are special-cased in encode/decode
// for the reasons on pageFieldSpec.
var pageFields = []pageFieldSpec{
	stringPageField(fieldPath, true, func(page Page) string { return page.Path }, func(page *Page, value string) { page.Path = value }),
	stringPageField(fieldTitle, true, func(page Page) string { return page.Title }, func(page *Page, value string) { page.Title = value }),
	stringPageField(fieldType, false, func(page Page) string { return page.Type }, func(page *Page, value string) { page.Type = value }),
	stringPageField(fieldStatus, true, func(page Page) string { return page.Status }, func(page *Page, value string) { page.Status = value }),
	stringPageField(fieldOrigin, false, func(page Page) string { return page.Origin }, func(page *Page, value string) { page.Origin = value }),
	stringPageField(fieldPendingID, false, func(page Page) string { return page.PendingID }, func(page *Page, value string) { page.PendingID = value }),
	stringPageField(fieldAuditVerdict, false, func(page Page) string { return page.AuditVerdict }, func(page *Page, value string) { page.AuditVerdict = value }),
	stringPageField(fieldSource, false, func(page Page) string { return page.Source }, func(page *Page, value string) { page.Source = value }),
	stringPageField(fieldCitationURL, false, func(page Page) string { return page.CitationURL }, func(page *Page, value string) { page.CitationURL = value }),
	timePageField(fieldCreated, func(page Page) time.Time { return page.Created }, func(page *Page, value time.Time) { page.Created = value }),
	timePageField(fieldUpdated, func(page Page) time.Time { return page.Updated }, func(page *Page, value time.Time) { page.Updated = value }),
	timePageField(fieldPendingAt, func(page Page) time.Time { return page.PendingAt }, func(page *Page, value time.Time) { page.PendingAt = value }),
	timePageField(fieldAudited, func(page Page) time.Time { return page.AuditedAt }, func(page *Page, value time.Time) { page.AuditedAt = value }),
	stringListPageField(fieldTags, func(page Page) []string { return page.Tags }, func(page *Page, values []string) { page.Tags = values }),
	stringListPageField(fieldLinks, func(page Page) []string { return page.Links }, func(page *Page, values []string) { page.Links = values }),
	stringListPageField(fieldSourcePaths, func(page Page) []string { return page.SourcePaths }, func(page *Page, values []string) { page.SourcePaths = values }),
	stringListPageField(fieldSources, func(page Page) []string { return page.Sources }, func(page *Page, values []string) { page.Sources = values }),
	uint64PageField(fieldFTSRowID, func(page *Page, value uint64) { page.FTSRowID = value }),
}

// validatePageFields checks one page's schema fields before
// anything is read or written, iterating pageFields: Path,
// Title, and Status are required; every other string field and
// every list entry shares the engine key limit. Body is
// deliberately uncapped (payload bytes, not a key) and stays
// outside pageFields, and BodySHA256 is not size-checked here —
// the put separately compares a non-empty supplied hash against
// the computed one. Path shape beyond non-empty/size is
// consumer territory (producer slug rules stay in Crystallize).
func validatePageFields(page Page) error {
	for _, field := range pageFields {
		switch field.kind {
		case pageFieldKindString:
			if errField := validateStringField(field.payloadKey, field.getString(page), field.required); errField != nil {
				return errField
			}
		case pageFieldKindStringList:
			for entryIndex, entry := range field.getList(page) {
				if errField := validateStringField(fmt.Sprintf("%s[%d]", field.payloadKey, entryIndex), entry, false); errField != nil {
					return errField
				}
			}
		}
	}
	return nil
}

// computeBodyHash returns lowercase hex sha256(body) — the
// producer's container_id preimage, so PutPage's returned hash
// agrees cross-implementation with the producer's provenance.
func computeBodyHash(body string) string {
	bodySum := sha256.Sum256([]byte(body))
	return hex.EncodeToString(bodySum[:])
}

// timeToMs renders a timestamp as Unix milliseconds UTC; the zero
// time encodes 0 (its UnixMilli is meaningless).
func timeToMs(instant time.Time) int64 {
	if instant.IsZero() {
		return 0
	}
	return instant.UTC().UnixMilli()
}

// timeFromMs inverts timeToMs: 0 decodes to time.Time{}, any other
// value to its UTC instant.
func timeFromMs(msValue int64) time.Time {
	if msValue == 0 {
		return time.Time{}
	}
	return time.UnixMilli(msValue).UTC()
}

// listPayloadValue prepares a list field for encoding, preserving
// the nil-vs-empty distinction: nil encodes CBOR null (and decodes
// back to nil), empty non-nil encodes an empty list.
func listPayloadValue(values []string) any {
	if values == nil {
		return nil
	}
	return values
}

// encodePagePayload renders the page as canonical CBOR via
// records.EncodePayload, so identical pages encode
// byte-identically. The stored body_sha256 is always the computed
// hash and the stored fts_rowid always the computed rowid.
func encodePagePayload(page Page, computedHash string, computedRowID uint64) ([]byte, error) {
	payload := make(map[string]any, len(pageFields)+2)
	for _, field := range pageFields {
		switch field.kind {
		case pageFieldKindString:
			payload[field.payloadKey] = field.getString(page)
		case pageFieldKindTimeMs:
			payload[field.payloadKey] = timeToMs(field.getTime(page))
		case pageFieldKindStringList:
			payload[field.payloadKey] = listPayloadValue(field.getList(page))
		case pageFieldKindUint64:
			// The stored rowid is always the PutPage-computed
			// value, never the caller-supplied Page field.
			payload[field.payloadKey] = computedRowID
		}
	}
	// Body and BodySHA256 stay outside pageFields (see
	// pageFieldSpec): Body is uncapped payload bytes, and the
	// stored hash is always the PutPage-computed value.
	payload[fieldBody] = page.Body
	payload[fieldBodySHA256] = computedHash
	return records.EncodePayload(payload)
}

// payloadStringField reads one owned string field: absent is
// ("", false, nil); present-but-not-a-string is a plain decode
// error the caller wraps with ErrCorruptPage.
func payloadStringField(fields map[string]any, fieldName string) (string, bool, error) {
	rawValue, present := fields[fieldName]
	if !present {
		return "", false, nil
	}
	textValue, isString := rawValue.(string)
	if !isString {
		return "", true, fmt.Errorf("field %q is not a string", fieldName)
	}
	return textValue, true, nil
}

// payloadInt64Field reads one owned integer field. Only exact
// CBOR integers are accepted (int64/uint64/int within int64
// range); floats and every other type are decode errors, never
// truncated or rounded.
func payloadInt64Field(fields map[string]any, fieldName string) (int64, bool, error) {
	rawValue, present := fields[fieldName]
	if !present {
		return 0, false, nil
	}
	switch numericValue := rawValue.(type) {
	case int64:
		return numericValue, true, nil
	case uint64:
		if numericValue > math.MaxInt64 {
			return 0, true, fmt.Errorf("field %q overflows int64", fieldName)
		}
		return int64(numericValue), true, nil
	case int:
		return int64(numericValue), true, nil
	default:
		return 0, true, fmt.Errorf("field %q is not an integer", fieldName)
	}
}

// payloadUint64Field reads one owned unsigned-integer field.
// fts_rowid may exceed int64 range, so CBOR uint64 values are
// accepted exactly; int64/int values are accepted only when
// non-negative. Floats, negative values, and every other type
// are decode errors, never truncated or wrapped.
func payloadUint64Field(fields map[string]any, fieldName string) (uint64, bool, error) {
	rawValue, present := fields[fieldName]
	if !present {
		return 0, false, nil
	}
	switch numericValue := rawValue.(type) {
	case uint64:
		return numericValue, true, nil
	case int64:
		if numericValue < 0 {
			return 0, true, fmt.Errorf("field %q is negative", fieldName)
		}
		return uint64(numericValue), true, nil
	case int:
		if numericValue < 0 {
			return 0, true, fmt.Errorf("field %q is negative", fieldName)
		}
		return uint64(numericValue), true, nil
	default:
		return 0, true, fmt.Errorf("field %q is not an integer", fieldName)
	}
}

// payloadStringListField reads one owned list field, preserving
// the nil-vs-empty distinction: absent and CBOR-null decode to
// nil; an empty encoded list decodes to a non-empty empty slice.
func payloadStringListField(fields map[string]any, fieldName string) ([]string, error) {
	rawValue, present := fields[fieldName]
	if !present || rawValue == nil {
		return nil, nil
	}
	rawList, isList := rawValue.([]any)
	if !isList {
		return nil, fmt.Errorf("field %q is not a list", fieldName)
	}
	values := make([]string, 0, len(rawList))
	for entryIndex, rawEntry := range rawList {
		textEntry, isString := rawEntry.(string)
		if !isString {
			return nil, fmt.Errorf("field %q entry %d is not a string", fieldName, entryIndex)
		}
		values = append(values, textEntry)
	}
	return values, nil
}

// decodePagePayload inverts encodePagePayload. Missing fields
// default to zero values (hand-written rows tolerated);
// present-but-mistyped fields fail closed with ErrCorruptPage. An
// absent body_sha256 is computed from body and filled; a present
// one must equal the computed hash or the payload is corrupt. An
// absent fts_rowid is filled with RowIDForPath(path); a present
// one must equal it or the payload is corrupt. Unknown extra keys
// are tolerated so older readers survive
// additive payload fields.
func decodePagePayload(raw []byte) (Page, error) {
	fields, errDecode := records.DecodePayload(raw)
	if errDecode != nil {
		return Page{}, fmt.Errorf("%w: %v", ErrCorruptPage, errDecode)
	}
	var page Page
	var storedRowID uint64
	var rowIDPresent bool
	var rowIDErr error
	for _, field := range pageFields {
		switch field.kind {
		case pageFieldKindString:
			textValue, _, errField := payloadStringField(fields, field.payloadKey)
			if errField != nil {
				return Page{}, fmt.Errorf("%w: %v", ErrCorruptPage, errField)
			}
			field.setString(&page, textValue)
		case pageFieldKindTimeMs:
			msValue, _, errField := payloadInt64Field(fields, field.payloadKey)
			if errField != nil {
				return Page{}, fmt.Errorf("%w: %v", ErrCorruptPage, errField)
			}
			field.setTime(&page, timeFromMs(msValue))
		case pageFieldKindStringList:
			listValues, errField := payloadStringListField(fields, field.payloadKey)
			if errField != nil {
				return Page{}, fmt.Errorf("%w: %v", ErrCorruptPage, errField)
			}
			field.setList(&page, listValues)
		case pageFieldKindUint64:
			// fts_rowid is read here but judged after the
			// body-hash checks below, preserving the
			// pre-refactor corrupt precedence (hash first).
			storedRowID, rowIDPresent, rowIDErr = payloadUint64Field(fields, field.payloadKey)
			field.setUint64(&page, storedRowID)
		}
	}
	// Body and BodySHA256 stay outside pageFields (see
	// pageFieldSpec): body rides uncapped, and the stored hash
	// is verified against the computed one below.
	bodyText, _, errBody := payloadStringField(fields, fieldBody)
	if errBody != nil {
		return Page{}, fmt.Errorf("%w: %v", ErrCorruptPage, errBody)
	}
	page.Body = bodyText
	storedBodyHash, bodyHashPresent, errHash := payloadStringField(fields, fieldBodySHA256)
	if errHash != nil {
		return Page{}, fmt.Errorf("%w: %v", ErrCorruptPage, errHash)
	}
	computedHash := computeBodyHash(page.Body)
	if bodyHashPresent && storedBodyHash != computedHash {
		return Page{}, fmt.Errorf("%w: body_sha256 %q disagrees with computed %q", ErrCorruptPage, storedBodyHash, computedHash)
	}
	page.BodySHA256 = computedHash
	if rowIDErr != nil {
		return Page{}, fmt.Errorf("%w: %v", ErrCorruptPage, rowIDErr)
	}
	computedRowID := RowIDForPath(page.Path)
	if rowIDPresent && storedRowID != computedRowID {
		return Page{}, fmt.Errorf("%w: fts_rowid %d disagrees with computed %d", ErrCorruptPage, storedRowID, computedRowID)
	}
	page.FTSRowID = computedRowID
	return page, nil
}

// resolvePageByPath is the one seek+fetch+decode+match resolver
// shared by findPageByPath (write-path identity) and GetPage
// (read), so the corrupt-before-match fail-closed rule lives in
// exactly one place (R2-001): a corrupt payload decoded before
// the match fails closed instead of being skipped. Found=false
// means no such page (a clean miss, never an error). Errors are
// returned bare; each caller wraps them under its own op.
// Undeclared namespaces fail closed via SeekRecordIndex with
// index.ErrNoSuchIndex.
func resolvePageByPath(tx *gneiss.Tx, pagesBucket, path string) (records.Record, Page, bool, error) {
	keys, errSeek := tx.SeekRecordIndex([]byte(pagesBucket), []byte(IndexByPath), []byte(path))
	if errSeek != nil {
		return records.Record{}, Page{}, false, errSeek
	}
	for key := range keys {
		rec, errGet := tx.GetRecord([]byte(pagesBucket), append([]byte(nil), key...))
		if errGet != nil {
			return records.Record{}, Page{}, false, errGet
		}
		storedPage, errDecode := decodePagePayload(rec.Data)
		if errDecode != nil {
			return records.Record{}, Page{}, false, errDecode
		}
		if storedPage.Path == path {
			return rec, storedPage, true, nil
		}
	}
	return records.Record{}, Page{}, false, nil
}

// findPageByPath resolves the live record for path through the
// by_path index, discarding the decoded page (write paths need
// the record identity only). See resolvePageByPath.
func findPageByPath(tx *gneiss.Tx, pagesBucket, path string) (records.Record, bool, error) {
	rec, _, found, errResolve := resolvePageByPath(tx, pagesBucket, path)
	return rec, found, errResolve
}

// PutPage stores page in namespace in the SAME tx as its index
// rows and its history version, and returns the computed body
// hash (lowercase hex sha256(Body)). Identity is Path (D1):
// putting a new path mints one record; re-putting an existing
// path replaces that record in place (PutRecord preserving the
// record, envelope UpdatedAt refreshed) and the row count does not
// grow. A non-empty page.BodySHA256 must equal the computed hash
// or the put refuses with ErrBodyHashMismatch. A non-zero
// page.FTSRowID must equal RowIDForPath(Path) or the put refuses
// with ErrRowIDMismatch; the stored payload always carries the
// computed rowid. After the record write and the history append,
// in the SAME tx, the page is FTS-indexed under its rowid over
// the composed Title+Tags+Body text (with over-limit token runs
// segmented for the substrate term-key bound — see
// ftsIndexableText in wiki/fts.go) (the index is created lazily
// and idempotently here): if the FTS step fails, PutPage returns
// the wrapped substrate error and the caller returning it from
// its Update closure rolls the record, history, and postings
// back together. Requires a write tx and a prior Register.
func PutPage(tx *gneiss.Tx, namespace string, page Page) (string, error) {
	const op = "wiki-put-page"
	pagesBucket, _, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return "", gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return "", gneiss.WrapE2(op, []byte(pagesBucket), nil, ErrTxNotWritable)
	}
	if errValidate := validatePageFields(page); errValidate != nil {
		return "", gneiss.WrapE2(op, []byte(pagesBucket), nil, errValidate)
	}
	computedHash := computeBodyHash(page.Body)
	if page.BodySHA256 != "" && page.BodySHA256 != computedHash {
		return "", gneiss.WrapE2(op, []byte(pagesBucket), nil,
			fmt.Errorf("%w: supplied %q, computed %q", ErrBodyHashMismatch, page.BodySHA256, computedHash))
	}
	computedRowID := RowIDForPath(page.Path)
	if page.FTSRowID != 0 && page.FTSRowID != computedRowID {
		return "", gneiss.WrapE2(op, []byte(pagesBucket), nil,
			fmt.Errorf("%w: supplied %d, computed %d", ErrRowIDMismatch, page.FTSRowID, computedRowID))
	}
	payload, errEncode := encodePagePayload(page, computedHash, computedRowID)
	if errEncode != nil {
		return "", gneiss.WrapE2(op, []byte(pagesBucket), nil, errEncode)
	}
	existing, found, errFind := findPageByPath(tx, pagesBucket, page.Path)
	if errFind != nil {
		return "", gneiss.WrapE2(op, []byte(pagesBucket), nil, errFind)
	}
	var stored records.Record
	if found {
		stored = existing
		stored.Data = payload
		stored.UpdatedAt = time.Now().UTC().Truncate(time.Millisecond)
		if errPut := tx.PutRecord(stored, nil); errPut != nil {
			return "", gneiss.WrapE2(op, []byte(pagesBucket), nil, errPut)
		}
	} else {
		var errCreate error
		stored, errCreate = tx.CreateRecord(pagesBucket, payload, nil)
		if errCreate != nil {
			return "", gneiss.WrapE2(op, []byte(pagesBucket), nil, errCreate)
		}
	}
	if _, errAppend := history.Append(tx, pagesBucket, stored); errAppend != nil {
		return "", gneiss.WrapE2(op, []byte(pagesBucket), nil, errAppend)
	}
	ftsName := FTSIndexName(namespace)
	if errCreate := tx.CreateFTSIndex(ftsName); errCreate != nil {
		return "", gneiss.WrapE2(op, []byte(pagesBucket), ftsName, errCreate)
	}
	if errIndex := tx.FTSIndex(ftsName, computedRowID, ftsIndexableText(composedFTSText(page))); errIndex != nil {
		return "", gneiss.WrapE2(op, []byte(pagesBucket), ftsName, errIndex)
	}
	return computedHash, nil
}

// DeletePage removes the live page identified by path from
// namespace in the SAME tx as its index pruning (DeleteRecord
// tombstone on the pages bucket — the substrate prunes the index
// rows): the deleted page is absent from GetPage/PagesByStatus/
// PagesByTag afterwards, while page history retains the last live
// version (delete appends NO new version, D4). Deleting a missing
// page is idempotent nil. Re-putting the same path afterwards
// resurrects it under the same body hash. Requires a write tx and
// a prior Register; validation fails with this package's sentinels
// before anything is read or written, and undeclared namespaces
// fail closed with index.ErrNoSuchIndex via the by_path seek.
//
// Links are NOT cascaded: PutPage/DeletePage never touch the
// links bucket. Link edges stay stored as dangling-endpoint
// data when a page is deleted (T2, D3); removing them is
// explicit consumer behavior (DeleteLink/ReplaceLinks).
//
// FTS postings ARE pruned here: after a successful tombstone,
// the same tx calls FTSDelete for RowIDForPath(path). If the FTS
// index does not exist, the substrate error propagates wrapped
// and the caller returning it from its Update closure rolls the
// tombstone back too — fail-closed. Pages written through
// PutPage always created the index, so this only bites rows
// seeded outside PutPage. The idempotent miss path (no such
// page) never touches FTS.
func DeletePage(tx *gneiss.Tx, namespace, path string) error {
	const op = "wiki-delete-page"
	pagesBucket, _, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return gneiss.WrapE2(op, []byte(pagesBucket), nil, ErrTxNotWritable)
	}
	if errValidate := validateStringField(fieldPath, path, true); errValidate != nil {
		return gneiss.WrapE2(op, []byte(pagesBucket), nil, errValidate)
	}
	existing, found, errFind := findPageByPath(tx, pagesBucket, path)
	if errFind != nil {
		return gneiss.WrapE2(op, []byte(pagesBucket), nil, errFind)
	}
	if !found {
		return nil // idempotent: no such page, nothing to tombstone
	}
	if errDelete := tx.DeleteRecord([]byte(pagesBucket), existing.Key()); errDelete != nil {
		return gneiss.WrapE2(op, []byte(pagesBucket), nil, errDelete)
	}
	ftsName := FTSIndexName(namespace)
	if errDeleteFTS := tx.FTSDelete(ftsName, RowIDForPath(path)); errDeleteFTS != nil {
		return gneiss.WrapE2(op, []byte(pagesBucket), ftsName, errDeleteFTS)
	}
	return nil
}

// sortPages orders results canonically by Path. Seek order (ULID
// time) never leaks into results, so PagesByStatus/PagesByTag are
// deterministic for a given stored set.
func sortPages(pages []Page) {
	sort.Slice(pages, func(i, j int) bool {
		return pages[i].Path < pages[j].Path
	})
}

// seekPages resolves one index seek to decoded pages in canonical
// (Path) order. Unknown values yield an empty slice and nil error
// (a seek miss is a verdict, not a failure). Corrupt stored
// payloads fail closed with ErrCorruptPage rather than being
// silently skipped. Namespace shape is validated unconditionally,
// before the empty/oversize fast path.
func seekPages(tx *gneiss.Tx, namespace, indexName, value string) ([]Page, error) {
	const op = "wiki-seek-pages"
	pagesBucket, _, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return nil, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if value == "" || len(value) > gneiss.MaxKeySize {
		// Empty/oversize values can never have been indexed
		// (PutPage refuses them), so the honest verdict is an
		// empty result — after declaration is verified below.
		if _, declared := index.Lookup(pagesBucket, indexName); !declared {
			return nil, gneiss.WrapE2(op, []byte(pagesBucket), []byte(indexName), index.ErrNoSuchIndex)
		}
		return []Page{}, nil
	}
	keys, errSeek := tx.SeekRecordIndex([]byte(pagesBucket), []byte(indexName), []byte(value))
	if errSeek != nil {
		return nil, gneiss.WrapE2(op, []byte(pagesBucket), nil, errSeek)
	}
	out := []Page{}
	for key := range keys {
		rec, errGet := tx.GetRecord([]byte(pagesBucket), append([]byte(nil), key...))
		if errGet != nil {
			return nil, gneiss.WrapE2(op, []byte(pagesBucket), []byte(indexName), errGet)
		}
		page, errDecode := decodePagePayload(rec.Data)
		if errDecode != nil {
			return nil, gneiss.WrapE2(op, []byte(pagesBucket), []byte(indexName), errDecode)
		}
		out = append(out, page)
	}
	sortPages(out)
	return out, nil
}

// PagesByStatus returns every live page whose Status is status
// (verbatim domain data, D4), in canonical Path order. Unknown
// statuses return an empty slice and nil error. Works in a read
// or write tx; the namespace must be Registered.
func PagesByStatus(tx *gneiss.Tx, namespace, status string) ([]Page, error) {
	return seekPages(tx, namespace, IndexByStatus, status)
}

// PagesByTag returns every live page carrying tag, in canonical
// Path order. Unknown tags return an empty slice and nil error.
// Works in a read or write tx; the namespace must be Registered.
func PagesByTag(tx *gneiss.Tx, namespace, tag string) ([]Page, error) {
	return seekPages(tx, namespace, IndexByTag, tag)
}

// GetPage returns the live page for path. Found=false (with nil
// error) means no such path: an empty or oversize path can never
// have been stored, so it is a clean miss after declaration is
// verified. PutPage keeps at most one live record per path. Works
// in a read or write tx; the namespace must be Registered.
// Corrupt stored payloads fail closed with ErrCorruptPage.
func GetPage(tx *gneiss.Tx, namespace, path string) (Page, bool, error) {
	const op = "wiki-get-page"
	pagesBucket, _, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return Page{}, false, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if path == "" || len(path) > gneiss.MaxKeySize {
		if _, declared := index.Lookup(pagesBucket, IndexByPath); !declared {
			return Page{}, false, gneiss.WrapE2(op, []byte(pagesBucket), []byte(IndexByPath), index.ErrNoSuchIndex)
		}
		return Page{}, false, nil
	}
	_, storedPage, found, errResolve := resolvePageByPath(tx, pagesBucket, path)
	if errResolve != nil {
		return Page{}, false, gneiss.WrapE2(op, []byte(pagesBucket), []byte(IndexByPath), errResolve)
	}
	if !found {
		return Page{}, false, nil
	}
	return storedPage, true, nil
}
