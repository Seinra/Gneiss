// Package codegraph holds the CodeGraph SCHEMA on the Gneiss
// substrate (T3, S2+S6+S7): node records and file-provenance records
// stored as ordinary records through the public Tx API, with
// secondary indexes and history inherited from the records/index
// substrate.
//
// Frontera (S2, VISION.md): the schema and its state live HERE in
// Gneiss; the tree-sitter extractor stays in the consumer
// (Crystallize), which writes rows shaped like this package's Node
// and FileProvenance records. This package therefore contains no
// extraction and no importer of consumer formats. Edge
// instantiation and traversal (T4) DO live here over the schema:
// graph edges are stored through the generic edges primitive and
// blast radius is read back from the substrate, so a consumer
// never rebuilds a snapshot graph to answer reachability.
// Workflows, retrieval, fusion, and transport likewise stay in
// the consumer.
//
// Placement: a subpackage like edges/, records/, and index/ (not a
// root file), because this package imports history, which imports
// the root engine package — a root file importing history would be
// an import cycle. Subpackages here use the public Tx API only.
//
// Storage layout: each namespace owns three record buckets derived
// from the namespace (NodesBucketName, FilesBucketName, and
// EdgesBucketName, the chunks/ precedent for multi-bucket
// namespaces), because the index substrate derives a record's
// bucket from its Type (index.BucketForType is the identity, one
// Type per bucket). The suffixes differ, so node, file, and edge
// buckets are injective across namespaces. Index definitions are
// process memory and must be re-declared after every restart
// (index.Define precedent): Register per process, before any Put
// or seek. Register also declares the edges indexes on the edges
// bucket, so restart/re-register semantics match the node and
// file buckets.
//
// Edge storage and the namespace-collision argument (T4): graph
// edges live in the bucket <ns>_edges, one edges.Edge record per
// (From, To, Type) triple with node stable IDs as endpoints,
// stored through edges.Put in the same tx (see edges.go for the
// edge API, vocabulary-as-data, and traversal semantics). The
// _edges derivation cannot collide with this package's other
// derived buckets or with their history/manifest buckets:
//
//   - Suffix: _nodes, _files, and _edges are pairwise-distinct
//     fixed suffixes (all six bytes). A derived bucket always
//     ends in exactly one of them, so an edges bucket never
//     equals a nodes/files bucket of ANY namespace (equality
//     would require one string to end in two distinct fixed
//     suffixes); within a kind, stripping the fixed suffix is
//     injective in the namespace.
//   - History/manifest class: history buckets are named
//     _history_<bucket> (and _history_exp_<bucket>),
//     manifest buckets _manifest_<bucket>. A caller namespace
//     such as "_history_foo" would derive live buckets that ARE
//     history buckets of namespace "foo" (likewise "_history",
//     whose "_history_edges" completes the prefix, and
//     "_manifest_foo"). namespaceBuckets therefore refuses
//     (ErrReservedNamespace) any namespace whose derived bucket
//     starts with "_history_" or "_manifest_" — fail closed in
//     Register (panic) and in every operation (typed error) —
//     before anything is read or written. With that refusal, no
//     derived live bucket is a history/manifest bucket of any
//     bucket, and a history bucket of a derived bucket equals a
//     derived live bucket only under a refused namespace, so
//     same- and cross-namespace collisions in this class are
//     refused rather than silently mixed.
//   - Direct edges namespaces: the literal "<graphNs>_edges"
//     name is reserved by this derivation. A caller using the
//     edges primitive directly in the same database must not
//     choose that name for an unrelated namespace (the chunks/
//     _chunk_<ns>_c reservation is the same convention); two
//     codegraph graphs in one database still partition exactly,
//     by the injectivity above.
//
// A Node is stored as one record whose canonical-CBOR payload
// carries the Symbol fields (kind, name, qualpath, file,
// start_line, end_line, language — the reference shape in the
// consumer's internal/ast/symbol.go:27-36) plus the stable_id.
// Indexes (node bucket): by_file (payload file) and by_kind
// (payload kind), declared by Register. Identity is the stable
// ID: kind + ":" + hex32(sha256(file + ":" + kind + ":" + name +
// ":" + start_line_decimal)) — see StableID. Re-putting a node
// whose stable ID already exists REPLACES that record in place
// (conflicting content under the same ID — different end line,
// qualpath, or language — becomes the new content verbatim; the
// row count never grows from a duplicate put). Resolution seeks
// by_file first, then matches the stable ID, mirroring the edges
// triple-replace precedent.
//
// A FileProvenance is stored as one record in the files bucket
// carrying path, size, mtime_ns, sha256, spans, and the extractor
// stamp (the reference shape in the consumer's
// internal/codebase/batch/types.go:17-48), indexed by_path.
// Identity is the path: re-putting a path replaces in place. The
// extractor stamp and the sha256 are opaque data here — their
// formats are owned by the extractor in the consumer.
//
// History/tombstone inheritance: every node/file Put appends the
// stored record version to history under the record-bucket
// namespace in the SAME tx (history.Append precedent in edges),
// so creates are seq 1 and replaces append a new version; edge
// Puts inherit the same from edges.Put under the edges bucket.
// Seeks read live rows only.
//
// Validation fails closed before anything is written: empty
// kind/name/file/path, negative lines or file numbers, end before
// start, a caller-supplied stable ID that disagrees with the
// computed one, and string fields over the engine key limit all
// refuse with typed errors. Stored payloads that do not decode to
// the closed shape (including a stored stable_id that disagrees
// with its fields) fail closed with ErrCorruptNode /
// ErrCorruptFileProvenance; hand-written rows missing only
// optional fields (stable_id, qualpath, language, sha256,
// extractor_stamp, spans) are tolerated with zero defaults, and
// unknown extra payload keys are tolerated for additive evolution.
//
// No engine or disk-format changes, no new dependencies: storage
// rows are ordinary record envelopes in ordinary buckets plus the
// standard _ridx index rows and _history_<bucket> version rows.
package codegraph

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
	// IndexByFile indexes node records by payload file.
	IndexByFile = "by_file"
	// IndexByKind indexes node records by payload kind.
	IndexByKind = "by_kind"
	// IndexByPath indexes file-provenance records by payload path.
	IndexByPath = "by_path"
)

// Bucket-name suffixes separating the record buckets a namespace
// owns. The suffixes are pairwise-distinct fixed strings, so the
// derivation is injective across record kinds and across
// namespaces (see the package collision argument).
const (
	nodesBucketSuffix = "_nodes"
	filesBucketSuffix = "_files"
	edgesBucketSuffix = "_edges"
)

// Derived-bucket prefixes owned by the history substrate
// (history.HistoryBucketName / ExpiredBucketName /
// ManifestBucketName). A namespace deriving a bucket with either
// prefix would alias a history or manifest bucket, so
// namespaceBuckets refuses it fail-closed.
const (
	historyBucketPrefix  = "_history_"
	manifestBucketPrefix = "_manifest_"
)

// Payload field names in the canonical-CBOR records. Node fields
// mirror the consumer's Symbol shape plus stable_id; file fields
// mirror its BaselineRow shape plus extractor_stamp. The payload
// is a closed shape owned by this package; format choices inside
// opaque values (kind vocabulary, sha256, extractor stamp) belong
// to the extractor in the consumer.
const (
	fieldStableID       = "stable_id"
	fieldKind           = "kind"
	fieldName           = "name"
	fieldQualPath       = "qualpath"
	fieldFile           = "file"
	fieldStartLine      = "start_line"
	fieldEndLine        = "end_line"
	fieldLanguage       = "language"
	fieldPath           = "path"
	fieldSize           = "size"
	fieldMtimeNs        = "mtime_ns"
	fieldSHA256         = "sha256"
	fieldSpans          = "spans"
	fieldExtractorStamp = "extractor_stamp"
	fieldLine           = "line"
)

var (
	// ErrEmptyNamespace refuses operations without a namespace: an
	// unpartitioned codegraph row would mix graphs in one bucket.
	ErrEmptyNamespace = errors.New("codegraph: empty namespace")
	// ErrReservedNamespace refuses namespaces owned by the
	// substrate itself (the record-index root, the
	// schema-snapshot bucket) and namespaces whose derived
	// buckets would alias history/manifest buckets
	// (_history_/_manifest_-prefixed derivations — see the
	// package collision argument).
	ErrReservedNamespace = errors.New("codegraph: reserved namespace")
	// ErrEmptyField refuses records with an empty required string
	// field (node kind/name/file, file path, span name/kind): an
	// empty indexed value can never be seeked, so the row would
	// be unreachable garbage.
	ErrEmptyField = errors.New("codegraph: empty field")
	// ErrFieldTooLarge refuses string fields (and namespace-
	// derived bucket names) over the engine key limit before
	// anything is read or written: indexed values ride as bucket
	// names and oversized names cannot exist. Every string field
	// of the schema shares this one bound.
	ErrFieldTooLarge = errors.New("codegraph: field too large")
	// ErrInvalidLineRange refuses negative line numbers and end
	// lines before their start line (node and span ranges).
	ErrInvalidLineRange = errors.New("codegraph: invalid line range")
	// ErrNegativeFileField refuses negative file-provenance
	// numbers (size, mtime_ns).
	ErrNegativeFileField = errors.New("codegraph: negative file field")
	// ErrStableIDMismatch refuses a caller-supplied stable ID
	// that disagrees with the ID computed from the node's
	// identity fields: accepting it would store the row under an
	// identity its own fields do not produce.
	ErrStableIDMismatch = errors.New("codegraph: stable ID mismatch")
	// ErrCorruptNode fails closed on a stored node payload that
	// does not decode to the closed shape, or whose stable_id
	// disagrees with its identity fields.
	ErrCorruptNode = errors.New("codegraph: corrupt node payload")
	// ErrCorruptFileProvenance fails closed on a stored
	// file-provenance payload that does not decode to the closed
	// shape.
	ErrCorruptFileProvenance = errors.New("codegraph: corrupt file provenance payload")
	// ErrTxNotWritable fails closed when a mutating codegraph
	// call runs in a read tx. Typed so callers match with
	// errors.Is.
	ErrTxNotWritable = errors.New("codegraph: write requires a writable tx")
)

// Node is one CodeGraph symbol record. The exported fields mirror
// the consumer extractor's Symbol shape; ID is the stable ID
// (StableID), populated by PutNode and on every seek result.
//
// Kind is an opaque, non-empty string: the symbol-kind vocabulary
// (function, method, type, ...) is owned by the extractor in the
// consumer, and this schema stores it verbatim — there is
// deliberately no closed enum here. QualPath is "" when the symbol
// has no container qualifiers. Language is the extractor's
// language id, stored verbatim; "" is legitimate. Lines are
// 1-based inclusive; 0 is accepted (module-style rows carry 0 in
// the reference producer) and negative lines refuse.
type Node struct {
	ID        string
	Kind      string
	Name      string
	QualPath  string
	File      string
	StartLine int
	EndLine   int
	Language  string
}

// Span is one declaration span inside a tracked file: name and
// kind plus a 1-based inclusive line range (Line is the start
// line). It mirrors the consumer's DeclSpan shape.
type Span struct {
	Name    string
	Kind    string
	Line    int
	EndLine int
}

// FileProvenance is one tracked-file record: the stat prefilter
// (Size + MtimeNs) plus the deciding content hash, the file's
// declaration spans, and the extractor stamp. It mirrors the
// consumer's BaselineRow shape plus the stamp its snapshot
// carries. SHA256 and ExtractorStamp are opaque strings here —
// their formats (hex digest, ev<version>:<hex> stamp) are owned
// by the extractor in the consumer, and "" is legitimate for
// both. Spans keep the stored order verbatim.
type FileProvenance struct {
	Path           string
	Size           int64
	MtimeNs        int64
	SHA256         string
	ExtractorStamp string
	Spans          []Span
}

// NodesBucketName derives the node-record bucket for a namespace.
func NodesBucketName(namespace string) []byte {
	return []byte(namespace + nodesBucketSuffix)
}

// FilesBucketName derives the file-provenance bucket for a
// namespace.
func FilesBucketName(namespace string) []byte {
	return []byte(namespace + filesBucketSuffix)
}

// EdgesBucketName derives the graph-edge bucket for a namespace:
// the edges namespace holding this graph's edge records. Pure
// derivation, no validation — operations validate through
// namespaceBuckets. See the package collision argument for why
// this name is reserved and cannot alias the node/file buckets
// or their history/manifest buckets.
func EdgesBucketName(namespace string) []byte {
	return []byte(namespace + edgesBucketSuffix)
}

// namespaceBuckets validates the namespace shape and derives all
// three bucket names. The reserved check mirrors edges: the
// namespace itself may not name substrate-owned buckets, every
// derived bucket name must fit the engine key limit, and no
// derived bucket may start with _history_/_manifest_ (the
// history/manifest collision class — see the package collision
// argument). Validation runs before any read or write.
func namespaceBuckets(namespace string) (nodesBucket, filesBucket, edgesBucket string, errValidate error) {
	switch {
	case namespace == "":
		return "", "", "", ErrEmptyNamespace
	case namespace == index.RootBucket || namespace == records.SchemaBucketName:
		return "", "", "", fmt.Errorf("%w: %s", ErrReservedNamespace, namespace)
	}
	nodesBucket = string(NodesBucketName(namespace))
	filesBucket = string(FilesBucketName(namespace))
	edgesBucket = string(EdgesBucketName(namespace))
	if len(nodesBucket) > gneiss.MaxKeySize || len(filesBucket) > gneiss.MaxKeySize || len(edgesBucket) > gneiss.MaxKeySize {
		return "", "", "", fmt.Errorf("%w: namespace bucket names exceed %d bytes", ErrFieldTooLarge, gneiss.MaxKeySize)
	}
	for _, derivedBucket := range []string{nodesBucket, filesBucket, edgesBucket} {
		if strings.HasPrefix(derivedBucket, historyBucketPrefix) || strings.HasPrefix(derivedBucket, manifestBucketPrefix) {
			return "", "", "", fmt.Errorf("%w: %s derives reserved bucket %s", ErrReservedNamespace, namespace, derivedBucket)
		}
	}
	return nodesBucket, filesBucket, edgesBucket, nil
}

// Register declares the by_file/by_kind indexes on the node bucket,
// the by_path index on the file bucket, and the edges indexes
// (by_from/by_to/by_type, via edges.Register) on the edges bucket
// for namespace. Re-declaration replaces (the normal restart
// path: definitions are process memory). It panics on programmer
// error — empty, reserved, or oversized namespace — mirroring
// index.Define and edges.Register.
func Register(namespace string) {
	nodesBucket, filesBucket, edgesBucket, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		panic(fmt.Sprintf("codegraph: Register: %v", errValidate))
	}
	index.Define(index.Definition{Name: IndexByFile, Bucket: nodesBucket, Unique: false, Extract: nodeIndexExtractor(fieldFile)})
	index.Define(index.Definition{Name: IndexByKind, Bucket: nodesBucket, Unique: false, Extract: nodeIndexExtractor(fieldKind)})
	index.Define(index.Definition{Name: IndexByPath, Bucket: filesBucket, Unique: false, Extract: fileIndexExtractor()})
	edges.Register(edgesBucket)
}

// Unregister drops every index declaration for namespace, if
// present, including the edges indexes.
func Unregister(namespace string) {
	index.Undefine(string(NodesBucketName(namespace)), IndexByFile)
	index.Undefine(string(NodesBucketName(namespace)), IndexByKind)
	index.Undefine(string(FilesBucketName(namespace)), IndexByPath)
	edges.Unregister(string(EdgesBucketName(namespace)))
}

// StableID returns the stable identity of node:
//
//	kind + ":" + hex(sha256(file + ":" + kind + ":" + name + ":"
//	    + strconv.Itoa(start_line)))[:32]
//
// The preimage order is file, kind, name, line (line decimal, no
// padding); the ID prefix is the kind. This is the formula the
// consumer's stable_id.go:39-56 pins, reimplemented here from the
// documented shape (no consumer code is copied). Pure and
// deterministic: same fields always give the same ID, with no
// timestamps and no validation — PutNode validates before use.
func StableID(node Node) string {
	preimage := node.File + ":" + node.Kind + ":" + node.Name + ":" + strconv.Itoa(node.StartLine)
	sum := sha256.Sum256([]byte(preimage))
	return node.Kind + ":" + hex.EncodeToString(sum[:])[:32]
}

// nodeIndexExtractor indexes one node payload field as a single
// value. A missing or empty field indexes nothing (Put validates
// presence first, so this only fires for hand-written rows).
func nodeIndexExtractor(field string) index.ExtractFunc {
	return func(rec records.Record) ([]string, error) {
		node, errDecode := decodeNodePayload(rec.Data)
		if errDecode != nil {
			return nil, errDecode
		}
		switch field {
		case fieldFile:
			return singleValueOrNil(node.File), nil
		case fieldKind:
			return singleValueOrNil(node.Kind), nil
		default:
			return nil, fmt.Errorf("%w: unknown index field %q", ErrCorruptNode, field)
		}
	}
}

// fileIndexExtractor indexes the file-provenance path as a single
// value.
func fileIndexExtractor() index.ExtractFunc {
	return func(rec records.Record) ([]string, error) {
		fileProvenance, errDecode := decodeFilePayload(rec.Data)
		if errDecode != nil {
			return nil, errDecode
		}
		return singleValueOrNil(fileProvenance.Path), nil
	}
}

func singleValueOrNil(value string) []string {
	if value == "" {
		return nil
	}
	return []string{value}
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

// validateLineRange checks one inclusive line range: negative
// lines refuse, and the end line may not precede the start line.
func validateLineRange(startField, endField string, startLine, endLine int) error {
	if startLine < 0 {
		return fmt.Errorf("%w: %s is %d", ErrInvalidLineRange, startField, startLine)
	}
	if endLine < 0 {
		return fmt.Errorf("%w: %s is %d", ErrInvalidLineRange, endField, endLine)
	}
	if endLine < startLine {
		return fmt.Errorf("%w: %s %d is before %s %d", ErrInvalidLineRange, endField, endLine, startField, startLine)
	}
	return nil
}

// validateNodeFields checks one node's schema fields before
// anything is read or written. ID is deliberately not checked
// here: it is derived, and PutNode compares a caller-supplied ID
// against the computed one separately.
func validateNodeFields(node Node) error {
	for _, field := range []struct {
		name     string
		value    string
		required bool
	}{
		{fieldKind, node.Kind, true},
		{fieldName, node.Name, true},
		{fieldQualPath, node.QualPath, false},
		{fieldFile, node.File, true},
		{fieldLanguage, node.Language, false},
	} {
		if errField := validateStringField(field.name, field.value, field.required); errField != nil {
			return errField
		}
	}
	return validateLineRange(fieldStartLine, fieldEndLine, node.StartLine, node.EndLine)
}

// validateSpanFields checks one declaration span.
func validateSpanFields(span Span) error {
	if errField := validateStringField(fieldName, span.Name, true); errField != nil {
		return errField
	}
	if errField := validateStringField(fieldKind, span.Kind, true); errField != nil {
		return errField
	}
	return validateLineRange(fieldLine, fieldEndLine, span.Line, span.EndLine)
}

// validateFileFields checks one file-provenance record. SHA256
// and the extractor stamp are opaque and may be empty; size and
// mtime_ns may not be negative.
func validateFileFields(fileProvenance FileProvenance) error {
	if errField := validateStringField(fieldPath, fileProvenance.Path, true); errField != nil {
		return errField
	}
	if errField := validateStringField(fieldSHA256, fileProvenance.SHA256, false); errField != nil {
		return errField
	}
	if errField := validateStringField(fieldExtractorStamp, fileProvenance.ExtractorStamp, false); errField != nil {
		return errField
	}
	if fileProvenance.Size < 0 {
		return fmt.Errorf("%w: %s is %d", ErrNegativeFileField, fieldSize, fileProvenance.Size)
	}
	if fileProvenance.MtimeNs < 0 {
		return fmt.Errorf("%w: %s is %d", ErrNegativeFileField, fieldMtimeNs, fileProvenance.MtimeNs)
	}
	for spanIndex, span := range fileProvenance.Spans {
		if errSpan := validateSpanFields(span); errSpan != nil {
			return fmt.Errorf("spans[%d]: %w", spanIndex, errSpan)
		}
	}
	return nil
}

// encodeNodePayload renders the node as canonical CBOR via
// records.EncodePayload, so identical nodes encode
// byte-identically. The stable_id stored is always the computed
// one.
func encodeNodePayload(node Node, stableID string) ([]byte, error) {
	return records.EncodePayload(map[string]any{
		fieldStableID:  stableID,
		fieldKind:      node.Kind,
		fieldName:      node.Name,
		fieldQualPath:  node.QualPath,
		fieldFile:      node.File,
		fieldStartLine: node.StartLine,
		fieldEndLine:   node.EndLine,
		fieldLanguage:  node.Language,
	})
}

// encodeFilePayload renders one file-provenance record as
// canonical CBOR, spans in stored order.
func encodeFilePayload(fileProvenance FileProvenance) ([]byte, error) {
	spansPayload := make([]any, 0, len(fileProvenance.Spans))
	for _, span := range fileProvenance.Spans {
		spansPayload = append(spansPayload, map[string]any{
			fieldName:    span.Name,
			fieldKind:    span.Kind,
			fieldLine:    span.Line,
			fieldEndLine: span.EndLine,
		})
	}
	return records.EncodePayload(map[string]any{
		fieldPath:           fileProvenance.Path,
		fieldSize:           fileProvenance.Size,
		fieldMtimeNs:        fileProvenance.MtimeNs,
		fieldSHA256:         fileProvenance.SHA256,
		fieldExtractorStamp: fileProvenance.ExtractorStamp,
		fieldSpans:          spansPayload,
	})
}

// payloadStringField reads one owned string field: absent is
// ("", false, nil); present-but-not-a-string is a plain decode
// error the caller wraps with its corrupt sentinel.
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
// truncated or rounded into an identity.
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

// payloadLineField reads one owned line field as an int,
// refusing values a Go int cannot hold exactly.
func payloadLineField(fields map[string]any, fieldName string) (int, bool, error) {
	wideValue, present, errRead := payloadInt64Field(fields, fieldName)
	if errRead != nil || !present {
		return 0, present, errRead
	}
	if wideValue > math.MaxInt || wideValue < math.MinInt {
		return 0, true, fmt.Errorf("field %q overflows int", fieldName)
	}
	return int(wideValue), true, nil
}

// decodeNodePayload inverts encodeNodePayload. Missing
// kind/name/file/start_line/end_line, mistyped owned fields, and
// invalid ranges fail closed with ErrCorruptNode. Absent
// qualpath/language/stable_id default to "" (hand-written rows
// shaped like the reference Symbol carry no stable_id; the ID is
// then derived), but a present stable_id that disagrees with the
// computed one is corrupt. Unknown extra keys are tolerated so
// older readers survive additive payload fields.
func decodeNodePayload(raw []byte) (Node, error) {
	fields, errDecode := records.DecodePayload(raw)
	if errDecode != nil {
		return Node{}, fmt.Errorf("%w: %v", ErrCorruptNode, errDecode)
	}
	var node Node
	var storedStableID string
	var stableIDPresent bool
	owned := []struct {
		name   string
		target *string
	}{
		{fieldKind, &node.Kind},
		{fieldName, &node.Name},
		{fieldQualPath, &node.QualPath},
		{fieldFile, &node.File},
		{fieldLanguage, &node.Language},
		{fieldStableID, &storedStableID},
	}
	for _, ownedField := range owned {
		textValue, present, errField := payloadStringField(fields, ownedField.name)
		if errField != nil {
			return Node{}, fmt.Errorf("%w: %v", ErrCorruptNode, errField)
		}
		if ownedField.name == fieldStableID {
			stableIDPresent = present
		}
		*ownedField.target = textValue
	}
	startLine, startPresent, errStart := payloadLineField(fields, fieldStartLine)
	if errStart != nil {
		return Node{}, fmt.Errorf("%w: %v", ErrCorruptNode, errStart)
	}
	endLine, endPresent, errEnd := payloadLineField(fields, fieldEndLine)
	if errEnd != nil {
		return Node{}, fmt.Errorf("%w: %v", ErrCorruptNode, errEnd)
	}
	if !startPresent || !endPresent {
		return Node{}, fmt.Errorf("%w: missing %s/%s", ErrCorruptNode, fieldStartLine, fieldEndLine)
	}
	node.StartLine = startLine
	node.EndLine = endLine
	if errValidate := validateNodeFields(node); errValidate != nil {
		return Node{}, fmt.Errorf("%w: %v", ErrCorruptNode, errValidate)
	}
	computedID := StableID(node)
	if stableIDPresent && storedStableID != computedID {
		return Node{}, fmt.Errorf("%w: stable_id %q disagrees with computed %q", ErrCorruptNode, storedStableID, computedID)
	}
	node.ID = computedID
	return node, nil
}

// decodeSpanPayload decodes one spans element. Nested CBOR maps
// decode into any as map[any]any (only the top-level payload map
// is typed), so span maps are normalized to map[string]any here
// with string keys enforced. Errors are plain decode errors; the
// caller wraps them with ErrCorruptFileProvenance.
func decodeSpanPayload(rawValue any) (Span, error) {
	spanFields, errNormalize := spanFieldsMap(rawValue)
	if errNormalize != nil {
		return Span{}, errNormalize
	}
	var span Span
	owned := []struct {
		name   string
		target *string
	}{
		{fieldName, &span.Name},
		{fieldKind, &span.Kind},
	}
	for _, ownedField := range owned {
		textValue, present, errField := payloadStringField(spanFields, ownedField.name)
		if errField != nil {
			return Span{}, errField
		}
		if !present {
			return Span{}, fmt.Errorf("span missing field %q", ownedField.name)
		}
		*ownedField.target = textValue
	}
	lineValue, linePresent, errLine := payloadLineField(spanFields, fieldLine)
	if errLine != nil {
		return Span{}, errLine
	}
	endLineValue, endPresent, errEnd := payloadLineField(spanFields, fieldEndLine)
	if errEnd != nil {
		return Span{}, errEnd
	}
	if !linePresent || !endPresent {
		return Span{}, fmt.Errorf("span missing %s/%s", fieldLine, fieldEndLine)
	}
	span.Line = lineValue
	span.EndLine = endLineValue
	if errValidate := validateSpanFields(span); errValidate != nil {
		return Span{}, errValidate
	}
	return span, nil
}

// spanFieldsMap normalizes one decoded span element to a
// string-keyed map. Non-string keys are corrupt: silently
// stringifying them could alias two distinct span fields onto
// one name.
func spanFieldsMap(rawValue any) (map[string]any, error) {
	switch spanMap := rawValue.(type) {
	case map[string]any:
		return spanMap, nil
	case map[any]any:
		normalized := make(map[string]any, len(spanMap))
		for mapKey, mapValue := range spanMap {
			textKey, isString := mapKey.(string)
			if !isString {
				return nil, fmt.Errorf("span key %v is not a string", mapKey)
			}
			normalized[textKey] = mapValue
		}
		return normalized, nil
	default:
		return nil, fmt.Errorf("span is not a map (got %T)", rawValue)
	}
}

// decodeFilePayload inverts encodeFilePayload. A missing path,
// mistyped owned fields, negative numbers, and invalid spans
// fail closed with ErrCorruptFileProvenance. Absent size/mtime_ns/
// sha256/extractor_stamp/spans default to zero values
// (hand-written rows); unknown extra keys are tolerated.
func decodeFilePayload(raw []byte) (FileProvenance, error) {
	fields, errDecode := records.DecodePayload(raw)
	if errDecode != nil {
		return FileProvenance{}, fmt.Errorf("%w: %v", ErrCorruptFileProvenance, errDecode)
	}
	var fileProvenance FileProvenance
	owned := []struct {
		name   string
		target *string
	}{
		{fieldPath, &fileProvenance.Path},
		{fieldSHA256, &fileProvenance.SHA256},
		{fieldExtractorStamp, &fileProvenance.ExtractorStamp},
	}
	for _, ownedField := range owned {
		textValue, _, errField := payloadStringField(fields, ownedField.name)
		if errField != nil {
			return FileProvenance{}, fmt.Errorf("%w: %v", ErrCorruptFileProvenance, errField)
		}
		*ownedField.target = textValue
	}
	sizeValue, _, errSize := payloadInt64Field(fields, fieldSize)
	if errSize != nil {
		return FileProvenance{}, fmt.Errorf("%w: %v", ErrCorruptFileProvenance, errSize)
	}
	fileProvenance.Size = sizeValue
	mtimeValue, _, errMtime := payloadInt64Field(fields, fieldMtimeNs)
	if errMtime != nil {
		return FileProvenance{}, fmt.Errorf("%w: %v", ErrCorruptFileProvenance, errMtime)
	}
	fileProvenance.MtimeNs = mtimeValue
	if rawSpans, present := fields[fieldSpans]; present {
		spanList, isList := rawSpans.([]any)
		if !isList {
			return FileProvenance{}, fmt.Errorf("%w: field %q is not a list", ErrCorruptFileProvenance, fieldSpans)
		}
		for spanIndex, rawSpan := range spanList {
			span, errSpan := decodeSpanPayload(rawSpan)
			if errSpan != nil {
				return FileProvenance{}, fmt.Errorf("%w: spans[%d]: %v", ErrCorruptFileProvenance, spanIndex, errSpan)
			}
			fileProvenance.Spans = append(fileProvenance.Spans, span)
		}
	}
	if errValidate := validateFileFields(fileProvenance); errValidate != nil {
		return FileProvenance{}, fmt.Errorf("%w: %v", ErrCorruptFileProvenance, errValidate)
	}
	return fileProvenance, nil
}

// findNodeByStableID resolves the live record for stableID
// through the by_file index — the read side runs only over the
// output degree of node's file. Found=false means no such node
// (a clean miss, never an error). A corrupt payload decoded
// before the match fails closed, mirroring edges.findByTriple.
// Undeclared namespaces fail closed via SeekRecordIndex with
// index.ErrNoSuchIndex.
func findNodeByStableID(tx *gneiss.Tx, nodesBucket, file, stableID string) (records.Record, bool, error) {
	keys, errSeek := tx.SeekRecordIndex([]byte(nodesBucket), []byte(IndexByFile), []byte(file))
	if errSeek != nil {
		return records.Record{}, false, errSeek
	}
	for key := range keys {
		rec, errGet := tx.GetRecord([]byte(nodesBucket), append([]byte(nil), key...))
		if errGet != nil {
			return records.Record{}, false, errGet
		}
		stored, errDecode := decodeNodePayload(rec.Data)
		if errDecode != nil {
			return records.Record{}, false, errDecode
		}
		if stored.ID == stableID {
			return rec, true, nil
		}
	}
	return records.Record{}, false, nil
}

// findFileByPath resolves the live record for path through the
// by_path index. Found=false is a clean miss.
func findFileByPath(tx *gneiss.Tx, filesBucket, path string) (records.Record, bool, error) {
	keys, errSeek := tx.SeekRecordIndex([]byte(filesBucket), []byte(IndexByPath), []byte(path))
	if errSeek != nil {
		return records.Record{}, false, errSeek
	}
	for key := range keys {
		rec, errGet := tx.GetRecord([]byte(filesBucket), append([]byte(nil), key...))
		if errGet != nil {
			return records.Record{}, false, errGet
		}
		stored, errDecode := decodeFilePayload(rec.Data)
		if errDecode != nil {
			return records.Record{}, false, errDecode
		}
		if stored.Path == path {
			return rec, true, nil
		}
	}
	return records.Record{}, false, nil
}

// PutNode stores node in namespace in the SAME tx as its index
// rows and its history version, and returns the stable ID.
// Identity is the stable ID (StableID): putting a new identity
// mints one record; re-putting an existing identity replaces
// that record in place — conflicting content under the same ID
// (different end line, qualpath, or language) becomes the new
// content verbatim and the row count does not grow. A non-empty
// node.ID must equal the computed stable ID or the put refuses
// with ErrStableIDMismatch. Requires a write tx and a prior
// Register.
func PutNode(tx *gneiss.Tx, namespace string, node Node) (string, error) {
	const op = "codegraph-put-node"
	nodesBucket, _, _, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return "", gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return "", gneiss.WrapE2(op, []byte(namespace), nil, ErrTxNotWritable)
	}
	if errValidate := validateNodeFields(node); errValidate != nil {
		return "", gneiss.WrapE2(op, []byte(nodesBucket), nil, errValidate)
	}
	computedID := StableID(node)
	if node.ID != "" && node.ID != computedID {
		return "", gneiss.WrapE2(op, []byte(nodesBucket), nil,
			fmt.Errorf("%w: supplied %q, computed %q", ErrStableIDMismatch, node.ID, computedID))
	}
	payload, errEncode := encodeNodePayload(node, computedID)
	if errEncode != nil {
		return "", gneiss.WrapE2(op, []byte(nodesBucket), nil, errEncode)
	}
	existing, found, errFind := findNodeByStableID(tx, nodesBucket, node.File, computedID)
	if errFind != nil {
		return "", gneiss.WrapE2(op, []byte(nodesBucket), nil, errFind)
	}
	var stored records.Record
	if found {
		stored = existing
		stored.Data = payload
		stored.UpdatedAt = time.Now().UTC().Truncate(time.Millisecond)
		if errPut := tx.PutRecord(stored, nil); errPut != nil {
			return "", gneiss.WrapE2(op, []byte(nodesBucket), nil, errPut)
		}
	} else {
		var errCreate error
		stored, errCreate = tx.CreateRecord(nodesBucket, payload, nil)
		if errCreate != nil {
			return "", gneiss.WrapE2(op, []byte(nodesBucket), nil, errCreate)
		}
	}
	if _, errAppend := history.Append(tx, nodesBucket, stored); errAppend != nil {
		return "", gneiss.WrapE2(op, []byte(nodesBucket), nil, errAppend)
	}
	return computedID, nil
}

// DeleteNode removes the live node identified by node from
// namespace in the SAME tx as its index pruning (DeleteRecord
// tombstone on the nodes bucket): the deleted node is absent from
// NodesByFile/NodesByKind seeks afterwards, while node history
// retains the last live version (delete appends no new version,
// mirroring DeleteEdge). Deleting a missing node is idempotent
// nil. Re-putting the same identity afterwards resurrects the
// same stable ID.
//
// Identity is StableID(node) — Kind/File/Name/StartLine only:
// EndLine, QualPath, and Language are validated exactly like
// PutNode (parity: a delete identity must be a node PutNode would
// accept) but play no part in resolving the record, and a
// non-empty node.ID must equal the computed stable ID or the
// delete refuses with ErrStableIDMismatch. The record is resolved
// through the by_file index (findNodeByStableID), so an
// undeclared namespace fails closed with index.ErrNoSuchIndex.
//
// Edges are NOT cascaded: edge records referencing the deleted
// node stay stored as dangling data (the PutEdge existence
// doctrine), OutEdges/InEdges still return them, and BlastRadius
// keeps walking through the dangling ID. Remove edges explicitly
// with DeleteEdge. Requires a write tx and a prior Register;
// validation mirrors PutNode and fails with this package's
// sentinels before anything is read or written.
func DeleteNode(tx *gneiss.Tx, namespace string, node Node) error {
	const op = "codegraph-delete-node"
	nodesBucket, _, _, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return gneiss.WrapE2(op, []byte(nodesBucket), nil, ErrTxNotWritable)
	}
	if errValidate := validateNodeFields(node); errValidate != nil {
		return gneiss.WrapE2(op, []byte(nodesBucket), nil, errValidate)
	}
	computedID := StableID(node)
	if node.ID != "" && node.ID != computedID {
		return gneiss.WrapE2(op, []byte(nodesBucket), nil,
			fmt.Errorf("%w: supplied %q, computed %q", ErrStableIDMismatch, node.ID, computedID))
	}
	existing, found, errFind := findNodeByStableID(tx, nodesBucket, node.File, computedID)
	if errFind != nil {
		return gneiss.WrapE2(op, []byte(nodesBucket), nil, errFind)
	}
	if !found {
		return nil // idempotent: no such node, nothing to tombstone
	}
	if errDelete := tx.DeleteRecord([]byte(nodesBucket), existing.Key()); errDelete != nil {
		return gneiss.WrapE2(op, []byte(nodesBucket), nil, errDelete)
	}
	return nil
}

// PutFileProvenance stores fileProvenance in namespace in the
// SAME tx as its index row and its history version. Identity is
// the path: putting a new path mints one record; re-putting an
// existing path replaces it in place (size, mtime_ns, sha256,
// spans, and extractor stamp become the new values verbatim).
// Requires a write tx and a prior Register.
func PutFileProvenance(tx *gneiss.Tx, namespace string, fileProvenance FileProvenance) error {
	const op = "codegraph-put-file"
	_, filesBucket, _, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return gneiss.WrapE2(op, []byte(namespace), nil, ErrTxNotWritable)
	}
	if errValidate := validateFileFields(fileProvenance); errValidate != nil {
		return gneiss.WrapE2(op, []byte(filesBucket), nil, errValidate)
	}
	payload, errEncode := encodeFilePayload(fileProvenance)
	if errEncode != nil {
		return gneiss.WrapE2(op, []byte(filesBucket), nil, errEncode)
	}
	existing, found, errFind := findFileByPath(tx, filesBucket, fileProvenance.Path)
	if errFind != nil {
		return gneiss.WrapE2(op, []byte(filesBucket), nil, errFind)
	}
	var stored records.Record
	if found {
		stored = existing
		stored.Data = payload
		stored.UpdatedAt = time.Now().UTC().Truncate(time.Millisecond)
		if errPut := tx.PutRecord(stored, nil); errPut != nil {
			return gneiss.WrapE2(op, []byte(filesBucket), nil, errPut)
		}
	} else {
		var errCreate error
		stored, errCreate = tx.CreateRecord(filesBucket, payload, nil)
		if errCreate != nil {
			return gneiss.WrapE2(op, []byte(filesBucket), nil, errCreate)
		}
	}
	if _, errAppend := history.Append(tx, filesBucket, stored); errAppend != nil {
		return gneiss.WrapE2(op, []byte(filesBucket), nil, errAppend)
	}
	return nil
}

// sortNodes orders results canonically by (File, StartLine,
// EndLine, Kind, Name, QualPath, Language, ID) — file-major, then
// source order inside a file. Seek order (ULID time) never leaks
// into results, so NodesByFile/NodesByKind are deterministic for
// a given stored set.
func sortNodes(nodes []Node) {
	sort.Slice(nodes, func(i, j int) bool {
		left, right := nodes[i], nodes[j]
		if left.File != right.File {
			return left.File < right.File
		}
		if left.StartLine != right.StartLine {
			return left.StartLine < right.StartLine
		}
		if left.EndLine != right.EndLine {
			return left.EndLine < right.EndLine
		}
		if left.Kind != right.Kind {
			return left.Kind < right.Kind
		}
		if left.Name != right.Name {
			return left.Name < right.Name
		}
		if left.QualPath != right.QualPath {
			return left.QualPath < right.QualPath
		}
		if left.Language != right.Language {
			return left.Language < right.Language
		}
		return left.ID < right.ID
	})
}

// seekNodes resolves one index seek to decoded nodes in canonical
// order. Unknown values yield an empty slice and nil error (a
// seek miss is a verdict, not a failure). Corrupt stored payloads
// fail closed with ErrCorruptNode rather than being silently
// skipped. Namespace shape is validated unconditionally, before
// the empty/oversize fast path.
func seekNodes(tx *gneiss.Tx, namespace, indexName, value string) ([]Node, error) {
	const op = "codegraph-seek-nodes"
	nodesBucket, _, _, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return nil, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if value == "" || len(value) > gneiss.MaxKeySize {
		// Empty/oversize values can never have been indexed
		// (Put refuses them), so the honest verdict is an empty
		// result — after declaration is verified below.
		if _, declared := index.Lookup(nodesBucket, indexName); !declared {
			return nil, gneiss.WrapE2(op, []byte(nodesBucket), []byte(indexName), index.ErrNoSuchIndex)
		}
		return []Node{}, nil
	}
	keys, errSeek := tx.SeekRecordIndex([]byte(nodesBucket), []byte(indexName), []byte(value))
	if errSeek != nil {
		return nil, gneiss.WrapE2(op, []byte(nodesBucket), nil, errSeek)
	}
	out := []Node{}
	for key := range keys {
		rec, errGet := tx.GetRecord([]byte(nodesBucket), append([]byte(nil), key...))
		if errGet != nil {
			return nil, gneiss.WrapE2(op, []byte(nodesBucket), []byte(indexName), errGet)
		}
		node, errDecode := decodeNodePayload(rec.Data)
		if errDecode != nil {
			return nil, gneiss.WrapE2(op, []byte(nodesBucket), []byte(indexName), errDecode)
		}
		out = append(out, node)
	}
	sortNodes(out)
	return out, nil
}

// NodesByFile returns every live node whose File is file, in
// canonical (File, StartLine, EndLine, Kind, Name, QualPath,
// Language, ID) order, each with its stable ID populated.
// Unknown files return an empty slice and nil error. Works in a
// read or write tx; the namespace must be Registered.
func NodesByFile(tx *gneiss.Tx, namespace, file string) ([]Node, error) {
	return seekNodes(tx, namespace, IndexByFile, file)
}

// NodesByKind returns every live node whose Kind is kind, in
// canonical order. Kind is opaque domain data (the consumer's
// vocabulary), matched verbatim. Unknown kinds return an empty
// slice and nil error. Works in a read or write tx; the namespace
// must be Registered.
func NodesByKind(tx *gneiss.Tx, namespace, kind string) ([]Node, error) {
	return seekNodes(tx, namespace, IndexByKind, kind)
}

// GetFileProvenance returns the live file-provenance record for
// path. Found=false (with nil error) means no such path: an empty
// or oversize path can never have been stored, so it is a clean
// miss after declaration is verified. PutFileProvenance keeps at
// most one live record per path. Works in a read or write tx; the
// namespace must be Registered. Corrupt stored payloads fail
// closed with ErrCorruptFileProvenance.
func GetFileProvenance(tx *gneiss.Tx, namespace, path string) (FileProvenance, bool, error) {
	const op = "codegraph-get-file"
	_, filesBucket, _, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return FileProvenance{}, false, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if path == "" || len(path) > gneiss.MaxKeySize {
		if _, declared := index.Lookup(filesBucket, IndexByPath); !declared {
			return FileProvenance{}, false, gneiss.WrapE2(op, []byte(filesBucket), []byte(IndexByPath), index.ErrNoSuchIndex)
		}
		return FileProvenance{}, false, nil
	}
	keys, errSeek := tx.SeekRecordIndex([]byte(filesBucket), []byte(IndexByPath), []byte(path))
	if errSeek != nil {
		return FileProvenance{}, false, gneiss.WrapE2(op, []byte(filesBucket), []byte(IndexByPath), errSeek)
	}
	for key := range keys {
		rec, errGet := tx.GetRecord([]byte(filesBucket), append([]byte(nil), key...))
		if errGet != nil {
			return FileProvenance{}, false, gneiss.WrapE2(op, []byte(filesBucket), []byte(IndexByPath), errGet)
		}
		stored, errDecode := decodeFilePayload(rec.Data)
		if errDecode != nil {
			return FileProvenance{}, false, gneiss.WrapE2(op, []byte(filesBucket), []byte(IndexByPath), errDecode)
		}
		if stored.Path == path {
			return stored, true, nil
		}
	}
	return FileProvenance{}, false, nil
}
