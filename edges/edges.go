// Package edges implements the generic directed-edge primitive (T1,
// S3+S7) on top of the F1 records/index/history substrate.
//
// Placement: a subpackage like records/, index/, chunks/, and history/
// (not a root edges.go) because this package imports history, which
// imports the root engine package — a root file importing history
// would be an import cycle. Subpackages here use the public Tx API
// only, which is exactly the surface edges needs.
//
// An Edge is stored as one records.Record in the bucket naming the
// namespace (the record Type, via index.BucketForType identity) with a
// canonical-CBOR payload carrying from/to/type/provenance as DATA. The
// substrate validates shape only (non-empty from/to/type, size bounds):
// the type vocabulary and the provenance vocabulary belong to the
// calling domain — provenance is an opaque string here, never a closed
// enum (the parsed|heuristic|asserted vocabulary lives in the
// Crystallize consumer that mints those values).
//
// Identity and duplicate semantics: an edge is identified by the triple
// (From, To, Type) — the same collapse Crystallize's symbolgraph
// applies to duplicate triples. Re-putting an existing triple REPLACES
// its record in place (same row, provenance becomes the new value
// verbatim); the row count never grows from a duplicate put.
//
// Indexes (declared per namespace by Register, maintained in-Tx by
// PutRecord/DeleteRecord): by_from (payload from), by_to (payload to),
// by_type (payload type). Definitions are process memory and must be
// re-declared after every restart (index.Define precedent); writes and
// seeks on an undeclared namespace fail closed with
// index.ErrNoSuchIndex.
//
// History/tombstone inheritance: every Put appends the stored record
// version to history under the same namespace in the SAME tx
// (history.Append precedent in history/sweep.go), so creates are seq 1
// and replaces append a new version. Delete removes the live record
// row via DeleteRecord in the same tx: a deleted edge is absent from
// Out/In/ByType seeks (the tombstone), while history retains the last
// live version for audit/as-of reads.
//
// No engine or disk-format changes, no new dependencies: storage rows
// are ordinary record envelopes in an ordinary bucket plus the
// standard _ridx index rows and _history_<ns> version rows.
package edges

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/records"
)

// Index names declared by Register for every edge namespace.
const (
	IndexByFrom = "by_from"
	IndexByTo   = "by_to"
	IndexByType = "by_type"
)

// Substrate bucket prefixes a direct edges namespace may never
// carry: history.HistoryBucketName(namespace) is literally
// "_history_"+namespace (and the manifest bucket follows the same
// derived-name pattern), so a namespace with either prefix would
// alias live edge rows into another namespace's version/manifest
// bucket. Parity with codegraph.namespaceBuckets (T4).
const (
	historyBucketPrefix  = "_history_"
	manifestBucketPrefix = "_manifest_"
)

// Payload field names in the canonical-CBOR edge record Data. The
// payload is a closed shape owned by this package; the values inside
// (edge endpoints, the domain type, the domain provenance) are data.
const (
	fieldFrom       = "from"
	fieldTo         = "to"
	fieldType       = "type"
	fieldProvenance = "provenance"
)

var (
	// ErrEmptyNamespace refuses operations without a namespace: an
	// unpartitioned edge row would mix domains in one bucket.
	ErrEmptyNamespace = errors.New("edges: empty namespace")
	// ErrReservedNamespace refuses namespaces owned by the substrate
	// itself (the record-index root, the schema-snapshot bucket) and
	// namespaces carrying the _history_/_manifest_ bucket prefixes,
	// which would alias another namespace's derived buckets.
	ErrReservedNamespace = errors.New("edges: reserved namespace")
	// ErrEmptyEdgeField refuses edges (or delete identities) with an
	// empty from/to/type: an empty endpoint can never be indexed, so
	// the row would be unreachable garbage.
	ErrEmptyEdgeField = errors.New("edges: empty edge field")
	// ErrEdgeValueTooLarge refuses endpoint/type values over the
	// engine key limit before anything is read or written: index
	// values ride as bucket names and oversized names cannot exist.
	ErrEdgeValueTooLarge = errors.New("edges: edge value too large")
	// ErrCorruptEdge fails closed on a stored edge payload that does
	// not decode to the closed shape (missing/ mistyped fields).
	ErrCorruptEdge = errors.New("edges: corrupt edge payload")
	// ErrTxNotWritable fails closed when a mutating edges call runs
	// in a read tx. Typed so callers match with errors.Is.
	ErrTxNotWritable = errors.New("edges: write requires a writable tx")
)

// Edge is one directed, typed relationship between two domain node
// identifiers. From/To/Type must be non-empty; Provenance is an opaque
// domain-defined string ("" is a legitimate value) that round-trips
// verbatim — the substrate hardcodes no provenance vocabulary.
type Edge struct {
	From       string
	To         string
	Type       string
	Provenance string
}

// Register declares the by_from/by_to/by_type indexes for namespace.
// Re-declaration replaces (the normal restart path: definitions are
// process memory). It panics on programmer error — empty, reserved, or
// oversized namespace — mirroring index.Define.
func Register(namespace string) {
	if errValidate := validateNamespaceShape(namespace); errValidate != nil {
		panic(fmt.Sprintf("edges: Register: %v", errValidate))
	}
	bucket := index.BucketForType(namespace)
	index.Define(index.Definition{Name: IndexByFrom, Bucket: bucket, Unique: false, Extract: fieldExtractor(fieldFrom)})
	index.Define(index.Definition{Name: IndexByTo, Bucket: bucket, Unique: false, Extract: fieldExtractor(fieldTo)})
	index.Define(index.Definition{Name: IndexByType, Bucket: bucket, Unique: false, Extract: fieldExtractor(fieldType)})
}

// Unregister drops every index declaration for namespace, if present.
func Unregister(namespace string) {
	bucket := index.BucketForType(namespace)
	index.Undefine(bucket, IndexByFrom)
	index.Undefine(bucket, IndexByTo)
	index.Undefine(bucket, IndexByType)
}

// fieldExtractor indexes one payload field as a single value. A missing
// or empty field indexes nothing (the caller-facing Put validates
// presence first, so this only fires for hand-written rows).
func fieldExtractor(field string) index.ExtractFunc {
	return func(rec records.Record) ([]string, error) {
		edge, errDecode := decodeEdgePayload(rec.Data)
		if errDecode != nil {
			return nil, errDecode
		}
		switch field {
		case fieldFrom:
			return singleValueOrNil(edge.From), nil
		case fieldTo:
			return singleValueOrNil(edge.To), nil
		case fieldType:
			return singleValueOrNil(edge.Type), nil
		default:
			return nil, fmt.Errorf("%w: unknown index field %q", ErrCorruptEdge, field)
		}
	}
}

func singleValueOrNil(value string) []string {
	if value == "" {
		return nil
	}
	return []string{value}
}

// validateNamespaceShape checks the setup-time namespace rules shared
// by Register (panic) and the Tx operations (typed error).
func validateNamespaceShape(namespace string) error {
	switch {
	case namespace == "":
		return ErrEmptyNamespace
	case namespace == index.RootBucket || namespace == records.SchemaBucketName:
		return fmt.Errorf("%w: %s", ErrReservedNamespace, namespace)
	case strings.HasPrefix(namespace, historyBucketPrefix) || strings.HasPrefix(namespace, manifestBucketPrefix):
		return fmt.Errorf("%w: %s", ErrReservedNamespace, namespace)
	case len(namespace) > gneiss.MaxKeySize:
		return fmt.Errorf("%w: namespace exceeds %d bytes", ErrEdgeValueTooLarge, gneiss.MaxKeySize)
	default:
		return nil
	}
}

// validateEdgeFields checks one edge's identity fields before anything
// is read or written: from/to/type non-empty and within the engine
// key limit (they ride as index bucket names). Provenance is opaque
// domain data and is deliberately unbounded here (payload bytes, not
// a key).
func validateEdgeFields(edge Edge) error {
	for _, field := range []struct {
		name  string
		value string
	}{
		{fieldFrom, edge.From},
		{fieldTo, edge.To},
		{fieldType, edge.Type},
	} {
		if field.value == "" {
			return fmt.Errorf("%w: %s", ErrEmptyEdgeField, field.name)
		}
		if len(field.value) > gneiss.MaxKeySize {
			return fmt.Errorf("%w: %s is %d bytes, limit %d", ErrEdgeValueTooLarge, field.name, len(field.value), gneiss.MaxKeySize)
		}
	}
	return nil
}

// encodeEdgePayload renders the edge as canonical CBOR via
// records.EncodePayload, so identical edges encode byte-identically.
func encodeEdgePayload(edge Edge) ([]byte, error) {
	return records.EncodePayload(map[string]any{
		fieldFrom:       edge.From,
		fieldTo:         edge.To,
		fieldType:       edge.Type,
		fieldProvenance: edge.Provenance,
	})
}

// decodeEdgePayload inverts encodeEdgePayload. Missing from/to/type or
// mistyped owned fields fail closed with ErrCorruptEdge; provenance
// defaults to "" when absent (hand-written rows), but a present
// non-string provenance is corrupt. Unknown extra keys are tolerated
// so older readers survive additive payload fields.
func decodeEdgePayload(raw []byte) (Edge, error) {
	fields, errDecode := records.DecodePayload(raw)
	if errDecode != nil {
		return Edge{}, fmt.Errorf("%w: %v", ErrCorruptEdge, errDecode)
	}
	edge := Edge{}
	owned := []struct {
		name   string
		target *string
	}{
		{fieldFrom, &edge.From},
		{fieldTo, &edge.To},
		{fieldType, &edge.Type},
		{fieldProvenance, &edge.Provenance},
	}
	for _, ownedField := range owned {
		rawValue, present := fields[ownedField.name]
		if !present {
			continue
		}
		textValue, isString := rawValue.(string)
		if !isString {
			return Edge{}, fmt.Errorf("%w: field %q is not a string", ErrCorruptEdge, ownedField.name)
		}
		*ownedField.target = textValue
	}
	if edge.From == "" || edge.To == "" || edge.Type == "" {
		return Edge{}, fmt.Errorf("%w: missing from/to/type", ErrCorruptEdge)
	}
	return edge, nil
}

// sortEdges orders results canonically by (From, To, Type,
// Provenance) lexicographic — the Crystallize symbolgraph order, with
// provenance as plain data (no substrate rank vocabulary). Seek order
// (ULID time) never leaks into results, so Out/In/ByType are
// deterministic for a given stored set.
func sortEdges(edges []Edge) {
	sort.Slice(edges, func(i, j int) bool {
		left, right := edges[i], edges[j]
		if left.From != right.From {
			return left.From < right.From
		}
		if left.To != right.To {
			return left.To < right.To
		}
		if left.Type != right.Type {
			return left.Type < right.Type
		}
		return left.Provenance < right.Provenance
	})
}

// findByTriple resolves the live record for identity (from, to,
// edgeType) through the by_from index — the read side runs only over
// from's out-degree. Found=false means no such edge (a clean miss,
// never an error). Undeclared namespaces fail closed via
// SeekRecordIndex with index.ErrNoSuchIndex.
func findByTriple(tx *gneiss.Tx, namespace, from, to, edgeType string) (records.Record, bool, error) {
	keys, errSeek := tx.SeekRecordIndex([]byte(namespace), []byte(IndexByFrom), []byte(from))
	if errSeek != nil {
		return records.Record{}, false, errSeek
	}
	for key := range keys {
		rec, errGet := tx.GetRecord([]byte(namespace), append([]byte(nil), key...))
		if errGet != nil {
			return records.Record{}, false, errGet
		}
		stored, errDecode := decodeEdgePayload(rec.Data)
		if errDecode != nil {
			return records.Record{}, false, errDecode
		}
		if stored.To == to && stored.Type == edgeType {
			return rec, true, nil
		}
	}
	return records.Record{}, false, nil
}

// Put stores edge in namespace in the SAME tx as its index rows and
// its history version. Identity is (From, To, Type): putting a new
// triple mints one record; re-putting an existing triple replaces
// that record in place (provenance becomes the new value verbatim,
// row count unchanged). Requires a write tx and a prior Register.
func Put(tx *gneiss.Tx, namespace string, edge Edge) error {
	const op = "edges-put"
	if errValidate := validateNamespaceShape(namespace); errValidate != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return gneiss.WrapE2(op, []byte(namespace), nil, ErrTxNotWritable)
	}
	if errValidate := validateEdgeFields(edge); errValidate != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	payload, errEncode := encodeEdgePayload(edge)
	if errEncode != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errEncode)
	}
	existing, found, errFind := findByTriple(tx, namespace, edge.From, edge.To, edge.Type)
	if errFind != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errFind)
	}
	var stored records.Record
	if found {
		stored = existing
		stored.Data = payload
		stored.UpdatedAt = time.Now().UTC().Truncate(time.Millisecond)
		if errPut := tx.PutRecord(stored, nil); errPut != nil {
			return gneiss.WrapE2(op, []byte(namespace), nil, errPut)
		}
	} else {
		var errCreate error
		stored, errCreate = tx.CreateRecord(namespace, payload, nil)
		if errCreate != nil {
			return gneiss.WrapE2(op, []byte(namespace), nil, errCreate)
		}
	}
	if _, errAppend := history.Append(tx, namespace, stored); errAppend != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errAppend)
	}
	return nil
}

// Delete removes the edge identified by (from, to, edgeType) from
// namespace in the SAME tx as its index pruning (DeleteRecord): the
// deleted edge is absent from Out/In/ByType seeks afterwards.
// Deleting a missing edge is idempotent nil. History retains the last
// live version. Requires a write tx and a prior Register.
func Delete(tx *gneiss.Tx, namespace, from, to, edgeType string) error {
	const op = "edges-delete"
	if errValidate := validateNamespaceShape(namespace); errValidate != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return gneiss.WrapE2(op, []byte(namespace), nil, ErrTxNotWritable)
	}
	if errValidate := validateEdgeFields(Edge{From: from, To: to, Type: edgeType}); errValidate != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	existing, found, errFind := findByTriple(tx, namespace, from, to, edgeType)
	if errFind != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errFind)
	}
	if !found {
		return nil // idempotent: no such edge, nothing to tombstone
	}
	if errDelete := tx.DeleteRecord([]byte(namespace), existing.Key()); errDelete != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errDelete)
	}
	return nil
}

// seekEdges resolves one index seek to decoded edges in canonical
// order. Unknown values yield an empty slice and nil error (a seek
// miss is a verdict, not a failure). Corrupt stored payloads fail
// closed with ErrCorruptEdge rather than being silently skipped.
func seekEdges(tx *gneiss.Tx, namespace, indexName, value string) ([]Edge, error) {
	const op = "edges-seek"
	if errValidate := validateNamespaceShape(namespace); errValidate != nil {
		return nil, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if value == "" || len(value) > gneiss.MaxKeySize {
		// Empty/oversize values can never have been indexed (Put
		// refuses them), so the honest verdict is an empty result —
		// after declaration is verified below.
		if _, declared := index.Lookup(namespace, indexName); !declared {
			return nil, gneiss.WrapE2(op, []byte(namespace), []byte(indexName), index.ErrNoSuchIndex)
		}
		return []Edge{}, nil
	}
	keys, errSeek := tx.SeekRecordIndex([]byte(namespace), []byte(indexName), []byte(value))
	if errSeek != nil {
		return nil, gneiss.WrapE2(op, []byte(namespace), nil, errSeek)
	}
	out := []Edge{}
	for key := range keys {
		rec, errGet := tx.GetRecord([]byte(namespace), append([]byte(nil), key...))
		if errGet != nil {
			return nil, gneiss.WrapE2(op, []byte(namespace), []byte(indexName), errGet)
		}
		edge, errDecode := decodeEdgePayload(rec.Data)
		if errDecode != nil {
			return nil, gneiss.WrapE2(op, []byte(namespace), []byte(indexName), errDecode)
		}
		out = append(out, edge)
	}
	sortEdges(out)
	return out, nil
}

// Out returns every live edge whose From is node, in canonical
// (From, To, Type, Provenance) order. Unknown nodes return an empty
// slice and nil error. Works in a read or write tx; the namespace
// must be Registered.
func Out(tx *gneiss.Tx, namespace, node string) ([]Edge, error) {
	return seekEdges(tx, namespace, IndexByFrom, node)
}

// In returns every live edge whose To is node, in canonical order.
// Unknown nodes return an empty slice and nil error. Works in a read
// or write tx; the namespace must be Registered.
func In(tx *gneiss.Tx, namespace, node string) ([]Edge, error) {
	return seekEdges(tx, namespace, IndexByTo, node)
}

// ByType returns every live edge whose Type is edgeType, in canonical
// order. Unknown types return an empty slice and nil error. Works in
// a read or write tx; the namespace must be Registered.
func ByType(tx *gneiss.Tx, namespace, edgeType string) ([]Edge, error) {
	return seekEdges(tx, namespace, IndexByType, edgeType)
}
