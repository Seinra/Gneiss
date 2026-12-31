// Package onto holds the ontology-quad store schema on the Gneiss
// substrate (T2, S3-S5, S8): Crystallize quads stored as ordinary
// records through the public Tx API, with history inherited from
// the records substrate in the same tx.
//
// Frontera (S8): Gneiss stores quads verbatim; builders/extractors
// and governed-predicate semantics stay in Crystallize. Predicate,
// RawType, Governed, Status, Temporal strings, and every
// Provenance field (including a zero RecordedAt) are opaque data
// here — stored never reinterpreted. No governed-predicate
// vocabulary lives in this package.
//
// Identity (S3): the lowercase hex SHA-256 of the canonical JSON
// bytes of the FULL quad (struct-field order, omitempty as tagged),
// including Provenance. The same SPO asserted from two sources is
// two quads; any SPO collapse is a read view, never identity. The
// canonical quad normalizes Provenance.RecordedAt to UTC before
// encoding (the zero time encodes as-is and stays valid = unknown,
// S5). Literal identity therefore includes Value+Datatype+Unit and
// object identity the full Node.
//
// Times (S5): the source RecordedAt rides verbatim inside the quad
// payload and the identity hash. The store's own ingested_at (the
// PutQuad now, or the current UTC instant when now is zero) is
// stored OUTSIDE the quad payload and never enters the identity:
// re-putting a quad returns the same ID and preserves the first
// ingested_at (idempotent put, one record).
//
// Projections and seeks (T3, S4): an object quad also projects
// one edge in the same tx onto the edges bucket
// EdgesNamespace(namespace) (<ns>_ontoedges) — registered under
// that derived name, never the namespace itself: index.
// BucketForType is the identity, so a verbatim edges bucket for
// namespace "x_onto" would be namespace "x"'s quad bucket
// (cross-store corruption). The _ontoedges suffix can never
// collide with an _onto quad bucket (the endings differ). The
// edge's From/To are NodeKey endpoints, its Type is the
// Predicate verbatim, and its Provenance is
// quad.Provenance.Origin. Projection happens only on first
// insert, so an idempotent re-put writes no record, edge, or
// history version. Distinct quads whose projections share
// the same (From, To, Type) share one projected edge — the
// last FIRST-insert wins its Provenance (a re-put of an
// earlier quad rewrites nothing); the quad records remain
// canonical. A
// literal quad projects no edge and no false node. Secondary
// record indexes (declared by Register beside by_id) carry the
// seeks: by_subject and by_object key on NodeKey endpoints
// (object quads only for by_object), by_predicate keys on the
// Predicate verbatim, and by_literal keys literal quads on
// literalIndexKey. QuadsByTriple is the S3 SPO-collapse read
// view over those indexes. Every seek returns every Status
// verbatim (status is opaque, S8), sorted by quad ID ascending;
// current/historical filtering is T4: ReplaceContainerQuads
// tombstones a container's live quads (store-level tombstones,
// never payload rewrites — S5/S6) and the seeks above are the
// CURRENT view (tombstoned quads invisible), while
// GetQuadHistorical serves the historical view. A
// HistoricalQuad carries a SINGLE retirement interval per
// quad: resurrecting a quad and retiring it again overwrites
// its tombstone metadata, so the first interval is lost from
// that view (the substrate history versions remain the full
// audit trail across incarnations).
//
// Storage layout: each namespace owns one record bucket derived
// from the namespace (OntoBucketName: <ns>_onto), the edges
// bucket EdgesNamespace(namespace) (<ns>_ontoedges), and the
// tombstone bucket TombstoneBucketName(namespace)
// (<ns>_ontotomb). A namespace whose
// derived bucket starts with _history_/_manifest_ would alias a
// history or manifest bucket of another namespace, so it is
// refused fail-closed (typed error in operations, panic in
// Register), mirroring wiki. Index definitions are process memory
// and must be re-declared after every restart: Register per
// process, before any Put, Get, or seek. by_container indexes
// only rows written after Register declared it: quads written
// before that declaration carry no by_container row, are
// invisible to ReplaceContainerQuads, and re-putting them does
// not heal the missing row (the found path writes nothing) —
// T4 has no backfill mechanism for pre-declaration rows.
//
// Payload: canonical CBOR via records.EncodePayload carrying three
// fields — id (the identity hex), quad (the canonical JSON bytes
// of the quad, the same bytes hashed for identity), and
// ingested_at (Unix nanoseconds UTC). Decode fails closed with
// ErrCorruptQuad on mistyped/missing fields, malformed quad JSON,
// or a stored id that disagrees with the recomputed identity.
// Unknown extra CBOR envelope keys are tolerated so older
// readers survive additive payload fields, but the quad JSON
// itself decodes strictly: any unknown quad field fails closed
// with ErrCorruptQuad.
//
// Validation fails closed BEFORE anything is read or written
// (rejected puts leave the store unchanged): empty Subject.ID,
// empty Predicate, and exactly-one-of Object/Literal violations
// refuse with ErrInvalidQuad. Everything else is opaque data.
// PutQuad requires a writable tx (ErrTxNotWritable), mirroring
// wiki; GetQuad is a clean miss (found=false, nil error) for
// unknown, empty, or oversize ids — such ids can never have been
// stored — after verifying the namespace is declared.
//
// The T5 fixture consumer (onto/fixture_test.go, external
// onto_test package) exercises this surface end to end against
// real producer output — the Rule 17 orphan follow-up is
// discharged there.
package onto

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	// IndexByID indexes quad records by their identity hex
	// (payload id).
	IndexByID = "by_id"
	// IndexBySubject indexes quad records by NodeKey(Subject).
	IndexBySubject = "by_subject"
	// IndexByPredicate indexes quad records by Predicate
	// verbatim.
	IndexByPredicate = "by_predicate"
	// IndexByObject indexes object-quad records by
	// NodeKey(Object); literal quads index nothing here.
	IndexByObject = "by_object"
	// IndexByLiteral indexes literal-quad records by
	// literalIndexKey(Predicate, Literal.Value): predicate ||
	// NUL || hex(sha256(value)).
	IndexByLiteral = "by_literal"
	// IndexByContainer indexes quad records by
	// Provenance.AssertingContainerID verbatim; quads with an
	// empty AssertingContainerID index nothing and are never
	// replaced (T4).
	IndexByContainer = "by_container"
)

// ontoBucketSuffix separates the quad-record bucket a namespace
// owns from the namespace itself.
const ontoBucketSuffix = "_onto"

// ontoEdgesSuffix separates the edges namespace a namespace
// owns from the namespace itself. It is distinct from
// ontoBucketSuffix, so the derivations are injective across
// record kinds and namespaces (the wiki argument): an edges
// namespace ends in _ontoedges, a quad bucket in _onto, and
// the two can never be equal.
const ontoEdgesSuffix = "_ontoedges"

// ontoTombstonesSuffix separates the tombstone bucket a
// namespace owns from the namespace itself. It is distinct
// from ontoBucketSuffix and ontoEdgesSuffix, so the
// derivations stay injective across record kinds and
// namespaces (the wiki argument): a tombstone bucket ends in
// _ontotomb, an edges namespace in _ontoedges, and a
// quad bucket in _onto — the three endings can never be equal.
// The suffix is also shorter than ontoEdgesSuffix, so the
// existing namespace fence (derived edges name at the key
// limit) dominates: every namespace Register accepts can
// derive a tombstone bucket within the limit too.
const ontoTombstonesSuffix = "_ontotomb"

// Derived-bucket prefixes owned by the history substrate
// (history.HistoryBucketName / ManifestBucketName). A namespace
// deriving a bucket with either prefix would alias a history or
// manifest bucket, so it is refused fail-closed.
const (
	historyBucketPrefix  = "_history_"
	manifestBucketPrefix = "_manifest_"
)

// Payload field names in the canonical-CBOR quad records.
const (
	fieldID         = "id"
	fieldQuad       = "quad"
	fieldIngestedAt = "ingested_at"
)

var (
	// ErrEmptyNamespace refuses operations without a namespace: an
	// unpartitioned quad row would mix stores in one bucket.
	ErrEmptyNamespace = errors.New("onto: empty namespace")
	// ErrReservedNamespace refuses namespaces owned by the
	// substrate itself (the record-index root, the
	// schema-snapshot bucket) and namespaces whose derived
	// bucket would alias a history/manifest bucket
	// (_history_/_manifest_-prefixed derivations).
	ErrReservedNamespace = errors.New("onto: reserved namespace")
	// ErrFieldTooLarge refuses namespace-derived bucket names and
	// quad index keys (subject/object NodeKeys, predicate, literal
	// key) over the engine key limit before anything is read or
	// written.
	ErrFieldTooLarge = errors.New("onto: field too large")
	// ErrInvalidQuad refuses quads violating the minimal closed
	// validation: empty Subject.ID, empty Predicate, or
	// exactly-one-of Object/Literal. Rejected puts write nothing.
	ErrInvalidQuad = errors.New("onto: invalid quad")
	// ErrCorruptQuad fails closed on a stored quad payload that
	// does not decode to the closed shape, or whose stored id
	// disagrees with the identity recomputed from the quad.
	ErrCorruptQuad = errors.New("onto: corrupt quad payload")
	// ErrTxNotWritable fails closed when a mutating onto call runs
	// in a read tx. Typed so callers match with errors.Is.
	ErrTxNotWritable = errors.New("onto: write requires a writable tx")
)

// Node is one quad endpoint, mirroring the producer JSON shape.
// Stored verbatim; Kind and Label are opaque producer data.
type Node struct {
	Universe string `json:"universe"`
	ID       string `json:"id"`
	Kind     string `json:"kind,omitempty"`
	Label    string `json:"label,omitempty"`
}

// Literal is the literal object payload of a quad. Value,
// Datatype, and Unit all ride in the identity.
type Literal struct {
	Value    string `json:"value"`
	Datatype string `json:"datatype,omitempty"`
	Unit     string `json:"unit,omitempty"`
}

// Temporal carries instance-fact validity strings verbatim
// (opaque here, S8).
type Temporal struct {
	ValidFrom string `json:"valid_from,omitempty"`
	ValidTo   string `json:"valid_until,omitempty"`
}

// Provenance is the asserting source of one quad, verbatim. Origin
// and every other field are opaque producer data. RecordedAt is
// the source-stamped assertion time inside identity; the zero time
// is a valid unknown (S5).
type Provenance struct {
	Origin               string    `json:"origin"`
	AssertingContainerID string    `json:"asserting_container_id,omitempty"`
	AssertingPath        string    `json:"asserting_path,omitempty"`
	NodeKey              string    `json:"node_key,omitempty"`
	AssertedRowRef       string    `json:"asserted_row_ref,omitempty"`
	AssertedBy           string    `json:"asserted_by,omitempty"`
	AssertedAt           string    `json:"asserted_at,omitempty"`
	AuditVerdict         string    `json:"audit_verdict,omitempty"`
	RecordedAt           time.Time `json:"recorded_at"`
}

// Quad is one normalized relation assertion. Exactly one of Object
// / Literal is set. Predicate, RawType, Governed, Graph, and Status
// are opaque producer data stored verbatim — no governed semantics
// live here (S8).
type Quad struct {
	Subject    Node       `json:"subject"`
	Predicate  string     `json:"predicate"`
	RawType    string     `json:"raw_type"`
	Governed   bool       `json:"governed"`
	Object     *Node      `json:"object,omitempty"`
	Literal    *Literal   `json:"literal,omitempty"`
	Graph      string     `json:"graph"`
	Provenance Provenance `json:"provenance"`
	Temporal   Temporal   `json:"temporal"`
	Status     string     `json:"status"`
}

// StoredQuad is a quad as read back from the store: the quad
// payload, its identity, and the store-side ingested_at of the
// first put (outside identity, S5).
type StoredQuad struct {
	Quad       Quad
	ID         string
	IngestedAt time.Time
}

// OntoBucketName derives the quad-record bucket for a namespace.
func OntoBucketName(namespace string) []byte {
	return []byte(namespace + ontoBucketSuffix)
}

// EdgesNamespace derives the edges namespace holding this
// namespace's projected object-quad edges: namespace +
// "_ontoedges". Consumers seek projected edges with
// edges.Out/edges.In/edges.ByType under this name (endpoints
// formed with NodeKey), never under the bare namespace —
// index.BucketForType is the identity, so edges bucket
// "x_onto" (bare namespace) would be the quad bucket of
// namespace "x": cross-store corruption.
func EdgesNamespace(namespace string) string {
	return namespace + ontoEdgesSuffix
}

// NodeKey returns the universe-namespaced endpoint key for n:
// strconv.Itoa(len(n.Universe)) + "\x00" + n.Universe + "\x00" + n.ID.
// The length prefix makes the encoding injective for arbitrary
// strings (parse-unambiguous): a bare Universe+"\x00"+ID would
// collide under NUL-shift — (U="a", ID="b\x00c") and
// (U="a\x00b", ID="c") would share one key — while here the
// decimal length recovers Universe unambiguously and the rest
// is ID. Endpoint identity everywhere in this package — the
// edge projection, the by_subject/by_object indexes, and
// QuadsByTriple — is exactly this key: two nodes sharing
// Universe and ID are the same endpoint regardless of
// Kind/Label, and nodes sharing only an ID string in different
// universes ("wiki" vs "codebase") are distinct endpoints.
// Consumers form edge seeks with it, e.g.
// edges.Out(tx, onto.EdgesNamespace(namespace), onto.NodeKey(subjectNode)) and
// edges.In(tx, onto.EdgesNamespace(namespace), onto.NodeKey(objectNode)).
func NodeKey(n Node) string {
	return strconv.Itoa(len(n.Universe)) + "\x00" + n.Universe + "\x00" + n.ID
}

// ontoBucket validates the namespace shape and derives the bucket
// name, mirroring wiki.namespaceBuckets: the namespace itself may
// not name substrate-owned buckets, both derived names (quad
// bucket and edges namespace) must fit the engine key limit,
// and it may not start with
// _history_/_manifest_. Validation runs before any read or write.
func ontoBucket(namespace string) (string, error) {
	switch namespace {
	case "":
		return "", ErrEmptyNamespace
	case index.RootBucket, records.SchemaBucketName:
		return "", fmt.Errorf("%w: %s", ErrReservedNamespace, namespace)
	}
	bucket := string(OntoBucketName(namespace))
	if len(bucket) > gneiss.MaxKeySize || len(EdgesNamespace(namespace)) > gneiss.MaxKeySize || len(TombstoneBucketName(namespace)) > gneiss.MaxKeySize {
		return "", fmt.Errorf("%w: namespace bucket name exceeds %d bytes", ErrFieldTooLarge, gneiss.MaxKeySize)
	}
	if strings.HasPrefix(bucket, historyBucketPrefix) || strings.HasPrefix(bucket, manifestBucketPrefix) {
		return "", fmt.Errorf("%w: %s derives reserved bucket %s", ErrReservedNamespace, namespace, bucket)
	}
	return bucket, nil
}

// Register declares the by_id/by_subject/by_predicate/
// by_object/by_literal/by_container indexes on the onto
// bucket and, via
// edges.Register(EdgesNamespace(namespace)), the edges indexes
// on the derived edges namespace. Re-declaration replaces (the
// normal restart path: definitions are process memory). It
// panics on programmer error — empty, reserved, or oversized
// namespace — mirroring wiki.Register (ontoBucket runs first;
// edges.Register then applies its own shape checks).
func Register(namespace string) {
	bucket, errValidate := ontoBucket(namespace)
	if errValidate != nil {
		panic(fmt.Sprintf("onto: Register: %v", errValidate))
	}
	index.Define(index.Definition{Name: IndexByID, Bucket: bucket, Unique: false, Extract: quadIndexExtractor})
	index.Define(index.Definition{Name: IndexBySubject, Bucket: bucket, Unique: false, Extract: subjectIndexExtractor})
	index.Define(index.Definition{Name: IndexByPredicate, Bucket: bucket, Unique: false, Extract: predicateIndexExtractor})
	index.Define(index.Definition{Name: IndexByObject, Bucket: bucket, Unique: false, Extract: objectIndexExtractor})
	index.Define(index.Definition{Name: IndexByLiteral, Bucket: bucket, Unique: false, Extract: literalIndexExtractor})
	index.Define(index.Definition{Name: IndexByContainer, Bucket: bucket, Unique: false, Extract: containerIndexExtractor})
	edges.Register(EdgesNamespace(namespace))
}

// Unregister drops every index declaration for namespace, if
// present, including the edges indexes on EdgesNamespace(namespace).
func Unregister(namespace string) {
	bucket := string(OntoBucketName(namespace))
	index.Undefine(bucket, IndexByID)
	index.Undefine(bucket, IndexBySubject)
	index.Undefine(bucket, IndexByPredicate)
	index.Undefine(bucket, IndexByObject)
	index.Undefine(bucket, IndexByLiteral)
	index.Undefine(bucket, IndexByContainer)
	edges.Unregister(EdgesNamespace(namespace))
}

func quadIndexValueOrNil(value string) []string {
	if value == "" {
		return nil
	}
	return []string{value}
}

// subjectIndexExtractor indexes NodeKey(Subject). Extractors
// decode the payload, so mistyped rows fail at
// seed/maintenance time like wiki.
func subjectIndexExtractor(rec records.Record) ([]string, error) {
	stored, errDecode := decodeQuadPayload(rec.Data)
	if errDecode != nil {
		return nil, errDecode
	}
	return quadIndexValueOrNil(NodeKey(stored.Quad.Subject)), nil
}

// predicateIndexExtractor indexes Predicate verbatim.
func predicateIndexExtractor(rec records.Record) ([]string, error) {
	stored, errDecode := decodeQuadPayload(rec.Data)
	if errDecode != nil {
		return nil, errDecode
	}
	return quadIndexValueOrNil(stored.Quad.Predicate), nil
}

// objectIndexExtractor indexes NodeKey(Object) for object
// quads only; literal quads index nothing.
func objectIndexExtractor(rec records.Record) ([]string, error) {
	stored, errDecode := decodeQuadPayload(rec.Data)
	if errDecode != nil {
		return nil, errDecode
	}
	if stored.Quad.Object == nil {
		return nil, nil
	}
	return quadIndexValueOrNil(NodeKey(*stored.Quad.Object)), nil
}

// literalIndexExtractor indexes literalIndexKey(Predicate,
// Literal.Value) for literal quads only; object quads index
// nothing.
func literalIndexExtractor(rec records.Record) ([]string, error) {
	stored, errDecode := decodeQuadPayload(rec.Data)
	if errDecode != nil {
		return nil, errDecode
	}
	if stored.Quad.Literal == nil {
		return nil, nil
	}
	return []string{literalIndexKey(stored.Quad.Predicate, stored.Quad.Literal.Value)}, nil
}

// literalIndexKey encodes a (predicate, value) pair as one
// by_literal index value: the predicate verbatim, a NUL
// separator, then the lowercase hex SHA-256 of the value.
//
// The encoding is injective on (predicate, value) pairs modulo
// SHA-256 collisions — and seeks re-check predicate and value
// exactly on the decoded quad, so even a theoretical digest
// collision cannot false-positive. Injectivity: the value half
// is a fixed-width 64-char hex suffix, so the split point is
// determined by the key's length from the right (the final 65
// bytes are always separator + digest) even when the predicate
// itself contains NUL bytes. Only the digest rides as the
// index value, so values of any length — separator bytes, and
// values over the engine key limit, included — index in
// bounded space and round-trip through QuadsByLiteralValue.
func literalIndexKey(predicate, value string) string {
	valueSum := sha256.Sum256([]byte(value))
	return predicate + "\x00" + hex.EncodeToString(valueSum[:])
}

// quadIndexExtractor indexes the payload id. Extractors decode the
// payload, so mistyped rows fail at seed/maintenance time like
// wiki. A missing or non-string id fails closed.
func quadIndexExtractor(rec records.Record) ([]string, error) {
	stored, errDecode := decodeQuadPayload(rec.Data)
	if errDecode != nil {
		return nil, errDecode
	}
	if stored.ID == "" {
		return nil, nil
	}
	return []string{stored.ID}, nil
}

// validateQuad checks the minimal closed validation before
// anything is read or written: non-empty Subject.ID, non-empty
// Predicate, exactly one of Object/Literal. Everything else is
// opaque producer data (S8).
func validateQuad(quad Quad) error {
	if quad.Subject.ID == "" {
		return fmt.Errorf("%w: empty subject id", ErrInvalidQuad)
	}
	if quad.Predicate == "" {
		return fmt.Errorf("%w: empty predicate", ErrInvalidQuad)
	}
	if (quad.Object == nil) == (quad.Literal == nil) {
		return fmt.Errorf("%w: exactly one of object/literal must be set", ErrInvalidQuad)
	}
	return nil
}

// validateQuadIndexKeys refuses quads whose derived index keys
// exceed the engine key limit, before anything is read or
// written (wiki sibling parity): subject NodeKey, predicate
// verbatim, object NodeKey (object quads), the literal
// index key (literal quads), and the asserting container id
// (when non-empty) all ride as index values, so a key
// over gneiss.MaxKeySize could only fail later inside substrate
// index maintenance with an untyped error. Literal VALUES are
// deliberately not checked — only their bounded digest rides
// in the literal key. Exact-fit keys (length == MaxKeySize)
// are accepted.
func validateQuadIndexKeys(quad Quad) error {
	type indexKey struct {
		name string
		key  string
	}
	indexKeys := []indexKey{
		{"subject", NodeKey(quad.Subject)},
		{"predicate", quad.Predicate},
	}
	if quad.Object != nil {
		indexKeys = append(indexKeys, indexKey{"object", NodeKey(*quad.Object)})
	}
	if quad.Literal != nil {
		indexKeys = append(indexKeys, indexKey{"literal", literalIndexKey(quad.Predicate, quad.Literal.Value)})
	}
	if quad.Provenance.AssertingContainerID != "" {
		indexKeys = append(indexKeys, indexKey{"container", quad.Provenance.AssertingContainerID})
	}
	for _, derivedKey := range indexKeys {
		if len(derivedKey.key) > gneiss.MaxKeySize {
			return fmt.Errorf("%w: %s index key is %d bytes, limit %d",
				ErrFieldTooLarge, derivedKey.name, len(derivedKey.key), gneiss.MaxKeySize)
		}
	}
	return nil
}

// canonicalQuad returns the quad in canonical form for identity
// and storage: RecordedAt normalized to UTC (a zero RecordedAt
// stays zero — valid unknown, S5). The returned copy shares the
// caller's Object/Literal pointers; it is only marshaled, never
// mutated through them.
func canonicalQuad(quad Quad) Quad {
	canonical := quad
	if !quad.Provenance.RecordedAt.IsZero() {
		canonical.Provenance.RecordedAt = quad.Provenance.RecordedAt.UTC()
	}
	return canonical
}

// quadIdentity is the lowercase hex SHA-256 of the canonical JSON
// bytes of the full quad (S3). ingested_at never enters it.
func quadIdentity(canonicalJSON []byte) string {
	sum := sha256.Sum256(canonicalJSON)
	return hex.EncodeToString(sum[:])
}

// encodeQuadPayload renders the stored payload as canonical CBOR:
// id, the canonical quad JSON bytes, and ingested_at as Unix
// nanoseconds UTC — all via records.EncodePayload, mirroring wiki.
func encodeQuadPayload(id string, canonicalJSON []byte, ingestedAt time.Time) ([]byte, error) {
	return records.EncodePayload(map[string]any{
		fieldID:         id,
		fieldQuad:       append([]byte(nil), canonicalJSON...),
		fieldIngestedAt: ingestedAt.UTC().UnixNano(),
	})
}

// decodeQuadPayload inverts encodeQuadPayload. Mistyped or missing
// fields, malformed quad JSON, an invalid stored quad, or a stored
// id disagreeing with the recomputed identity fail closed with
// ErrCorruptQuad. The quad JSON decodes strictly
// (DisallowUnknownFields): any unknown quad field is corrupt;
// unknown extra CBOR envelope keys are tolerated. A zero
// RecordedAt decodes back to time.Time{} exactly (S5
// round-trip); a non-zero RecordedAt is normalized to UTC with
// its instant preserved.
func decodeQuadPayload(raw []byte) (StoredQuad, error) {
	fields, errDecode := records.DecodePayload(raw)
	if errDecode != nil {
		return StoredQuad{}, fmt.Errorf("%w: %v", ErrCorruptQuad, errDecode)
	}
	idValue, idPresent := fields[fieldID]
	if !idPresent {
		return StoredQuad{}, fmt.Errorf("%w: missing %s", ErrCorruptQuad, fieldID)
	}
	id, isString := idValue.(string)
	if !isString {
		return StoredQuad{}, fmt.Errorf("%w: field %q is not a string", ErrCorruptQuad, fieldID)
	}
	quadValue, quadPresent := fields[fieldQuad]
	if !quadPresent {
		return StoredQuad{}, fmt.Errorf("%w: missing %s", ErrCorruptQuad, fieldQuad)
	}
	quadJSON, isBytes := quadValue.([]byte)
	if !isBytes {
		return StoredQuad{}, fmt.Errorf("%w: field %q is not bytes", ErrCorruptQuad, fieldQuad)
	}
	ingestedValue, ingestedPresent := fields[fieldIngestedAt]
	if !ingestedPresent {
		return StoredQuad{}, fmt.Errorf("%w: missing %s", ErrCorruptQuad, fieldIngestedAt)
	}
	ingestedAt, errIngested := payloadInt64Field(ingestedValue, fieldIngestedAt)
	if errIngested != nil {
		return StoredQuad{}, errIngested
	}
	var quad Quad
	decoder := json.NewDecoder(bytes.NewReader(quadJSON))
	decoder.DisallowUnknownFields()
	if errDecode := decoder.Decode(&quad); errDecode != nil {
		return StoredQuad{}, fmt.Errorf("%w: quad: %v", ErrCorruptQuad, errDecode)
	}
	if errTrailing := decoder.Decode(&struct{}{}); errTrailing != io.EOF {
		return StoredQuad{}, fmt.Errorf("%w: quad: trailing bytes after value", ErrCorruptQuad)
	}
	if errValidate := validateQuad(quad); errValidate != nil {
		return StoredQuad{}, fmt.Errorf("%w: %v", ErrCorruptQuad, errValidate)
	}
	if quad.Provenance.RecordedAt.IsZero() {
		quad.Provenance.RecordedAt = time.Time{}
	} else {
		quad.Provenance.RecordedAt = quad.Provenance.RecordedAt.UTC()
	}
	recomputed := quadIdentity(mustMarshalCanonical(quad))
	if recomputed != id {
		return StoredQuad{}, fmt.Errorf("%w: stored id %q disagrees with recomputed %q", ErrCorruptQuad, id, recomputed)
	}
	return StoredQuad{
		Quad:       quad,
		ID:         id,
		IngestedAt: time.Unix(0, ingestedAt).UTC(),
	}, nil
}

// payloadInt64Field reads one owned integer field from a decoded
// payload value, accepting only exact CBOR integers within int64
// range.
func payloadInt64Field(rawValue any, fieldName string) (int64, error) {
	switch numericValue := rawValue.(type) {
	case int64:
		return numericValue, nil
	case uint64:
		if numericValue > math.MaxInt64 {
			return 0, fmt.Errorf("%w: field %q overflows int64", ErrCorruptQuad, fieldName)
		}
		return int64(numericValue), nil
	case int:
		return int64(numericValue), nil
	default:
		return 0, fmt.Errorf("%w: field %q is not an integer", ErrCorruptQuad, fieldName)
	}
}

// mustMarshalCanonical marshals an already-validated stored quad
// back to its canonical JSON for the identity recomputation. A
// quad that decoded from JSON always re-marshals; failure here is
// a corrupt payload, reported by the caller via the id mismatch
// path — so this helper falls back to nil bytes, which cannot
// match any stored id.
func mustMarshalCanonical(quad Quad) []byte {
	raw, errMarshal := json.Marshal(canonicalQuad(quad))
	if errMarshal != nil {
		return nil
	}
	return raw
}

// quadRecordCandidate couples a decoded quad with the substrate
// record carrying it (needed to tombstone the exact record and
// to resolve its retained history version, T4).
type quadRecordCandidate struct {
	stored StoredQuad
	record records.Record
}

// findQuadRecordByID resolves the substrate record for id
// through the by_id index, WITHOUT the tombstone overlay: it
// answers whether a record is resolvable at the substrate
// level (PutQuad idempotence keys on this; the current-view
// reads apply the overlay on top). Found=false means no such
// quad (a clean miss, never an error). Undeclared namespaces
// fail closed via SeekRecordIndex with index.ErrNoSuchIndex.
func findQuadRecordByID(tx *gneiss.Tx, bucket, id string) (quadRecordCandidate, bool, error) {
	keys, errSeek := tx.SeekRecordIndex([]byte(bucket), []byte(IndexByID), []byte(id))
	if errSeek != nil {
		return quadRecordCandidate{}, false, errSeek
	}
	for key := range keys {
		rec, errGet := tx.GetRecord([]byte(bucket), append([]byte(nil), key...))
		if errGet != nil {
			return quadRecordCandidate{}, false, errGet
		}
		stored, errDecode := decodeQuadPayload(rec.Data)
		if errDecode != nil {
			return quadRecordCandidate{}, false, errDecode
		}
		if stored.ID == id {
			return quadRecordCandidate{stored: stored, record: rec}, true, nil
		}
	}
	return quadRecordCandidate{}, false, nil
}

// findQuadByID is findQuadRecordByID without the substrate
// record, for callers that only need the decoded quad.
func findQuadByID(tx *gneiss.Tx, bucket, id string) (StoredQuad, bool, error) {
	candidate, found, errFind := findQuadRecordByID(tx, bucket, id)
	if errFind != nil || !found {
		return StoredQuad{}, found, errFind
	}
	return candidate.stored, true, nil
}

// PutQuad stores quad in namespace in the SAME tx as its index
// rows, its history version, and — for object quads on first
// insert — its projected edge (edges.Put under
// EdgesNamespace(namespace): From/To are NodeKey endpoints,
// Type is the Predicate verbatim, Provenance is
// quad.Provenance.Origin; literal quads project no edge), and
// returns the quad identity (lowercase hex SHA-256 of the full
// canonical quad, S3). The put is idempotent: identity is
// computed over the canonical quad payload only (RecordedAt
// normalized to UTC), so re-putting the same quad returns the
// same ID, writes no second record or edge and no new history
// version, and preserves the first put's ingested_at.
// Distinct quads projecting the same (From, To, Type) share
// one edge — the last first-insert wins its Provenance and a
// re-put of an earlier quad rewrites nothing; the quad
// records remain canonical. Putting a quad that carries a
// tombstone (T4) resurrects it: the tombstone is cleared in
// the same tx, so the quad is live again (a fresh record — and
// fresh ingested_at — when the tombstoned record was deleted,
// the normal ReplaceContainerQuads path).
// Validation and projection happen only after the
// existing closed validation passes, so a rejected put writes
// no record, no edge, and no index rows. now is the store-side
// ingestion stamp (stored outside payload and identity, S5); a
// zero now uses the current UTC instant, and a non-zero now is
// normalized to UTC. Validation (empty Subject.ID, empty
// Predicate, exactly-one-of Object/Literal) runs before any read
// or write, so a rejected put leaves the store unchanged. Requires
// a write tx and a prior Register.
func PutQuad(tx *gneiss.Tx, namespace string, quad Quad, now time.Time) (string, error) {
	const op = "onto-put-quad"
	bucket, errValidate := ontoBucket(namespace)
	if errValidate != nil {
		return "", gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return "", gneiss.WrapE2(op, []byte(bucket), nil, ErrTxNotWritable)
	}
	if errValidate := validateQuad(quad); errValidate != nil {
		return "", gneiss.WrapE2(op, []byte(bucket), nil, errValidate)
	}
	if errValidate := validateQuadIndexKeys(quad); errValidate != nil {
		return "", gneiss.WrapE2(op, []byte(bucket), nil, errValidate)
	}
	canonicalJSON, errMarshal := json.Marshal(canonicalQuad(quad))
	if errMarshal != nil {
		return "", gneiss.WrapE2(op, []byte(bucket), nil, fmt.Errorf("%w: %v", ErrInvalidQuad, errMarshal))
	}
	id := quadIdentity(canonicalJSON)
	ingestedAt := now
	if ingestedAt.IsZero() {
		ingestedAt = time.Now().UTC()
	}
	ingestedAt = ingestedAt.UTC()
	_, found, errFind := findQuadByID(tx, bucket, id)
	if errFind != nil {
		return "", gneiss.WrapE2(op, []byte(bucket), []byte(id), errFind)
	}
	if !found {
		// First put wins: the record, its history version,
		// and (for object quads) its projected edge are
		// written once, here. A re-put of an existing ID
		// returns below without writing a record, an edge,
		// or any history version.
		payload, errEncode := encodeQuadPayload(id, canonicalJSON, ingestedAt)
		if errEncode != nil {
			return "", gneiss.WrapE2(op, []byte(bucket), []byte(id), errEncode)
		}
		stored, errCreate := tx.CreateRecord(bucket, payload, nil)
		if errCreate != nil {
			return "", gneiss.WrapE2(op, []byte(bucket), []byte(id), errCreate)
		}
		if _, errAppend := history.Append(tx, bucket, stored); errAppend != nil {
			return "", gneiss.WrapE2(op, []byte(bucket), []byte(id), errAppend)
		}
		if quad.Object != nil {
			// S4 edge projection, in the same tx as the
			// record write above; literal quads project no
			// edge.
			errEdge := edges.Put(tx, EdgesNamespace(namespace), edges.Edge{
				From:       NodeKey(quad.Subject),
				To:         NodeKey(*quad.Object),
				Type:       quad.Predicate,
				Provenance: quad.Provenance.Origin,
			})
			if errEdge != nil {
				return "", gneiss.WrapE2(op, []byte(bucket), []byte(id), errEdge)
			}
		}
	}
	// Resurrection: a live quad never carries a tombstone. On
	// the normal replace path the tombstoned record was already
	// deleted above, so this clears its tombstone row; for a
	// quad put while still resolvable it makes the current
	// view live again. No tombstone bucket (or row) → no write.
	if errClear := clearTombstone(tx, namespace, id); errClear != nil {
		return "", gneiss.WrapE2(op, []byte(bucket), []byte(id), errClear)
	}
	return id, nil
}

// GetQuad returns the stored quad for id — the CURRENT view:
// a tombstoned quad (T4) is a clean miss here even if its
// record were somehow still resolvable (tombstone overlay on
// top of the substrate index pruning). Found=false (with nil
// error) means no such quad: an empty or oversize id can never
// have been stored, so it is a clean miss after declaration is
// verified. Works in a read or write tx; the namespace must be
// Registered. Corrupt stored payloads fail closed with
// ErrCorruptQuad.
func GetQuad(tx *gneiss.Tx, namespace, id string) (StoredQuad, bool, error) {
	const op = "onto-get-quad"
	bucket, errValidate := ontoBucket(namespace)
	if errValidate != nil {
		return StoredQuad{}, false, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if id == "" || len(id) > gneiss.MaxKeySize {
		if _, declared := index.Lookup(bucket, IndexByID); !declared {
			return StoredQuad{}, false, gneiss.WrapE2(op, []byte(bucket), []byte(IndexByID), index.ErrNoSuchIndex)
		}
		return StoredQuad{}, false, nil
	}
	stored, found, errFind := findQuadByID(tx, bucket, id)
	if errFind != nil {
		return StoredQuad{}, false, gneiss.WrapE2(op, []byte(bucket), []byte(id), errFind)
	}
	if found {
		tombstoned, errTombstone := isTombstoned(tx, namespace, id)
		if errTombstone != nil {
			return StoredQuad{}, false, gneiss.WrapE2(op, []byte(bucket), []byte(id), errTombstone)
		}
		if tombstoned {
			return StoredQuad{}, false, nil
		}
	}
	return stored, found, nil
}

// seekQuads resolves one index seek to decoded quads sorted by
// ID ascending (deterministic; seek order never leaks into
// results). Unknown values yield an empty slice and nil error
// (a seek miss is a verdict, not a failure). Indexes are
// candidate generation: when keep is non-nil, a decoded quad
// must also satisfy it exactly, so an index value can never
// false-positive a seek. Corrupt stored payloads fail closed
// with ErrCorruptQuad rather than being silently skipped.
// Namespace shape is validated unconditionally, before the
// empty/oversize fast path. This is the CURRENT view: every
// seek is the T3 surface, so tombstoned quads (T4) are
// excluded — substrate pruning removes their index rows, and
// the tombstone overlay below excludes any tombstoned record
// that somehow remains resolvable.
func seekQuads(tx *gneiss.Tx, namespace, indexName, value string, keep func(Quad) bool) ([]StoredQuad, error) {
	candidates, errSeek := seekQuadCandidates(tx, namespace, indexName, value, keep)
	if errSeek != nil {
		return nil, errSeek
	}
	out := []StoredQuad{}
	for _, candidate := range candidates {
		out = append(out, candidate.stored)
	}
	return out, nil
}

// seekQuadCandidates is seekQuads retaining the substrate
// record per quad (ReplaceContainerQuads tombstones by exact
// record). Same validation, fast path, keep filter, tombstone
// overlay, and ID-ascending order as seekQuads.
func seekQuadCandidates(tx *gneiss.Tx, namespace, indexName, value string, keep func(Quad) bool) ([]quadRecordCandidate, error) {
	const op = "onto-seek-quads"
	bucket, errValidate := ontoBucket(namespace)
	if errValidate != nil {
		return nil, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if value == "" || len(value) > gneiss.MaxKeySize {
		// Empty/oversize values can never have been indexed,
		// so the honest verdict is an empty result — after
		// declaration is verified below.
		if _, declared := index.Lookup(bucket, indexName); !declared {
			return nil, gneiss.WrapE2(op, []byte(bucket), []byte(indexName), index.ErrNoSuchIndex)
		}
		return []quadRecordCandidate{}, nil
	}
	keys, errSeek := tx.SeekRecordIndex([]byte(bucket), []byte(indexName), []byte(value))
	if errSeek != nil {
		return nil, gneiss.WrapE2(op, []byte(bucket), []byte(indexName), errSeek)
	}
	out := []quadRecordCandidate{}
	for key := range keys {
		rec, errGet := tx.GetRecord([]byte(bucket), append([]byte(nil), key...))
		if errGet != nil {
			return nil, gneiss.WrapE2(op, []byte(bucket), []byte(indexName), errGet)
		}
		stored, errDecode := decodeQuadPayload(rec.Data)
		if errDecode != nil {
			return nil, gneiss.WrapE2(op, []byte(bucket), []byte(indexName), errDecode)
		}
		if keep != nil && !keep(stored.Quad) {
			continue
		}
		tombstoned, errTombstone := isTombstoned(tx, namespace, stored.ID)
		if errTombstone != nil {
			return nil, gneiss.WrapE2(op, []byte(bucket), []byte(indexName), errTombstone)
		}
		if tombstoned {
			continue
		}
		out = append(out, quadRecordCandidate{stored: stored, record: rec})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].stored.ID < out[j].stored.ID
	})
	return out, nil
}

// QuadsBySubject returns every stored quad whose subject
// endpoint is subject (NodeKey identity: Universe + ID; Kind
// and Label are ignored), sorted by ID ascending. Unknown
// subjects return an empty slice and nil error. Every Status
// is returned verbatim (S8). Works in a read or write tx; the
// namespace must be Registered.
func QuadsBySubject(tx *gneiss.Tx, namespace string, subject Node) ([]StoredQuad, error) {
	subjectKey := NodeKey(subject)
	return seekQuads(tx, namespace, IndexBySubject, subjectKey, func(quad Quad) bool {
		return NodeKey(quad.Subject) == subjectKey
	})
}

// QuadsByPredicate returns every stored quad whose Predicate
// matches predicate verbatim (opaque here, S8), sorted by ID
// ascending. Unknown predicates return an empty slice and nil
// error. Works in a read or write tx; the namespace must be
// Registered.
func QuadsByPredicate(tx *gneiss.Tx, namespace, predicate string) ([]StoredQuad, error) {
	return seekQuads(tx, namespace, IndexByPredicate, predicate, func(quad Quad) bool {
		return quad.Predicate == predicate
	})
}

// QuadsByObject returns every stored object quad whose object
// endpoint is object (NodeKey identity: Universe + ID).
// Literal quads never match. Sorted by ID ascending; unknown
// objects return an empty slice and nil error. Works in a read
// or write tx; the namespace must be Registered.
func QuadsByObject(tx *gneiss.Tx, namespace string, object Node) ([]StoredQuad, error) {
	objectKey := NodeKey(object)
	return seekQuads(tx, namespace, IndexByObject, objectKey, func(quad Quad) bool {
		return quad.Object != nil && NodeKey(*quad.Object) == objectKey
	})
}

// QuadsByLiteralValue returns every stored literal quad whose
// Predicate matches predicate verbatim and whose literal Value
// matches value exactly, across all datatype/unit variants
// (those ride in identity, never in this seek). Sorted by ID
// ascending; unknown pairs return an empty slice and nil
// error. Works in a read or write tx; the namespace must be
// Registered.
func QuadsByLiteralValue(tx *gneiss.Tx, namespace, predicate, value string) ([]StoredQuad, error) {
	return seekQuads(tx, namespace, IndexByLiteral, literalIndexKey(predicate, value), func(quad Quad) bool {
		return quad.Literal != nil && quad.Predicate == predicate && quad.Literal.Value == value
	})
}

// QuadsByTriple is the S3 SPO-collapse read view: every stored
// object quad whose subject endpoint (Universe + ID, via
// NodeKey), Predicate, and object endpoint (Universe + ID, via
// NodeKey) match — regardless of provenance, Kind/Label, or
// any other payload difference that gives such quads distinct
// identities (S3: the collapse is a view, never identity).
// Literal quads never match. Sorted by ID ascending. Works in
// a read or write tx; the namespace must be Registered.
func QuadsByTriple(tx *gneiss.Tx, namespace string, subject Node, predicate string, object Node) ([]StoredQuad, error) {
	matches, errSeek := QuadsBySubject(tx, namespace, subject)
	if errSeek != nil {
		return nil, errSeek
	}
	objectKey := NodeKey(object)
	out := []StoredQuad{}
	for _, stored := range matches {
		if stored.Quad.Predicate == predicate && stored.Quad.Object != nil && NodeKey(*stored.Quad.Object) == objectKey {
			out = append(out, stored)
		}
	}
	return out, nil
}
