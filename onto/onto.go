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
// Storage layout: each namespace owns one record bucket derived
// from the namespace (OntoBucketName: <ns>_onto). A namespace whose
// derived bucket starts with _history_/_manifest_ would alias a
// history or manifest bucket of another namespace, so it is
// refused fail-closed (typed error in operations, panic in
// Register), mirroring wiki. Index definitions are process memory
// and must be re-declared after every restart: Register per
// process, before any Put or Get.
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
// orphan: follow-up T3/T5 (greenfield package; first production caller lands with projections/replace or Crystallize fixture adoption)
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
	"strings"
	"time"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/records"
)

// IndexByID indexes quad records by their identity hex (payload id).
const IndexByID = "by_id"

// ontoBucketSuffix separates the quad-record bucket a namespace
// owns from the namespace itself.
const ontoBucketSuffix = "_onto"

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
	// ErrFieldTooLarge refuses namespace-derived bucket names over
	// the engine key limit before anything is read or written.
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

// ontoBucket validates the namespace shape and derives the bucket
// name, mirroring wiki.namespaceBuckets: the namespace itself may
// not name substrate-owned buckets, the derived name must fit the
// engine key limit, and it may not start with
// _history_/_manifest_. Validation runs before any read or write.
func ontoBucket(namespace string) (string, error) {
	switch namespace {
	case "":
		return "", ErrEmptyNamespace
	case index.RootBucket, records.SchemaBucketName:
		return "", fmt.Errorf("%w: %s", ErrReservedNamespace, namespace)
	}
	bucket := string(OntoBucketName(namespace))
	if len(bucket) > gneiss.MaxKeySize {
		return "", fmt.Errorf("%w: namespace bucket name exceeds %d bytes", ErrFieldTooLarge, gneiss.MaxKeySize)
	}
	if strings.HasPrefix(bucket, historyBucketPrefix) || strings.HasPrefix(bucket, manifestBucketPrefix) {
		return "", fmt.Errorf("%w: %s derives reserved bucket %s", ErrReservedNamespace, namespace, bucket)
	}
	return bucket, nil
}

// Register declares the by_id index on the onto bucket for
// namespace. Re-declaration replaces (the normal restart path:
// definitions are process memory). It panics on programmer error —
// empty, reserved, or oversized namespace — mirroring
// wiki.Register.
func Register(namespace string) {
	bucket, errValidate := ontoBucket(namespace)
	if errValidate != nil {
		panic(fmt.Sprintf("onto: Register: %v", errValidate))
	}
	index.Define(index.Definition{Name: IndexByID, Bucket: bucket, Unique: false, Extract: quadIndexExtractor})
}

// Unregister drops every index declaration for namespace, if
// present.
func Unregister(namespace string) {
	index.Undefine(string(OntoBucketName(namespace)), IndexByID)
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

// findQuadByID resolves the live record for id through the by_id
// index. Found=false means no such quad (a clean miss, never an
// error). Undeclared namespaces fail closed via SeekRecordIndex
// with index.ErrNoSuchIndex.
func findQuadByID(tx *gneiss.Tx, bucket, id string) (StoredQuad, bool, error) {
	keys, errSeek := tx.SeekRecordIndex([]byte(bucket), []byte(IndexByID), []byte(id))
	if errSeek != nil {
		return StoredQuad{}, false, errSeek
	}
	for key := range keys {
		rec, errGet := tx.GetRecord([]byte(bucket), append([]byte(nil), key...))
		if errGet != nil {
			return StoredQuad{}, false, errGet
		}
		stored, errDecode := decodeQuadPayload(rec.Data)
		if errDecode != nil {
			return StoredQuad{}, false, errDecode
		}
		if stored.ID == id {
			return stored, true, nil
		}
	}
	return StoredQuad{}, false, nil
}

// PutQuad stores quad in namespace in the SAME tx as its index
// rows and its history version, and returns the quad identity
// (lowercase hex SHA-256 of the full canonical quad, S3). The put
// is idempotent: identity is computed over the canonical quad
// payload only (RecordedAt normalized to UTC), so re-putting the
// same quad returns the same ID, writes no second record, and
// preserves the first put's ingested_at. now is the store-side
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
	existing, found, errFind := findQuadByID(tx, bucket, id)
	if errFind != nil {
		return "", gneiss.WrapE2(op, []byte(bucket), []byte(id), errFind)
	}
	if found {
		_ = existing // first put wins: original ingested_at preserved
		return id, nil
	}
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
	return id, nil
}

// GetQuad returns the stored quad for id. Found=false (with nil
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
	return stored, found, nil
}
