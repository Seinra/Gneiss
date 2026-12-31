package onto

// T4 (S6, S4, S5, S8): atomic container replacement with
// tombstones and the current/historical views.
//
// A tombstone is STORE-LEVEL state in the namespace's tombstone
// bucket (TombstoneBucketName): {quad id, superseded_by,
// retired_at, substrate record id}. It never rewrites the quad
// payload (identity is over the payload, S5) and the payload
// Status is opaque producer data tombstoning never touches
// (S8). Tombstoning deletes the live record (tx.DeleteRecord —
// the wiki DeletePage precedent): the substrate prunes its
// index rows and history retains the last live version with NO
// new version appended, so the retained history version is the
// historical payload source. The tombstone stores the substrate
// record ULID because history is keyed by that ULID, not by
// quad identity; GetQuadHistorical resolves the payload through
// history.Latest, mirroring the wiki precedent — no separate
// payload copy is kept.
//
// Views: GetQuad and every seek are the CURRENT view —
// tombstoned quads are invisible (substrate pruning plus a
// tombstone overlay, so even a somehow-resolvable tombstoned
// record misses). GetQuadHistorical returns live quads with
// live semantics and tombstoned quads with their retained
// payload field-exact plus the tombstone metadata. A quad put
// again after tombstoning resurrects (tombstone cleared by
// PutQuad): its historical view is live again, and a later
// tombstone of the same payload records fresh metadata for the
// new incarnation. First tombstone wins within one live
// incarnation: an already-tombstoned quad is not in the live
// set, so no later replace rewrites its retired_at /
// superseded_by.

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/edges"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/records"
)

var (
	// ErrEmptyContainerID refuses a container replacement with
	// an empty old or new container id: an empty old id would
	// match nothing by construction (empty-container quads
	// index nothing) and an empty new id cannot supersede.
	// Rejected replaces write nothing.
	ErrEmptyContainerID = errors.New("onto: empty container id")
	// ErrCorruptTombstone fails closed on a tombstone row that
	// does not decode to the closed shape, disagrees with its
	// key, or whose retained history payload is missing or
	// belongs to another quad.
	ErrCorruptTombstone = errors.New("onto: corrupt tombstone")
)

// Tombstone payload field names in the canonical-CBOR tombstone
// rows. The quad id rides under fieldID (shared with the quad
// payload envelope) and is verified against the bucket key.
const (
	fieldSupersededBy = "superseded_by"
	fieldRetiredAt    = "retired_at"
	fieldRecordID     = "record_id"
)

// ReplaceResult reports one ReplaceContainerQuads outcome. Both
// ID slices are sorted ascending and non-nil (possibly empty).
type ReplaceResult struct {
	// SupersededBy is the new container id every tombstone
	// from this replace records (may equal the old id on an
	// in-place edit).
	SupersededBy string
	// TombstonedIDs are the live quads of the old container
	// tombstoned by this replace, sorted ascending. A quad
	// tombstoned here and resurrected by the new set appears
	// in both slices.
	TombstonedIDs []string
	// StoredIDs are the distinct identities stored from the
	// new set (duplicates within the set dedupe to one),
	// sorted ascending.
	StoredIDs []string
}

// HistoricalQuad is one quad in the historical view: the full
// payload field-exact as last live, its identity, and its
// store-side ingested_at. A never-tombstoned live quad reports
// zero RetiredAt and empty SupersededBy.
type HistoricalQuad struct {
	Quad         Quad
	ID           string
	IngestedAt   time.Time
	RetiredAt    time.Time
	SupersededBy string
}

// tombstoneRecord is the decoded tombstone row: store-level
// retirement metadata for one quad identity.
type tombstoneRecord struct {
	quadID       string
	supersededBy string
	retiredAt    time.Time
	recordID     string
}

// TombstoneBucketName derives the tombstone bucket for a
// namespace: namespace + "_ontotomb". The derivation is
// injective against OntoBucketName (<ns>_onto) and
// EdgesNamespace (namespace + "_ontoedges") because the three
// endings differ (the wiki argument); ontoBucket refuses
// namespaces whose derivations would alias substrate buckets.
func TombstoneBucketName(namespace string) []byte {
	return []byte(namespace + ontoTombstonesSuffix)
}

// containerIndexExtractor indexes AssertingContainerID
// verbatim; quads with an empty AssertingContainerID index
// nothing and are never replaced (T4).
func containerIndexExtractor(rec records.Record) ([]string, error) {
	stored, errDecode := decodeQuadPayload(rec.Data)
	if errDecode != nil {
		return nil, errDecode
	}
	return quadIndexValueOrNil(stored.Quad.Provenance.AssertingContainerID), nil
}

// encodeTombstone renders one tombstone row as canonical CBOR.
func encodeTombstone(tombstone tombstoneRecord) ([]byte, error) {
	return records.EncodePayload(map[string]any{
		fieldID:           tombstone.quadID,
		fieldSupersededBy: tombstone.supersededBy,
		fieldRetiredAt:    tombstone.retiredAt.UTC().UnixNano(),
		fieldRecordID:     tombstone.recordID,
	})
}

// decodeTombstone inverts encodeTombstone fail-closed (the
// decodeQuadPayload discipline): unknown envelope keys are
// rejected explicitly, and mistyped, missing, empty-after-
// type-check, or key-disagreeing fields fail with
// ErrCorruptTombstone.
func decodeTombstone(quadID string, raw []byte) (tombstoneRecord, error) {
	fields, errDecode := records.DecodePayload(raw)
	if errDecode != nil {
		return tombstoneRecord{}, fmt.Errorf("%w: %v", ErrCorruptTombstone, errDecode)
	}
	knownFields := map[string]bool{
		fieldID:           true,
		fieldSupersededBy: true,
		fieldRetiredAt:    true,
		fieldRecordID:     true,
	}
	for fieldName := range fields {
		if !knownFields[fieldName] {
			return tombstoneRecord{}, fmt.Errorf("%w: unknown field %q", ErrCorruptTombstone, fieldName)
		}
	}
	idValue, idPresent := fields[fieldID]
	if !idPresent {
		return tombstoneRecord{}, fmt.Errorf("%w: missing %s", ErrCorruptTombstone, fieldID)
	}
	storedQuadID, isString := idValue.(string)
	if !isString {
		return tombstoneRecord{}, fmt.Errorf("%w: field %q is not a string", ErrCorruptTombstone, fieldID)
	}
	if storedQuadID != quadID {
		return tombstoneRecord{}, fmt.Errorf("%w: tombstone id %q disagrees with key %q", ErrCorruptTombstone, storedQuadID, quadID)
	}
	supersededValue, supersededPresent := fields[fieldSupersededBy]
	if !supersededPresent {
		return tombstoneRecord{}, fmt.Errorf("%w: missing %s", ErrCorruptTombstone, fieldSupersededBy)
	}
	supersededBy, isString := supersededValue.(string)
	if !isString || supersededBy == "" {
		return tombstoneRecord{}, fmt.Errorf("%w: field %q is not a non-empty string", ErrCorruptTombstone, fieldSupersededBy)
	}
	retiredValue, retiredPresent := fields[fieldRetiredAt]
	if !retiredPresent {
		return tombstoneRecord{}, fmt.Errorf("%w: missing %s", ErrCorruptTombstone, fieldRetiredAt)
	}
	retiredNanos, errRetired := payloadInt64Field(retiredValue, fieldRetiredAt)
	if errRetired != nil {
		return tombstoneRecord{}, fmt.Errorf("%w: %v", ErrCorruptTombstone, errRetired)
	}
	recordValue, recordPresent := fields[fieldRecordID]
	if !recordPresent {
		return tombstoneRecord{}, fmt.Errorf("%w: missing %s", ErrCorruptTombstone, fieldRecordID)
	}
	recordID, isString := recordValue.(string)
	if !isString || recordID == "" {
		return tombstoneRecord{}, fmt.Errorf("%w: field %q is not a non-empty string", ErrCorruptTombstone, fieldRecordID)
	}
	return tombstoneRecord{
		quadID:       quadID,
		supersededBy: supersededBy,
		retiredAt:    time.Unix(0, retiredNanos).UTC(),
		recordID:     recordID,
	}, nil
}

// loadTombstone reads the tombstone row for quadID, if any. A
// namespace with no tombstone bucket yet simply has none.
func loadTombstone(tx *gneiss.Tx, namespace, quadID string) (tombstoneRecord, bool, error) {
	bucket := tx.Bucket(TombstoneBucketName(namespace))
	if bucket == nil {
		return tombstoneRecord{}, false, nil
	}
	raw := bucket.Get([]byte(quadID))
	if raw == nil {
		return tombstoneRecord{}, false, nil
	}
	tombstone, errDecode := decodeTombstone(quadID, raw)
	if errDecode != nil {
		return tombstoneRecord{}, false, errDecode
	}
	return tombstone, true, nil
}

// isTombstoned reports whether quadID carries a tombstone row
// (the current-view overlay predicate).
func isTombstoned(tx *gneiss.Tx, namespace, quadID string) (bool, error) {
	_, found, errLoad := loadTombstone(tx, namespace, quadID)
	return found, errLoad
}

// putTombstoneIfAbsent writes tombstone's row unless one already
// exists for its quad: the first tombstone of a live
// incarnation wins and is never rewritten. Returns whether a
// row already existed. Caller guarantees a writable tx.
func putTombstoneIfAbsent(tx *gneiss.Tx, namespace string, tombstone tombstoneRecord) (bool, error) {
	_, exists, errLoad := loadTombstone(tx, namespace, tombstone.quadID)
	if errLoad != nil || exists {
		return exists, errLoad
	}
	payload, errEncode := encodeTombstone(tombstone)
	if errEncode != nil {
		return false, errEncode
	}
	bucket, errCreate := tx.CreateBucketIfNotExists(TombstoneBucketName(namespace))
	if errCreate != nil {
		return false, errCreate
	}
	if errPut := bucket.Put([]byte(tombstone.quadID), payload); errPut != nil {
		return false, errPut
	}
	return false, nil
}

// clearTombstone removes quadID's tombstone row (resurrection
// via PutQuad). No bucket or no row is a no-op with no write.
// Caller guarantees a writable tx.
func clearTombstone(tx *gneiss.Tx, namespace, quadID string) error {
	bucket := tx.Bucket(TombstoneBucketName(namespace))
	if bucket == nil || bucket.Get([]byte(quadID)) == nil {
		return nil
	}
	return bucket.Delete([]byte(quadID))
}

// edgeTriple is one projected-edge identity (From, To, Type)
// plus representative endpoint nodes for the live-triple
// lookup. As a struct map key it is injective by construction
// (no separator encoding, Ban #42).
type edgeTriple struct {
	from     string
	to       string
	edgeType string
	subject  Node
	object   Node
}

func tripleOfQuad(quad Quad) (edgeTriple, bool) {
	if quad.Object == nil {
		return edgeTriple{}, false
	}
	return edgeTriple{
		from:     NodeKey(quad.Subject),
		to:       NodeKey(*quad.Object),
		edgeType: quad.Predicate,
		subject:  quad.Subject,
		object:   *quad.Object,
	}, true
}

// ReplaceContainerQuads atomically replaces the live quads
// asserted by oldContainerID with quads in namespace, in the
// SAME tx: every live quad whose
// Provenance.AssertingContainerID equals oldContainerID is
// tombstoned ({superseded_by: newContainerID,
// retired_at: now}, payload and Status untouched — tombstones
// are store-level, S5/S8) and its live record deleted
// (substrate prunes index rows; history retains the last live
// version, no new version appended — the wiki precedent, S6),
// then the new quads are stored through the PutQuad path
// (identical-to-tombstoned quads resurrect under the same ID
// with fresh ingested_at; duplicates within the new set
// dedupe). newContainerID == oldContainerID is an allowed
// in-place edit. Finally, for every triple touched by a
// tombstoned or new object quad, the projected edge is
// re-synced: edges.Put with the Origin of the first
// still-live quad of that triple by ID, or edges.Delete when
// none remains (literal quads never touch edges).
//
// Collapsed-edge rule (differs from PutQuad): PutQuad's
// projection is last-first-insert-wins, but after a replace a
// surviving triple's edge Provenance is the Origin of the
// FIRST live quad of that triple by ID (deterministic,
// independent of insert order); the sync skips its edges.Put
// when the projected edge already carries that Origin, so an
// unchanged provenance appends no edges-history version.
//
// superseded_by records the newContainerID ARGUMENT verbatim,
// even when incoming payloads assert a different container in
// their own Provenance: payloads are stored as given (S8) and
// are never rewritten to match the argument.
//
// VALIDATE FIRST: namespace shape, writable tx, both container
// ids (ErrEmptyContainerID when empty), and every incoming
// quad (validateQuad + validateQuadIndexKeys, plus canonical
// marshal) are all checked — and the live tombstone set
// resolved — before ANY tombstone, record, index, or edge
// mutation. A validation failure therefore leaves the store
// byte-unchanged; a later substrate failure propagates wrapped
// and the caller must return it from its Update closure to
// roll the whole replace back. A zero now stamps one captured
// current UTC instant as both retired_at and the new quads'
// ingested_at; a non-zero now is normalized to UTC. Requires a
// prior Register.
func ReplaceContainerQuads(tx *gneiss.Tx, namespace, oldContainerID, newContainerID string, quads []Quad, now time.Time) (ReplaceResult, error) {
	const op = "onto-replace-container-quads"
	bucket, errValidate := ontoBucket(namespace)
	if errValidate != nil {
		return ReplaceResult{}, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), nil, ErrTxNotWritable)
	}
	if oldContainerID == "" {
		return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), nil, fmt.Errorf("%w: old container id is empty", ErrEmptyContainerID))
	}
	if newContainerID == "" {
		return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), nil, fmt.Errorf("%w: new container id is empty", ErrEmptyContainerID))
	}
	if len(oldContainerID) > gneiss.MaxKeySize || len(newContainerID) > gneiss.MaxKeySize {
		return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), nil,
			fmt.Errorf("%w: container id exceeds %d bytes", ErrFieldTooLarge, gneiss.MaxKeySize))
	}
	// Validate every incoming quad (and its canonical marshal)
	// before any mutation, so a rejected replace writes
	// nothing — same closed validation PutQuad applies.
	for _, quad := range quads {
		if errValidate := validateQuad(quad); errValidate != nil {
			return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), nil, errValidate)
		}
		if errValidate := validateQuadIndexKeys(quad); errValidate != nil {
			return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), nil, errValidate)
		}
		if _, errMarshal := json.Marshal(canonicalQuad(quad)); errMarshal != nil {
			return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), nil, fmt.Errorf("%w: %v", ErrInvalidQuad, errMarshal))
		}
	}

	effectiveNow := now
	if effectiveNow.IsZero() {
		effectiveNow = time.Now().UTC()
	}
	effectiveNow = effectiveNow.UTC()

	// Resolve the live tombstone set BEFORE any write (the
	// by_container seek also fails closed on an undeclared
	// namespace). seekQuadCandidates already applies the
	// tombstone overlay, so already-tombstoned quads — whose
	// first tombstone wins — are never in this set.
	liveSet, errSeek := seekQuadCandidates(tx, namespace, IndexByContainer, oldContainerID, func(quad Quad) bool {
		return quad.Provenance.AssertingContainerID == oldContainerID
	})
	if errSeek != nil {
		return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), nil, errSeek)
	}

	// Every triple a tombstoned or new object quad touches
	// gets its edge re-synced after the writes below.
	touchedTriples := map[edgeTriple]struct{}{}
	for _, candidate := range liveSet {
		if triple, isObject := tripleOfQuad(candidate.stored.Quad); isObject {
			touchedTriples[triple] = struct{}{}
		}
	}
	for _, quad := range quads {
		if triple, isObject := tripleOfQuad(quad); isObject {
			touchedTriples[triple] = struct{}{}
		}
	}

	// Tombstone + delete each live quad of the old container
	// (liveSet is ID-ascending; no new history version is
	// appended — the last live version is retained).
	tombstonedIDs := []string{}
	for _, candidate := range liveSet {
		existed, errPut := putTombstoneIfAbsent(tx, namespace, tombstoneRecord{
			quadID:       candidate.stored.ID,
			supersededBy: newContainerID,
			retiredAt:    effectiveNow,
			recordID:     candidate.record.ID.String(),
		})
		if errPut != nil {
			return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), []byte(candidate.stored.ID), errPut)
		}
		if existed {
			// Unreachable via the live overlay above; kept as
			// the first-tombstone-wins guard so a racing row
			// is never rewritten or re-deleted here.
			continue
		}
		if errDelete := tx.DeleteRecord([]byte(bucket), candidate.record.Key()); errDelete != nil {
			return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), []byte(candidate.stored.ID), errDelete)
		}
		tombstonedIDs = append(tombstonedIDs, candidate.stored.ID)
	}
	sort.Strings(tombstonedIDs)

	// Store the new quads through the existing PutQuad path in
	// the same tx: resurrections mint a fresh record (and
	// PutQuad clears their tombstone), duplicates dedupe.
	storedIDSet := map[string]struct{}{}
	for _, quad := range quads {
		storedID, errPut := PutQuad(tx, namespace, quad, effectiveNow)
		if errPut != nil {
			return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), nil, errPut)
		}
		storedIDSet[storedID] = struct{}{}
	}
	storedIDs := []string{}
	for storedID := range storedIDSet {
		storedIDs = append(storedIDs, storedID)
	}
	sort.Strings(storedIDs)

	// Edge-projection sync over every touched triple, in
	// deterministic (from, to, type) order: the edge survives
	// with the first live quad's Origin by ID, or is deleted
	// when no live quad of the triple remains.
	orderedTriples := make([]edgeTriple, 0, len(touchedTriples))
	for triple := range touchedTriples {
		orderedTriples = append(orderedTriples, triple)
	}
	sort.Slice(orderedTriples, func(i, j int) bool {
		if orderedTriples[i].from != orderedTriples[j].from {
			return orderedTriples[i].from < orderedTriples[j].from
		}
		if orderedTriples[i].to != orderedTriples[j].to {
			return orderedTriples[i].to < orderedTriples[j].to
		}
		return orderedTriples[i].edgeType < orderedTriples[j].edgeType
	})
	edgesNamespace := EdgesNamespace(namespace)
	for _, triple := range orderedTriples {
		liveQuads, errTriple := QuadsByTriple(tx, namespace, triple.subject, triple.edgeType, triple.object)
		if errTriple != nil {
			return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), []byte(triple.edgeType), errTriple)
		}
		if len(liveQuads) > 0 {
			survivorOrigin := liveQuads[0].Quad.Provenance.Origin
			// WA-1 no-churn skip: when the projected edge
			// already exists with the survivor's Origin (the
			// common case for triples this same call just
			// stored via PutQuad, or whose assertor set did
			// not change the first-by-ID survivor), re-putting
			// it would only append a redundant edges-history
			// version. Read the current edge first and skip.
			projectedEdges, errOut := edges.Out(tx, edgesNamespace, triple.from)
			if errOut != nil {
				return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), []byte(triple.edgeType), errOut)
			}
			alreadyProjected := false
			for _, projectedEdge := range projectedEdges {
				if projectedEdge.To == triple.to && projectedEdge.Type == triple.edgeType && projectedEdge.Provenance == survivorOrigin {
					alreadyProjected = true
					break
				}
			}
			if !alreadyProjected {
				errEdge := edges.Put(tx, edgesNamespace, edges.Edge{
					From:       triple.from,
					To:         triple.to,
					Type:       triple.edgeType,
					Provenance: survivorOrigin,
				})
				if errEdge != nil {
					return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), []byte(triple.edgeType), errEdge)
				}
			}
		} else if errEdge := edges.Delete(tx, edgesNamespace, triple.from, triple.to, triple.edgeType); errEdge != nil {
			return ReplaceResult{}, gneiss.WrapE2(op, []byte(bucket), []byte(triple.edgeType), errEdge)
		}
	}

	return ReplaceResult{
		SupersededBy:  newContainerID,
		TombstonedIDs: tombstonedIDs,
		StoredIDs:     storedIDs,
	}, nil
}

// GetQuadHistorical returns quad id in the HISTORICAL view:
// a live quad with live semantics (zero RetiredAt, empty
// SupersededBy), or a tombstoned quad with its full payload
// field-exact from the retained last-live history version and
// RetiredAt/SupersededBy from its tombstone. Unknown ids are a
// clean miss (found=false, nil error) — an empty or oversize
// id can never have been stored, after declaration is verified.
// Works in a read or write tx; the namespace must be
// Registered. A tombstone whose retained history version is
// missing, corrupt, or belongs to another quad fails closed
// with ErrCorruptTombstone (a corrupt retained payload also
// wraps ErrCorruptQuad); corrupt live payloads fail closed
// with ErrCorruptQuad.
//
// Limitation (accepted): a HistoricalQuad carries a SINGLE
// retirement interval. If a quad is resurrected and retired
// again, the new tombstone overwrites the old metadata — the
// first retired_at/superseded_by interval is lost from this
// view. The substrate history versions remain the full audit
// trail across incarnations.
func GetQuadHistorical(tx *gneiss.Tx, namespace, id string) (HistoricalQuad, bool, error) {
	const op = "onto-get-quad-historical"
	bucket, errValidate := ontoBucket(namespace)
	if errValidate != nil {
		return HistoricalQuad{}, false, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	// The namespace must be Registered for every historical
	// read — including the tombstone path, whose plain-bucket
	// rows would otherwise resolve without any declaration.
	if _, declared := index.Lookup(bucket, IndexByID); !declared {
		return HistoricalQuad{}, false, gneiss.WrapE2(op, []byte(bucket), []byte(IndexByID), index.ErrNoSuchIndex)
	}
	if id == "" || len(id) > gneiss.MaxKeySize {
		return HistoricalQuad{}, false, nil
	}
	tombstone, tombstoned, errLoad := loadTombstone(tx, namespace, id)
	if errLoad != nil {
		return HistoricalQuad{}, false, gneiss.WrapE2(op, []byte(bucket), []byte(id), errLoad)
	}
	if tombstoned {
		retained, _, errLatest := history.Latest(tx, bucket, tombstone.recordID)
		if errLatest != nil {
			return HistoricalQuad{}, false, gneiss.WrapE2(op, []byte(bucket), []byte(id),
				fmt.Errorf("%w: retained payload history for %s: %v", ErrCorruptTombstone, id, errLatest))
		}
		stored, errDecode := decodeQuadPayload(retained.Data)
		if errDecode != nil {
			// A retained payload that does not decode in the
			// tombstone path is corrupt tombstone resolution:
			// wrap ErrCorruptTombstone while preserving the
			// ErrCorruptQuad chain from the payload decode.
			return HistoricalQuad{}, false, gneiss.WrapE2(op, []byte(bucket), []byte(id),
				fmt.Errorf("%w: retained payload: %w", ErrCorruptTombstone, errDecode))
		}
		if stored.ID != id {
			return HistoricalQuad{}, false, gneiss.WrapE2(op, []byte(bucket), []byte(id),
				fmt.Errorf("%w: retained payload belongs to %q, want %q", ErrCorruptTombstone, stored.ID, id))
		}
		return HistoricalQuad{
			Quad:         stored.Quad,
			ID:           id,
			IngestedAt:   stored.IngestedAt,
			RetiredAt:    tombstone.retiredAt,
			SupersededBy: tombstone.supersededBy,
		}, true, nil
	}
	stored, found, errFind := findQuadByID(tx, bucket, id)
	if errFind != nil {
		return HistoricalQuad{}, false, gneiss.WrapE2(op, []byte(bucket), []byte(id), errFind)
	}
	if !found {
		return HistoricalQuad{}, false, nil
	}
	return HistoricalQuad{
		Quad:       stored.Quad,
		ID:         id,
		IngestedAt: stored.IngestedAt,
	}, true, nil
}
