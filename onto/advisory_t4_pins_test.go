package onto_test

// Advisory pins (native review review-8a5058686a1e7645 on the
// T4 candidate): tombstone decode strictness (empty
// superseded_by, unknown fields, missing/mistyped fields,
// key disagreement — deleted-history and retained-payload
// identity mismatch fail closed), oversize container ids, the
// exact-fit container boundary, and the zero-now single
// instant pin. Corrupt rows are seeded directly into the
// tombstone/history buckets, mirroring verifier probe
// techniques. Helpers shared with replace_test.go /
// projections_test.go; no t.Parallel (process-global index
// registry).

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/onto"
	"github.com/Seinra/gneiss/v2/records"
)

// ontoAdvT4HistoricalResult runs GetQuadHistorical capturing
// all three results (the shared ontoT4Historical helper
// requires success).
func ontoAdvT4HistoricalResult(t *testing.T, db *gneiss.DB, namespace, id string) (onto.HistoricalQuad, bool, error) {
	t.Helper()
	var out onto.HistoricalQuad
	var found bool
	var errHistorical error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		out, found, errHistorical = onto.GetQuadHistorical(tx, namespace, id)
		return nil
	}))
	return out, found, errHistorical
}

// ontoAdvT4SeedAndRetire seeds one object quad in container
// cont-a and retires it via a legitimate replace, returning
// the quad and its ID with a valid tombstone row in place.
func ontoAdvT4SeedAndRetire(t *testing.T, db *gneiss.DB, namespace string) (onto.Quad, string) {
	t.Helper()
	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}
	quad := ontoT4ObjectQuad(subject, "links", object, "origin-a", "cont-a")
	quadID := ontoPutQuad(t, db, namespace, quad, ontoT4SeedNow)
	_, errReplace := ontoT4Replace(t, db, namespace, "cont-a", "cont-a2", nil, ontoT4ReplaceNow)
	require.NoError(t, errReplace)
	return quad, quadID
}

// ontoAdvT4RewriteTombstone decodes the live tombstone row for
// quadID via the records envelope, applies mutate to its
// fields, and writes the row back — the direct-seeding
// technique for corrupt-tombstone pins. Wire field names are
// pinned literally here (id, superseded_by, retired_at,
// record_id).
func ontoAdvT4RewriteTombstone(t *testing.T, db *gneiss.DB, namespace, quadID string, mutate func(fields map[string]any)) {
	t.Helper()
	var errRewrite error
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket(onto.TombstoneBucketName(namespace))
		if bkt == nil {
			errRewrite = errors.New("tombstone bucket missing for seeded quad")
			return nil
		}
		fields, errDecode := records.DecodePayload(bkt.Get([]byte(quadID)))
		if errDecode != nil {
			errRewrite = errDecode
			return nil
		}
		mutate(fields)
		payload, errEncode := records.EncodePayload(fields)
		if errEncode != nil {
			errRewrite = errEncode
			return nil
		}
		errRewrite = bkt.Put([]byte(quadID), payload)
		return nil
	}))
	require.NoError(t, errRewrite)
}

// Corrupt tombstone rows fail closed: empty or missing
// superseded_by, unknown fields, a mistyped retired_at, and a
// payload quad id disagreeing with the bucket key all return
// ErrCorruptTombstone with found=false (the empty/unknown
// cases are the decode-strictness RED pins of advisory item 1).
func TestOntoAdvT4CorruptTombstoneRowsFailClosed(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(fields map[string]any)
	}{
		{"empty superseded_by", func(fields map[string]any) { fields["superseded_by"] = "" }},
		{"unknown field", func(fields map[string]any) { fields["future_field"] = "x" }},
		{"missing superseded_by", func(fields map[string]any) { delete(fields, "superseded_by") }},
		{"missing retired_at", func(fields map[string]any) { delete(fields, "retired_at") }},
		{"retired_at mistyped as string", func(fields map[string]any) { fields["retired_at"] = "soon" }},
		{"quad_id disagrees with key", func(fields map[string]any) { fields["id"] = strings.Repeat("0", 64) }},
		{"empty record_id", func(fields map[string]any) { fields["record_id"] = "" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := ontoOpenDB(t)
			namespace := "t4advcorrupt"
			ontoRegister(t, namespace)

			_, quadID := ontoAdvT4SeedAndRetire(t, db, namespace)

			// Sanity: the legitimate tombstone resolves.
			_, foundBefore, errBefore := ontoAdvT4HistoricalResult(t, db, namespace, quadID)
			require.NoError(t, errBefore)
			require.True(t, foundBefore, "legitimate tombstone resolves before tampering")

			ontoAdvT4RewriteTombstone(t, db, namespace, quadID, tc.mutate)

			_, found, errHistorical := ontoAdvT4HistoricalResult(t, db, namespace, quadID)
			require.False(t, found, "corrupt tombstone must not report found")
			require.Error(t, errHistorical)
			require.True(t, errors.Is(errHistorical, onto.ErrCorruptTombstone),
				"corrupt tombstone must wrap ErrCorruptTombstone, got %v", errHistorical)
		})
	}
}

// ontoAdvT4TamperRetainedHistory rewrites the retained
// history version of quadID's record: mutate receives the
// decoded quad-payload fields (id, quad JSON bytes,
// ingested_at) and returns the replacement fields.
func ontoAdvT4TamperRetainedHistory(t *testing.T, db *gneiss.DB, namespace, quadID string, mutate func(fields map[string]any) map[string]any) {
	t.Helper()
	historyBucketName := history.HistoryBucketName(string(onto.OntoBucketName(namespace)))
	var errTamper error
	tampered := false
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket(historyBucketName)
		if bkt == nil {
			errTamper = errors.New("quad history bucket missing")
			return nil
		}
		return bkt.ForEach(func(key, value []byte) error {
			rec, errUnmarshal := records.Unmarshal(value)
			if errUnmarshal != nil {
				return errUnmarshal
			}
			fields, errDecode := records.DecodePayload(rec.Data)
			if errDecode != nil {
				return errDecode
			}
			if fields["id"] != quadID {
				return nil
			}
			payload, errEncode := records.EncodePayload(mutate(fields))
			if errEncode != nil {
				return errEncode
			}
			rec.Data = payload
			raw, errMarshal := records.Marshal(rec)
			if errMarshal != nil {
				return errMarshal
			}
			tampered = true
			return bkt.Put(append([]byte(nil), key...), raw)
		})
	}))
	require.NoError(t, errTamper)
	require.True(t, tampered, "a retained history version for the quad must exist to tamper")
}

// Retained-payload identity mismatch fails closed with
// ErrCorruptTombstone: (a) a consistently re-encoded payload
// whose id/quad belong to a different quad, and (b) a naive
// quad-JSON tamper whose recomputed identity no longer
// matches the stored payload id.
func TestOntoAdvT4RetainedPayloadIdentityMismatch(t *testing.T) {
	t.Run("consistent payload of a different quad", func(t *testing.T) {
		db := ontoOpenDB(t)
		namespace := "t4advretain"
		ontoRegister(t, namespace)

		quad, quadID := ontoAdvT4SeedAndRetire(t, db, namespace)

		tamperedQuad := ontoCloneQuad(quad)
		tamperedQuad.Status = "tampered"
		canonical := tamperedQuad
		canonical.Provenance.RecordedAt = tamperedQuad.Provenance.RecordedAt.UTC()
		tamperedJSON, errMarshal := json.Marshal(canonical)
		require.NoError(t, errMarshal)
		tamperedID := ontoOracleID(t, tamperedQuad)
		require.NotEqual(t, quadID, tamperedID, "tampered quad must mint a different identity")

		ontoAdvT4TamperRetainedHistory(t, db, namespace, quadID, func(fields map[string]any) map[string]any {
			fields["id"] = tamperedID
			fields["quad"] = tamperedJSON
			return fields
		})

		_, found, errHistorical := ontoAdvT4HistoricalResult(t, db, namespace, quadID)
		require.False(t, found)
		require.Error(t, errHistorical)
		require.True(t, errors.Is(errHistorical, onto.ErrCorruptTombstone),
			"retained payload of another quad must wrap ErrCorruptTombstone, got %v", errHistorical)
	})

	t.Run("naive quad JSON tamper breaks recomputed identity", func(t *testing.T) {
		db := ontoOpenDB(t)
		namespace := "t4advnaive"
		ontoRegister(t, namespace)

		_, quadID := ontoAdvT4SeedAndRetire(t, db, namespace)

		ontoAdvT4TamperRetainedHistory(t, db, namespace, quadID, func(fields map[string]any) map[string]any {
			quadJSON, isBytes := fields["quad"].([]byte)
			require.True(t, isBytes, "stored quad field must be bytes")
			fields["quad"] = bytes.ReplaceAll(quadJSON, []byte(`"current"`), []byte(`"tampered"`))
			return fields
		})

		_, found, errHistorical := ontoAdvT4HistoricalResult(t, db, namespace, quadID)
		require.False(t, found)
		require.Error(t, errHistorical)
		require.True(t, errors.Is(errHistorical, onto.ErrCorruptTombstone),
			"tampered retained payload must wrap ErrCorruptTombstone, got %v", errHistorical)
		require.True(t, errors.Is(errHistorical, onto.ErrCorruptQuad),
			"tampered retained payload must also wrap ErrCorruptQuad, got %v", errHistorical)
	})
}

// Oversize container ids refuse typed (ErrFieldTooLarge) with
// the store unchanged: old id, new id, and an incoming quad's
// AssertingContainerID each over MaxKeySize.
func TestOntoAdvT4OversizeContainerIDsRefused(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "t4advover"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}
	seedQuad := ontoT4ObjectQuad(subject, "links", object, "origin-a", "cont-a")
	seedID := ontoPutQuad(t, db, namespace, seedQuad, ontoT4SeedNow)

	baseline := ontoT4StoreCounts(t, db, namespace)
	oversize := strings.Repeat("c", gneiss.MaxKeySize+1)
	validIncoming := ontoT4LiteralQuad(subject, "title", "Alpha", "cont-a2")
	oversizeIncoming := ontoT4LiteralQuad(subject, "title", "Alpha", oversize)

	cases := []struct {
		name           string
		oldContainerID string
		newContainerID string
		quads          []onto.Quad
	}{
		{"old container over limit", oversize, "cont-a2", []onto.Quad{validIncoming}},
		{"new container over limit", "cont-a", oversize, []onto.Quad{validIncoming}},
		{"incoming quad container over limit", "cont-a", "cont-a2", []onto.Quad{oversizeIncoming}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, errReplace := ontoT4Replace(t, db, namespace, tc.oldContainerID, tc.newContainerID, tc.quads, ontoT4ReplaceNow)
			require.Error(t, errReplace)
			require.True(t, errors.Is(errReplace, onto.ErrFieldTooLarge),
				"oversize container must wrap ErrFieldTooLarge, got %v", errReplace)
			require.Equal(t, baseline, ontoT4StoreCounts(t, db, namespace),
				"oversize-container replace leaves the store unchanged")
		})
	}

	_, found := ontoGetQuad(t, db, namespace, seedID)
	require.True(t, found, "seeded quad stays live after oversize refusals")
}

// Exact-fit boundary: container ids of exactly MaxKeySize are
// accepted on every side — as the seeded quad's container, as
// the old argument, as the new argument, and as an incoming
// quad's AssertingContainerID (mirrors the T3 exact-fit NodeKey
// case; the refusal is strict-greater only).
func TestOntoAdvT4ExactFitContainerBoundary(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "t4advbound"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	oldExact := strings.Repeat("o", gneiss.MaxKeySize)
	newExact := strings.Repeat("n", gneiss.MaxKeySize)
	require.Len(t, oldExact, gneiss.MaxKeySize)
	require.Len(t, newExact, gneiss.MaxKeySize)

	seedQuad := ontoT4LiteralQuad(subject, "title", "Alpha", oldExact)
	seedID := ontoPutQuad(t, db, namespace, seedQuad, ontoT4SeedNow)

	incomingQuad := ontoT4LiteralQuad(subject, "title", "Beta", newExact)
	result, errReplace := ontoT4Replace(t, db, namespace, oldExact, newExact,
		[]onto.Quad{incomingQuad}, ontoT4ReplaceNow)
	require.NoError(t, errReplace, "exact-fit container ids must be accepted")
	require.Equal(t, newExact, result.SupersededBy)
	require.Equal(t, []string{seedID}, result.TombstonedIDs)
	require.Equal(t, []string{ontoOracleID(t, incomingQuad)}, result.StoredIDs)

	_, foundSeed := ontoGetQuad(t, db, namespace, seedID)
	require.False(t, foundSeed, "exact-fit old container quad is tombstoned")
	storedIncoming, foundIncoming := ontoGetQuad(t, db, namespace, ontoOracleID(t, incomingQuad))
	require.True(t, foundIncoming, "exact-fit incoming quad is stored live")
	ontoRequireQuadEqual(t, incomingQuad, storedIncoming.Quad)

	hist, foundHist := ontoT4Historical(t, db, namespace, seedID)
	require.True(t, foundHist)
	require.Equal(t, newExact, hist.SupersededBy,
		"superseded_by records the exact-fit new container argument verbatim")
}

// Zero-now pin: a zero now captures ONE current instant used
// as both the tombstones' retired_at and the new quads'
// ingested_at — both non-zero and equal.
func TestOntoAdvT4ZeroNowSingleInstant(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "t4advzero"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}
	q1 := ontoT4ObjectQuad(subject, "links", object, "origin-a", "cont-a")
	q1ID := ontoPutQuad(t, db, namespace, q1, ontoT4SeedNow)
	q2 := ontoT4LiteralQuad(subject, "title", "Alpha", "cont-a")
	q2ID := ontoPutQuad(t, db, namespace, q2, ontoT4SeedNow)
	q3 := ontoT4LiteralQuad(subject, "title", "Beta", "cont-a2")
	q3ID := ontoOracleID(t, q3)

	_, errReplace := ontoT4Replace(t, db, namespace, "cont-a", "cont-a2",
		[]onto.Quad{q3}, time.Time{})
	require.NoError(t, errReplace)

	storedQ3, foundQ3 := ontoGetQuad(t, db, namespace, q3ID)
	require.True(t, foundQ3)
	require.False(t, storedQ3.IngestedAt.IsZero(), "zero-now replace stamps a non-zero ingested_at")

	for name, retiredID := range map[string]string{"object quad": q1ID, "literal quad": q2ID} {
		hist, foundHist := ontoT4Historical(t, db, namespace, retiredID)
		require.True(t, foundHist, "%s historical", name)
		require.False(t, hist.RetiredAt.IsZero(), "%s retired_at must be non-zero under zero now", name)
		require.True(t, hist.RetiredAt.Equal(storedQ3.IngestedAt),
			"%s retired_at (%v) must equal the new quad ingested_at (%v): one captured instant",
			name, hist.RetiredAt, storedQ3.IngestedAt)
	}
}
