package onto_test

// Durable verifier probes (correction round 2, GO-con-warnings on
// 4a1a8b5): JSON golden mirror, full-field mutation sweep, UTC
// dual-spelling, re-put history, corrupt payloads, and strict
// unknown-field decode. Helpers are shared with onto_test.go;
// no t.Parallel (process-global index registry).

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/onto"
	"github.com/Seinra/gneiss/v2/records"
)

func ontoProbeHistoryCount(t *testing.T, db *gneiss.DB, namespace string) int {
	t.Helper()
	count := 0
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket(history.HistoryBucketName(string(onto.OntoBucketName(namespace))))
		if bkt == nil {
			return nil
		}
		return bkt.ForEach(func(_, _ []byte) error { count++; return nil })
	}))
	return count
}

func ontoProbeGetQuadErr(t *testing.T, db *gneiss.DB, namespace, id string) (onto.StoredQuad, bool, error) {
	t.Helper()
	var out onto.StoredQuad
	var found bool
	var errGet error
	_ = db.View(func(tx *gneiss.Tx) error {
		out, found, errGet = onto.GetQuad(tx, namespace, id)
		return nil
	})
	return out, found, errGet
}

// ontoProbeSeedPayload writes one record directly (bypassing
// PutQuad) and returns the seed error, so corrupt-payload probes
// can observe failure at seed (index extractor) or at get.
func ontoProbeSeedPayload(t *testing.T, db *gneiss.DB, namespace string, payload []byte) error {
	t.Helper()
	var errSeed error
	_ = db.Update(func(tx *gneiss.Tx) error {
		_, errSeed = tx.CreateRecord(string(onto.OntoBucketName(namespace)), payload, nil)
		return nil
	})
	return errSeed
}

func ontoProbeEncodePayload(t *testing.T, fields map[string]any) []byte {
	t.Helper()
	payload, errEncode := records.EncodePayload(fields)
	require.NoError(t, errEncode)
	return payload
}

// ontoProbeSeedParts returns the stored id and canonical quad JSON
// bytes for a fixture quad (fixtures are already UTC-normalized).
func ontoProbeSeedParts(t *testing.T, quad onto.Quad) (string, []byte) {
	t.Helper()
	raw, errMarshal := json.Marshal(quad)
	require.NoError(t, errMarshal)
	return ontoOracleID(t, quad), raw
}

var ontoProbeIngestedNanos = time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC).UnixNano()

// ontoFullObjectQuad has every field set (object variant).
func ontoFullObjectQuad() onto.Quad {
	return onto.Quad{
		Subject:   onto.Node{Universe: "asserted", ID: "tsv://row-7", Kind: "claim", Label: "Claim 7"},
		Predicate: "member_of",
		RawType:   "contains",
		Governed:  true,
		Object:    &onto.Node{Universe: "asserted", ID: "code://pkg.Type", Kind: "type", Label: "Type"},
		Graph:     "asserted",
		Provenance: onto.Provenance{
			Origin:               "asserted",
			AssertingContainerID: "cont-1",
			AssertingPath:        "wiki/alpha.md",
			NodeKey:              "code://pkg.Func",
			AssertedRowRef:       "row-7",
			AssertedBy:           "sean",
			AssertedAt:           "2026-01-01",
			AuditVerdict:         "ok",
			RecordedAt:           time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC),
		},
		Temporal: onto.Temporal{ValidFrom: "2026-01-01", ValidTo: "2026-12-31"},
		Status:   "current",
	}
}

// ontoFullLiteralQuad has every field set (literal variant).
func ontoFullLiteralQuad() onto.Quad {
	quad := ontoFullObjectQuad()
	quad.Object = nil
	quad.Literal = &onto.Literal{Value: "3.5", Datatype: "xsd:decimal", Unit: "km"}
	return quad
}

// Probe 1: JSON golden mirror — byte-exact marshal against
// hand-derived Crystallize tag/field-order expectations, and the
// PutQuad ID equals SHA-256 of those exact golden bytes.
func TestOntoProbeJSONGoldenMirror(t *testing.T) {
	fixtures := []struct {
		name string
		quad onto.Quad
		want string
	}{
		{
			name: "stamped literal",
			quad: ontoStampedLiteralQuad(),
			want: `{"subject":{"universe":"wiki","id":"wiki://alpha","kind":"page","label":"Alpha"},"predicate":"links","raw_type":"links","governed":false,"literal":{"value":"wiki://beta"},"graph":"wiki","provenance":{"origin":"extracted","recorded_at":"2026-01-02T03:04:05.123456789Z"},"temporal":{},"status":"current"}`,
		},
		{
			name: "zero object",
			quad: ontoZeroObjectQuad(),
			want: `{"subject":{"universe":"codebase","id":"code://pkg.Func","kind":"function"},"predicate":"calls","raw_type":"calls","governed":true,"object":{"universe":"codebase","id":"code://pkg.Callee","kind":"function","label":"Callee"},"graph":"codebase","provenance":{"origin":"parsed","recorded_at":"0001-01-01T00:00:00Z"},"temporal":{},"status":"current"}`,
		},
		{
			name: "full quad",
			quad: ontoFullObjectQuad(),
			want: `{"subject":{"universe":"asserted","id":"tsv://row-7","kind":"claim","label":"Claim 7"},"predicate":"member_of","raw_type":"contains","governed":true,"object":{"universe":"asserted","id":"code://pkg.Type","kind":"type","label":"Type"},"graph":"asserted","provenance":{"origin":"asserted","asserting_container_id":"cont-1","asserting_path":"wiki/alpha.md","node_key":"code://pkg.Func","asserted_row_ref":"row-7","asserted_by":"sean","asserted_at":"2026-01-01","audit_verdict":"ok","recorded_at":"2026-03-04T05:06:07Z"},"temporal":{"valid_from":"2026-01-01","valid_until":"2026-12-31"},"status":"current"}`,
		},
	}
	for _, fixture := range fixtures {
		t.Run(fixture.name, func(t *testing.T) {
			raw, errMarshal := json.Marshal(fixture.quad)
			require.NoError(t, errMarshal)
			require.Equal(t, fixture.want, string(raw), "byte-exact golden JSON")

			goldenSum := sha256.Sum256([]byte(fixture.want))
			goldenID := hex.EncodeToString(goldenSum[:])

			db := ontoOpenDB(t)
			namespace := "ontogolden"
			ontoRegister(t, namespace)
			gotID := ontoPutQuad(t, db, namespace, fixture.quad,
				time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC))
			require.Equal(t, goldenID, gotID, "ID is SHA-256 of the golden bytes")
		})
	}
}

// Probe 2: full-field mutation sweep — all 27 leaf fields. Every
// single-field mutation must change the ID and match the
// independent test-side oracle.
func TestOntoProbeFullFieldMutationSweep(t *testing.T) {
	objectBase := ontoFullObjectQuad()
	literalBase := ontoFullLiteralQuad()
	mutations := []struct {
		name   string
		base   onto.Quad
		mutate func(onto.Quad) onto.Quad
	}{
		{"subject universe", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Subject.Universe = "wiki"; return c }},
		{"subject id", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Subject.ID = "tsv://row-8"; return c }},
		{"subject kind", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Subject.Kind = "page"; return c }},
		{"subject label", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Subject.Label = "Claim 8"; return c }},
		{"object universe", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Object.Universe = "codebase"; return c }},
		{"object id", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Object.ID = "code://pkg.Other"; return c }},
		{"object kind", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Object.Kind = "interface"; return c }},
		{"object label", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Object.Label = "Other"; return c }},
		{"predicate", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Predicate = "defines"; return c }},
		{"raw_type", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.RawType = "defines"; return c }},
		{"governed", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Governed = false; return c }},
		{"graph", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Graph = "wiki"; return c }},
		{"status", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Status = "superseded"; return c }},
		{"provenance origin", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Provenance.Origin = "extracted"; return c }},
		{"provenance asserting_container_id", objectBase, func(q onto.Quad) onto.Quad {
			c := ontoCloneQuad(q)
			c.Provenance.AssertingContainerID = "cont-2"
			return c
		}},
		{"provenance asserting_path", objectBase, func(q onto.Quad) onto.Quad {
			c := ontoCloneQuad(q)
			c.Provenance.AssertingPath = "wiki/beta.md"
			return c
		}},
		{"provenance node_key", objectBase, func(q onto.Quad) onto.Quad {
			c := ontoCloneQuad(q)
			c.Provenance.NodeKey = "code://pkg.Other"
			return c
		}},
		{"provenance asserted_row_ref", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Provenance.AssertedRowRef = "row-8"; return c }},
		{"provenance asserted_by", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Provenance.AssertedBy = "alex"; return c }},
		{"provenance asserted_at", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Provenance.AssertedAt = "2026-01-02"; return c }},
		{"provenance audit_verdict", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Provenance.AuditVerdict = "fail"; return c }},
		{"provenance recorded_at", objectBase, func(q onto.Quad) onto.Quad {
			c := ontoCloneQuad(q)
			c.Provenance.RecordedAt = time.Date(2026, 3, 4, 5, 6, 8, 0, time.UTC)
			return c
		}},
		{"temporal valid_from", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Temporal.ValidFrom = "2026-01-02"; return c }},
		{"temporal valid_until", objectBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Temporal.ValidTo = "2027-01-01"; return c }},
		{"literal value", literalBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Literal.Value = "3.6"; return c }},
		{"literal datatype", literalBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Literal.Datatype = "xsd:string"; return c }},
		{"literal unit", literalBase, func(q onto.Quad) onto.Quad { c := ontoCloneQuad(q); c.Literal.Unit = "m"; return c }},
	}
	require.Len(t, mutations, 27, "sweep covers all 27 leaf fields")
	for _, mutation := range mutations {
		t.Run(mutation.name, func(t *testing.T) {
			db := ontoOpenDB(t)
			namespace := "ontosweep"
			ontoRegister(t, namespace)
			now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
			baseID := ontoPutQuad(t, db, namespace, mutation.base, now)
			mutated := mutation.mutate(mutation.base)
			mutatedID := ontoPutQuad(t, db, namespace, mutated, now)
			require.NotEqual(t, baseID, mutatedID, "%s must enter identity", mutation.name)
			require.Equal(t, ontoOracleID(t, mutated), mutatedID, "%s ID must match oracle", mutation.name)
			require.Equal(t, 2, ontoQuadCount(t, db, namespace))
		})
	}
}

// Probe 3: UTC dual-spelling — the same RecordedAt instant spelled
// +02:00 and UTC is one quad (one ID, one record, stored UTC);
// a zero `now` stamps ingested_at with the current instant.
func TestOntoProbeUTCDualSpellingAndZeroNow(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "ontoutc"
	ontoRegister(t, namespace)

	plusTwo := ontoCloneQuad(ontoStampedLiteralQuad())
	plusTwo.Provenance.RecordedAt = time.Date(2026, 1, 2, 5, 4, 5, 123456789, time.FixedZone("+02", 2*60*60))
	utcSpelling := ontoCloneQuad(ontoStampedLiteralQuad())
	utcSpelling.Provenance.RecordedAt = time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)
	require.True(t, plusTwo.Provenance.RecordedAt.Equal(utcSpelling.Provenance.RecordedAt), "same instant")

	firstID := ontoPutQuad(t, db, namespace, plusTwo, time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC))
	secondID := ontoPutQuad(t, db, namespace, utcSpelling, time.Date(2026, 6, 2, 0, 0, 0, 0, time.UTC))
	require.Equal(t, firstID, secondID, "dual UTC spellings are one identity")
	require.Equal(t, 1, ontoQuadCount(t, db, namespace))

	stored, found := ontoGetQuad(t, db, namespace, firstID)
	require.True(t, found)
	require.True(t, stored.Quad.Provenance.RecordedAt.Equal(utcSpelling.Provenance.RecordedAt),
		"instant preserved, got %v", stored.Quad.Provenance.RecordedAt)
	require.True(t, stored.Quad.Provenance.RecordedAt.Location() == time.UTC,
		"stored RecordedAt location is UTC, got %v", stored.Quad.Provenance.RecordedAt.Location())

	zeroNowDB := ontoOpenDB(t)
	zeroNS := "ontozero"
	ontoRegister(t, zeroNS)
	before := time.Now().UTC()
	zeroID := ontoPutQuad(t, zeroNowDB, zeroNS, ontoStampedLiteralQuad(), time.Time{})
	after := time.Now().UTC()
	storedZero, found := ontoGetQuad(t, zeroNowDB, zeroNS, zeroID)
	require.True(t, found)
	require.False(t, storedZero.IngestedAt.IsZero(), "zero now stamps ingested_at")
	require.False(t, storedZero.IngestedAt.Before(before), "ingested_at >= test start")
	require.False(t, storedZero.IngestedAt.After(after), "ingested_at <= test end")
}

// Probe 4: re-put history — repeated puts of the same quad keep
// exactly one history version.
func TestOntoProbeRePutHistoryCount(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "ontohistory"
	ontoRegister(t, namespace)
	quad := ontoStampedLiteralQuad()
	var id string
	for day := 1; day <= 3; day++ {
		gotID := ontoPutQuad(t, db, namespace, quad,
			time.Date(2026, 6, day, 0, 0, 0, 0, time.UTC))
		if id == "" {
			id = gotID
		}
		require.Equal(t, id, gotID)
	}
	require.Equal(t, 1, ontoQuadCount(t, db, namespace), "one live record")
	require.Equal(t, 1, ontoProbeHistoryCount(t, db, namespace),
		"re-puts append no new history version")
}

// Probe 5: corrupt seeded payloads fail closed with
// ErrCorruptQuad (at seed/extraction or at get); an
// ingested_at-only tamper still succeeds under the same ID
// (negative pin); an extra CBOR envelope key is tolerated.
func TestOntoProbeCorruptPayloads(t *testing.T) {
	cases := []struct {
		name    string
		build   func(t *testing.T, id string, quadJSON []byte) (map[string]any, string)
		wantErr bool
	}{
		{
			name: "tampered quad byte",
			build: func(t *testing.T, id string, quadJSON []byte) (map[string]any, string) {
				t.Helper()
				tampered := bytes.Replace(quadJSON, []byte(`"predicate":"links"`), []byte(`"predicate":"xinks"`), 1)
				require.NotEqual(t, string(quadJSON), string(tampered))
				return map[string]any{"id": id, "quad": tampered, "ingested_at": ontoProbeIngestedNanos}, id
			},
			wantErr: true,
		},
		{
			name: "tampered id",
			build: func(t *testing.T, id string, quadJSON []byte) (map[string]any, string) {
				t.Helper()
				fakeID := "0000000000000000000000000000000000000000000000000000000000000000"
				return map[string]any{"id": fakeID, "quad": quadJSON, "ingested_at": ontoProbeIngestedNanos}, fakeID
			},
			wantErr: true,
		},
		{
			name: "missing id",
			build: func(t *testing.T, id string, quadJSON []byte) (map[string]any, string) {
				t.Helper()
				return map[string]any{"quad": quadJSON, "ingested_at": ontoProbeIngestedNanos}, id
			},
			wantErr: true,
		},
		{
			name: "missing quad",
			build: func(t *testing.T, id string, quadJSON []byte) (map[string]any, string) {
				t.Helper()
				return map[string]any{"id": id, "ingested_at": ontoProbeIngestedNanos}, id
			},
			wantErr: true,
		},
		{
			name: "missing ingested_at",
			build: func(t *testing.T, id string, quadJSON []byte) (map[string]any, string) {
				t.Helper()
				return map[string]any{"id": id, "quad": quadJSON}, id
			},
			wantErr: true,
		},
		{
			name: "non-int ingested_at",
			build: func(t *testing.T, id string, quadJSON []byte) (map[string]any, string) {
				t.Helper()
				return map[string]any{"id": id, "quad": quadJSON, "ingested_at": "soon"}, id
			},
			wantErr: true,
		},
		{
			name: "ingested_at-only tamper tolerated",
			build: func(t *testing.T, id string, quadJSON []byte) (map[string]any, string) {
				t.Helper()
				return map[string]any{
					"id": id, "quad": quadJSON,
					"ingested_at": ontoProbeIngestedNanos + int64(time.Hour),
				}, id
			},
			wantErr: false,
		},
		{
			name: "extra CBOR envelope key tolerated",
			build: func(t *testing.T, id string, quadJSON []byte) (map[string]any, string) {
				t.Helper()
				return map[string]any{
					"id": id, "quad": quadJSON, "ingested_at": ontoProbeIngestedNanos,
					"future_key": "x",
				}, id
			},
			wantErr: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := ontoOpenDB(t)
			namespace := "ontocorrupt"
			ontoRegister(t, namespace)
			wantID, quadJSON := ontoProbeSeedParts(t, ontoStampedLiteralQuad())
			fields, getID := tc.build(t, wantID, quadJSON)
			payload := ontoProbeEncodePayload(t, fields)
			seedErr := ontoProbeSeedPayload(t, db, namespace, payload)
			if tc.wantErr {
				if seedErr != nil {
					require.ErrorIs(t, seedErr, onto.ErrCorruptQuad, "seed must fail closed")
					return
				}
				_, _, getErr := ontoProbeGetQuadErr(t, db, namespace, getID)
				require.Error(t, getErr, "get must fail closed")
				require.ErrorIs(t, getErr, onto.ErrCorruptQuad)
				return
			}
			require.NoError(t, seedErr, "seed must succeed")
			stored, found, getErr := ontoProbeGetQuadErr(t, db, namespace, getID)
			require.NoError(t, getErr)
			require.True(t, found)
			require.Equal(t, wantID, stored.ID)
			if tc.name == "ingested_at-only tamper tolerated" {
				wantIngested := time.Unix(0, ontoProbeIngestedNanos+int64(time.Hour)).UTC()
				require.True(t, wantIngested.Equal(stored.IngestedAt),
					"tampered ingested_at surfaces verbatim: want %v got %v", wantIngested, stored.IngestedAt)
			}
			if tc.name == "extra CBOR envelope key tolerated" {
				ontoRequireQuadEqual(t, ontoStampedLiteralQuad(), stored.Quad)
			}
		})
	}
}

// Probe 6: seeded unknown quad JSON field — strict decode must
// fail closed with ErrCorruptQuad (at seed/extraction or at get),
// never silently drop the field.
func TestOntoProbeSeededUnknownFieldRejected(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "ontounknown"
	ontoRegister(t, namespace)
	wantID, quadJSON := ontoProbeSeedParts(t, ontoStampedLiteralQuad())
	unknownJSON := bytes.Replace(quadJSON, []byte("{"), []byte(`{"future_field":"x",`), 1)
	require.NotEqual(t, string(quadJSON), string(unknownJSON))

	payload := ontoProbeEncodePayload(t, map[string]any{
		"id": wantID, "quad": unknownJSON, "ingested_at": ontoProbeIngestedNanos,
	})
	seedErr := ontoProbeSeedPayload(t, db, namespace, payload)
	if seedErr != nil {
		require.ErrorIs(t, seedErr, onto.ErrCorruptQuad, "seed must fail closed on unknown field")
		return
	}
	_, found, getErr := ontoProbeGetQuadErr(t, db, namespace, wantID)
	require.True(t, found == false || getErr != nil, "unknown field must not be silently accepted")
	require.Error(t, getErr, "get must fail closed on unknown field")
	require.ErrorIs(t, getErr, onto.ErrCorruptQuad)
}
