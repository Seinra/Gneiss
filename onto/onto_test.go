package onto_test

// T2 (S3-S5): onto core — full-quad SHA-256 identity, idempotent
// Put/Get, ingested_at outside identity. Table-driven through the
// public onto surface; the index registry is process-global, so no
// t.Parallel and a unique namespace per test.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/onto"
)

func ontoOpenDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, errOpen := gneiss.Open(filepath.Join(t.TempDir(), "onto.db"), 0o600, nil)
	require.NoError(t, errOpen)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func ontoRegister(t *testing.T, namespace string) {
	t.Helper()
	onto.Register(namespace)
	t.Cleanup(func() { onto.Unregister(namespace) })
}

func ontoPutQuad(t *testing.T, db *gneiss.DB, namespace string, quad onto.Quad, now time.Time) string {
	t.Helper()
	var id string
	var errPut error
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		id, errPut = onto.PutQuad(tx, namespace, quad, now)
		return errPut
	}))
	return id
}

func ontoGetQuad(t *testing.T, db *gneiss.DB, namespace, id string) (onto.StoredQuad, bool) {
	t.Helper()
	var out onto.StoredQuad
	var found bool
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errGet error
		out, found, errGet = onto.GetQuad(tx, namespace, id)
		return errGet
	}))
	return out, found
}

func ontoQuadCount(t *testing.T, db *gneiss.DB, namespace string) int {
	t.Helper()
	count := 0
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket(onto.OntoBucketName(namespace))
		if bkt == nil {
			return nil
		}
		return bkt.ForEach(func(_, _ []byte) error { count++; return nil })
	}))
	return count
}

// ontoOracleID independently recomputes the expected identity: hex
// SHA-256 over canonical JSON (struct-field order, omitempty as
// tagged) with RecordedAt normalized to UTC. It must NOT call any
// package identity helper — this is the cross-check oracle.
func ontoOracleID(t *testing.T, quad onto.Quad) string {
	t.Helper()
	canonical := quad
	canonical.Provenance.RecordedAt = quad.Provenance.RecordedAt.UTC()
	raw, errMarshal := json.Marshal(canonical)
	require.NoError(t, errMarshal)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func ontoCloneQuad(quad onto.Quad) onto.Quad {
	clone := quad
	if quad.Object != nil {
		objectCopy := *quad.Object
		clone.Object = &objectCopy
	}
	if quad.Literal != nil {
		literalCopy := *quad.Literal
		clone.Literal = &literalCopy
	}
	return clone
}

// ontoStampedLiteralQuad is a wiki-style quad: literal object with a
// stamped (non-zero) RecordedAt.
func ontoStampedLiteralQuad() onto.Quad {
	return onto.Quad{
		Subject:   onto.Node{Universe: "wiki", ID: "wiki://alpha", Kind: "page", Label: "Alpha"},
		Predicate: "links",
		RawType:   "links",
		Governed:  false,
		Literal:   &onto.Literal{Value: "wiki://beta"},
		Graph:     "wiki",
		Provenance: onto.Provenance{
			Origin:     "extracted",
			RecordedAt: time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC),
		},
		Status: "current",
	}
}

// ontoZeroObjectQuad is a codebase-style quad: object endpoint with
// zero RecordedAt (zero = valid unknown, S5).
func ontoZeroObjectQuad() onto.Quad {
	return onto.Quad{
		Subject:   onto.Node{Universe: "codebase", ID: "code://pkg.Func", Kind: "function"},
		Predicate: "calls",
		RawType:   "calls",
		Governed:  true,
		Object:    &onto.Node{Universe: "codebase", ID: "code://pkg.Callee", Kind: "function", Label: "Callee"},
		Graph:     "codebase",
		Provenance: onto.Provenance{
			Origin: "parsed",
		},
		Status: "current",
	}
}

// ontoRequireQuadEqual asserts field-exact round-trip: every field
// equal, times equal as instants with zero-ness preserved.
func ontoRequireQuadEqual(t *testing.T, want, got onto.Quad) {
	t.Helper()
	require.Equal(t, want.Subject, got.Subject, "Subject")
	require.Equal(t, want.Predicate, got.Predicate, "Predicate")
	require.Equal(t, want.RawType, got.RawType, "RawType")
	require.Equal(t, want.Governed, got.Governed, "Governed")
	if want.Object == nil {
		require.Nil(t, got.Object, "Object")
	} else {
		require.NotNil(t, got.Object, "Object")
		require.Equal(t, *want.Object, *got.Object, "Object value")
	}
	if want.Literal == nil {
		require.Nil(t, got.Literal, "Literal")
	} else {
		require.NotNil(t, got.Literal, "Literal")
		require.Equal(t, *want.Literal, *got.Literal, "Literal value")
	}
	require.Equal(t, want.Graph, got.Graph, "Graph")
	wantProv := want.Provenance
	gotProv := got.Provenance
	require.Equal(t, wantProv.Origin, gotProv.Origin, "Provenance.Origin")
	require.Equal(t, wantProv.AssertingContainerID, gotProv.AssertingContainerID, "Provenance.AssertingContainerID")
	require.Equal(t, wantProv.AssertingPath, gotProv.AssertingPath, "Provenance.AssertingPath")
	require.Equal(t, wantProv.NodeKey, gotProv.NodeKey, "Provenance.NodeKey")
	require.Equal(t, wantProv.AssertedRowRef, gotProv.AssertedRowRef, "Provenance.AssertedRowRef")
	require.Equal(t, wantProv.AssertedBy, gotProv.AssertedBy, "Provenance.AssertedBy")
	require.Equal(t, wantProv.AssertedAt, gotProv.AssertedAt, "Provenance.AssertedAt")
	require.Equal(t, wantProv.AuditVerdict, gotProv.AuditVerdict, "Provenance.AuditVerdict")
	if wantProv.RecordedAt.IsZero() {
		require.True(t, gotProv.RecordedAt.IsZero(), "Provenance.RecordedAt zero preserved, got %v", gotProv.RecordedAt)
	} else {
		require.True(t, wantProv.RecordedAt.Equal(gotProv.RecordedAt),
			"Provenance.RecordedAt: want %v, got %v", wantProv.RecordedAt, gotProv.RecordedAt)
	}
	require.Equal(t, want.Temporal, got.Temporal, "Temporal")
	require.Equal(t, want.Status, got.Status, "Status")
}

func TestOntoIdentityOracleMatchesPutQuad(t *testing.T) {
	fixtures := []struct {
		name string
		quad onto.Quad
	}{
		{"stamped literal wiki-style", ontoStampedLiteralQuad()},
		{"zero object codebase-style", ontoZeroObjectQuad()},
	}
	for _, fixture := range fixtures {
		t.Run(fixture.name, func(t *testing.T) {
			db := ontoOpenDB(t)
			namespace := "ontooracle" + fixture.name[:4]
			ontoRegister(t, namespace)
			wantID := ontoOracleID(t, fixture.quad)
			gotID := ontoPutQuad(t, db, namespace, fixture.quad,
				time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC))
			require.Equal(t, wantID, gotID, "PutQuad ID must equal independent SHA-256 oracle")
		})
	}
}

func TestOntoIdentityMutationKills(t *testing.T) {
	stamped := ontoStampedLiteralQuad()
	zero := ontoZeroObjectQuad()
	mutations := []struct {
		name   string
		base   onto.Quad
		mutate func(onto.Quad) onto.Quad
	}{
		{
			name: "predicate",
			base: stamped,
			mutate: func(q onto.Quad) onto.Quad {
				c := ontoCloneQuad(q)
				c.Predicate = "defines"
				return c
			},
		},
		{
			name: "provenance origin",
			base: stamped,
			mutate: func(q onto.Quad) onto.Quad {
				c := ontoCloneQuad(q)
				c.Provenance.Origin = "asserted"
				return c
			},
		},
		{
			name: "recorded_at zero to stamped",
			base: zero,
			mutate: func(q onto.Quad) onto.Quad {
				c := ontoCloneQuad(q)
				c.Provenance.RecordedAt = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
				return c
			},
		},
		{
			name: "recorded_at stamp to different stamp",
			base: stamped,
			mutate: func(q onto.Quad) onto.Quad {
				c := ontoCloneQuad(q)
				c.Provenance.RecordedAt = time.Date(2027, 1, 2, 3, 4, 5, 123456789, time.UTC)
				return c
			},
		},
		{
			name: "literal datatype",
			base: stamped,
			mutate: func(q onto.Quad) onto.Quad {
				c := ontoCloneQuad(q)
				c.Literal.Datatype = "xsd:string"
				return c
			},
		},
		{
			name: "literal unit",
			base: stamped,
			mutate: func(q onto.Quad) onto.Quad {
				c := ontoCloneQuad(q)
				c.Literal.Unit = "km"
				return c
			},
		},
		{
			name: "object label",
			base: zero,
			mutate: func(q onto.Quad) onto.Quad {
				c := ontoCloneQuad(q)
				c.Object.Label = "Other Callee"
				return c
			},
		},
	}
	for _, mutation := range mutations {
		t.Run(mutation.name, func(t *testing.T) {
			db := ontoOpenDB(t)
			namespace := "ontomutate"
			ontoRegister(t, namespace)
			now := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
			baseID := ontoPutQuad(t, db, namespace, mutation.base, now)
			mutated := mutation.mutate(mutation.base)
			mutatedID := ontoPutQuad(t, db, namespace, mutated, now)
			require.NotEqual(t, baseID, mutatedID,
				"identity must change when %s changes", mutation.name)
			require.Equal(t, ontoOracleID(t, mutated), mutatedID,
				"mutated ID must match oracle")
			require.Equal(t, 2, ontoQuadCount(t, db, namespace),
				"base and mutated quads are distinct records")
		})
	}
}

func TestOntoIdempotenceAndRoundTrip(t *testing.T) {
	firstNow := time.Date(2026, 4, 1, 10, 30, 0, 987654321, time.UTC)
	secondNow := time.Date(2026, 4, 2, 10, 30, 0, 0, time.UTC)
	fixtures := []struct {
		name string
		quad onto.Quad
	}{
		{"stamped literal wiki-style", ontoStampedLiteralQuad()},
		{"zero object codebase-style", ontoZeroObjectQuad()},
	}
	for _, fixture := range fixtures {
		t.Run(fixture.name, func(t *testing.T) {
			db := ontoOpenDB(t)
			namespace := "ontoidem" + fixture.name[:4]
			ontoRegister(t, namespace)

			firstID := ontoPutQuad(t, db, namespace, fixture.quad, firstNow)
			secondID := ontoPutQuad(t, db, namespace, fixture.quad, secondNow)
			require.Equal(t, firstID, secondID, "re-put of same quad returns same ID")
			require.Equal(t, 1, ontoQuadCount(t, db, namespace), "idempotent put keeps one record")

			stored, found := ontoGetQuad(t, db, namespace, firstID)
			require.True(t, found, "GetQuad must find put quad")
			require.Equal(t, firstID, stored.ID, "StoredQuad.ID")
			require.True(t, firstNow.Equal(stored.IngestedAt),
				"ingested_at is first put time: want %v, got %v", firstNow, stored.IngestedAt)
			ontoRequireQuadEqual(t, fixture.quad, stored.Quad)

			_, found = ontoGetQuad(t, db, namespace, "0000000000000000000000000000000000000000000000000000000000000000")
			require.False(t, found, "unknown ID is a clean miss")
		})
	}
}

func TestOntoValidationRejectsAndLeavesStoreUnchanged(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "ontovalidate"
	ontoRegister(t, namespace)
	now := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)

	validID := ontoPutQuad(t, db, namespace, ontoStampedLiteralQuad(), now)
	require.Equal(t, 1, ontoQuadCount(t, db, namespace), "seed valid quad")

	invalidQuads := []struct {
		name string
		quad onto.Quad
	}{
		{
			name: "both object and literal",
			quad: func() onto.Quad {
				q := ontoStampedLiteralQuad()
				q.Object = &onto.Node{ID: "wiki://beta", Kind: "page"}
				return q
			}(),
		},
		{
			name: "neither object nor literal",
			quad: func() onto.Quad {
				q := ontoStampedLiteralQuad()
				q.Literal = nil
				return q
			}(),
		},
		{
			name: "empty subject id",
			quad: func() onto.Quad {
				q := ontoStampedLiteralQuad()
				q.Subject.ID = ""
				return q
			}(),
		},
		{
			name: "empty predicate",
			quad: func() onto.Quad {
				q := ontoStampedLiteralQuad()
				q.Predicate = ""
				return q
			}(),
		},
	}
	for _, invalid := range invalidQuads {
		t.Run(invalid.name, func(t *testing.T) {
			var errPut error
			require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
				_, errPut = onto.PutQuad(tx, namespace, invalid.quad, now)
				return nil
			}))
			require.Error(t, errPut, "invalid quad must be rejected")
			require.True(t, errors.Is(errPut, onto.ErrInvalidQuad),
				"error must wrap ErrInvalidQuad, got %v", errPut)
			require.Equal(t, 1, ontoQuadCount(t, db, namespace),
				"rejected put leaves store unchanged")
		})
	}

	// The seeded quad survives every rejected put intact.
	stored, found := ontoGetQuad(t, db, namespace, validID)
	require.True(t, found)
	ontoRequireQuadEqual(t, ontoStampedLiteralQuad(), stored.Quad)
}

func TestOntoPutQuadRequiresWritableTx(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "ontowritable"
	ontoRegister(t, namespace)
	now := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)

	var errPut error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errPut = onto.PutQuad(tx, namespace, ontoStampedLiteralQuad(), now)
		return nil
	}))
	require.Error(t, errPut, "PutQuad in a read tx must fail")
	require.True(t, errors.Is(errPut, onto.ErrTxNotWritable),
		"error must wrap ErrTxNotWritable, got %v", errPut)
	require.Equal(t, 0, ontoQuadCount(t, db, namespace), "rejected put wrote nothing")
}

// TestOntoUniverseMutationKillsIdentity pins that Subject.Universe
// enters identity: two quads differing ONLY in subject universe
// ("wiki" vs "codebase", Crystallize quad.go:94-95) must mint
// different IDs. Built from raw JSON so the test compiles against
// a Node without Universe and observes the collision there.
func TestOntoUniverseMutationKillsIdentity(t *testing.T) {
	baseJSON := `{"subject":{"universe":"wiki","id":"wiki://alpha","kind":"page","label":"Alpha"},"predicate":"links","raw_type":"links","governed":false,"literal":{"value":"wiki://beta"},"graph":"wiki","provenance":{"origin":"extracted","recorded_at":"2026-01-02T03:04:05.123456789Z"},"temporal":{},"status":"current"}`
	mutatedJSON := `{"subject":{"universe":"codebase","id":"wiki://alpha","kind":"page","label":"Alpha"},"predicate":"links","raw_type":"links","governed":false,"literal":{"value":"wiki://beta"},"graph":"wiki","provenance":{"origin":"extracted","recorded_at":"2026-01-02T03:04:05.123456789Z"},"temporal":{},"status":"current"}`
	var base, mutated onto.Quad
	require.NoError(t, json.Unmarshal([]byte(baseJSON), &base))
	require.NoError(t, json.Unmarshal([]byte(mutatedJSON), &mutated))

	db := ontoOpenDB(t)
	namespace := "ontouniverse"
	ontoRegister(t, namespace)
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	baseID := ontoPutQuad(t, db, namespace, base, now)
	mutatedID := ontoPutQuad(t, db, namespace, mutated, now)
	require.NotEqual(t, baseID, mutatedID,
		"quads differing only in Subject.Universe must have different IDs")
	require.Equal(t, ontoOracleID(t, mutated), mutatedID,
		"universe-mutated ID must match oracle")
	require.Equal(t, 2, ontoQuadCount(t, db, namespace),
		"universe variants are distinct records")

	stored, found := ontoGetQuad(t, db, namespace, mutatedID)
	require.True(t, found)
	require.Equal(t, mutated.Subject, stored.Quad.Subject,
		"Subject (incl. Universe) round-trips field-exact")
}

// TestOntoNodeUniversePresentWhenEmpty pins the JSON wire shape:
// universe carries no omitempty (Crystallize quad.go:114), so an
// empty Universe still marshals as "universe":"" — canonical
// bytes stay cross-implementation compatible (T5).
func TestOntoNodeUniversePresentWhenEmpty(t *testing.T) {
	raw, errMarshal := json.Marshal(onto.Node{ID: "wiki://alpha"})
	require.NoError(t, errMarshal)
	require.Contains(t, string(raw), `"universe":""`,
		"empty Universe must still marshal (no omitempty)")

	quadRaw, errMarshal := json.Marshal(ontoStampedLiteralQuad())
	require.NoError(t, errMarshal)
	require.Contains(t, string(quadRaw), `"subject":{"universe":"wiki"`,
		"subject universe is the first field, before id")

	var decoded onto.Node
	require.NoError(t, json.Unmarshal([]byte(`{"universe":"","id":"wiki://alpha"}`), &decoded))
	require.Equal(t, onto.Node{ID: "wiki://alpha"}, decoded)
}
