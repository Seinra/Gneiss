package codegraph_test

// T4 RED (S2, S6): CodeGraph edge instantiation + traversal /
// blast-radius over the substrate. Behavior tests at the public
// codegraph boundary: fixture graphs built through the T3 Put
// APIs (nodes, file provenance) and the new edge API, blast-radius
// expected sets derived BY HAND in each test (independent oracle —
// never recomputed through the traversal under test).
//
// The index registry is process-global: no t.Parallel anywhere in
// this file, a unique namespace per test, cleanup unregisters
// (cgRegister helper in codegraph_test.go).

import (
	"errors"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/codegraph"
	"github.com/Seinra/gneiss/v2/edges"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/records"
)

func cgPutEdge(t *testing.T, db *gneiss.DB, namespace string, edge codegraph.Edge) {
	t.Helper()
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return codegraph.PutEdge(tx, namespace, edge)
	}))
}

func cgOutEdges(t *testing.T, db *gneiss.DB, namespace, nodeID string) []codegraph.Edge {
	t.Helper()
	var out []codegraph.Edge
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = codegraph.OutEdges(tx, namespace, nodeID)
		return errSeek
	}))
	return out
}

func cgInEdges(t *testing.T, db *gneiss.DB, namespace, nodeID string) []codegraph.Edge {
	t.Helper()
	var out []codegraph.Edge
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = codegraph.InEdges(tx, namespace, nodeID)
		return errSeek
	}))
	return out
}

func cgBlastRadius(t *testing.T, db *gneiss.DB, namespace, nodeID string) []string {
	t.Helper()
	var out []string
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errWalk error
		out, errWalk = codegraph.BlastRadius(tx, namespace, nodeID)
		return errWalk
	}))
	return out
}

// cgSortedIDs returns a copy of ids in the documented blast-radius
// canonical order (stable-ID lexicographic). Test-side only: the
// membership of every expected set below is hand-derived; sorting
// is the documented output order, not traversal logic.
func cgSortedIDs(ids ...string) []string {
	out := append([]string(nil), ids...)
	sort.Strings(out)
	return out
}

// cgEdgesCanonicallySorted reports whether edges are in the edges
// canonical order (From, To, Type, Provenance) — the documented
// seek order of the substrate primitive.
func cgEdgesCanonicallySorted(edgesList []codegraph.Edge) bool {
	for i := 1; i < len(edgesList); i++ {
		prev, cur := edgesList[i-1], edgesList[i]
		less := prev.From < cur.From ||
			(prev.From == cur.From && prev.To < cur.To) ||
			(prev.From == cur.From && prev.To == cur.To && prev.Type < cur.Type) ||
			(prev.From == cur.From && prev.To == cur.To && prev.Type == cur.Type && prev.Provenance < cur.Provenance)
		equal := prev == cur
		if !less && !equal {
			return false
		}
	}
	return true
}

type cgFixtureIDs struct {
	modA, modB, modTest               string
	fnAlpha, fnBeta, fnGamma, fnDelta string
	fnAlphaTest                       string
}

// cgBuildFixtureGraph instantiates the hand-built mini graph in ONE
// transaction (files + nodes via the T3 Put APIs, edges via the new
// API) and captures the in-tx blast radius of fnAlpha:
//
//	pkg/a.go (modA) ──contains──▶ Alpha ──calls──▶ Gamma ──calls──▶ Alpha (cycle)
//	                  ├─contains─▶ Beta ──calls──▶ Alpha
//	                  ├─imports──▶ modB ──contains─▶ Gamma, Delta
//	                  └─tested_by─▶ modTest ──contains─▶ TestAlpha ──calls─▶ Alpha
//
// Module nodes mirror the consumer shape (kind module, Name = file
// base sans extension, QualPath = dir, line 0). tested_by is
// heuristic (consumer synthesizes it); the rest is parsed.
func cgBuildFixtureGraph(t *testing.T, db *gneiss.DB, namespace string) (cgFixtureIDs, []string) {
	t.Helper()
	modA := codegraph.Node{Kind: "module", Name: "a", QualPath: "pkg", File: "pkg/a.go", StartLine: 0, EndLine: 0, Language: "golang"}
	modB := codegraph.Node{Kind: "module", Name: "b", QualPath: "pkg", File: "pkg/b.go", StartLine: 0, EndLine: 0, Language: "golang"}
	modTest := codegraph.Node{Kind: "module", Name: "a_test", QualPath: "pkg", File: "pkg/a_test.go", StartLine: 0, EndLine: 0, Language: "golang"}
	alpha := codegraph.Node{Kind: "function", Name: "Alpha", QualPath: "pkg", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"}
	beta := codegraph.Node{Kind: "function", Name: "Beta", QualPath: "pkg", File: "pkg/a.go", StartLine: 30, EndLine: 40, Language: "golang"}
	gamma := codegraph.Node{Kind: "function", Name: "Gamma", QualPath: "pkg", File: "pkg/b.go", StartLine: 10, EndLine: 20, Language: "golang"}
	delta := codegraph.Node{Kind: "function", Name: "Delta", QualPath: "pkg", File: "pkg/b.go", StartLine: 30, EndLine: 40, Language: "golang"}
	alphaTest := codegraph.Node{Kind: "function", Name: "TestAlpha", QualPath: "pkg", File: "pkg/a_test.go", StartLine: 10, EndLine: 20, Language: "golang"}

	files := []codegraph.FileProvenance{
		{Path: "pkg/a.go", Size: 100, MtimeNs: 1700000000000000000, SHA256: "aa", ExtractorStamp: "ev5:aa", Spans: []codegraph.Span{
			{Name: "Alpha", Kind: "function", Line: 10, EndLine: 20},
			{Name: "Beta", Kind: "function", Line: 30, EndLine: 40},
		}},
		{Path: "pkg/b.go", Size: 100, MtimeNs: 1700000000000000000, SHA256: "bb", ExtractorStamp: "ev5:bb", Spans: []codegraph.Span{
			{Name: "Gamma", Kind: "function", Line: 10, EndLine: 20},
			{Name: "Delta", Kind: "function", Line: 30, EndLine: 40},
		}},
		{Path: "pkg/a_test.go", Size: 50, MtimeNs: 1700000000000000000, SHA256: "cc", ExtractorStamp: "ev5:cc", Spans: []codegraph.Span{
			{Name: "TestAlpha", Kind: "function", Line: 10, EndLine: 20},
		}},
	}

	ids := cgFixtureIDs{
		modA:        cgExpectedStableID(modA.Kind, modA.File, modA.Name, modA.StartLine),
		modB:        cgExpectedStableID(modB.Kind, modB.File, modB.Name, modB.StartLine),
		modTest:     cgExpectedStableID(modTest.Kind, modTest.File, modTest.Name, modTest.StartLine),
		fnAlpha:     cgExpectedStableID(alpha.Kind, alpha.File, alpha.Name, alpha.StartLine),
		fnBeta:      cgExpectedStableID(beta.Kind, beta.File, beta.Name, beta.StartLine),
		fnGamma:     cgExpectedStableID(gamma.Kind, gamma.File, gamma.Name, gamma.StartLine),
		fnDelta:     cgExpectedStableID(delta.Kind, delta.File, delta.Name, delta.StartLine),
		fnAlphaTest: cgExpectedStableID(alphaTest.Kind, alphaTest.File, alphaTest.Name, alphaTest.StartLine),
	}

	edgesList := []codegraph.Edge{
		{From: ids.modA, To: ids.fnAlpha, Type: codegraph.EdgeContains, Provenance: codegraph.ProvenanceParsed},
		{From: ids.modA, To: ids.fnBeta, Type: codegraph.EdgeContains, Provenance: codegraph.ProvenanceParsed},
		{From: ids.modB, To: ids.fnGamma, Type: codegraph.EdgeContains, Provenance: codegraph.ProvenanceParsed},
		{From: ids.modB, To: ids.fnDelta, Type: codegraph.EdgeContains, Provenance: codegraph.ProvenanceParsed},
		{From: ids.modTest, To: ids.fnAlphaTest, Type: codegraph.EdgeContains, Provenance: codegraph.ProvenanceParsed},
		{From: ids.fnBeta, To: ids.fnAlpha, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed},
		{From: ids.fnAlpha, To: ids.fnGamma, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed},
		{From: ids.fnGamma, To: ids.fnAlpha, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed},
		{From: ids.fnAlphaTest, To: ids.fnAlpha, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed},
		{From: ids.modA, To: ids.modB, Type: codegraph.EdgeImports, Provenance: codegraph.ProvenanceParsed},
		{From: ids.modA, To: ids.modTest, Type: codegraph.EdgeTestedBy, Provenance: codegraph.ProvenanceHeuristic},
	}

	var inTxBlast []string
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		for _, node := range []codegraph.Node{modA, modB, modTest, alpha, beta, gamma, delta, alphaTest} {
			if _, errPut := codegraph.PutNode(tx, namespace, node); errPut != nil {
				return errPut
			}
		}
		for _, file := range files {
			if errPut := codegraph.PutFileProvenance(tx, namespace, file); errPut != nil {
				return errPut
			}
		}
		for _, edge := range edgesList {
			if errPut := codegraph.PutEdge(tx, namespace, edge); errPut != nil {
				return errPut
			}
		}
		var errWalk error
		inTxBlast, errWalk = codegraph.BlastRadius(tx, namespace, ids.fnAlpha)
		return errWalk
	}))
	return ids, inTxBlast
}

// Fixture proof (S2+S6): blast radius of the leaf-ish Alpha is the
// exact hand-derived dependent set. The graph contains a cycle
// (Alpha ⇄ Gamma calls) and diamonds (modA reaches Alpha directly,
// via Beta, and via modB→Gamma; modA is reached on several paths):
// exact equality proves visited-set dedupe and cycle safety, and
// the target itself is excluded despite the cycle back to it.
func TestBlastRadiusFixtureExactSet(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-t4-fixture"
	cgRegister(t, namespace)
	ids, inTxBlast := cgBuildFixtureGraph(t, db, namespace)

	// Hand oracle — dependents of Alpha, by walking the diagram in
	// cgBuildFixtureGraph on paper:
	//   direct: modA (contains), Beta (calls), Gamma (calls), TestAlpha (calls)
	//   via Gamma: modB (contains)        (Alpha→Gamma is the cycle back-edge)
	//   via TestAlpha: modTest (contains); via Beta: modA (already)
	//   via modB: modA (imports, already); via modTest: modA (tested_by, already)
	// Delta has no path to Alpha and is NOT a dependent.
	wantAlpha := cgSortedIDs(ids.modA, ids.modB, ids.modTest, ids.fnBeta, ids.fnGamma, ids.fnAlphaTest)
	require.Equal(t, wantAlpha, inTxBlast, "same-tx blast radius must already see the whole fixture")
	require.Equal(t, wantAlpha, cgBlastRadius(t, db, namespace, ids.fnAlpha))

	// Directionality by hand: Delta's dependents are modB (contains)
	// and modA (imports modB); nothing points at modA.
	require.Equal(t, cgSortedIDs(ids.modA, ids.modB), cgBlastRadius(t, db, namespace, ids.fnDelta))
	// modB's only dependent is modA (imports). Gamma's dependents
	// include Alpha itself (cycle), plus everything that reaches
	// Alpha and modB: {Alpha, Beta, TestAlpha, modA, modB, modTest}.
	require.Equal(t, cgSortedIDs(ids.modA), cgBlastRadius(t, db, namespace, ids.modB))
	require.Equal(t, cgSortedIDs(ids.fnAlpha, ids.fnBeta, ids.fnAlphaTest, ids.modA, ids.modB, ids.modTest),
		cgBlastRadius(t, db, namespace, ids.fnGamma))

	// Out/In passthroughs: exact edge sets in canonical order.
	require.Equal(t, []codegraph.Edge{
		{From: ids.fnAlpha, To: ids.fnGamma, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed},
	}, cgOutEdges(t, db, namespace, ids.fnAlpha))
	inAlpha := cgInEdges(t, db, namespace, ids.fnAlpha)
	require.ElementsMatch(t, []codegraph.Edge{
		{From: ids.modA, To: ids.fnAlpha, Type: codegraph.EdgeContains, Provenance: codegraph.ProvenanceParsed},
		{From: ids.fnBeta, To: ids.fnAlpha, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed},
		{From: ids.fnGamma, To: ids.fnAlpha, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed},
		{From: ids.fnAlphaTest, To: ids.fnAlpha, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed},
	}, inAlpha)
	require.True(t, cgEdgesCanonicallySorted(inAlpha), "InEdges must be in canonical (From,To,Type,Provenance) order: %+v", inAlpha)
	outModA := cgOutEdges(t, db, namespace, ids.modA)
	require.ElementsMatch(t, []codegraph.Edge{
		{From: ids.modA, To: ids.fnAlpha, Type: codegraph.EdgeContains, Provenance: codegraph.ProvenanceParsed},
		{From: ids.modA, To: ids.fnBeta, Type: codegraph.EdgeContains, Provenance: codegraph.ProvenanceParsed},
		{From: ids.modA, To: ids.modB, Type: codegraph.EdgeImports, Provenance: codegraph.ProvenanceParsed},
		{From: ids.modA, To: ids.modTest, Type: codegraph.EdgeTestedBy, Provenance: codegraph.ProvenanceHeuristic},
	}, outModA)
	require.True(t, cgEdgesCanonicallySorted(outModA), "OutEdges must be in canonical order: %+v", outModA)

	// Unknown node: empty (non-nil) + nil error on every read.
	unknown := "function:00000000000000000000000000000000"
	blast := cgBlastRadius(t, db, namespace, unknown)
	require.NotNil(t, blast)
	require.Empty(t, blast)
	require.Empty(t, cgOutEdges(t, db, namespace, unknown))
	require.Empty(t, cgInEdges(t, db, namespace, unknown))
	require.Empty(t, cgBlastRadius(t, db, namespace, ""))
}

// Dangling endpoints are DATA (documented decision): PutEdge
// accepts From/To IDs with no Node record, traversal runs over ID
// strings, and a dangling ID in the middle of a chain is traversed
// THROUGH (its own in-edges expand), appearing in the result
// exactly like a stored node's ID.
func TestDanglingEndpointsAllowedAsData(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-t4-dangling"
	cgRegister(t, namespace)

	alpha := codegraph.Node{Kind: "function", Name: "Alpha", QualPath: "pkg", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"}
	beta := codegraph.Node{Kind: "function", Name: "Beta", QualPath: "pkg", File: "pkg/a.go", StartLine: 30, EndLine: 40, Language: "golang"}
	cgPutNode(t, db, namespace, alpha)
	cgPutNode(t, db, namespace, beta)
	alphaID := cgExpectedStableID(alpha.Kind, alpha.File, alpha.Name, alpha.StartLine)
	betaID := cgExpectedStableID(beta.Kind, beta.File, beta.Name, beta.StartLine)

	ghostCaller := "function:11111111111111111111111111111111"
	ghostTarget := "function:22222222222222222222222222222222"
	// Neither ghost ID has a Node record (only 2 nodes exist).
	require.Equal(t, 2, cgNodeCount(t, db, namespace))

	cgPutEdge(t, db, namespace, codegraph.Edge{From: betaID, To: ghostCaller, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed})
	cgPutEdge(t, db, namespace, codegraph.Edge{From: ghostCaller, To: alphaID, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceHeuristic})
	cgPutEdge(t, db, namespace, codegraph.Edge{From: alphaID, To: ghostTarget, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed})

	// Passthrough reads work for a dangling ID verbatim.
	require.Equal(t, []codegraph.Edge{
		{From: ghostCaller, To: alphaID, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceHeuristic},
	}, cgOutEdges(t, db, namespace, ghostCaller))

	// Hand oracle: Alpha's dependents = {ghostCaller (calls Alpha),
	// Beta (calls ghostCaller)}; traversal passes THROUGH the ghost.
	require.Equal(t, cgSortedIDs(betaID, ghostCaller), cgBlastRadius(t, db, namespace, alphaID))
	// ghostTarget's dependents: Alpha → ghostCaller → Beta.
	require.Equal(t, cgSortedIDs(alphaID, betaID, ghostCaller), cgBlastRadius(t, db, namespace, ghostTarget))
	// And the ghost IDs never became nodes.
	require.Equal(t, 2, cgNodeCount(t, db, namespace))
}

// A self-loop is stored as data (the consumer's assembly drops
// self-edges, but the storage layer keeps them); blast radius
// excludes the target itself and terminates.
func TestSelfLoopStoredAndExcluded(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-t4-selfloop"
	cgRegister(t, namespace)

	alpha := codegraph.Node{Kind: "function", Name: "Alpha", QualPath: "pkg", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"}
	beta := codegraph.Node{Kind: "function", Name: "Beta", QualPath: "pkg", File: "pkg/a.go", StartLine: 30, EndLine: 40, Language: "golang"}
	cgPutNode(t, db, namespace, alpha)
	cgPutNode(t, db, namespace, beta)
	alphaID := cgExpectedStableID(alpha.Kind, alpha.File, alpha.Name, alpha.StartLine)
	betaID := cgExpectedStableID(beta.Kind, beta.File, beta.Name, beta.StartLine)

	cgPutEdge(t, db, namespace, codegraph.Edge{From: betaID, To: alphaID, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed})
	cgPutEdge(t, db, namespace, codegraph.Edge{From: alphaID, To: alphaID, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed})

	require.Equal(t, cgSortedIDs(betaID), cgBlastRadius(t, db, namespace, alphaID))
	require.Empty(t, cgBlastRadius(t, db, namespace, betaID))
}

// Duplicate put inherits edges replace semantics: identity
// (From,To,Type), provenance becomes the new value verbatim, one
// row. DeleteEdge tombstones (absent from seeks) and deleting a
// missing edge is idempotent nil.
func TestDuplicateEdgeReplaceAndDelete(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-t4-replace"
	cgRegister(t, namespace)

	alpha := codegraph.Node{Kind: "function", Name: "Alpha", QualPath: "pkg", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"}
	beta := codegraph.Node{Kind: "function", Name: "Beta", QualPath: "pkg", File: "pkg/a.go", StartLine: 30, EndLine: 40, Language: "golang"}
	cgPutNode(t, db, namespace, alpha)
	cgPutNode(t, db, namespace, beta)
	alphaID := cgExpectedStableID(alpha.Kind, alpha.File, alpha.Name, alpha.StartLine)
	betaID := cgExpectedStableID(beta.Kind, beta.File, beta.Name, beta.StartLine)

	cgPutEdge(t, db, namespace, codegraph.Edge{From: betaID, To: alphaID, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed})
	cgPutEdge(t, db, namespace, codegraph.Edge{From: betaID, To: alphaID, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceAsserted})
	require.Equal(t, []codegraph.Edge{
		{From: betaID, To: alphaID, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceAsserted},
	}, cgOutEdges(t, db, namespace, betaID))
	require.Equal(t, 1, cgBucketCount(t, db, codegraph.EdgesBucketName(namespace)))

	// Stored through the edges primitive itself: a direct
	// edges.Out on the derived bucket sees the same single row,
	// and history holds seq 2 (create + replace) under it.
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		direct, errSeek := edges.Out(tx, string(codegraph.EdgesBucketName(namespace)), betaID)
		require.NoError(t, errSeek)
		require.Equal(t, []codegraph.Edge{
			{From: betaID, To: alphaID, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceAsserted},
		}, direct)
		keys, errSeek := tx.SeekRecordIndex(codegraph.EdgesBucketName(namespace), []byte(edges.IndexByFrom), []byte(betaID))
		require.NoError(t, errSeek)
		var recordKey string
		for key := range keys {
			recordKey = string(key)
		}
		require.NotEmpty(t, recordKey)
		latest, sequence, errLatest := history.Latest(tx, string(codegraph.EdgesBucketName(namespace)), recordKey)
		require.NoError(t, errLatest)
		require.Equal(t, uint64(2), sequence)
		fields, errDecode := records.DecodePayload(latest.Data)
		require.NoError(t, errDecode)
		require.Equal(t, codegraph.ProvenanceAsserted, fields["provenance"])
		return nil
	}))

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return codegraph.DeleteEdge(tx, namespace, betaID, alphaID, codegraph.EdgeCalls)
	}))
	require.Empty(t, cgOutEdges(t, db, namespace, betaID))
	require.Empty(t, cgInEdges(t, db, namespace, alphaID))
	require.Equal(t, 0, cgBucketCount(t, db, codegraph.EdgesBucketName(namespace)))
	// Idempotent: deleting the missing edge again is nil.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return codegraph.DeleteEdge(tx, namespace, betaID, alphaID, codegraph.EdgeCalls)
	}))
}

// Edge validation fails closed and writes nothing: empty/oversize
// identity fields (edges sentinels, inherited), bad namespaces
// (codegraph sentinels, incl. the _history_/_manifest_ derived-
// bucket collision class), read-tx writes, and unregistered
// namespaces (index.ErrNoSuchIndex).
func TestEdgeValidationFailClosed(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-t4-validation"
	cgRegister(t, namespace)

	big := strings.Repeat("x", gneiss.MaxKeySize+1)
	fromID := "function:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	toID := "function:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	for _, tc := range []struct {
		name string
		edge codegraph.Edge
		want error
	}{
		{"empty-from", codegraph.Edge{From: "", To: toID, Type: codegraph.EdgeCalls}, edges.ErrEmptyEdgeField},
		{"empty-to", codegraph.Edge{From: fromID, To: "", Type: codegraph.EdgeCalls}, edges.ErrEmptyEdgeField},
		{"empty-type", codegraph.Edge{From: fromID, To: toID, Type: ""}, edges.ErrEmptyEdgeField},
		{"oversize-from", codegraph.Edge{From: big, To: toID, Type: codegraph.EdgeCalls}, edges.ErrEdgeValueTooLarge},
		{"oversize-to", codegraph.Edge{From: fromID, To: big, Type: codegraph.EdgeCalls}, edges.ErrEdgeValueTooLarge},
		{"oversize-type", codegraph.Edge{From: fromID, To: toID, Type: big}, edges.ErrEdgeValueTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var errPut error
			require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
				errPut = codegraph.PutEdge(tx, namespace, tc.edge)
				return nil
			}))
			require.True(t, errors.Is(errPut, tc.want), "edge %+v: got %v, want %v", tc.edge, errPut, tc.want)
		})
	}
	// Nothing was written by any rejected put above.
	require.Equal(t, 0, cgBucketCount(t, db, codegraph.EdgesBucketName(namespace)))

	valid := codegraph.Edge{From: fromID, To: toID, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed}
	for _, tc := range []struct {
		ns   string
		want error
	}{
		{"", codegraph.ErrEmptyNamespace},
		{index.RootBucket, codegraph.ErrReservedNamespace},
		{records.SchemaBucketName, codegraph.ErrReservedNamespace},
		{"_history_foo", codegraph.ErrReservedNamespace},
		{"_history", codegraph.ErrReservedNamespace},
		{"_manifest_foo", codegraph.ErrReservedNamespace},
		{strings.Repeat("n", gneiss.MaxKeySize+1), codegraph.ErrFieldTooLarge},
	} {
		var errPut error
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			errPut = codegraph.PutEdge(tx, tc.ns, valid)
			return nil
		}))
		require.True(t, errors.Is(errPut, tc.want), "put ns %q: got %v, want %v", tc.ns, errPut, tc.want)
		// Namespace shape validation is unconditional on reads too,
		// even for empty/unknown node values.
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			_, errSeek := codegraph.OutEdges(tx, tc.ns, fromID)
			require.True(t, errors.Is(errSeek, tc.want), "out ns %q: got %v, want %v", tc.ns, errSeek, tc.want)
			_, errSeek = codegraph.OutEdges(tx, tc.ns, "")
			require.True(t, errors.Is(errSeek, tc.want), "out empty ns %q: got %v, want %v", tc.ns, errSeek, tc.want)
			_, errWalk := codegraph.BlastRadius(tx, tc.ns, fromID)
			require.True(t, errors.Is(errWalk, tc.want), "blast ns %q: got %v, want %v", tc.ns, errWalk, tc.want)
			return nil
		}))
	}
	// Register panics on the same collision-class namespaces.
	require.Panics(t, func() { codegraph.Register("_history_foo") })
	require.Panics(t, func() { codegraph.Register("_manifest_foo") })

	// Sibling parity: the collision refusal is namespace-wide,
	// not edge-only — node puts/seeks refuse the same namespaces.
	var errNodePut error
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, errNodePut = codegraph.PutNode(tx, "_history_foo", codegraph.Node{Kind: "function", Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: 20})
		return nil
	}))
	require.True(t, errors.Is(errNodePut, codegraph.ErrReservedNamespace), "putnode _history_foo: got %v", errNodePut)
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errSeek := codegraph.NodesByFile(tx, "_history_foo", "pkg/a.go")
		require.True(t, errors.Is(errSeek, codegraph.ErrReservedNamespace), "nodesbyfile _history_foo: got %v", errSeek)
		return nil
	}))

	// Read-tx writes refuse with the codegraph sentinel.
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		errPut := codegraph.PutEdge(tx, namespace, valid)
		require.True(t, errors.Is(errPut, codegraph.ErrTxNotWritable), "read-tx put: got %v", errPut)
		errDelete := codegraph.DeleteEdge(tx, namespace, fromID, toID, codegraph.EdgeCalls)
		require.True(t, errors.Is(errDelete, codegraph.ErrTxNotWritable), "read-tx delete: got %v", errDelete)
		return nil
	}))
	require.Equal(t, 0, cgBucketCount(t, db, codegraph.EdgesBucketName(namespace)))

	// Unregister drops the edges indexes too; re-Register
	// (restart semantics) restores declaration without data loss.
	codegraph.Unregister(namespace)
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errSeek := codegraph.OutEdges(tx, namespace, fromID)
		require.True(t, errors.Is(errSeek, index.ErrNoSuchIndex), "after unregister out: got %v", errSeek)
		return nil
	}))
	codegraph.Register(namespace)
	require.Empty(t, cgOutEdges(t, db, namespace, fromID))

	// Unregistered namespace: writes and reads fail closed with
	// index.ErrNoSuchIndex, including empty-target traversal.
	unregistered := "cg-t4-unregistered"
	var errPut error
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		errPut = codegraph.PutEdge(tx, unregistered, valid)
		return nil
	}))
	require.True(t, errors.Is(errPut, index.ErrNoSuchIndex), "unregistered put: got %v", errPut)
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errSeek := codegraph.OutEdges(tx, unregistered, fromID)
		require.True(t, errors.Is(errSeek, index.ErrNoSuchIndex), "unregistered out: got %v", errSeek)
		_, errSeek = codegraph.InEdges(tx, unregistered, fromID)
		require.True(t, errors.Is(errSeek, index.ErrNoSuchIndex), "unregistered in: got %v", errSeek)
		_, errWalk := codegraph.BlastRadius(tx, unregistered, fromID)
		require.True(t, errors.Is(errWalk, index.ErrNoSuchIndex), "unregistered blast: got %v", errWalk)
		_, errWalk = codegraph.BlastRadius(tx, unregistered, "")
		require.True(t, errors.Is(errWalk, index.ErrNoSuchIndex), "unregistered blast empty target: got %v", errWalk)
		return nil
	}))
	require.Equal(t, 0, cgBucketCount(t, db, codegraph.EdgesBucketName(unregistered)))
}

// Bucket derivation proof: the edges bucket (<ns>_edges) is
// injective in the namespace and pairwise distinct from every
// nodes/files bucket and every history bucket codegraph creates,
// across adversarial namespaces. The _history_ collision class is
// demonstrated as a string equality, then refused fail-closed by
// namespace validation (pinned in TestEdgeValidationFailClosed
// and here at Register).
func TestEdgesBucketDerivationNoCollision(t *testing.T) {
	require.Equal(t, "foo_edges", string(codegraph.EdgesBucketName("foo")))

	seen := map[string]string{}
	claim := func(owner, bucket string) {
		if prev, dup := seen[bucket]; dup {
			t.Fatalf("bucket %q claimed by both %s and %s", bucket, prev, owner)
		}
		seen[bucket] = owner
	}
	for _, ns := range []string{"foo", "bar", "foo_edges", "foo_nodes", "foo_files", "a"} {
		claim(ns+":nodes", string(codegraph.NodesBucketName(ns)))
		claim(ns+":files", string(codegraph.FilesBucketName(ns)))
		claim(ns+":edges", string(codegraph.EdgesBucketName(ns)))
		claim(ns+":history-nodes", string(history.HistoryBucketName(string(codegraph.NodesBucketName(ns)))))
		claim(ns+":history-files", string(history.HistoryBucketName(string(codegraph.FilesBucketName(ns)))))
		claim(ns+":history-edges", string(history.HistoryBucketName(string(codegraph.EdgesBucketName(ns)))))
		claim(ns+":expired-edges", string(history.ExpiredBucketName(string(codegraph.EdgesBucketName(ns)))))
	}
	// 6 namespaces x 7 derived buckets, all distinct.
	require.Len(t, seen, 42)

	// The rejected class, as equalities: a "_history_foo" graph's
	// live buckets ARE foo's history buckets — hence fail-closed.
	require.Equal(t, string(history.HistoryBucketName(string(codegraph.NodesBucketName("foo")))),
		string(codegraph.NodesBucketName("_history_foo")))
	require.Equal(t, string(history.HistoryBucketName(string(codegraph.EdgesBucketName("foo")))),
		string(codegraph.EdgesBucketName("_history_foo")))
}

// Restart persistence for edges: definitions are process memory;
// close + reopen + re-register (which must re-declare the edges
// indexes too) keeps pre-restart edges seekable and traversable.
func TestEdgesRestartPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "codegraph-edges-restart.db")
	namespace := "cg-t4-restart"
	codegraph.Register(namespace)
	db, errOpen := gneiss.Open(path, 0o600, nil)
	require.NoError(t, errOpen)
	alpha := codegraph.Node{Kind: "function", Name: "Alpha", QualPath: "pkg", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"}
	beta := codegraph.Node{Kind: "function", Name: "Beta", QualPath: "pkg", File: "pkg/a.go", StartLine: 30, EndLine: 40, Language: "golang"}
	cgPutNode(t, db, namespace, alpha)
	cgPutNode(t, db, namespace, beta)
	alphaID := cgExpectedStableID(alpha.Kind, alpha.File, alpha.Name, alpha.StartLine)
	betaID := cgExpectedStableID(beta.Kind, beta.File, beta.Name, beta.StartLine)
	cgPutEdge(t, db, namespace, codegraph.Edge{From: betaID, To: alphaID, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed})
	require.NoError(t, db.Close())
	codegraph.Unregister(namespace)

	codegraph.Register(namespace)
	reopened, errOpen := gneiss.Open(path, 0o600, nil)
	require.NoError(t, errOpen)
	defer func() { _ = reopened.Close() }()
	t.Cleanup(func() { codegraph.Unregister(namespace) })
	require.Equal(t, cgSortedIDs(betaID), cgBlastRadius(t, reopened, namespace, alphaID))
	require.Equal(t, []codegraph.Edge{
		{From: betaID, To: alphaID, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed},
	}, cgOutEdges(t, reopened, namespace, betaID))
}

// A raw-corrupted stored edge payload fails closed on every edge
// read surface (edges.ErrCorruptEdge), never silently skipped —
// including blast radius, which must not report a partial
// dependent set from unreadable rows.
func TestCorruptEdgePayloadFailsClosed(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-t4-corrupt"
	cgRegister(t, namespace)

	alphaID := "function:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	betaID := "function:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	cgPutEdge(t, db, namespace, codegraph.Edge{From: betaID, To: alphaID, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed})

	var key []byte
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		keys, errSeek := tx.SeekRecordIndex(codegraph.EdgesBucketName(namespace), []byte(edges.IndexByFrom), []byte(betaID))
		require.NoError(t, errSeek)
		for k := range keys {
			key = append([]byte(nil), k...)
		}
		return nil
	}))
	require.NotEmpty(t, key)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		rec, errGet := tx.GetRecord(codegraph.EdgesBucketName(namespace), key)
		require.NoError(t, errGet)
		rec.Data = []byte{0xff, 0x00}
		raw, errMarshal := records.Marshal(rec)
		require.NoError(t, errMarshal)
		return tx.Bucket(codegraph.EdgesBucketName(namespace)).Put(key, raw)
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errSeek := codegraph.OutEdges(tx, namespace, betaID)
		require.True(t, errors.Is(errSeek, edges.ErrCorruptEdge), "out: got %v", errSeek)
		_, errSeek = codegraph.InEdges(tx, namespace, alphaID)
		require.True(t, errors.Is(errSeek, edges.ErrCorruptEdge), "in: got %v", errSeek)
		_, errWalk := codegraph.BlastRadius(tx, namespace, alphaID)
		require.True(t, errors.Is(errWalk, edges.ErrCorruptEdge), "blast: got %v", errWalk)
		return nil
	}))
}

// Vocabulary-as-data pin: a Type/Provenance outside the named
// consumer vocabulary is stored verbatim (no closed enum in this
// package, the T3 Node.Kind precedent) and traversal follows it
// like any other edge.
func TestUnknownEdgeTypeStoredVerbatimAsData(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-t4-opaque"
	cgRegister(t, namespace)

	alphaID := "function:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	betaID := "function:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	cgPutEdge(t, db, namespace, codegraph.Edge{From: betaID, To: alphaID, Type: "extends", Provenance: "imported"})

	require.Equal(t, []codegraph.Edge{
		{From: betaID, To: alphaID, Type: "extends", Provenance: "imported"},
	}, cgOutEdges(t, db, namespace, betaID))
	require.Equal(t, cgSortedIDs(betaID), cgBlastRadius(t, db, namespace, alphaID))
}

// Advisory R3-001: oversize target/node IDs read empty on a
// registered namespace (distinct fast path from oversize Put).
func TestOversizeTargetsReadEmpty(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-overseek"
	cgRegister(t, namespace)
	big := strings.Repeat("x", gneiss.MaxKeySize+1)
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		out, errBlast := codegraph.BlastRadius(tx, namespace, big)
		require.NoError(t, errBlast)
		require.Empty(t, out)
		outEdges, errOut := codegraph.OutEdges(tx, namespace, big)
		require.NoError(t, errOut)
		require.Empty(t, outEdges)
		inEdges, errIn := codegraph.InEdges(tx, namespace, big)
		require.NoError(t, errIn)
		require.Empty(t, inEdges)
		return nil
	}))
}

// Advisory R3-002: DeleteEdge validation parity (empty/oversize
// identity, bad and unregistered namespaces), absence from
// BlastRadius after delete, and history retention of the tombstone.
func TestDeleteEdgeValidationAndAbsence(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-deledge"
	cgRegister(t, namespace)
	edge := codegraph.Edge{From: "A", To: "B", Type: "calls", Provenance: "parsed"}
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return codegraph.PutEdge(tx, namespace, edge)
	}))
	var edgeKey string
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		seq, errSeek := tx.SeekRecordIndex([]byte(codegraph.EdgesBucketName(namespace)), []byte(edges.IndexByFrom), []byte("A"))
		require.NoError(t, errSeek)
		for k := range seq {
			edgeKey = string(k)
		}
		return nil
	}))
	require.NotEmpty(t, edgeKey)
	big := strings.Repeat("x", gneiss.MaxKeySize+1)
	for _, tc := range []struct {
		name      string
		namespace string
		from      string
		want      error
	}{
		{"empty from", namespace, "", edges.ErrEmptyEdgeField},
		{"oversize from", namespace, big, edges.ErrEdgeValueTooLarge},
		{"history-prefixed ns", "_history_foo", "A", codegraph.ErrReservedNamespace},
		{"unregistered ns", "cg-deledge-unreg", "A", index.ErrNoSuchIndex},
	} {
		errDelete := db.Update(func(tx *gneiss.Tx) error {
			return codegraph.DeleteEdge(tx, tc.namespace, tc.from, "B", "calls")
		})
		require.True(t, errors.Is(errDelete, tc.want), "%s: got %v want %v", tc.name, errDelete, tc.want)
	}
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return codegraph.DeleteEdge(tx, namespace, "A", "B", "calls")
	}))
	require.Empty(t, cgBlastRadius(t, db, namespace, "B"), "deleted edge must leave blast radius")
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		rec, seq, errLatest := history.Latest(tx, string(codegraph.EdgesBucketName(namespace)), edgeKey)
		require.NoError(t, errLatest)
		require.Equal(t, uint64(1), seq, "history retains the last live version after tombstone")
		fields, errDecode := records.DecodePayload(rec.Data)
		require.NoError(t, errDecode)
		require.Equal(t, "parsed", fields["provenance"])
		return nil
	}))
}

// Advisory R3-003: a self-loop is stored as data — visible via
// OutEdges/InEdges — even though BlastRadius excludes the target
// itself from its own radius.
func TestSelfLoopStoredAsData(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-selfloop"
	cgRegister(t, namespace)
	loop := codegraph.Edge{From: "X", To: "X", Type: "calls", Provenance: "parsed"}
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return codegraph.PutEdge(tx, namespace, loop)
	}))
	require.Equal(t, []codegraph.Edge{loop}, cgOutEdges(t, db, namespace, "X"))
	require.Equal(t, []codegraph.Edge{loop}, cgInEdges(t, db, namespace, "X"))
	require.Empty(t, cgBlastRadius(t, db, namespace, "X"))
}
