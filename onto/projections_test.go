package onto_test

// T3 (S3, S4, S8): onto projections and seeks — edge projection
// for object quads, secondary record indexes, the SPO-collapse
// read view, literal predicate/value seeks, restart redeclare.
// Table-driven through the public onto/edges surface; no
// t.Parallel (process-global index registry), a unique namespace
// per test. Helpers from onto_test.go are shared.

import (
	"errors"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/edges"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/onto"
)

var ontoT3Now = time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)

func ontoT3ObjectQuad(subject onto.Node, predicate string, object onto.Node, origin string) onto.Quad {
	objectCopy := object
	return onto.Quad{
		Subject:   subject,
		Predicate: predicate,
		RawType:   predicate,
		Object:    &objectCopy,
		Graph:     subject.Universe,
		Provenance: onto.Provenance{
			Origin:     origin,
			RecordedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		},
		Status: "current",
	}
}

func ontoT3LiteralQuad(subject onto.Node, predicate, value, datatype, unit string) onto.Quad {
	return onto.Quad{
		Subject:   subject,
		Predicate: predicate,
		RawType:   predicate,
		Literal:   &onto.Literal{Value: value, Datatype: datatype, Unit: unit},
		Graph:     subject.Universe,
		Provenance: onto.Provenance{
			Origin:     "extracted",
			RecordedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		},
		Status: "current",
	}
}

func ontoT3BySubject(t *testing.T, db *gneiss.DB, namespace string, subject onto.Node) []onto.StoredQuad {
	t.Helper()
	var out []onto.StoredQuad
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = onto.QuadsBySubject(tx, namespace, subject)
		return errSeek
	}))
	return out
}

func ontoT3ByPredicate(t *testing.T, db *gneiss.DB, namespace, predicate string) []onto.StoredQuad {
	t.Helper()
	var out []onto.StoredQuad
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = onto.QuadsByPredicate(tx, namespace, predicate)
		return errSeek
	}))
	return out
}

func ontoT3ByObject(t *testing.T, db *gneiss.DB, namespace string, object onto.Node) []onto.StoredQuad {
	t.Helper()
	var out []onto.StoredQuad
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = onto.QuadsByObject(tx, namespace, object)
		return errSeek
	}))
	return out
}

func ontoT3ByLiteral(t *testing.T, db *gneiss.DB, namespace, predicate, value string) []onto.StoredQuad {
	t.Helper()
	var out []onto.StoredQuad
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = onto.QuadsByLiteralValue(tx, namespace, predicate, value)
		return errSeek
	}))
	return out
}

func ontoT3ByTriple(t *testing.T, db *gneiss.DB, namespace string, subject onto.Node, predicate string, object onto.Node) []onto.StoredQuad {
	t.Helper()
	var out []onto.StoredQuad
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = onto.QuadsByTriple(tx, namespace, subject, predicate, object)
		return errSeek
	}))
	return out
}

func ontoT3EdgesOut(t *testing.T, db *gneiss.DB, namespace, node string) []edges.Edge {
	t.Helper()
	var out []edges.Edge
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = edges.Out(tx, onto.EdgesNamespace(namespace), node)
		return errSeek
	}))
	return out
}

func ontoT3EdgesIn(t *testing.T, db *gneiss.DB, namespace, node string) []edges.Edge {
	t.Helper()
	var out []edges.Edge
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = edges.In(tx, onto.EdgesNamespace(namespace), node)
		return errSeek
	}))
	return out
}

func ontoT3EdgesByType(t *testing.T, db *gneiss.DB, namespace, edgeType string) []edges.Edge {
	t.Helper()
	var out []edges.Edge
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = edges.ByType(tx, onto.EdgesNamespace(namespace), edgeType)
		return errSeek
	}))
	return out
}

// ontoT3RequireSeekIDs asserts got carries exactly the want IDs,
// in ascending ID order.
func ontoT3RequireSeekIDs(t *testing.T, wantIDs []string, got []onto.StoredQuad) {
	t.Helper()
	wantSorted := make([]string, 0, len(wantIDs))
	wantSorted = append(wantSorted, wantIDs...)
	sort.Strings(wantSorted)
	gotIDs := make([]string, 0, len(got))
	for _, stored := range got {
		gotIDs = append(gotIDs, stored.ID)
	}
	require.Equal(t, wantSorted, gotIDs, "seek must return exactly the matching IDs, sorted ascending")
	for i := 1; i < len(gotIDs); i++ {
		require.Less(t, gotIDs[i-1], gotIDs[i], "results strictly ascending by ID")
	}
}

// Object quads project one edge onto the edges bucket named by
// the namespace (From/To are NodeKeys, Type is the predicate,
// Provenance is the quad origin); literal quads project none.
func TestOntoNodeKeyAndEdgeProjection(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "ontoproj"
	ontoRegister(t, namespace)

	require.Equal(t, "4\x00wiki\x00wiki://alpha",
		onto.NodeKey(onto.Node{Universe: "wiki", ID: "wiki://alpha"}),
		"NodeKey is Itoa(len(Universe)) + NUL + Universe + NUL + ID")
	require.NotEqual(t,
		onto.NodeKey(onto.Node{Universe: "wiki", ID: "same-id"}),
		onto.NodeKey(onto.Node{Universe: "codebase", ID: "same-id"}),
		"same ID string in different universes is a distinct endpoint key")

	objectQuad := ontoZeroObjectQuad()
	ontoPutQuad(t, db, namespace, objectQuad, ontoT3Now)
	wantEdge := edges.Edge{
		From:       onto.NodeKey(objectQuad.Subject),
		To:         onto.NodeKey(*objectQuad.Object),
		Type:       "calls",
		Provenance: "parsed",
	}
	require.Equal(t, []edges.Edge{wantEdge},
		ontoT3EdgesOut(t, db, namespace, onto.NodeKey(objectQuad.Subject)),
		"object quad projects exactly one out-edge")
	require.Equal(t, []edges.Edge{wantEdge},
		ontoT3EdgesIn(t, db, namespace, onto.NodeKey(*objectQuad.Object)),
		"object quad projects exactly one in-edge")
	require.Equal(t, []edges.Edge{wantEdge},
		ontoT3EdgesByType(t, db, namespace, "calls"),
		"object quad projects exactly one edge of its predicate type")

	literalQuad := ontoStampedLiteralQuad()
	ontoPutQuad(t, db, namespace, literalQuad, ontoT3Now)
	require.Empty(t, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(literalQuad.Subject)),
		"literal quad writes no out-edge")
	require.Empty(t, ontoT3EdgesIn(t, db, namespace, onto.NodeKey(literalQuad.Subject)),
		"literal quad writes no in-edge")
	require.Empty(t, ontoT3EdgesByType(t, db, namespace, "links"),
		"literal quad writes no edge of its predicate type")
}

// Each secondary seek returns exactly the matching StoredQuads,
// sorted by ID; subjects/objects are universe-namespaced.
func TestOntoSeeksBySubjectPredicateObject(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "ontoseek"
	ontoRegister(t, namespace)

	wikiSame := onto.Node{Universe: "wiki", ID: "same-id"}
	codeSame := onto.Node{Universe: "codebase", ID: "same-id"}
	wikiBeta := onto.Node{Universe: "wiki", ID: "beta"}
	wikiGamma := onto.Node{Universe: "wiki", ID: "gamma"}

	q1 := ontoT3ObjectQuad(wikiSame, "links", wikiBeta, "extracted")
	q2 := ontoT3ObjectQuad(codeSame, "links", wikiBeta, "parsed")
	q3 := ontoT3LiteralQuad(wikiSame, "title", "Alpha Title", "xsd:string", "")
	q4 := ontoT3ObjectQuad(wikiGamma, "links", codeSame, "parsed")
	q4.Status = "retired-opaque" // S8: opaque here, seeks return every status verbatim
	q5 := ontoT3LiteralQuad(wikiSame, "links", "wiki://beta", "", "")

	ids := map[string]string{}
	for name, quad := range map[string]onto.Quad{"q1": q1, "q2": q2, "q3": q3, "q4": q4, "q5": q5} {
		ids[name] = ontoPutQuad(t, db, namespace, quad, ontoT3Now)
	}

	cases := []struct {
		name string
		got  func() []onto.StoredQuad
		want []string
	}{
		{"by subject wiki universe", func() []onto.StoredQuad { return ontoT3BySubject(t, db, namespace, wikiSame) },
			[]string{ids["q1"], ids["q3"], ids["q5"]}},
		{"by subject codebase universe guard", func() []onto.StoredQuad { return ontoT3BySubject(t, db, namespace, codeSame) },
			[]string{ids["q2"]}},
		{"by subject unknown", func() []onto.StoredQuad {
			return ontoT3BySubject(t, db, namespace, onto.Node{Universe: "wiki", ID: "nope"})
		}, []string{}},
		{"by predicate links", func() []onto.StoredQuad { return ontoT3ByPredicate(t, db, namespace, "links") },
			[]string{ids["q1"], ids["q2"], ids["q4"], ids["q5"]}},
		{"by predicate title", func() []onto.StoredQuad { return ontoT3ByPredicate(t, db, namespace, "title") },
			[]string{ids["q3"]}},
		{"by predicate unknown", func() []onto.StoredQuad { return ontoT3ByPredicate(t, db, namespace, "nope") },
			[]string{}},
		{"by object wiki beta", func() []onto.StoredQuad { return ontoT3ByObject(t, db, namespace, wikiBeta) },
			[]string{ids["q1"], ids["q2"]}},
		{"by object codebase same-id universe guard", func() []onto.StoredQuad { return ontoT3ByObject(t, db, namespace, codeSame) },
			[]string{ids["q4"]}},
		{"by object never matches a literal value", func() []onto.StoredQuad {
			return ontoT3ByObject(t, db, namespace, onto.Node{Universe: "wiki", ID: "wiki://beta"})
		}, []string{}},
		{"by object unknown", func() []onto.StoredQuad {
			return ontoT3ByObject(t, db, namespace, onto.Node{Universe: "wiki", ID: "nope"})
		}, []string{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ontoT3RequireSeekIDs(t, tc.want, tc.got())
		})
	}

	// S8: the retired-opaque status rides back verbatim; no
	// current/historical filtering lives here (that is T4).
	byObject := ontoT3ByObject(t, db, namespace, codeSame)
	require.Len(t, byObject, 1)
	require.Equal(t, ids["q4"], byObject[0].ID)
	require.Equal(t, "retired-opaque", byObject[0].Quad.Status,
		"seek returns every status verbatim")
}

// The S3 SPO-collapse view: two quads whose endpoints (Universe+ID)
// and predicate match are distinct identities, and QuadsByTriple
// returns both regardless of provenance/label/kind differences.
func TestOntoTripleViewCollapsesSPO(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "ontotriple"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha", Kind: "page", Label: "Alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta", Kind: "page", Label: "Beta"}

	base := ontoT3ObjectQuad(subject, "links", object, "extracted")
	base.Provenance.AssertingContainerID = "cont-1"

	variant := ontoCloneQuad(base)
	variant.Provenance.AssertingContainerID = "cont-2"
	variant.Provenance.Origin = "asserted"
	variant.Provenance.RecordedAt = time.Date(2026, 2, 2, 0, 0, 0, 0, time.UTC)
	variant.Subject.Kind = "article"
	variant.Subject.Label = "Alpha Renamed"
	variant.Object.Kind = "article"
	variant.Object.Label = "Beta Renamed"

	otherPredicate := ontoT3ObjectQuad(subject, "cites", object, "extracted")
	otherUniverse := ontoT3ObjectQuad(
		onto.Node{Universe: "codebase", ID: "wiki://alpha"}, "links", object, "extracted")

	baseID := ontoPutQuad(t, db, namespace, base, ontoT3Now)
	variantID := ontoPutQuad(t, db, namespace, variant, ontoT3Now)
	otherID := ontoPutQuad(t, db, namespace, otherPredicate, ontoT3Now)
	otherUniverseID := ontoPutQuad(t, db, namespace, otherUniverse, ontoT3Now)
	require.NotEqual(t, baseID, variantID,
		"same SPO from a different asserting container is a distinct quad (S3)")

	ontoT3RequireSeekIDs(t, []string{baseID, variantID},
		ontoT3ByTriple(t, db, namespace, subject, "links", object))
	ontoT3RequireSeekIDs(t, []string{baseID, variantID, otherID},
		ontoT3BySubject(t, db, namespace, subject))
	ontoT3RequireSeekIDs(t, []string{otherID},
		ontoT3ByTriple(t, db, namespace, subject, "cites", object))
	ontoT3RequireSeekIDs(t, []string{otherUniverseID},
		ontoT3ByTriple(t, db, namespace,
			onto.Node{Universe: "codebase", ID: "wiki://alpha"}, "links", object))
	// The wiki triple above excludes otherUniverseID: the view is
	// universe-namespaced on both endpoints.

	// The two collapsed quads project one edge (edges identity);
	// the last writer's origin rides as the edge provenance.
	outEdges := ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject))
	require.Len(t, outEdges, 2, "wiki subject edges: collapsed links edge + cites edge")
	var linksEdges []edges.Edge
	for _, edge := range outEdges {
		if edge.Type == "links" {
			linksEdges = append(linksEdges, edge)
		}
	}
	require.Equal(t, []edges.Edge{{
		From:       onto.NodeKey(subject),
		To:         onto.NodeKey(object),
		Type:       "links",
		Provenance: "asserted",
	}}, linksEdges,
		"collapsed SPO projects a single edge, provenance replaced by last put")
}

// Literal seeks match on predicate+value across datatype/unit
// variants, and survive separator bytes and long values.
func TestOntoLiteralSeek(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "ontolit"
	ontoRegister(t, namespace)

	subjOf := func(id string) onto.Node { return onto.Node{Universe: "wiki", ID: id} }
	longValue := strings.Repeat("x", 2048)

	quads := map[string]onto.Quad{
		"decimal":    ontoT3LiteralQuad(subjOf("a"), "score", "3.5", "xsd:decimal", "km"),
		"double":     ontoT3LiteralQuad(subjOf("b"), "score", "3.5", "xsd:double", "m"),
		"otherpred":  ontoT3LiteralQuad(subjOf("c"), "rating", "3.5", "", ""),
		"othervalue": ontoT3LiteralQuad(subjOf("d"), "score", "3.6", "", ""),
		"separators": ontoT3LiteralQuad(subjOf("e"), "score", "a\x00b\x00c", "", ""),
		"long":       ontoT3LiteralQuad(subjOf("f"), "score", longValue, "", ""),
		"seppred":    ontoT3LiteralQuad(subjOf("g"), "score\x00x", "y", "", ""),
		"sepvalue":   ontoT3LiteralQuad(subjOf("h"), "score", "x\x00y", "", ""),
		"empty":      ontoT3LiteralQuad(subjOf("i"), "score", "", "", ""),
		"objectquad": ontoT3ObjectQuad(subjOf("j"), "score", onto.Node{Universe: "wiki", ID: "3.5"}, "parsed"),
	}
	ids := map[string]string{}
	for name, quad := range quads {
		ids[name] = ontoPutQuad(t, db, namespace, quad, ontoT3Now)
	}

	cases := []struct {
		name      string
		predicate string
		value     string
		want      []string
	}{
		{"predicate+value across datatype/unit", "score", "3.5", []string{ids["decimal"], ids["double"]}},
		{"wrong predicate", "rating", "3.5", []string{ids["otherpred"]}},
		{"value under another predicate only", "score", "3.6", []string{ids["othervalue"]}},
		{"value containing separator bytes", "score", "a\x00b\x00c", []string{ids["separators"]}},
		{"long value over 1KiB", "score", longValue, []string{ids["long"]}},
		{"predicate containing separator bytes", "score\x00x", "y", []string{ids["seppred"]}},
		{"separator split the other way", "score", "x\x00y", []string{ids["sepvalue"]}},
		{"empty value", "score", "", []string{ids["empty"]}},
		{"unknown value", "score", "missing", []string{}},
		{"unknown predicate", "missing", "3.5", []string{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ontoT3RequireSeekIDs(t, tc.want,
				ontoT3ByLiteral(t, db, namespace, tc.predicate, tc.value))
		})
	}
}

// Idempotent re-put: quad IDs, seek counts, and edge counts are
// unchanged; the first ingested_at is preserved.
func TestOntoRePutStability(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "ontoreput"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}
	objectQuad := ontoT3ObjectQuad(subject, "links", object, "extracted")
	literalQuad := ontoT3LiteralQuad(subject, "title", "Alpha", "xsd:string", "")

	firstNow := ontoT3Now
	laterNow := ontoT3Now.Add(24 * time.Hour)
	objectID := ontoPutQuad(t, db, namespace, objectQuad, firstNow)
	literalID := ontoPutQuad(t, db, namespace, literalQuad, firstNow)

	counts := func() map[string]int {
		return map[string]int{
			"quads":     ontoQuadCount(t, db, namespace),
			"bySubject": len(ontoT3BySubject(t, db, namespace, subject)),
			"byObject":  len(ontoT3ByObject(t, db, namespace, object)),
			"byPred":    len(ontoT3ByPredicate(t, db, namespace, "links")),
			"byLiteral": len(ontoT3ByLiteral(t, db, namespace, "title", "Alpha")),
			"byTriple":  len(ontoT3ByTriple(t, db, namespace, subject, "links", object)),
			"edgesOut":  len(ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject))),
			"edgesIn":   len(ontoT3EdgesIn(t, db, namespace, onto.NodeKey(object))),
			"edgesType": len(ontoT3EdgesByType(t, db, namespace, "links")),
		}
	}
	before := counts()

	require.Equal(t, objectID, ontoPutQuad(t, db, namespace, objectQuad, laterNow),
		"re-put of the object quad returns the same ID")
	require.Equal(t, literalID, ontoPutQuad(t, db, namespace, literalQuad, laterNow),
		"re-put of the literal quad returns the same ID")
	require.Equal(t, before, counts(), "re-put changes no seek or edge count")

	require.Equal(t, []edges.Edge{{
		From:       onto.NodeKey(subject),
		To:         onto.NodeKey(object),
		Type:       "links",
		Provenance: "extracted",
	}}, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject)),
		"re-put leaves exactly the original edge")

	stored, found := ontoGetQuad(t, db, namespace, objectID)
	require.True(t, found)
	require.True(t, firstNow.Equal(stored.IngestedAt),
		"first ingested_at preserved after re-put: want %v got %v", firstNow, stored.IngestedAt)
}

// Validation failure writes no record, no edge, and no index
// rows: every projection probe stays at its seeded baseline.
func TestOntoValidationFailureLeavesProjectionsUnchanged(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "ontovalproj"
	ontoRegister(t, namespace)

	validSubject := onto.Node{Universe: "wiki", ID: "valid-subj"}
	validObject := onto.Node{Universe: "wiki", ID: "valid-obj"}
	validQuad := ontoT3ObjectQuad(validSubject, "links", validObject, "extracted")
	validID := ontoPutQuad(t, db, namespace, validQuad, ontoT3Now)

	baselineEdges := ontoT3EdgesOut(t, db, namespace, onto.NodeKey(validSubject))
	require.Len(t, baselineEdges, 1, "seeded object quad projects one edge")

	cases := []struct {
		name          string
		quad          onto.Quad
		probeSubject  onto.Node
		probeObject   onto.Node
		probeType     string
		hasObjectHead bool // probe an object endpoint when the quad carries one
	}{
		{
			name: "both object and literal",
			quad: func() onto.Quad {
				q := ontoT3ObjectQuad(onto.Node{Universe: "wiki", ID: "bad-subj"}, "badpred",
					onto.Node{Universe: "wiki", ID: "bad-obj"}, "extracted")
				q.Literal = &onto.Literal{Value: "x"}
				return q
			}(),
			probeSubject:  onto.Node{Universe: "wiki", ID: "bad-subj"},
			probeObject:   onto.Node{Universe: "wiki", ID: "bad-obj"},
			probeType:     "badpred",
			hasObjectHead: true,
		},
		{
			name: "neither object nor literal",
			quad: onto.Quad{
				Subject:    onto.Node{Universe: "wiki", ID: "bad-subj2"},
				Predicate:  "badpred2",
				Provenance: onto.Provenance{Origin: "extracted"},
				Status:     "current",
			},
			probeSubject: onto.Node{Universe: "wiki", ID: "bad-subj2"},
			probeObject:  onto.Node{Universe: "wiki", ID: "bad-obj2"},
			probeType:    "badpred2",
		},
		{
			name: "empty subject id",
			quad: ontoT3ObjectQuad(onto.Node{Universe: "wiki", ID: ""}, "badpred3",
				onto.Node{Universe: "wiki", ID: "bad-obj3"}, "extracted"),
			probeSubject:  onto.Node{Universe: "wiki", ID: ""},
			probeObject:   onto.Node{Universe: "wiki", ID: "bad-obj3"},
			probeType:     "badpred3",
			hasObjectHead: true,
		},
		{
			name: "empty predicate",
			quad: ontoT3ObjectQuad(onto.Node{Universe: "wiki", ID: "bad-subj4"}, "",
				onto.Node{Universe: "wiki", ID: "bad-obj4"}, "extracted"),
			probeSubject:  onto.Node{Universe: "wiki", ID: "bad-subj4"},
			probeObject:   onto.Node{Universe: "wiki", ID: "bad-obj4"},
			probeType:     "",
			hasObjectHead: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var errPut error
			require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
				_, errPut = onto.PutQuad(tx, namespace, tc.quad, ontoT3Now)
				return nil
			}))
			require.Error(t, errPut, "invalid quad must be rejected")
			require.True(t, errors.Is(errPut, onto.ErrInvalidQuad),
				"error must wrap ErrInvalidQuad, got %v", errPut)

			require.Equal(t, 1, ontoQuadCount(t, db, namespace),
				"rejected put leaves the quad count unchanged")
			ontoT3RequireSeekIDs(t, []string{validID},
				ontoT3BySubject(t, db, namespace, validSubject))
			require.Equal(t, baselineEdges,
				ontoT3EdgesOut(t, db, namespace, onto.NodeKey(validSubject)),
				"rejected put leaves the seeded edge unchanged")

			require.Empty(t, ontoT3BySubject(t, db, namespace, tc.probeSubject),
				"no index row for the rejected subject")
			require.Empty(t, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(tc.probeSubject)),
				"no edge for the rejected subject")
			if tc.probeType != "" {
				require.Empty(t, ontoT3EdgesByType(t, db, namespace, tc.probeType),
					"no edge of the rejected predicate")
			}
			if tc.hasObjectHead {
				require.Empty(t, ontoT3ByObject(t, db, namespace, tc.probeObject),
					"no index row for the rejected object")
				require.Empty(t, ontoT3EdgesIn(t, db, namespace, onto.NodeKey(tc.probeObject)),
					"no edge into the rejected object")
			}
		})
	}

	stored, found := ontoGetQuad(t, db, namespace, validID)
	require.True(t, found)
	ontoRequireQuadEqual(t, validQuad, stored.Quad)

	// A read-tx put likewise writes no record, edge, or index row.
	readTxSubject := onto.Node{Universe: "wiki", ID: "readtx-subj"}
	readTxObject := onto.Node{Universe: "wiki", ID: "readtx-obj"}
	var errPut error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errPut = onto.PutQuad(tx, namespace,
			ontoT3ObjectQuad(readTxSubject, "links", readTxObject, "extracted"), ontoT3Now)
		return nil
	}))
	require.True(t, errors.Is(errPut, onto.ErrTxNotWritable),
		"read-tx put must wrap ErrTxNotWritable, got %v", errPut)
	require.Empty(t, ontoT3BySubject(t, db, namespace, readTxSubject))
	require.Empty(t, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(readTxSubject)))
}

// Restart: index definitions are process memory — after close,
// reopen, and re-Register, every seek and the projected edge
// still resolve from the persisted rows.
func TestOntoRestartSeeksResolve(t *testing.T) {
	namespace := "ontorestart"
	path := filepath.Join(t.TempDir(), "onto-restart.db")

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}
	objectQuad := ontoT3ObjectQuad(subject, "links", object, "extracted")
	literalQuad := ontoT3LiteralQuad(subject, "title", "Alpha", "xsd:string", "")

	db, errOpen := gneiss.Open(path, 0o600, nil)
	require.NoError(t, errOpen)
	onto.Register(namespace)

	objectID := ontoPutQuad(t, db, namespace, objectQuad, ontoT3Now)
	literalID := ontoPutQuad(t, db, namespace, literalQuad, ontoT3Now)
	require.NoError(t, db.Close())

	// Simulate a fresh process: definitions dropped, store reopened.
	onto.Unregister(namespace)
	reopened, errOpen := gneiss.Open(path, 0o600, nil)
	require.NoError(t, errOpen)
	defer func() { _ = reopened.Close() }()

	var errSeek error
	require.NoError(t, reopened.View(func(tx *gneiss.Tx) error {
		_, errSeek = onto.QuadsBySubject(tx, namespace, subject)
		return nil
	}))
	require.Error(t, errSeek, "seek before re-Register must fail closed (process-memory definitions)")

	onto.Register(namespace)
	defer onto.Unregister(namespace)

	stored, found := ontoGetQuad(t, reopened, namespace, objectID)
	require.True(t, found, "GetQuad resolves after reopen + re-Register")
	ontoRequireQuadEqual(t, objectQuad, stored.Quad)

	ontoT3RequireSeekIDs(t, []string{objectID, literalID},
		ontoT3BySubject(t, reopened, namespace, subject))
	ontoT3RequireSeekIDs(t, []string{objectID},
		ontoT3ByObject(t, reopened, namespace, object))
	ontoT3RequireSeekIDs(t, []string{literalID},
		ontoT3ByLiteral(t, reopened, namespace, "title", "Alpha"))
	ontoT3RequireSeekIDs(t, []string{objectID},
		ontoT3ByTriple(t, reopened, namespace, subject, "links", object))
	require.Equal(t, []edges.Edge{{
		From:       onto.NodeKey(subject),
		To:         onto.NodeKey(object),
		Type:       "links",
		Provenance: "extracted",
	}}, ontoT3EdgesOut(t, reopened, namespace, onto.NodeKey(subject)),
		"projected edge resolves after reopen + re-Register")
}

// ontoT3BucketCount counts live records in one engine bucket.
func ontoT3BucketCount(t *testing.T, db *gneiss.DB, bucket string) int {
	t.Helper()
	count := 0
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket([]byte(bucket))
		if bkt == nil {
			return nil
		}
		return bkt.ForEach(func(_, _ []byte) error { count++; return nil })
	}))
	return count
}

// ontoT3EdgesHistoryCount counts history versions in the edges
// history bucket for the given onto namespace (bucket derived
// via onto.EdgesNamespace).
func ontoT3EdgesHistoryCount(t *testing.T, db *gneiss.DB, namespace string) int {
	t.Helper()
	return ontoT3BucketCount(t, db, string(history.HistoryBucketName(onto.EdgesNamespace(namespace))))
}

// Namespace-pair collision regression: with the edges bucket
// derived as <ns>_ontoedges, registering both "ontopair" and
// "ontopair_onto" can never alias one store's edges bucket into
// the other's quad bucket (index.BucketForType is identity).
func TestOntoNamespacePairNoCrossStoreCollision(t *testing.T) {
	db := ontoOpenDB(t)
	namespaceA := "ontopair"
	namespaceB := "ontopair_onto"
	edgesNsA := onto.EdgesNamespace(namespaceA)
	edgesNsB := onto.EdgesNamespace(namespaceB)
	ontoRegister(t, namespaceA)
	ontoRegister(t, namespaceB)
	require.Equal(t, namespaceA+"_ontoedges", edgesNsA)
	require.Equal(t, namespaceB+"_ontoedges", edgesNsB)
	require.NotEqual(t, edgesNsB, string(onto.OntoBucketName(namespaceA)),
		"derived edges namespace never aliases the sibling quad bucket")

	quadA := ontoT3ObjectQuad(
		onto.Node{Universe: "wiki", ID: "wiki://alpha"}, "links",
		onto.Node{Universe: "wiki", ID: "wiki://beta"}, "extracted")
	quadB := ontoT3ObjectQuad(
		onto.Node{Universe: "codebase", ID: "code://gamma"}, "calls",
		onto.Node{Universe: "codebase", ID: "code://delta"}, "parsed")

	idA := ontoPutQuad(t, db, namespaceA, quadA, ontoT3Now)
	idB := ontoPutQuad(t, db, namespaceB, quadB, ontoT3Now)

	storedA, foundA := ontoGetQuad(t, db, namespaceA, idA)
	require.True(t, foundA, "GetQuad resolves in namespace A")
	ontoRequireQuadEqual(t, quadA, storedA.Quad)
	storedB, foundB := ontoGetQuad(t, db, namespaceB, idB)
	require.True(t, foundB, "GetQuad resolves in namespace B")
	ontoRequireQuadEqual(t, quadB, storedB.Quad)

	require.Equal(t, 1, ontoT3BucketCount(t, db, string(onto.OntoBucketName(namespaceA))),
		"quad bucket A holds only quad A")
	require.Equal(t, 1, ontoT3BucketCount(t, db, string(onto.OntoBucketName(namespaceB))),
		"quad bucket B holds only quad B")
	require.Equal(t, 1, ontoT3BucketCount(t, db, edgesNsA),
		"edges bucket A holds only edge A")
	require.Equal(t, 1, ontoT3BucketCount(t, db, edgesNsB),
		"edges bucket B holds only edge B")

	require.Equal(t, []edges.Edge{{
		From:       onto.NodeKey(quadA.Subject),
		To:         onto.NodeKey(*quadA.Object),
		Type:       "links",
		Provenance: "extracted",
	}}, ontoT3EdgesOut(t, db, namespaceA, onto.NodeKey(quadA.Subject)),
		"edges A carries projection A")
	require.Empty(t, ontoT3EdgesOut(t, db, namespaceA, onto.NodeKey(quadB.Subject)),
		"edges A never carries projection B")
	require.Equal(t, []edges.Edge{{
		From:       onto.NodeKey(quadB.Subject),
		To:         onto.NodeKey(*quadB.Object),
		Type:       "calls",
		Provenance: "parsed",
	}}, ontoT3EdgesOut(t, db, namespaceB, onto.NodeKey(quadB.Subject)),
		"edges B carries projection B")
	require.Empty(t, ontoT3EdgesOut(t, db, namespaceB, onto.NodeKey(quadA.Subject)),
		"edges B never carries projection A")
}

// Edge-history stability: projection happens only on first
// insert, so idempotent re-puts append no edge-history version.
func TestOntoEdgeHistoryStableOnRePut(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "ontoehist"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}
	quad := ontoT3ObjectQuad(subject, "links", object, "extracted")

	var id string
	for day := 1; day <= 3; day++ {
		gotID := ontoPutQuad(t, db, namespace, quad,
			ontoT3Now.Add(time.Duration(day)*time.Hour))
		if id == "" {
			id = gotID
		}
		require.Equal(t, id, gotID, "re-put returns the same ID")
	}
	require.Equal(t, 1, ontoQuadCount(t, db, namespace), "one live quad record")
	require.Equal(t, 1, ontoT3EdgesHistoryCount(t, db, namespace),
		"edges history for the projected edge stays at version 1 across re-puts")
	require.Equal(t, []edges.Edge{{
		From:       onto.NodeKey(subject),
		To:         onto.NodeKey(object),
		Type:       "links",
		Provenance: "extracted",
	}}, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject)),
		"exactly one live projected edge after re-puts")
}
