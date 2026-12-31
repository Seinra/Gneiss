package onto_test

// Durable verifier probes for T3 (correction round 2,
// GO-con-warnings WA-1/WA-2/WA-3): namespace-family isolation,
// oversized-put typing and boundaries, namespace fence,
// seek empty contract, collapsed-edge semantics,
// unregister/rebuild, adversarial literal keys, and the
// NUL-shift NodeKey regression. Helpers are shared with
// onto_test.go / projections_test.go / verifier_probes_test.go;
// no t.Parallel (process-global index registry).

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/edges"
	"github.com/Seinra/gneiss/v2/onto"
)

// ontoT3VProbeAttemptPut runs one PutQuad in the propagate
// pattern (error returned from the Update closure, rolling the
// tx back) or the swallow pattern (error captured, tx commits).
func ontoT3VProbeAttemptPut(t *testing.T, db *gneiss.DB, namespace string, quad onto.Quad, propagate bool) error {
	t.Helper()
	var errPut error
	errUpdate := db.Update(func(tx *gneiss.Tx) error {
		_, errPut = onto.PutQuad(tx, namespace, quad, ontoT3Now)
		if propagate {
			return errPut
		}
		return nil
	})
	if propagate {
		require.Error(t, errUpdate, "propagate pattern surfaces the put error from Update")
		return errUpdate
	}
	require.NoError(t, errUpdate)
	return errPut
}

func ontoT3VProbeEdgesOutErr(db *gneiss.DB, edgesNamespace, node string) ([]edges.Edge, error) {
	var out []edges.Edge
	var errSeek error
	_ = db.View(func(tx *gneiss.Tx) error {
		out, errSeek = edges.Out(tx, edgesNamespace, node)
		return nil
	})
	return out, errSeek
}

func ontoT3VProbeBySubjectErr(db *gneiss.DB, namespace string, subject onto.Node) ([]onto.StoredQuad, error) {
	var out []onto.StoredQuad
	var errSeek error
	_ = db.View(func(tx *gneiss.Tx) error {
		out, errSeek = onto.QuadsBySubject(tx, namespace, subject)
		return nil
	})
	return out, errSeek
}

func ontoT3VProbeHexDigest(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

// Probe 1: namespace family isolation — ns, ns_onto,
// ns_ontoedges, ns_onto_ontoedges never alias each other's
// quad or edges buckets, plus string-level derivation matrix.
func TestOntoV3ProbeNamespaceFamilyIsolation(t *testing.T) {
	matrix := []string{
		"probe", "probe_onto", "probe_ontoedges", "probe_onto_ontoedges",
		"probe_onto_onto", "x", "x_ontoedges_onto",
	}
	for _, a := range matrix {
		for _, b := range matrix {
			require.NotEqual(t, onto.EdgesNamespace(a), string(onto.OntoBucketName(b)),
				"EdgesNamespace(%q) must never equal OntoBucketName(%q)", a, b)
			if a != b {
				require.NotEqual(t, onto.EdgesNamespace(a), onto.EdgesNamespace(b),
					"EdgesNamespace must be injective: %q vs %q", a, b)
				require.NotEqual(t, string(onto.OntoBucketName(a)), string(onto.OntoBucketName(b)),
					"OntoBucketName must be injective: %q vs %q", a, b)
			}
		}
	}

	db := ontoOpenDB(t)
	namespaces := []string{"v3fam", "v3fam_onto", "v3fam_ontoedges", "v3fam_onto_ontoedges"}
	subjects := []onto.Node{
		{Universe: "wiki", ID: "fam-a"},
		{Universe: "wiki", ID: "fam-b"},
		{Universe: "wiki", ID: "fam-c"},
		{Universe: "wiki", ID: "fam-d"},
	}
	objects := []onto.Node{
		{Universe: "wiki", ID: "fam-obj-a"},
		{Universe: "wiki", ID: "fam-obj-b"},
		{Universe: "wiki", ID: "fam-obj-c"},
		{Universe: "wiki", ID: "fam-obj-d"},
	}
	origins := []string{"origin-a", "origin-b", "origin-c", "origin-d"}

	quads := make([]onto.Quad, len(namespaces))
	ids := make([]string, len(namespaces))
	for i, namespace := range namespaces {
		ontoRegister(t, namespace)
		quads[i] = ontoT3ObjectQuad(subjects[i], "links", objects[i], origins[i])
		ids[i] = ontoPutQuad(t, db, namespace, quads[i], ontoT3Now)
	}

	for i, namespace := range namespaces {
		stored, found := ontoGetQuad(t, db, namespace, ids[i])
		require.True(t, found, "GetQuad resolves in %q", namespace)
		ontoRequireQuadEqual(t, quads[i], stored.Quad)
		require.Equal(t, []edges.Edge{{
			From:       onto.NodeKey(subjects[i]),
			To:         onto.NodeKey(objects[i]),
			Type:       "links",
			Provenance: origins[i],
		}}, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subjects[i])),
			"edges of %q carry only their own projection", namespace)
		for j, other := range namespaces {
			if i == j {
				continue
			}
			_, foundOther := ontoGetQuad(t, db, namespace, ids[j])
			require.False(t, foundOther, "%q must not resolve quad of %q", namespace, other)
			require.Empty(t, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subjects[j])),
				"edges of %q must not carry subject of %q", namespace, other)
			require.Empty(t, ontoT3BySubject(t, db, namespace, subjects[j]),
				"seeks of %q must not carry subject of %q", namespace, other)
		}
	}
}

// Probe 2: oversized puts fail wrapping onto.ErrFieldTooLarge
// (never the substrate sentinel), leave quad+history counts
// unchanged under propagate and swallow patterns; exact-fit
// boundaries succeed; a 40000-char literal value round-trips.
func TestOntoV3ProbeOversizedPuts(t *testing.T) {
	shortSubject := onto.Node{Universe: "wiki", ID: "seed-subj"}
	shortObject := onto.Node{Universe: "wiki", ID: "seed-obj"}

	failureCases := []struct {
		name string
		quad onto.Quad
	}{
		{"huge subject", ontoT3LiteralQuad(
			onto.Node{Universe: "wiki", ID: strings.Repeat("s", gneiss.MaxKeySize)},
			"title", "v", "", "")},
		{"huge predicate", ontoT3ObjectQuad(shortSubject,
			strings.Repeat("p", gneiss.MaxKeySize+1), shortObject, "extracted")},
		{"huge object", ontoT3ObjectQuad(shortSubject, "links",
			onto.Node{Universe: "wiki", ID: strings.Repeat("o", gneiss.MaxKeySize)}, "extracted")},
		{"huge literal predicate", ontoT3LiteralQuad(shortSubject,
			strings.Repeat("p", gneiss.MaxKeySize-10), "v", "", "")},
		{"literal predicate at MaxKeySize-64", ontoT3LiteralQuad(shortSubject,
			strings.Repeat("p", gneiss.MaxKeySize-64), "v", "", "")},
		{"subject NodeKey one byte over limit", ontoT3ObjectQuad(
			onto.Node{Universe: "w", ID: strings.Repeat("s", gneiss.MaxKeySize-3)},
			"links", shortObject, "extracted")},
	}
	for _, tc := range failureCases {
		t.Run(tc.name, func(t *testing.T) {
			db := ontoOpenDB(t)
			namespace := "v3over"
			ontoRegister(t, namespace)

			seedQuad := ontoT3ObjectQuad(
				onto.Node{Universe: "wiki", ID: "seed"}, "links",
				onto.Node{Universe: "wiki", ID: "seed-target"}, "extracted")
			ontoPutQuad(t, db, namespace, seedQuad, ontoT3Now)
			require.Equal(t, 1, ontoQuadCount(t, db, namespace))
			require.Equal(t, 1, ontoProbeHistoryCount(t, db, namespace))

			for _, propagate := range []bool{true, false} {
				errPut := ontoT3VProbeAttemptPut(t, db, namespace, tc.quad, propagate)
				require.Error(t, errPut, "oversized put must fail (propagate=%v)", propagate)
				require.True(t, errors.Is(errPut, onto.ErrFieldTooLarge),
					"error must wrap onto.ErrFieldTooLarge, got %v", errPut)
				require.Equal(t, 1, ontoQuadCount(t, db, namespace),
					"quad count unchanged (propagate=%v)", propagate)
				require.Equal(t, 1, ontoProbeHistoryCount(t, db, namespace),
					"history count unchanged (propagate=%v)", propagate)
				require.Len(t, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(seedQuad.Subject)), 1,
					"seeded edge unchanged (propagate=%v)", propagate)
			}
		})
	}

	t.Run("literal predicate at MaxKeySize-65 succeeds", func(t *testing.T) {
		db := ontoOpenDB(t)
		namespace := "v3overfit"
		ontoRegister(t, namespace)
		predicate := strings.Repeat("p", gneiss.MaxKeySize-65)
		id := ontoPutQuad(t, db, namespace,
			ontoT3LiteralQuad(shortSubject, predicate, "v", "", ""), ontoT3Now)
		ontoT3RequireSeekIDs(t, []string{id}, ontoT3ByLiteral(t, db, namespace, predicate, "v"))
		ontoT3RequireSeekIDs(t, []string{id}, ontoT3ByPredicate(t, db, namespace, predicate))
	})

	t.Run("subject NodeKey exactly MaxKeySize succeeds", func(t *testing.T) {
		db := ontoOpenDB(t)
		namespace := "v3overexact"
		ontoRegister(t, namespace)
		// WA-1 encoding: "1" + NUL + "w" + NUL + ID = 4 + len(ID).
		subject := onto.Node{Universe: "w", ID: strings.Repeat("s", gneiss.MaxKeySize-4)}
		require.Len(t, onto.NodeKey(subject), gneiss.MaxKeySize,
			"fixture NodeKey sits exactly at the limit")
		id := ontoPutQuad(t, db, namespace,
			ontoT3ObjectQuad(subject, "links", shortObject, "extracted"), ontoT3Now)
		ontoT3RequireSeekIDs(t, []string{id}, ontoT3BySubject(t, db, namespace, subject))
		require.Len(t, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject)), 1,
			"exact-fit subject still projects its edge")
	})

	t.Run("40k literal value stores and seeks", func(t *testing.T) {
		db := ontoOpenDB(t)
		namespace := "v3overlong"
		ontoRegister(t, namespace)
		longValue := strings.Repeat("v", 40000)
		id := ontoPutQuad(t, db, namespace,
			ontoT3LiteralQuad(shortSubject, "big", longValue, "", ""), ontoT3Now)
		ontoT3RequireSeekIDs(t, []string{id}, ontoT3ByLiteral(t, db, namespace, "big", longValue))
	})
}

// Probe 3: namespace fence boundary — len MaxKeySize-10 works
// end-to-end; MaxKeySize-9 panics in Register.
func TestOntoV3ProbeNamespaceFenceBoundary(t *testing.T) {
	db := ontoOpenDB(t)
	goodNamespace := strings.Repeat("n", gneiss.MaxKeySize-10)
	onto.Register(goodNamespace)
	defer onto.Unregister(goodNamespace)

	subject := onto.Node{Universe: "wiki", ID: "fence-subj"}
	object := onto.Node{Universe: "wiki", ID: "fence-obj"}
	quad := ontoT3ObjectQuad(subject, "links", object, "extracted")
	id := ontoPutQuad(t, db, goodNamespace, quad, ontoT3Now)
	stored, found := ontoGetQuad(t, db, goodNamespace, id)
	require.True(t, found, "MaxKeySize-10 namespace works end-to-end")
	ontoRequireQuadEqual(t, quad, stored.Quad)
	require.Len(t, ontoT3EdgesOut(t, db, goodNamespace, onto.NodeKey(subject)), 1,
		"edges namespace at exactly MaxKeySize works")

	badNamespace := strings.Repeat("n", gneiss.MaxKeySize-9)
	require.Panics(t, func() { onto.Register(badNamespace) },
		"MaxKeySize-9 namespace must panic in Register (derived edges name over limit)")
}

// Probe 4: seek empty contract — all five seeks return a
// non-nil empty slice and nil error for unknown, empty,
// oversize, and zero queries.
func TestOntoV3ProbeSeekEmptyContract(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "v3empty"
	ontoRegister(t, namespace)

	shortSubject := onto.Node{Universe: "wiki", ID: "some-subj"}
	shortObject := onto.Node{Universe: "wiki", ID: "some-obj"}
	cases := []struct {
		name string
		got  func() []onto.StoredQuad
	}{
		{"subject unknown", func() []onto.StoredQuad {
			return ontoT3BySubject(t, db, namespace, onto.Node{Universe: "wiki", ID: "nope"})
		}},
		{"subject zero", func() []onto.StoredQuad {
			return ontoT3BySubject(t, db, namespace, onto.Node{})
		}},
		{"subject empty id", func() []onto.StoredQuad {
			return ontoT3BySubject(t, db, namespace, onto.Node{Universe: "wiki"})
		}},
		{"subject oversize", func() []onto.StoredQuad {
			return ontoT3BySubject(t, db, namespace,
				onto.Node{Universe: "wiki", ID: strings.Repeat("s", gneiss.MaxKeySize+1)})
		}},
		{"predicate unknown", func() []onto.StoredQuad {
			return ontoT3ByPredicate(t, db, namespace, "nope")
		}},
		{"predicate empty", func() []onto.StoredQuad {
			return ontoT3ByPredicate(t, db, namespace, "")
		}},
		{"predicate oversize", func() []onto.StoredQuad {
			return ontoT3ByPredicate(t, db, namespace, strings.Repeat("p", gneiss.MaxKeySize+1))
		}},
		{"object unknown", func() []onto.StoredQuad {
			return ontoT3ByObject(t, db, namespace, onto.Node{Universe: "wiki", ID: "nope"})
		}},
		{"object zero", func() []onto.StoredQuad {
			return ontoT3ByObject(t, db, namespace, onto.Node{})
		}},
		{"object oversize", func() []onto.StoredQuad {
			return ontoT3ByObject(t, db, namespace,
				onto.Node{Universe: "wiki", ID: strings.Repeat("o", gneiss.MaxKeySize+1)})
		}},
		{"literal unknown pair", func() []onto.StoredQuad {
			return ontoT3ByLiteral(t, db, namespace, "nope", "nope")
		}},
		{"literal empty predicate", func() []onto.StoredQuad {
			return ontoT3ByLiteral(t, db, namespace, "", "v")
		}},
		{"literal empty value", func() []onto.StoredQuad {
			return ontoT3ByLiteral(t, db, namespace, "score", "")
		}},
		{"literal oversize predicate", func() []onto.StoredQuad {
			return ontoT3ByLiteral(t, db, namespace, strings.Repeat("p", gneiss.MaxKeySize+1), "v")
		}},
		{"literal long value", func() []onto.StoredQuad {
			return ontoT3ByLiteral(t, db, namespace, "score", strings.Repeat("v", 40000))
		}},
		{"triple unknown", func() []onto.StoredQuad {
			return ontoT3ByTriple(t, db, namespace, shortSubject, "nope", shortObject)
		}},
		{"triple zero", func() []onto.StoredQuad {
			return ontoT3ByTriple(t, db, namespace, onto.Node{}, "", onto.Node{})
		}},
		{"triple oversize subject", func() []onto.StoredQuad {
			return ontoT3ByTriple(t, db, namespace,
				onto.Node{Universe: "wiki", ID: strings.Repeat("s", gneiss.MaxKeySize+1)},
				"links", shortObject)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.got()
			require.NotNil(t, got, "seek must return a non-nil slice")
			require.Empty(t, got, "seek miss must be empty")
		})
	}
}

// Probe 5: collapsed edge — distinct quads sharing (From, To,
// Type) share one live edge; the last first-insert's Provenance
// wins (edge history 2); re-putting the earlier quad rewrites
// nothing. Records remain canonical (two quads, triple view 2).
func TestOntoV3ProbeCollapsedEdge(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "v3collapse"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}
	first := ontoT3ObjectQuad(subject, "links", object, "extracted")
	first.Provenance.AssertingContainerID = "cont-1"
	second := ontoCloneQuad(first)
	second.Provenance.Origin = "asserted"
	second.Provenance.AssertingContainerID = "cont-2"
	second.Provenance.RecordedAt = ontoT3Now.Add(time.Hour)

	firstID := ontoPutQuad(t, db, namespace, first, ontoT3Now)
	secondID := ontoPutQuad(t, db, namespace, second, ontoT3Now)
	require.NotEqual(t, firstID, secondID, "collapsed SPO quads keep distinct identities")
	require.Equal(t, 2, ontoQuadCount(t, db, namespace), "records remain canonical: two quad records")

	wantEdge := []edges.Edge{{
		From:       onto.NodeKey(subject),
		To:         onto.NodeKey(object),
		Type:       "links",
		Provenance: "asserted",
	}}
	require.Equal(t, wantEdge, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject)),
		"one live collapsed edge, last first-insert provenance wins")
	require.Equal(t, 2, ontoT3EdgesHistoryCount(t, db, namespace),
		"edge history: first insert + one replace")
	ontoT3RequireSeekIDs(t, []string{firstID, secondID},
		ontoT3ByTriple(t, db, namespace, subject, "links", object))

	require.Equal(t, firstID, ontoPutQuad(t, db, namespace, first, ontoT3Now.Add(2*time.Hour)),
		"re-put of the earlier quad returns its ID")
	require.Equal(t, wantEdge, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject)),
		"re-put of the earlier quad rewrites no edge provenance")
	require.Equal(t, 2, ontoT3EdgesHistoryCount(t, db, namespace),
		"re-put of the earlier quad appends no edge history")
}

// Probe 6: Unregister/rebuild — after Unregister, onto seeks,
// edges seeks, and GetQuad all error; re-Register restores
// reads and projection on new puts.
func TestOntoV3ProbeUnregisterRebuild(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "v3unreg"
	ontoRegister(t, namespace)

	first := ontoT3ObjectQuad(
		onto.Node{Universe: "wiki", ID: "first-subj"}, "links",
		onto.Node{Universe: "wiki", ID: "first-obj"}, "extracted")
	firstID := ontoPutQuad(t, db, namespace, first, ontoT3Now)
	require.Len(t, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(first.Subject)), 1)

	onto.Unregister(namespace)
	_, errSeek := ontoT3VProbeBySubjectErr(db, namespace, first.Subject)
	require.Error(t, errSeek, "onto seek after Unregister must fail closed")
	_, _, errGet := ontoProbeGetQuadErr(t, db, namespace, firstID)
	require.Error(t, errGet, "GetQuad after Unregister must fail closed")
	_, errEdges := ontoT3VProbeEdgesOutErr(db, onto.EdgesNamespace(namespace), onto.NodeKey(first.Subject))
	require.Error(t, errEdges, "edges.Out after Unregister must fail closed")

	onto.Register(namespace)
	stored, found := ontoGetQuad(t, db, namespace, firstID)
	require.True(t, found, "GetQuad resolves again after re-Register")
	ontoRequireQuadEqual(t, first, stored.Quad)
	require.Len(t, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(first.Subject)), 1,
		"persisted edge resolves again after re-Register")

	second := ontoT3ObjectQuad(
		onto.Node{Universe: "wiki", ID: "second-subj"}, "links",
		onto.Node{Universe: "wiki", ID: "second-obj"}, "asserted")
	ontoPutQuad(t, db, namespace, second, ontoT3Now)
	require.Equal(t, []edges.Edge{{
		From:       onto.NodeKey(second.Subject),
		To:         onto.NodeKey(*second.Object),
		Type:       "links",
		Provenance: "asserted",
	}}, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(second.Subject)),
		"projection restored on new puts after re-Register")
}

// Probe 7: literal key adversarial pairs — predicates/values
// with embedded, leading, and trailing NULs and digest-shaped
// values stay distinct across 8 stored quads and 12 seeks.
func TestOntoV3ProbeLiteralAdversarialPairs(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "v3litadv"
	ontoRegister(t, namespace)

	subjOf := func(id string) onto.Node { return onto.Node{Universe: "wiki", ID: id} }
	stored := []struct{ predicate, value string }{
		{"score", "a\x00b"},                        // 0 embedded NUL value
		{"score\x00x", "y"},                        // 1 embedded NUL predicate
		{"score", "x\x00y"},                        // 2 separator split the other way
		{"score", "\x00lead"},                      // 3 leading NUL value
		{"score", "trail\x00"},                     // 4 trailing NUL value
		{"score\x00", "z"},                         // 5 trailing NUL predicate
		{"score", ontoT3VProbeHexDigest("")},       // 6 digest-shaped value
		{"score", ontoT3VProbeHexDigest("a\x00b")}, // 7 digest of quad 0's value
	}
	ids := make([]string, len(stored))
	for i, entry := range stored {
		subjectIDs := []string{"adv-0", "adv-1", "adv-2", "adv-3", "adv-4", "adv-5", "adv-6", "adv-7"}
		ids[i] = ontoPutQuad(t, db, namespace,
			ontoT3LiteralQuad(subjOf(subjectIDs[i]), entry.predicate, entry.value, "", ""), ontoT3Now)
	}
	require.Equal(t, 8, ontoQuadCount(t, db, namespace), "8 distinct stored literal quads")

	cases := []struct {
		name      string
		predicate string
		value     string
		want      []string
	}{
		{"embedded NUL value", "score", "a\x00b", []string{ids[0]}},
		{"embedded NUL predicate", "score\x00x", "y", []string{ids[1]}},
		{"separator split the other way", "score", "x\x00y", []string{ids[2]}},
		{"leading NUL value", "score", "\x00lead", []string{ids[3]}},
		{"trailing NUL value", "score", "trail\x00", []string{ids[4]}},
		{"trailing NUL predicate", "score\x00", "z", []string{ids[5]}},
		{"digest-shaped value empty-string hash", "score", ontoT3VProbeHexDigest(""), []string{ids[6]}},
		{"digest of quad 0 value is its own value", "score", ontoT3VProbeHexDigest("a\x00b"), []string{ids[7]}},
		{"quad 1 value under plain predicate", "score", "y", []string{}},
		{"leading NUL predicate is distinct", "\x00score", "v", []string{}},
		{"value prefix does not match", "score", "a", []string{}},
		{"predicate split at NUL does not match", "score", "x", []string{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ontoT3RequireSeekIDs(t, tc.want,
				ontoT3ByLiteral(t, db, namespace, tc.predicate, tc.value))
		})
	}
}

// Probe 8 (WA-1): NUL-shift NodeKey regression — a stored
// (U="a", ID="b\x00c") endpoint must never match the shifted
// query (U="a\x00b", ID="c") in by-subject seek or edges.Out,
// nor the shifted object side in by-object/triple/edges.In.
func TestOntoV3ProbeNodeKeyNulShift(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "v3nulshift"
	ontoRegister(t, namespace)

	storedSubject := onto.Node{Universe: "a", ID: "b\x00c"}
	shiftedSubject := onto.Node{Universe: "a\x00b", ID: "c"}

	storedObject := onto.Node{Universe: "wiki", ID: "wiki://beta"}
	quad := ontoT3ObjectQuad(storedSubject, "links", storedObject, "extracted")
	id := ontoPutQuad(t, db, namespace, quad, ontoT3Now)

	ontoT3RequireSeekIDs(t, []string{id}, ontoT3BySubject(t, db, namespace, storedSubject))
	require.Empty(t, ontoT3BySubject(t, db, namespace, shiftedSubject),
		"shifted subject query must not match the stored quad")
	require.Equal(t, []edges.Edge{{
		From:       onto.NodeKey(storedSubject),
		To:         onto.NodeKey(storedObject),
		Type:       "links",
		Provenance: "extracted",
	}}, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(storedSubject)))
	require.Empty(t, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(shiftedSubject)),
		"edges.Out under the shifted key must be empty")

	// Object side: same shift on the object endpoint.
	objectSubject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	storedObj := onto.Node{Universe: "a", ID: "b\x00c"}
	shiftedObj := onto.Node{Universe: "a\x00b", ID: "c"}
	quad2 := ontoT3ObjectQuad(objectSubject, "links", storedObj, "parsed")
	id2 := ontoPutQuad(t, db, namespace, quad2, ontoT3Now)

	ontoT3RequireSeekIDs(t, []string{id2}, ontoT3ByObject(t, db, namespace, storedObj))
	require.Empty(t, ontoT3ByObject(t, db, namespace, shiftedObj),
		"shifted object query must not match")
	ontoT3RequireSeekIDs(t, []string{id2},
		ontoT3ByTriple(t, db, namespace, objectSubject, "links", storedObj))
	require.Empty(t, ontoT3ByTriple(t, db, namespace, objectSubject, "links", shiftedObj),
		"shifted triple object must not match")
	require.Len(t, ontoT3EdgesIn(t, db, namespace, onto.NodeKey(storedObj)), 1)
	require.Empty(t, ontoT3EdgesIn(t, db, namespace, onto.NodeKey(shiftedObj)),
		"edges.In under the shifted key must be empty")

	// Encoding pins (after the behavioral asserts above).
	require.Equal(t, "1\x00a\x00b\x00c", onto.NodeKey(storedSubject),
		"NodeKey is Itoa(len(Universe)) + NUL + Universe + NUL + ID")
	require.Equal(t, "3\x00a\x00b\x00c", onto.NodeKey(shiftedSubject))
	require.NotEqual(t, onto.NodeKey(storedSubject), onto.NodeKey(shiftedSubject),
		"NUL-shifted endpoints have distinct keys")
}
