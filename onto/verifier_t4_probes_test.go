package onto_test

// Verifier probes for T4 (correction round, GO-con-warnings):
// WA-1 edge-history churn (sync must not re-put an edge whose
// provenance is already the survivor's; a triple first stored
// by the replace itself ends with edges-history count 1),
// WA-3 by_container backfill limitation (documented pin),
// pruned-history fail-closed, and the collapsed-edge
// provenance flip pin. Helpers shared with replace_test.go /
// projections_test.go; no t.Parallel (process-global index
// registry), a unique namespace per test.

import (
	"errors"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/onto"
	"github.com/Seinra/gneiss/v2/records"
)

type ontoV4Assertor struct {
	quad onto.Quad
	id   string
}

// ontoV4ThreeAssertors builds three same-triple (subject,
// links, object) object quads from three containers, sorted by
// ID ascending via the independent oracle. Origins stay bound
// to each quad as constructed (origin-1/2/3 follow containers
// cont-v1/v2/v3), so rank min/mid/max is read off the sorted
// result rather than re-deriving anything from package code.
func ontoV4ThreeAssertors(t *testing.T) (onto.Node, onto.Node, []ontoV4Assertor) {
	t.Helper()
	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}
	assertors := []ontoV4Assertor{}
	containers := []string{"cont-v1", "cont-v2", "cont-v3"}
	origins := []string{"origin-1", "origin-2", "origin-3"}
	for position := range containers {
		quad := ontoT4ObjectQuad(subject, "links", object, origins[position], containers[position])
		assertors = append(assertors, ontoV4Assertor{quad: quad, id: ontoOracleID(t, quad)})
	}
	sort.Slice(assertors, func(i, j int) bool { return assertors[i].id < assertors[j].id })
	return subject, object, assertors
}

// ontoV4InsertAssertorsAscending inserts the assertors in ID
// order, so the max-ID quad is the last first-insert and its
// Origin initially wins the collapsed projected edge (PutQuad
// rule) — the state the replace sync must then correct.
func ontoV4InsertAssertorsAscending(t *testing.T, db *gneiss.DB, namespace string, assertors []ontoV4Assertor) {
	t.Helper()
	for _, assertor := range assertors {
		require.Equal(t, assertor.id,
			ontoPutQuad(t, db, namespace, assertor.quad, ontoT4SeedNow),
			"inserted quad ID must equal the oracle ID used for ranking")
	}
}

// WA-1 churn + probe 4 (collapsed provenance flip): removing
// assertors one by one must leave the edge provenance at the
// first live quad by ID, must NOT append an edges-history
// version when that provenance is already correct, and a
// triple first stored by a replace must end at history count 1.
func TestOntoV4ProbeEdgeHistoryChurnAndFlip(t *testing.T) {
	t.Run("provenance flip then no churn on unchanged survivor", func(t *testing.T) {
		db := ontoOpenDB(t)
		namespace := "t4vchurn"
		ontoRegister(t, namespace)

		subject, _, assertors := ontoV4ThreeAssertors(t)
		minAssertor := assertors[0]
		midAssertor := assertors[1]
		maxAssertor := assertors[2]
		ontoV4InsertAssertorsAscending(t, db, namespace, assertors)

		seededEdges := ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject))
		require.Len(t, seededEdges, 1, "three assertors collapse to one projected edge")
		require.Equal(t, maxAssertor.quad.Provenance.Origin, seededEdges[0].Provenance,
			"seeded edge carries last first-insert (max-ID) origin under PutQuad rule")
		historyAfterSeed := ontoT3EdgesHistoryCount(t, db, namespace)

		// Remove the max-ID assertor (probe 4 pin): provenance
		// flips to the min-ID survivor's Origin.
		result, errReplace := ontoT4Replace(t, db, namespace,
			maxAssertor.quad.Provenance.AssertingContainerID, "cont-vnext", nil, ontoT4ReplaceNow)
		require.NoError(t, errReplace)
		require.Equal(t, []string{maxAssertor.id}, result.TombstonedIDs)
		flippedEdges := ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject))
		require.Len(t, flippedEdges, 1)
		require.Equal(t, minAssertor.quad.Provenance.Origin, flippedEdges[0].Provenance,
			"after removing max-ID assertor, edge provenance is min-ID survivor Origin")
		historyAfterFlip := ontoT3EdgesHistoryCount(t, db, namespace)
		require.Equal(t, historyAfterSeed+1, historyAfterFlip,
			"provenance flip is exactly one new edges-history version")

		// Remove the middle assertor: the survivor (min) and
		// its Origin are unchanged, so the sync must not churn
		// — no edges.Put, no new history version (WA-1).
		resultMid, errReplace := ontoT4Replace(t, db, namespace,
			midAssertor.quad.Provenance.AssertingContainerID, "cont-vnext2", nil, ontoT4ResurrectNow)
		require.NoError(t, errReplace)
		require.Equal(t, []string{midAssertor.id}, resultMid.TombstonedIDs)
		unchangedEdges := ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject))
		require.Len(t, unchangedEdges, 1)
		require.Equal(t, minAssertor.quad.Provenance.Origin, unchangedEdges[0].Provenance,
			"edge provenance stays at the sole survivor's Origin")
		require.Equal(t, historyAfterFlip, ontoT3EdgesHistoryCount(t, db, namespace),
			"unchanged-provenance sync appends no edges-history version (WA-1)")

		_, foundMin := ontoGetQuad(t, db, namespace, minAssertor.id)
		require.True(t, foundMin, "min-ID assertor remains live throughout")
	})

	t.Run("new triple stored by replace ends at edges history 1", func(t *testing.T) {
		db := ontoOpenDB(t)
		namespace := "t4vnewtrip"
		ontoRegister(t, namespace)

		subject, object, _ := ontoV4ThreeAssertors(t)
		newQuad := ontoT4ObjectQuad(subject, "links", object, "origin-new", "cont-new")

		result, errReplace := ontoT4Replace(t, db, namespace, "cont-old-empty", "cont-new",
			[]onto.Quad{newQuad}, ontoT4ReplaceNow)
		require.NoError(t, errReplace)
		require.Equal(t, []string{ontoOracleID(t, newQuad)}, result.StoredIDs)
		require.Equal(t, []string{}, result.TombstonedIDs)

		edgesOut := ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject))
		require.Len(t, edgesOut, 1)
		require.Equal(t, "origin-new", edgesOut[0].Provenance)
		require.Equal(t, 1, ontoT3EdgesHistoryCount(t, db, namespace),
			"triple first stored by this replace has exactly one edges-history version (WA-1)")
	})
}

// Probe 4 (explicit pin): collapsed-edge provenance after a
// replace is the first live quad's Origin by ID — the flip
// from the max-ID assertor's origin to the min-ID survivor's.
func TestOntoV4ProbeCollapsedProvenanceFlip(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "t4vflip"
	ontoRegister(t, namespace)

	subject, _, assertors := ontoV4ThreeAssertors(t)
	minAssertor := assertors[0]
	maxAssertor := assertors[2]
	ontoV4InsertAssertorsAscending(t, db, namespace, assertors)

	require.Equal(t, maxAssertor.quad.Provenance.Origin,
		ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject))[0].Provenance,
		"before replace the collapsed edge carries max-ID origin (PutQuad last-wins)")

	_, errReplace := ontoT4Replace(t, db, namespace,
		maxAssertor.quad.Provenance.AssertingContainerID, "cont-vnext", nil, ontoT4ReplaceNow)
	require.NoError(t, errReplace)

	edgesOut := ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject))
	require.Len(t, edgesOut, 1)
	require.Equal(t, minAssertor.quad.Provenance.Origin, edgesOut[0].Provenance,
		"after replace the collapsed edge carries min-ID survivor Origin (replace rule)")

	_, foundMax := ontoGetQuad(t, db, namespace, maxAssertor.id)
	require.False(t, foundMax, "removed max-ID assertor is tombstoned out of the current view")
}

// WA-3 limitation pin (documented, accepted for greenfield):
// a quad written while by_container was NOT declared carries
// no by_container row; re-declaring the index does not backfill
// it, so ReplaceContainerQuads cannot see it — TombstonedIDs
// stays empty and the quad remains live. This pins the
// limitation stated in the package doc, it does not celebrate
// it as correct behavior.
func TestOntoV4ProbeByContainerBackfillLimitation(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "t4vbackfill"
	ontoRegister(t, namespace)

	// Simulate a pre-declaration write: drop only by_container,
	// then put the quad.
	index.Undefine(string(onto.OntoBucketName(namespace)), onto.IndexByContainer)
	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	quad := ontoT4LiteralQuad(subject, "title", "Alpha", "cont-a")
	quadID := ontoPutQuad(t, db, namespace, quad, ontoT4SeedNow)

	// Re-declare everything (the restart path). No backfill
	// mechanism exists in T4.
	onto.Register(namespace)

	result, errReplace := ontoT4Replace(t, db, namespace, "cont-a", "cont-a2", nil, ontoT4ReplaceNow)
	require.NoError(t, errReplace)
	require.NotNil(t, result.TombstonedIDs)
	require.Empty(t, result.TombstonedIDs,
		"WA-3 limitation: pre-declaration row is invisible to the by_container seek")

	_, found := ontoGetQuad(t, db, namespace, quadID)
	require.True(t, found, "WA-3 limitation: unindexed quad survives a replace of its container")

	hist, foundHist := ontoT4Historical(t, db, namespace, quadID)
	require.True(t, foundHist)
	require.True(t, hist.RetiredAt.IsZero(), "WA-3 limitation: quad historical view stays live")
	require.Empty(t, hist.SupersededBy)
}

// Probe 3: pruned retained history fails closed. After
// retiring a quad, deleting every history version for its
// record ULID (enumerated through the records envelope) makes
// GetQuadHistorical return ErrCorruptTombstone, found=false —
// never a fabricated payload.
func TestOntoV4ProbePrunedHistoryFailsClosed(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "t4vprune"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	quad := ontoT4LiteralQuad(subject, "title", "Alpha", "cont-a")
	quadID := ontoPutQuad(t, db, namespace, quad, ontoT4SeedNow)

	_, errReplace := ontoT4Replace(t, db, namespace, "cont-a", "cont-a2", nil, ontoT4ReplaceNow)
	require.NoError(t, errReplace)

	hist, foundHist := ontoT4Historical(t, db, namespace, quadID)
	require.True(t, foundHist, "retired quad resolves from retained history before pruning")
	require.Equal(t, "cont-a2", hist.SupersededBy)

	// Enumerate the quad record's history versions via the
	// records envelope (each value unmarshals to a Record whose
	// ID is the substrate ULID keying its history rows), then
	// delete them all — simulating substrate history pruning.
	historyBucketName := history.HistoryBucketName(string(onto.OntoBucketName(namespace)))
	var prunedKeys [][]byte
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket(historyBucketName)
		if bkt == nil {
			return nil
		}
		if errEnumerate := bkt.ForEach(func(key, value []byte) error {
			rec, errUnmarshal := records.Unmarshal(value)
			if errUnmarshal != nil {
				return errUnmarshal
			}
			if rec.ID.String() == "" {
				return nil
			}
			prunedKeys = append(prunedKeys, append([]byte(nil), key...))
			return nil
		}); errEnumerate != nil {
			return errEnumerate
		}
		for _, key := range prunedKeys {
			if errDelete := bkt.Delete(key); errDelete != nil {
				return errDelete
			}
		}
		return nil
	}))
	require.NotEmpty(t, prunedKeys, "seeded quad must have enumerated history versions to prune")

	var errHistorical error
	var foundAfter bool
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, foundAfter, errHistorical = onto.GetQuadHistorical(tx, namespace, quadID)
		return nil
	}))
	require.False(t, foundAfter, "pruned-history tombstone must not report found")
	require.Error(t, errHistorical)
	require.True(t, errors.Is(errHistorical, onto.ErrCorruptTombstone),
		"pruned retained history must fail closed with ErrCorruptTombstone, got %v", errHistorical)
}
