package onto_test

// T4 (S6, S4, S5, S8): atomic container replacement with
// tombstones — validate-first ReplaceContainerQuads,
// current/historical views, edge-projection sync, resurrection.
// Table-driven through the public onto/edges surface; no
// t.Parallel (process-global index registry), a unique
// namespace per test. Helpers from onto_test.go /
// projections_test.go are shared.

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

var ontoT4SeedNow = time.Date(2026, 8, 1, 10, 0, 0, 123456789, time.UTC)
var ontoT4ReplaceNow = time.Date(2026, 8, 2, 11, 30, 0, 987654321, time.UTC)
var ontoT4ResurrectNow = time.Date(2026, 8, 3, 12, 0, 0, 0, time.UTC)

func ontoT4ObjectQuad(subject onto.Node, predicate string, object onto.Node, origin, containerID string) onto.Quad {
	objectCopy := object
	return onto.Quad{
		Subject:   subject,
		Predicate: predicate,
		RawType:   predicate,
		Object:    &objectCopy,
		Graph:     subject.Universe,
		Provenance: onto.Provenance{
			Origin:               origin,
			AssertingContainerID: containerID,
			RecordedAt:           time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		},
		Status: "current",
	}
}

func ontoT4LiteralQuad(subject onto.Node, predicate, value, containerID string) onto.Quad {
	return onto.Quad{
		Subject:   subject,
		Predicate: predicate,
		RawType:   predicate,
		Literal:   &onto.Literal{Value: value},
		Graph:     subject.Universe,
		Provenance: onto.Provenance{
			Origin:               "extracted",
			AssertingContainerID: containerID,
			RecordedAt:           time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		},
		Status: "current",
	}
}

func ontoT4Replace(t *testing.T, db *gneiss.DB, namespace, oldContainerID, newContainerID string, quads []onto.Quad, now time.Time) (onto.ReplaceResult, error) {
	t.Helper()
	var result onto.ReplaceResult
	var errReplace error
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		result, errReplace = onto.ReplaceContainerQuads(tx, namespace, oldContainerID, newContainerID, quads, now)
		return nil
	}))
	return result, errReplace
}

func ontoT4Historical(t *testing.T, db *gneiss.DB, namespace, id string) (onto.HistoricalQuad, bool) {
	t.Helper()
	var out onto.HistoricalQuad
	var found bool
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errGet error
		out, found, errGet = onto.GetQuadHistorical(tx, namespace, id)
		return errGet
	}))
	return out, found
}

func ontoT4SortedIDs(ids ...string) []string {
	out := append([]string{}, ids...)
	sort.Strings(out)
	return out
}

// ontoT4StoreCounts snapshots every store a failed replace must
// leave byte-unchanged: quad records, quad history, projected
// edges, edge history, and tombstones.
func ontoT4StoreCounts(t *testing.T, db *gneiss.DB, namespace string) map[string]int {
	t.Helper()
	return map[string]int{
		"quads":         ontoQuadCount(t, db, namespace),
		"quadHistory":   ontoT3BucketCount(t, db, string(history.HistoryBucketName(string(onto.OntoBucketName(namespace))))),
		"edges":         ontoT3BucketCount(t, db, onto.EdgesNamespace(namespace)),
		"edgesHistory":  ontoT3EdgesHistoryCount(t, db, namespace),
		"tombstones":    ontoT3BucketCount(t, db, string(onto.TombstoneBucketName(namespace))),
		"bySubjectProj": len(ontoT3EdgesOut(t, db, namespace, onto.NodeKey(onto.Node{Universe: "wiki", ID: "wiki://alpha"}))),
	}
}

// Happy replace: container A is tombstoned and superseded by A';
// the same-triple quad from container B keeps the projected
// edge alive with B's origin (edge provenance is recomputed
// from the first live quad by ID, not left as A's).
func TestOntoReplaceContainerHappyPath(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "t4happy"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha", Kind: "page"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta", Kind: "page"}
	otherObject := onto.Node{Universe: "wiki", ID: "wiki://gamma", Kind: "page"}

	// q3 (container B) is inserted FIRST so the collapsed links
	// edge initially carries B's origin; inserting q1 (container
	// A) after it makes the edge carry A's origin. After
	// replacing A, the edge must fall back to B's origin.
	q3 := ontoT4ObjectQuad(subject, "links", object, "origin-b", "cont-b")
	q3ID := ontoPutQuad(t, db, namespace, q3, ontoT4SeedNow)

	q1 := ontoT4ObjectQuad(subject, "links", object, "origin-a", "cont-a")
	q1ID := ontoPutQuad(t, db, namespace, q1, ontoT4SeedNow)
	q2 := ontoT4LiteralQuad(subject, "title", "Alpha", "cont-a")
	q2ID := ontoPutQuad(t, db, namespace, q2, ontoT4SeedNow)

	require.Equal(t, []edges.Edge{{
		From: onto.NodeKey(subject), To: onto.NodeKey(object), Type: "links", Provenance: "origin-a",
	}}, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject)),
		"seeded collapsed edge carries last first-insert (A) provenance")

	q4 := ontoT4ObjectQuad(subject, "cites", otherObject, "origin-a2", "cont-a2")
	q4ID := ontoOracleID(t, q4)

	// Duplicate q4 in the new set dedupes to one StoredID.
	result, errReplace := ontoT4Replace(t, db, namespace, "cont-a", "cont-a2",
		[]onto.Quad{q4, ontoCloneQuad(q4)}, ontoT4ReplaceNow)
	require.NoError(t, errReplace)
	require.Equal(t, "cont-a2", result.SupersededBy)
	require.Equal(t, ontoT4SortedIDs(q1ID, q2ID), result.TombstonedIDs,
		"tombstoned set is exactly container A's live quads, sorted")
	require.Equal(t, []string{q4ID}, result.StoredIDs,
		"new set stores q4 once (duplicates dedupe), sorted")

	// Current view: tombstoned quads are invisible everywhere.
	for name, id := range map[string]string{"q1": q1ID, "q2": q2ID} {
		_, found := ontoGetQuad(t, db, namespace, id)
		require.False(t, found, "GetQuad(%s) must miss after tombstone", name)
	}
	ontoT3RequireSeekIDs(t, []string{q3ID, q4ID},
		ontoT3BySubject(t, db, namespace, subject))
	ontoT3RequireSeekIDs(t, []string{q3ID},
		ontoT3ByPredicate(t, db, namespace, "links"))
	ontoT3RequireSeekIDs(t, []string{q3ID},
		ontoT3ByObject(t, db, namespace, object))
	ontoT3RequireSeekIDs(t, []string{q3ID},
		ontoT3ByTriple(t, db, namespace, subject, "links", object))
	require.Empty(t, ontoT3ByLiteral(t, db, namespace, "title", "Alpha"),
		"literal index no longer resolves the tombstoned literal quad")

	storedQ4, foundQ4 := ontoGetQuad(t, db, namespace, q4ID)
	require.True(t, foundQ4)
	require.True(t, ontoT4ReplaceNow.Equal(storedQ4.IngestedAt),
		"new quad ingested_at is the replace now: want %v got %v", ontoT4ReplaceNow, storedQ4.IngestedAt)

	// The links edge survives on q3 (container B) with q3's
	// origin; the cites edge projects q4.
	require.Equal(t, []edges.Edge{
		{From: onto.NodeKey(subject), To: onto.NodeKey(object), Type: "links", Provenance: "origin-b"},
		{From: onto.NodeKey(subject), To: onto.NodeKey(otherObject), Type: "cites", Provenance: "origin-a2"},
	}, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject)),
		"collapsed edge provenance falls back to first live quad by ID (q3)")

	// Historical view: tombstoned quads keep their full payload
	// field-exact (Status included — tombstoning never rewrites
	// the payload, S5) with tombstone metadata attached.
	histQ1, foundHist := ontoT4Historical(t, db, namespace, q1ID)
	require.True(t, foundHist, "tombstoned q1 stays queryable historically")
	ontoRequireQuadEqual(t, q1, histQ1.Quad)
	require.Equal(t, q1ID, histQ1.ID)
	require.True(t, ontoT4SeedNow.Equal(histQ1.IngestedAt),
		"historical ingested_at is the last-live ingested_at: want %v got %v", ontoT4SeedNow, histQ1.IngestedAt)
	require.True(t, ontoT4ReplaceNow.Equal(histQ1.RetiredAt),
		"RetiredAt is the replace now: want %v got %v", ontoT4ReplaceNow, histQ1.RetiredAt)
	require.Equal(t, "cont-a2", histQ1.SupersededBy)

	histQ2, foundHist := ontoT4Historical(t, db, namespace, q2ID)
	require.True(t, foundHist)
	ontoRequireQuadEqual(t, q2, histQ2.Quad)
	require.Equal(t, "cont-a2", histQ2.SupersededBy)
	require.True(t, ontoT4ReplaceNow.Equal(histQ2.RetiredAt))

	// Live quads report live historical semantics.
	histQ3, foundHist := ontoT4Historical(t, db, namespace, q3ID)
	require.True(t, foundHist)
	ontoRequireQuadEqual(t, q3, histQ3.Quad)
	require.True(t, histQ3.RetiredAt.IsZero(), "live quad RetiredAt is zero")
	require.Empty(t, histQ3.SupersededBy, "live quad SupersededBy is empty")

	// Unknown ID is a clean historical miss.
	_, foundHist = ontoT4Historical(t, db, namespace, strings.Repeat("0", 64))
	require.False(t, foundHist)
}

// Atomicity: an invalid incoming quad (or oversize index key, or
// a read tx) refuses the whole replace before any tombstone,
// put, index, or edge mutation — every store count is
// identical before and after, and the old quads stay live.
func TestOntoReplaceAtomicityValidationFirst(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "t4atom"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}

	q1 := ontoT4ObjectQuad(subject, "links", object, "origin-a", "cont-a")
	q1ID := ontoPutQuad(t, db, namespace, q1, ontoT4SeedNow)
	q2 := ontoT4LiteralQuad(subject, "title", "Alpha", "cont-a")
	q2ID := ontoPutQuad(t, db, namespace, q2, ontoT4SeedNow)
	q3 := ontoT4ObjectQuad(subject, "links", object, "origin-b", "cont-b")
	q3ID := ontoPutQuad(t, db, namespace, q3, ontoT4SeedNow)

	baseline := ontoT4StoreCounts(t, db, namespace)
	baselineEdges := ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject))

	validNew := ontoT4LiteralQuad(subject, "title", "Alpha Two", "cont-a2")
	bothSet := ontoT4ObjectQuad(subject, "cites", object, "origin-a2", "cont-a2")
	bothSet.Literal = &onto.Literal{Value: "x"}
	oversizeSubject := ontoT4ObjectQuad(
		onto.Node{Universe: "wiki", ID: strings.Repeat("s", gneiss.MaxKeySize)},
		"links", object, "origin-a2", "cont-a2")

	cases := []struct {
		name         string
		quads        []onto.Quad
		wantSentinel error
	}{
		{"both object and literal", []onto.Quad{validNew, bothSet}, onto.ErrInvalidQuad},
		{"oversize subject index key", []onto.Quad{oversizeSubject}, onto.ErrFieldTooLarge},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, errReplace := ontoT4Replace(t, db, namespace, "cont-a", "cont-a2", tc.quads, ontoT4ReplaceNow)
			require.Error(t, errReplace)
			require.True(t, errors.Is(errReplace, tc.wantSentinel),
				"error must wrap %v, got %v", tc.wantSentinel, errReplace)
			require.Equal(t, baseline, ontoT4StoreCounts(t, db, namespace),
				"rejected replace leaves records, history, edges, tombstones unchanged")
			require.Equal(t, baselineEdges, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject)),
				"rejected replace leaves projected edges unchanged")
		})
	}

	// Read-tx replace refuses with ErrTxNotWritable, unchanged.
	var errReadTx error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errReadTx = onto.ReplaceContainerQuads(tx, namespace, "cont-a", "cont-a2",
			[]onto.Quad{validNew}, ontoT4ReplaceNow)
		return nil
	}))
	require.True(t, errors.Is(errReadTx, onto.ErrTxNotWritable),
		"read-tx replace must wrap ErrTxNotWritable, got %v", errReadTx)
	require.Equal(t, baseline, ontoT4StoreCounts(t, db, namespace))

	// Old quads are still live in both views.
	for name, id := range map[string]string{"q1": q1ID, "q2": q2ID, "q3": q3ID} {
		_, found := ontoGetQuad(t, db, namespace, id)
		require.True(t, found, "%s must still be live after rejected replaces", name)
		hist, foundHist := ontoT4Historical(t, db, namespace, id)
		require.True(t, foundHist)
		require.True(t, hist.RetiredAt.IsZero(), "%s historical view stays live", name)
		require.Empty(t, hist.SupersededBy)
	}
}

// Resurrection: a new-set quad byte-identical to a tombstoned
// quad comes back live under the same ID with a fresh
// ingested_at. Design pin: a re-put quad's historical view is
// the LIVE view (RetiredAt zero, SupersededBy empty, fresh
// ingested_at) — its tombstone was cleared on resurrection, so
// a later tombstone of the same payload records fresh
// retired_at/superseded_by for the new incarnation.
func TestOntoReplaceResurrection(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "t4resur"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}

	q1 := ontoT4ObjectQuad(subject, "links", object, "origin-a", "cont-a")
	q1ID := ontoPutQuad(t, db, namespace, q1, ontoT4SeedNow)
	q2 := ontoT4LiteralQuad(subject, "title", "Alpha", "cont-a")
	q2ID := ontoPutQuad(t, db, namespace, q2, ontoT4SeedNow)

	q5 := ontoT4LiteralQuad(subject, "title", "Beta", "cont-a2")

	result, errReplace := ontoT4Replace(t, db, namespace, "cont-a", "cont-a2",
		[]onto.Quad{ontoCloneQuad(q1), q5}, ontoT4ReplaceNow)
	require.NoError(t, errReplace)
	require.Equal(t, ontoT4SortedIDs(q1ID, q2ID), result.TombstonedIDs,
		"q1 is tombstoned by the replace even though it resurrects")
	require.Equal(t, ontoT4SortedIDs(q1ID, ontoOracleID(t, q5)), result.StoredIDs)

	stored, found := ontoGetQuad(t, db, namespace, q1ID)
	require.True(t, found, "resurrected quad is live in the current view under the same ID")
	ontoRequireQuadEqual(t, q1, stored.Quad)
	require.True(t, ontoT4ReplaceNow.Equal(stored.IngestedAt),
		"resurrection carries fresh ingested_at: want %v got %v", ontoT4ReplaceNow, stored.IngestedAt)

	// Historical view of a resurrected quad: live semantics.
	hist, foundHist := ontoT4Historical(t, db, namespace, q1ID)
	require.True(t, foundHist)
	ontoRequireQuadEqual(t, q1, hist.Quad)
	require.True(t, hist.RetiredAt.IsZero(), "resurrected quad historical view is live (RetiredAt zero)")
	require.Empty(t, hist.SupersededBy, "resurrected quad historical view is live (SupersededBy empty)")
	require.True(t, ontoT4ReplaceNow.Equal(hist.IngestedAt))

	// The non-resurrected tombstone from the same replace stands.
	histQ2, foundHist := ontoT4Historical(t, db, namespace, q2ID)
	require.True(t, foundHist)
	require.Equal(t, "cont-a2", histQ2.SupersededBy)
	require.True(t, ontoT4ReplaceNow.Equal(histQ2.RetiredAt))

	// q1's payload still asserts cont-a, so replacing cont-a
	// again tombstones the resurrected incarnation with FRESH
	// metadata (the previous tombstone was cleared on
	// resurrection; first-tombstone-wins applies per live
	// incarnation, not per identity forever).
	resultSecond, errReplace := ontoT4Replace(t, db, namespace, "cont-a", "cont-a3",
		nil, ontoT4ResurrectNow)
	require.NoError(t, errReplace)
	require.Equal(t, []string{q1ID}, resultSecond.TombstonedIDs)
	histAgain, foundHist := ontoT4Historical(t, db, namespace, q1ID)
	require.True(t, foundHist)
	require.Equal(t, "cont-a3", histAgain.SupersededBy)
	require.True(t, ontoT4ResurrectNow.Equal(histAgain.RetiredAt))
	require.True(t, ontoT4ReplaceNow.Equal(histAgain.IngestedAt),
		"historical ingested_at is the resurrected incarnation's stamp")
}

// Pure retire: an empty new set tombstones every live quad of
// the old container and stores none. A second replace of the
// same (now empty) container tombstones nothing and does NOT
// rewrite the first tombstones (first tombstone wins). Quads
// with an empty AssertingContainerID index nothing and are
// never replaced.
func TestOntoReplacePureRetire(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "t4retire"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}

	q1 := ontoT4ObjectQuad(subject, "links", object, "origin-a", "cont-a")
	q1ID := ontoPutQuad(t, db, namespace, q1, ontoT4SeedNow)
	q2 := ontoT4LiteralQuad(subject, "title", "Alpha", "cont-a")
	q2ID := ontoPutQuad(t, db, namespace, q2, ontoT4SeedNow)
	qNoContainer := ontoT4LiteralQuad(subject, "title", "Orphan", "")
	qNoContainerID := ontoPutQuad(t, db, namespace, qNoContainer, ontoT4SeedNow)

	result, errReplace := ontoT4Replace(t, db, namespace, "cont-a", "cont-retired",
		nil, ontoT4ReplaceNow)
	require.NoError(t, errReplace)
	require.Equal(t, "cont-retired", result.SupersededBy)
	require.Equal(t, ontoT4SortedIDs(q1ID, q2ID), result.TombstonedIDs)
	require.NotNil(t, result.StoredIDs, "StoredIDs must be non-nil on pure retire")
	require.Empty(t, result.StoredIDs)

	_, found := ontoGetQuad(t, db, namespace, qNoContainerID)
	require.True(t, found, "quad with empty AssertingContainerID is never replaced")

	second, errReplace := ontoT4Replace(t, db, namespace, "cont-a", "cont-other",
		nil, ontoT4ResurrectNow)
	require.NoError(t, errReplace)
	require.NotNil(t, second.TombstonedIDs)
	require.Empty(t, second.TombstonedIDs,
		"already-tombstoned quads are not in the live set of a second replace")

	hist, foundHist := ontoT4Historical(t, db, namespace, q1ID)
	require.True(t, foundHist)
	require.Equal(t, "cont-retired", hist.SupersededBy,
		"first tombstone wins: second replace does not rewrite superseded_by")
	require.True(t, ontoT4ReplaceNow.Equal(hist.RetiredAt),
		"first tombstone wins: second replace does not rewrite retired_at")
}

// Last-triple edge deletion: replacing the only container
// asserting a triple removes its projected edge; re-asserting
// the same triple under the new container re-projects it.
func TestOntoReplaceLastTripleEdgeDeletion(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "t4edge"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}
	other := onto.Node{Universe: "wiki", ID: "wiki://gamma"}

	q1 := ontoT4ObjectQuad(subject, "links", object, "origin-a", "cont-a")
	ontoPutQuad(t, db, namespace, q1, ontoT4SeedNow)
	require.Len(t, ontoT3EdgesByType(t, db, namespace, "links"), 1)

	// Replace A with a different triple: the links edge (only
	// asserted by A) must disappear.
	qOther := ontoT4ObjectQuad(subject, "cites", other, "origin-a2", "cont-a2")
	_, errReplace := ontoT4Replace(t, db, namespace, "cont-a", "cont-a2",
		[]onto.Quad{qOther}, ontoT4ReplaceNow)
	require.NoError(t, errReplace)
	require.Empty(t, ontoT3EdgesByType(t, db, namespace, "links"),
		"last-triple edge is deleted when its only asserting container is replaced")
	require.Empty(t, ontoT3EdgesIn(t, db, namespace, onto.NodeKey(object)))
	require.Equal(t, []edges.Edge{{
		From: onto.NodeKey(subject), To: onto.NodeKey(other), Type: "cites", Provenance: "origin-a2",
	}}, ontoT3EdgesOut(t, db, namespace, onto.NodeKey(subject)))

	// Re-assert the original triple under the new container:
	// the edge re-projects with the new quad's origin.
	qReasserted := ontoT4ObjectQuad(subject, "links", object, "origin-a3", "cont-a3")
	_, errReplace = ontoT4Replace(t, db, namespace, "cont-a2", "cont-a3",
		[]onto.Quad{qReasserted}, ontoT4ResurrectNow)
	require.NoError(t, errReplace)
	require.Equal(t, []edges.Edge{{
		From: onto.NodeKey(subject), To: onto.NodeKey(object), Type: "links", Provenance: "origin-a3",
	}}, ontoT3EdgesByType(t, db, namespace, "links"),
		"re-asserted triple re-projects its edge")
}

// Empty old/new container IDs refuse with the package sentinel
// and leave the store unchanged.
func TestOntoReplaceEmptyContainerIDs(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "t4empty"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}
	q1 := ontoT4ObjectQuad(subject, "links", object, "origin-a", "cont-a")
	q1ID := ontoPutQuad(t, db, namespace, q1, ontoT4SeedNow)

	baseline := ontoT4StoreCounts(t, db, namespace)

	cases := []struct {
		name           string
		oldContainerID string
		newContainerID string
	}{
		{"empty old", "", "cont-a2"},
		{"empty new", "cont-a", ""},
		{"both empty", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, errReplace := ontoT4Replace(t, db, namespace, tc.oldContainerID, tc.newContainerID,
				[]onto.Quad{ontoT4LiteralQuad(subject, "title", "X", "cont-a2")}, ontoT4ReplaceNow)
			require.Error(t, errReplace)
			require.True(t, errors.Is(errReplace, onto.ErrEmptyContainerID),
				"error must wrap ErrEmptyContainerID, got %v", errReplace)
			require.Equal(t, baseline, ontoT4StoreCounts(t, db, namespace),
				"empty-container replace leaves the store unchanged")
		})
	}

	_, found := ontoGetQuad(t, db, namespace, q1ID)
	require.True(t, found, "seeded quad stays live after rejected replaces")
}

// In-place edit (new == old) is allowed: live quads of the
// container are tombstoned with superseded_by recording that
// same container id, identical quads resurrect, others stay
// historical.
func TestOntoReplaceInPlaceSameContainer(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "t4inplace"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}

	q1 := ontoT4ObjectQuad(subject, "links", object, "origin-a", "cont-a")
	q1ID := ontoPutQuad(t, db, namespace, q1, ontoT4SeedNow)
	q2 := ontoT4LiteralQuad(subject, "title", "Alpha", "cont-a")
	q2ID := ontoPutQuad(t, db, namespace, q2, ontoT4SeedNow)

	q3 := ontoT4LiteralQuad(subject, "title", "Alpha v2", "cont-a")

	result, errReplace := ontoT4Replace(t, db, namespace, "cont-a", "cont-a",
		[]onto.Quad{ontoCloneQuad(q1), q3}, ontoT4ReplaceNow)
	require.NoError(t, errReplace)
	require.Equal(t, "cont-a", result.SupersededBy,
		"in-place edit records the same container id as superseded_by")
	require.Equal(t, ontoT4SortedIDs(q1ID, q2ID), result.TombstonedIDs)
	require.Equal(t, ontoT4SortedIDs(q1ID, ontoOracleID(t, q3)), result.StoredIDs)

	stored, found := ontoGetQuad(t, db, namespace, q1ID)
	require.True(t, found, "identical quad resurrects in place")
	require.True(t, ontoT4ReplaceNow.Equal(stored.IngestedAt))

	histQ2, foundHist := ontoT4Historical(t, db, namespace, q2ID)
	require.True(t, foundHist)
	require.Equal(t, "cont-a", histQ2.SupersededBy)
	require.True(t, ontoT4ReplaceNow.Equal(histQ2.RetiredAt))
}

// Restart: tombstone metadata and the historical view live in
// the persisted store, not process memory — they survive
// close/reopen + re-Register.
func TestOntoReplaceRestartHistoricalSurvives(t *testing.T) {
	namespace := "t4restart"
	path := filepath.Join(t.TempDir(), "onto-t4-restart.db")

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}

	q1 := ontoT4ObjectQuad(subject, "links", object, "origin-a", "cont-a")
	q2 := ontoT4LiteralQuad(subject, "title", "Alpha", "cont-a")
	q4 := ontoT4LiteralQuad(subject, "title", "Alpha v2", "cont-a2")

	db, errOpen := gneiss.Open(path, 0o600, nil)
	require.NoError(t, errOpen)
	onto.Register(namespace)

	q1ID := ontoPutQuad(t, db, namespace, q1, ontoT4SeedNow)
	q2ID := ontoPutQuad(t, db, namespace, q2, ontoT4SeedNow)
	_, errReplace := ontoT4Replace(t, db, namespace, "cont-a", "cont-a2",
		[]onto.Quad{q4}, ontoT4ReplaceNow)
	require.NoError(t, errReplace)
	require.NoError(t, db.Close())

	onto.Unregister(namespace)
	reopened, errOpen := gneiss.Open(path, 0o600, nil)
	require.NoError(t, errOpen)
	defer func() { _ = reopened.Close() }()

	var errHistorical error
	require.NoError(t, reopened.View(func(tx *gneiss.Tx) error {
		_, _, errHistorical = onto.GetQuadHistorical(tx, namespace, q1ID)
		return nil
	}))
	require.Error(t, errHistorical,
		"historical read before re-Register must fail closed (process-memory definitions)")

	onto.Register(namespace)
	defer onto.Unregister(namespace)

	_, found := ontoGetQuad(t, reopened, namespace, q1ID)
	require.False(t, found, "tombstoned quad stays invisible in the current view after restart")

	hist, foundHist := ontoT4Historical(t, reopened, namespace, q1ID)
	require.True(t, foundHist, "tombstone + historical view survive close/reopen")
	ontoRequireQuadEqual(t, q1, hist.Quad)
	require.Equal(t, "cont-a2", hist.SupersededBy)
	require.True(t, ontoT4ReplaceNow.Equal(hist.RetiredAt))
	require.True(t, ontoT4SeedNow.Equal(hist.IngestedAt))

	histQ2, foundHist := ontoT4Historical(t, reopened, namespace, q2ID)
	require.True(t, foundHist)
	ontoRequireQuadEqual(t, q2, histQ2.Quad)
	require.Equal(t, "cont-a2", histQ2.SupersededBy)

	storedQ4, foundQ4 := ontoGetQuad(t, reopened, namespace, ontoOracleID(t, q4))
	require.True(t, foundQ4, "replacement quad stays live after restart")
	ontoRequireQuadEqual(t, q4, storedQ4.Quad)

	require.Equal(t, []edges.Edge{}, ontoT3EdgesOut(t, reopened, namespace, onto.NodeKey(subject)),
		"object edge stays deleted after restart (only literal replacement remains live)")
}
