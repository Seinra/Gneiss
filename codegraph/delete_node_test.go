package codegraph_test

// T2 (bundle): codegraph.DeleteNode — the node-deletion counterpart
// of DeleteEdge. Semantics mirror the edges primitive exactly:
// identity is the stable ID computed from the node identity fields
// (Kind/File/Name/StartLine); the live record is tombstoned via
// DeleteRecord (substrate prunes by_file/by_kind index rows in the
// same Tx); a missing node is an idempotent nil; history retains
// the last live version with NO new append on delete. Edges that
// reference the deleted node stay stored as dangling data —
// DeleteNode never cascades (PutEdge existence doctrine), and
// BlastRadius keeps walking through the dangling ID.

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/codegraph"
	"github.com/Seinra/gneiss/v2/history"
)

func cgNodesHistoryRowCount(t *testing.T, db *gneiss.DB, namespace string) int {
	t.Helper()
	count := 0
	historyBucketName := history.HistoryBucketName(string(codegraph.NodesBucketName(namespace)))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		historyBucket := tx.Bucket(historyBucketName)
		if historyBucket == nil {
			return nil
		}
		return historyBucket.ForEach(func(_, _ []byte) error { count++; return nil })
	}))
	return count
}

func cgNodeNames(nodes []codegraph.Node) []string {
	names := make([]string, 0, len(nodes))
	for _, node := range nodes {
		names = append(names, node.Name)
	}
	return names
}

func TestDeleteNodeTombstonesWithoutCascade(t *testing.T) {
	database := cgOpenDB(t)
	namespace := "delnode1"
	cgRegister(t, namespace)

	nodeAlpha := codegraph.Node{Kind: "function", Name: "Alpha", File: "a.go", StartLine: 3, EndLine: 9, Language: "golang"}
	nodeBeta := codegraph.Node{Kind: "function", Name: "Beta", File: "a.go", StartLine: 12, EndLine: 20, Language: "golang"}
	nodeThing := codegraph.Node{Kind: "type", Name: "Thing", File: "b.go", StartLine: 1, EndLine: 5, Language: "golang"}
	idAlpha := cgPutNode(t, database, namespace, nodeAlpha)
	idBeta := cgPutNode(t, database, namespace, nodeBeta)
	cgPutNode(t, database, namespace, nodeThing)
	require.Equal(t, 3, cgNodeCount(t, database, namespace))

	ghostID := codegraph.StableID(codegraph.Node{Kind: "function", Name: "Ghost", File: "ghost.go", StartLine: 1})
	cgPutEdge(t, database, namespace, codegraph.Edge{From: idBeta, To: idAlpha, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed})
	cgPutEdge(t, database, namespace, codegraph.Edge{From: ghostID, To: idBeta, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed})
	require.Equal(t, 3, cgNodesHistoryRowCount(t, database, namespace),
		"one history version per PutNode")

	// Delete Beta by identity: seeks lose it, count drops, history
	// rows are retained untouched (delete appends nothing).
	require.NoError(t, database.Update(func(tx *gneiss.Tx) error {
		return codegraph.DeleteNode(tx, namespace, nodeBeta)
	}))
	require.Equal(t, []string{"Alpha"}, cgNodeNames(cgNodesByFile(t, database, namespace, "a.go")))
	require.Equal(t, []string{"Alpha"}, cgNodeNames(cgNodesByKind(t, database, namespace, "function")))
	require.Equal(t, 2, cgNodeCount(t, database, namespace))
	require.Equal(t, 3, cgNodesHistoryRowCount(t, database, namespace),
		"delete retains the last live history version and appends none")

	// No cascade: Beta's outgoing edge and the ghost edge into Beta
	// stay stored as dangling data, and traversal walks through.
	require.Equal(t,
		[]codegraph.Edge{{From: idBeta, To: idAlpha, Type: codegraph.EdgeCalls, Provenance: codegraph.ProvenanceParsed}},
		cgOutEdges(t, database, namespace, idBeta))
	require.Equal(t, cgSortedIDs(idBeta, ghostID), cgBlastRadius(t, database, namespace, idAlpha),
		"BlastRadius walks through the dangling deleted ID")

	// Idempotent misses: same node again, and a never-stored node.
	require.NoError(t, database.Update(func(tx *gneiss.Tx) error {
		return codegraph.DeleteNode(tx, namespace, nodeBeta)
	}))
	require.NoError(t, database.Update(func(tx *gneiss.Tx) error {
		return codegraph.DeleteNode(tx, namespace, codegraph.Node{
			Kind: "function", Name: "NeverStored", File: "a.go", StartLine: 99, EndLine: 100, Language: "golang",
		})
	}))
	require.Equal(t, 2, cgNodeCount(t, database, namespace))

	// Identity-only semantics: differing EndLine/QualPath/Language
	// still resolve the same stable ID and delete Alpha.
	alphaVariant := nodeAlpha
	alphaVariant.EndLine = 999
	alphaVariant.QualPath = "somequal"
	alphaVariant.Language = "otherlang"
	require.NoError(t, database.Update(func(tx *gneiss.Tx) error {
		return codegraph.DeleteNode(tx, namespace, alphaVariant)
	}))
	require.Empty(t, cgNodesByFile(t, database, namespace, "a.go"))
	require.Equal(t, 1, cgNodeCount(t, database, namespace))

	// Re-putting a deleted node resurrects the same stable identity.
	require.Equal(t, idBeta, cgPutNode(t, database, namespace, nodeBeta))
	require.Equal(t, []string{"Beta"}, cgNodeNames(cgNodesByFile(t, database, namespace, "a.go")))
	require.Equal(t, 2, cgNodeCount(t, database, namespace))
}

func TestDeleteNodeValidationRefusalsChangeNothing(t *testing.T) {
	database := cgOpenDB(t)
	namespace := "delnode2"
	cgRegister(t, namespace)

	nodeBeta := codegraph.Node{Kind: "function", Name: "Beta", File: "a.go", StartLine: 12, EndLine: 20, Language: "golang"}
	cgPutNode(t, database, namespace, nodeBeta)

	var errReadTx error
	require.NoError(t, database.View(func(tx *gneiss.Tx) error {
		errReadTx = codegraph.DeleteNode(tx, namespace, nodeBeta)
		return nil
	}))
	require.ErrorIs(t, errReadTx, codegraph.ErrTxNotWritable)

	refusals := []struct {
		name      string
		namespace string
		node      codegraph.Node
		wantErr   error
	}{
		{name: "empty kind", namespace: namespace, wantErr: codegraph.ErrEmptyField,
			node: codegraph.Node{Name: "Beta", File: "a.go", StartLine: 12, EndLine: 20}},
		{name: "oversize name", namespace: namespace, wantErr: codegraph.ErrFieldTooLarge,
			node: codegraph.Node{Kind: "function", Name: strings.Repeat("n", gneiss.MaxKeySize+1), File: "a.go", StartLine: 12, EndLine: 20}},
		{name: "negative line", namespace: namespace, wantErr: codegraph.ErrInvalidLineRange,
			node: codegraph.Node{Kind: "function", Name: "Beta", File: "a.go", StartLine: -1, EndLine: 20}},
		{name: "supplied ID mismatch", namespace: namespace, wantErr: codegraph.ErrStableIDMismatch,
			node: codegraph.Node{ID: "function:00000000000000000000000000000000", Kind: "function", Name: "Beta", File: "a.go", StartLine: 12, EndLine: 20}},
		{name: "reserved namespace", namespace: "_history_delnode2", wantErr: codegraph.ErrReservedNamespace, node: nodeBeta},
	}
	for _, refusal := range refusals {
		errDelete := database.Update(func(tx *gneiss.Tx) error {
			return codegraph.DeleteNode(tx, refusal.namespace, refusal.node)
		})
		require.ErrorIs(t, errDelete, refusal.wantErr, refusal.name)
	}

	require.Equal(t, 1, cgNodeCount(t, database, namespace),
		"every refused delete leaves stored state unchanged")
	require.Equal(t, []string{"Beta"}, cgNodeNames(cgNodesByFile(t, database, namespace, "a.go")))
}
