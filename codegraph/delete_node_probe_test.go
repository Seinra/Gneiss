package codegraph_test

// Bundle verifier pins (W1+W3): DeleteNode extended validation
// parity (every field refusal typed, state and history untouched),
// identity-field variants are idempotent misses, a supplied
// correct ID deletes, and the unregistered-namespace verdict
// matches PutNode exactly (index.ErrNoSuchIndex) with read-tx
// refusal taking precedence over it.

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/codegraph"
	"github.com/Seinra/gneiss/v2/index"
)

func TestDeleteNodeExtendedValidation(t *testing.T) {
	db := cgOpenDB(t)
	ns := "probeDelExtra1"
	cgRegister(t, ns)
	node := codegraph.Node{Kind: "function", Name: "Keep", File: "a.go", StartLine: 12, EndLine: 20, Language: "golang"}
	cgPutNode(t, db, ns, node)
	node2 := codegraph.Node{Kind: "function", Name: "Drop", File: "a.go", StartLine: 30, EndLine: 40, Language: "golang"}
	idDrop := cgPutNode(t, db, ns, node2)
	require.Equal(t, 2, cgNodesHistoryRowCount(t, db, ns))

	// A supplied ID that matches the computed identity deletes.
	withID := node2
	withID.ID = idDrop
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error { return codegraph.DeleteNode(tx, ns, withID) }))
	require.Equal(t, []string{"Keep"}, cgNodeNames(cgNodesByFile(t, db, ns, "a.go")))
	require.Equal(t, 2, cgNodesHistoryRowCount(t, db, ns), "successful delete appends no history")

	refusals := []struct {
		name string
		node codegraph.Node
		want error
	}{
		{"end before start", codegraph.Node{Kind: "function", Name: "Keep", File: "a.go", StartLine: 12, EndLine: 1}, codegraph.ErrInvalidLineRange},
		{"negative end", codegraph.Node{Kind: "function", Name: "Keep", File: "a.go", StartLine: 12, EndLine: -5}, codegraph.ErrInvalidLineRange},
		{"oversize kind", codegraph.Node{Kind: strings.Repeat("k", gneiss.MaxKeySize+1), Name: "Keep", File: "a.go", StartLine: 12, EndLine: 20}, codegraph.ErrFieldTooLarge},
		{"oversize qualpath", codegraph.Node{Kind: "function", Name: "Keep", QualPath: strings.Repeat("q", gneiss.MaxKeySize+1), File: "a.go", StartLine: 12, EndLine: 20}, codegraph.ErrFieldTooLarge},
		{"oversize language", codegraph.Node{Kind: "function", Name: "Keep", File: "a.go", StartLine: 12, EndLine: 20, Language: strings.Repeat("l", gneiss.MaxKeySize+1)}, codegraph.ErrFieldTooLarge},
		{"oversize file", codegraph.Node{Kind: "function", Name: "Keep", File: strings.Repeat("f", gneiss.MaxKeySize+1), StartLine: 12, EndLine: 20}, codegraph.ErrFieldTooLarge},
		{"empty file", codegraph.Node{Kind: "function", Name: "Keep", StartLine: 12, EndLine: 20}, codegraph.ErrEmptyField},
		{"empty name", codegraph.Node{Kind: "function", File: "a.go", StartLine: 12, EndLine: 20}, codegraph.ErrEmptyField},
	}
	for _, refusal := range refusals {
		errDelete := db.Update(func(tx *gneiss.Tx) error { return codegraph.DeleteNode(tx, ns, refusal.node) })
		require.ErrorIs(t, errDelete, refusal.want, refusal.name)
	}
	require.Equal(t, []string{"Keep"}, cgNodeNames(cgNodesByFile(t, db, ns, "a.go")), "refusals changed state")
	require.Equal(t, 2, cgNodesHistoryRowCount(t, db, ns), "refusals appended history")

	// Identity-field variants resolve to other (missing) stable IDs:
	// idempotent no-ops, the stored node survives.
	for _, variant := range []codegraph.Node{
		{Kind: "function", Name: "Keep", File: "a.go", StartLine: 13, EndLine: 20},
		{Kind: "function", Name: "Other", File: "a.go", StartLine: 12, EndLine: 20},
		{Kind: "method", Name: "Keep", File: "a.go", StartLine: 12, EndLine: 20},
		{Kind: "function", Name: "Keep", File: "other.go", StartLine: 12, EndLine: 20},
	} {
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error { return codegraph.DeleteNode(tx, ns, variant) }))
	}
	require.Equal(t, []string{"Keep"}, cgNodeNames(cgNodesByFile(t, db, ns, "a.go")))

	// Unregistered namespace: same verdict as PutNode, and the
	// read-tx refusal takes precedence over the no-index verdict.
	unregistered := "probeDelUnreg9"
	errDelete := db.Update(func(tx *gneiss.Tx) error { return codegraph.DeleteNode(tx, unregistered, node) })
	require.ErrorIs(t, errDelete, index.ErrNoSuchIndex, "DeleteNode unregistered")
	var errPut error
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, errPut = codegraph.PutNode(tx, unregistered, node)
		return nil
	}))
	require.ErrorIs(t, errPut, index.ErrNoSuchIndex, "PutNode unregistered parity")
	var errReadTx error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error { errReadTx = codegraph.DeleteNode(tx, unregistered, node); return nil }))
	require.ErrorIs(t, errReadTx, codegraph.ErrTxNotWritable, "read-tx precedence over no-index")

	require.Equal(t, idDrop, cgPutNode(t, db, ns, node2))
}
