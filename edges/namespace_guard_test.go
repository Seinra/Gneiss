package edges_test

// T1 RED (bundle, advisory R3-002 remainder): direct edges namespaces
// must refuse substrate-owned prefixes. The history bucket for
// namespace "foo" is literally "_history_foo"
// (history.HistoryBucketName), so a direct edges namespace
// "_history_foo" would alias live edge rows into foo's version
// bucket. codegraph already rejects derived buckets with these
// prefixes (T4); this pins parity at the primitive, through the
// single validateNamespaceShape gate every op shares.

import (
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/edges"
	"github.com/Seinra/gneiss/v2/history"
)

func TestRegisterRefusesSubstratePrefixedNamespaces(t *testing.T) {
	for _, namespace := range []string{"_history_guardx", "_manifest_guardx", "_history_"} {
		require.Panics(t, func() { edges.Register(namespace) },
			"Register(%q) must panic like other programmer-error namespace shapes", namespace)
		// Hygiene in case a regression lets the registration succeed:
		// the index registry is process-global.
		edges.Unregister(namespace)
	}
}

func TestHistoryPrefixedNamespaceOpsRefuseReservedAndKeepHistoryIntact(t *testing.T) {
	database := edgesOpenDB(t)
	legitNamespace := "guardhist1"
	collidingNamespace := string(history.HistoryBucketName(legitNamespace))
	edgesRegister(t, legitNamespace)

	liveEdge := edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "parsed"}
	edgesPut(t, database, legitNamespace, liveEdge)

	// Every mutating op on the colliding namespace refuses typed,
	// before touching the history bucket it aliases.
	errPut := database.Update(func(tx *gneiss.Tx) error {
		return edges.Put(tx, collidingNamespace, edges.Edge{From: "x", To: "y", Type: "calls"})
	})
	require.ErrorIs(t, errPut, edges.ErrReservedNamespace)

	errDelete := database.Update(func(tx *gneiss.Tx) error {
		return edges.Delete(tx, collidingNamespace, "x", "y", "calls")
	})
	require.ErrorIs(t, errDelete, edges.ErrReservedNamespace)

	var errSeek error
	require.NoError(t, database.View(func(tx *gneiss.Tx) error {
		_, errSeek = edges.Out(tx, collidingNamespace, "a")
		return nil
	}))
	require.ErrorIs(t, errSeek, edges.ErrReservedNamespace)

	// The aliased history bucket is untouched: still exactly the one
	// version row from the legit Put, and the legit edge still seeks.
	historyRowCount := 0
	require.NoError(t, database.View(func(tx *gneiss.Tx) error {
		historyBucket := tx.Bucket([]byte(collidingNamespace))
		if historyBucket == nil {
			return nil
		}
		return historyBucket.ForEach(func(_, _ []byte) error {
			historyRowCount++
			return nil
		})
	}))
	require.Equal(t, 1, historyRowCount, "refused ops must not write into the aliased history bucket")
	require.Equal(t, []edges.Edge{liveEdge}, edgesOut(t, database, legitNamespace, "a"))

	// The legit namespace keeps working after the refusals.
	secondEdge := edges.Edge{From: "a", To: "c", Type: "imports", Provenance: "parsed"}
	edgesPut(t, database, legitNamespace, secondEdge)
	require.Equal(t, []edges.Edge{liveEdge, secondEdge}, edgesOut(t, database, legitNamespace, "a"))
}
