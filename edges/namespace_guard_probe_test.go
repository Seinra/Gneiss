package edges_test

// Bundle verifier pins (W3): every public entry point refuses
// substrate-prefixed namespaces before touching data (including
// empty-value seeks, where the namespace gate must precede the
// empty-value fast path), legit namespaces that merely contain
// "history"/"manifest" mid-string or lack the trailing underscore
// keep working, oversize+prefixed refuses as reserved (prefix
// precedence) while oversize-plain refuses as too-large, and
// Unregister on a colliding name stays safe (it only drops
// process-memory index definitions, never data).

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/edges"
	"github.com/Seinra/gneiss/v2/history"
)

func edgesBucketFingerprint(t *testing.T, db *gneiss.DB, bucket string) [2]int {
	t.Helper()
	count, total := 0, 0
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket([]byte(bucket))
		if b == nil {
			return nil
		}
		return b.ForEach(func(k, v []byte) error { count++; total += len(k) + len(v); return nil })
	}))
	return [2]int{count, total}
}

func TestEdgesGuardAllEntryPoints(t *testing.T) {
	db := edgesOpenDB(t)
	legit := "probehistlegit1"
	edgesRegister(t, legit)
	live := edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "parsed"}
	edgesPut(t, db, legit, live)
	histBucket := string(history.HistoryBucketName(legit))
	manBucket := string(history.ManifestBucketName(legit))
	histBefore := edgesBucketFingerprint(t, db, histBucket)
	manBefore := edgesBucketFingerprint(t, db, manBucket)
	require.Equal(t, 1, histBefore[0])

	refused := []string{"_history_", "_manifest_", "_history_probe", "_manifest_probe", histBucket, manBucket}
	for _, ns := range refused {
		require.Panics(t, func() { edges.Register(ns) }, "Register %q", ns)
		edges.Unregister(ns)
		err := db.Update(func(tx *gneiss.Tx) error {
			return edges.Put(tx, ns, edges.Edge{From: "x", To: "y", Type: "calls"})
		})
		require.ErrorIs(t, err, edges.ErrReservedNamespace, "Put %q", ns)
		err = db.Update(func(tx *gneiss.Tx) error {
			return edges.Delete(tx, ns, "x", "y", "calls")
		})
		require.ErrorIs(t, err, edges.ErrReservedNamespace, "Delete %q", ns)
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			_, e1 := edges.Out(tx, ns, "a")
			require.ErrorIs(t, e1, edges.ErrReservedNamespace, "Out %q", ns)
			_, e2 := edges.In(tx, ns, "b")
			require.ErrorIs(t, e2, edges.ErrReservedNamespace, "In %q", ns)
			_, e3 := edges.ByType(tx, ns, "calls")
			require.ErrorIs(t, e3, edges.ErrReservedNamespace, "ByType %q", ns)
			_, e4 := edges.Out(tx, ns, "")
			require.ErrorIs(t, e4, edges.ErrReservedNamespace, "Out empty-value %q", ns)
			_, e5 := edges.In(tx, ns, "")
			require.ErrorIs(t, e5, edges.ErrReservedNamespace, "In empty-value %q", ns)
			_, e6 := edges.ByType(tx, ns, "")
			require.ErrorIs(t, e6, edges.ErrReservedNamespace, "ByType empty-value %q", ns)
			return nil
		}))
		require.Equal(t, histBefore, edgesBucketFingerprint(t, db, histBucket), "history bucket touched by %q", ns)
		require.Equal(t, manBefore, edgesBucketFingerprint(t, db, manBucket), "manifest bucket touched by %q", ns)
	}
	require.Equal(t, []edges.Edge{live}, edgesOut(t, db, legit, "a"))

	for _, ns := range []string{"probe_my_history_ns", "probe_x_manifest_y", "_history", "_manifest", "_HISTORY_probeupper"} {
		edgesRegister(t, ns)
		e := edges.Edge{From: "n", To: "m", Type: "calls", Provenance: "p"}
		edgesPut(t, db, ns, e)
		require.Equal(t, []edges.Edge{e}, edgesOut(t, db, ns, "n"), "legit ns %q", ns)
	}

	overPrefixed := "_history_" + strings.Repeat("x", gneiss.MaxKeySize)
	err := db.Update(func(tx *gneiss.Tx) error {
		return edges.Put(tx, overPrefixed, edges.Edge{From: "x", To: "y", Type: "calls"})
	})
	require.ErrorIs(t, err, edges.ErrReservedNamespace, "oversize+prefixed Put")
	require.Panics(t, func() { edges.Register(overPrefixed) })
	overPlain := strings.Repeat("y", gneiss.MaxKeySize+1)
	err = db.Update(func(tx *gneiss.Tx) error {
		return edges.Put(tx, overPlain, edges.Edge{From: "x", To: "y", Type: "calls"})
	})
	require.ErrorIs(t, err, edges.ErrEdgeValueTooLarge, "oversize plain Put")

	edges.Unregister(histBucket)
	edges.Unregister(manBucket)
	edges.Unregister("_history_")
	require.Equal(t, []edges.Edge{live}, edgesOut(t, db, legit, "a"), "Unregister(colliding) damaged legit ns")
}
