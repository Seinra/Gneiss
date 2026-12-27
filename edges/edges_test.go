package edges_test

// T1 RED (S3, S7): generic edges primitive over records/index/history.
// Table-driven + TempDir through the public edges surface. The index
// registry is process-global: no t.Parallel anywhere in this file,
// unique namespaces per test, cleanup unregisters.

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/edges"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/records"
)

func edgesOpenDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, errOpen := gneiss.Open(filepath.Join(t.TempDir(), "edges.db"), 0o600, nil)
	require.NoError(t, errOpen)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func edgesRegister(t *testing.T, namespace string) {
	t.Helper()
	edges.Register(namespace)
	t.Cleanup(func() { edges.Unregister(namespace) })
}

func edgesPut(t *testing.T, db *gneiss.DB, namespace string, edge edges.Edge) {
	t.Helper()
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return edges.Put(tx, namespace, edge)
	}))
}

func edgesOut(t *testing.T, db *gneiss.DB, namespace, node string) []edges.Edge {
	t.Helper()
	var out []edges.Edge
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = edges.Out(tx, namespace, node)
		return errSeek
	}))
	return out
}

func edgesIn(t *testing.T, db *gneiss.DB, namespace, node string) []edges.Edge {
	t.Helper()
	var out []edges.Edge
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = edges.In(tx, namespace, node)
		return errSeek
	}))
	return out
}

func edgesByType(t *testing.T, db *gneiss.DB, namespace, edgeType string) []edges.Edge {
	t.Helper()
	var out []edges.Edge
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = edges.ByType(tx, namespace, edgeType)
		return errSeek
	}))
	return out
}

// edgesBucketCount counts live edge records in the namespace bucket.
func edgesBucketCount(t *testing.T, db *gneiss.DB, namespace string) int {
	t.Helper()
	count := 0
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bucket := tx.Bucket([]byte(namespace))
		if bucket == nil {
			return nil
		}
		return bucket.ForEach(func(_, _ []byte) error { count++; return nil })
	}))
	return count
}

// Put+seek-from returns exactly the inserted edges (canonical order:
// From, To, Type, Provenance), type/provenance verbatim, self-loop in
// both directions.
func TestPutOutReturnsExactEdges(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-out"
	edgesRegister(t, namespace)

	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "parsed"})
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "c", Type: "imports", Provenance: "heuristic"})
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "a", Type: "contains", Provenance: ""})
	edgesPut(t, db, namespace, edges.Edge{From: "x", To: "b", Type: "calls", Provenance: "asserted"})

	require.Equal(t, []edges.Edge{
		{From: "a", To: "a", Type: "contains", Provenance: ""},
		{From: "a", To: "b", Type: "calls", Provenance: "parsed"},
		{From: "a", To: "c", Type: "imports", Provenance: "heuristic"},
	}, edgesOut(t, db, namespace, "a"))
	require.Equal(t, []edges.Edge{
		{From: "x", To: "b", Type: "calls", Provenance: "asserted"},
	}, edgesOut(t, db, namespace, "x"))
}

// Seek-to is symmetric to seek-from, including the self-loop.
func TestPutInSymmetric(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-in"
	edgesRegister(t, namespace)

	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "parsed"})
	edgesPut(t, db, namespace, edges.Edge{From: "x", To: "b", Type: "calls", Provenance: "asserted"})
	edgesPut(t, db, namespace, edges.Edge{From: "b", To: "b", Type: "tested_by", Provenance: "heuristic"})
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "c", Type: "imports", Provenance: "parsed"})

	require.Equal(t, []edges.Edge{
		{From: "a", To: "b", Type: "calls", Provenance: "parsed"},
		{From: "b", To: "b", Type: "tested_by", Provenance: "heuristic"},
		{From: "x", To: "b", Type: "calls", Provenance: "asserted"},
	}, edgesIn(t, db, namespace, "b"))
	require.Empty(t, edgesIn(t, db, namespace, "a"))
}

// Unknown node (and empty node) reads empty with nil error, never an
// error-spam path.
func TestUnknownNodeEmptyNotError(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-unknown"
	edgesRegister(t, namespace)

	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "parsed"})

	for _, node := range []string{"missing", ""} {
		require.Empty(t, edgesOut(t, db, namespace, node), "Out(%q)", node)
		require.Empty(t, edgesIn(t, db, namespace, node), "In(%q)", node)
	}
	require.Empty(t, edgesByType(t, db, namespace, "missing-type"))
	require.Empty(t, edgesByType(t, db, namespace, ""))
}

// Delete removes the edge from both directions and by-type; deleting a
// missing edge is idempotent nil; siblings survive.
func TestDeleteRemovesBothDirections(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-delete"
	edgesRegister(t, namespace)

	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "parsed"})
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "imports", Provenance: "parsed"})
	edgesPut(t, db, namespace, edges.Edge{From: "x", To: "b", Type: "calls", Provenance: "asserted"})

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return edges.Delete(tx, namespace, "a", "b", "calls")
	}))

	require.Equal(t, []edges.Edge{
		{From: "a", To: "b", Type: "imports", Provenance: "parsed"},
	}, edgesOut(t, db, namespace, "a"))
	require.Equal(t, []edges.Edge{
		{From: "a", To: "b", Type: "imports", Provenance: "parsed"},
		{From: "x", To: "b", Type: "calls", Provenance: "asserted"},
	}, edgesIn(t, db, namespace, "b"))
	require.Equal(t, []edges.Edge{
		{From: "x", To: "b", Type: "calls", Provenance: "asserted"},
	}, edgesByType(t, db, namespace, "calls"))
	require.Equal(t, 2, edgesBucketCount(t, db, namespace))

	// Idempotent: deleting the same triple again is nil, writes nothing.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return edges.Delete(tx, namespace, "a", "b", "calls")
	}))
	require.Equal(t, 2, edgesBucketCount(t, db, namespace))
}

// Duplicate-put semantics: identity is (From, To, Type); re-putting the
// same triple REPLACES the record (same row count, provenance becomes
// the new value verbatim). Re-putting identical values changes nothing
// observable.
func TestDuplicatePutReplaces(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-dup"
	edgesRegister(t, namespace)

	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "heuristic"})
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "asserted"})

	require.Equal(t, 1, edgesBucketCount(t, db, namespace))
	require.Equal(t, []edges.Edge{
		{From: "a", To: "b", Type: "calls", Provenance: "asserted"},
	}, edgesOut(t, db, namespace, "a"))
	require.Equal(t, []edges.Edge{
		{From: "a", To: "b", Type: "calls", Provenance: "asserted"},
	}, edgesIn(t, db, namespace, "b"))

	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "asserted"})
	require.Equal(t, 1, edgesBucketCount(t, db, namespace))

	// Same endpoints, different type: a distinct edge, not a replace.
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "imports", Provenance: "parsed"})
	require.Equal(t, 2, edgesBucketCount(t, db, namespace))
}

// Type and provenance are opaque domain data: arbitrary strings
// round-trip verbatim (the substrate hardcodes no vocabulary).
func TestTypeProvenanceRoundTripVerbatim(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-verbatim"
	edgesRegister(t, namespace)

	cases := []edges.Edge{
		{From: "n/1", To: "n/2", Type: "domain/custom-type:v2", Provenance: "parser/run-42"},
		{From: "n/1", To: "n/3", Type: "calls", Provenance: ""},
		{From: "n/1", To: "n/4", Type: "ümläut", Provenance: "provenance ünïcode ✓"},
	}
	for _, edge := range cases {
		edgesPut(t, db, namespace, edge)
	}
	require.Equal(t, []edges.Edge{
		{From: "n/1", To: "n/2", Type: "domain/custom-type:v2", Provenance: "parser/run-42"},
		{From: "n/1", To: "n/3", Type: "calls", Provenance: ""},
		{From: "n/1", To: "n/4", Type: "ümläut", Provenance: "provenance ünïcode ✓"},
	}, edgesOut(t, db, namespace, "n/1"))
}

// By-type seek returns exactly the edges carrying the type across all
// endpoints, canonical order.
func TestByTypeSeek(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-bytype"
	edgesRegister(t, namespace)

	edgesPut(t, db, namespace, edges.Edge{From: "b", To: "y", Type: "imports", Provenance: "parsed"})
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "z", Type: "imports", Provenance: "asserted"})
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "y", Type: "calls", Provenance: "parsed"})

	require.Equal(t, []edges.Edge{
		{From: "a", To: "z", Type: "imports", Provenance: "asserted"},
		{From: "b", To: "y", Type: "imports", Provenance: "parsed"},
	}, edgesByType(t, db, namespace, "imports"))
}

// History inherited: every Put appends a history version in the same
// tx (create = seq 1, replace = seq 2 with the new payload). Delete
// removes the live row (absent from seeks) while history keeps the
// last live version for audit.
func TestHistoryInherited(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-history"
	edgesRegister(t, namespace)

	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "heuristic"})

	// Resolve the live record key through the public index surface.
	var recordKey string
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		seq, errSeek := tx.SeekRecordIndex([]byte(namespace), []byte(edges.IndexByFrom), []byte("a"))
		require.NoError(t, errSeek)
		for key := range seq {
			recordKey = string(key)
		}
		return nil
	}))
	require.NotEmpty(t, recordKey)

	latestProvenance := func() string {
		var provenance string
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			rec, _, errLatest := history.Latest(tx, namespace, recordKey)
			require.NoError(t, errLatest)
			fields, errDecode := records.DecodePayload(rec.Data)
			require.NoError(t, errDecode)
			provenance, _ = fields["provenance"].(string)
			return nil
		}))
		return provenance
	}
	require.Equal(t, "heuristic", latestProvenance())

	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "asserted"})
	require.Equal(t, "asserted", latestProvenance())

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, seq, errLatest := history.Latest(tx, namespace, recordKey)
		require.NoError(t, errLatest)
		require.Equal(t, uint64(2), seq)
		return nil
	}))

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return edges.Delete(tx, namespace, "a", "b", "calls")
	}))
	require.Empty(t, edgesOut(t, db, namespace, "a"))
	require.Equal(t, "asserted", latestProvenance(), "history retains the last live version after tombstone delete")
}

// Validation fails closed and writes nothing: empty fields, empty or
// reserved namespace, oversized values, read-tx writes.
func TestValidationFailClosed(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-validation"
	edgesRegister(t, namespace)

	for _, tc := range []struct {
		name  string
		edge  edges.Edge
		check func(error) bool
	}{
		{"empty-from", edges.Edge{From: "", To: "b", Type: "calls"}, func(err error) bool {
			return errors.Is(err, edges.ErrEmptyEdgeField)
		}},
		{"empty-to", edges.Edge{From: "a", To: "", Type: "calls"}, func(err error) bool {
			return errors.Is(err, edges.ErrEmptyEdgeField)
		}},
		{"empty-type", edges.Edge{From: "a", To: "b", Type: ""}, func(err error) bool {
			return errors.Is(err, edges.ErrEmptyEdgeField)
		}},
		{"oversized-from", edges.Edge{From: strings.Repeat("x", gneiss.MaxKeySize+1), To: "b", Type: "calls"}, func(err error) bool {
			return errors.Is(err, edges.ErrEdgeValueTooLarge)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			errPut := db.Update(func(tx *gneiss.Tx) error {
				return edges.Put(tx, namespace, tc.edge)
			})
			require.Error(t, errPut)
			require.True(t, tc.check(errPut), "got %v", errPut)
		})
	}
	require.Equal(t, 0, edgesBucketCount(t, db, namespace))

	errPut := db.Update(func(tx *gneiss.Tx) error {
		return edges.Put(tx, "", edges.Edge{From: "a", To: "b", Type: "calls"})
	})
	require.True(t, errors.Is(errPut, edges.ErrEmptyNamespace), "got %v", errPut)

	for _, reserved := range []string{index.RootBucket, records.SchemaBucketName} {
		errPut := db.Update(func(tx *gneiss.Tx) error {
			return edges.Put(tx, reserved, edges.Edge{From: "a", To: "b", Type: "calls"})
		})
		require.True(t, errors.Is(errPut, edges.ErrReservedNamespace), "ns %q: got %v", reserved, errPut)
	}

	// Read tx: Put/Delete refuse with the typed sentinel.
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		errPut := edges.Put(tx, namespace, edges.Edge{From: "a", To: "b", Type: "calls"})
		require.True(t, errors.Is(errPut, edges.ErrTxNotWritable), "got %v", errPut)
		errDelete := edges.Delete(tx, namespace, "a", "b", "calls")
		require.True(t, errors.Is(errDelete, edges.ErrTxNotWritable), "got %v", errDelete)
		return nil
	}))

	// Delete with an empty identity field fails closed, never silently nil.
	errDelete := db.Update(func(tx *gneiss.Tx) error {
		return edges.Delete(tx, namespace, "", "b", "calls")
	})
	require.True(t, errors.Is(errDelete, edges.ErrEmptyEdgeField), "got %v", errDelete)
}

// Unregistered namespace: writes and seeks fail closed with
// index.ErrNoSuchIndex (declare first), and nothing is written.
func TestUnregisteredFailsClosed(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-unregistered"

	errPut := db.Update(func(tx *gneiss.Tx) error {
		return edges.Put(tx, namespace, edges.Edge{From: "a", To: "b", Type: "calls"})
	})
	require.True(t, errors.Is(errPut, index.ErrNoSuchIndex), "got %v", errPut)
	require.Equal(t, 0, edgesBucketCount(t, db, namespace))

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errSeek := edges.Out(tx, namespace, "a")
		require.True(t, errors.Is(errSeek, index.ErrNoSuchIndex), "got %v", errSeek)
		return nil
	}))
}

// Bad-namespace seeks fail with the shape sentinel on every value
// shape (verifier W1): namespace validation is unconditional.
func TestSeekBadNamespaceShapeSentinel(t *testing.T) {
	db := edgesOpenDB(t)
	for _, tc := range []struct {
		ns   string
		want error
	}{
		{"", edges.ErrEmptyNamespace},
		{index.RootBucket, edges.ErrReservedNamespace},
		{records.SchemaBucketName, edges.ErrReservedNamespace},
		{strings.Repeat("n", gneiss.MaxKeySize+1), edges.ErrEdgeValueTooLarge},
	} {
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			_, errSeek := edges.Out(tx, tc.ns, "a")
			require.True(t, errors.Is(errSeek, tc.want), "ns %q: got %v want %v", tc.ns, errSeek, tc.want)
			return nil
		}))
	}
}

// Failing Puts captured inside one committing tx write nothing:
// live rows and seeks unchanged (stronger than rollback-masked errors).
func TestValidationInTxLeavesStoreUnchanged(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-valid-intx"
	edgesRegister(t, namespace)
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "keep"})
	big := strings.Repeat("x", gneiss.MaxKeySize+1)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		for _, tc := range []struct {
			edge edges.Edge
			want error
		}{
			{edges.Edge{From: "a", To: big, Type: "calls"}, edges.ErrEdgeValueTooLarge},
			{edges.Edge{From: "a", To: "b", Type: big}, edges.ErrEdgeValueTooLarge},
			{edges.Edge{From: "", To: "b", Type: "calls"}, edges.ErrEmptyEdgeField},
		} {
			errPut := edges.Put(tx, namespace, tc.edge)
			require.True(t, errors.Is(errPut, tc.want), "edge %+v: got %v", tc.edge, errPut)
		}
		return nil
	}))
	require.Equal(t, 1, edgesBucketCount(t, db, namespace))
	require.Equal(t, []edges.Edge{{From: "a", To: "b", Type: "calls", Provenance: "keep"}}, edgesOut(t, db, namespace, "a"))
}

// A raw-corrupted stored payload fails closed on every surface
// (seek decode), never silently skipped (verifier W3).
func TestCorruptPayloadFailsClosed(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-corrupt"
	edgesRegister(t, namespace)
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "keep"})
	var key []byte
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		seq, errSeek := tx.SeekRecordIndex([]byte(namespace), []byte(edges.IndexByFrom), []byte("a"))
		require.NoError(t, errSeek)
		for k := range seq {
			key = append([]byte(nil), k...)
		}
		return nil
	}))
	require.NotEmpty(t, key)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		rec, errGet := tx.GetRecord([]byte(namespace), key)
		require.NoError(t, errGet)
		rec.Data = []byte{0xff, 0x00}
		raw, errMarshal := records.Marshal(rec)
		require.NoError(t, errMarshal)
		return tx.Bucket([]byte(namespace)).Put(key, raw)
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errSeek := edges.Out(tx, namespace, "a")
		require.True(t, errors.Is(errSeek, edges.ErrCorruptEdge), "out: got %v", errSeek)
		_, errIn := edges.In(tx, namespace, "b")
		require.True(t, errors.Is(errIn, edges.ErrCorruptEdge), "in: got %v", errIn)
		return nil
	}))
}

// Same-tx visibility (native-review advisory R3-001): Put, seek,
// replace-Put and Delete inside ONE transaction must see each
// other's effects, or batched callers could duplicate/miss deletes.
func TestSameTxVisibility(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-sametx"
	edgesRegister(t, namespace)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		require.NoError(t, edges.Put(tx, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "v1"}))
		got, errSeek := edges.Out(tx, namespace, "a")
		require.NoError(t, errSeek)
		require.Equal(t, []edges.Edge{{From: "a", To: "b", Type: "calls", Provenance: "v1"}}, got)
		require.NoError(t, edges.Put(tx, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "v2"}))
		got, errSeek = edges.Out(tx, namespace, "a")
		require.NoError(t, errSeek)
		require.Equal(t, []edges.Edge{{From: "a", To: "b", Type: "calls", Provenance: "v2"}}, got, "same-tx replace must be visible")
		require.NoError(t, edges.Delete(tx, namespace, "a", "b", "calls"))
		got, errSeek = edges.Out(tx, namespace, "a")
		require.NoError(t, errSeek)
		require.Empty(t, got, "same-tx delete must be visible")
		return nil
	}))
	require.Equal(t, 0, edgesBucketCount(t, db, namespace))
}

// Restart persistence (advisory R3-002): definitions are process
// memory; after close+reopen+re-register, pre-restart edges and
// their history must remain seekable.
func TestRestartPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "edges-restart.db")
	namespace := "edge-restart"
	edges.Register(namespace)
	db, errOpen := gneiss.Open(path, 0o600, nil)
	require.NoError(t, errOpen)
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "before"})
	require.NoError(t, db.Close())
	edges.Unregister(namespace)

	edges.Register(namespace)
	reopened, errOpen := gneiss.Open(path, 0o600, nil)
	require.NoError(t, errOpen)
	defer func() { _ = reopened.Close() }()
	t.Cleanup(func() { edges.Unregister(namespace) })
	require.Equal(t, []edges.Edge{{From: "a", To: "b", Type: "calls", Provenance: "before"}}, edgesOut(t, reopened, namespace, "a"))
	var seq uint64
	require.NoError(t, reopened.View(func(tx *gneiss.Tx) error {
		keys, errSeek := tx.SeekRecordIndex([]byte(namespace), []byte(edges.IndexByFrom), []byte("a"))
		require.NoError(t, errSeek)
		for key := range keys {
			_, s, errLatest := history.Latest(tx, namespace, string(key))
			require.NoError(t, errLatest)
			seq = s
		}
		return nil
	}))
	require.Equal(t, uint64(1), seq)
}

// Exactly-at-limit acceptance (advisory R3-003): a value of exactly
// MaxKeySize bytes stores and seeks (index bucket naming boundary).
func TestExactlyAtLimitAccepted(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-atlimit"
	edgesRegister(t, namespace)
	atLimit := strings.Repeat("x", gneiss.MaxKeySize)
	edge := edges.Edge{From: atLimit, To: "b", Type: "calls", Provenance: "bound"}
	edgesPut(t, db, namespace, edge)
	require.Equal(t, []edges.Edge{edge}, edgesOut(t, db, namespace, atLimit))
	require.Equal(t, []edges.Edge{edge}, edgesIn(t, db, namespace, "b"))
}

// Advisory R3-corrupt-sibling: Put resolves identity by decoding
// every sibling sharing the From value, so a corrupt sibling blocks
// new Puts closed, writing nothing. Delete returns on first match:
// deleting the valid edge created BEFORE the corrupt sibling
// succeeds; deleting the corrupt triple itself (or an absent triple
// with the same From) must scan past it and fails closed.
func TestCorruptSiblingBlocksPutAndDelete(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-corrupt-sibling"
	edgesRegister(t, namespace)
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "keep"})
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "c", Type: "imports", Provenance: "bad"})
	var badKey []byte
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		seq, errSeek := tx.SeekRecordIndex([]byte(namespace), []byte(edges.IndexByTo), []byte("c"))
		require.NoError(t, errSeek)
		for k := range seq {
			badKey = append([]byte(nil), k...)
		}
		return nil
	}))
	require.NotEmpty(t, badKey)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		rec, errGet := tx.GetRecord([]byte(namespace), badKey)
		require.NoError(t, errGet)
		rec.Data = []byte{0xff, 0x00}
		raw, errMarshal := records.Marshal(rec)
		require.NoError(t, errMarshal)
		return tx.Bucket([]byte(namespace)).Put(badKey, raw)
	}))
	errPut := db.Update(func(tx *gneiss.Tx) error {
		return edges.Put(tx, namespace, edges.Edge{From: "a", To: "d", Type: "calls"})
	})
	require.True(t, errors.Is(errPut, edges.ErrCorruptEdge), "put over corrupt sibling: got %v", errPut)
	// findByTriple returns on first match in key order: the valid
	// edge (created first) matches before the corrupt sibling is
	// decoded, so deleting IT succeeds; the corrupt row remains.
	errDelete := db.Update(func(tx *gneiss.Tx) error {
		return edges.Delete(tx, namespace, "a", "b", "calls")
	})
	require.NoError(t, errDelete)
	require.Equal(t, 1, edgesBucketCount(t, db, namespace), "only the corrupt sibling remains")
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errSeek := edges.Out(tx, namespace, "a")
		require.True(t, errors.Is(errSeek, edges.ErrCorruptEdge), "seek after delete: got %v", errSeek)
		return nil
	}))
	// Deletes that must scan PAST the corrupt sibling fail closed:
	// the corrupt triple itself, and an absent triple sharing From.
	errDeleteCorrupt := db.Update(func(tx *gneiss.Tx) error {
		return edges.Delete(tx, namespace, "a", "c", "imports")
	})
	require.True(t, errors.Is(errDeleteCorrupt, edges.ErrCorruptEdge), "delete corrupt triple: got %v", errDeleteCorrupt)
	errDeleteAbsent := db.Update(func(tx *gneiss.Tx) error {
		return edges.Delete(tx, namespace, "a", "zzz", "calls")
	})
	require.True(t, errors.Is(errDeleteAbsent, edges.ErrCorruptEdge), "delete absent past corrupt: got %v", errDeleteAbsent)
	require.Equal(t, 1, edgesBucketCount(t, db, namespace), "corrupt row still present, nothing else written")
}

// Advisory R3-handwritten-payload-tolerances: absent provenance
// defaults to "", unknown extra keys are tolerated, mistyped or
// missing identity fields are corrupt (fail at index maintenance).
func TestHandwrittenPayloadTolerances(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-handwritten"
	edgesRegister(t, namespace)
	seed := func(t *testing.T, payload map[string]any) error {
		t.Helper()
		raw, errEncode := records.EncodePayload(payload)
		require.NoError(t, errEncode)
		return db.Update(func(tx *gneiss.Tx) error {
			_, errCreate := tx.CreateRecord(namespace, raw, nil)
			return errCreate
		})
	}
	require.NoError(t, seed(t, map[string]any{"from": "a", "to": "b", "type": "calls"}))
	require.NoError(t, seed(t, map[string]any{"from": "a", "to": "c", "type": "imports", "provenance": "p", "extra_future_field": "x"}))
	require.Equal(t, []edges.Edge{
		{From: "a", To: "b", Type: "calls", Provenance: ""},
		{From: "a", To: "c", Type: "imports", Provenance: "p"},
	}, edgesOut(t, db, namespace, "a"))
	errSeed := seed(t, map[string]any{"from": "a", "to": "d", "type": "calls", "provenance": 42})
	require.True(t, errors.Is(errSeed, edges.ErrCorruptEdge), "mistyped provenance seed: got %v", errSeed)
	errSeed = seed(t, map[string]any{"from": "a", "type": "calls"})
	require.True(t, errors.Is(errSeed, edges.ErrCorruptEdge), "missing-to seed: got %v", errSeed)
}

// Advisory R3-history-replace-version: the history version appended
// on replace carries the live row's Version and UpdatedAt.
func TestHistoryReplaceVersionMatchesLive(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-histver"
	edgesRegister(t, namespace)
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "v1"})
	edgesPut(t, db, namespace, edges.Edge{From: "a", To: "b", Type: "calls", Provenance: "v2"})
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		seq, errSeek := tx.SeekRecordIndex([]byte(namespace), []byte(edges.IndexByFrom), []byte("a"))
		require.NoError(t, errSeek)
		var live records.Record
		found := false
		for k := range seq {
			rec, errGet := tx.GetRecord([]byte(namespace), append([]byte(nil), k...))
			require.NoError(t, errGet)
			live, found = rec, true
		}
		require.True(t, found)
		latest, _, errLatest := history.Latest(tx, namespace, string(live.Key()))
		require.NoError(t, errLatest)
		require.Equal(t, live.Version, latest.Version, "history version must equal live version after replace")
		require.True(t, live.UpdatedAt.Equal(latest.UpdatedAt), "history UpdatedAt %v != live %v", latest.UpdatedAt, live.UpdatedAt)
		return nil
	}))
}

// Advisory R3-oversized-seek: oversized value on a registered
// namespace is the empty fast path; on an unregistered namespace
// both empty and oversized values fail with ErrNoSuchIndex.
func TestOversizedSeekPaths(t *testing.T) {
	db := edgesOpenDB(t)
	namespace := "edge-overseek"
	edgesRegister(t, namespace)
	big := strings.Repeat("x", gneiss.MaxKeySize+1)
	require.Empty(t, edgesOut(t, db, namespace, big))
	unregistered := "edge-overseek-unreg"
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errEmpty := edges.Out(tx, unregistered, "")
		require.True(t, errors.Is(errEmpty, index.ErrNoSuchIndex), "empty/unregistered: got %v", errEmpty)
		_, errBig := edges.Out(tx, unregistered, big)
		require.True(t, errors.Is(errBig, index.ErrNoSuchIndex), "oversize/unregistered: got %v", errBig)
		return nil
	}))
}

// Advisory R3-register-panic: Register panics on empty, reserved,
// or oversized namespaces (setup-time programmer error).
func TestRegisterPanicsOnBadNamespace(t *testing.T) {
	require.Panics(t, func() { edges.Register("") })
	require.Panics(t, func() { edges.Register(index.RootBucket) })
	require.Panics(t, func() { edges.Register(records.SchemaBucketName) })
	require.Panics(t, func() { edges.Register(strings.Repeat("n", gneiss.MaxKeySize+1)) })
}
