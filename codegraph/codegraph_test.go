package codegraph_test

// T3 RED (S2, S6, S7): CodeGraph schema domain package over the
// records/index/history substrate. Table-driven + TempDir through the
// public codegraph surface. The index registry is process-global: no
// t.Parallel anywhere in this file, a unique namespace per test,
// cleanup unregisters.
//
// Reference shapes this schema mirrors (data shapes only — no
// Crystallize code is copied or imported):
//   - Node/Symbol fields kind/name/qualpath/file/start_line/end_line/
//     language: Crystallize internal/ast/symbol.go:27-36.
//   - Stable ID preimage file:kind:name:line:
//     Crystallize internal/codebase/stable_id.go:39-56.
//   - File provenance path/size/mtime_ns/sha256/spans plus the
//     extractor stamp: Crystallize internal/codebase/batch/types.go:17-48
//     (DeclSpan name/kind/line/end_line; BaselineRow
//     path/size/mtime_ns/sha256/spans).

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/codegraph"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/records"
)

func cgOpenDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, errOpen := gneiss.Open(filepath.Join(t.TempDir(), "codegraph.db"), 0o600, nil)
	require.NoError(t, errOpen)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func cgRegister(t *testing.T, namespace string) {
	t.Helper()
	codegraph.Register(namespace)
	t.Cleanup(func() { codegraph.Unregister(namespace) })
}

func cgPutNode(t *testing.T, db *gneiss.DB, namespace string, node codegraph.Node) string {
	t.Helper()
	var stableID string
	var errPut error
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		stableID, errPut = codegraph.PutNode(tx, namespace, node)
		return errPut
	}))
	return stableID
}

func cgNodesByFile(t *testing.T, db *gneiss.DB, namespace, file string) []codegraph.Node {
	t.Helper()
	var out []codegraph.Node
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = codegraph.NodesByFile(tx, namespace, file)
		return errSeek
	}))
	return out
}

func cgNodesByKind(t *testing.T, db *gneiss.DB, namespace, kind string) []codegraph.Node {
	t.Helper()
	var out []codegraph.Node
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errSeek error
		out, errSeek = codegraph.NodesByKind(tx, namespace, kind)
		return errSeek
	}))
	return out
}

func cgPutFile(t *testing.T, db *gneiss.DB, namespace string, file codegraph.FileProvenance) {
	t.Helper()
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return codegraph.PutFileProvenance(tx, namespace, file)
	}))
}

func cgGetFile(t *testing.T, db *gneiss.DB, namespace, path string) (codegraph.FileProvenance, bool) {
	t.Helper()
	var out codegraph.FileProvenance
	var found bool
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errGet error
		out, found, errGet = codegraph.GetFileProvenance(tx, namespace, path)
		return errGet
	}))
	return out, found
}

func cgBucketCount(t *testing.T, db *gneiss.DB, bucket []byte) int {
	t.Helper()
	count := 0
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket(bucket)
		if bkt == nil {
			return nil
		}
		return bkt.ForEach(func(_, _ []byte) error { count++; return nil })
	}))
	return count
}

func cgNodeCount(t *testing.T, db *gneiss.DB, namespace string) int {
	t.Helper()
	return cgBucketCount(t, db, codegraph.NodesBucketName(namespace))
}

func cgFileCount(t *testing.T, db *gneiss.DB, namespace string) int {
	t.Helper()
	return cgBucketCount(t, db, codegraph.FilesBucketName(namespace))
}

// cgExpectedStableID is the independent oracle for the stable-ID
// formula: crypto/sha256 over the literal documented preimage
// file + ":" + kind + ":" + name + ":" + start_line (decimal), first
// 32 hex chars, prefixed with kind + ":". It never calls consumer
// code.
func cgExpectedStableID(kind, file, name string, startLine int) string {
	preimage := file + ":" + kind + ":" + name + ":" + strconv.Itoa(startLine)
	sum := sha256.Sum256([]byte(preimage))
	return kind + ":" + hex.EncodeToString(sum[:])[:32]
}

func cgWithStableID(node codegraph.Node) codegraph.Node {
	node.ID = cgExpectedStableID(node.Kind, node.File, node.Name, node.StartLine)
	return node
}

// The stable-ID vector is pinned against a test-local SHA-256 over
// the literal preimage string (file:kind:name:line), never computed
// by calling the code under test.
func TestStableIDVectorMatchesDocumentedFormula(t *testing.T) {
	sum := sha256.Sum256([]byte("internal/graph/graph.go:function:Build:42"))
	want := "function:" + hex.EncodeToString(sum[:])[:32]

	node := codegraph.Node{Kind: "function", File: "internal/graph/graph.go", Name: "Build", StartLine: 42, EndLine: 50}
	require.Equal(t, want, codegraph.StableID(node))
	require.Equal(t, want, cgExpectedStableID("function", "internal/graph/graph.go", "Build", 42))

	// Determinism and sensitivity: same inputs, same ID; a moved
	// start line or a different kind is a different symbol.
	require.Equal(t, want, codegraph.StableID(node))
	moved := node
	moved.StartLine = 43
	require.NotEqual(t, want, codegraph.StableID(moved))
	renamedKind := node
	renamedKind.Kind = "method"
	require.True(t, strings.HasPrefix(codegraph.StableID(renamedKind), "method:"))
	require.NotEqual(t, want, codegraph.StableID(renamedKind))
}

// Put + seek by file and by kind return exact sets in canonical
// order (File, StartLine, EndLine, Kind, Name, QualPath, Language,
// ID), independent of insertion order. Node fields mirror the
// reference Symbol shape (symbol.go:27-36).
func TestPutNodeSeekByFileAndKindExactSets(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-seek"
	cgRegister(t, namespace)

	alpha := codegraph.Node{Kind: "function", Name: "Alpha", QualPath: "pkg", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"}
	beta := codegraph.Node{Kind: "method", Name: "Beta", QualPath: "pkg.Config", File: "pkg/a.go", StartLine: 5, EndLine: 9, Language: "golang"}
	gamma := codegraph.Node{Kind: "function", Name: "Gamma", QualPath: "pkg", File: "pkg/a.go", StartLine: 30, EndLine: 40, Language: "golang"}
	alphaInB := codegraph.Node{Kind: "function", Name: "Alpha", QualPath: "other", File: "pkg/b.go", StartLine: 10, EndLine: 20, Language: "golang"}
	config := codegraph.Node{Kind: "type", Name: "Config", QualPath: "", File: "pkg/b.go", StartLine: 1, EndLine: 3, Language: "golang"}

	// Deliberately shuffled insertion order.
	for _, node := range []codegraph.Node{alphaInB, gamma, alpha, config, beta} {
		gotID := cgPutNode(t, db, namespace, node)
		require.Equal(t, cgExpectedStableID(node.Kind, node.File, node.Name, node.StartLine), gotID)
	}

	require.Equal(t, []codegraph.Node{
		cgWithStableID(beta),
		cgWithStableID(alpha),
		cgWithStableID(gamma),
	}, cgNodesByFile(t, db, namespace, "pkg/a.go"))
	require.Equal(t, []codegraph.Node{
		cgWithStableID(config),
		cgWithStableID(alphaInB),
	}, cgNodesByFile(t, db, namespace, "pkg/b.go"))
	require.Equal(t, []codegraph.Node{
		cgWithStableID(alpha),
		cgWithStableID(gamma),
		cgWithStableID(alphaInB),
	}, cgNodesByKind(t, db, namespace, "function"))
	require.Equal(t, []codegraph.Node{cgWithStableID(beta)}, cgNodesByKind(t, db, namespace, "method"))
	require.Equal(t, []codegraph.Node{cgWithStableID(config)}, cgNodesByKind(t, db, namespace, "type"))
	require.Equal(t, 5, cgNodeCount(t, db, namespace))
}

// Unknown file/kind (and empty/oversize seek values on a registered
// namespace) read empty with nil error, never an error path.
func TestUnknownSeekEmptyNotError(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-unknown"
	cgRegister(t, namespace)
	cgPutNode(t, db, namespace, codegraph.Node{Kind: "function", Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"})

	big := strings.Repeat("x", gneiss.MaxKeySize+1)
	for _, value := range []string{"missing", "", big} {
		require.Empty(t, cgNodesByFile(t, db, namespace, value), "NodesByFile(%q)", value)
		require.Empty(t, cgNodesByKind(t, db, namespace, value), "NodesByKind(%q)", value)
	}
	_, found := cgGetFile(t, db, namespace, "pkg/missing.go")
	require.False(t, found)
}

// Re-putting a node with the same stable ID replaces it in place:
// one row, new content verbatim (end line, qualpath, language),
// never a duplicate. A different start line is a different node.
func TestReplaceInPlaceSameStableID(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-replace"
	cgRegister(t, namespace)

	original := codegraph.Node{Kind: "function", Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"}
	cgPutNode(t, db, namespace, original)

	replaced := original
	replaced.EndLine = 25
	replaced.QualPath = "pkg.sub"
	replaced.ID = cgExpectedStableID(original.Kind, original.File, original.Name, original.StartLine)
	gotID := cgPutNode(t, db, namespace, replaced)
	require.Equal(t, replaced.ID, gotID)
	require.Equal(t, 1, cgNodeCount(t, db, namespace))
	require.Equal(t, []codegraph.Node{cgWithStableID(replaced)}, cgNodesByFile(t, db, namespace, "pkg/a.go"))
	require.Equal(t, []codegraph.Node{cgWithStableID(replaced)}, cgNodesByKind(t, db, namespace, "function"))

	// Identical re-put changes nothing observable.
	cgPutNode(t, db, namespace, replaced)
	require.Equal(t, 1, cgNodeCount(t, db, namespace))

	// Same kind/name/file at a different start line: distinct node.
	moved := original
	moved.StartLine = 11
	moved.EndLine = 21
	cgPutNode(t, db, namespace, moved)
	require.Equal(t, 2, cgNodeCount(t, db, namespace))
}

// Zero lines are the accepted boundary: a module-style node with
// StartLine=EndLine=0 stores (negative lines refuse, pinned in
// TestNodeValidationFailClosed).
func TestZeroLineModuleNodeAccepted(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-zeroline"
	cgRegister(t, namespace)

	moduleNode := codegraph.Node{Kind: "module", Name: "pkg", File: "pkg/a.go", StartLine: 0, EndLine: 0, Language: "golang"}
	gotID := cgPutNode(t, db, namespace, moduleNode)
	require.Equal(t, cgExpectedStableID("module", "pkg/a.go", "pkg", 0), gotID)
	require.Equal(t, []codegraph.Node{cgWithStableID(moduleNode)}, cgNodesByFile(t, db, namespace, "pkg/a.go"))
}

// File provenance round-trips verbatim and re-put by path replaces
// in place. Fields mirror BaselineRow + DeclSpan
// (batch/types.go:17-48); the extractor stamp is opaque data here.
func TestFileProvenanceRoundTripAndReplace(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-file"
	cgRegister(t, namespace)

	fileA := codegraph.FileProvenance{
		Path:           "pkg/a.go",
		Size:           1234,
		MtimeNs:        1700000000000000000,
		SHA256:         "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		ExtractorStamp: "ev5:0123456789abcdef",
		Spans: []codegraph.Span{
			{Name: "Beta", Kind: "method", Line: 5, EndLine: 9},
			{Name: "Alpha", Kind: "function", Line: 10, EndLine: 20},
		},
	}
	cgPutFile(t, db, namespace, fileA)
	got, found := cgGetFile(t, db, namespace, "pkg/a.go")
	require.True(t, found)
	require.Equal(t, fileA, got)

	replaced := fileA
	replaced.Size = 2222
	replaced.MtimeNs = 1700000000000000001
	replaced.SHA256 = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	replaced.ExtractorStamp = "ev6:fedcba9876543210"
	replaced.Spans = []codegraph.Span{{Name: "Alpha", Kind: "function", Line: 10, EndLine: 25}}
	// A file with no spans round-trips with no spans.
	cgPutFile(t, db, namespace, replaced)
	require.Equal(t, 1, cgFileCount(t, db, namespace))
	got, found = cgGetFile(t, db, namespace, "pkg/a.go")
	require.True(t, found)
	require.Equal(t, replaced, got)

	emptySpans := codegraph.FileProvenance{Path: "pkg/empty.go", Size: 0, MtimeNs: 0, SHA256: "", ExtractorStamp: "", Spans: nil}
	cgPutFile(t, db, namespace, emptySpans)
	got, found = cgGetFile(t, db, namespace, "pkg/empty.go")
	require.True(t, found)
	require.Equal(t, "pkg/empty.go", got.Path)
	require.Empty(t, got.Spans)
	require.Equal(t, 2, cgFileCount(t, db, namespace))
}

// Node validation fails closed and writes nothing: empty
// kind/name/file, negative lines, end before start, oversize
// fields, a caller-supplied ID that disagrees with the computed
// stable ID, empty/reserved namespace, and read-tx writes.
func TestNodeValidationFailClosed(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-node-validation"
	cgRegister(t, namespace)

	big := strings.Repeat("x", gneiss.MaxKeySize+1)
	valid := codegraph.Node{Kind: "function", Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"}
	for _, tc := range []struct {
		name string
		node codegraph.Node
		want error
	}{
		{"empty-kind", codegraph.Node{Kind: "", Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: 20}, codegraph.ErrEmptyField},
		{"empty-name", codegraph.Node{Kind: "function", Name: "", File: "pkg/a.go", StartLine: 10, EndLine: 20}, codegraph.ErrEmptyField},
		{"empty-file", codegraph.Node{Kind: "function", Name: "Alpha", File: "", StartLine: 10, EndLine: 20}, codegraph.ErrEmptyField},
		{"negative-start", codegraph.Node{Kind: "function", Name: "Alpha", File: "pkg/a.go", StartLine: -1, EndLine: 20}, codegraph.ErrInvalidLineRange},
		{"negative-end", codegraph.Node{Kind: "function", Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: -1}, codegraph.ErrInvalidLineRange},
		{"end-before-start", codegraph.Node{Kind: "function", Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: 9}, codegraph.ErrInvalidLineRange},
		{"oversize-kind", codegraph.Node{Kind: big, Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: 20}, codegraph.ErrFieldTooLarge},
		{"oversize-name", codegraph.Node{Kind: "function", Name: big, File: "pkg/a.go", StartLine: 10, EndLine: 20}, codegraph.ErrFieldTooLarge},
		{"oversize-file", codegraph.Node{Kind: "function", Name: "Alpha", File: big, StartLine: 10, EndLine: 20}, codegraph.ErrFieldTooLarge},
		{"oversize-qualpath", codegraph.Node{Kind: "function", Name: "Alpha", QualPath: big, File: "pkg/a.go", StartLine: 10, EndLine: 20}, codegraph.ErrFieldTooLarge},
		{"oversize-language", codegraph.Node{Kind: "function", Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: big}, codegraph.ErrFieldTooLarge},
		{"stable-id-mismatch", codegraph.Node{ID: "function:00000000000000000000000000000000", Kind: "function", Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: 20}, codegraph.ErrStableIDMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var errPut error
			require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
				_, errPut = codegraph.PutNode(tx, namespace, tc.node)
				return nil
			}))
			require.True(t, errors.Is(errPut, tc.want), "node %+v: got %v, want %v", tc.node, errPut, tc.want)
		})
	}
	require.Equal(t, 0, cgNodeCount(t, db, namespace))

	var errPut error
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, errPut = codegraph.PutNode(tx, "", valid)
		return nil
	}))
	require.True(t, errors.Is(errPut, codegraph.ErrEmptyNamespace), "empty ns: got %v", errPut)
	for _, reserved := range []string{index.RootBucket, records.SchemaBucketName} {
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			_, errPut = codegraph.PutNode(tx, reserved, valid)
			return nil
		}))
		require.True(t, errors.Is(errPut, codegraph.ErrReservedNamespace), "reserved ns %q: got %v", reserved, errPut)
	}

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errReadPut := codegraph.PutNode(tx, namespace, valid)
		require.True(t, errors.Is(errReadPut, codegraph.ErrTxNotWritable), "read-tx put: got %v", errReadPut)
		errReadFile := codegraph.PutFileProvenance(tx, namespace, codegraph.FileProvenance{Path: "pkg/a.go", Size: 1})
		require.True(t, errors.Is(errReadFile, codegraph.ErrTxNotWritable), "read-tx file put: got %v", errReadFile)
		return nil
	}))
	require.Equal(t, 0, cgNodeCount(t, db, namespace))
	require.Equal(t, 0, cgFileCount(t, db, namespace))
}

// File provenance validation fails closed and writes nothing:
// empty/oversize path, negative size/mtime, oversize opaque
// fields, and invalid spans.
func TestFileValidationFailClosed(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-file-validation"
	cgRegister(t, namespace)

	big := strings.Repeat("x", gneiss.MaxKeySize+1)
	for _, tc := range []struct {
		name string
		file codegraph.FileProvenance
		want error
	}{
		{"empty-path", codegraph.FileProvenance{Path: "", Size: 10}, codegraph.ErrEmptyField},
		{"oversize-path", codegraph.FileProvenance{Path: big, Size: 10}, codegraph.ErrFieldTooLarge},
		{"negative-size", codegraph.FileProvenance{Path: "pkg/a.go", Size: -1}, codegraph.ErrNegativeFileField},
		{"negative-mtime", codegraph.FileProvenance{Path: "pkg/a.go", Size: 10, MtimeNs: -1}, codegraph.ErrNegativeFileField},
		{"oversize-sha256", codegraph.FileProvenance{Path: "pkg/a.go", SHA256: big}, codegraph.ErrFieldTooLarge},
		{"oversize-stamp", codegraph.FileProvenance{Path: "pkg/a.go", ExtractorStamp: big}, codegraph.ErrFieldTooLarge},
		{"span-empty-name", codegraph.FileProvenance{Path: "pkg/a.go", Spans: []codegraph.Span{{Name: "", Kind: "function", Line: 1, EndLine: 2}}}, codegraph.ErrEmptyField},
		{"span-empty-kind", codegraph.FileProvenance{Path: "pkg/a.go", Spans: []codegraph.Span{{Name: "Alpha", Kind: "", Line: 1, EndLine: 2}}}, codegraph.ErrEmptyField},
		{"span-negative-line", codegraph.FileProvenance{Path: "pkg/a.go", Spans: []codegraph.Span{{Name: "Alpha", Kind: "function", Line: -1, EndLine: 2}}}, codegraph.ErrInvalidLineRange},
		{"span-end-before-line", codegraph.FileProvenance{Path: "pkg/a.go", Spans: []codegraph.Span{{Name: "Alpha", Kind: "function", Line: 10, EndLine: 9}}}, codegraph.ErrInvalidLineRange},
		{"span-oversize-name", codegraph.FileProvenance{Path: "pkg/a.go", Spans: []codegraph.Span{{Name: big, Kind: "function", Line: 1, EndLine: 2}}}, codegraph.ErrFieldTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var errPut error
			require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
				errPut = codegraph.PutFileProvenance(tx, namespace, tc.file)
				return nil
			}))
			require.True(t, errors.Is(errPut, tc.want), "file %+v: got %v, want %v", tc.file, errPut, tc.want)
		})
	}
	require.Equal(t, 0, cgFileCount(t, db, namespace))
}

// Failing Puts captured inside one committing tx write nothing:
// live rows and seeks unchanged (same-tx probe style, stronger
// than rollback-masked errors).
func TestValidationInTxLeavesStoreUnchanged(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-valid-intx"
	cgRegister(t, namespace)

	keepNode := codegraph.Node{Kind: "function", Name: "Keep", QualPath: "pkg", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"}
	cgPutNode(t, db, namespace, keepNode)
	keepFile := codegraph.FileProvenance{
		Path: "pkg/a.go", Size: 100, MtimeNs: 1700000000000000000,
		SHA256:         "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		ExtractorStamp: "ev5:0123456789abcdef",
		Spans:          []codegraph.Span{{Name: "Keep", Kind: "function", Line: 10, EndLine: 20}},
	}
	cgPutFile(t, db, namespace, keepFile)

	big := strings.Repeat("x", gneiss.MaxKeySize+1)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		for _, tc := range []struct {
			node codegraph.Node
			want error
		}{
			{codegraph.Node{Kind: "", Name: "X", File: "pkg/a.go", StartLine: 1, EndLine: 2}, codegraph.ErrEmptyField},
			{codegraph.Node{Kind: "function", Name: "X", File: "pkg/a.go", StartLine: 10, EndLine: 9}, codegraph.ErrInvalidLineRange},
			{codegraph.Node{Kind: big, Name: "X", File: "pkg/a.go", StartLine: 1, EndLine: 2}, codegraph.ErrFieldTooLarge},
		} {
			_, errPut := codegraph.PutNode(tx, namespace, tc.node)
			require.True(t, errors.Is(errPut, tc.want), "node %+v: got %v", tc.node, errPut)
		}
		for _, tc := range []struct {
			file codegraph.FileProvenance
			want error
		}{
			{codegraph.FileProvenance{Path: "", Size: 1}, codegraph.ErrEmptyField},
			{codegraph.FileProvenance{Path: "pkg/a.go", Size: -5}, codegraph.ErrNegativeFileField},
			{codegraph.FileProvenance{Path: big}, codegraph.ErrFieldTooLarge},
		} {
			errPut := codegraph.PutFileProvenance(tx, namespace, tc.file)
			require.True(t, errors.Is(errPut, tc.want), "file %+v: got %v", tc.file, errPut)
		}
		return nil
	}))

	require.Equal(t, 1, cgNodeCount(t, db, namespace))
	require.Equal(t, 1, cgFileCount(t, db, namespace))
	require.Equal(t, []codegraph.Node{cgWithStableID(keepNode)}, cgNodesByFile(t, db, namespace, "pkg/a.go"))
	gotFile, found := cgGetFile(t, db, namespace, "pkg/a.go")
	require.True(t, found)
	require.Equal(t, keepFile, gotFile)
}

// Same-tx visibility: Put, seek, replace-Put and a file Put/Get
// inside ONE transaction see each other's effects.
func TestSameTxVisibility(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-sametx"
	cgRegister(t, namespace)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		node := codegraph.Node{Kind: "function", Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"}
		putID, errPut := codegraph.PutNode(tx, namespace, node)
		require.NoError(t, errPut)
		require.Equal(t, cgExpectedStableID(node.Kind, node.File, node.Name, node.StartLine), putID)

		got, errSeek := codegraph.NodesByFile(tx, namespace, "pkg/a.go")
		require.NoError(t, errSeek)
		require.Equal(t, []codegraph.Node{cgWithStableID(node)}, got)
		got, errSeek = codegraph.NodesByKind(tx, namespace, "function")
		require.NoError(t, errSeek)
		require.Equal(t, []codegraph.Node{cgWithStableID(node)}, got)

		replaced := node
		replaced.EndLine = 99
		_, errPut = codegraph.PutNode(tx, namespace, replaced)
		require.NoError(t, errPut)
		got, errSeek = codegraph.NodesByFile(tx, namespace, "pkg/a.go")
		require.NoError(t, errSeek)
		require.Equal(t, []codegraph.Node{cgWithStableID(replaced)}, got, "same-tx replace must be visible")

		file := codegraph.FileProvenance{Path: "pkg/a.go", Size: 10, MtimeNs: 5, SHA256: "abc", ExtractorStamp: "ev5:x"}
		require.NoError(t, codegraph.PutFileProvenance(tx, namespace, file))
		gotFile, found, errGet := codegraph.GetFileProvenance(tx, namespace, "pkg/a.go")
		require.NoError(t, errGet)
		require.True(t, found)
		require.Equal(t, file, gotFile)
		return nil
	}))
	require.Equal(t, 1, cgNodeCount(t, db, namespace))
	require.Equal(t, 1, cgFileCount(t, db, namespace))
}

// History inherited: every Put appends a history version in the
// same tx under the record bucket (create = seq 1, replace = seq 2
// with the new payload, history version/UpdatedAt equal to live).
func TestHistoryInherited(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-history"
	cgRegister(t, namespace)

	node := codegraph.Node{Kind: "function", Name: "Alpha", QualPath: "pkg", File: "hist.go", StartLine: 10, EndLine: 20, Language: "golang"}
	cgPutNode(t, db, namespace, node)

	var recordKey string
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		keys, errSeek := tx.SeekRecordIndex(codegraph.NodesBucketName(namespace), []byte(codegraph.IndexByFile), []byte("hist.go"))
		require.NoError(t, errSeek)
		for key := range keys {
			recordKey = string(key)
		}
		return nil
	}))
	require.NotEmpty(t, recordKey)
	nodesBucket := string(codegraph.NodesBucketName(namespace))

	latestField := func(field string) any {
		var value any
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			rec, _, errLatest := history.Latest(tx, nodesBucket, recordKey)
			require.NoError(t, errLatest)
			fields, errDecode := records.DecodePayload(rec.Data)
			require.NoError(t, errDecode)
			value = fields[field]
			return nil
		}))
		return value
	}
	require.Equal(t, cgExpectedStableID(node.Kind, node.File, node.Name, node.StartLine), latestField("stable_id"))
	require.Equal(t, "pkg", latestField("qualpath"))

	replaced := node
	replaced.EndLine = 30
	replaced.QualPath = "pkg.sub"
	cgPutNode(t, db, namespace, replaced)
	require.Equal(t, "pkg.sub", latestField("qualpath"))

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		keys, errSeek := tx.SeekRecordIndex(codegraph.NodesBucketName(namespace), []byte(codegraph.IndexByFile), []byte("hist.go"))
		require.NoError(t, errSeek)
		var live records.Record
		found := false
		for key := range keys {
			rec, errGet := tx.GetRecord(codegraph.NodesBucketName(namespace), append([]byte(nil), key...))
			require.NoError(t, errGet)
			live, found = rec, true
		}
		require.True(t, found)
		latest, sequence, errLatest := history.Latest(tx, nodesBucket, recordKey)
		require.NoError(t, errLatest)
		require.Equal(t, uint64(2), sequence)
		require.Equal(t, live.Version, latest.Version, "history version must equal live version after replace")
		require.True(t, live.UpdatedAt.Equal(latest.UpdatedAt), "history UpdatedAt %v != live %v", latest.UpdatedAt, live.UpdatedAt)
		return nil
	}))
}

// Unregistered namespace: writes and seeks fail closed with
// index.ErrNoSuchIndex, and nothing is written. Empty/oversize
// seek values on an unregistered namespace fail the same way.
func TestUnregisteredFailsClosed(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-unregistered"
	node := codegraph.Node{Kind: "function", Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: 20}

	var errPut error
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, errPut = codegraph.PutNode(tx, namespace, node)
		return nil
	}))
	require.True(t, errors.Is(errPut, index.ErrNoSuchIndex), "put node: got %v", errPut)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		errPut = codegraph.PutFileProvenance(tx, namespace, codegraph.FileProvenance{Path: "pkg/a.go", Size: 1})
		return nil
	}))
	require.True(t, errors.Is(errPut, index.ErrNoSuchIndex), "put file: got %v", errPut)
	require.Equal(t, 0, cgNodeCount(t, db, namespace))
	require.Equal(t, 0, cgFileCount(t, db, namespace))

	big := strings.Repeat("x", gneiss.MaxKeySize+1)
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errSeek := codegraph.NodesByFile(tx, namespace, "pkg/a.go")
		require.True(t, errors.Is(errSeek, index.ErrNoSuchIndex), "seek: got %v", errSeek)
		_, errSeek = codegraph.NodesByFile(tx, namespace, "")
		require.True(t, errors.Is(errSeek, index.ErrNoSuchIndex), "empty seek unregistered: got %v", errSeek)
		_, errSeek = codegraph.NodesByKind(tx, namespace, big)
		require.True(t, errors.Is(errSeek, index.ErrNoSuchIndex), "oversize seek unregistered: got %v", errSeek)
		_, _, errGet := codegraph.GetFileProvenance(tx, namespace, "pkg/a.go")
		require.True(t, errors.Is(errGet, index.ErrNoSuchIndex), "get file: got %v", errGet)
		return nil
	}))
}

// Bad-namespace seeks fail with the shape sentinel on every value
// shape: namespace validation is unconditional.
func TestSeekBadNamespaceShapeSentinel(t *testing.T) {
	db := cgOpenDB(t)
	for _, tc := range []struct {
		ns   string
		want error
	}{
		{"", codegraph.ErrEmptyNamespace},
		{index.RootBucket, codegraph.ErrReservedNamespace},
		{records.SchemaBucketName, codegraph.ErrReservedNamespace},
		{strings.Repeat("n", gneiss.MaxKeySize+1), codegraph.ErrFieldTooLarge},
	} {
		require.NoError(t, db.View(func(tx *gneiss.Tx) error {
			_, errSeek := codegraph.NodesByFile(tx, tc.ns, "a.go")
			require.True(t, errors.Is(errSeek, tc.want), "ns %q: got %v want %v", tc.ns, errSeek, tc.want)
			_, errSeek = codegraph.NodesByFile(tx, tc.ns, "")
			require.True(t, errors.Is(errSeek, tc.want), "empty-value ns %q: got %v want %v", tc.ns, errSeek, tc.want)
			return nil
		}))
	}
}

// A raw-corrupted stored node payload fails closed on every seek
// surface, never silently skipped. A hand-written row whose
// stable_id disagrees with its fields is corrupt at seed time.
func TestCorruptPayloadFailsClosed(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-corrupt"
	cgRegister(t, namespace)
	cgPutNode(t, db, namespace, codegraph.Node{Kind: "function", Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"})

	var key []byte
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		keys, errSeek := tx.SeekRecordIndex(codegraph.NodesBucketName(namespace), []byte(codegraph.IndexByFile), []byte("pkg/a.go"))
		require.NoError(t, errSeek)
		for k := range keys {
			key = append([]byte(nil), k...)
		}
		return nil
	}))
	require.NotEmpty(t, key)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		rec, errGet := tx.GetRecord(codegraph.NodesBucketName(namespace), key)
		require.NoError(t, errGet)
		rec.Data = []byte{0xff, 0x00}
		raw, errMarshal := records.Marshal(rec)
		require.NoError(t, errMarshal)
		return tx.Bucket(codegraph.NodesBucketName(namespace)).Put(key, raw)
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, errSeek := codegraph.NodesByFile(tx, namespace, "pkg/a.go")
		require.True(t, errors.Is(errSeek, codegraph.ErrCorruptNode), "by file: got %v", errSeek)
		_, errSeek = codegraph.NodesByKind(tx, namespace, "function")
		require.True(t, errors.Is(errSeek, codegraph.ErrCorruptNode), "by kind: got %v", errSeek)
		return nil
	}))

	seedPayload := func(payload map[string]any) error {
		raw, errEncode := records.EncodePayload(payload)
		require.NoError(t, errEncode)
		return db.Update(func(tx *gneiss.Tx) error {
			_, errCreate := tx.CreateRecord(string(codegraph.NodesBucketName(namespace)), raw, nil)
			return errCreate
		})
	}
	errSeed := seedPayload(map[string]any{
		"stable_id": "function:00000000000000000000000000000000",
		"kind":      "function", "name": "Beta", "file": "pkg/a.go",
		"start_line": 30, "end_line": 40,
	})
	require.True(t, errors.Is(errSeed, codegraph.ErrCorruptNode), "stable_id mismatch seed: got %v", errSeed)
	errSeed = seedPayload(map[string]any{
		"kind": "function", "name": "Beta", "file": "pkg/a.go",
		"start_line": "30", "end_line": 40,
	})
	require.True(t, errors.Is(errSeed, codegraph.ErrCorruptNode), "mistyped start_line seed: got %v", errSeed)
}

// Hand-written fixture rows shaped like the reference Symbol
// (no stable_id, no qualpath/language) are tolerated: the stable
// ID is derived, absent optional strings default to "".
func TestHandwrittenPayloadTolerance(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-handwritten"
	cgRegister(t, namespace)

	raw, errEncode := records.EncodePayload(map[string]any{
		"kind": "function", "name": "Alpha", "file": "pkg/a.go",
		"start_line": 10, "end_line": 20,
	})
	require.NoError(t, errEncode)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, errCreate := tx.CreateRecord(string(codegraph.NodesBucketName(namespace)), raw, nil)
		return errCreate
	}))

	want := cgWithStableID(codegraph.Node{Kind: "function", Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: 20})
	require.Equal(t, []codegraph.Node{want}, cgNodesByFile(t, db, namespace, "pkg/a.go"))
}

// Restart persistence: definitions are process memory; after
// close+reopen+re-register, pre-restart nodes and file provenance
// must remain seekable.
func TestRestartPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "codegraph-restart.db")
	namespace := "cg-restart"
	codegraph.Register(namespace)
	db, errOpen := gneiss.Open(path, 0o600, nil)
	require.NoError(t, errOpen)
	node := codegraph.Node{Kind: "function", Name: "Alpha", QualPath: "pkg", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"}
	cgPutNode(t, db, namespace, node)
	file := codegraph.FileProvenance{Path: "pkg/a.go", Size: 42, MtimeNs: 7, SHA256: "abc", ExtractorStamp: "ev5:0123456789abcdef"}
	cgPutFile(t, db, namespace, file)
	require.NoError(t, db.Close())
	codegraph.Unregister(namespace)

	codegraph.Register(namespace)
	reopened, errOpen := gneiss.Open(path, 0o600, nil)
	require.NoError(t, errOpen)
	defer func() { _ = reopened.Close() }()
	t.Cleanup(func() { codegraph.Unregister(namespace) })
	require.Equal(t, []codegraph.Node{cgWithStableID(node)}, cgNodesByFile(t, reopened, namespace, "pkg/a.go"))
	gotFile, found := cgGetFile(t, reopened, namespace, "pkg/a.go")
	require.True(t, found)
	require.Equal(t, file, gotFile)
}

// Exactly-at-limit acceptance: a kind and a file path of exactly
// MaxKeySize bytes store and seek (index bucket naming boundary).
func TestExactlyAtLimitAccepted(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-atlimit"
	cgRegister(t, namespace)

	atLimitKind := strings.Repeat("k", gneiss.MaxKeySize)
	node := codegraph.Node{Kind: atLimitKind, Name: "Alpha", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"}
	cgPutNode(t, db, namespace, node)
	require.Equal(t, []codegraph.Node{cgWithStableID(node)}, cgNodesByKind(t, db, namespace, atLimitKind))
	require.Equal(t, []codegraph.Node{cgWithStableID(node)}, cgNodesByFile(t, db, namespace, "pkg/a.go"))

	atLimitPath := strings.Repeat("p", gneiss.MaxKeySize)
	file := codegraph.FileProvenance{Path: atLimitPath, Size: 1, SHA256: "abc"}
	cgPutFile(t, db, namespace, file)
	gotFile, found := cgGetFile(t, db, namespace, atLimitPath)
	require.True(t, found)
	require.Equal(t, file, gotFile)
}

// Register panics on empty, reserved, or oversized namespaces
// (setup-time programmer error, mirroring index.Define/edges).
func TestRegisterPanicsOnBadNamespace(t *testing.T) {
	require.Panics(t, func() { codegraph.Register("") })
	require.Panics(t, func() { codegraph.Register(index.RootBucket) })
	require.Panics(t, func() { codegraph.Register(records.SchemaBucketName) })
	require.Panics(t, func() { codegraph.Register(strings.Repeat("n", gneiss.MaxKeySize)) })
}

// The nodes bucket dumps through the generic JSONL primitive with
// the hand-shaped field names of the reference shapes.
func TestNodesBucketExportJSONLShape(t *testing.T) {
	db := cgOpenDB(t)
	namespace := "cg-jsonl"
	cgRegister(t, namespace)
	node := codegraph.Node{Kind: "function", Name: "Alpha", QualPath: "pkg", File: "pkg/a.go", StartLine: 10, EndLine: 20, Language: "golang"}
	cgPutNode(t, db, namespace, node)

	var dump strings.Builder
	var lineCount int
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		var errExport error
		lineCount, errExport = tx.ExportJSONL(&dump, string(codegraph.NodesBucketName(namespace)))
		return errExport
	}))
	require.Equal(t, 1, lineCount)
	var line struct {
		Data struct {
			StableID  string `json:"stable_id"`
			Kind      string `json:"kind"`
			Name      string `json:"name"`
			QualPath  string `json:"qualpath"`
			File      string `json:"file"`
			StartLine int    `json:"start_line"`
			EndLine   int    `json:"end_line"`
			Language  string `json:"language"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal([]byte(dump.String()), &line))
	require.Equal(t, cgExpectedStableID(node.Kind, node.File, node.Name, node.StartLine), line.Data.StableID)
	require.Equal(t, node.Kind, line.Data.Kind)
	require.Equal(t, node.Name, line.Data.Name)
	require.Equal(t, node.QualPath, line.Data.QualPath)
	require.Equal(t, node.File, line.Data.File)
	require.Equal(t, node.StartLine, line.Data.StartLine)
	require.Equal(t, node.EndLine, line.Data.EndLine)
	require.Equal(t, node.Language, line.Data.Language)
}
