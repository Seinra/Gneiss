package onto_test

// Advisory pins (native review review-b3aee3d6a9b09190 on
// aff6881): seeks key on Predicate, never RawType; the seek
// empty/oversize fast path fails closed on unregistered
// namespaces (combination pin); QuadsByTriple excludes literal
// quads sharing the queried subject and predicate. Helpers are
// shared with onto_test.go / projections_test.go; no
// t.Parallel (process-global index registry).

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/onto"
)

// ontoAdvSeekError runs one seek and returns its error without
// requiring success, for fail-closed pins.
func ontoAdvSeekError(t *testing.T, db *gneiss.DB, seek func(tx *gneiss.Tx) ([]onto.StoredQuad, error)) error {
	t.Helper()
	var errSeek error
	_ = db.View(func(tx *gneiss.Tx) error {
		_, errSeek = seek(tx)
		return nil
	})
	return errSeek
}

// R3-predicate-rawtype-alias-coverage: every seek keys on
// Predicate; RawType is opaque payload that never reaches an
// index, an edge Type, or a seek result.
func TestOntoAdvisoryPredicateNotRawTypeSeeks(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "advpredrt"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}

	objectQuad := ontoT3ObjectQuad(subject, "links", object, "extracted")
	objectQuad.RawType = "seeAlso"
	literalQuad := ontoT3LiteralQuad(subject, "title", "Alpha", "xsd:string", "")
	literalQuad.RawType = "seeAlso"

	objectID := ontoPutQuad(t, db, namespace, objectQuad, ontoT3Now)
	literalID := ontoPutQuad(t, db, namespace, literalQuad, ontoT3Now)

	ontoT3RequireSeekIDs(t, []string{objectID},
		ontoT3ByPredicate(t, db, namespace, "links"))
	ontoT3RequireSeekIDs(t, []string{},
		ontoT3ByPredicate(t, db, namespace, "seeAlso"))
	ontoT3RequireSeekIDs(t, []string{literalID},
		ontoT3ByPredicate(t, db, namespace, "title"))
	ontoT3RequireSeekIDs(t, []string{literalID},
		ontoT3ByLiteral(t, db, namespace, "title", "Alpha"))
	ontoT3RequireSeekIDs(t, []string{},
		ontoT3ByLiteral(t, db, namespace, "seeAlso", "Alpha"))
	ontoT3RequireSeekIDs(t, []string{objectID},
		ontoT3ByTriple(t, db, namespace, subject, "links", object))
	ontoT3RequireSeekIDs(t, []string{},
		ontoT3ByTriple(t, db, namespace, subject, "seeAlso", object))
}

// R3-seek-fastpath-failclosed-coverage: oversize/empty seeks on
// an UNREGISTERED namespace must error, never empty-success;
// the empty namespace errors for normal values too. The
// registered contrast (non-nil empty, nil error) is pinned in
// the same test so the fast path cannot regress either way.
func TestOntoAdvisorySeekFastpathUnregisteredFailsClosed(t *testing.T) {
	db := ontoOpenDB(t)
	registered := "advreg"
	unregistered := "advunreg"
	ontoRegister(t, registered)
	// `unregistered` is never Registered; "" can never be.

	oversizeSubject := onto.Node{Universe: "wiki", ID: strings.Repeat("s", gneiss.MaxKeySize+1)}
	oversizeObject := onto.Node{Universe: "wiki", ID: strings.Repeat("o", gneiss.MaxKeySize+1)}
	oversizePredicate := strings.Repeat("p", gneiss.MaxKeySize+1)
	shortSubject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	shortObject := onto.Node{Universe: "wiki", ID: "wiki://beta"}

	errorCases := []struct {
		name string
		seek func(tx *gneiss.Tx) ([]onto.StoredQuad, error)
	}{
		{"subject oversize unregistered", func(tx *gneiss.Tx) ([]onto.StoredQuad, error) {
			return onto.QuadsBySubject(tx, unregistered, oversizeSubject)
		}},
		{"subject zero unregistered", func(tx *gneiss.Tx) ([]onto.StoredQuad, error) {
			return onto.QuadsBySubject(tx, unregistered, onto.Node{})
		}},
		{"predicate empty unregistered", func(tx *gneiss.Tx) ([]onto.StoredQuad, error) {
			return onto.QuadsByPredicate(tx, unregistered, "")
		}},
		{"predicate oversize unregistered", func(tx *gneiss.Tx) ([]onto.StoredQuad, error) {
			return onto.QuadsByPredicate(tx, unregistered, oversizePredicate)
		}},
		{"object oversize unregistered", func(tx *gneiss.Tx) ([]onto.StoredQuad, error) {
			return onto.QuadsByObject(tx, unregistered, oversizeObject)
		}},
		{"literal oversize predicate unregistered", func(tx *gneiss.Tx) ([]onto.StoredQuad, error) {
			return onto.QuadsByLiteralValue(tx, unregistered, oversizePredicate, "v")
		}},
		{"triple oversize subject unregistered", func(tx *gneiss.Tx) ([]onto.StoredQuad, error) {
			return onto.QuadsByTriple(tx, unregistered, oversizeSubject, "links", shortObject)
		}},
		{"subject normal value empty namespace", func(tx *gneiss.Tx) ([]onto.StoredQuad, error) {
			return onto.QuadsBySubject(tx, "", shortSubject)
		}},
		{"predicate normal value empty namespace", func(tx *gneiss.Tx) ([]onto.StoredQuad, error) {
			return onto.QuadsByPredicate(tx, "", "links")
		}},
		{"predicate empty value empty namespace", func(tx *gneiss.Tx) ([]onto.StoredQuad, error) {
			return onto.QuadsByPredicate(tx, "", "")
		}},
	}
	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			errSeek := ontoAdvSeekError(t, db, tc.seek)
			require.Error(t, errSeek,
				"unregistered/empty namespace seek must fail closed, not empty-success")
		})
	}

	// Registered contrast: the same oversize/empty queries are
	// honest empty results (non-nil slice, nil error) once the
	// namespace is declared.
	registeredCases := []struct {
		name string
		got  func() []onto.StoredQuad
	}{
		{"subject oversize registered", func() []onto.StoredQuad {
			return ontoT3BySubject(t, db, registered, oversizeSubject)
		}},
		{"predicate empty registered", func() []onto.StoredQuad {
			return ontoT3ByPredicate(t, db, registered, "")
		}},
		{"predicate oversize registered", func() []onto.StoredQuad {
			return ontoT3ByPredicate(t, db, registered, oversizePredicate)
		}},
		{"object oversize registered", func() []onto.StoredQuad {
			return ontoT3ByObject(t, db, registered, oversizeObject)
		}},
	}
	for _, tc := range registeredCases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.got()
			require.NotNil(t, got, "registered seek miss must be a non-nil slice")
			require.Empty(t, got, "registered seek miss must be empty")
		})
	}
}

// R3-triple-literal-exclusion-coverage: a literal quad sharing
// the queried subject AND predicate never appears in
// QuadsByTriple — only the object quad(s) match, with no
// error or panic.
func TestOntoAdvisoryTripleExcludesLiteral(t *testing.T) {
	db := ontoOpenDB(t)
	namespace := "advtriplit"
	ontoRegister(t, namespace)

	subject := onto.Node{Universe: "wiki", ID: "wiki://alpha"}
	object := onto.Node{Universe: "wiki", ID: "wiki://beta"}
	objectQuad := ontoT3ObjectQuad(subject, "links", object, "extracted")
	literalQuad := ontoT3LiteralQuad(subject, "links", "wiki://beta", "", "")

	objectID := ontoPutQuad(t, db, namespace, objectQuad, ontoT3Now)
	literalID := ontoPutQuad(t, db, namespace, literalQuad, ontoT3Now)

	ontoT3RequireSeekIDs(t, []string{objectID},
		ontoT3ByTriple(t, db, namespace, subject, "links", object))
	// Contrast: both quads are stored under the shared subject.
	ontoT3RequireSeekIDs(t, []string{objectID, literalID},
		ontoT3BySubject(t, db, namespace, subject))
}
