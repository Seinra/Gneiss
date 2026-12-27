package codegraph

import (
	"sort"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/edges"
)

// Graph-edge vocabulary (consumer terms, stored as DATA).
//
// The constants name the edge types and provenances the consumer
// extractor/assembler produces — the closed set in
// Crystallize internal/codebase/symbolgraph.go (EdgeCalls,
// EdgeImports, EdgeContains, EdgeTestedBy; ProvenanceParsed,
// ProvenanceHeuristic, ProvenanceAsserted). They are domain DATA
// here, in the same sense as Node.Kind in T3: this package stores
// Type and Provenance verbatim through the edges primitive and
// deliberately enforces no closed enum, so a future edge type or
// provenance needs no schema change. Traversal follows every
// stored type.
const (
	// EdgeCalls links a caller to a callee (function/method).
	EdgeCalls = "calls"
	// EdgeImports links an importing module node to the imported
	// module node.
	EdgeImports = "imports"
	// EdgeContains links a container (module, type) to a contained
	// definition.
	EdgeContains = "contains"
	// EdgeTestedBy links a production module node to its test
	// module node.
	EdgeTestedBy = "tested_by"

	// ProvenanceParsed marks an edge read directly from source
	// structure by the extractor.
	ProvenanceParsed = "parsed"
	// ProvenanceHeuristic marks a synthesized edge (e.g. the
	// tested_by sibling link).
	ProvenanceHeuristic = "heuristic"
	// ProvenanceAsserted marks a human-verified edge.
	ProvenanceAsserted = "asserted"
)

// Edge is one CodeGraph graph edge: an edges.Edge whose From/To are
// node stable IDs (StableID — module nodes included, one per file)
// and whose Type/Provenance are the domain vocabulary above, stored
// as data. The alias keeps identity with the substrate primitive:
// there is exactly one edge record shape and one writer.
type Edge = edges.Edge

// PutEdge stores edge in namespace in the SAME tx as its index rows
// and its history version (edges.Put on the derived edges bucket,
// EdgesBucketName). Identity is (From, To, Type): putting a new
// triple mints one record; re-putting an existing triple replaces
// it in place (provenance becomes the new value verbatim, row
// count unchanged) — edges replace semantics inherited unchanged.
//
// Endpoints are node stable IDs by convention, but existence is
// NOT checked: dangling endpoints (IDs with no Node record in this
// namespace) are stored as data — an extractor may emit an edge
// before its endpoint nodes land, or point at an external symbol
// that never becomes a node. Traversal treats node-record presence
// as irrelevant (see BlastRadius). Self-loops (From == To) are
// likewise stored as data; the consumer's assembly may drop them,
// the storage layer does not.
//
// Validation: namespace shape (including the _history_/_manifest_
// collision refusal) fails with this package's sentinels before
// anything is read or written; empty/oversize From/To/Type fail
// with the edges sentinels (edges.ErrEmptyEdgeField /
// edges.ErrEdgeValueTooLarge), matched via errors.Is through the
// wrap; a read tx fails with ErrTxNotWritable. Requires a write tx
// and a prior Register.
func PutEdge(tx *gneiss.Tx, namespace string, edge Edge) error {
	const op = "codegraph-put-edge"
	_, _, edgesBucket, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return gneiss.WrapE2(op, []byte(edgesBucket), nil, ErrTxNotWritable)
	}
	if errPut := edges.Put(tx, edgesBucket, edge); errPut != nil {
		return gneiss.WrapE2(op, []byte(edgesBucket), nil, errPut)
	}
	return nil
}

// DeleteEdge removes the edge identified by (from, to, edgeType)
// from namespace in the SAME tx as its index pruning (edges.Delete
// tombstone on the derived edges bucket): the deleted edge is
// absent from OutEdges/InEdges/BlastRadius afterwards, while edges
// history retains the last live version. Deleting a missing edge
// is idempotent nil. Requires a write tx and a prior Register;
// validation mirrors PutEdge.
func DeleteEdge(tx *gneiss.Tx, namespace, from, to, edgeType string) error {
	const op = "codegraph-delete-edge"
	_, _, edgesBucket, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return gneiss.WrapE2(op, []byte(edgesBucket), nil, ErrTxNotWritable)
	}
	if errDelete := edges.Delete(tx, edgesBucket, from, to, edgeType); errDelete != nil {
		return gneiss.WrapE2(op, []byte(edgesBucket), nil, errDelete)
	}
	return nil
}

// OutEdges returns every live edge whose From is nodeID, in the
// edges canonical (From, To, Type, Provenance) order. Unknown
// node IDs (including IDs with no Node record) return an empty
// slice and nil error. Works in a read or write tx; the namespace
// must be Registered.
func OutEdges(tx *gneiss.Tx, namespace, nodeID string) ([]Edge, error) {
	const op = "codegraph-out-edges"
	_, _, edgesBucket, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return nil, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	out, errSeek := edges.Out(tx, edgesBucket, nodeID)
	if errSeek != nil {
		return nil, gneiss.WrapE2(op, []byte(edgesBucket), nil, errSeek)
	}
	return out, nil
}

// InEdges returns every live edge whose To is nodeID, in canonical
// order. Unknown node IDs return an empty slice and nil error.
// Works in a read or write tx; the namespace must be Registered.
func InEdges(tx *gneiss.Tx, namespace, nodeID string) ([]Edge, error) {
	const op = "codegraph-in-edges"
	_, _, edgesBucket, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return nil, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	in, errSeek := edges.In(tx, edgesBucket, nodeID)
	if errSeek != nil {
		return nil, gneiss.WrapE2(op, []byte(edgesBucket), nil, errSeek)
	}
	return in, nil
}

// BlastRadius returns every node ID that can reach targetNodeID
// following edge direction — its dependents — read live from the
// substrate in tx: no consumer-side snapshot rebuild. The target
// itself is never included, even when a cycle or a self-loop leads
// back to it. An unknown target (no such node and no in-edges)
// returns an empty slice and nil error; empty/oversize targets
// can never be stored endpoints, so they likewise read empty
// (after namespace and registration validation).
//
// Depth semantics: UNBOUNDED reverse reachability with a visited
// set — every reachable ID is expanded exactly once (one by_to
// seek per reached ID, so work is O(reached IDs + their in-edges)
// in the stored graph), cycles and diamonds terminate by the
// visited set rather than by an arbitrary depth cutoff. Callers
// that need a shallow radius can walk InEdges themselves.
//
// Dangling endpoints are data: traversal runs over endpoint ID
// strings, node-record presence never affects it, and the walk
// continues THROUGH a dangling ID (its own in-edges expand like
// any other ID's) — a chain caller → ghost → target reports both
// ghost and caller as dependents of target.
//
// Result order is canonical: stable IDs sorted lexicographically
// (the edges canonical order restricted to IDs), deterministic for
// a given stored set regardless of traversal internals. Works in a
// read or write tx; the namespace must be Registered. Corrupt
// stored edge payloads fail closed (edges.ErrCorruptEdge) rather
// than being silently skipped.
func BlastRadius(tx *gneiss.Tx, namespace, targetNodeID string) ([]string, error) {
	const op = "codegraph-blast-radius"
	_, _, edgesBucket, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return nil, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	visited := map[string]bool{targetNodeID: true}
	pending := []string{targetNodeID}
	dependents := []string{}
	for head := 0; head < len(pending); head++ {
		currentID := pending[head]
		inEdges, errSeek := edges.In(tx, edgesBucket, currentID)
		if errSeek != nil {
			return nil, gneiss.WrapE2(op, []byte(edgesBucket), nil, errSeek)
		}
		for _, inEdge := range inEdges {
			if visited[inEdge.From] {
				continue
			}
			visited[inEdge.From] = true
			dependents = append(dependents, inEdge.From)
			pending = append(pending, inEdge.From)
		}
	}
	sort.Strings(dependents)
	return dependents, nil
}
