package wiki

import (
	"fmt"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/edges"
)

// linksBucketSuffix separates the link-edge bucket a namespace
// owns from the namespace itself. It is a fixed suffix distinct
// from pagesBucketSuffix, so the derivation is injective across
// record kinds and across namespaces (the codegraph argument).
const linksBucketSuffix = "_links"

// Link is one wiki link as stored DATA over the edges
// primitive: a source path (From), a target path, a link type,
// and a provenance/confidence stamp. There is no vocabulary
// enforcement here — Type and Provenance values belong to the
// consumer (for example "links-to" / "extracted"): a future
// link type or provenance needs no schema change. An empty
// Type is refused by the edges layer (edges.ErrEmptyEdgeField);
// Provenance is opaque and may be "".
//
// From semantics depend on direction. On values RETURNED by
// OutLinks/InLinks, From is the stored source page of the edge:
// OutLinks results carry the queried source, and InLinks
// results carry each link's own source page, so inbound links
// from different pages are distinguishable (R3-005). On values
// PASSED to PutLink/ReplaceLinks, a caller-supplied From is
// IGNORED — neither stored nor validated: the stored edge's
// source always comes from the explicit from parameter.
//
// The consumer derives the link set it feeds here — caller-
// declared fm.Links first (order preserved), then body-derived
// targets not already present (the U4.5 union contract, acta Log
// L13) — and Gneiss only ever receives those explicit values: it
// never parses bodies or frontmatter for links (D3).
type Link struct {
	From       string
	To         string
	Type       string
	Provenance string
}

// LinksBucketName derives the link-edge bucket for a namespace:
// the edges namespace holding this namespace's link records.
// Pure derivation, no validation — operations validate through
// namespaceBuckets. The literal "<ns>_links" name is reserved by
// this derivation.
func LinksBucketName(namespace string) []byte {
	return []byte(namespace + linksBucketSuffix)
}

// edgeToLink converts one stored edge to its Link view,
// copying From so both directions are self-describing:
// OutLinks edges carry the queried source as From, and
// InLinks edges carry their original source page as From.
func edgeToLink(edge edges.Edge) Link {
	return Link{From: edge.From, To: edge.To, Type: edge.Type, Provenance: edge.Provenance}
}

// edgesToLinks converts stored edges to Links, preserving the
// canonical edges order.
func edgesToLinks(foundEdges []edges.Edge) []Link {
	links := make([]Link, 0, len(foundEdges))
	for _, foundEdge := range foundEdges {
		links = append(links, edgeToLink(foundEdge))
	}
	return links
}

// validateEdgeField checks one edges identity field (from, to,
// or type) with the edges sentinels: non-empty and within the
// engine key limit. Provenance is opaque payload data and is
// deliberately never checked here (the edges doctrine: payload
// bytes, not a key).
func validateEdgeField(fieldName, value string) error {
	if value == "" {
		return fmt.Errorf("%w: %s", edges.ErrEmptyEdgeField, fieldName)
	}
	if len(value) > gneiss.MaxKeySize {
		return fmt.Errorf("%w: %s is %d bytes, limit %d", edges.ErrEdgeValueTooLarge, fieldName, len(value), gneiss.MaxKeySize)
	}
	return nil
}

// validateLinkFields checks the edges identity fields of one
// (from, link) pair, so ReplaceLinks can refuse a bad
// replacement set before deleting anything. PutLink/DeleteLink
// do not pre-check — they delegate this same validation to
// edges.Put/edges.Delete, mirroring codegraph.
func validateLinkFields(from string, link Link) error {
	for _, field := range []struct {
		name  string
		value string
	}{
		{"from", from},
		{"to", link.To},
		{"type", link.Type},
	} {
		if errField := validateEdgeField(field.name, field.value); errField != nil {
			return errField
		}
	}
	return nil
}

// PutLink stores link from fromPath in namespace in the SAME tx
// as its index rows and its history version (edges.Put on the
// derived links bucket, LinksBucketName). Identity is
// (From, To, Type): putting a new triple mints one record;
// re-putting an existing triple replaces it in place (provenance
// becomes the new value verbatim, row count unchanged) — edges
// replace semantics inherited unchanged. A caller-supplied
// link.From is ignored (neither stored nor validated); the
// explicit from parameter is the stored source.
//
// The target is a path string by consumer convention, but its
// existence is NOT checked: unresolved targets (paths with no
// Page record in this namespace) are stored as ordinary dangling
// endpoints — data, per the edges doctrine. Self-links
// (from == link.To) are likewise stored as data.
//
// Validation mirrors codegraph.PutEdge: namespace shape
// (including the _history_/_manifest_ collision refusal) fails
// with this package's sentinels before anything is read or
// written; a read tx fails with ErrTxNotWritable (checked BEFORE
// delegating); empty/oversize from/to/type fail with the edges
// sentinels (edges.ErrEmptyEdgeField / edges.ErrEdgeValueTooLarge),
// matched via errors.Is through the wrap. Requires a write tx
// and a prior Register.
func PutLink(tx *gneiss.Tx, namespace, from string, link Link) error {
	const op = "wiki-put-link"
	_, linksBucket, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return gneiss.WrapE2(op, []byte(linksBucket), nil, ErrTxNotWritable)
	}
	if errPut := edges.Put(tx, linksBucket, edges.Edge{From: from, To: link.To, Type: link.Type, Provenance: link.Provenance}); errPut != nil {
		return gneiss.WrapE2(op, []byte(linksBucket), nil, errPut)
	}
	return nil
}

// DeleteLink removes the link identified by (from, to, linkType)
// from namespace in the SAME tx as its index pruning
// (edges.Delete tombstone on the derived links bucket): the
// deleted link is absent from OutLinks/InLinks afterwards, while
// link history retains the last live version. Deleting a missing
// link is idempotent nil. Requires a write tx and a prior
// Register; validation mirrors PutLink (edges field sentinels
// surface through the wrap).
func DeleteLink(tx *gneiss.Tx, namespace, from, to, linkType string) error {
	const op = "wiki-delete-link"
	_, linksBucket, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return gneiss.WrapE2(op, []byte(linksBucket), nil, ErrTxNotWritable)
	}
	if errDelete := edges.Delete(tx, linksBucket, from, to, linkType); errDelete != nil {
		return gneiss.WrapE2(op, []byte(linksBucket), nil, errDelete)
	}
	return nil
}

// ReplaceLinks atomically replaces the whole out-link set of
// fromPath in namespace: it deletes every existing out-link of
// fromPath on the links bucket, then puts each new link, all in
// the SAME tx. This is the consumer rebuild pattern — the apply
// for a recomputed link set (the U4.5 union: caller-declared
// links first, then body-derived targets not already present;
// acta Log L13). An empty or nil links slice clears the set.
//
// Every new link is field-validated (edges sentinels) before
// anything is deleted, and the namespace must be Registered
// (the existing-set seek fails closed with index.ErrNoSuchIndex
// before any write), so a refused replacement changes nothing.
// Duplicate (To, Type) triples in links replace in place — the
// last provenance wins, per PutLink semantics; deduping the set
// is the consumer's derivation, not this package's. A
// caller-supplied Link.From on any replacement link is ignored
// (neither stored nor validated); every stored edge takes the
// explicit from parameter as its source. If the caller returns
// the error from its Update closure, the tx rolls back as a
// whole. Requires a write tx and a prior Register.
func ReplaceLinks(tx *gneiss.Tx, namespace, from string, links []Link) error {
	const op = "wiki-replace-links"
	_, linksBucket, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return gneiss.WrapE2(op, []byte(linksBucket), nil, ErrTxNotWritable)
	}
	if errSource := validateEdgeField("from", from); errSource != nil {
		return gneiss.WrapE2(op, []byte(linksBucket), nil, errSource)
	}
	for _, link := range links {
		if errLink := validateLinkFields(from, link); errLink != nil {
			return gneiss.WrapE2(op, []byte(linksBucket), nil, errLink)
		}
	}
	existingLinks, errSeek := edges.Out(tx, linksBucket, from)
	if errSeek != nil {
		return gneiss.WrapE2(op, []byte(linksBucket), nil, errSeek)
	}
	for _, existingLink := range existingLinks {
		if errDelete := edges.Delete(tx, linksBucket, existingLink.From, existingLink.To, existingLink.Type); errDelete != nil {
			return gneiss.WrapE2(op, []byte(linksBucket), nil, errDelete)
		}
	}
	for _, link := range links {
		newEdge := edges.Edge{From: from, To: link.To, Type: link.Type, Provenance: link.Provenance}
		if errPut := edges.Put(tx, linksBucket, newEdge); errPut != nil {
			return gneiss.WrapE2(op, []byte(linksBucket), nil, errPut)
		}
	}
	return nil
}

// OutLinks returns every live link whose From is fromPath, in
// the canonical edges (From, To, Type, Provenance) order,
// converted to Links; each returned link carries
// From == fromPath. Unknown source paths (including paths
// with no Page record) return an empty slice and nil error.
// Works in a read or write tx; the namespace must be Registered.
func OutLinks(tx *gneiss.Tx, namespace, from string) ([]Link, error) {
	const op = "wiki-out-links"
	_, linksBucket, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return nil, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	foundEdges, errSeek := edges.Out(tx, linksBucket, from)
	if errSeek != nil {
		return nil, gneiss.WrapE2(op, []byte(linksBucket), nil, errSeek)
	}
	return edgesToLinks(foundEdges), nil
}

// InLinks returns every live link whose To is toPath, in
// canonical edges order, converted to Links. Each returned
// link carries its source page in Link.From, so inbound links
// from different source pages are distinguishable. Unknown target
// paths return an empty slice and nil error — a dangling target
// with stored links still returns them here: unresolved targets
// are data. Works in a read or write tx; the namespace must be
// Registered.
func InLinks(tx *gneiss.Tx, namespace, to string) ([]Link, error) {
	const op = "wiki-in-links"
	_, linksBucket, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return nil, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	foundEdges, errSeek := edges.In(tx, linksBucket, to)
	if errSeek != nil {
		return nil, gneiss.WrapE2(op, []byte(linksBucket), nil, errSeek)
	}
	return edgesToLinks(foundEdges), nil
}
