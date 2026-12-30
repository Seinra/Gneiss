<hr>

## v2.4.0

### Gneiss
- Generic directed-edges primitive (`edges/`): edges identified by
  `(From, To, Type)` with provenance stored as opaque data,
  `by_from`/`by_to`/`by_type` indexes maintained in the same Tx,
  replace-in-place on re-put, same-Tx history, and canonical seeks
  that fail closed on corrupt stored payloads.
- Generic JSONL dump (`Tx.ExportJSONL`): two-pass export of one
  record type in bucket-key order with zero bytes written on encode
  error; non-JSON payloads fail closed, empty payloads render
  `data:null`, CBOR byte strings render as base64, and nested
  payload maps are normalized recursively to string keys.
- CodeGraph domain schema (`codegraph/`): stable-ID nodes
  (`kind:hex32(sha256(file:kind:name:start_line))`) with
  `by_file`/`by_kind` indexes, file provenance (path, size, mtime,
  content hash, declaration spans, extractor stamp) with `by_path`,
  graph edges over the edges primitive (`calls`/`imports`/
  `contains`/`tested_by` as data), and unbounded reverse
  reachability (`BlastRadius`) that is cycle-safe and walks
  through dangling endpoint IDs stored as data.
- Hardening: direct `edges` namespaces carrying the `_history_` or
  `_manifest_` prefixes are refused (`ErrReservedNamespace`;
  `Register` panics) so live edge rows can never alias another
  namespace's history or manifest bucket; `codegraph.DeleteNode`
  tombstones a node with index pruning, idempotent on misses,
  retaining the last live history version without cascading to
  edges.
- Compatibility: additive only — no on-disk format break, no
  exported API removals, module path unchanged (`/v2`).

<hr>
