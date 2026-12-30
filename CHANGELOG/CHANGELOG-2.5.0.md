<hr>

## v2.5.0

### Gneiss
- Wiki domain schema (`wiki/`): page records over the
  records/index/history substrate — logical path identity with
  replace-in-place on re-put, inline body with computed SHA-256
  provenance hash, `by_path`/`by_status`/`by_tag` indexes, and
  tombstone delete (idempotent, history retained without append).
  Proven against real producer output: pages generated through the
  consumer's own compile path ingest with cross-implementation
  body-hash agreement.
- Wiki links over the edges primitive: consumer-fed `Link` values
  (target, type, provenance as data) on a derived `<ns>_links`
  bucket, atomic `ReplaceLinks` whole-set replace (validated
  before any delete, same tx), and `OutLinks`/`InLinks` in
  canonical order with `Link.From` carrying the source page.
  Unresolved targets are stored as dangling endpoints; deleting a
  page never cascades to its links.
- Positional FTS over page fields: one composed index per
  namespace (title + tags + body) with deterministic path rowids
  persisted in the payload and resolved through `by_fts_rowid`;
  lifecycle coupled to page writes in the same tx (`PutPage`
  indexes, `DeletePage` prunes). `Search`/`SearchPhrase`/
  `SearchQ` return pages in substrate BM25 order and fail closed
  on missing index or orphan hits. Over-limit token runs are
  segmented for indexability against the substrate key bound; the
  stored page body is never altered.
- Compatibility: additive only — no on-disk format break, no
  exported API removals, module path unchanged (`/v2`).

<hr>
