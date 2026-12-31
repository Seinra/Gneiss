# Substrate

The stable core never breaks apart; derived layers are replaceable without migrating the truth — see the [README](../README.md) for identity.
This page tours the core entry points and the derivation packages, with source paths for each.

## Core engine tour

Core entry points (the primary — never broken apart):

- `Open()` ([`db.go`](../db.go)) — Initializes the reference to the database: creates
  the file if needed, takes the exclusive lock, reads the meta pages,
  memory-maps the file, and replays the WAL sidecar when present.

- `DB.Begin()` ([`db.go`](../db.go)) — Starts a read-only or read-write transaction.
  Only one read-write transaction can exist at a time (single-writer); the
  meta lock tracks open transactions for MVCC readers.

- `Bucket.Put()` / `Bucket.Get()` ([`bucket.go`](../bucket.go)) — Write and read a key/value
  pair. `Put` traverses the B+tree with a cursor and materializes pages into
  in-memory nodes; `Get` returns a direct reference into the mmap (read-only
  Tx) or into a node (read-write Tx) — no allocation overhead, but the bytes
  die with the transaction.

- `Cursor` ([`cursor.go`](../cursor.go)) — Traverses the B+tree of on-disk pages or in-memory
  nodes: `First`/`Last`/`Seek`/`Next`/`Prev`, transparent to the caller.

- `Tx.Commit()` ([`tx.go`](../tx.go)) — Flushes dirty nodes in durability order: data
  pages, then the WAL record plus `fsync`, then a checksummed meta page
  plus `fsync`, so a crash can never promote a half-written page. When the
  WAL sidecar is active the data-file `fdatasync` is skipped, because the
  WAL `fsync` makes the page images durable and the meta `fsync` flushes
  the same file's data pages.

## Derivation layer

Replaceable without migrating the truth. Each package below sits on the core
transaction; none of it moves into the primary.

### Root-package APIs (`e2.go`, `fts.go`, `cas.go`, `seam.go`, `export.go`)

- `e2.go` — context-aware transactions, `SeekPrefix`/`All` iterators,
  `PutAndIndex`, and the `FTSSearchQ` search builder ([`e2.go`](../e2.go)).
- `fts.go` — positional FTS index creation and postings
  (`CreateFTSIndex`) ([`fts.go`](../fts.go)).
- `cas.go` — compare-and-swap primitives (`UpdateCAS`, `CreateOnly`,
  `UpdateCASWithRetry`; CAS-merge helper `UpdateCASMerge` lives in
  `e2.go`) ([`cas.go`](../cas.go)).
- `seam.go` — `registry` / `delivery_queue` / `idempotency` bucket
  protocols, conflicts as `ErrCASConflict` ([`seam.go`](../seam.go)).
- `export.go` — JSONL dump per record type (`Tx.ExportJSONL`): one
  line per live record, fail-closed — zero bytes on encode error,
  non-JSON payloads refuse ([`export.go`](../export.go)).

### `records/`

Typed records: deterministic CBOR envelopes, record keys, and
versioned schema migrations (`Registry.Migrate`, `Registry.SchemaVersion`).
Source: [`records/`](../records/) ·
[API](https://pkg.go.dev/github.com/Seinra/gneiss/v2/records)

### `index/`

Declarative secondary indexes over typed records, declared per record type
(`Define`) and maintained in-Tx.
Source: [`index/`](../index/) ·
[API](https://pkg.go.dev/github.com/Seinra/gneiss/v2/index)

### `chunks/`

Content-addressed chunk storage with referrer refcount and explicit
garbage collection (`Put`, `Drop`, `Collect`).
Source: [`chunks/`](../chunks/) ·
[API](https://pkg.go.dev/github.com/Seinra/gneiss/v2/chunks)

### `history/`

Per-record history with chunk manifests and a caller-driven expiry sweep
(`SetManifest`/`GetManifest`, `SweepExpired`).
Source: [`history/`](../history/) ·
[API](https://pkg.go.dev/github.com/Seinra/gneiss/v2/history)

### `ttl.go`

TTL policy: per-key expiry sidecars, passive live reads, and an explicit
batched sweep with no background goroutine (`PutWithTTL`, `GetLive`,
`SweepTTL`).
Source: [`ttl.go`](../ttl.go)

### `query.go`

Composable query builder over secondary indexes and FTS: `Find`,
`WhereIndex`/`WhereFTS`, `OrderByKey`, `Limit`, and `Scan`.
Source: [`query.go`](../query.go)

### `vector/`

Vector sidecar module: `Index`/`Search`/`Rebuild` over a versioned, signed
on-disk store with per-handle `Pin` snapshots.
Source: [`vector/`](../vector/) ·
[API](https://pkg.go.dev/github.com/Seinra/gneiss/v2/vector)

### `internal/importsqlite` (W14)

W14 real-corpus harness (`RunW14`) converting SQLite/Limbo dumps into
records, chunks, history, and vectors.
Source: [`internal/importsqlite/w14.go`](../internal/importsqlite/w14.go)

### `internal/wal`

The commit journal beside the data file: `ReadCommitted`/`ApplyCommitted`
replay, explicit `CheckpointWAL` / `CheckpointIfNeeded`, 1 GiB
untrusted-bytes cap.
Source: [`internal/wal/wal.go`](../internal/wal/wal.go), [`db.go`](../db.go)

### `edges/`

Generic directed edges: identity is the `(From, To, Type)` triple,
provenance is opaque data, and `by_from`/`by_to`/`by_type` indexes are
maintained in-Tx (`Register`, `Put`, `Out`/`In`/`ByType`). Re-putting a
triple replaces its record in place in the same Tx as its history
version, canonical seeks fail closed on corrupt payloads, and
substrate-prefixed namespaces are refused.
Source: [`edges/`](../edges/) ·
[API](https://pkg.go.dev/github.com/Seinra/gneiss/v2/edges)

### `codegraph/`

CodeGraph schema: stable-ID nodes with `by_file`/`by_kind` indexes,
file provenance (path/size/mtime/hash/spans/extractor stamp) with
`by_path`, and graph edges over `edges/` (`calls`/`imports`/`contains`/
`tested_by` as data) with `DeleteEdge`/`DeleteNode`. `BlastRadius` is
unbounded reverse reachability that walks through dangling endpoint IDs.
Source: [`codegraph/`](../codegraph/) ·
[API](https://pkg.go.dev/github.com/Seinra/gneiss/v2/codegraph)

### `wiki/`

Wiki domain schema: page records with path identity, inline body and
computed provenance hash, `by_path`/`by_status`/`by_tag` indexes, and
tombstone delete. Wikilinks ride `edges/` on a derived links bucket
with atomic whole-set replace, and positional FTS over page fields
(composed title+tags+body index, deterministic path rowids, lifecycle
coupled to page writes) — producer parsing and link derivation stay
consumer-side.
Source: [`wiki/`](../wiki/) ·
[API](https://pkg.go.dev/github.com/Seinra/gneiss/v2/wiki)

### `onto/`

Ontology-quad schema: identity is the full-content lowercase-hex SHA-256 incl. provenance and the verbatim source `RecordedAt`
(zero = valid unknown); store-side `ingested_at` stays outside identity, so `PutQuad`/`GetQuad` are idempotent (same ID,
no second record, edge, or history version). Object quads project a same-Tx edge under `EdgesNamespace` (`<ns>_ontoedges`,
`NodeKey` endpoints); literal quads ride a predicate+value-digest `by_literal` index, never fake nodes. Seeks by subject/
predicate/object/literal, plus `QuadsByTriple`, the SPO-collapse read view (collapse is never identity). `ReplaceContainerQuads`
atomically replaces a whole container via store-level tombstones (`superseded_by`/`retired_at`, payload never rewritten);
`GetQuadHistorical` serves the retained-history payload, and the current view excludes tombstoned quads by construction.
Limits, plainly: `HistoricalQuad` keeps a single retirement interval (substrate history is the full audit trail);
`by_container` indexes only rows written after `Register` (no backfill); a collapsed edge takes last-first-insert provenance
under `PutQuad` but first-live-by-ID provenance after a replace. Builders/extraction and governed predicate semantics stay
consumer-side: Gneiss stores producer output verbatim, fixture-tested against real Crystallize quads ([`onto/fixture_test.go`](../onto/fixture_test.go)).
Source: [`onto/`](../onto/) ·
[API](https://pkg.go.dev/github.com/Seinra/gneiss/v2/onto)
