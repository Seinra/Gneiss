Gneiss
=====

Gneiss **aims to be an embedded knowledge substrate for agents**: a durable,
queryable source of truth that lives inside your process. Its identity has
two layers that never break each other:

- *Type (does not change):* ordered key/value core in the bbolt lineage —
  B+tree, single-writer, ACID transactions.
- *Role (what is new):* the stable base behind every index an agent needs.
  If it is rebuildable from the primary, it may live outside it:
  replaceable derived indexes, and a rebuildable vector sidecar module
  in-repo (`Index`/`Search`/`Rebuild`, versioned alongside the engine).

Gneiss is **never a server database**: no network, no cluster, no RPC.
It embeds into agents and MCP servers as a library, with all data access
going through the host process. There is one data file plus a WAL sidecar
written on every commit, one writer at a time, and as many concurrent
readers as you need.

Architectural lineage: Gneiss descends from [bbolt][bbolt-upstream] (itself
a port of [Bolt][bolt], inspired by [LMDB][lmdb]) — B+tree, ACID, MVCC
with a single writer and multiple lock-free readers.

[bbolt-upstream]: https://github.com/etcd-io/bbolt
[bolt]: https://github.com/boltdb/bolt
[lmdb]: https://www.symas.com/symas-embedded-database-lmdb

**New here? Start with the [Quickstart](docs/quickstart.md), then see the [Usage guide](docs/usage.md) for the full manual.**

## Project Status

The on-disk format is stable and the API is fixed within major versions.
Unit tests and randomized black-box testing are used to ensure
database consistency and thread safety.

## Project versioning

Gneiss uses [semantic versioning](https://semver.org) on the 2.x track; scope lines are declared in [VERSIONING.md](VERSIONING.md), with a changelog per release under [CHANGELOG/](CHANGELOG/).

## Gneiss (this fork)

Fork of bbolt: same on-disk format (v1 readers ignore new
buckets), plus evolved Go APIs (v2.0.2 superseded the retracted
v2.0.0/v2.0.1 tags and shipped the array freelist backend removal as
BREAKING; see [CHANGELOG/CHANGELOG-2.0.2.md](CHANGELOG/CHANGELOG-2.0.2.md)).

Core identity: single-writer ACID primary, replaceable derived indexes
(FTS lives beside the core, not inside it), vector sidecar as an in-repo
rebuildable module, never a server. No domain-specific logic lives in the
engine — domains are packages on top.

| Area | What | Source |
| --- | --- | --- |
| E2 API v2 | Context-aware Tx, `SeekPrefix`/`All` iterators, FTS search builder (`FTSSearchQ`), `PutAndIndex` | `e2.go` |
| FTS index | Positional FTS index and postings, `CreateFTSIndex` | `fts.go` |
| CAS | `UpdateCAS`, `CreateOnly`, `UpdateCASWithRetry`, `PutAutoKey` | `cas.go` |
| Seam buckets | `registry` / `delivery_queue` / `idempotency` buckets: upsert, scan, enqueue, claim (`ErrCASConflict` on conflict) | `seam.go` |
| Bench | `bench` (single `hashmap` backend) | `cmd/gneiss` |
| Typed records | Deterministic CBOR record envelopes with versioned schema migrations | `records/` |
| Declarative indexes | Secondary indexes declared per record type, maintained in-Tx | `index/` |
| Chunks | Content-addressed chunks with referrer refcount and GC | `chunks/` |
| History | Per-record history with chunk manifest and expiry sweep | `history/` |
| TTL policy | Per-key expiry sidecars with explicit batched sweep | `ttl.go` |
| Query builder | Composable `Find`/`WhereIndex`/`WhereFTS`/`OrderByKey`/`Limit` scans over indexes and FTS | `query.go` |
| Vector sidecar | `Index`/`Search`/`Rebuild` over a versioned on-disk store, per-handle `Pin` snapshots | `vector/` |
| SQLite import (W14) | SQLite/Limbo dump import harness over records, chunks, history, and vectors | `internal/importsqlite/w14.go` |
| WAL sidecar | `<db>.wal` commit log; explicit `CheckpointWAL` / `CheckpointIfNeeded` — normal commits never auto-checkpoint | `db.go`, `internal/wal/wal.go` |
| Edges | Generic directed edges: `(From, To, Type)` identity, opaque provenance, `by_from`/`by_to`/`by_type` indexes maintained in-Tx (`Register`, `Put`, `Out`/`In`/`ByType`) | `edges/` |
| CodeGraph | Stable-ID nodes with file provenance and graph edges over `edges/` (`calls`/`imports`/`contains`/`tested_by` as data); `BlastRadius` reverse reachability | `codegraph/` |
| Wiki | Page records with path identity, wikilink edges on a derived links bucket, tombstone delete, and positional FTS over page fields | `wiki/` |
| Onto | Ontology quads with full-content SHA-256 identity (incl. provenance), same-Tx edge projection for object quads, `by_literal` index for literals, and container replace via tombstones | `onto/` |

## Documentation

| Where to go | What you'll find |
| --- | --- |
| [Quickstart](docs/quickstart.md) | Prerequisites, install, and a runnable first program |
| [Usage](docs/usage.md) | [Transactions](docs/usage.md#transactions), [buckets](docs/usage.md#using-buckets), and [backups/WAL](docs/usage.md#database-backups) — plus statistics and caveats |
| [Substrate](docs/substrate.md) | [Core engine tour](docs/substrate.md#core-engine-tour) and [derivation packages](docs/substrate.md#derivation-layer) |
| [CLI manual](cmd/gneiss/README.md) | Every `gneiss` command, with usage and examples |
| [Contributing](CONTRIBUTING.md) | Build/test commands, PR flow, documentation rules |
| [Versioning](VERSIONING.md) | SemVer 2.x rules and declared scope lines |
| [Code of Conduct](code-of-conduct.md) | Community standards and how to report concerns |
| [Changelog](CHANGELOG/) | One file per release |
| [API reference](https://pkg.go.dev/github.com/Seinra/gneiss/v2) | Generated Go API documentation |

## Getting Started

### Installing

Prerequisites, version pinning, and a runnable first program live in the
[Quickstart](docs/quickstart.md).

To run the command line utility without installing it, execute:
```sh
$ go run github.com/Seinra/gneiss/v2/cmd/gneiss@latest
```

Or run `go install` to install the `gneiss` command line utility into
your `$GOBIN` path, which defaults to `$GOPATH/bin` or `$HOME/go/bin` if the
`GOPATH` environment variable is not set.
```sh
$ go install github.com/Seinra/gneiss/v2/cmd/gneiss@latest
```

## Reading the Source

Tour the engine as two layers — stable core, replaceable derivation — in the [Substrate](docs/substrate.md) page: the [core engine tour](docs/substrate.md#core-engine-tour) and the [derivation layer](docs/substrate.md#derivation-layer).

## Known Issues

- On Linux with the [ext4 fast-commit](https://lwn.net/Articles/842385/)
  feature enabled (kernel v5.10), database initialization can corrupt on
  abrupt power loss. Fixed in stable LTS patchlevels 5.10.94+ and 5.15.17+
  (ftruncate tracking), plus 5.15.27+ (ineligible-commit fallback); see
  [etcd-io/bbolt#562](https://github.com/etcd-io/bbolt/issues/562). This
  affects only first initialization of a new file, never an initialized one.

- Writing a zero-length value reads back as an empty `[]byte{}`, never `nil`.
  See [bbolt#726](https://github.com/etcd-io/bbolt/issues/726#issuecomment-2061694802).
