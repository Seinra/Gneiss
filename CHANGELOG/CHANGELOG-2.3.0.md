<hr>

## v2.3.0

### Gneiss
- Typed records substrate (`records/`): deterministic CBOR envelope,
  record keys, and `schema_version` migrations.
- Declarative secondary indexes maintained in-Tx (`index.go`, `index/`):
  extractor/normalizer contract, prune-and-drop on delete.
- Content-addressed chunks (`chunks/`): hash-keyed pieces with
  referrer refsets, refcount, and GC.
- History, TTL policy, positional FTS, and query builder (`history/`,
  `ttl.go`, `fts.go`, `query.go`): per-record history with manifest,
  two-watermark TTL/decay, positional posting lists with fail-closed
  snippet, composable search builder.
- Vector sidecar interface (`vector/`): `Index`/`Search`/`Rebuild` over
  a versioned on-disk store (signed header, quarantine),
  per-handle `Pin` snapshots with generation-keyed refcount; W14 harness
  (`internal/importsqlite/w14.go`) converts SQLite/Limbo dumps.
- Product versioning: `VERSIONING.md` scope lines (SemVer 2.x) and the
  `TestProductVersionSingleSource` pin tying `version.go`, the CLI, and
  this changelog head together.

<hr>
