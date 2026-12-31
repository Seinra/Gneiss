# Versioning — Gneiss (strict SemVer, 2.x track)

`MAJOR.MINOR.PATCH`. Gneiss rides the bbolt lineage major (`/v2` module
path today). Numbers tell the truth about compatibility:

- **MINOR**: opens a new scope line, declared by the owner. New
  backwards-compatible functionality that falls *outside* every open
  line's declared scope opens a new MINOR (e.g. a new primitive family:
  records, chunks, positional FTS, vector sidecar).
- **PATCH**: everything landing inside the open line's declared scope:
  fixes, hardening, tests, docs, internal refactors — and functionality
  the line already declared, even if it lands after an earlier patch tag
  of the same line (the line scope is declared by the owner, never
  inferred per flag).
- **MAJOR**: the day compatibility yields. On-disk format break (bucket
  encoding → additive meta → freelist flag day → page/layout) or exported
  API removal (precedent: v2.0.2 removed the array freelist backend). A
  MAJOR also moves the Go module path (`/v2` → `/v3`); the two never
  disagree.

## Scope lines (owner-declared)

The owner declares one scope line per MINOR before its first tag. Open:

- `2.2`: write-mitigation chain (BulkPut/NoSync/knobs) + hardening
  (NoSync guard) — tagged `v2.2.0`.
- `2.3`: substrate primitives — typed records, declarative indexes in-Tx,
  chunks + refcount, per-record history, TTL policy extension
  (two-watermark decay interplay), positional FTS,
  query builder, vector sidecar + W14. Anything outside that list opens
  `2.4`. Owner-ratified 2026-12-17; tagged `v2.3.0` (GitHub release
  with windows/amd64 binary + `SHA256SUMS.txt`).
- `2.4`: graph substrate — generic directed-edges primitive
  (from/to/type identity, provenance as data, by_from/by_to/by_type
  indexes), generic JSONL dump per record type (`Tx.ExportJSONL`,
  fail-closed), CodeGraph domain schema (stable-ID nodes, file
  provenance, graph edges, blast-radius traversal) and its
  directive hardening (substrate-prefix namespace guard in the
  edges primitive, node deletion). Anything outside that list
  opens `2.5`. Owner-declared 2026-12-30; tagged `v2.4.0` (GitHub release
  with windows/amd64 binary + `SHA256SUMS.txt`).
- `2.5`: wiki domain schema — page records over the substrate
  primitives (path identity, inline body with computed provenance
  hash, by_path/by_status/by_tag indexes, tombstone delete),
  wikilinks over the edges primitive (atomic whole-set replace,
  consumer-fed link values), and positional FTS over page fields
  (composed index, deterministic path rowids, lifecycle coupled
  to page writes). Anything outside that list opens `2.6`.
  Owner-declared 2026-12-30; tagged `v2.5.0` (GitHub release
  with windows/amd64 binary + `SHA256SUMS.txt`).
- `2.6`: onto domain schema — ontology-quad records over the
  substrate primitives (full-content SHA-256 identity including
  provenance and verbatim source `RecordedAt`, store-side
  `ingested_at` outside identity, idempotent put/get),
  hybrid projections (same-Tx edges under a derived namespace
  for object quads, predicate+value-digest literal index),
  seeks plus the `QuadsByTriple` SPO-collapse read view, and
  atomic whole-container replacement with store-level
  tombstones (`ReplaceContainerQuads`, `GetQuadHistorical`).
  Anything outside that list opens `2.7`.
  Owner-declared 2026-12-31; tagged `v2.6.0` (GitHub release
  with windows/amd64 binary + `SHA256SUMS.txt`).

## Single source of truth

One constant owns the product number — `Version` in `version/version.go`
(Branch/Commit via `-ldflags`, no second literal). Surfaces read it, so a
bump is a one-line diff:

- `gneiss version` prints it (`cmd/gneiss/command/command_version.go`);
- `CHANGELOG/CHANGELOG-X.Y.Z.md` head names the same number;
- the `vX.Y.Z` tag points at the release SHA (oracle).

Pinned by the two `TestProductVersionSingleSource` tests
(`version/version_test.go` and `cmd/gneiss/command/command_version_test.go`),
which check product equality across `version.go`, the CLI surface, and the
CHANGELOG head. The release gate additionally checks that this constant
equals the `vX.Y.Z` tag, the CHANGELOG head, the `--version` output, and
the published `SHA256SUMS.txt` checksums.

## Release process (tag → release checklist)

0. Release commit on `main`: `version.go` bump +
   `CHANGELOG/CHANGELOG-X.Y.Z.md` (head `## vX.Y.Z`), reviewed like
   any change.
1. `main` must equal that reviewed SHA (no extra commits between review
   and push).
2. Tag `vX.Y.Z` on that SHA, push the tag.
3. GitHub release with the built binaries (windows/amd64
   `-trimpath`, built from the tag HEAD, product tree verified clean)
   plus `SHA256SUMS.txt`; read the hashes back before announcing.
4. Announce URL+sha for pinning (pins carry URL+sha, never semver
   ranges — but the number still has to tell the truth).

## Yanked releases

A retracted release is never deleted or rewritten. Annotate the
per-release CHANGELOG head `YANKED <date> (<reason>)`, name its
successor, and keep the tag: consumers pin exact sha, so a yank is
communication, not erasure. Precedent: the v2.0.0/v2.0.1 line was
retracted and superseded by v2.0.2 (this procedure is standing
go-forward; the earlier tags no longer exist).

## CI version gate — explicitly out

No automated gate asserts the product version today, deliberately: the
gate would only re-read what the pinning test already covers. A gate
that reads a new machine-readable surface is a separate unit — tracked
as follow-up, never snuck into this change.

## Standing record (living checklist)

Current release = **v2.6.0** (onto domain schema line; tagged 2026-12-31,
GitHub release published).

- [x] Owner declares the `2.6` scope line proposed above.
  Owner-declared 2026-12-31.
- [x] Release commit: `version.go` bump +
  `CHANGELOG/CHANGELOG-2.6.0.md` (merged via PR #112, merge commit
  `20a3761`).
- [x] `main` equals the reviewed SHA (no extra commits in between).
- [x] Tag `v2.6.0` on that SHA + push the tag.
- [x] GitHub release: binaries + `SHA256SUMS.txt`, hashes read back
  (asset digests verified against the locally built binary).
- [x] Announce the URL+sha
  (https://github.com/Seinra/Gneiss/releases/tag/v2.6.0;
  `gneiss.exe` sha256:466a7415eb0616d17aaabc65556c20ac4eda04f6df114bfa43fd3a4904ed0155).

Previous release: v2.5.0 (wiki domain schema line, 2026-12-30) — see
`CHANGELOG/CHANGELOG-2.5.0.md`.
