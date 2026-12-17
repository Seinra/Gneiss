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
  chunks + refcount, per-record history, TTL policy, positional FTS,
  query builder, vector sidecar + W14. Anything outside that list opens
  `2.4`. Owner-ratified 2026-12-17; first tag `v2.3.0` prepared in the
  working tree, not yet cut.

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

## CI version gate — explicitly out

No automated gate asserts the product version today, deliberately: the
gate would only re-read what the pinning test already covers. A gate
that reads a new machine-readable surface is a separate unit — tracked
as follow-up, never snuck into this change.

## Standing record (living checklist)

Pending release = **v2.3.0** (first substrate line; nothing cut yet).

- [x] Owner ratifies the `2.3` scope line proposed above.
  Owner-ratified 2026-12-17.
- [ ] Release commit: `version.go` bump +
  `CHANGELOG/CHANGELOG-2.3.0.md` (prepared in the working tree
  2026-12-17; commit pending owner OK).
- [ ] `main` equals the reviewed SHA (no extra commits in between).
- [ ] Tag `v2.3.0` on that SHA + push the tag.
- [ ] GitHub release: binaries + `SHA256SUMS.txt`, hashes read back.
- [ ] Announce the URL+sha.
