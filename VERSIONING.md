# Versioning — Gneiss (strict SemVer, 2.x track)

`MAJOR.MINOR.PATCH`. Gneiss rides the bbolt lineage major (`/v2` module
path today). Numbers tell the truth about compatibility:

- **MINOR**: opens a new scope line, declared by the owner. New
  backwards-compatible functionality that falls *outside* every open
  line's declared scope opens a new MINOR (e.g. a new primitive family:
  records, edges, chunks, positional FTS, vector sidecar).
- **PATCH**: everything landing inside the open line's declared scope:
  fixes, hardening, tests, docs, internal refactors — and functionality
  the line already declared, even if it lands after an earlier patch tag
  of the same line (the line scope is declared by the owner, never
  inferred per flag).
- **MAJOR**: the day compatibility yields. On-disk format break (VISION
  § cesión order: bucket encoding → additive meta → freelist flag day →
  page/layout) or exported API removal (precedent: v2.0.0 removed the
  array freelist backend). A MAJOR also moves the Go module path
  (`/v2` → `/v3`); the two never disagree.

## Scope lines (owner-declared)

The owner declares one scope line per MINOR before its first tag. Open:

- `2.2`: write-mitigation chain (BulkPut/NoSync/knobs) + hardening
  (NoSync guard, H1–H6 evidence) — tagged `v2.2.0`.

Proposed (the owner ratifies, trims, or widens before the first tag):

- `2.3`: sustrato primitives — typed records, declarative indexes in-Tx,
  edges, chunks + refcount, per-record history, TTL/decay, bulk load
  path, JSONL dump. Anything outside that list opens `2.4`.

## Single source of truth

One constant owns the product number — `Version` in `version/version.go`
(Branch/Commit via `-ldflags`, no second literal). Surfaces read it, so a
bump is a one-line diff:

- `gneiss version` prints it (`cmd/gneiss/command/command_version.go`);
- `CHANGELOG/CHANGELOG-X.Y.Z.md` head names the same number;
- the `vX.Y.Z` tag points at the release SHA (oracle).

Pinned by `TestProductVersionSingleSource` (product equality across the
surfaces plus the tag oracle).

## Release process (tag → release checklist)

0. Release commit on `main`: `version.go` bump +
   `CHANGELOG/CHANGELOG-X.Y.Z.md` (head `## vX.Y.Z`), reviewed like
   any change.
1. `main` must equal that reviewed SHA (no extra commits between verdict
   and push — the 1:1 rule).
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

Pending release = **v2.3.0** (first sustrato line; nothing cut yet).

- [ ] Owner ratifies the `2.3` scope line proposed above.
- [ ] Release commit: `version.go` bump + `CHANGELOG-2.3.0.md`.
- [ ] `main` == SHA revisado (regla 1:1).
- [ ] Tag `v2.3.0` sobre ese SHA + push del tag.
- [ ] GitHub release: binaries + `SHA256SUMS.txt`, hashes releídos.
- [ ] Anuncio URL+sha.
