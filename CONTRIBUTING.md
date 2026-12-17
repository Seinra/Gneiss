# Contributing to Gneiss

Thanks for stopping by. Gneiss is an embedded Go library (plus a small
CLI) — most contributions are fixes, tests, and docs accuracy.

## Prerequisites

- Go 1.27 or newer (see `go.mod` / `.go-version`)
- `golangci-lint` for the lint target (`make lint`)

## Build and test

```sh
go build ./...
make test        # BBOLT_VERIFY=all suite: root, internal/, cmd/gneiss/
make fmt lint    # gofmt + goimports, golangci-lint
```

For a focused change, run the affected package tests directly, e.g.
`go test ./version/ -run TestProductVersionSingleSource -count=1`.

## Pull requests

- Branch names follow `type/description` (for example `docs/quickstart-fix`).
- Commit messages are Conventional Commits: `type(scope): imperative subject`.
- `main` is protected: changes land through a pull request, not direct pushes.
- Keep the change reviewable; split large work into chained PRs.

## Documentation rules

- The [Quickstart](docs/quickstart.md) is the only place that carries
  prerequisites and the runnable first program; the README landing and
  the [Usage guide](docs/usage.md) link to it instead of repeating it.
- Versioning and changelog discipline live in [VERSIONING.md](VERSIONING.md):
  scope lines are owner-declared, and each release gets one immutable
  `CHANGELOG/CHANGELOG-X.Y.Z.md`.
- Doc comments are the API source of truth; prose links to generated
  reference (pkg.go.dev) instead of copying signatures.

## Reporting issues

Open an issue in this repository. For conduct concerns, see the
[Code of Conduct](code-of-conduct.md).
