package gneiss

import (
	"fmt"
	"time"
)

// The wasm build (GOARCH=wasm: GOOS=js, GOOS=wasip1) is compile-only:
// the package builds and vets for wasm, but mmap does not exist on
// these targets, so opening a database fails at Open with an error
// from mmap. Locking is a no-op: there is no cross-process advisory
// lock on a wasm runtime, matching the embedded single-process model.
// A runtime-capable wasm backend (in-memory or a virtual filesystem)
// is parked work, not part of this contract.

// flock is a no-op on wasm: no cross-process advisory lock exists.
func flock(_ *DB, _ bool, _ time.Duration) error {
	return nil
}

// funlock is a no-op on wasm: nothing was locked.
func funlock(_ *DB) error {
	return nil
}

// mmap is unsupported on wasm: gneiss wasm support is compile-only
// (build and vet), so Open fails here instead of silently corrupting.
func mmap(_ *DB, _ int) error {
	return fmt.Errorf("mmap not supported on wasm: gneiss wasm support is compile-only (build and vet); open a database on a native platform instead")
}

// prefetchSupported reports whether madviseWillNeed has any effect.
const prefetchSupported = false

// madviseWillNeed is a no-op on wasm: there is no mmap to advise on.
func madviseWillNeed(_ []byte) {}

// munmap is a no-op on wasm: mmap never succeeded.
func munmap(_ *DB) error {
	return nil
}

// munmapSnapshot is a no-op on wasm: mmap never succeeded.
func munmapSnapshot(_ mmapSnapshot) error {
	return nil
}

// mlock is a no-op on wasm: mmap never succeeded.
func mlock(_ *DB, _ int) error {
	return nil
}

// munlock is a no-op on wasm: mmap never succeeded.
func munlock(_ *DB, _ int) error {
	return nil
}
