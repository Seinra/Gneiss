package common

// MaxMapSize represents the largest mmap size supported by Bolt.
const MaxMapSize = 0x7FFFFFFF // 2GB

// MaxAllocSize is the size used when creating array pointers.
const MaxAllocSize = 0xFFFFFFF

// Wasm targets (GOARCH=wasm: GOOS=js, GOOS=wasip1) have a 32-bit
// address space and use the 32-bit limits above, mirroring bolt_386.
// Gneiss wasm support is compile-only: mmap is unavailable on wasm, so
// opening a database fails at Open (see bolt_wasm.go in the root
// package). These constants exist so the package builds and vets for
// wasm and so a future wasm runtime lands on a defined limit, not an
// undefined identifier.
