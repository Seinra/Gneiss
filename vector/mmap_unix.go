//go:build unix

// Transient mmap read path (unix): vec file bytes enter through a
// read-only mapping; the caller verifies the checksum before decoding.
// The mapping is released after decode — no retained mappings, hence
// no page-lifetime hazards for pinned readers (pinning lives at the
// snapshot level in store.go).
package vector

import (
	"fmt"
	"os"
	"syscall"
)

func mapFile(path string) ([]byte, func() error, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, fmt.Errorf("vector: map open: %w", err)
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("vector: map stat: %w", err)
	}
	size := fi.Size()
	noop := func() error { return nil }
	if size == 0 {
		_ = f.Close()
		return []byte{}, noop, nil
	}
	data, err := syscall.Mmap(int(f.Fd()), 0, int(size), syscall.PROT_READ, syscall.MAP_SHARED)
	_ = f.Close()
	if err != nil {
		return nil, nil, fmt.Errorf("vector: mmap: %w", err)
	}
	return data, func() error { return syscall.Munmap(data) }, nil
}
