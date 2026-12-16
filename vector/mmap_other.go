//go:build !unix

// Transient read path where mmap is unavailable (windows and other
// non-unix platforms): plain read with identical checksum-before-use
// semantics in file.go. Reader pinning still lives at the snapshot
// level, so behavior is identical across platforms.
package vector

import (
	"fmt"
	"os"
)

func mapFile(path string) ([]byte, func() error, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, fmt.Errorf("vector: map open: %w", err)
	}
	return data, func() error { return nil }, nil
}
