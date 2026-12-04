package command_test

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Seinra/gneiss/cmd/gneiss/command"
)

type safeWriter struct {
	buf *bytes.Buffer
	mu  sync.Mutex
}

func (w *safeWriter) Write(p []byte) (n int, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *safeWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func newSafeWriter() *safeWriter {
	return &safeWriter{buf: bytes.NewBufferString("")}
}

// Ensure the "bench" command runs and exits without errors
func TestBenchCommand_Run(t *testing.T) {
	tests := map[string]struct {
		args []string
	}{
		"no-args":    {},
		"100k count": {[]string{"--count", "100000"}},
		// T2 small workloads: 16B session+seq keys, temp path via default --path.
		"w1 16B point-get":   {[]string{"--count", "100", "--key-size", "16", "--value-size", "256", "--write-mode", "seq", "--read-mode", "rnd"}},
		"w2 reverse last-10": {[]string{"--count", "100", "--key-size", "16", "--value-size", "256", "--write-mode", "seq", "--read-mode", "reverse", "--last-n", "10"}},
		"w4 single-insert":   {[]string{"--count", "100", "--key-size", "16", "--value-size", "256", "--write-mode", "seq", "--batch-size", "1"}},
		"w13 concurrent 1R":  {[]string{"--count", "100", "--key-size", "16", "--value-size", "256", "--batch-size", "10", "--concurrent-readers", "1", "--last-n", "10"}},
		// Correction R2-01/R3-1: concurrent path honors modes — rnd writes,
		// seq reads, reverse default all run green; nest write rejected.
		"w13 concurrent rnd":      {[]string{"--count", "100", "--key-size", "16", "--value-size", "256", "--batch-size", "10", "--write-mode", "rnd", "--read-mode", "rnd", "--concurrent-readers", "1", "--last-n", "10"}},
		"w13 concurrent seq-read": {[]string{"--count", "100", "--key-size", "16", "--value-size", "256", "--batch-size", "10", "--read-mode", "seq", "--concurrent-readers", "1"}},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			if testing.Short() && name == "100k count" {
				t.Skip("skipping heavy bench in -short")
			}
			// Run the command.
			rootCmd := command.NewRootCommand()

			outputWriter := newSafeWriter()
			rootCmd.SetOut(outputWriter)

			errorWriter := newSafeWriter()
			rootCmd.SetErr(errorWriter)

			args := append([]string{"bench"}, test.args...)
			rootCmd.SetArgs(args)

			err := rootCmd.Execute()
			require.NoError(t, err)

			outStr := outputWriter.String()
			errStr := errorWriter.String()

			if !strings.Contains(errStr, "starting write benchmark.") || !strings.Contains(errStr, "starting read benchmark.") {
				t.Fatal(fmt.Errorf("benchmark result does not contain read/write start output:\n%s", outStr))
			}

			if strings.Contains(errStr, "iter mismatch") {
				t.Fatal(fmt.Errorf("found iter mismatch in stdout:\n%s", outStr))
			}

			if !strings.Contains(outStr, "# Write") || !strings.Contains(outStr, "# Read") {
				t.Fatal(fmt.Errorf("benchmark result does not contain read/write output:\n%s", outStr))
			}
		})
	}
}

// Correction R2-01/R3-1: nest/del write modes stay rejected in the concurrent
// path instead of being silently measured as a different workload.
func TestBenchCommand_RejectsInvalidFreelistType(t *testing.T) {
	rootCmd := command.NewRootCommand()
	rootCmd.SetOut(newSafeWriter())
	rootCmd.SetErr(newSafeWriter())
	rootCmd.SetArgs([]string{"bench", "--count", "10", "--freelist-type", "bogus"})
	err := rootCmd.Execute()
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid freelist type")
}
func TestBenchCommand_ConcurrentRejectsUnsupportedWriteMode(t *testing.T) {
	rootCmd := command.NewRootCommand()
	rootCmd.SetOut(newSafeWriter())
	rootCmd.SetErr(newSafeWriter())
	rootCmd.SetArgs([]string{"bench", "--count", "10", "--write-mode", "seq-nest", "--concurrent-readers", "1"})
	err := rootCmd.Execute()
	require.Error(t, err)
	require.Contains(t, err.Error(), "concurrent-readers supports write modes seq, rnd")
}
