package command_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/cmd/gneiss/command"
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
// The --freelist-type flag was removed with the array backend drop:
// passing it must now fail closed as an unknown flag (cobra parse error).
func TestBenchCommand_RejectsUnknownFreelistTypeFlag(t *testing.T) {
	rootCmd := command.NewRootCommand()
	rootCmd.SetOut(newSafeWriter())
	rootCmd.SetErr(newSafeWriter())
	rootCmd.SetArgs([]string{"bench", "--count", "10", "--freelist-type", "bogus"})
	err := rootCmd.Execute()
	require.Error(t, err)
	require.Contains(t, err.Error(), "unknown flag: --freelist-type")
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

// R4-14 gap: every non-flat write mode stays rejected in the concurrent
// path, not just seq-nest. Validation fails before any DB work, so these
// pins are fast (no 1s read loop).
func TestBenchCommand_ConcurrentRejectsAllNonFlatWriteModes(t *testing.T) {
	for _, mode := range []string{"seq-nest", "rnd-nest", "seq-del"} {
		t.Run(mode, func(t *testing.T) {
			rootCmd := command.NewRootCommand()
			rootCmd.SetOut(newSafeWriter())
			rootCmd.SetErr(newSafeWriter())
			rootCmd.SetArgs([]string{"bench", "--count", "10", "--batch-size", "10", "--write-mode", mode, "--concurrent-readers", "1"})
			err := rootCmd.Execute()
			require.Error(t, err)
			require.Contains(t, err.Error(), "concurrent-readers supports write modes seq, rnd")
		})
	}
}

// R4-03 pin: reverse reads reject nest write modes (typed sentinel,
// message preserved). Writes run tiny and fast; runReads fails before
// the 1s read loop.
func TestBenchCommand_ReverseRejectsNestWriteModes(t *testing.T) {
	for _, mode := range []string{"seq-nest", "rnd-nest"} {
		t.Run(mode, func(t *testing.T) {
			rootCmd := command.NewRootCommand()
			rootCmd.SetOut(newSafeWriter())
			rootCmd.SetErr(newSafeWriter())
			rootCmd.SetArgs([]string{"bench", "--count", "10", "--batch-size", "10", "--write-mode", mode, "--read-mode", "reverse"})
			err := rootCmd.Execute()
			require.Error(t, err)
			require.Contains(t, err.Error(), "reverse read mode does not support nest write modes")
		})
	}
}

// R4-14 pin: putBenchKey session+seq encoding through the public CLI.
// Runs a tiny seq workload, keeps the file, and asserts the first stored
// key byte-for-byte (hand-derived literals, independent of the encoder).
// Keys below 16B drop the session prefix by design: only 16B keys carry
// the session in the high 8 bytes; 8B keeps seq, 4B its low 32 bits, and
// tiny keys the low bytes big-endian.
func TestBenchCommand_PutBenchKeyEncoding(t *testing.T) {
	const sessionID = uint64(0x0102030405060708)
	tests := []struct {
		name    string
		keySize int
		want    []byte
	}{
		{"16B session+seq", 16, []byte{1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 0, 0, 0, 0, 1}},
		{"8B seq session dropped", 8, []byte{0, 0, 0, 0, 0, 0, 0, 1}},
		{"4B low 32 bits", 4, []byte{0, 0, 0, 1}},
		{"1B tiny low byte", 1, []byte{1}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "bench.db")
			rootCmd := command.NewRootCommand()
			rootCmd.SetOut(newSafeWriter())
			rootCmd.SetErr(newSafeWriter())
			rootCmd.SetArgs([]string{
				"bench", "--count", "10",
				"--key-size", fmt.Sprint(tt.keySize),
				"--session-id", fmt.Sprint(sessionID),
				"--path", path, "--work",
			})
			require.NoError(t, rootCmd.Execute())

			db, err := gneiss.Open(path, 0600, nil)
			require.NoError(t, err)
			var first []byte
			require.NoError(t, db.View(func(tx *gneiss.Tx) error {
				bucket := tx.Bucket([]byte("bench"))
				require.NotNil(t, bucket)
				key, _ := bucket.Cursor().First()
				first = append([]byte(nil), key...)
				return nil
			}))
			require.NoError(t, db.Close())
			require.NoError(t, os.Remove(path))
			require.Equal(t, tt.want, first)
		})
	}
}
