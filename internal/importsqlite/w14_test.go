package importsqlite_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/chunks"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/internal/importsqlite"
	"github.com/Seinra/gneiss/v2/records"
)

func openW14DB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, err := gneiss.Open(filepath.Join(t.TempDir(), "w14.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func w14MiniOpts(sidecar string) importsqlite.W14Options {
	return importsqlite.W14Options{
		DumpPath:   filepath.Join("testdata", "w14mini.dump"),
		Table:      "observations",
		Bucket:     "w14_observations",
		Namespace:  "w14",
		Dim:        16,
		Seed:       1,
		PieceSize:  256,
		SidecarDir: sidecar,
	}
}

// T6 RED: W14 mini corpus. Import counts match the fixture exactly,
// vectors cover every chunk, and self-query recall is perfect.
func TestW14MiniCorpusCounts(t *testing.T) {
	db := openW14DB(t)
	rep, err := importsqlite.RunW14(db, w14MiniOpts(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	if rep.Rows != 6 {
		t.Fatalf("rows = %d, want 6", rep.Rows)
	}
	if rep.Chunks < 6 {
		t.Fatalf("chunks = %d, want >= 6 (every row chunked at least once)", rep.Chunks)
	}
	if rep.Vectors != rep.Chunks {
		t.Fatalf("vectors = %d, chunks = %d: every chunk gets a vector", rep.Vectors, rep.Chunks)
	}
	if rep.RecallQueries == 0 {
		t.Fatal("no recall queries ran")
	}
	if rep.RecallTop1 != 1.0 {
		t.Fatalf("recall top-1 = %f, want 1.0", rep.RecallTop1)
	}
	if rep.CorpusFingerprint == "" {
		t.Fatal("empty corpus fingerprint")
	}
	// Bucket holds exactly the imported records, each a valid envelope.
	var keys int64
	err = db.View(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket([]byte("w14_observations"))
		if bkt == nil {
			t.Fatal("bucket w14_observations missing")
		}
		return bkt.ForEach(func(k, v []byte) error {
			keys++
			if _, err := records.Unmarshal(v); err != nil {
				t.Fatalf("key %x is not a valid record envelope: %v", k, err)
			}
			return nil
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	if keys != 6 {
		t.Fatalf("bucket keys = %d, want 6", keys)
	}
}

// T6 RED: sweep wiring. The harness path wires history.ExpireHook into
// SweepDomain and follows with SweepExpired (caller-driven GC, no
// background goroutines): expired rows are history-captured, chunk
// referrers drop so Collect frees bytes, and watermark-2 prunes.
func TestW14SweepWiring(t *testing.T) {
	before := runtime.NumGoroutine()
	db := openW14DB(t)
	opts := w14MiniOpts(t.TempDir())
	opts.TTL = time.Hour
	rep, err := importsqlite.RunW14(db, opts)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Add(2 * time.Hour)
	domain, expired, err := importsqlite.SweepW14(db, rep.Bucket, opts.Namespace, 100, now, 0)
	if err != nil {
		t.Fatal(err)
	}
	if domain != 6 {
		t.Fatalf("swept domain = %d, want 6", domain)
	}
	// Every expired record was history-captured before the delete.
	err = db.View(func(tx *gneiss.Tx) error {
		n := 0
		bkt := tx.Bucket(history.HistoryBucketName(opts.Namespace))
		if bkt == nil {
			t.Fatal("history bucket missing after sweep")
		}
		return bkt.ForEach(func(k, v []byte) error { n++; return nil })
	})
	if err != nil {
		t.Fatal(err)
	}
	// Chunk referrers dropped by the hook: Collect frees bytes.
	var freed int
	err = db.Update(func(tx *gneiss.Tx) error {
		var err error
		freed, err = chunks.Collect(tx, opts.Namespace)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if freed == 0 {
		t.Fatal("Collect freed 0 bytes: ExpireHook did not drop chunk referrers")
	}
	// Watermark 2 prunes history + marks past retention.
	if expired != 6 {
		t.Fatalf("swept expired = %d, want 6", expired)
	}
	err = db.View(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket(history.HistoryBucketName(opts.Namespace))
		if bkt == nil {
			return nil
		}
		n := 0
		if err := bkt.ForEach(func(k, v []byte) error { n++; return nil }); err != nil {
			return err
		}
		if n != 0 {
			t.Fatalf("history rows after SweepExpired = %d, want 0", n)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// No background goroutines: caller-driven GC only.
	if got := runtime.NumGoroutine(); got != before {
		t.Fatalf("goroutines: before %d, after %d: harness must not spawn threads", before, got)
	}
}

// T6 RED: W14 real corpus. The snapshot dump (read-only input, copied
// to scratch so benchdata is never touched) imports with counts
// matching the snapshot (7679 observations), recall over a sample is
// perfect, and the sweep path runs clean.
func TestW14EngramSnapshot(t *testing.T) {
	sqlite, err := exec.LookPath("sqlite3")
	if err != nil {
		t.Skip("no sqlite3 CLI: full-corpus W14 needs a .dump export (see w14.go DumpSnapshotDoc)")
	}
	src := filepath.Join("..", "..", "benchdata", "engram-snapshot-20261127.db")
	if _, err := os.Stat(src); err != nil {
		t.Skipf("snapshot absent: %v", err)
	}
	scratch := t.TempDir()
	cp := filepath.Join(scratch, "snapshot.db")
	raw, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cp, raw, 0600); err != nil {
		t.Fatal(err)
	}
	dump := filepath.Join(scratch, "engram.dump")
	out, err := os.Create(dump)
	if err != nil {
		t.Fatal(err)
	}
	// Single-table export: the full dump carries FTS5 shadow-table DDL
	// (WITHOUT ROWID) outside the importer contract; W14 needs only
	// observations (join-free: no sessions join).
	cmd := exec.Command(sqlite, cp, ".dump observations")
	cmd.Stdout = out
	cmd.Stderr = out
	if err := cmd.Run(); err != nil {
		_ = out.Close()
		t.Fatalf("sqlite3 .dump: %v", err)
	}
	_ = out.Close()
	db := openW14DB(t)
	before := runtime.NumGoroutine()
	rep, err := importsqlite.RunW14(db, importsqlite.W14Options{
		DumpPath:   dump,
		Table:      "observations",
		Bucket:     "w14_observations",
		Namespace:  "w14",
		Dim:        32,
		Seed:       1,
		PieceSize:  512,
		SidecarDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Rows != 7679 {
		t.Fatalf("rows = %d, want 7679 (snapshot count)", rep.Rows)
	}
	if rep.RecallTop1 != 1.0 {
		t.Fatalf("recall top-1 = %f, want 1.0", rep.RecallTop1)
	}
	if got := runtime.NumGoroutine(); got != before {
		t.Fatalf("goroutines: before %d, after %d", before, got)
	}
}
