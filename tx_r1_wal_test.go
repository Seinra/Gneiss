// R1 WAL sidecar + checkpoint pasivo: integration tests (TDD).
//
// Covers: write+commit with WAL → close → reopen → data present; kill -9
// mid-commit via a child process that dies after the WAL commit record is
// fsync'd but before the meta page is written → reopen replays without loss
// of the last confirmed commit and without corruption; passive checkpoint
// truncates the WAL outside the hot path. Matrix: sync × NoFreelistSync,
// array × hashmap freelist backends.
package gneiss

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Seinra/gneiss/internal/wal"
)

const (
	r1BucketName    = "r1wal"
	r1BaselineKey   = "baseline"
	r1BaselineValue = "confirmed"
	r1CrashKey      = "crashkey"
	r1CrashValue    = "replayed"
	r1CrashExitCode = 42
	r1CrashChildEnv = "GNEISS_R1_WAL_CRASH_CHILD"
	r1CrashPathEnv  = "GNEISS_R1_WAL_CRASH_PATH"
	r1CrashSyncEnv  = "GNEISS_R1_WAL_CRASH_NOFREELISTSYNC"
	r1CrashListEnv  = "GNEISS_R1_WAL_CRASH_FREELIST"
)

type r1MatrixCase struct {
	name            string
	noFreelistSync  bool
	freelistBackend FreelistType
}

func r1MatrixCases() []r1MatrixCase {
	return []r1MatrixCase{
		{name: "sync/array", noFreelistSync: false, freelistBackend: FreelistArrayType},
		{name: "sync/hashmap", noFreelistSync: false, freelistBackend: FreelistMapType},
		{name: "nofreelistsync/array", noFreelistSync: true, freelistBackend: FreelistArrayType},
		{name: "nofreelistsync/hashmap", noFreelistSync: true, freelistBackend: FreelistMapType},
	}
}

func r1OpenOptions(testCase r1MatrixCase) *Options {
	options := &Options{
		NoFreelistSync: testCase.noFreelistSync,
		FreelistType:   testCase.freelistBackend,
	}
	return options
}

func r1PutBaseline(t *testing.T, db *DB) {
	t.Helper()
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucketIfNotExists([]byte(r1BucketName))
		if err != nil {
			return err
		}
		return bucket.Put([]byte(r1BaselineKey), []byte(r1BaselineValue))
	}); err != nil {
		t.Fatalf("baseline commit failed: %v", err)
	}
}

func r1Get(t *testing.T, db *DB, key string) string {
	t.Helper()
	var value string
	if err := db.View(func(tx *Tx) error {
		bucket := tx.Bucket([]byte(r1BucketName))
		if bucket == nil {
			return fmt.Errorf("bucket %q missing", r1BucketName)
		}
		found := bucket.Get([]byte(key))
		if found == nil {
			return fmt.Errorf("key %q missing", key)
		}
		value = string(found)
		return nil
	}); err != nil {
		t.Fatalf("view failed: %v", err)
	}
	return value
}

// TestR1WAL_RoundTrip proves write+commit with the WAL sidecar survives
// close → reopen with data present, in every freelist mode.
func TestR1WAL_RoundTrip(t *testing.T) {
	for _, testCase := range r1MatrixCases() {
		t.Run(testCase.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "r1.db")
			db, err := Open(path, 0o600, r1OpenOptions(testCase))
			if err != nil {
				t.Fatalf("open failed: %v", err)
			}
			r1PutBaseline(t, db)
			if err := db.Update(func(tx *Tx) error {
				return tx.Bucket([]byte(r1BucketName)).Put([]byte("k2"), []byte("v2"))
			}); err != nil {
				t.Fatalf("second commit failed: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("close failed: %v", err)
			}

			reopened, err := Open(path, 0o600, r1OpenOptions(testCase))
			if err != nil {
				t.Fatalf("reopen failed: %v", err)
			}
			defer reopened.Close()
			if got := r1Get(t, reopened, r1BaselineKey); got != r1BaselineValue {
				t.Fatalf("baseline = %q, want %q", got, r1BaselineValue)
			}
			if got := r1Get(t, reopened, "k2"); got != "v2" {
				t.Fatalf("k2 = %q, want %q", got, "v2")
			}
			// The database stays writable after a WAL-carrying reopen.
			if err := reopened.Update(func(tx *Tx) error {
				return tx.Bucket([]byte(r1BucketName)).Put([]byte("k3"), []byte("v3"))
			}); err != nil {
				t.Fatalf("post-reopen commit failed: %v", err)
			}
			if got := r1Get(t, reopened, "k3"); got != "v3" {
				t.Fatalf("k3 = %q, want %q", got, "v3")
			}
		})
	}
}

// TestR1WAL_CrashHelper runs in the child process: it commits one transaction
// and dies after the WAL commit record is fsync'd but before the meta page
// hits the database file (the exact recovery window). It never returns.
func TestR1WAL_CrashHelper(t *testing.T) {
	if os.Getenv(r1CrashChildEnv) == "" {
		t.Skip("crash helper runs only in the child process")
	}
	path := os.Getenv(r1CrashPathEnv)
	options := &Options{}
	if os.Getenv(r1CrashSyncEnv) == "1" {
		options.NoFreelistSync = true
	}
	if os.Getenv(r1CrashListEnv) == string(FreelistMapType) {
		options.FreelistType = FreelistMapType
	}
	db, err := Open(path, 0o600, options)
	if err != nil {
		t.Fatalf("child open failed: %v", err)
	}
	// Kill the process on the first meta page write. Data pages (pgid >= 2)
	// pass through; the WAL commit record is already fsync'd by then.
	realWriteAt := db.ops.writeAt
	metaLimit := int64(2 * db.pageSize)
	db.ops.writeAt = func(content []byte, offset int64) (int, error) {
		if offset < metaLimit {
			os.Exit(r1CrashExitCode)
		}
		return realWriteAt(content, offset)
	}
	_ = db.Update(func(tx *Tx) error {
		bucket := tx.Bucket([]byte(r1BucketName))
		if bucket == nil {
			return fmt.Errorf("bucket %q missing in child", r1BucketName)
		}
		return bucket.Put([]byte(r1CrashKey), []byte(r1CrashValue))
	})
	// Reaching here means the commit returned instead of dying at the
	// meta-write hook: a different failure with a different code.
	os.Exit(r1CrashExitCode + 1)
}

// TestR1WAL_KillMidCommit kills a child mid-commit (after WAL fsync, before
// meta write) and requires: reopen succeeds, the last confirmed commit is
// intact, and the WAL-committed transaction is replayed without corruption.
func TestR1WAL_KillMidCommit(t *testing.T) {
	for _, testCase := range r1MatrixCases() {
		t.Run(testCase.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "kill.db")
			db, err := Open(path, 0o600, r1OpenOptions(testCase))
			if err != nil {
				t.Fatalf("open failed: %v", err)
			}
			r1PutBaseline(t, db)
			if err := db.Close(); err != nil {
				t.Fatalf("close failed: %v", err)
			}

			child := exec.Command(os.Args[0], "-test.run=TestR1WAL_CrashHelper", "-test.count=1")
			child.Env = append(os.Environ(),
				r1CrashChildEnv+"=1",
				r1CrashPathEnv+"="+path,
			)
			if testCase.noFreelistSync {
				child.Env = append(child.Env, r1CrashSyncEnv+"=1")
			}
			child.Env = append(child.Env, r1CrashListEnv+"="+string(testCase.freelistBackend))
			childOutput, childErr := child.CombinedOutput()
			if childErr == nil {
				t.Fatalf("child must die mid-commit, output: %s", childOutput)
			}
			if exitErr, ok := childErr.(*exec.ExitError); !ok || exitErr.ExitCode() != r1CrashExitCode {
				t.Fatalf("child exit = %v (want code %d), output: %s", childErr, r1CrashExitCode, childOutput)
			}

			reopened, err := Open(path, 0o600, r1OpenOptions(testCase))
			if err != nil {
				t.Fatalf("reopen after kill failed: %v", err)
			}
			defer reopened.Close()
			if got := r1Get(t, reopened, r1BaselineKey); got != r1BaselineValue {
				t.Fatalf("baseline after kill = %q, want %q", got, r1BaselineValue)
			}
			if got := r1Get(t, reopened, r1CrashKey); got != r1CrashValue {
				t.Fatalf("crashkey after kill = %q, want %q (WAL replay missing)", got, r1CrashValue)
			}
			// No corruption: the database accepts new write transactions.
			if err := reopened.Update(func(tx *Tx) error {
				return tx.Bucket([]byte(r1BucketName)).Put([]byte("afterkill"), []byte("ok"))
			}); err != nil {
				t.Fatalf("post-kill commit failed: %v", err)
			}
			if got := r1Get(t, reopened, "afterkill"); got != "ok" {
				t.Fatalf("afterkill = %q, want %q", got, "ok")
			}
		})
	}
}

// TestR1WAL_Checkpoint proves the passive checkpoint truncates the WAL up to
// the marked safe point outside the hot path while data stays intact.
func TestR1WAL_Checkpoint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "checkpoint.db")
	db, err := Open(path, 0o600, nil)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	defer db.Close()
	r1PutBaseline(t, db)
	if err := db.Update(func(tx *Tx) error {
		return tx.Bucket([]byte(r1BucketName)).Put([]byte("ck"), []byte("v"))
	}); err != nil {
		t.Fatalf("commit failed: %v", err)
	}

	walPath := path + ".wal"
	before, err := wal.ReadCommitted(walPath, db.pageSize)
	if err != nil {
		t.Fatalf("WAL should hold committed records before checkpoint: %v", err)
	}
	if len(before) != 2 {
		t.Fatalf("WAL holds %d committed records before checkpoint, want 2", len(before))
	}
	// The passive mark is refreshed on every writer begin, so open one and
	// roll it back: the mark advances past every committed tx without
	// appending a new frame.
	refresher, err := db.Begin(true)
	if err != nil {
		t.Fatalf("begin failed: %v", err)
	}
	if err := refresher.Rollback(); err != nil {
		t.Fatalf("rollback failed: %v", err)
	}
	if err := db.CheckpointWAL(); err != nil {
		t.Fatalf("CheckpointWAL failed: %v", err)
	}
	after, err := wal.ReadCommitted(walPath, db.pageSize)
	if err != nil {
		t.Fatalf("ReadCommitted after checkpoint failed: %v", err)
	}
	// Every record committed before the checkpoint mark is durable in the
	// database meta, so none may remain in the WAL.
	for _, record := range after {
		t.Fatalf("record tx %d survived checkpoint", record.TransactionID)
	}
	if got := r1Get(t, db, r1BaselineKey); got != r1BaselineValue {
		t.Fatalf("baseline after checkpoint = %q, want %q", got, r1BaselineValue)
	}
	if got := r1Get(t, db, "ck"); got != "v" {
		t.Fatalf("ck after checkpoint = %q, want %q", got, "v")
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	reopened, err := Open(path, 0o600, nil)
	if err != nil {
		t.Fatalf("reopen after checkpoint failed: %v", err)
	}
	defer reopened.Close()
	if got := r1Get(t, reopened, r1BaselineKey); got != r1BaselineValue {
		t.Fatalf("baseline after reopen = %q, want %q", got, r1BaselineValue)
	}
}

// TestR1WAL_NoSyncRoundTrip proves NoSync governs the WAL too: with fsync
// disabled on both files, committed data still survives close → reopen.
func TestR1WAL_NoSyncRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nosync.db")
	db, err := Open(path, 0o600, &Options{NoSync: true})
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	r1PutBaseline(t, db)
	if err := db.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}
	reopened, err := Open(path, 0o600, &Options{NoSync: true})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer reopened.Close()
	if got := r1Get(t, reopened, r1BaselineKey); got != r1BaselineValue {
		t.Fatalf("baseline = %q, want %q", got, r1BaselineValue)
	}
}

// TestR1WAL_ConcurrentReaders proves S3: readers stay unblocked while a
// writer commits and CheckpointWAL runs in between. Readers only assert
// pre-existing baseline keys (never flaky); writer keys are verified after
// join + reopen, which also proves the checkpoint discarded nothing durable.
func TestR1WAL_ConcurrentReaders(t *testing.T) {
	for _, testCase := range r1MatrixCases() {
		t.Run(testCase.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "conc.db")
			db, err := Open(path, 0o600, r1OpenOptions(testCase))
			if err != nil {
				t.Fatalf("open failed: %v", err)
			}
			r1PutBaseline(t, db)

			const readers = 2
			const writerBatches = 20
			done := make(chan struct{})
			var wg sync.WaitGroup
			errs := make(chan error, readers)
			for r := 0; r < readers; r++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						select {
						case <-done:
							return
						default:
						}
						if err := db.View(func(tx *Tx) error {
							bucket := tx.Bucket([]byte(r1BucketName))
							if bucket == nil {
								return fmt.Errorf("bucket %q missing", r1BucketName)
							}
							if got := bucket.Get([]byte(r1BaselineKey)); string(got) != r1BaselineValue {
								return fmt.Errorf("baseline = %q", got)
							}
							return nil
						}); err != nil {
							errs <- err
							return
						}
					}
				}()
			}

			for i := 0; i < writerBatches; i++ {
				key := fmt.Sprintf("wkey-%02d", i)
				if err := db.Update(func(tx *Tx) error {
					return tx.Bucket([]byte(r1BucketName)).Put([]byte(key), []byte("wval"))
				}); err != nil {
					t.Fatalf("writer commit %d failed: %v", i, err)
				}
				if err := db.CheckpointWAL(); err != nil {
					t.Fatalf("checkpoint after batch %d failed: %v", i, err)
				}
			}
			close(done)
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Fatalf("reader failed: %v", err)
			}

			if err := db.Close(); err != nil {
				t.Fatalf("close failed: %v", err)
			}
			reopened, err := Open(path, 0o600, r1OpenOptions(testCase))
			if err != nil {
				t.Fatalf("reopen failed: %v", err)
			}
			defer reopened.Close()
			for i := 0; i < writerBatches; i++ {
				key := fmt.Sprintf("wkey-%02d", i)
				if got := r1Get(t, reopened, key); got != "wval" {
					t.Fatalf("%s = %q, want %q", key, got, "wval")
				}
			}
		})
	}
}

// TestR1WAL_CheckpointRejectsActiveWriter proves CheckpointWAL is
// fail-closed: calling it with an active write transaction returns an error
// instead of truncating underneath the writer.
func TestR1WAL_CheckpointRejectsActiveWriter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "guard.db")
	db, err := Open(path, 0o600, nil)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	defer db.Close()
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatalf("begin failed: %v", err)
	}
	if err := db.CheckpointWAL(); err == nil {
		t.Fatal("CheckpointWAL with active writer: expected error, got nil")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback failed: %v", err)
	}
	if err := db.CheckpointWAL(); err != nil {
		t.Fatalf("CheckpointWAL without writer failed: %v", err)
	}
}

// TestR1WAL_FailedOpenPreservesWAL proves the R3-001 fix: a failed write-mode
// open (here: corrupt sidecar) must NOT delete the WAL — it may hold the
// only durable copy of pending commits. The operator retries and replays.
func TestR1WAL_FailedOpenPreservesWAL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "preserve.db")
	db, err := Open(path, 0o600, nil)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	r1PutBaseline(t, db)
	if err := db.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}
	// Clean close removed the sidecar; plant a corrupt one: non-magic
	// prefix fails closed in scanCommitted ("not a frame").
	walPath := path + ".wal"
	if err := os.WriteFile(walPath, []byte("not-a-wal-file"), 0o600); err != nil {
		t.Fatalf("plant corrupt WAL failed: %v", err)
	}
	if _, err := Open(path, 0o600, nil); err == nil {
		t.Fatal("reopen with corrupt WAL: expected error, got nil")
	}
	if _, err := os.Stat(walPath); err != nil {
		t.Fatalf("corrupt WAL was deleted by failed open: %v", err)
	}
}
