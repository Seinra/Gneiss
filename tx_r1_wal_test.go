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
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	berrors "github.com/Seinra/gneiss/errors"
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

// TestR1WAL_CheckpointKeepsPostMarkTail pins the snapshot-vs-truncate
// ordering deterministically: records committed after the mark snapshot stay
// in the WAL, while everything at or below the mark is dropped. The mark
// advances on every writer begin, so a refresher begin/rollback fixes the
// snapshot and a later commit lands past it.
func TestR1WAL_CheckpointKeepsPostMarkTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tail.db")
	db, err := Open(path, 0o600, nil)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte(r1BucketName))
		return err
	}); err != nil {
		t.Fatalf("bucket setup failed: %v", err)
	}
	for _, key := range []string{"a", "b"} {
		if err := db.Update(func(tx *Tx) error {
			return tx.Bucket([]byte(r1BucketName)).Put([]byte(key), []byte("v"))
		}); err != nil {
			t.Fatalf("commit %s failed: %v", key, err)
		}
	}

	// Fix the snapshot at the first two commits.
	refresher, err := db.Begin(true)
	if err != nil {
		t.Fatalf("begin failed: %v", err)
	}
	if err := refresher.Rollback(); err != nil {
		t.Fatalf("rollback failed: %v", err)
	}
	// This commit lands past the snapshot.
	if err := db.Update(func(tx *Tx) error {
		return tx.Bucket([]byte(r1BucketName)).Put([]byte("c"), []byte("v"))
	}); err != nil {
		t.Fatalf("commit c failed: %v", err)
	}

	walPath := path + ".wal"
	before, err := wal.ReadCommitted(walPath, db.pageSize)
	if err != nil {
		t.Fatalf("ReadCommitted before checkpoint failed: %v", err)
	}
	if len(before) != 4 {
		t.Fatalf("WAL holds %d records before checkpoint, want 4 (setup + a + b + c)", len(before))
	}
	if err := db.CheckpointWAL(); err != nil {
		t.Fatalf("CheckpointWAL failed: %v", err)
	}
	after, err := wal.ReadCommitted(walPath, db.pageSize)
	if err != nil {
		t.Fatalf("ReadCommitted after checkpoint failed: %v", err)
	}
	if len(after) != 1 || after[0].TransactionID != before[3].TransactionID {
		t.Fatalf("want only post-mark record %d after checkpoint, got %+v", before[3].TransactionID, after)
	}
	for _, key := range []string{"a", "b", "c"} {
		if got := r1Get(t, db, key); got != "v" {
			t.Fatalf("%s = %q, want %q", key, got, "v")
		}
	}
}

// TestR1WAL_CheckpointConcurrentBarrier pins R3-003: concurrent
// CheckpointWAL calls on one idle handle are supported (snapshot under
// metalock, truncate on the leaf writer mutex, never the writer lock). All
// checkpointers must succeed, and exactly the post-mark tail must remain:
// concurrent truncates serialize on the writer mutex without losing durable
// data.
//
// Honest scope: the barrier covers checkpoint-vs-checkpoint only. A
// checkpoint overlapping a closing writer is metalock-serialized on both
// sides (tx.close clears db.rwtx under metalock, same rwlock->metalock
// order as beginRWTx), so -race stays clean; no dedicated overlap pin
// exists, and the outcome (fail-closed or serialized truncate) is already
// covered by the guard and ordering tests. The active-writer decision
// itself stays single-threaded (TestR1WAL_CheckpointRejectsActiveWriter), ordering is
// pinned by TestR1WAL_CheckpointKeepsPostMarkTail, and the allowed lock
// order (metalock -> writer.mutex, never rwlock) is documented on
// CheckpointWAL.
func TestR1WAL_CheckpointConcurrentBarrier(t *testing.T) {
	path := filepath.Join(t.TempDir(), "barrier.db")
	db, err := Open(path, 0o600, nil)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	defer db.Close()
	r1PutBaseline(t, db)

	// Grow the WAL with no checkpointers running: ten commits leave the
	// mark one behind the tip (every begin marks the then-current meta).
	const writerCommits = 10
	for i := 0; i < writerCommits; i++ {
		key := fmt.Sprintf("bk-%02d", i)
		if err := db.Update(func(tx *Tx) error {
			return tx.Bucket([]byte(r1BucketName)).Put([]byte(key), []byte("v"))
		}); err != nil {
			t.Fatalf("writer commit %d failed: %v", i, err)
		}
	}

	// Barrier: every checkpointer races on the same idle handle.
	const spinners = 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	var resultsMu sync.Mutex
	var results []error
	for s := 0; s < spinners; s++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			err := db.CheckpointWAL()
			resultsMu.Lock()
			results = append(results, err)
			resultsMu.Unlock()
		}()
	}
	close(start)
	wg.Wait()
	for _, err := range results {
		if err != nil {
			t.Fatalf("concurrent CheckpointWAL on idle handle: got %v, want nil", err)
		}
	}

	// Exactly the post-mark tip record survives the concurrent truncates.
	walPath := path + ".wal"
	after, err := wal.ReadCommitted(walPath, db.pageSize)
	if err != nil {
		t.Fatalf("ReadCommitted after barrier failed: %v", err)
	}
	if len(after) != 1 {
		t.Fatalf("WAL holds %d records after concurrent checkpoint, want exactly the tip", len(after))
	}
	if got := r1Get(t, db, r1BaselineKey); got != r1BaselineValue {
		t.Fatalf("baseline after barrier = %q, want %q", got, r1BaselineValue)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}
	reopened, err := Open(path, 0o600, nil)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer reopened.Close()
	for i := 0; i < writerCommits; i++ {
		if got := r1Get(t, reopened, fmt.Sprintf("bk-%02d", i)); got != "v" {
			t.Fatalf("bk-%02d = %q, want %q (checkpoint discarded durable data)", i, got, "v")
		}
	}
}

// TestR1WAL_DoubleOpenEarlyClose pins the same-process open/remove gate
// with no code change: flock serializes two write-mode opens of one file,
// so the second Open blocks until the first handle closes early. The
// blocked open must then succeed (a blocked open never touches the
// refcount), and the last clean close must remove the sidecar
// (refcount + hadWAL/errs/openCount gate).
func TestR1WAL_DoubleOpenEarlyClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dbl.db")
	db1, err := Open(path, 0o600, nil)
	if err != nil {
		t.Fatalf("first open failed: %v", err)
	}
	r1PutBaseline(t, db1)
	walPath := path + ".wal"

	opened := make(chan *DB, 1)
	openErr := make(chan error, 1)
	go func() {
		db2, err := Open(path, 0o600, &Options{Timeout: 30 * time.Second})
		if err != nil {
			openErr <- err
			return
		}
		opened <- db2
	}()
	// Let the second open block on flock, then close early to release it.
	time.Sleep(300 * time.Millisecond)
	if err := db1.Close(); err != nil {
		t.Fatalf("early close failed: %v", err)
	}
	var db2 *DB
	select {
	case err := <-openErr:
		t.Fatalf("second open failed: %v", err)
	case db2 = <-opened:
	case <-time.After(30 * time.Second):
		t.Fatal("second open never unblocked after early close")
	}

	// db2 opened after the baseline commit, so it sees it; db2 is writable.
	if got := r1Get(t, db2, r1BaselineKey); got != r1BaselineValue {
		t.Fatalf("baseline = %q, want %q", got, r1BaselineValue)
	}
	if err := db2.Update(func(tx *Tx) error {
		return tx.Bucket([]byte(r1BucketName)).Put([]byte("k2"), []byte("v2"))
	}); err != nil {
		t.Fatalf("post-open commit failed: %v", err)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("second close failed: %v", err)
	}
	if _, err := os.Stat(walPath); !os.IsNotExist(err) {
		t.Fatalf("sidecar must be removed after the last clean close, stat err = %v", err)
	}

	reopened, err := Open(path, 0o600, nil)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer reopened.Close()
	if got := r1Get(t, reopened, r1BaselineKey); got != r1BaselineValue {
		t.Fatalf("baseline after reopen = %q, want %q", got, r1BaselineValue)
	}
	if got := r1Get(t, reopened, "k2"); got != "v2" {
		t.Fatalf("k2 after reopen = %q, want %q", got, "v2")
	}
}

// TestR1WAL_ReplayMaxSizeReached pins R3-005 deterministically in the
// normal suite (no gofail): WAL replay that must grow the data file past
// MaxSize fails closed with ErrMaxSizeReached out of growForReplay, and the
// failed open preserves the sidecar for the operator. The mapping-growth
// real path stays failpoint-only (no markers added here).
func TestR1WAL_ReplayMaxSizeReached(t *testing.T) {
	path := filepath.Join(t.TempDir(), "maxsize.db")
	db, err := Open(path, 0o600, nil)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	pageSize := db.pageSize
	r1PutBaseline(t, db)
	if err := db.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	// Plant a WAL record past a tiny MaxSize: one page at pgid 2^20 needs
	// ~4GiB with 4KiB pages, far above the 1MiB limit below.
	walPath := path + ".wal"
	planter, err := wal.OpenWriter(walPath, pageSize, true, nil)
	if err != nil {
		t.Fatalf("plant open failed: %v", err)
	}
	const plantedTxid = uint64(1) << 40
	const hugePgid = uint64(1) << 20
	if err := planter.Append(plantedTxid, []wal.PageEntry{{Pgid: hugePgid, Bytes: make([]byte, pageSize)}}); err != nil {
		t.Fatalf("plant append failed: %v", err)
	}
	if err := planter.Commit(plantedTxid, make([]byte, pageSize)); err != nil {
		t.Fatalf("plant commit failed: %v", err)
	}
	if err := planter.Close(); err != nil {
		t.Fatalf("plant close failed: %v", err)
	}

	if _, err := Open(path, 0o600, &Options{MaxSize: 1 << 20}); !errors.Is(err, berrors.ErrMaxSizeReached) {
		t.Fatalf("reopen past MaxSize: got %v, want ErrMaxSizeReached", err)
	}
	// The failed open must preserve the sidecar: it may hold the only
	// durable copy of pending commits.
	if _, err := os.Stat(walPath); err != nil {
		t.Fatalf("planted WAL was deleted by failed open: %v", err)
	}
}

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
