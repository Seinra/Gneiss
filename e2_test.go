package gneiss

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"

	berrors "github.com/Seinra/gneiss/v2/errors"
)

// openE2TestDB abre una base temporal para las pruebas E2.
func openE2TestDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(t.TempDir()+"/e2.db", 0o600, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	})
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("e2data"))
		return err
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	return db
}

func e2Get(t *testing.T, db *DB, key string) []byte {
	t.Helper()
	var out []byte
	if err := db.View(func(tx *Tx) error {
		out = append([]byte(nil), tx.Bucket([]byte("e2data")).Get([]byte(key))...)
		return nil
	}); err != nil {
		t.Fatalf("view: %v", err)
	}
	return out
}

func TestE2ContextVariants(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	tests := []struct {
		name string
		call func(db *DB, ctx context.Context) error
	}{
		{"UpdateContext", func(db *DB, ctx context.Context) error {
			return db.UpdateContext(ctx, func(tx *Tx) error { return nil })
		}},
		{"ViewContext", func(db *DB, ctx context.Context) error {
			return db.ViewContext(ctx, func(tx *Tx) error { return nil })
		}},
		{"BatchContext", func(db *DB, ctx context.Context) error {
			return db.BatchContext(ctx, func(tx *Tx) error {
				return tx.Bucket([]byte("e2data")).Put([]byte("k"), []byte("v"))
			})
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name+"/cancelled-aborts-without-commit", func(t *testing.T) {
			db := openE2TestDB(t)
			err := tt.call(db, cancelled)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err = %v, want context.Canceled", err)
			}
			if got := e2Get(t, db, "k"); len(got) != 0 {
				t.Fatalf("key committed despite cancelled ctx: %q", got)
			}
		})
		t.Run(tt.name+"/happy-path-commits", func(t *testing.T) {
			db := openE2TestDB(t)
			ctx := context.Background()
			var call func(db *DB, ctx context.Context) error
			switch tt.name {
			case "UpdateContext":
				call = func(db *DB, ctx context.Context) error {
					return db.UpdateContext(ctx, func(tx *Tx) error {
						return tx.Bucket([]byte("e2data")).Put([]byte("k"), []byte("v"))
					})
				}
			case "ViewContext":
				if err := db.Update(func(tx *Tx) error {
					return tx.Bucket([]byte("e2data")).Put([]byte("k"), []byte("v"))
				}); err != nil {
					t.Fatalf("setup put: %v", err)
				}
				call = func(db *DB, ctx context.Context) error {
					return db.ViewContext(ctx, func(tx *Tx) error {
						if got := tx.Bucket([]byte("e2data")).Get([]byte("k")); !bytes.Equal(got, []byte("v")) {
							return fmt.Errorf("got %q, want %q", got, "v")
						}
						return nil
					})
				}
			default:
				call = func(db *DB, ctx context.Context) error {
					return db.BatchContext(ctx, func(tx *Tx) error {
						return tx.Bucket([]byte("e2data")).Put([]byte("k"), []byte("v"))
					})
				}
			}
			if err := call(db, ctx); err != nil {
				t.Fatalf("call: %v", err)
			}
			if tt.name != "ViewContext" {
				if got := e2Get(t, db, "k"); !bytes.Equal(got, []byte("v")) {
					t.Fatalf("got %q, want %q", got, "v")
				}
			}
		})
	}
}

func TestE2UpdateContextMidFnCancel(t *testing.T) {
	db := openE2TestDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	err := db.UpdateContext(ctx, func(tx *Tx) error {
		if err := tx.Bucket([]byte("e2data")).Put([]byte("mid"), []byte("x")); err != nil {
			return err
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if got := e2Get(t, db, "mid"); len(got) != 0 {
		t.Fatalf("mid-fn cancel committed: %q", got)
	}
}

func TestE2ViewContextMidFnCancel(t *testing.T) {
	db := openE2TestDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	err := db.ViewContext(ctx, func(tx *Tx) error {
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func TestE2BatchContextCoalesced(t *testing.T) {
	db := openE2TestDB(t)
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := fmt.Sprintf("bk%02d", i)
			errCh <- db.BatchContext(context.Background(), func(tx *Tx) error {
				return tx.Bucket([]byte("e2data")).Put([]byte(key), []byte("v"))
			})
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("batch: %v", err)
		}
	}
	for i := 0; i < 8; i++ {
		if got := e2Get(t, db, fmt.Sprintf("bk%02d", i)); !bytes.Equal(got, []byte("v")) {
			t.Fatalf("bk%02d = %q, want %q", i, got, "v")
		}
	}
}

func TestE2VacuumInPlaceContext(t *testing.T) {
	t.Run("vacuum-applies-progress-and-keeps-data", func(t *testing.T) {
		db := openE2TestDB(t)
		for i := 0; i < 50; i++ {
			key := fmt.Sprintf("vk%03d", i)
			if err := db.Update(func(tx *Tx) error {
				return tx.Bucket([]byte("e2data")).Put([]byte(key), []byte("pad-pad-pad"))
			}); err != nil {
				t.Fatalf("put: %v", err)
			}
		}
		var calls int
		var lastDone, lastTotal uint64
		err := db.VacuumInPlaceContext(context.Background(), false, func(done, total uint64) {
			calls++
			lastDone, lastTotal = done, total
		})
		if err != nil {
			t.Fatalf("vacuum ctx: %v", err)
		}
		if calls == 0 {
			t.Fatal("progress never called")
		}
		if lastDone != lastTotal || lastTotal == 0 {
			t.Fatalf("last progress done=%d total=%d, want done==total>0", lastDone, lastTotal)
		}
		if got := e2Get(t, db, "vk007"); !bytes.Equal(got, []byte("pad-pad-pad")) {
			t.Fatalf("post-vacuum vk007 = %q", got)
		}
	})
	t.Run("cancelled-before-lock-aborts", func(t *testing.T) {
		db := openE2TestDB(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		called := false
		err := db.VacuumInPlaceContext(ctx, false, func(done, total uint64) { called = true })
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if called {
			t.Fatal("progress called despite pre-lock cancel")
		}
	})
	t.Run("nil-progress-ok", func(t *testing.T) {
		db := openE2TestDB(t)
		if err := db.VacuumInPlaceContext(context.Background(), false, nil); err != nil {
			t.Fatalf("vacuum ctx nil progress: %v", err)
		}
	})
	t.Run("cancel-during-copy-completes-without-tear", func(t *testing.T) {
		db := openE2TestDB(t)
		if err := db.Update(func(tx *Tx) error {
			return tx.Bucket([]byte("e2data")).Put([]byte("k"), []byte("v"))
		}); err != nil {
			t.Fatalf("put: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		err := db.VacuumInPlaceContext(ctx, false, func(done, total uint64) { cancel() })
		if err != nil {
			t.Fatalf("vacuum with mid-copy cancel: %v", err)
		}
		if got := e2Get(t, db, "k"); !bytes.Equal(got, []byte("v")) {
			t.Fatalf("k = %q, want %q", got, "v")
		}
	})
}

// TestVacuumProbeWrite pins the post-swap writability probe (vacuum.go):
// a sentinel bucket/key is committed and removed in one write tx built
// under the caller's held writer lock, leaving no probe residue and the
// lock balanced on every path.
func TestVacuumProbeWrite(t *testing.T) {
	t.Run("commits-and-cleans-up", func(t *testing.T) {
		db := openE2TestDB(t)
		db.rwlock.Lock()
		err := db.vacuumProbeWrite("probe-test-backup")
		db.rwlock.Unlock()
		if err != nil {
			t.Fatalf("probe: %v", err)
		}
		if err := db.View(func(tx *Tx) error {
			if tx.Bucket([]byte(vacuumProbeBucket)) != nil {
				return fmt.Errorf("probe bucket %q survived the probe commit", vacuumProbeBucket)
			}
			return nil
		}); err != nil {
			t.Fatalf("view: %v", err)
		}
		if err := db.Update(func(tx *Tx) error {
			return tx.Bucket([]byte("e2data")).Put([]byte("after-probe"), []byte("writable"))
		}); err != nil {
			t.Fatalf("update after probe: %v", err)
		}
		if got := e2Get(t, db, "after-probe"); !bytes.Equal(got, []byte("writable")) {
			t.Fatalf("after-probe = %q, want %q", got, "writable")
		}
	})
	t.Run("read-only-fail-closed", func(t *testing.T) {
		db := openE2TestDB(t)
		db.readOnly = true
		db.rwlock.Lock()
		err := db.vacuumProbeWrite("probe-test-backup")
		db.rwlock.Unlock()
		db.readOnly = false
		if !errors.Is(err, berrors.ErrDatabaseReadOnly) {
			t.Fatalf("err = %v, want database-read-only", err)
		}
		// Pre-touch refusal: nothing was mapped down and no backup was
		// retained, so no backup path is cited (citation marks the
		// recovery path, used once the mapping may be torn).
		if err != nil && strings.Contains(err.Error(), "probe-test-backup") {
			t.Fatalf("read-only refusal must not cite a backup path, got: %v", err)
		}
	})
}

// TestE2VacuumWALBoundary pins the post-vacuum WAL boundary on both the
// v1 and ctx paths: the safe point equals the meta txid and the sidecar
// is truncated to zero (extends the CleansTemp invariant, which only sees
// the file). The ctx subtest additionally pins (a): Update succeeds
// post-vacuum on the e2 path (the v1 Update pin lives in CleansTemp).
func TestE2VacuumWALBoundary(t *testing.T) {
	for _, useCtx := range []bool{false, true} {
		name := "v1"
		if useCtx {
			name = "ctx"
		}
		t.Run(name, func(t *testing.T) {
			db := openE2TestDB(t)
			if err := db.Update(func(tx *Tx) error {
				return tx.Bucket([]byte("e2data")).Put([]byte("k"), []byte("v"))
			}); err != nil {
				t.Fatalf("seed: %v", err)
			}
			var verr error
			if useCtx {
				verr = db.VacuumInPlaceContext(context.Background(), false, nil)
			} else {
				verr = db.VacuumInPlace(false)
			}
			if verr != nil {
				t.Fatalf("vacuum: %v", verr)
			}
			if db.wal == nil {
				t.Fatal("seed guard: WAL expected with default options")
			}
			if got, want := db.wal.SafeUpTo(), uint64(db.meta().Txid()); got != want {
				t.Fatalf("SafeUpTo %d, want meta txid %d", got, want)
			}
			fi, serr := os.Stat(db.Path() + walFileSuffix)
			if serr != nil {
				t.Fatalf("wal stat: %v", serr)
			}
			if fi.Size() != 0 {
				t.Fatalf("WAL size %d, want 0 post-vacuum", fi.Size())
			}
			if useCtx {
				if err := db.Update(func(tx *Tx) error {
					return tx.Bucket([]byte("e2data")).Put([]byte("post"), []byte("writable"))
				}); err != nil {
					t.Fatalf("update after ctx vacuum: %v", err)
				}
				if got := e2Get(t, db, "post"); !bytes.Equal(got, []byte("writable")) {
					t.Fatalf("post = %q, want %q", got, "writable")
				}
			}
		})
	}
}

// TestVacuumVerifyCopiedBytes pins the VerifyAfterCopy gate directly:
// a short copy and a torn copy both fail closed (no Truncate happens
// here — the helper only reports; the caller truncates after a nil
// return), and an empty size is refused. The helper compares the live
// file against the backup AFTER the copy loop overwrote it, so each case
// stages that state first with db.ops.writeAt (the exact primitive the
// production loop uses). The staged DBs are never read afterwards — only
// closed by cleanup. Deterministic, no failpoint.
func TestVacuumVerifyCopiedBytes(t *testing.T) {
	setup := func(t *testing.T) (*DB, string, int64) {
		t.Helper()
		db := openE2TestDB(t)
		if err := db.Update(func(tx *Tx) error {
			return tx.Bucket([]byte("e2data")).Put([]byte("k"), []byte("v"))
		}); err != nil {
			t.Fatalf("seed: %v", err)
		}
		tmpPath, _, err := db.compactToTemp()
		if err != nil {
			t.Fatalf("compactToTemp: %v", err)
		}
		t.Cleanup(func() {
			_ = os.Remove(tmpPath)
			_ = os.Remove(tmpPath + walFileSuffix)
		})
		size, err := vacuumImageSize(tmpPath)
		if err != nil {
			t.Fatalf("image size: %v", err)
		}
		if size == 0 {
			t.Fatal("seed guard: compacted image is empty")
		}
		return db, tmpPath, size
	}
	stageCopy := func(t *testing.T, db *DB, tmpF *os.File, size int64) {
		t.Helper()
		buf := make([]byte, 1<<20)
		var off int64
		for off < size {
			n := min(int64(len(buf)), size-off)
			if _, err := tmpF.ReadAt(buf[:n], off); err != nil {
				t.Fatalf("stage read: %v", err)
			}
			if _, err := db.ops.writeAt(buf[:n], off); err != nil {
				t.Fatalf("stage write: %v", err)
			}
			off += n
		}
	}
	t.Run("clean-copy-verifies", func(t *testing.T) {
		db, tmpPath, size := setup(t)
		tmpF, err := os.Open(tmpPath)
		if err != nil {
			t.Fatalf("open tmp: %v", err)
		}
		defer func() { _ = tmpF.Close() }()
		stageCopy(t, db, tmpF, size)
		if err := vacuumVerifyCopiedBytes(db, tmpPath, size); err != nil {
			t.Fatalf("verify clean copy: %v", err)
		}
	})
	t.Run("short-image-fails-closed", func(t *testing.T) {
		// Stage the full copy, then claim a bigger image: the re-read
		// hits EOF on the backup. Deterministic short detection — a
		// short-staged tail could coincide byte-wise (zero-grown
		// regions), but a past-EOF re-read cannot.
		db, tmpPath, size := setup(t)
		tmpF, err := os.Open(tmpPath)
		if err != nil {
			t.Fatalf("open tmp: %v", err)
		}
		defer func() { _ = tmpF.Close() }()
		stageCopy(t, db, tmpF, size)
		err = vacuumVerifyCopiedBytes(db, tmpPath, size+4096)
		if err == nil {
			t.Fatal("verify short image = nil, want error")
		}
		if !bytes.Contains([]byte(err.Error()), []byte("read backup")) {
			t.Fatalf("err = %q, want backup short-read failure", err.Error())
		}
	})
	t.Run("torn-copy-fails-closed", func(t *testing.T) {
		db, tmpPath, size := setup(t)
		tmpF, err := os.Open(tmpPath)
		if err != nil {
			t.Fatalf("open tmp: %v", err)
		}
		defer func() { _ = tmpF.Close() }()
		stageCopy(t, db, tmpF, size)
		if _, err := db.ops.writeAt([]byte{0xFF}, 10); err != nil {
			t.Fatalf("torn write: %v", err)
		}
		err = vacuumVerifyCopiedBytes(db, tmpPath, size)
		if err == nil {
			t.Fatal("verify torn copy = nil, want mismatch error")
		}
		if !bytes.Contains([]byte(err.Error()), []byte("mismatch")) {
			t.Fatalf("err = %q, want mismatch", err.Error())
		}
	})
	t.Run("empty-size-refused", func(t *testing.T) {
		db, tmpPath, _ := setup(t)
		if err := vacuumVerifyCopiedBytes(db, tmpPath, 0); err == nil {
			t.Fatal("verify size 0 = nil, want refusal")
		}
	})
}

func collectAll(bucket *Bucket) []KV {
	var out []KV
	for kv := range bucket.All() {
		out = append(out, kv)
	}
	return out
}

func TestE2Iterators(t *testing.T) {
	setup := func(t *testing.T) *DB {
		db := openE2TestDB(t)
		keys := []string{"a", "ab", "abc", "b", "c"}
		if err := db.Update(func(tx *Tx) error {
			bkt := tx.Bucket([]byte("e2data"))
			for _, k := range keys {
				if err := bkt.Put([]byte(k), []byte("v-"+k)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("setup: %v", err)
		}
		return db
	}

	t.Run("All-equals-ForEach", func(t *testing.T) {
		db := setup(t)
		if err := db.View(func(tx *Tx) error {
			bkt := tx.Bucket([]byte("e2data"))
			var want [][2]string
			if err := bkt.ForEach(func(k, v []byte) error {
				want = append(want, [2]string{string(k), string(v)})
				return nil
			}); err != nil {
				return err
			}
			if len(want) == 0 {
				t.Fatal("seed empty: ForEach found nothing")
			}
			var got [][2]string
			for kv := range bkt.All() {
				got = append(got, [2]string{string(kv.K), string(kv.V)})
			}
			if len(got) != len(want) {
				t.Fatalf("All=%d entries, ForEach=%d", len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("entry %d: All=%v ForEach=%v", i, got[i], want[i])
				}
			}
			// Segundo rango: cursor fresco por iteración.
			if again := collectAll(bkt); len(again) != len(want) {
				t.Fatalf("second range=%d entries, want %d", len(again), len(want))
			}
			// Rango parcial: break temprano y re-iterar completo.
			var first KV
			for kv := range bkt.All() {
				first = kv
				break
			}
			if string(first.K) != "a" {
				t.Fatalf("first = %q, want %q", first.K, "a")
			}
			if again := collectAll(bkt); len(again) != len(want) {
				t.Fatalf("after break range=%d, want %d", len(again), len(want))
			}
			return nil
		}); err != nil {
			t.Fatalf("view: %v", err)
		}
	})

	t.Run("SeekPrefix", func(t *testing.T) {
		db := setup(t)
		cases := []struct {
			name   string
			prefix string
			want   []string
		}{
			{" narrow", "ab", []string{"ab", "abc"}},
			{"single", "b", []string{"b"}},
			{"empty-prefix-is-all", "", []string{"a", "ab", "abc", "b", "c"}},
			{"no-match", "zzz", nil},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if err := db.View(func(tx *Tx) error {
					bkt := tx.Bucket([]byte("e2data"))
					var got []string
					for kv := range bkt.SeekPrefix([]byte(tc.prefix)) {
						got = append(got, string(kv.K))
						if !bytes.HasPrefix(kv.K, []byte(tc.prefix)) {
							t.Fatalf("key %q lacks prefix %q", kv.K, tc.prefix)
						}
					}
					if len(tc.want) == 0 && len(got) != 0 {
						t.Fatalf("got %v, want empty", got)
					}
					sort.Strings(got)
					want := append([]string(nil), tc.want...)
					sort.Strings(want)
					if fmt.Sprintf("%v", got) != fmt.Sprintf("%v", want) {
						t.Fatalf("got %v, want %v", got, want)
					}
					if len(tc.want) > 0 && len(got) == 0 {
						t.Fatal("seed guard: expected non-empty range")
					}
					return nil
				}); err != nil {
					t.Fatalf("view: %v", err)
				}
			})
		}
	})
}

func TestE2Error(t *testing.T) {
	t.Run("As-unwraps-fields-and-sentinel", func(t *testing.T) {
		inner := berrors.ErrBucketNotFound
		err := WrapE2("ftsearch", []byte("docs"), []byte("k1"), inner)
		var target *E2Error
		if !errors.As(err, &target) {
			t.Fatalf("errors.As failed for %v", err)
		}
		if target.Op != "ftsearch" || !bytes.Equal(target.Bucket, []byte("docs")) ||
			!bytes.Equal(target.Key, []byte("k1")) {
			t.Fatalf("fields = %+v", target)
		}
		if !errors.Is(err, inner) {
			t.Fatalf("errors.Is(%v, bucket-not-found) = false", err)
		}
		if !bytes.Contains([]byte(err.Error()), []byte("ftsearch")) {
			t.Fatalf("Error() %q lacks op", err.Error())
		}
	})
	t.Run("WrapE2-nil-passthrough", func(t *testing.T) {
		if err := WrapE2("op", nil, nil, nil); err != nil {
			t.Fatalf("WrapE2(nil) = %v, want nil", err)
		}
	})
	t.Run("percent-w-preserved-through-chain", func(t *testing.T) {
		base := berrors.ErrCASConflict
		err := fmt.Errorf("outer: %w", WrapE2("casmerge", []byte("b"), []byte("k"), base))
		var target *E2Error
		if !errors.As(err, &target) {
			t.Fatalf("errors.As through %%w chain failed: %v", err)
		}
		if !errors.Is(err, base) {
			t.Fatalf("errors.Is through chain = false: %v", err)
		}
	})
}

func TestE2PutMany(t *testing.T) {
	t.Run("bulk-put", func(t *testing.T) {
		db := openE2TestDB(t)
		err := db.Update(func(tx *Tx) error {
			return tx.PutMany([]byte("e2data"),
				map[string]string{"m1a": "1", "m1b": "2"},
				map[string]string{"m2a": "3"},
			)
		})
		if err != nil {
			t.Fatalf("PutMany: %v", err)
		}
		for k, want := range map[string]string{"m1a": "1", "m1b": "2", "m2a": "3"} {
			if got := e2Get(t, db, k); !bytes.Equal(got, []byte(want)) {
				t.Fatalf("%s = %q, want %q", k, got, want)
			}
		}
	})
	t.Run("missing-bucket-fail-closed", func(t *testing.T) {
		db := openE2TestDB(t)
		err := db.Update(func(tx *Tx) error {
			return tx.PutMany([]byte("nope"), map[string]string{"k": "v"})
		})
		if !errors.Is(err, berrors.ErrBucketNotFound) {
			t.Fatalf("err = %v, want bucket-not-found", err)
		}
	})
	t.Run("empty-maps-noop", func(t *testing.T) {
		db := openE2TestDB(t)
		if err := db.Update(func(tx *Tx) error {
			return tx.PutMany([]byte("e2data"))
		}); err != nil {
			t.Fatalf("PutMany() = %v, want nil", err)
		}
	})
}

func TestE2UpdateCASMerge(t *testing.T) {
	inc := func(base, cur []byte) ([]byte, error) {
		n := 0
		if len(cur) > 0 {
			if _, err := fmt.Sscanf(string(cur), "%d", &n); err != nil {
				return nil, err
			}
		}
		return []byte(fmt.Sprintf("%d", n+1)), nil
	}
	t.Run("converges-under-contention", func(t *testing.T) {
		db := openE2TestDB(t)
		if err := db.Update(func(tx *Tx) error {
			return tx.Bucket([]byte("e2data")).Put([]byte("ctr"), []byte("0"))
		}); err != nil {
			t.Fatalf("seed: %v", err)
		}
		const writers = 8
		const perWriter = 25
		var wg sync.WaitGroup
		errCh := make(chan error, writers)
		for i := 0; i < writers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < perWriter; j++ {
					if err := db.UpdateCASMerge([]byte("e2data"), []byte("ctr"), inc, 100); err != nil {
						errCh <- err
						return
					}
				}
			}()
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("merge: %v", err)
		}
		want := fmt.Sprintf("%d", writers*perWriter)
		if got := e2Get(t, db, "ctr"); !bytes.Equal(got, []byte(want)) {
			t.Fatalf("ctr = %q, want %q", got, want)
		}
	})
	t.Run("merge-error-aborts-without-retry", func(t *testing.T) {
		db := openE2TestDB(t)
		sentinel := errors.New("merge boom")
		calls := 0
		err := db.UpdateCASMerge([]byte("e2data"), []byte("k"), func(base, cur []byte) ([]byte, error) {
			calls++
			return nil, sentinel
		}, 5)
		if !errors.Is(err, sentinel) {
			t.Fatalf("err = %v, want sentinel", err)
		}
		if calls != 1 {
			t.Fatalf("calls = %d, want 1 (no retry on merge error)", calls)
		}
		if got := e2Get(t, db, "k"); len(got) != 0 {
			t.Fatalf("aborted merge wrote %q", got)
		}
	})
	t.Run("tx-variant-applies-inline", func(t *testing.T) {
		db := openE2TestDB(t)
		err := db.Update(func(tx *Tx) error {
			if err := tx.Bucket([]byte("e2data")).Put([]byte("k"), []byte("base")); err != nil {
				return err
			}
			return tx.UpdateCASMerge([]byte("e2data"), []byte("k"), []byte("base"),
				func(base, cur []byte) ([]byte, error) {
					if !bytes.Equal(base, []byte("base")) || !bytes.Equal(cur, []byte("base")) {
						return nil, fmt.Errorf("base=%q cur=%q", base, cur)
					}
					return []byte("merged"), nil
				})
		})
		if err != nil {
			t.Fatalf("tx merge: %v", err)
		}
		if got := e2Get(t, db, "k"); !bytes.Equal(got, []byte("merged")) {
			t.Fatalf("k = %q, want merged", got)
		}
	})
	t.Run("tx-variant-missing-bucket", func(t *testing.T) {
		db := openE2TestDB(t)
		err := db.Update(func(tx *Tx) error {
			return tx.UpdateCASMerge([]byte("nope"), []byte("k"), nil,
				func(base, cur []byte) ([]byte, error) { return []byte("x"), nil })
		})
		if !errors.Is(err, berrors.ErrBucketNotFound) {
			t.Fatalf("err = %v, want bucket-not-found", err)
		}
	})
}

func TestE2PutAndIndex(t *testing.T) {
	t.Run("atomic-put-plus-index", func(t *testing.T) {
		db := openE2TestDB(t)
		if err := db.Update(func(tx *Tx) error {
			return tx.CreateFTSIndex([]byte("docs"))
		}); err != nil {
			t.Fatalf("create index: %v", err)
		}
		err := db.PutAndIndex([]byte("e2data"), []byte("doc1"), []byte("hello world"),
			[]byte("docs"), 1, "hello world")
		if err != nil {
			t.Fatalf("PutAndIndex: %v", err)
		}
		if got := e2Get(t, db, "doc1"); !bytes.Equal(got, []byte("hello world")) {
			t.Fatalf("doc1 = %q", got)
		}
		res, err := db.FTSSearch([]byte("docs"), "hello")
		if err != nil {
			t.Fatalf("search: %v", err)
		}
		if len(res) != 1 || res[0].RowID != 1 {
			t.Fatalf("search = %+v, want single rowid=1", res)
		}
	})
	t.Run("index-failure-rolls-back-put", func(t *testing.T) {
		db := openE2TestDB(t)
		err := db.PutAndIndex([]byte("e2data"), []byte("ghost"), []byte("v"),
			[]byte("missing-index"), 9, "v")
		if !errors.Is(err, berrors.ErrBucketNotFound) {
			t.Fatalf("err = %v, want bucket-not-found", err)
		}
		if got := e2Get(t, db, "ghost"); len(got) != 0 {
			t.Fatalf("failed PutAndIndex left key: %q", got)
		}
	})
}

func TestE2FTSSearchQ(t *testing.T) {
	setup := func(t *testing.T) *DB {
		db := openE2TestDB(t)
		if err := db.Update(func(tx *Tx) error {
			if err := tx.CreateFTSIndex([]byte("docs")); err != nil {
				return err
			}
			index := []struct {
				id   uint64
				text string
			}{
				{1, "the quick brown fox"},
				{2, "quick brown dog"},
				{3, "lazy dog sleeps"},
				{4, "quick fox jumps"},
			}
			for _, d := range index {
				if err := tx.FTSIndex([]byte("docs"), d.id, d.text); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("setup: %v", err)
		}
		return db
	}
	rowIDs := func(res []FTSResult) []uint64 {
		var out []uint64
		for _, r := range res {
			out = append(out, r.RowID)
		}
		return out
	}

	t.Run("Any-matches-FTSSearch", func(t *testing.T) {
		db := setup(t)
		var viaQ, viaLegacy []FTSResult
		if err := db.View(func(tx *Tx) error {
			var err error
			viaQ, err = tx.FTSSearchQ([]byte("docs"), FTSQuery{Any: []string{"quick"}})
			if err != nil {
				return err
			}
			viaLegacy, err = tx.FTSSearch([]byte("docs"), "quick")
			return err
		}); err != nil {
			t.Fatalf("view: %v", err)
		}
		if fmt.Sprintf("%v", rowIDs(viaQ)) != fmt.Sprintf("%v", rowIDs(viaLegacy)) {
			t.Fatalf("Q=%v legacy=%v, want equal", rowIDs(viaQ), rowIDs(viaLegacy))
		}
		if len(viaQ) == 0 {
			t.Fatal("seed guard: expected matches for 'quick'")
		}
	})

	t.Run("All-intersection", func(t *testing.T) {
		db := setup(t)
		var res []FTSResult
		if err := db.View(func(tx *Tx) error {
			var err error
			res, err = tx.FTSSearchQ([]byte("docs"), FTSQuery{All: []string{"quick", "fox"}})
			return err
		}); err != nil {
			t.Fatalf("view: %v", err)
		}
		// Doc 4 (3 tokens) puntúa sobre doc 1 (4 tokens) a igual tf:
		// orden score-desc/rowid-asc según spec S5.
		if fmt.Sprintf("%v", rowIDs(res)) != "[4 1]" {
			t.Fatalf("got %v, want [4 1]", rowIDs(res))
		}
		if len(res) == 2 && res[0].Score < res[1].Score {
			t.Fatalf("scores not desc: %+v", res)
		}
	})

	t.Run("Not-exclusion", func(t *testing.T) {
		db := setup(t)
		var res []FTSResult
		if err := db.View(func(tx *Tx) error {
			var err error
			res, err = tx.FTSSearchQ([]byte("docs"),
				FTSQuery{Any: []string{"quick"}, Not: []string{"fox"}})
			return err
		}); err != nil {
			t.Fatalf("view: %v", err)
		}
		if fmt.Sprintf("%v", rowIDs(res)) != "[2]" {
			t.Fatalf("got %v, want [2]", rowIDs(res))
		}
	})

	t.Run("Limit-Offset", func(t *testing.T) {
		db := setup(t)
		var full, paged, tail []FTSResult
		if err := db.View(func(tx *Tx) error {
			var err error
			full, err = tx.FTSSearchQ([]byte("docs"), FTSQuery{Any: []string{"quick"}})
			if err != nil {
				return err
			}
			paged, err = tx.FTSSearchQ([]byte("docs"), FTSQuery{Any: []string{"quick"}, Limit: 2, Offset: 1})
			if err != nil {
				return err
			}
			tail, err = tx.FTSSearchQ([]byte("docs"), FTSQuery{Any: []string{"quick"}, Offset: 99})
			return err
		}); err != nil {
			t.Fatalf("view: %v", err)
		}
		if len(full) < 3 {
			t.Fatalf("seed guard: full=%v", rowIDs(full))
		}
		want := rowIDs(full)[1:3]
		if fmt.Sprintf("%v", rowIDs(paged)) != fmt.Sprintf("%v", want) {
			t.Fatalf("paged=%v want=%v (full=%v)", rowIDs(paged), want, rowIDs(full))
		}
		if len(tail) != 0 {
			t.Fatalf("tail=%v want empty", rowIDs(tail))
		}
	})

	t.Run("builder-fluent", func(t *testing.T) {
		db := setup(t)
		q := FQ().Any("quick").All("brown").Not("dog").Limit(10).Offset(0).Build()
		if fmt.Sprintf("%v", q.Any) != "[quick]" || fmt.Sprintf("%v", q.All) != "[brown]" ||
			fmt.Sprintf("%v", q.Not) != "[dog]" || q.Limit != 10 || q.Offset != 0 {
			t.Fatalf("builder = %+v", q)
		}
		var res []FTSResult
		if err := db.View(func(tx *Tx) error {
			var err error
			res, err = tx.FTSSearchQ([]byte("docs"), q)
			return err
		}); err != nil {
			t.Fatalf("view: %v", err)
		}
		if fmt.Sprintf("%v", rowIDs(res)) != "[1]" {
			t.Fatalf("got %v, want [1]", rowIDs(res))
		}
	})

	t.Run("empty-query-empty-result", func(t *testing.T) {
		db := setup(t)
		if err := db.View(func(tx *Tx) error {
			res, err := tx.FTSSearchQ([]byte("docs"), FTSQuery{})
			if err != nil {
				return err
			}
			if len(res) != 0 {
				t.Fatalf("got %v, want empty", rowIDs(res))
			}
			return nil
		}); err != nil {
			t.Fatalf("view: %v", err)
		}
	})
}

// TestE2CopyImageBytesCtxAbort pins R3-002 (Unidad E-a): a cancelled ctx
// aborts the copy before the first byte with the ctx error. Cancel-safe:
// once copying starts the ctx is ignored (see
// cancel-during-copy-completes-without-tear); these unit tests pin the
// abort side of that contract at the copy seam, directly on
// e2CopyImageBytes (no locks, no remap).
func TestE2CopyImageBytesCtxAbort(t *testing.T) {
	t.Run("cancelled-aborts-before-first-byte", func(t *testing.T) {
		db := openE2TestDB(t)
		if err := db.Update(func(tx *Tx) error {
			return tx.Bucket([]byte("e2data")).Put([]byte("k"), []byte("v"))
		}); err != nil {
			t.Fatalf("seed: %v", err)
		}
		tmpPath, _, err := db.compactToTemp()
		if err != nil {
			t.Fatalf("compactToTemp: %v", err)
		}
		t.Cleanup(func() {
			_ = os.Remove(tmpPath)
			_ = os.Remove(tmpPath + walFileSuffix)
		})
		size, err := vacuumImageSize(tmpPath)
		if err != nil {
			t.Fatalf("image size: %v", err)
		}
		if size == 0 {
			t.Fatal("seed guard: compacted image is empty")
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err = db.e2CopyImageBytes(ctx, tmpPath, size, func(done, total uint64) {
			t.Error("progress called on aborted copy")
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if got := e2Get(t, db, "k"); !bytes.Equal(got, []byte("v")) {
			t.Fatalf("aborted copy touched live data: k = %q", got)
		}
	})

	t.Run("cancelled-empty-image-aborts", func(t *testing.T) {
		// Throwaway DB without fatal-on-close cleanup: the pre-E-a code
		// truncates the live file even for an empty image (the off==0
		// check lives inside the loop and never runs), so the handle is
		// closed best-effort here instead.
		dir := t.TempDir()
		db, err := Open(dir+"/empty-abort.db", 0o600, nil)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() { _ = db.Close() }()
		emptyPath := dir + "/empty.img"
		if err := os.WriteFile(emptyPath, nil, 0o600); err != nil {
			t.Fatalf("write empty image: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := db.e2CopyImageBytes(ctx, emptyPath, 0, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})
}

// TestE2VacuumImageByteIdentity guards the E-a shared copy core: the
// context variant must emit byte-identical output to the plain vacuum
// path on identical input, with data intact and final progress
// done==total. It passes before and after the dehydration (PRESERVE
// guard, no RED claimed). The >1MiB value forces the multi-chunk span of
// the 1MiB copy loop.
func TestE2VacuumImageByteIdentity(t *testing.T) {
	seed := func(t *testing.T, path string) *DB {
		t.Helper()
		db, err := Open(path, 0o600, nil)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		t.Cleanup(func() {
			if err := db.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
		})
		if err := db.Update(func(tx *Tx) error {
			bkt, err := tx.CreateBucketIfNotExists([]byte("e2data"))
			if err != nil {
				return err
			}
			for i := 0; i < 20; i++ {
				if err := bkt.Put([]byte(fmt.Sprintf("k%02d", i)), []byte(fmt.Sprintf("v%02d", i))); err != nil {
					return err
				}
			}
			big := bytes.Repeat([]byte("0123456789abcdef"), 160000) // 2.56MiB, multi-chunk
			return bkt.Put([]byte("big"), big)
		}); err != nil {
			t.Fatalf("seed: %v", err)
		}
		return db
	}
	dir := t.TempDir()
	dbPlain := seed(t, dir+"/plain.db")
	dbCtx := seed(t, dir+"/ctx.db")

	if err := dbPlain.VacuumInPlace(false); err != nil {
		t.Fatalf("vacuum: %v", err)
	}
	var calls int
	var lastDone, lastTotal uint64
	if err := dbCtx.VacuumInPlaceContext(context.Background(), false, func(done, total uint64) {
		calls++
		lastDone, lastTotal = done, total
	}); err != nil {
		t.Fatalf("vacuum ctx: %v", err)
	}
	if calls < 2 {
		t.Fatalf("progress calls = %d, want >=2 (multi-chunk copy)", calls)
	}
	if lastDone != lastTotal || lastTotal == 0 {
		t.Fatalf("last progress done=%d total=%d, want done==total>0", lastDone, lastTotal)
	}

	readAll := func(t *testing.T, db *DB) map[string]string {
		t.Helper()
		out := make(map[string]string)
		if err := db.View(func(tx *Tx) error {
			return tx.Bucket([]byte("e2data")).ForEach(func(k, v []byte) error {
				out[string(k)] = string(v)
				return nil
			})
		}); err != nil {
			t.Fatalf("view: %v", err)
		}
		return out
	}
	gotPlain, gotCtx := readAll(t, dbPlain), readAll(t, dbCtx)
	if len(gotPlain) != 21 || len(gotCtx) != 21 {
		t.Fatalf("keys plain=%d ctx=%d, want 21 each", len(gotPlain), len(gotCtx))
	}
	for k, v := range gotPlain {
		if gotCtx[k] != v {
			t.Fatalf("key %q differs between vacuum paths", k)
		}
	}

	// Close before comparing files (Close is idempotent; the seed
	// cleanups re-close safely). WAL is reset by both vacuum paths, so
	// only the main images are compared.
	if err := dbPlain.Close(); err != nil {
		t.Fatalf("close plain: %v", err)
	}
	if err := dbCtx.Close(); err != nil {
		t.Fatalf("close ctx: %v", err)
	}
	plainBytes, err := os.ReadFile(dir + "/plain.db")
	if err != nil {
		t.Fatalf("read plain image: %v", err)
	}
	ctxBytes, err := os.ReadFile(dir + "/ctx.db")
	if err != nil {
		t.Fatalf("read ctx image: %v", err)
	}
	if !bytes.Equal(plainBytes, ctxBytes) {
		t.Fatalf("vacuum images differ: plain=%d bytes ctx=%d bytes", len(plainBytes), len(ctxBytes))
	}
}

// TestE2BatchContextMidFnCancel pins R3-001 (Unidad E-b): BatchContext must
// observe a ctx cancelled mid-flight, not just the pre-enqueue ctx.Err
// check — mirroring UpdateContext/ViewContext, the ctx error prevails over
// a nil fn result. fn cancels its own ctx (so both errCh and ctx.Done may
// be ready at select time) and returns nil; the assert pins context.Canceled
// for every iteration, closing the both-ready scheduling race where the old
// code could return nil. The 25-iteration loop defeats select's random
// choice among ready cases.
func TestE2BatchContextMidFnCancel(t *testing.T) {
	db := openE2TestDB(t)
	for i := 0; i < 25; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		err := db.BatchContext(ctx, func(tx *Tx) error {
			cancel()
			return nil
		})
		cancel()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("iter %d: err = %v, want context.Canceled (mid-flight cancel unobserved)", i, err)
		}
	}
}

// openE2FTSTestDB abre una base temporal con el índice FTS "docs" de 4
// documentos (el mismo seed que TestE2FTSSearchQ) para los pins de borde.
func openE2FTSTestDB(t *testing.T) *DB {
	t.Helper()
	db := openE2TestDB(t)
	if err := db.Update(func(tx *Tx) error {
		if err := tx.CreateFTSIndex([]byte("docs")); err != nil {
			return err
		}
		index := []struct {
			id   uint64
			text string
		}{
			{1, "the quick brown fox"},
			{2, "quick brown dog"},
			{3, "lazy dog sleeps"},
			{4, "quick fox jumps"},
		}
		for _, d := range index {
			if err := tx.FTSIndex([]byte("docs"), d.id, d.text); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("setup: %v", err)
	}
	return db
}

// TestE2FTSSearchQBoundaries pins R3-003 (Unidad E-b): FTSSearchQ boundary
// inputs must return empty results with nil error — never silent wrong docs
// and never an error on the documented Limit/Offset edges (Limit <= 0 = no
// limit, Offset < 0 = 0, Offset beyond total = empty).
func TestE2FTSSearchQBoundaries(t *testing.T) {
	rowIDs := func(res []FTSResult) []uint64 {
		var out []uint64
		for _, r := range res {
			out = append(out, r.RowID)
		}
		return out
	}
	query := func(t *testing.T, db *DB, q FTSQuery) []FTSResult {
		t.Helper()
		var res []FTSResult
		if err := db.View(func(tx *Tx) error {
			var err error
			res, err = tx.FTSSearchQ([]byte("docs"), q)
			return err
		}); err != nil {
			t.Fatalf("view: %v", err)
		}
		return res
	}

	t.Run("Not-only-empty", func(t *testing.T) {
		db := openE2FTSTestDB(t)
		if res := query(t, db, FTSQuery{Not: []string{"quick"}}); len(res) != 0 {
			t.Fatalf("got %v, want empty", rowIDs(res))
		}
	})

	t.Run("punctuation-only-Any-empty", func(t *testing.T) {
		db := openE2FTSTestDB(t)
		if res := query(t, db, FTSQuery{Any: []string{"!!! ...", "   "}}); len(res) != 0 {
			t.Fatalf("got %v, want empty", rowIDs(res))
		}
	})

	t.Run("unknown-term-empty", func(t *testing.T) {
		db := openE2FTSTestDB(t)
		if res := query(t, db, FTSQuery{Any: []string{"zzz-no-such-term"}}); len(res) != 0 {
			t.Fatalf("got %v, want empty", rowIDs(res))
		}
	})

	t.Run("All-with-unknown-term-empty", func(t *testing.T) {
		db := openE2FTSTestDB(t)
		if res := query(t, db, FTSQuery{All: []string{"quick", "zzz-no-such-term"}}); len(res) != 0 {
			t.Fatalf("got %v, want empty", rowIDs(res))
		}
	})

	t.Run("Limit-zero-and-negative-mean-all", func(t *testing.T) {
		db := openE2FTSTestDB(t)
		full := query(t, db, FTSQuery{Any: []string{"quick"}})
		if len(full) < 3 {
			t.Fatalf("seed guard: full=%v", rowIDs(full))
		}
		for _, lim := range []int{0, -5} {
			got := query(t, db, FTSQuery{Any: []string{"quick"}, Limit: lim})
			if fmt.Sprintf("%v", rowIDs(got)) != fmt.Sprintf("%v", rowIDs(full)) {
				t.Fatalf("Limit=%d: got %v, want %v", lim, rowIDs(got), rowIDs(full))
			}
		}
	})

	t.Run("Limit-head-exact-beyond", func(t *testing.T) {
		db := openE2FTSTestDB(t)
		full := query(t, db, FTSQuery{Any: []string{"quick"}})
		if len(full) < 3 {
			t.Fatalf("seed guard: full=%v", rowIDs(full))
		}
		if got := query(t, db, FTSQuery{Any: []string{"quick"}, Limit: 1}); fmt.Sprintf("%v", rowIDs(got)) != fmt.Sprintf("%v", rowIDs(full)[:1]) {
			t.Fatalf("Limit=1: got %v, want %v", rowIDs(got), rowIDs(full)[:1])
		}
		for _, lim := range []int{len(full), len(full) + 100} {
			got := query(t, db, FTSQuery{Any: []string{"quick"}, Limit: lim})
			if fmt.Sprintf("%v", rowIDs(got)) != fmt.Sprintf("%v", rowIDs(full)) {
				t.Fatalf("Limit=%d: got %v, want %v", lim, rowIDs(got), rowIDs(full))
			}
		}
	})

	t.Run("Offset-negative-is-zero", func(t *testing.T) {
		db := openE2FTSTestDB(t)
		zero := query(t, db, FTSQuery{Any: []string{"quick"}, Offset: 0})
		neg := query(t, db, FTSQuery{Any: []string{"quick"}, Offset: -3})
		if fmt.Sprintf("%v", rowIDs(neg)) != fmt.Sprintf("%v", rowIDs(zero)) {
			t.Fatalf("Offset=-3: got %v, want %v", rowIDs(neg), rowIDs(zero))
		}
	})

	t.Run("Offset-at-and-beyond-len-empty", func(t *testing.T) {
		db := openE2FTSTestDB(t)
		full := query(t, db, FTSQuery{Any: []string{"quick"}})
		if len(full) < 3 {
			t.Fatalf("seed guard: full=%v", rowIDs(full))
		}
		for _, off := range []int{len(full), len(full) + 10} {
			if res := query(t, db, FTSQuery{Any: []string{"quick"}, Offset: off}); len(res) != 0 {
				t.Fatalf("Offset=%d: got %v, want empty", off, rowIDs(res))
			}
		}
	})

	t.Run("Limit-Offset-combined-tail", func(t *testing.T) {
		db := openE2FTSTestDB(t)
		full := query(t, db, FTSQuery{Any: []string{"quick"}})
		if len(full) < 3 {
			t.Fatalf("seed guard: full=%v", rowIDs(full))
		}
		got := query(t, db, FTSQuery{Any: []string{"quick"}, Limit: 10, Offset: len(full) - 1})
		want := rowIDs(full)[len(full)-1:]
		if fmt.Sprintf("%v", rowIDs(got)) != fmt.Sprintf("%v", want) {
			t.Fatalf("got %v, want %v (full=%v)", rowIDs(got), want, rowIDs(full))
		}
	})

	t.Run("missing-index-fail-closed", func(t *testing.T) {
		db := openE2FTSTestDB(t)
		if err := db.View(func(tx *Tx) error {
			_, err := tx.FTSSearchQ([]byte("no-such-index"), FTSQuery{Any: []string{"quick"}})
			if !errors.Is(err, berrors.ErrBucketNotFound) {
				t.Fatalf("err = %v, want bucket-not-found", err)
			}
			return nil
		}); err != nil {
			t.Fatalf("view: %v", err)
		}
	})

	t.Run("empty-index-empty", func(t *testing.T) {
		db := openE2TestDB(t)
		if err := db.Update(func(tx *Tx) error {
			return tx.CreateFTSIndex([]byte("empty"))
		}); err != nil {
			t.Fatalf("create index: %v", err)
		}
		if err := db.View(func(tx *Tx) error {
			res, err := tx.FTSSearchQ([]byte("empty"), FTSQuery{Any: []string{"quick"}})
			if err != nil {
				return err
			}
			if len(res) != 0 {
				t.Fatalf("got %v, want empty", rowIDs(res))
			}
			return nil
		}); err != nil {
			t.Fatalf("view: %v", err)
		}
	})
}

func TestE2FTSSpanishInherits(t *testing.T) {
	// Choke point unico: ftsTokenize alimenta FTSIndex/FTSSearch y FTSSearchQ
	// (e2.go ftsTokenizeAll delega en ftsTokenize); FTSSearchQ ademas replica
	// el fail-closed de version de fts.go (mismatch → ErrNeedsReindex), por lo
	// que el query path si verifica version.
	db := openE2TestDB(t)
	if err := db.Update(func(tx *Tx) error {
		if err := tx.CreateFTSIndex([]byte("docs")); err != nil {
			return err
		}
		if err := tx.FTSIndex([]byte("docs"), 1, "correr"); err != nil {
			return err
		}
		return tx.FTSIndex([]byte("docs"), 2, "canci\u00f3n")
	}); err != nil {
		t.Fatalf("setup: %v", err)
	}
	if err := db.View(func(tx *Tx) error {
		res, err := tx.FTSSearchQ([]byte("docs"), FTSQuery{Any: []string{"corriendo"}})
		if err != nil {
			return err
		}
		if len(res) != 1 || res[0].RowID != 1 {
			t.Fatalf("Any corriendo = %+v, want single rowid=1", res)
		}
		res, err = tx.FTSSearchQ([]byte("docs"), FTSQuery{Any: []string{"cancion"}})
		if err != nil {
			return err
		}
		if len(res) != 1 || res[0].RowID != 2 {
			t.Fatalf("Any cancion = %+v, want single rowid=2", res)
		}
		return nil
	}); err != nil {
		t.Fatalf("view: %v", err)
	}
}

func TestE2FTSSearchQStaleVersionFailClosed(t *testing.T) {
	// Pin fail-closed: FTSSearchQ debe verificar tokenizerVersion igual que
	// FTSIndex/FTSSearch (fts.go). Sin la key → ErrNeedsReindex.
	db := openE2TestDB(t)
	if err := db.Update(func(tx *Tx) error {
		if err := tx.CreateFTSIndex([]byte("docs")); err != nil {
			return err
		}
		return tx.FTSIndex([]byte("docs"), 1, "hola mundo")
	}); err != nil {
		t.Fatalf("setup: %v", err)
	}
	if err := db.Update(func(tx *Tx) error {
		cfg := tx.Bucket([]byte("_fts_docs_cfg"))
		if cfg == nil {
			return errors.New("missing cfg")
		}
		return cfg.Delete([]byte("tokenizerVersion"))
	}); err != nil {
		t.Fatalf("delete version key: %v", err)
	}
	if err := db.View(func(tx *Tx) error {
		_, err := tx.FTSSearchQ([]byte("docs"), FTSQuery{Any: []string{"hola"}})
		if !errors.Is(err, ErrNeedsReindex) {
			t.Fatalf("err = %v, want ErrNeedsReindex", err)
		}
		return nil
	}); err != nil {
		t.Fatalf("view: %v", err)
	}
}

func TestE2FTSSearchQCorruptCfgFailClosed(t *testing.T) {
	// R2-001 pin: corrupt _cfg counter (truncated uvarint 0xFF) must
	// fail-closed with ErrNeedsReindex, not swallow to 0. Version key
	// stays intact to isolate the counter-decode path.
	db := openE2TestDB(t)
	if err := db.Update(func(tx *Tx) error {
		if err := tx.CreateFTSIndex([]byte("docs")); err != nil {
			return err
		}
		return tx.FTSIndex([]byte("docs"), 1, "hola mundo")
	}); err != nil {
		t.Fatalf("setup: %v", err)
	}
	if err := db.Update(func(tx *Tx) error {
		cfg := tx.Bucket([]byte("_fts_docs_cfg"))
		if cfg == nil {
			return errors.New("missing cfg")
		}
		return cfg.Put([]byte("docs"), []byte{0xFF})
	}); err != nil {
		t.Fatalf("corrupt cfg: %v", err)
	}
	if err := db.View(func(tx *Tx) error {
		_, err := tx.FTSSearchQ([]byte("docs"), FTSQuery{Any: []string{"hola"}})
		if !errors.Is(err, ErrNeedsReindex) {
			t.Fatalf("FTSSearchQ corrupt docs: err = %v, want ErrNeedsReindex", err)
		}
		return nil
	}); err != nil {
		t.Fatalf("view: %v", err)
	}
}

func TestVacuumPreflightRefusals(t *testing.T) {
	dir := t.TempDir()
	missing := dir + string(os.PathSeparator) + "nope.tmp"
	if err := vacuumPreflightImage(missing, 100); err == nil {
		t.Fatal("missing image: expected error, got nil")
	}
	empty, err := os.CreateTemp(dir, "empty-*.tmp")
	if err != nil {
		t.Fatal(err)
	}
	emptyPath := empty.Name()
	if err := empty.Close(); err != nil {
		t.Fatal(err)
	}
	if err := vacuumPreflightImage(emptyPath, 0); err == nil {
		t.Fatal("empty image with size 0: expected error, got nil")
	}
	sized, err := os.CreateTemp(dir, "sized-*.tmp")
	if err != nil {
		t.Fatal(err)
	}
	sizedPath := sized.Name()
	if _, err := sized.Write(make([]byte, 64)); err != nil {
		t.Fatal(err)
	}
	if err := sized.Close(); err != nil {
		t.Fatal(err)
	}
	if err := vacuumPreflightImage(sizedPath, 65); err == nil {
		t.Fatal("size mismatch: expected error, got nil")
	}
	if err := vacuumPreflightImage(sizedPath, 64); err != nil {
		t.Fatalf("matching size: expected nil, got %v", err)
	}
	// Preflight only stats: the live database is never touched, so there is
	// no stored-state assertion to make beyond the error contract above.
}
