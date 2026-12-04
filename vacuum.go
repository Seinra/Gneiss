package gneiss

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	berrors "github.com/Seinra/gneiss/errors"
)

// ErrVacuumOpenReaders is returned by VacuumInPlace when the database has
// open read transactions and the caller did not opt in explicitly. Fase (a)
// requires an empty reader window: the file bytes are rewritten under the
// same inode, so a pinned snapshot mapping could read torn pages or fault
// past a truncated EOF. Per-generation isolation ships in fase (b); until
// then, close the readers or pass allowOpenReaders=true (offline opt-in,
// unsafe with actual readers).
var ErrVacuumOpenReaders = errors.New("gneiss: vacuum in-place requires no open read transactions (fase b pendiente)")

// VacuumInPlace rebuilds the database file densely, in place, on its own
// path: it compacts the live content (T2 Compact, unchanged) into a temp
// file in the same directory, verifies it, then rewrites the database file
// bytes with the compacted image and reinstalls the mapping and freelist.
// No format change, no side tables, nothing serialized beyond what Compact
// already writes; the temp file is removed on success.
//
// That is the observable half of "reescribir [2,freelist) al frente": the
// live pages end up packed at the front and the trailing free space is
// truncated away, but via the verified copy path instead of page surgery,
// which keeps the MÁXIMO-risk pointer rewriting out of fase (a).
//
// Concurrency: the writer lock is held throughout (no concurrent writer can
// change the image mid-copy). The meta lock is held across the byte swap and
// remap so no new reader can sample a torn mapping. With allowOpenReaders
// false (default) the swap is refused while any read transaction is open,
// checked both before the copy (fail fast) and authoritatively under the
// meta lock (a reader may open mid-copy). allowOpenReaders=true skips both
// checks: only use it with a guaranteed-empty window (e.g. offline tooling),
// as isolation against actually-open readers is fase (b) work.
//
// Crash note: the byte swap is not atomic; back the file up first for
// irreplaceable data. On swap or post-verify failure the temp image is kept
// and its path reported in the error for recovery.
//
// Cancellation: VacuumInPlace takes no context and waits out a held writer
// lock without interruption; route cancellable callers to
// VacuumInPlaceContext, which adds ctx checks and progress. The wait itself
// stays uninterruptible there too: a blocked wait on the writer lock cannot
// be cancelled, only the copy phase honours ctx (documented limit). v1
// behavior is otherwise unchanged.

// vacuumPostSwapFinalize runs the post-swap checks shared by VacuumInPlace
// and VacuumInPlaceContext: clean check, entry-count match, writability
// probe commit, and WAL re-drop (the probe commit makes the WAL redundant
// again). The caller owns removeTmp: any error returned here must keep the
// temp backup (removeTmp=false).
func (db *DB) vacuumPostSwapFinalize(tmpPath string, srcCount uint64) error {
	if err := vacuumCheckClean(db); err != nil {
		return fmt.Errorf("vacuum: post-swap check failed, backup at %s: %w", tmpPath, err)
	}
	if n, err := vacuumCount(db); err != nil {
		return fmt.Errorf("vacuum: post-swap count failed, backup at %s: %w", tmpPath, err)
	} else if n != srcCount {
		return fmt.Errorf("vacuum: post-swap count mismatch src=%d dst=%d, backup at %s",
			srcCount, n, tmpPath)
	}
	if err := db.vacuumProbeWrite(tmpPath); err != nil {
		return err
	}
	// The probe commit is durable in the meta page, so the WAL is redundant
	// again: re-drop it to restore the zero-log post-vacuum invariant pinned
	// by TestVacuumInPlaceCleansTemp / TestE2VacuumWALBoundary.
	if db.wal != nil {
		if err := db.resetWALAfterVacuum(); err != nil {
			return fmt.Errorf("vacuum: post-probe wal reset failed, backup at %s: %w", tmpPath, err)
		}
	}
	return nil
}

func (db *DB) VacuumInPlace(allowOpenReaders bool) error {
	db.rwlock.Lock()
	defer db.rwlock.Unlock()

	if !db.opened {
		return berrors.ErrDatabaseNotOpen
	}
	if db.readOnly {
		return berrors.ErrDatabaseReadOnly
	}
	if db.freelist == nil {
		if err := db.loadFreelist(); err != nil {
			return fmt.Errorf("vacuum: load freelist: %w", err)
		}
	}
	if !allowOpenReaders {
		if n := db.openReadTxCount(); n > 0 {
			return fmt.Errorf("vacuum: %d open read transactions: %w", n, ErrVacuumOpenReaders)
		}
	}

	tmpPath, srcCount, err := db.compactToTemp()
	if err != nil {
		return err
	}
	// The temp image is the recovery backup until the swap verifies: only
	// remove it on paths where the source file was never touched.
	removeTmp := true
	defer func() {
		if removeTmp {
			_ = os.Remove(tmpPath)
			_ = os.Remove(tmpPath + walFileSuffix)
		}
	}()

	// The swap runs under the meta lock (no new reader can sample the
	// mapping mid-rewrite); the post-verify below uses View, so the lock
	// must be released first (View takes it; deferring would deadlock).
	db.metalock.Lock()
	if !allowOpenReaders {
		if n := db.openReadTxCount(); n > 0 {
			db.metalock.Unlock()
			return fmt.Errorf("vacuum: %d open read transactions: %w", n, ErrVacuumOpenReaders)
		}
	}
	swapErr := db.replaceFileWith(tmpPath)
	db.metalock.Unlock()
	if swapErr != nil {
		removeTmp = false
		return swapErr
	}
	if err := db.vacuumPostSwapFinalize(tmpPath, srcCount); err != nil {
		removeTmp = false
		return err
	}
	return nil
}

// compactToTemp copies the live database into a temp file next to the
// database path via Compact, then verifies the copy (clean Check + entry
// count equal to the walked source count) before it may replace the source.
// The caller owns the returned path.
func (db *DB) compactToTemp() (string, uint64, error) {
	tmpF, err := os.CreateTemp(filepath.Dir(db.path), ".gneiss-vacuum-*.tmp")
	if err != nil {
		return "", 0, fmt.Errorf("vacuum: temp file: %w", err)
	}
	tmpPath := tmpF.Name()
	if err := tmpF.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", 0, fmt.Errorf("vacuum: temp file: %w", err)
	}

	tmpDB, err := Open(tmpPath, 0o600, &Options{
		PageSize:     db.pageSize,
		FreelistType: db.FreelistType,
	})
	if err != nil {
		_ = os.Remove(tmpPath)
		return "", 0, fmt.Errorf("vacuum: open temp: %w", err)
	}
	// Close-on-failure; the success path closes explicitly after verify so
	// Close errors are reported instead of swallowed.
	failed := true
	defer func() {
		if failed {
			_ = tmpDB.Close()
			_ = os.Remove(tmpPath)
			_ = os.Remove(tmpPath + walFileSuffix)
		}
	}()

	var srcCount uint64
	if err := Compact(tmpDB, db, 0, func(entries uint64) { srcCount = entries }); err != nil {
		return "", 0, fmt.Errorf("vacuum: compact: %w", err)
	}
	if err := vacuumCheckClean(tmpDB); err != nil {
		return "", 0, fmt.Errorf("vacuum: temp check: %w", err)
	}
	tmpCount, err := vacuumCount(tmpDB)
	if err != nil {
		return "", 0, fmt.Errorf("vacuum: temp count: %w", err)
	}
	if tmpCount != srcCount {
		return "", 0, fmt.Errorf("vacuum: temp count mismatch src=%d tmp=%d", srcCount, tmpCount)
	}
	if err := tmpDB.Close(); err != nil {
		return "", 0, fmt.Errorf("vacuum: close temp: %w", err)
	}
	failed = false
	return tmpPath, srcCount, nil
}

// vacuumProbeBucket is the transient bucket for the post-swap writability
// probe: created, written, deleted and removed in a single commit, so it
// never survives vacuum and never perturbs the entry count pins.
const vacuumProbeBucket = "__gneiss_vacuum_probe"

// vacuumProbeKey is the single sentinel key written and deleted by the probe.
const vacuumProbeKey = "writability"

// vacuumProbeValue is the sentinel value; its content is irrelevant (it is
// deleted in the same commit). Non-empty so a nil-value read can never
// confuse it with a nested bucket.
const vacuumProbeValue = "probe-ok"

// vacuumProbeWrite commits a sentinel put+delete to prove the remapped
// image is writable (REAL COMMIT: the owner chose commit over read-only).
// It runs after the post-swap checks, under the caller's held writer lock:
// beginRWTx (which re-locks the writer and meta locks) would deadlock, so
// this replicates its transaction setup without taking locks — the setup
// runs under the meta lock exactly like beginRWTx, then the lock is
// released before the commit, mirroring a normal Update.
//
// Lock ownership: Commit/Rollback close the probe tx and release the writer
// lock (one release per close). The deferred re-lock restores vacuum's hold
// on every path; the window admits only an already-queued writer, which the
// re-lock waits out — the probe is already durable or fully rolled back, so
// no torn state escapes. Any failure keeps the temp backup and cites its
// path: the mapping may be torn.
func (db *DB) vacuumProbeWrite(tmpPath string) error {
	if db.readOnly {
		return fmt.Errorf("vacuum: probe: %w", berrors.ErrDatabaseReadOnly)
	}
	if db.freelist == nil {
		if err := db.loadFreelist(); err != nil {
			return fmt.Errorf("vacuum: probe load freelist: %w", err)
		}
	}
	db.metalock.Lock()
	if !db.opened {
		db.metalock.Unlock()
		return fmt.Errorf("vacuum: probe: %w", berrors.ErrDatabaseNotOpen)
	}
	if db.data == nil {
		db.metalock.Unlock()
		return fmt.Errorf("vacuum: probe: %w", berrors.ErrInvalidMapping)
	}
	tx := &Tx{writable: true}
	tx.init(db)
	db.rwtx = tx
	db.freelist.ReleasePendingPages()
	if db.wal != nil {
		db.wal.MarkSafeUpTo(uint64(db.meta().Txid()))
	}
	db.metalock.Unlock()

	probeErr := func() error {
		defer func() {
			if tx.db != nil {
				_ = tx.Rollback()
			}
			db.rwlock.Lock()
		}()
		probeBucket, err := tx.CreateBucketIfNotExists([]byte(vacuumProbeBucket))
		if err != nil {
			return err
		}
		if err := probeBucket.Put([]byte(vacuumProbeKey), []byte(vacuumProbeValue)); err != nil {
			return err
		}
		if err := probeBucket.Delete([]byte(vacuumProbeKey)); err != nil {
			return err
		}
		if err := tx.DeleteBucket([]byte(vacuumProbeBucket)); err != nil {
			return err
		}
		// gofail: var vacuumProbeFail string
		// return errors.New(vacuumProbeFail)
		return tx.Commit()
	}()
	if probeErr != nil {
		return fmt.Errorf("vacuum: post-swap probe failed, backup at %s: %w", tmpPath, probeErr)
	}
	return nil
}

// replaceFileWith overwrites the database file with the verified image at
// tmpPath, then reinstalls the mapping, freelist, stats and WAL state.
// Callers must hold the writer and meta locks with an empty reader window
// (unless explicitly opted in): no new reader can sample the mapping while
// the bytes change underneath it.
func (db *DB) replaceFileWith(tmpPath string) error {
	size, err := vacuumImageSize(tmpPath)
	if err != nil {
		return err
	}
	if err := vacuumPreflightImage(tmpPath, size); err != nil {
		return err
	}

	// Windows refuses to shrink a file with an open user-mapped section,
	// so the mapping must go down before the truncate and come back after.
	// The caller checked for an empty reader window: nothing is pinned, so
	// this unmaps immediately like the mmap fast path (same as every grow).
	if err := db.munmap(); err != nil {
		return fmt.Errorf("vacuum: unmap: %w", err)
	}
	// Past this point the mapping is down: on any failure below, make a
	// best-effort remap so the handle keeps a valid (if torn) mapping while
	// the error reports the temp backup path for recovery.
	if err := db.copyImageBytes(tmpPath, size); err != nil {
		_ = db.mmap(0)
		return fmt.Errorf("vacuum: copy failed, backup at %s: %w", tmpPath, err)
	}

	// Reinstall the mapping over the rewritten file. mmap takes the mmap
	// lock internally (order metalock -> mmaplock holds).
	if err := db.mmap(0); err != nil {
		return fmt.Errorf("vacuum: remap: %w", err)
	}

	db.rebuildFreelistAfterVacuum()
	if db.wal != nil {
		if err := db.resetWALAfterVacuum(); err != nil {
			return err
		}
	}
	return nil
}

func vacuumImageSize(tmpPath string) (int64, error) {
	fi, err := os.Stat(tmpPath)
	if err != nil {
		return 0, fmt.Errorf("vacuum: stat backup: %w", err)
	}
	return fi.Size(), nil
}

// vacuumPreflightImage stats the verified temp image immediately before
// the mapping goes down: the image must exist with the size measured after
// Compact and must be non-empty — a missing or truncated image must never
// reach the byte swap. Nothing is touched yet, so failures leave the live
// database alone and the temp cleanup stays on the success path.
//
// NOTE (space check): free-space probing needs platform statfs
// (unix.Statfs / windows GetDiskFreeSpaceEx), which cannot live in this
// single-file surface — platform code in this repo lives in bolt_*.go.
// The in-place rewrite targets the same inode and allocates no new blocks,
// so exhaustion mid-copy is not the operative risk; the VerifyAfterCopy
// gate plus the fail-closed copy errors are the real backstop. TOCTOU: the
// image could still change between this check and the copy, which is why
// the verify gate re-reads before Truncate instead of trusting this check.
func vacuumPreflightImage(tmpPath string, size int64) error {
	if size <= 0 {
		return fmt.Errorf("vacuum: preflight refusing empty image, backup at %s", tmpPath)
	}
	fi, err := os.Stat(tmpPath)
	if err != nil {
		return fmt.Errorf("vacuum: preflight stat failed, backup at %s: %w", tmpPath, err)
	}
	if fi.Size() != size {
		return fmt.Errorf("vacuum: preflight size changed %d != %d, backup at %s", fi.Size(), size, tmpPath)
	}
	return nil
}

// vacuumVerifyCopiedBytes re-reads the first size bytes of the live file
// and the backup image and compares them chunk-wise. It runs after the
// copy loop and BEFORE Truncate: a short or torn copy must never shrink
// the live file. Any mismatch, short read or open failure fails closed
// with the backup path cited; the caller keeps the backup.
func vacuumVerifyCopiedBytes(db *DB, tmpPath string, size int64) error {
	// gofail: var vacuumCopyError string
	// return fmt.Errorf("vacuum: verify copied image from %s: %s", tmpPath, vacuumCopyError)
	if size <= 0 {
		return fmt.Errorf("vacuum: verify refusing empty image, backup at %s", tmpPath)
	}
	tmpF, err := os.Open(tmpPath)
	if err != nil {
		return fmt.Errorf("vacuum: verify open backup: %w", err)
	}
	defer func() { _ = tmpF.Close() }()
	liveF, err := os.Open(db.path)
	if err != nil {
		return fmt.Errorf("vacuum: verify open live: %w", err)
	}
	defer func() { _ = liveF.Close() }()

	const chunk = 1 << 20
	tmpBuf := make([]byte, chunk)
	liveBuf := make([]byte, chunk)
	var off int64
	for off < size {
		n := min(int64(len(tmpBuf)), size-off)
		if _, err := tmpF.ReadAt(tmpBuf[:n], off); err != nil {
			return fmt.Errorf("vacuum: verify read backup at offset %d: %w", off, err)
		}
		if _, err := liveF.ReadAt(liveBuf[:n], off); err != nil {
			return fmt.Errorf("vacuum: verify read live at offset %d: %w", off, err)
		}
		if !bytes.Equal(tmpBuf[:n], liveBuf[:n]) {
			return fmt.Errorf("vacuum: verify mismatch at offset %d", off)
		}
		off += n
	}
	return nil
}

// copyImageBytes streams the verified image over the database file,
// re-reads it via the VerifyAfterCopy gate, and only then truncates the
// trailing free space away. Callers must hold the writer and meta locks
// with the mapping down and no new readers possible.
func (db *DB) copyImageBytes(tmpPath string, size int64) error {
	tmpF, err := os.Open(tmpPath)
	if err != nil {
		return fmt.Errorf("vacuum: open backup: %w", err)
	}
	defer func() { _ = tmpF.Close() }()

	const chunk = 1 << 20
	buf := make([]byte, chunk)
	var off int64
	for off < size {
		n, rerr := tmpF.ReadAt(buf[:min(int64(len(buf)), size-off)], off)
		if n > 0 {
			if _, werr := db.ops.writeAt(buf[:n], off); werr != nil {
				return fmt.Errorf("vacuum: copy at offset %d: %w", off, werr)
			}
			off += int64(n)
		}
		if rerr != nil {
			return fmt.Errorf("vacuum: read backup at offset %d: %w", off, rerr)
		}
	}
	if err := vacuumVerifyCopiedBytes(db, tmpPath, size); err != nil {
		return fmt.Errorf("vacuum: copy verify failed, backup at %s: %w", tmpPath, err)
	}
	if err := db.file.Truncate(size); err != nil {
		return fmt.Errorf("vacuum: truncate: %w", err)
	}
	if err := fdatasync(db); err != nil {
		return fmt.Errorf("vacuum: sync: %w", err)
	}
	return nil
}

// rebuildFreelistAfterVacuum loads a fresh freelist from the compacted image.
// Pending entries keyed by pre-vacuum txids are meaningless against the new
// page layout, so the stale maps are dropped, not reused. Runtime-only state
// (batch cursor, reader window) restarts empty, which is always safe.
func (db *DB) rebuildFreelistAfterVacuum() {
	fresh := newFreelist(db.FreelistType)
	fresh.Read(db.page(db.meta().Freelist()))
	if batcher, ok := fresh.(interface{ SetMaxReleaseBatch(int) }); ok {
		batcher.SetMaxReleaseBatch(db.MaxReleaseBatch)
	}
	db.freelist = fresh
	if db.stats != nil {
		freeN, pendingN := fresh.FreeCount(), fresh.PendingCount()
		db.statlock.Lock()
		db.stats.FreePageN = freeN
		db.stats.PendingPageN = pendingN
		db.stats.FreeAlloc = (freeN + pendingN) * db.pageSize
		db.stats.FreelistInuse = fresh.EstimatedWritePageSize()
		db.statlock.Unlock()
	}
}

// resetWALAfterVacuum drops the pre-vacuum commit records from the sidecar.
// Invariant: every record dropped here is already durable in the replaced
// meta, so the whole log is redundant — drop it and re-mark the safe point
// at the new meta txid. Their txids and page images belong to the old
// layout; replaying them over the new image on the next open would corrupt
// it. MarkSafeUpTo never moves backwards, so a stale larger mark may stick;
// that only makes a future explicit checkpoint more aggressive, never less
// safe, because each commit fsyncs its own meta page. Called again after
// the post-swap writability probe: the probe commit is likewise durable in
// the meta page, so the log is redundant again and the zero-log post-vacuum
// state is restored.
func (db *DB) resetWALAfterVacuum() error {
	if err := db.wal.Truncate(^uint64(0)); err != nil {
		return fmt.Errorf("vacuum: reset wal: %w", err)
	}
	db.wal.MarkSafeUpTo(uint64(db.meta().Txid()))
	return nil
}

// openReadTxCount reports how many read transactions are currently open, as
// pinned mapping generations (T4 registry). Each beginTx pins exactly one
// generation until removeTx, so the sum is the authoritative live-reader
// window, independent of stats collection.
func (db *DB) openReadTxCount() int {
	db.mmapGenMu.Lock()
	defer db.mmapGenMu.Unlock()
	n := 0
	for _, c := range db.mmapLive {
		n += c
	}
	return n
}

// vacuumCheckClean drains tx.Check and returns the first finding, if any.
func vacuumCheckClean(db *DB) error {
	return db.View(func(tx *Tx) error {
		for err := range tx.Check() {
			return err
		}
		return nil
	})
}

// vacuumCount counts buckets + keys with the same unit Compact reports.
func vacuumCount(db *DB) (uint64, error) {
	var n uint64
	err := db.View(func(tx *Tx) error {
		return tx.ForEach(func(_ []byte, b *Bucket) error {
			return vacuumCountBucket(b, &n)
		})
	})
	return n, err
}

func vacuumCountBucket(b *Bucket, n *uint64) error {
	*n++
	return b.ForEach(func(k, v []byte) error {
		if v == nil {
			return vacuumCountBucket(b.Bucket(k), n)
		}
		*n++
		return nil
	})
}
