package gneiss

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	berrors "github.com/Seinra/gneiss/v2/errors"
	"github.com/Seinra/gneiss/v2/internal/common"
	fl "github.com/Seinra/gneiss/v2/internal/freelist"
	"github.com/Seinra/gneiss/v2/internal/wal"
)

// The time elapsed between consecutive file locking attempts. 50ms is
// the upstream cadence for the flock retry loops on every flock backend
// (unix/android/aix/solaris/windows): short enough to open promptly once
// the holder releases, long enough not to burn the core on a hot
// EWOULDBLOCK loop. Keep it shared so retry behavior stays uniform.
const flockRetryTimeout = 50 * time.Millisecond

// Freelist backends: hashmap is the only backend. The array backend and the
// FreelistType/FreelistArrayType/FreelistMapType API were removed in
// odd/tasks/gneiss-freelist-drop-array.md (TODO ahrtr step 2 done).
// Rationale: array first-fit degraded on large fragmented DBs; hashmap best-fit
// measured at parity-or-better, so the dual no longer paid for itself.

// DB represents a collection of buckets persisted to a file on disk.
// All data access is performed through transactions which can be obtained through the DB.
// All the functions on DB will return a ErrDatabaseNotOpen if accessed before Open() is called.
type DB struct {
	// When enabled, the database will perform a Check() after every commit.
	// A panic is issued if the database is in an inconsistent state. This
	// flag has a large performance impact so it should only be used for
	// debugging purposes.
	StrictMode bool

	// NoSync skips fsync after every commit. Do not set this flag for
	// normal use.
	//
	// Warning: with NoSync on, every commit that returns nil can still be
	// lost on process kill or power loss. There is no bounded window, no
	// final sync, and no recovery promise for any of them: a reopen only
	// promises the prefix that was already durable before NoSync was on,
	// plus whatever the OS happened to flush. Only use it when you can
	// redo the whole load from scratch after a crash or corruption.
	//
	// If you want speed for one bulk load, keep NoSync off and use the
	// bounded path instead: WithNoSyncWindow or BulkPutNoSync. Those skip
	// fsync only inside one call and then sync the data file, sync the
	// WAL file, and checkpoint before returning nil, so a nil return means
	// a reopen observes everything that call committed.
	//
	// If the package global IgnoreNoSync constant is true, this value is
	// ignored.  See the comment on that constant for more details.
	//
	// THIS IS UNSAFE. PLEASE USE WITH CAUTION.
	NoSync bool

	// When true, skips syncing freelist to disk. This improves the database
	// write performance under normal operation, but requires a full database
	// re-sync during recovery.
	NoFreelistSync bool

	// When true, skips the truncate call when growing the database.
	// Setting this to true is only safe on non-ext3/ext4 systems.
	// Skipping truncation avoids preallocation of hard drive space and
	// bypasses a truncate() and fsync() syscall on remapping.
	//
	// https://github.com/boltdb/bolt/issues/284
	NoGrowSync bool

	// When `true`, Gneiss will always load the free pages when opening the DB.
	// When opening db in write mode, this flag will always automatically
	// set to `true`.
	PreLoadFreelist bool

	// If you want to read the entire database fast, you can set MmapFlag to
	// syscall.MAP_POPULATE on Linux 2.6.23+ for sequential read-ahead.
	MmapFlags int

	// MaxBatchSize is the maximum number of Batch calls grouped into one
	// commit (R5 group-commit knob, S1+S4, opción A WAL-aware). Default
	// value is copied from DefaultMaxBatchSize in Open.
	//
	// A grouped batch runs all its functions in a single Update, so it
	// pays exactly 1 WAL-fsync + 1 meta-fsync when sync is enabled (0
	// when DB.NoSync is set, which governs both files) and appends exactly
	// 1 WAL commit record per group with no format change. Larger values
	// raise throughput; smaller values lower latency.
	//
	// If <=0, disables batching.
	//
	// Do not change concurrently with calls to Batch.
	MaxBatchSize int

	// MaxBatchDelay is the maximum delay before a batch starts (R5
	// group-commit knob, S1+S4, opción A WAL-aware). Default value is
	// copied from DefaultMaxBatchDelay in Open.
	//
	// Together with MaxBatchSize it bounds how long the batch leader
	// waits for followers: the batch never holds the writer lock while
	// waiting, and the metalock/mmaplock order is unchanged.
	//
	// If <=0, effectively disables batching.
	//
	// Do not change concurrently with calls to Batch.
	MaxBatchDelay time.Duration

	// MaxReleaseBatch caps how many pending txids a single ReleasePendingPages
	// call sweeps (R2 GC-A knob, opt-in tuning against file growth). Default
	// value is copied from DefaultMaxReleaseBatch in Open (64, preserved).
	// A positive value sets the cap; 0 selects the default; a negative value
	// disables batching (legacy: release everything eligible). Durability is
	// untouched: NoSync and NoFreelistSync stay as the caller left them.
	MaxReleaseBatch int

	// AllocSize is the amount of space allocated when the database
	// needs to create new pages (opt-in growth-chunk tuning). This is done
	// to amortize the cost of truncate() and fsync() when growing the data
	// file. Larger chunks mean fewer grow syscalls on bursty loads at the
	// cost of a larger file; smaller chunks keep the file tighter with more
	// frequent grows. The default is copied from DefaultAllocSize in Open
	// (16MiB, preserved). Durability is untouched.
	AllocSize int

	// MaxSize is the maximum size (in bytes) allowed for the data file.
	// If a caller's attempt to add data results in the need to grow
	// the data file, an error will be returned and the data file will not grow.
	// <=0 means no limit.
	MaxSize int

	// Mlock locks database file in memory when set to true.
	// It prevents major page faults, however used memory can't be reclaimed.
	//
	// Supported only on Unix via mlock/munlock syscalls.
	Mlock bool

	logger Logger

	path     string
	openFile func(string, int, os.FileMode) (*os.File, error)
	file     *os.File
	// `dataref` isn't used at all on Windows, and the golangci-lint
	// always fails on Windows platform.
	//nolint
	dataref  []byte // mmap'ed readonly, write throws SEGV
	data     *[common.MaxMapSize]byte
	datasz   int
	meta0    *common.Meta
	meta1    *common.Meta
	pageSize int
	opened   bool
	rwtx     *Tx
	stats    *Stats

	freelist        fl.Interface
	freelistLoad    sync.Once
	freelistLoadErr error

	pagePool sync.Pool

	batchMu sync.Mutex
	batch   *batch

	// noSyncWindow is set while a NoSync window is open (R4-001); only
	// window-owned txs may begin a writer then. Atomic for lock-free reads.
	noSyncWindow atomic.Bool

	rwlock sync.Mutex // Allows only one writer at a time.

	// writeCursorStack is the cursor stack that Put and Delete use again for
	// each key. Only the writable transaction uses it, under rwlock.
	writeCursorStack []elemRef
	metalock         sync.Mutex   // Protects meta page access.
	mmaplock         sync.RWMutex // Protects mmap access during remapping.
	statlock         sync.RWMutex // Protects stats access.

	// R2 MVCC piece 1 (T4): generational mappings for non-blocking readers.
	//
	// Every successful remap installs a new mapping and bumps mmapGen. A read
	// transaction snapshots (mmapGen, data, datasz) while holding only a
	// short RLock and pins its generation in mmapLive until removeTx. A
	// replaced mapping stays mapped while pinned and is unmapped by handle
	// once its refcount drains to zero.
	//
	// Lock order (total, never inverted): metalock -> mmaplock -> mmapGenMu.
	// mmapGenMu is a leaf: no other lock is taken while holding it, and
	// mmap() never takes metalock, so no cycle is possible.
	mmapGenMu   sync.Mutex
	mmapGen     uint64
	mmapLive    map[uint64]int
	mmapRetired map[uint64]mmapSnapshot

	ops struct {
		writeAt func(b []byte, off int64) (n int, err error)
	}

	// wal is the R1 durability sidecar. It is nil on read-only handles.
	wal *wal.Writer

	// Read only mode.
	// When true, Update() and Begin(true) return ErrDatabaseReadOnly immediately.
	readOnly bool
}

// mmapSnapshot is a handle to one installed mapping generation: the byte
// slice to unmap plus the typed view and size readers snapshot. On Windows
// dataref is always nil and the handle is the view address.
type mmapSnapshot struct {
	dataref []byte
	data    *[common.MaxMapSize]byte
	datasz  int
}

// Path returns the path to currently open database file.
func (db *DB) Path() string {
	return db.path
}

// GoString returns the Go string representation of the database.
func (db *DB) GoString() string {
	return fmt.Sprintf("gneiss.DB{path:%q}", db.path)
}

// String returns the string representation of the database.
func (db *DB) String() string {
	return fmt.Sprintf("DB<%q>", db.path)
}

// Open creates and opens a database at the given path with a given file mode.
// If the file does not exist then it will be created automatically with a given file mode.
// Passing in nil options will cause Bolt to open the database with the default options.
// Note: For read/write transactions, ensure the owner has write permission on the created/opened database file, e.g. 0600
func Open(path string, mode os.FileMode, options *Options) (db *DB, err error) {
	db = &DB{
		opened:      true,
		mmapLive:    make(map[uint64]int),
		mmapRetired: make(map[uint64]mmapSnapshot),
	}

	// Set default options if no options are provided.
	if options == nil {
		options = DefaultOptions
	}
	db.NoSync = options.NoSync
	db.NoGrowSync = options.NoGrowSync
	db.MmapFlags = options.MmapFlags
	db.NoFreelistSync = options.NoFreelistSync
	db.PreLoadFreelist = options.PreLoadFreelist
	db.Mlock = options.Mlock
	db.MaxSize = options.MaxSize

	// Set default values for later DB operations.
	db.MaxBatchSize = common.DefaultMaxBatchSize
	db.MaxBatchDelay = common.DefaultMaxBatchDelay
	db.AllocSize = options.AllocSize
	if db.AllocSize <= 0 {
		db.AllocSize = common.DefaultAllocSize
	}
	db.MaxReleaseBatch = options.MaxReleaseBatch
	if db.MaxReleaseBatch == 0 {
		db.MaxReleaseBatch = fl.DefaultMaxReleaseBatch
	}

	if !options.NoStatistics {
		db.stats = new(Stats)
	}

	if options.Logger == nil {
		db.logger = getDiscardLogger()
	} else {
		db.logger = options.Logger
	}

	lg := db.Logger()
	if lg != discardLogger {
		lg.Infof("Opening db file (%s) with mode %s and with options: %s", path, mode, options)
		defer func() {
			if err != nil {
				lg.Errorf("Opening Gneiss db (%s) failed: %v", path, err)
			} else {
				lg.Infof("Opening Gneiss db (%s) successfully", path)
			}
		}()
	}

	flag := os.O_RDWR
	if options.ReadOnly {
		flag = os.O_RDONLY
		db.readOnly = true
	} else {
		// always load free pages in write mode
		db.PreLoadFreelist = true
		flag |= os.O_CREATE
	}

	db.openFile = options.OpenFile
	if db.openFile == nil {
		db.openFile = os.OpenFile
	}

	// Open data file and separate sync handler for metadata writes.
	if db.file, err = db.openFile(path, flag, mode); err != nil {
		_ = db.close()
		lg.Errorf("failed to open db file (%s): %v", path, err)
		return nil, err
	}
	db.path = db.file.Name()

	// Lock file so that other processes using Bolt in read-write mode cannot
	// use the database  at the same time. This would cause corruption since
	// the two processes would write meta pages and free pages separately.
	// The database file is locked exclusively (only one process can grab the lock)
	// if !options.ReadOnly.
	// The database file is locked using the shared lock (more than one process may
	// hold a lock at the same time) otherwise (options.ReadOnly is set).
	if err = flock(db, !db.readOnly, options.Timeout); err != nil {
		_ = db.close()
		lg.Errorf("failed to lock db file (%s), readonly: %t, error: %v", path, db.readOnly, err)
		return nil, err
	}

	// Default values for test hooks
	db.ops.writeAt = db.file.WriteAt

	if db.pageSize = options.PageSize; db.pageSize == 0 {
		// Set the default page size to the OS page size.
		db.pageSize = common.DefaultPageSize
	}

	// Initialize the database if it doesn't exist.
	if info, statErr := db.file.Stat(); statErr != nil {
		_ = db.close()
		lg.Errorf("failed to get db file's stats (%s): %v", path, err)
		return nil, statErr
	} else if info.Size() == 0 {
		// Initialize new files with meta pages.
		if err = db.init(); err != nil {
			// clean up file descriptor on initialization fail
			_ = db.close()
			lg.Errorf("failed to initialize db file (%s): %v", path, err)
			return nil, err
		}
	} else {
		// try to get the page size from the metadata pages
		if db.pageSize, err = db.getPageSize(); err != nil {
			_ = db.close()
			lg.Errorf("failed to get page size from db file (%s): %v", path, err)
			return nil, err
		}
	}

	// Initialize page pool.
	db.pagePool = sync.Pool{
		New: func() interface{} {
			return make([]byte, db.pageSize)
		},
	}

	// Memory map the data file.
	if err = db.mmap(options.InitialMmapSize); err != nil {
		_ = db.close()
		lg.Errorf("failed to map db file (%s): %v", path, err)
		return nil, err
	}

	// R1 WAL sidecar (S1): replay WAL-committed transactions newer than the
	// durable meta before the freelist loads, then open the append handle.
	// Read-only handles skip both: replay needs write access. Same-process
	// concurrent opens of one file serialize on the per-path WAL lock;
	// cross-process opens are already serialized by flock.
	if !db.readOnly {
		if err = db.openWAL(); err != nil {
			_ = db.close()
			lg.Errorf("failed to open WAL for db file (%s): %v", path, err)
			return nil, err
		}
	}

	if db.PreLoadFreelist {
		if err := db.loadFreelist(); err != nil {
			_ = db.close()
			lg.Errorf("failed to load freelist from db file (%s): %v", path, err)
			return nil, err
		}
	}

	// R2 GC-A: wire the reclaim batch knob into the loaded freelist.
	// Read-only handles skip reclaim (no ReleasePendingPages on the read
	// path), so a nil freelist simply keeps the default.
	if db.freelist != nil {
		if batcher, ok := db.freelist.(interface{ SetMaxReleaseBatch(int) }); ok {
			batcher.SetMaxReleaseBatch(db.MaxReleaseBatch)
		}
	}

	// Schema gate: fail closed on unknown, newer, or older-than-current
	// schema versions (see SchemaVersion in schema.go). Upgrade opens past
	// this gate internally.
	if !options.skipSchemaCheck {
		if err = db.checkSchemaVersion(); err != nil {
			_ = db.close()
			lg.Errorf("schema version check failed for db file (%s): %v", path, err)
			return nil, err
		}
	}

	if db.readOnly {
		return db, nil
	}

	// Flush freelist when transitioning from no sync to sync so
	// NoFreelistSync unaware boltdb can open the db later.
	if !db.NoFreelistSync && !db.hasSyncedFreelist() {
		tx, txErr := db.Begin(true)
		if tx != nil {
			txErr = tx.Commit()
		}
		if txErr != nil {
			lg.Errorf("starting readwrite transaction failed: %v", txErr)
			_ = db.close()
			return nil, txErr
		}
	}

	// Mark the database as opened and return.
	return db, nil
}

// getPageSize reads the pageSize from the meta pages. It tries
// to read the first meta page firstly. If the first page is invalid,
// then it tries to read the second page using the default page size.
func (db *DB) getPageSize() (int, error) {
	var (
		meta0CanRead, meta1CanRead bool
	)

	// Read the first meta page to determine the page size.
	if pgSize, canRead, err := db.getPageSizeFromFirstMeta(); err != nil {
		// We cannot read the page size from page 0, but can read page 0.
		meta0CanRead = canRead
	} else {
		return pgSize, nil
	}

	// Read the second meta page to determine the page size.
	if pgSize, canRead, err := db.getPageSizeFromSecondMeta(); err != nil {
		// We cannot read the page size from page 1, but can read page 1.
		meta1CanRead = canRead
	} else {
		return pgSize, nil
	}

	// If we can't read the page size from both pages, but can read
	// either page, then we assume it's the same as the OS or the one
	// given, since that's how the page size was chosen in the first place.
	//
	// If both pages are invalid, and (this OS uses a different page size
	// from what the database was created with or the given page size is
	// different from what the database was created with), then we are out
	// of luck and cannot access the database.
	if meta0CanRead || meta1CanRead {
		return db.pageSize, nil
	}

	return 0, berrors.ErrInvalid
}

// metaBuffer returns a 4KB buffer aligned for *common.Page, unlike a [0x1000]byte.
func metaBuffer() []byte {
	var words [0x1000 / 8]uint64
	return common.UnsafeByteSlice(unsafe.Pointer(&words), 0, 0, len(words)*8)
}

// getPageSizeFromFirstMeta reads the pageSize from the first meta page
func (db *DB) getPageSizeFromFirstMeta() (int, bool, error) {
	buf := metaBuffer()
	var metaCanRead bool
	if bw, err := db.file.ReadAt(buf, 0); err == nil && bw == len(buf) {
		metaCanRead = true
		if m := db.pageInBuffer(buf, 0).Meta(); m.Validate() == nil {
			return int(m.PageSize()), metaCanRead, nil
		}
	}
	return 0, metaCanRead, berrors.ErrInvalid
}

// getPageSizeFromSecondMeta reads the pageSize from the second meta page
func (db *DB) getPageSizeFromSecondMeta() (int, bool, error) {
	var (
		fileSize    int64
		metaCanRead bool
	)

	// get the db file size
	if info, err := db.file.Stat(); err != nil {
		return 0, metaCanRead, err
	} else {
		fileSize = info.Size()
	}

	// We need to read the second meta page, so we should skip the first page;
	// but we don't know the exact page size yet, it's chicken & egg problem.
	// The solution is to try all the possible page sizes, which starts from 1KB
	// and until 16MB (1024<<14) or the end of the db file
	//
	// TODO: should we support larger page size?
	for i := 0; i <= 14; i++ {
		buf := metaBuffer()
		var pos int64 = 1024 << uint(i)
		if pos >= fileSize-1024 {
			break
		}
		bw, err := db.file.ReadAt(buf, pos)
		if (err == nil && bw == len(buf)) || (err == io.EOF && int64(bw) == (fileSize-pos)) {
			metaCanRead = true
			if m := db.pageInBuffer(buf, 0).Meta(); m.Validate() == nil {
				return int(m.PageSize()), metaCanRead, nil
			}
		}
	}

	return 0, metaCanRead, berrors.ErrInvalid
}

// loadFreelist reads the freelist if it is synced, or reconstructs it
// by scanning the DB if it is not synced. It assumes there are no
// concurrent accesses being made to the freelist.
//
// A freelist that violates the invariants the writer maintains (see
// validateFreelist) is reported as an error instead of being accepted
// and panicking in the middle of a later commit.
func (db *DB) loadFreelist() error {
	db.freelistLoad.Do(func() {
		db.freelist = newFreelist()
		if !db.hasSyncedFreelist() {
			// Reconstruct free list by scanning the DB.
			ids, err := db.freepages()
			if err != nil {
				db.freelistLoadErr = err
				return
			}
			db.freelist.InitFromPageIds(ids)
		} else {
			// Read free list from freelist page.
			db.freelist.Read(db.page(db.meta().Freelist()))
		}
		db.freelistLoadErr = db.validateFreelist()
		if db.freelistLoadErr == nil && db.stats != nil {
			db.stats.FreePageN = db.freelist.FreeCount()
		}
	})
	return db.freelistLoadErr
}

// validateFreelist checks the cheap structural invariants of the loaded
// freelist that the writer always maintains: every entry must be a real
// page id (never a meta page), must lie below the high-water mark, and
// must appear at most once. Without this, a corrupt freelist is accepted
// at open and only dies later, mid-commit, with a panic such as
// "invalid page allocation: 0" or "page N already freed" (see #1319).
func (db *DB) validateFreelist() error {
	highWaterMark := db.meta().Pgid()
	ids := db.freelist.FreeAndPendingPages()
	seen := make(map[common.Pgid]struct{}, len(ids))
	for _, id := range ids {
		if id <= 1 {
			return fmt.Errorf("freelist contains invalid page id %d", id)
		}
		if id >= highWaterMark {
			return fmt.Errorf("freelist page id %d is at or above the high-water mark %d", id, highWaterMark)
		}
		if _, ok := seen[id]; ok {
			// Defense-in-depth: unreachable via the public API on the hashmap
			// backend (init merges spans; Free panics on any free/pending
			// overlap — see
			// TestValidateFreelistDuplicateUnreachableByConstruction).
			return fmt.Errorf("freelist contains duplicate page id %d", id)
		}
		seen[id] = struct{}{}
	}
	return nil
}

func (db *DB) hasSyncedFreelist() bool {
	return db.meta().Freelist() != common.PgidNoFreelist
}

// walFileSuffix names the WAL sidecar next to the database file.
const walFileSuffix = ".wal"

// walPath returns the filesystem path of the WAL sidecar.
func (db *DB) walPath() string {
	return db.path + walFileSuffix
}

// walPathState serializes the WAL lifecycle (recover → open → close →
// remove) across same-process handles of one database file and counts how
// many live write-mode handles share the sidecar. Cross-process opens are
// already serialized by flock; same-process concurrent opens are not, and
// the sidecar file has no kernel lock of its own (Windows fails an
// open/remove on a file another handle still uses). The sidecar is removed
// only when the last same-process handle closes cleanly: Open increments
// after a successful sidecar open, Close decrements once per handle that
// incremented, a failed Open never increments, and an idempotent second
// Close (guarded by opened) never decrements. Lock order is always
// database locks → state mutex (see close), never the reverse. Entries are
// never removed: distinct database paths per process are bounded.
type walPathState struct {
	mutex     sync.Mutex
	openCount int
}

var walPathLocksMu sync.Mutex
var walPathLocks = make(map[string]*walPathState)

func walPathStateFor(path string) *walPathState {
	walPathLocksMu.Lock()
	defer walPathLocksMu.Unlock()
	state, ok := walPathLocks[path]
	if !ok {
		state = &walPathState{}
		walPathLocks[path] = state
	}
	return state
}

// openWAL replays WAL-committed transactions newer than the durable meta
// and opens the append handle, registering this handle in the per-path
// refcount. The increment happens inside the same state-mutex critical
// section as recover+open, so a concurrent Close cannot observe a zero
// count and remove the sidecar mid-open. A failed open returns before the
// increment, so cleanup via close() has nothing to release. Lock order is
// always database locks → path state (see close), never the reverse, so
// this must not run under db locks.
func (db *DB) openWAL() error {
	state := walPathStateFor(db.path)
	state.mutex.Lock()
	defer state.mutex.Unlock()
	if err := db.recoverWAL(); err != nil {
		return err
	}
	syncWAL := !db.NoSync || common.IgnoreNoSync
	writer, err := wal.OpenWriter(db.walPath(), db.pageSize, syncWAL, db.openFile)
	if err != nil {
		return err
	}
	db.wal = writer
	db.wal.MarkSafeUpTo(uint64(db.meta().Txid()))
	state.openCount++
	return nil
}

// recoverWAL replays WAL-committed transactions newer than the durable
// meta page. It runs once per write-mode Open, after the mmap is up (meta
// readable) and before the freelist loads (replayed pages visible).
// A missing WAL file means nothing to replay. A torn tail is ignored by
// the scanner; fully present but invalid bytes fail closed via ErrCorrupt.
func (db *DB) recoverWAL() error {
	records, err := wal.ReadCommitted(db.walPath(), db.pageSize)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	diskTxid := uint64(db.meta().Txid())
	pending := make([]wal.Committed, 0, len(records))
	for _, record := range records {
		if record.TransactionID > diskTxid {
			pending = append(pending, record)
		}
	}
	if len(pending) == 0 {
		return nil
	}
	if err := db.growForReplay(pending); err != nil {
		return err
	}
	syncWAL := !db.NoSync || common.IgnoreNoSync
	if err := wal.ApplyCommitted(db.file, db.pageSize, pending, syncWAL); err != nil {
		return err
	}
	// The replayed meta slots change what db.meta() must return.
	db.meta0 = db.page(0).Meta()
	db.meta1 = db.page(1).Meta()
	if err := db.meta().Validate(); err != nil {
		return fmt.Errorf("wal replay left invalid meta: %w", err)
	}
	return nil
}

// growForReplay ensures the file and the mapping cover the replayed page
// extents before ApplyCommitted writes them.
func (db *DB) growForReplay(pending []wal.Committed) error {
	var need int64
	for _, record := range pending {
		for _, page := range record.Pages {
			if page.Pgid > uint64(math.MaxInt64)/uint64(db.pageSize) {
				return fmt.Errorf("wal replay tx %d page %d offset overflows", record.TransactionID, page.Pgid)
			}
			if end := (int64(page.Pgid) + int64(page.Overflow) + 1) * int64(db.pageSize); end > need {
				need = end
			}
		}
	}
	fileSize, err := db.fileSize()
	if err != nil {
		return err
	}
	if need <= int64(fileSize) {
		return nil
	}
	if db.MaxSize > 0 && need > int64(db.MaxSize) {
		return berrors.ErrMaxSizeReached
	}
	if err := db.grow(int(need)); err != nil {
		return err
	}
	if need > int64(db.datasz) {
		return db.mmap(int(need))
	}
	return nil
}

// CheckpointWAL truncates the WAL sidecar up to the last passively marked
// safe point (see beginRWTx). It is explicit and runs outside the hot
// commit path.
//
// Concurrency (R3-001): the active-writer check and the truncate run in a
// single metalock critical section with no window between them. An earlier
// snapshot-then-release let a racing access begin in the gap and run
// concurrently with the truncate, breaking the documented fail-closed
// guarantee. Now a racing writer either fails this call closed (already
// active at entry) or waits on metalock until the truncate finishes; it
// can never be installed underneath it. The same exclusion serializes
// racing readers, which take only metalock. Concurrent CheckpointWAL
// calls on one idle handle are still supported: they serialize on
// metalock (and then on the leaf writer mutex) and every one succeeds.
// This method never takes rwlock, so it cannot deadlock against
// beginRWTx (rwlock -> metalock).
//
// I/O under the held lock is a documented design call, not the default:
// the whole point of this exclusion is holding metalock across the file
// rewrite, so a racing writer or reader waits instead of overlapping it.
// The hold covers one explicit opt-in call only; commits, beginRWTx and
// BulkPut never take this path, so the hot path and its lock behavior
// are unchanged.
//
// Snapshot (C1) stays caller-owned: take it with Tx.CopyFile under a read
// transaction, which never blocks writers; this method only discards
// already-durable WAL prefix (C2 mark + truncate).
//
// It must be called without an active write transaction. Concurrent
// CheckpointWAL during VacuumInPlace is caller-excluded by contract: the
// post-swap probe sets rwtx outside beginRWTx by design, so a checkpoint
// racing vacuum fails closed while the probe transaction is installed.
func (db *DB) CheckpointWAL() error {
	if db.wal == nil {
		return nil
	}
	db.metalock.Lock()
	defer db.metalock.Unlock()
	if db.rwtx != nil {
		return fmt.Errorf("wal checkpoint: active write transaction")
	}
	safeUpTo := db.wal.SafeUpTo()
	// DB.NoSync is mutable after Open; keep the explicit truncate sync
	// consistent with the current flag (hot-path commits refresh it in
	// Tx.writeMeta before every WAL Commit).
	db.wal.SetDoSync(!db.NoSync || common.IgnoreNoSync)
	return db.wal.Truncate(safeUpTo)
}

// CheckpointIfNeeded is the explicit opt-in checkpoint helper for WAL-size
// tuning. It checks the WAL size against the caller-chosen threshold in
// bytes via Size/NeedsCheckpoint and truncates up to the last passively
// marked safe point only when the threshold is reached. It never runs on
// the hot path: commits, beginRWTx and BulkPut never call it, so a bursty
// loader pays no checkpoint work per commit and a steady writer keeps tail
// latency under control by choosing when to call it; the threshold is always
// caller-chosen, never a fixed production default.
//
// Fail-closed: with a nil WAL handle (read-only or never-opened sidecar) it
// reports did-not-run and nil error, matching CheckpointWAL; with an active
// write transaction it returns an error and runs nothing, so a checkpoint
// racing a writer or a VacuumInPlace probe transaction cannot truncate
// underneath it. A threshold of 0 always triggers (size >= 0).
//
// It reports whether it checkpointed: true means CheckpointWAL ran
// successfully, false means the threshold was not reached (or there was no
// WAL to checkpoint). Any Size/NeedsCheckpoint/Truncate error is returned
// with false. Concurrent CheckpointIfNeeded on one idle handle is
// supported through CheckpointWAL: racing calls serialize on the
// checkpoint exclusion and every one succeeds. A writer beginning between
// the threshold check and the delegated CheckpointWAL either fails that
// call closed or waits on the exclusion; it never runs concurrently with
// the truncate. Durability is unchanged: the sync flags govern both files
// exactly as before, and this helper changes none of them.
func (db *DB) CheckpointIfNeeded(threshold uint64) (bool, error) {
	if db.wal == nil {
		return false, nil
	}
	db.metalock.Lock()
	if db.rwtx != nil {
		db.metalock.Unlock()
		return false, fmt.Errorf("wal checkpoint: active write transaction")
	}
	db.metalock.Unlock()
	needs, err := db.wal.NeedsCheckpoint(threshold)
	if err != nil {
		return false, err
	}
	if !needs {
		return false, nil
	}
	if err := db.CheckpointWAL(); err != nil {
		return false, err
	}
	return true, nil
}

func (db *DB) fileSize() (int, error) {
	info, err := db.file.Stat()
	if err != nil {
		return 0, fmt.Errorf("file stat error: %w", err)
	}
	sz := int(info.Size())
	if sz < db.pageSize*2 {
		return 0, fmt.Errorf("file size too small %d", sz)
	}
	return sz, nil
}

// mmap opens the underlying memory-mapped file and initializes the meta references.
// minsz is the minimum size that the new mmap can be.
func (db *DB) mmap(minsz int) (err error) {
	db.mmaplock.Lock()
	defer db.mmaplock.Unlock()

	lg := db.Logger()

	// Ensure the size is at least the minimum size.
	var fileSize int
	fileSize, err = db.fileSize()
	if err != nil {
		lg.Errorf("getting file size failed: %v", err)
		return err
	}
	var size = fileSize
	if size < minsz {
		size = minsz
	}
	size, err = db.mmapSize(size)
	if err != nil {
		lg.Errorf("getting map size failed: %v", err)
		return err
	}

	if db.MaxSize > 0 && size > db.MaxSize {
		// On Windows, the data file is expanded to the full mapped size during mmap,
		// so we must reject any mmap size larger than the configured max size.
		//
		// On other platforms, mmap itself does not grow the file immediately, so the
		// mapped size may exceed the max size temporarily. The file size limit is
		// enforced later when the file actually grows.
		//
		// In practice, this check mainly applies when opening a database with a large
		// InitialMmapSize. In all other cases, file growth is already guarded during
		// page allocation.
		if size > fileSize && runtime.GOOS == "windows" {
			db.Logger().Errorf("[GOOS: %s, GOARCH: %s] maximum db size reached, size: %d, db.MaxSize: %d", runtime.GOOS, runtime.GOARCH, size, db.MaxSize)
			return berrors.ErrMaxSizeReached
		}
	}

	if db.Mlock {
		// Unlock db memory
		if err := db.munlock(fileSize); err != nil {
			return err
		}
	}

	// Dereference all mmap references before unmapping.
	if db.rwtx != nil {
		db.rwtx.root.dereference()
	}

	// R2 MVCC piece 1 (T4): keep the previous mapping alive while read
	// transactions still pin it. Fast path (no pins): unmap immediately,
	// exactly like before. Slow path: retain the handle; the platform
	// mmap below installs the new mapping and the old one moves to
	// mmapRetired only after the new mapping validates.
	db.mmapGenMu.Lock()
	oldGen := db.mmapGen
	oldLive := db.mmapLive[oldGen]
	haveOld := db.data != nil
	var oldSnap mmapSnapshot
	if haveOld {
		oldSnap = mmapSnapshot{dataref: db.dataref, data: db.data, datasz: db.datasz}
	}
	db.mmapGenMu.Unlock()

	if haveOld && oldLive == 0 {
		// Unmap existing data before continuing.
		if err = db.munmap(); err != nil {
			return err
		}
	}

	// Memory-map the data file as a byte slice.
	// gofail: var mapError string
	// return errors.New(mapError)
	if err = mmap(db, size); err != nil {
		lg.Errorf("[GOOS: %s, GOARCH: %s] mmap failed, size: %d, error: %v", runtime.GOOS, runtime.GOARCH, size, err)
		return err
	}

	// Drop the new mapping on any error below and, when the previous
	// mapping was retained for pinned readers, restore it as current.
	dropNewMapping := func(failErr error) error {
		if unmapErr := db.munmap(); unmapErr != nil {
			return fmt.Errorf("%w; rollback unmap also failed: %v", failErr, unmapErr)
		}
		if haveOld && oldLive > 0 {
			db.dataref = oldSnap.dataref
			db.data = oldSnap.data
			db.datasz = oldSnap.datasz
			if db.data != nil {
				db.meta0 = db.page(0).Meta()
				db.meta1 = db.page(1).Meta()
			}
		}
		return failErr
	}

	if db.Mlock {
		// Don't allow swapping of data file
		if err := db.mlock(fileSize); err != nil {
			return dropNewMapping(err)
		}
	}

	// Save references to the meta pages.
	db.meta0 = db.page(0).Meta()
	db.meta1 = db.page(1).Meta()

	// Validate the meta pages. We only return an error if both meta pages fail
	// validation, since meta0 failing validation means that it wasn't saved
	// properly -- but we can recover using meta1. And vice-versa.
	err0 := db.meta0.Validate()
	err1 := db.meta1.Validate()
	if err0 != nil && err1 != nil {
		lg.Errorf("both meta pages are invalid, meta0: %v, meta1: %v", err0, err1)
		return dropNewMapping(err0)
	}

	// Publish the new generation; the retained mapping (if any) is now
	// retired and drains via removeTx.
	if haveOld {
		db.mmapGenMu.Lock()
		if oldLive > 0 {
			db.mmapRetired[oldGen] = oldSnap
		}
		db.mmapGen = oldGen + 1
		db.mmapGenMu.Unlock()
	}

	return nil
}

func (db *DB) invalidate() {
	db.dataref = nil
	db.data = nil
	db.datasz = 0

	db.meta0 = nil
	db.meta1 = nil
}

// munmap unmaps the data file from memory.
func (db *DB) munmap() error {
	defer db.invalidate()

	// gofail: var unmapError string
	// return errors.New(unmapError)
	if err := munmap(db); err != nil {
		db.Logger().Errorf("[GOOS: %s, GOARCH: %s] munmap failed, db.datasz: %d, error: %v", runtime.GOOS, runtime.GOARCH, db.datasz, err)
		return fmt.Errorf("unmap error: %w", err)
	}

	return nil
}

// closeMappings unmaps the current mapping unless read transactions still
// pin it. A pinned current mapping moves to mmapRetired and is unmapped
// by handle when its refcount drains, even after the file is closed.
// Entries already retired always have pins by construction and stay mapped.
func (db *DB) closeMappings() error {
	db.mmapGenMu.Lock()
	pinned := 0
	if db.mmapLive != nil {
		pinned = db.mmapLive[db.mmapGen]
	}
	haveCurrent := db.data != nil
	var currentSnap mmapSnapshot
	if haveCurrent {
		currentSnap = mmapSnapshot{dataref: db.dataref, data: db.data, datasz: db.datasz}
		if pinned > 0 {
			if db.mmapRetired == nil {
				db.mmapRetired = make(map[uint64]mmapSnapshot)
			}
			db.mmapRetired[db.mmapGen] = currentSnap
			// Retire the generation as well: no new reader can sample it
			// past Close (beginTx rejects closed DBs), so stragglers that
			// close later satisfy gen != mmapGen and drain the entry when
			// their refcount reaches zero. Without the bump the entry
			// would never satisfy the drain condition and leak one mapping
			// per Close-with-open-readers.
			db.mmapGen++
		}
	}
	db.mmapGenMu.Unlock()

	if haveCurrent && pinned > 0 {
		db.invalidate()
		return nil
	}
	return db.munmap()
}

// mmapSize determines the appropriate size for the mmap given the current size
// of the database. The minimum size is 32KB and doubles until it reaches 1GB.
// Returns an error if the new mmap size is greater than the max allowed.
func (db *DB) mmapSize(size int) (int, error) {
	// Double the size from 32KB until 1GB.
	for i := uint(15); i <= 30; i++ {
		if size <= 1<<i {
			return 1 << i, nil
		}
	}

	// Verify the requested size is not above the maximum allowed.
	if size > common.MaxMapSize {
		return 0, errors.New("mmap too large")
	}

	// If larger than 1GB then grow by 1GB at a time.
	sz := int64(size)
	if remainder := sz % int64(common.MaxMmapStep); remainder > 0 {
		sz += int64(common.MaxMmapStep) - remainder
	}

	// Ensure that the mmap size is a multiple of the page size.
	// This should always be true since we're incrementing in MBs.
	pageSize := int64(db.pageSize)
	if (sz % pageSize) != 0 {
		sz = ((sz / pageSize) + 1) * pageSize
	}

	// If we've exceeded the max size then only grow up to the max size.
	if sz > common.MaxMapSize {
		sz = common.MaxMapSize
	}

	return int(sz), nil
}

func (db *DB) munlock(fileSize int) error {
	// gofail: var munlockError string
	// return errors.New(munlockError)
	if err := munlock(db, fileSize); err != nil {
		db.Logger().Errorf("[GOOS: %s, GOARCH: %s] munlock failed, fileSize: %d, db.datasz: %d, error: %v", runtime.GOOS, runtime.GOARCH, fileSize, db.datasz, err)
		return fmt.Errorf("munlock error: %w", err)
	}
	return nil
}

func (db *DB) mlock(fileSize int) error {
	// gofail: var mlockError string
	// return errors.New(mlockError)
	if err := mlock(db, fileSize); err != nil {
		db.Logger().Errorf("[GOOS: %s, GOARCH: %s] mlock failed, fileSize: %d, db.datasz: %d, error: %v", runtime.GOOS, runtime.GOARCH, fileSize, db.datasz, err)
		return fmt.Errorf("mlock error: %w", err)
	}
	return nil
}

func (db *DB) mrelock(fileSizeFrom, fileSizeTo int) error {
	if err := db.munlock(fileSizeFrom); err != nil {
		return err
	}
	if err := db.mlock(fileSizeTo); err != nil {
		return err
	}
	return nil
}

// init creates a new database file and initializes its meta pages.
func (db *DB) init() error {
	// Create two meta pages on a buffer.
	buf := make([]byte, db.pageSize*4)
	for i := 0; i < 2; i++ {
		p := db.pageInBuffer(buf, common.Pgid(i))
		p.SetId(common.Pgid(i))
		p.SetFlags(common.MetaPageFlag)

		// Initialize the meta page.
		m := p.Meta()
		m.SetMagic(common.Magic)
		m.SetVersion(common.Version)
		m.SetPageSize(uint32(db.pageSize))
		m.SetFreelist(2)
		m.SetRootBucket(common.NewInBucket(3, 0))
		m.SetPgid(4)
		m.SetTxid(common.Txid(i))
		m.SetChecksum(m.Sum64())
	}

	// Write an empty freelist at page 3.
	p := db.pageInBuffer(buf, common.Pgid(2))
	p.SetId(2)
	p.SetFlags(common.FreelistPageFlag)
	p.SetCount(0)

	// Write an empty leaf page at page 4.
	p = db.pageInBuffer(buf, common.Pgid(3))
	p.SetId(3)
	p.SetFlags(common.LeafPageFlag)
	p.SetCount(0)

	// Write the buffer to our data file.
	// gofail: var metaInitWriteError string
	// return errors.New(metaInitWriteError)
	if _, err := db.ops.writeAt(buf, 0); err != nil {
		db.Logger().Errorf("writeAt failed: %v", err)
		return err
	}
	if err := fdatasync(db); err != nil {
		db.Logger().Errorf("[GOOS: %s, GOARCH: %s] fdatasync failed: %v", runtime.GOOS, runtime.GOARCH, err)
		return err
	}

	return nil
}

// Close releases all database resources. It blocks waiting for an open
// write transaction, but not for open read transactions: readers observe
// their own snapshot, and a mapping pinned by readers at Close time is
// retired and unmapped by handle once its refcount drains.
func (db *DB) Close() error {
	db.rwlock.Lock()
	defer db.rwlock.Unlock()

	db.metalock.Lock()
	defer db.metalock.Unlock()

	db.mmaplock.Lock()
	defer db.mmaplock.Unlock()

	return db.close()
}

func (db *DB) close() error {
	if !db.opened {
		return nil
	}

	db.opened = false

	db.freelist = nil

	// Clear ops.
	db.ops.writeAt = nil

	var errs []error
	// Close the current and retired mappings. Generations still pinned by
	// open read transactions stay mapped and are unmapped by handle when
	// the last reader closes, even after the file is closed.
	if err := db.closeMappings(); err != nil {
		errs = append(errs, err)
	}

	// Close file handles.
	if db.file != nil {
		// No need to unlock read-only file.
		if !db.readOnly {
			// Unlock the file.
			if err := funlock(db); err != nil {
				errs = append(errs, fmt.Errorf("gneiss.Close(): funlock error: %w", err))
			}
		}

		// Close the file descriptor.
		if err := db.file.Close(); err != nil {
			errs = append(errs, fmt.Errorf("db file close: %w", err))
		}
		db.file = nil
	}

	// Close the WAL sidecar; see closeWAL for the removal contract.
	errs = db.closeWAL(db.path, db.wal != nil, errs)

	db.path = ""

	if len(errs) > 0 {
		return errs[0]
	}
	return nil
}

// closeWAL closes this handle's WAL writer and removes the sidecar only
// when the last same-process write handle closes cleanly. A clean close
// of a fully opened handle means every committed WAL record is durable in
// a meta page, so the sidecar is redundant: remove it so a later offline
// surgery or reopen never replays stale commits. Crash residue (no clean
// close) keeps the WAL for replay on next open. A *failed* open (recover,
// replay or sidecar-open error with wal==nil) or any close error must keep
// the file: it may hold the only durable copy of pending commits.
// Read-only handles never replay, so their WAL (if any) stays put.
// Concurrent same-process Opens each hold one refcount, so an early closer
// must leave the file for the handles still using it: on Unix an
// unlink-while-open is invisible, on Windows the remove fails outright
// while another handle uses the file. hadWAL reports whether this handle
// registered in the refcount (exactly the handles openWAL incremented);
// a failed open passes false and releases nothing, and the opened guard in
// close keeps a second Close from decrementing twice.
func (db *DB) closeWAL(walPath string, hadWAL bool, errs []error) []error {
	if !hadWAL && db.readOnly {
		return errs
	}
	state := walPathStateFor(walPath)
	state.mutex.Lock()
	defer state.mutex.Unlock()
	if db.wal != nil {
		if err := db.wal.Close(); err != nil {
			errs = append(errs, fmt.Errorf("wal close: %w", err))
		}
		db.wal = nil
	}
	if hadWAL {
		state.openCount--
		if state.openCount < 0 {
			state.openCount = 0
		}
	}
	if !db.readOnly && hadWAL && len(errs) == 0 && state.openCount == 0 {
		if err := os.Remove(db.walPath()); err != nil && !os.IsNotExist(err) {
			errs = append(errs, fmt.Errorf("wal remove: %w", err))
		}
	}
	return errs
}

// Begin starts a new transaction.
// Multiple read-only transactions can be used concurrently but only one
// write transaction can be used at a time. Starting multiple write transactions
// will cause the calls to block and be serialized until the current write
// transaction finishes.
//
// Transactions should not be dependent on one another. Opening a read
// transaction and a write transaction in the same goroutine can cause the
// writer to deadlock because the database periodically needs to re-mmap itself
// as it grows and it cannot do that while a read transaction is open.
//
// If a long running read transaction (for example, a snapshot transaction) is
// needed, you might want to set DB.InitialMmapSize to a large enough value
// to avoid potential blocking of write transaction.
//
// IMPORTANT: You must close read-only transactions after you are finished or
// else the database will not reclaim old pages.
func (db *DB) Begin(writable bool) (t *Tx, err error) {
	if lg := db.Logger(); lg != discardLogger {
		lg.Debugf("Starting a new transaction [writable: %t]", writable)
		defer func() {
			if err != nil {
				lg.Errorf("Starting a new transaction [writable: %t] failed: %v", writable, err)
			} else {
				lg.Debugf("Starting a new transaction [writable: %t] successfully", writable)
			}
		}()
	}

	if writable {
		return db.beginRWTxInternal(false)
	}
	return db.beginTx()
}

func (db *DB) Logger() Logger {
	if db == nil || db.logger == nil {
		return getDiscardLogger()
	}
	return db.logger
}

func (db *DB) beginTx() (*Tx, error) {
	// Lock the meta pages while we initialize the transaction. We obtain
	// the meta lock before the mmap lock because that's the order that the
	// write transaction will obtain them.
	db.metalock.Lock()

	// R2 MVCC piece 1 (T4): hold the read-only lock on the mmap only for
	// the sampling window (microseconds). The remap takes the write lock,
	// so it only waits out sampling, never whole transactions.
	db.mmaplock.RLock()

	// Exit if the database is not open yet.
	if !db.opened {
		db.mmaplock.RUnlock()
		db.metalock.Unlock()
		return nil, berrors.ErrDatabaseNotOpen
	}

	// Exit if the database is not correctly mapped.
	if db.data == nil {
		db.mmaplock.RUnlock()
		db.metalock.Unlock()
		return nil, berrors.ErrInvalidMapping
	}

	// Create a transaction associated with the database.
	t := &Tx{}
	t.init(db)

	// Snapshot the current mapping generation under the leaf lock
	// (order: metalock -> mmaplock -> mmapGenMu) and pin it. The RLock
	// above blocks a concurrent remap for this window, so the sampled
	// generation, data and size are mutually consistent.
	db.mmapGenMu.Lock()
	if db.mmapLive == nil {
		db.mmapLive = make(map[uint64]int)
	}
	if db.mmapRetired == nil {
		db.mmapRetired = make(map[uint64]mmapSnapshot)
	}
	pinnedGen := db.mmapGen
	db.mmapLive[pinnedGen]++
	t.mmapGen = pinnedGen
	t.mmapData = db.data
	t.mmapDatasz = db.datasz
	db.mmapGenMu.Unlock()

	if db.freelist != nil {
		db.freelist.AddReadonlyTXID(t.meta.Txid())
	}

	// Release the mmap lock: the transaction now reads via its snapshot.
	db.mmaplock.RUnlock()

	// Unlock the meta pages.
	db.metalock.Unlock()

	// Update the transaction stats.
	if db.stats != nil {
		db.statlock.Lock()
		db.stats.TxN++
		db.stats.OpenTxN++
		db.statlock.Unlock()
	}

	return t, nil
}

func (db *DB) beginRWTxInternal(windowed bool) (*Tx, error) {
	// If the database was opened with Options.ReadOnly, return an error.
	if db.readOnly {
		return nil, berrors.ErrDatabaseReadOnly
	}

	// Obtain writer lock. This is released by the transaction when it closes.
	// This enforces only one writer transaction at a time.
	db.rwlock.Lock()

	// Once we have the writer lock then we can lock the meta pages so that
	// we can set up the transaction.
	db.metalock.Lock()
	defer db.metalock.Unlock()

	// Exit if the database is not open yet.
	if !db.opened {
		db.rwlock.Unlock()
		return nil, berrors.ErrDatabaseNotOpen
	}

	// R4-001: fail closed while a window is open (checked under metalock).
	if db.noSyncWindow.Load() && !windowed {
		db.rwlock.Unlock()
		return nil, ErrNoSyncWindowActive
	}

	// Exit if the database is not correctly mapped.
	if db.data == nil {
		db.rwlock.Unlock()
		return nil, berrors.ErrInvalidMapping
	}

	// Create a transaction associated with the database.
	t := &Tx{writable: true}
	t.init(db)
	t.noSyncWindowed = windowed
	db.rwtx = t
	db.freelist.ReleasePendingPages()
	// R1 checkpoint pasivo (C2): in-memory mark, no I/O on the writer.
	// Everything at or below the durable meta txid is truncatable.
	if db.wal != nil {
		db.wal.MarkSafeUpTo(uint64(db.meta().Txid()))
	}
	return t, nil
}

// removeTx removes a transaction from the database.
//
// R2 MVCC piece 1 (T4): read transactions no longer hold the mmap RLock
// (released in beginTx), so there is nothing to unlock here. The snapshot
// pin is released instead; a retired mapping whose refcount drains to zero
// is unmapped by handle outside the locks.
func (db *DB) removeTx(tx *Tx) {
	// Use the meta lock to restrict access to the DB object.
	db.metalock.Lock()

	if db.freelist != nil {
		db.freelist.RemoveReadonlyTXID(tx.meta.Txid())
	}

	var retiredSnap mmapSnapshot
	haveRetired := false
	db.mmapGenMu.Lock()
	if liveCount, ok := db.mmapLive[tx.mmapGen]; ok {
		if liveCount <= 1 {
			delete(db.mmapLive, tx.mmapGen)
			if tx.mmapGen != db.mmapGen {
				if snap, ok := db.mmapRetired[tx.mmapGen]; ok {
					delete(db.mmapRetired, tx.mmapGen)
					retiredSnap = snap
					haveRetired = true
				}
			}
		} else {
			db.mmapLive[tx.mmapGen] = liveCount - 1
		}
	}
	db.mmapGenMu.Unlock()

	// Unlock the meta pages.
	db.metalock.Unlock()

	if haveRetired {
		if err := munmapSnapshot(retiredSnap); err != nil {
			db.Logger().Errorf("unmapping retired generation %d failed: %v", tx.mmapGen, err)
		}
	}

	// Merge statistics.
	if db.stats != nil {
		db.statlock.Lock()
		db.stats.OpenTxN--
		db.stats.TxStats.add(&tx.stats)
		db.statlock.Unlock()
	}
}

// RetiredMmapCount reports how many replaced mappings are still pinned by
// open read transactions (R2 MVCC observability for tests). It drains to
// zero once every reader that sampled a retired generation closes.
func (db *DB) RetiredMmapCount() int {
	db.mmapGenMu.Lock()
	defer db.mmapGenMu.Unlock()
	return len(db.mmapRetired)
}

// Update executes a function within the context of a read-write managed transaction.
// If no error is returned from the function then the transaction is committed.
// If an error is returned then the entire transaction is rolled back.
// Any error that is returned from the function or returned from the commit is
// returned from the Update() method.
//
// Attempting to manually commit or rollback within the function will cause a panic.
func (db *DB) Update(fn func(*Tx) error) error {
	t, err := db.Begin(true)
	if err != nil {
		return err
	}

	// Make sure the transaction rolls back in the event of a panic.
	defer func() {
		if t.db != nil {
			t.rollback()
		}
	}()

	// Mark as a managed tx so that the inner function cannot manually commit.
	t.managed = true

	// If an error is returned from the function then rollback and return error.
	err = fn(t)
	t.managed = false
	if err != nil {
		_ = t.Rollback()
		return err
	}

	return t.Commit()
}

// updateWindowed runs fn in a window-owned write tx (R4-001), the only
// writer the gate lets through while a window is open.
func (db *DB) updateWindowed(fn func(*Tx) error) error {
	t, err := db.beginRWTxInternal(true)
	if err != nil {
		return err
	}
	// Make sure the transaction rolls back in the event of a panic.
	defer func() {
		if t.db != nil {
			t.rollback()
		}
	}()
	// Mark as a managed tx so that the inner function cannot manually commit.
	t.managed = true
	// If an error is returned from the function then rollback and return error.
	err = fn(t)
	t.managed = false
	if err != nil {
		_ = t.Rollback()
		return err
	}

	return t.Commit()
}

// View executes a function within the context of a managed read-only transaction.
// Any error that is returned from the function is returned from the View() method.
//
// Attempting to manually rollback within the function will cause a panic.
func (db *DB) View(fn func(*Tx) error) error {
	t, err := db.Begin(false)
	if err != nil {
		return err
	}

	// Make sure the transaction rolls back in the event of a panic.
	defer func() {
		if t.db != nil {
			t.rollback()
		}
	}()

	// Mark as a managed tx so that the inner function cannot manually rollback.
	t.managed = true

	// If an error is returned from the function then pass it through.
	err = fn(t)
	t.managed = false
	if err != nil {
		_ = t.Rollback()
		return err
	}

	return t.Rollback()
}

// Batch calls fn as part of a batch. It behaves similar to Update,
// except:
//
// 1. concurrent Batch calls can be combined into a single Bolt
// transaction.
//
// 2. the function passed to Batch may be called multiple times,
// regardless of whether it returns error or not.
//
// This means that Batch function side effects must be idempotent and
// take permanent effect only after a successful return is seen in
// caller.
//
// R5 group-commit (S1+S4, opción A WAL-aware): the grouped calls run in
// one Update, so the group pays exactly 1 WAL-fsync + 1 meta-fsync when
// sync is enabled (0 when DB.NoSync is set, which governs both files)
// and appends exactly 1 WAL commit record per group with no format
// change. The batch never holds the writer lock while waiting for
// followers, and the metalock/mmaplock order is unchanged.
//
// The maximum batch size and delay can be adjusted with DB.MaxBatchSize
// and DB.MaxBatchDelay, respectively.
//
// Batch is only useful when there are multiple goroutines calling it.
func (db *DB) Batch(fn func(*Tx) error) error {
	errCh := make(chan error, 1)

	db.batchMu.Lock()
	if (db.batch == nil) || (db.batch != nil && len(db.batch.calls) >= db.MaxBatchSize) {
		// There is no existing batch, or the existing batch is full; start a new one.
		db.batch = &batch{
			db: db,
		}
		db.batch.timer = time.AfterFunc(db.MaxBatchDelay, db.batch.trigger)
	}
	db.batch.calls = append(db.batch.calls, call{fn: fn, err: errCh})
	if len(db.batch.calls) >= db.MaxBatchSize {
		// wake up batch, it's ready to run
		go db.batch.trigger()
	}
	db.batchMu.Unlock()

	err := <-errCh
	if err == trySolo {
		err = db.Update(fn)
	}
	return err
}

// BulkPair is one key/value insertion for DB.BulkPut (T1 sequential
// bulk path, S1+S2). Keys and values follow the same rules as
// Bucket.Put: blank keys and oversized keys/values fail the batch.
type BulkPair struct {
	Key   []byte
	Value []byte
}

// BulkReport counts the batches and keys a DB.BulkPut call committed.
// On error it describes the durable prefix: batches before the failing
// one are committed, the failing batch is rolled back, later pairs are
// never attempted.
type BulkReport struct {
	CommittedBatches int
	CommittedKeys    int
}

// BulkPut writes pairs into bucketName in sequential batches of at most
// batchSize keys, committing one read-write transaction per batch (T1,
// S1+S2+S4). A sequential caller issuing one Update per row pays one
// commit per row (spill + data+WAL double write + 2 fsyncs + full
// freelist per commit); BulkPut pays one commit per batchSize rows, so
// throughput and bytes-to-OS scale with the batch count, not the row
// count. Unlike Batch, it needs no concurrent callers: a single
// sequential bursty loader amortizes the same way, which also lowers
// steady-state p99 by shrinking per-write commit work.
//
// Fail-closed: the bucket must already exist (missing bucket returns
// ErrBucketNotFound before writing anything); a Put failure rolls back
// its batch and aborts with the durable prefix in the returned report.
// Durability is unchanged: every batch commits through Update/Commit,
// so DB.NoSync governs BulkPut exactly as it governs Update (T4 owns
// any NoSync change, not this path). That means with global NoSync on,
// every batch this call reports as committed can still be lost on
// process kill or power loss, with no final sync. For a fast bulk load
// that stays durable, keep NoSync off and use BulkPutNoSync instead.
// For append-only bulk loads, set
// Bucket.FillPercent to the AppendOnlyFillPercent preset inside each write
// transaction before the Puts (see bucket.go for when to prefer the denser
// option): fuller pages split later, so the load allocates fewer pages and
// the file grows less (steady-state reads pay no penalty; the default stays
// best for random writes). FillPercent is per-Tx and
// non-persisted, so every bulk transaction must set it again.
//
// A non-positive batchSize selects DefaultBulkBatchSize. An empty pairs
// slice is a no-op returning a zero report and nil error.
func (db *DB) BulkPut(bucketName []byte, pairs []BulkPair, batchSize int) (BulkReport, error) {
	return db.bulkPut(bucketName, pairs, batchSize, db.Update)
}

// bulkPut runs the BulkPut batches with commit (R4-001: BulkPutNoSync
// passes the window-owned path, plain BulkPut passes Update).
func (db *DB) bulkPut(bucketName []byte, pairs []BulkPair, batchSize int, commit func(func(*Tx) error) error) (BulkReport, error) {
	var report BulkReport
	if db == nil {
		return report, berrors.ErrDatabaseNotOpen
	}
	if len(bucketName) == 0 {
		return report, berrors.ErrBucketNameRequired
	}
	if len(pairs) == 0 {
		return report, nil
	}
	if batchSize <= 0 {
		batchSize = common.DefaultBulkBatchSize
	}
	for start := 0; start < len(pairs); start += batchSize {
		end := start + batchSize
		if end > len(pairs) {
			end = len(pairs)
		}
		chunk := pairs[start:end]
		commitError := commit(func(tx *Tx) error {
			bucket := tx.Bucket(bucketName)
			if bucket == nil {
				return berrors.ErrBucketNotFound
			}
			for _, pair := range chunk {
				if putError := bucket.Put(pair.Key, pair.Value); putError != nil {
					return putError
				}
			}
			return nil
		})
		if commitError != nil {
			return report, fmt.Errorf("gneiss: bulk put batch %d failed: %w", report.CommittedBatches, commitError)
		}
		report.CommittedBatches++
		report.CommittedKeys += len(chunk)
		if db.stats != nil {
			db.statlock.Lock()
			db.stats.BulkPutBatches++
			db.stats.BulkPutKeys += len(chunk)
			db.statlock.Unlock()
		}
	}
	return report, nil
}

// ErrNoSyncWindowActive fails steady writes racing an open window (R4-001); retry after close.
var ErrNoSyncWindowActive = errors.New("gneiss: nosync window active")

// WithNoSyncWindow runs fn inside a bounded opt-in NoSync window (T4,
// S1+S3+S4; frozen design: open the window, run fn, close it with defer,
// then run the mandatory epilogue A).
//
// The window never flips the global DB.NoSync; it marks its own bulk
// commits per-tx, so steady commits keep syncing exactly as before. The
// steady path (Update/View/Batch/plain BulkPut) never opens this window;
// only bursty bulk callers opt in per call (BulkPutNoSync, or a Load
// routine wrapping its own batches in another package).
//
// Durability warning: a nil error from a bulk commit inside the window
// reports only that bytes reached the OS; it is NOT durable against
// kill -9 or power loss. Durability is promised only after
// WithNoSyncWindow (or BulkPutNoSync) itself returns nil, which means the
// mandatory epilogue A ran: data-file Sync + WAL-file sync + CheckpointWAL.
// A reopen after a nil return observes everything fn committed; anything
// less than that (kill -9 mid-window, fn error, epilogue error) promises
// nothing beyond the pre-window prefix.
//
// Contrast with global NoSync: the global flag skips fsync on every commit
// with no window, no final sync, and no recovery promise, so every commit
// it reports as ok can be lost on process kill or power loss. This window
// is the honest path for speed: it skips fsync only inside this one call
// and then syncs before returning nil.
//
// Fail-closed: with a write transaction active the window never opens and
// fn never runs (error citing the active write transaction, flag
// untouched); if a writer is active when the window closes, the epilogue
// fails closed with the same error instead of syncing or checkpointing
// underneath it. CheckpointWAL keeps its own identical guard.
//
// What this never touches (frozen): the commit order data->WAL+fsync->
// meta+fsync (tx.go writeMeta), the unconditional tmp.Sync in WAL Truncate
// (wal.go), IgnoreNoSync/openbsd handling, the fail-closed rwtx guard of
// the checkpoint itself, best-effort syncDir, Batch merging, and the
// freelist write path. NoSync still governs both files outside the
// epilogue, which fsyncs unconditionally on purpose.
//
// Concurrency (R4-001): an open window fails steady writers closed at
// begin with ErrNoSyncWindowActive; BulkPutNoSync commits normally.
// Retry the steady write after the window closes; it commits fully synced.
func (db *DB) WithNoSyncWindow(fn func() error) error {
	if db == nil {
		return berrors.ErrDatabaseNotOpen
	}
	if fn == nil {
		return fmt.Errorf("gneiss: nosync window: nil function")
	}
	db.metalock.Lock()
	if db.rwtx != nil || db.noSyncWindow.Load() {
		db.metalock.Unlock()
		return fmt.Errorf("gneiss: nosync window: active write transaction")
	}
	// R4-001: set the window under metalock with the rwtx check; DB.NoSync
	// is never flipped, bulk speed comes from per-tx marking in writeMeta.
	db.noSyncWindow.Store(true)
	db.metalock.Unlock()
	defer db.noSyncWindow.Store(false) // panic backstop: never wedge steady writers
	fnErr := fn()
	db.noSyncWindow.Store(false)
	if epilogueErr := db.noSyncEpilogue(); epilogueErr != nil {
		if fnErr != nil {
			return fmt.Errorf("gneiss: nosync window: %v; epilogue: %w", fnErr, epilogueErr)
		}
		return epilogueErr
	}
	return fnErr
}

// noSyncEpilogue is the mandatory T4 epilogue A: fail closed on an active
// writer, then data-file Sync, then WAL-file sync, then CheckpointWAL. It
// runs on the restored flag so CheckpointWAL keeps the caller-visible
// NoSync semantics, while the two explicit syncs are unconditional: after
// a nil return, everything committed before the epilogue is durable.
func (db *DB) noSyncEpilogue() error {
	db.metalock.Lock()
	active := db.rwtx != nil
	db.metalock.Unlock()
	if active {
		return fmt.Errorf("gneiss: nosync epilogue: active write transaction")
	}
	if err := db.Sync(); err != nil {
		return fmt.Errorf("gneiss: nosync epilogue data sync: %w", err)
	}
	if err := db.syncWALFile(); err != nil {
		return fmt.Errorf("gneiss: nosync epilogue wal sync: %w", err)
	}
	if err := db.CheckpointWAL(); err != nil {
		return fmt.Errorf("gneiss: nosync epilogue checkpoint: %w", err)
	}
	return nil
}

// syncWALFile fsyncs the WAL sidecar file. The WAL writer handle keeps its
// file descriptor private and exposes no Sync, and CheckpointWAL only
// syncs when it actually rewrites, so the epilogue syncs the sidecar
// through a second descriptor opened write-only (an fsync flushes the file,
// not the descriptor; Windows refuses Sync on a read-only handle). A nil
// WAL (read-only handle) or a missing sidecar is a no-op success.
func (db *DB) syncWALFile() error {
	if db.wal == nil {
		return nil
	}
	open := db.openFile
	if open == nil {
		open = os.OpenFile
	}
	f, err := open(db.walPath(), os.O_WRONLY, 0o600)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("gneiss: nosync epilogue wal open %s: %w", db.walPath(), err)
	}
	defer func() { _ = f.Close() }()
	if err := f.Sync(); err != nil {
		return fmt.Errorf("gneiss: nosync epilogue wal sync %s: %w", db.walPath(), err)
	}
	return nil
}

// BulkPutNoSync writes pairs into bucketName exactly like BulkPut (same
// batching, same fail-closed per-batch semantics, same stats) but commits
// the batches inside a WithNoSyncWindow: one bounded NoSync stretch plus
// the mandatory epilogue A (data Sync + WAL sync + CheckpointWAL).
//
// Opt-in per call: plain BulkPut/Update/Batch never open the window, so
// the steady path is untouched. The durability contract is the window's:
// nil return means the epilogue ran and close/reopen observes every
// reported key; a nil per-batch Commit inside the window alone means
// nothing for kill -9 survival. The global NoSync flag is untouched.
//
// Contrast with global NoSync: the global flag leaves every ok commit
// losable on process kill or power loss, with no window and no final sync.
// Prefer this opt-in call over flipping the global flag: it is fast only
// inside this call and durable once it returns nil.
func (db *DB) BulkPutNoSync(bucketName []byte, pairs []BulkPair, batchSize int) (BulkReport, error) {
	var report BulkReport
	if db == nil {
		return report, berrors.ErrDatabaseNotOpen
	}
	err := db.WithNoSyncWindow(func() error {
		var bulkErr error
		report, bulkErr = db.bulkPut(bucketName, pairs, batchSize, db.updateWindowed)
		return bulkErr
	})
	if err != nil {
		return report, err
	}
	return report, nil
}

type call struct {
	fn  func(*Tx) error
	err chan<- error
}

type batch struct {
	db    *DB
	timer *time.Timer
	start sync.Once
	calls []call
}

// trigger runs the batch if it hasn't already been run.
func (b *batch) trigger() {
	b.start.Do(b.run)
}

// run performs the transactions in the batch and communicates results
// back to DB.Batch.
func (b *batch) run() {
	b.db.batchMu.Lock()
	b.timer.Stop()
	// Make sure no new work is added to this batch, but don't break
	// other batches.
	if b.db.batch == b {
		b.db.batch = nil
	}
	b.db.batchMu.Unlock()

retry:
	for len(b.calls) > 0 {
		var failIdx = -1
		err := b.db.Update(func(tx *Tx) error {
			for i, c := range b.calls {
				if err := safelyCall(c.fn, tx); err != nil {
					failIdx = i
					return err
				}
			}
			return nil
		})

		if failIdx >= 0 {
			// take the failing transaction out of the batch. it's
			// safe to shorten b.calls here because db.batch no longer
			// points to us, and we hold the mutex anyway.
			c := b.calls[failIdx]
			b.calls[failIdx], b.calls = b.calls[len(b.calls)-1], b.calls[:len(b.calls)-1]
			// tell the submitter re-run it solo, continue with the rest of the batch
			c.err <- trySolo
			continue retry
		}

		// pass success, or bolt internal errors, to all callers
		for _, c := range b.calls {
			c.err <- err
		}
		break retry
	}
}

// trySolo is a special sentinel error value used for signaling that a
// transaction function should be re-run. It should never be seen by
// callers.
var trySolo = errors.New("batch function returned an error and should be re-run solo")

type panicked struct {
	reason interface{}
}

func (p panicked) Error() string {
	if err, ok := p.reason.(error); ok {
		return err.Error()
	}
	return fmt.Sprintf("panic: %v", p.reason)
}

func safelyCall(fn func(*Tx) error, tx *Tx) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = panicked{p}
		}
	}()
	return fn(tx)
}

// Sync executes fdatasync() against the database file handle.
//
// This is not necessary under normal operation, however, if you use NoSync
// then it allows you to force the database file to sync against the disk.
func (db *DB) Sync() (err error) {
	if lg := db.Logger(); lg != discardLogger {
		lg.Debugf("Syncing Gneiss db (%s)", db.path)
		defer func() {
			if err != nil {
				lg.Errorf("[GOOS: %s, GOARCH: %s] syncing Gneiss db (%s) failed: %v", runtime.GOOS, runtime.GOARCH, db.path, err)
			} else {
				lg.Debugf("Syncing Gneiss db (%s) successfully", db.path)
			}
		}()
	}

	return fdatasync(db)
}

// Stats retrieves ongoing performance stats for the database.
// This is only updated when a transaction closes.
func (db *DB) Stats() Stats {
	var s Stats
	if db.stats != nil {
		db.statlock.RLock()
		s = *db.stats
		db.statlock.RUnlock()
	}
	return s
}

// This is for internal access to the raw data bytes from the C cursor, use
// carefully, or not at all.
func (db *DB) Info() *Info {
	common.Assert(db.data != nil, "database file isn't correctly mapped")
	return &Info{uintptr(unsafe.Pointer(&db.data[0])), db.pageSize}
}

// page retrieves a page reference from the mmap based on the current page size.
func (db *DB) page(id common.Pgid) *common.Page {
	pos := id * common.Pgid(db.pageSize)
	return (*common.Page)(unsafe.Pointer(&db.data[pos]))
}

// prefetchChildren hints to the kernel that the children of the given branch
// page are about to be read, so that it can start reading all of them from
// disk right away rather than one after the other as they are accessed. That
// includes the overflow pages of the children that are read. It does nothing
// for any other type of page. No page at or beyond the given high water mark
// is looked at.
func (db *DB) prefetchChildren(p *common.Page, hwm common.Pgid) {
	// There is no point in locating the pages if the kernel can't be told
	// about them.
	if !prefetchSupported {
		return
	}

	if !p.IsBranchPage() || p.Count() == 0 {
		return
	}

	// Children that are next to each other in the file are requested with
	// a single call.
	first := p.BranchPageElement(0).Pgid()
	last := first
	for i := uint16(1); i < p.Count(); i++ {
		id := p.BranchPageElement(i).Pgid()
		if id == last+1 {
			last = id
			continue
		}

		db.prefetchPages(first, last)
		first, last = id, id
	}
	db.prefetchPages(first, last)

	// Whether a child has overflow pages is only known from its header,
	// which is being read by now. Request these before any of the
	// children is visited, so that they are read at the same time too.
	//
	// The children haven't been verified yet. The mmap can be larger than
	// the file, so only pages below the high water mark are safe to read.
	limit := common.Pgid(db.datasz / db.pageSize)
	if hwm < limit {
		limit = hwm
	}
	for i := uint16(0); i < p.Count(); i++ {
		id := p.BranchPageElement(i).Pgid()
		if id >= limit {
			continue
		}

		// The overflow pages of a child are located by its id, so don't
		// go by a header with another one. They have to be below the
		// high water mark as well.
		child := db.page(id)
		if child.Id() != id || uint64(child.Overflow()) >= uint64(limit-id) {
			continue
		}
		forEachOverflowRead(child, db.pageSize, db.prefetchPages)
	}
}

// forEachOverflowRead calls fn with every range of overflow pages of the
// given page that is read when the freelist is reconstructed. For a branch
// page that is all of them. For a leaf page it is only those that hold a key
// or a bucket, the rest of the values is not looked at.
func forEachOverflowRead(p *common.Page, pageSize int, fn func(first, last common.Pgid)) {
	overflow := common.Pgid(p.Overflow())
	if overflow == 0 || pageSize <= 0 {
		return
	}

	if p.IsBranchPage() {
		fn(p.Id()+1, p.Id()+overflow)
		return
	}
	if !p.IsLeafPage() {
		return
	}

	// Don't read elements from beyond the page if its count is corrupt.
	elements := uint64(common.PageHeaderSize) + uint64(p.Count())*uint64(common.LeafPageElementSize)
	if elements > (uint64(overflow)+1)*uint64(pageSize) {
		return
	}

	// The elements are stored in order, so remembering the last page that
	// was reported is enough to not report a page twice.
	//
	// The offsets are computed with 64 bits, the sizes of a corrupt
	// element could make them wrap around with less.
	//
	// Pages that are next to each other are reported as a single range.
	var reported, pendingFirst, pendingLast common.Pgid
	base := uintptr(unsafe.Pointer(p))
	for i := uint16(0); i < p.Count(); i++ {
		elem := p.LeafPageElement(i)
		size := uint64(elem.Ksize())
		if elem.IsBucketEntry() {
			size += uint64(elem.Vsize())
		}
		if size == 0 {
			continue
		}

		start := uint64(uintptr(unsafe.Pointer(elem))-base) + uint64(elem.Pos())
		first := common.Pgid(start / uint64(pageSize))
		last := common.Pgid((start + size - 1) / uint64(pageSize))
		if first <= reported {
			first = reported + 1
		}
		if last > overflow {
			last = overflow
		}
		if first > last {
			continue
		}

		reported = last
		if pendingLast != 0 && first == pendingLast+1 {
			pendingLast = last
			continue
		}

		if pendingLast != 0 {
			fn(p.Id()+pendingFirst, p.Id()+pendingLast)
		}
		pendingFirst, pendingLast = first, last
	}
	if pendingLast != 0 {
		fn(p.Id()+pendingFirst, p.Id()+pendingLast)
	}
}

// prefetchPages hints to the kernel that the given range of pages is about to
// be read.
func (db *DB) prefetchPages(first, last common.Pgid) {
	start, end, ok := prefetchRange(first, last, db.pageSize, os.Getpagesize(), db.datasz)
	if !ok {
		return
	}

	madviseWillNeed(db.data[start:end:end])
}

// prefetchRange returns the range of bytes within a mmap of the given size
// that holds the given range of pages. The range is widened to start and end
// at boundaries of OS pages, which can be larger than the pages of a database.
func prefetchRange(first, last common.Pgid, pageSize, osPageSize, mmapSize int) (int, int, bool) {
	if first > last || pageSize <= 0 || osPageSize <= 0 {
		return 0, 0, false
	}

	// Don't touch anything beyond the mmap. That also takes care of page
	// ids that are too large for the offsets below to be computed.
	if uint64(last) >= uint64(mmapSize)/uint64(pageSize) {
		return 0, 0, false
	}

	start := int(first) * pageSize
	end := (int(last) + 1) * pageSize

	// The end is limited to the mmap before it is rounded up, since it
	// could overflow otherwise.
	start -= start % osPageSize
	if rem := end % osPageSize; rem != 0 {
		if add := osPageSize - rem; add > mmapSize-end {
			end = mmapSize
		} else {
			end += add
		}
	}

	return start, end, true
}

// pageInBuffer retrieves a page reference from a given byte array based on the current page size.
func (db *DB) pageInBuffer(b []byte, id common.Pgid) *common.Page {
	return (*common.Page)(unsafe.Pointer(&b[id*common.Pgid(db.pageSize)]))
}

// meta retrieves the current meta page reference.
func (db *DB) meta() *common.Meta {
	// We have to return the meta with the highest txid which doesn't fail
	// validation. Otherwise, we can cause errors when in fact the database is
	// in a consistent state. metaA is the one with the higher txid.
	metaA := db.meta0
	metaB := db.meta1
	if db.meta1.Txid() > db.meta0.Txid() {
		metaA = db.meta1
		metaB = db.meta0
	}

	// Use higher meta page if valid. Otherwise, fallback to previous, if valid.
	if err := metaA.Validate(); err == nil {
		return metaA
	} else if err := metaB.Validate(); err == nil {
		return metaB
	}

	// This should never be reached, because both meta1 and meta0 were validated
	// on mmap() and we do fsync() on every write.
	panic("gneiss.DB.meta(): invalid meta pages")
}

// allocate returns a contiguous block of memory starting at a given page.
func (db *DB) allocate(txid common.Txid, count int) (*common.Page, error) {
	// Allocate a temporary buffer for the page.
	var buf []byte
	if count == 1 {
		buf = db.pagePool.Get().([]byte)
	} else {
		buf = make([]byte, count*db.pageSize)
	}
	p := (*common.Page)(unsafe.Pointer(&buf[0]))
	p.SetOverflow(uint32(count - 1))

	// Use pages from the freelist if they are available.
	p.SetId(db.freelist.Allocate(txid, count))
	if p.Id() != 0 {
		return p, nil
	}

	// Resize mmap() if we're at the end.
	p.SetId(db.rwtx.meta.Pgid())
	var minsz = int((p.Id()+common.Pgid(count))+1) * db.pageSize
	if db.MaxSize > 0 {
		nextAllocSize := minsz
		nextMmapSize, err := db.mmapSize(minsz)
		if err != nil {
			return nil, fmt.Errorf("mmap size calculation error: %w", err)
		}
		if runtime.GOOS == "windows" {
			// nextAllocSize may not exactly match nextMmapSize.
			// On Windows, this mismatch may cause the file size to slightly exceed maxSize,
			// while it is harmless on other platforms.
			nextAllocSize = nextMmapSize
		} else {
			// On non-Windows platforms, the database file is only grown explicitly in grow calls.
			nextAllocSize = db.growSize(nextMmapSize, nextAllocSize)
		}
		if nextAllocSize > db.MaxSize {
			db.Logger().Errorf("[GOOS: %s, GOARCH: %s] maximum db size reached, minSize: %d (allocSize: %d), db.MaxSize: %d", runtime.GOOS, runtime.GOARCH, minsz, nextAllocSize, db.MaxSize)
			return nil, berrors.ErrMaxSizeReached
		}
	}
	if minsz >= db.datasz {
		if err := db.mmap(minsz); err != nil {
			if err == berrors.ErrMaxSizeReached {
				return nil, err
			} else {
				return nil, fmt.Errorf("mmap allocate error: %s", err)
			}
		}
	}

	// Move the page id high water mark.
	curPgid := db.rwtx.meta.Pgid()
	db.rwtx.meta.SetPgid(curPgid + common.Pgid(count))

	return p, nil
}

// grow grows the size of the database to the given sz.
func (db *DB) grow(sz int) error {
	// Ignore if the new size is less than available file size.
	lg := db.Logger()
	fileSize, err := db.fileSize()
	if err != nil {
		lg.Errorf("getting file size failed: %v", err)
		return err
	}
	if sz <= fileSize {
		return nil
	}

	sz = db.growSize(db.datasz, sz)

	// Truncate and fsync to ensure file size metadata is flushed.
	// https://github.com/boltdb/bolt/issues/284
	if !db.NoGrowSync && !db.readOnly {
		if runtime.GOOS != "windows" {
			// gofail: var resizeFileError string
			// return errors.New(resizeFileError)
			if err := db.file.Truncate(int64(sz)); err != nil {
				lg.Errorf("[GOOS: %s, GOARCH: %s] truncating file failed, size: %d, db.datasz: %d, error: %v", runtime.GOOS, runtime.GOARCH, sz, db.datasz, err)
				return fmt.Errorf("file resize error: %s", err)
			}
		}
		if err := db.file.Sync(); err != nil {
			lg.Errorf("[GOOS: %s, GOARCH: %s] syncing file failed, db.datasz: %d, error: %v", runtime.GOOS, runtime.GOARCH, db.datasz, err)
			return fmt.Errorf("file sync error: %s", err)
		}
		if db.Mlock {
			// unlock old file and lock new one
			if err := db.mrelock(fileSize, sz); err != nil {
				return fmt.Errorf("mlock/munlock error: %s", err)
			}
		}
	}

	return nil
}

func (db *DB) growSize(mmapSize, growSize int) int {
	// If the data is smaller than the alloc size then only allocate what's needed.
	// Once it goes over the allocation size then allocate in chunks.
	if mmapSize <= db.AllocSize {
		return mmapSize
	} else {
		return growSize + db.AllocSize
	}
}

func (db *DB) IsReadOnly() bool {
	return db.readOnly
}

func (db *DB) freepages() (fids []common.Pgid, err error) {
	tx, err := db.beginTx()
	if err != nil {
		return nil, fmt.Errorf("freepages: failed to open read only tx: %w", err)
	}
	defer func() {
		if rerr := tx.Rollback(); rerr != nil && err == nil {
			err = fmt.Errorf("freepages: failed to rollback tx: %w", rerr)
		}
	}()

	reachable := make(map[common.Pgid]*common.Page)
	nofreed := make(map[common.Pgid]bool)
	ech := make(chan error)

	go func() {
		defer close(ech)
		defer func() {
			if r := recover(); r != nil {
				ech <- fmt.Errorf("%v", r)
			}
		}()
		tx.recursivelyCheckBucket(tx.root, reachable, nofreed, HexKVStringer(), ech)
	}()
	// Drain every error so the walker is not left blocked on a send if we
	// return after the first finding.
	for e := range ech {
		if err == nil {
			err = fmt.Errorf("freepages: failed to get all reachable pages: %w", e)
		}
	}
	if err != nil {
		return nil, err
	}

	for i := common.Pgid(2); i < db.meta().Pgid(); i++ {
		if _, ok := reachable[i]; !ok {
			fids = append(fids, i)
		}
	}
	return fids, nil
}

// newFreelist returns the single supported freelist backend (hashmap).
// The array backend was removed (see odd/tasks/gneiss-freelist-drop-array.md);
// FreelistType, FreelistArrayType and FreelistMapType no longer exist.
func newFreelist() fl.Interface {
	return fl.NewHashMapFreelist()
}

// Options represents the options that can be set when opening a database.
type Options struct {
	// Timeout is the amount of time to wait to obtain a file lock.
	// When set to zero it will wait indefinitely.
	Timeout time.Duration

	// Sets the DB.NoGrowSync flag before memory mapping the file.
	NoGrowSync bool

	// Do not sync freelist to disk. This improves the database write performance
	// under normal operation, but requires a full database re-sync during recovery.
	NoFreelistSync bool

	// PreLoadFreelist sets whether to load the free pages when opening
	// the db file. Note when opening db in write mode, bbolt will always
	// load the free pages.
	PreLoadFreelist bool

	// Open database in read-only mode. Uses flock(..., LOCK_SH |LOCK_NB) to
	// grab a shared lock (UNIX).
	ReadOnly bool

	// Sets the DB.MmapFlags flag before memory mapping the file.
	MmapFlags int

	// InitialMmapSize is the initial mmap size of the database
	// in bytes. Read transactions won't block write transaction
	// if the InitialMmapSize is large enough to hold database mmap
	// size. (See DB.Begin for more information)
	//
	// If <=0, the initial map size is 0.
	// If initialMmapSize is smaller than the previous database size,
	// it takes no effect.
	//
	// Note: On Windows, due to platform limitations, the database file size
	// will be immediately resized to match `InitialMmapSize` (aligned to page size)
	// when the DB is opened. On non-Windows platforms, the file size will grow
	// dynamically based on the actual amount of written data, regardless of `InitialMmapSize`.
	// Refer to https://github.com/etcd-io/bbolt/issues/378#issuecomment-1378121966.
	InitialMmapSize int

	// PageSize overrides the default OS page size.
	PageSize int

	// MaxSize sets the maximum size of the data file. A value <= 0 means no limit.
	MaxSize int

	// NoSync sets the initial value of DB.NoSync. Normally this can just be
	// set directly on the DB itself when returned from Open(), but this option
	// is useful in APIs which expose Options but not the underlying DB.
	//
	// Deprecated: global NoSync leaves every commit that returns nil losable
	// on process kill or power loss, with no bounded window and no final
	// sync. For one bulk load, keep NoSync off and use WithNoSyncWindow or
	// BulkPutNoSync instead: they skip fsync only inside one call and then
	// sync before returning nil, so a nil return means a reopen observes
	// everything committed. This option is kept for backward compatibility
	// and is still honored; there is no removal and no runtime refusal.
	NoSync bool

	// OpenFile is used to open files. It defaults to os.OpenFile. This option
	// is useful for writing hermetic tests.
	OpenFile func(string, int, os.FileMode) (*os.File, error)

	// Mlock locks database file in memory when set to true.
	// It prevents potential page faults, however
	// used memory can't be reclaimed. (UNIX only)
	Mlock bool

	// MaxReleaseBatch caps how many pending txids a single ReleasePendingPages
	// call sweeps (R2 GC-A knob, opt-in tuning against file growth).
	// 0 selects DefaultMaxReleaseBatch (64, preserved); a positive value
	// sets it; a negative value disables batching. Durability is untouched.
	MaxReleaseBatch int

	// AllocSize is the growth chunk in bytes allocated when the database
	// needs new pages (opt-in tuning). 0 or negative selects
	// DefaultAllocSize (16MiB, preserved); a positive value sets the chunk
	// verbatim. Larger chunks amortize truncate/fsync on bursty loads with
	// a larger file; smaller chunks keep the file tighter. Durability is
	// untouched: NoSync and NoFreelistSync stay as the caller left them.
	AllocSize int

	// Logger is the logger used for gneiss.
	Logger Logger

	// NoStatistics turns off statistics collection, Stats method will
	// return empty structure in this case. This can be beneficial for
	// performance under high-concurrency read-only transactions.
	NoStatistics bool

	// skipSchemaCheck bypasses the schema version gate in Open. It is
	// unexported: only Upgrade sets it on its internal open.
	skipSchemaCheck bool
}

func (o *Options) String() string {
	if o == nil {
		return "{}"
	}

	return fmt.Sprintf("{Timeout: %s, NoGrowSync: %t, NoFreelistSync: %t, PreLoadFreelist: %t, ReadOnly: %t, MmapFlags: %x, InitialMmapSize: %d, PageSize: %d, MaxSize: %d, NoSync: %t, OpenFile: %p, Mlock: %t, MaxReleaseBatch: %d, AllocSize: %d, Logger: %p, NoStatistics: %t}",
		o.Timeout, o.NoGrowSync, o.NoFreelistSync, o.PreLoadFreelist, o.ReadOnly, o.MmapFlags, o.InitialMmapSize, o.PageSize, o.MaxSize, o.NoSync, o.OpenFile, o.Mlock, o.MaxReleaseBatch, o.AllocSize, o.Logger, o.NoStatistics)

}

// DefaultOptions represent the options used if nil options are passed into Open().
// No timeout is used which will cause Bolt to wait indefinitely for a lock.
var DefaultOptions = &Options{
	Timeout:    0,
	NoGrowSync: false,
}

// Stats represents statistics about the database.
type Stats struct {
	// Put `TxStats` at the first field to ensure it's 64-bit aligned. Note
	// that the first word in an allocated struct can be relied upon to be
	// 64-bit aligned. Refer to https://pkg.go.dev/sync/atomic#pkg-note-BUG.
	// Also refer to discussion in https://github.com/etcd-io/bbolt/issues/577.
	TxStats TxStats // global, ongoing stats.

	// Freelist stats
	FreePageN     int // total number of free pages on the freelist
	PendingPageN  int // total number of pending pages on the freelist
	FreeAlloc     int // total bytes allocated in free pages
	FreelistInuse int // total bytes used by the freelist

	// Transaction stats
	TxN     int // total number of started read transactions
	OpenTxN int // number of currently open read transactions

	// Bulk-load stats (T1 sequential bulk path, S1+S2+S4 observability).
	// Cumulative counters, only updated by successful BulkPut batches;
	// use Sub to diff two snapshots around a bulk load.
	BulkPutBatches int // total number of committed BulkPut batches
	BulkPutKeys    int // total number of committed BulkPut keys
}

// Sub calculates and returns the difference between two sets of database stats.
// This is useful when obtaining stats at two different points and time and
// you need the performance counters that occurred within that time span.
func (s *Stats) Sub(other *Stats) Stats {
	if other == nil {
		return *s
	}
	var diff Stats
	diff.FreePageN = s.FreePageN
	diff.PendingPageN = s.PendingPageN
	diff.FreeAlloc = s.FreeAlloc
	diff.FreelistInuse = s.FreelistInuse
	diff.TxN = s.TxN - other.TxN
	diff.TxStats = s.TxStats.Sub(&other.TxStats)
	diff.BulkPutBatches = s.BulkPutBatches - other.BulkPutBatches
	diff.BulkPutKeys = s.BulkPutKeys - other.BulkPutKeys
	return diff
}

type Info struct {
	Data     uintptr
	PageSize int
}
