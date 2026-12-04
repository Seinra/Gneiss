// Package wal implements the R1 durability sidecar for Gneiss (S1).
//
// A WAL commit is a frame (dirty page images) immediately followed by a
// commit record (raw meta page bytes). Recovery replays the committed pairs
// whose transaction ID is newer than the meta page found on disk.
//
// Layout (all integers little-endian, checksums FNV-1a 64):
//
//	frame:  magic u32 | transactionID u64 | pageCount u32 | checksum u64
//	        per page: pgid u64 | overflow u32 | bytes[(overflow+1)*pageSize]
//	commit: magic u32 | transactionID u64 | metaLength u32 | meta bytes | checksum u64
//
// The frame checksum covers transactionID, pageCount and every page image.
// The commit checksum covers transactionID and the meta page bytes.
//
// Scan rules: a frame is committed only when the immediately following
// record is its matching commit. A complete frame without a commit is an
// uncommitted tail (rollback, crash before the commit record) and is skipped
// cleanly. A truncated tail (short read at end of file) also stops cleanly.
// Fully present bytes that fail validation are corruption (ErrCorrupt) and
// fail closed: the WAL is purely additive, so refusing to replay is safe.
//
// Permissions: the WAL sidecar is created with mode 0600 intentionally and
// the library never widens it (there is no mode passthrough). The operator
// rule is: the database uid must own the directory and the sidecar, and the
// mode must stay owner-only. Reopen failures caused by ownership or mode
// surface as permission errors hinting at uid/mode; fix the ownership,
// never the library mode.
//
// Corruption runbook: a fully present record that fails validation fails
// closed (ErrCorrupt, with the record offset in the error) and recovery
// refuses to replay. Suspected bitrot is handled outside the library:
// restore the last known-good snapshot, then perform offline surgery on a
// copy (never on the live file); Truncate refuses a corrupt WAL for the
// same reason.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"

	berrors "github.com/Seinra/gneiss/errors"
)

// Magic values identifying WAL records on disk.
const (
	frameMagic  uint32 = 0x314C4157 // "WAL1" little-endian
	commitMagic uint32 = 0x314D4F43 // "COM1" little-endian
)

// Record layout sizes in bytes.
const (
	frameHeaderSize     = 4 + 8 + 4 + 8 // magic + transactionID + pageCount + checksum
	framePageHeaderSize = 8 + 4         // pgid + overflow
	commitHeaderSize    = 4 + 8 + 4     // magic + transactionID + metaLength
	commitChecksumSize  = 8
	magicSize           = 4
)

// Sanity caps bounding untrusted WAL bytes before allocation.
const (
	maxPagesPerFrame  = 1 << 20
	maxPagePayloadLen = 1 << 26 // 64 MiB per page image including overflow
	maxWALBytes       = 1 << 30 // 1 GiB; checkpoint (Truncate) keeps files far below
)

// ErrCorrupt reports fully present WAL bytes that fail validation.
// Callers must fail closed: refuse to replay rather than guess.
var ErrCorrupt = errors.New("wal: corrupt record")

// errShortBuffer reports a truncated tail: declared extents run past the
// available bytes. The scanner maps it to a clean stop, never an error.
var errShortBuffer = errors.New("wal: truncated record")

// PageEntry is one dirty page image: the page plus its overflow pages.
type PageEntry struct {
	Pgid     uint64
	Overflow uint32
	Bytes    []byte // exactly (Overflow+1)*pageSize bytes
}

// Committed is one fully committed WAL transaction.
type Committed struct {
	TransactionID uint64
	Pages         []PageEntry
	Meta          []byte // raw meta page bytes, exactly pageSize long
}

// frame is the decoded form of one WAL frame.
type frame struct {
	TransactionID uint64
	Pages         []PageEntry
}

func frameChecksum(transactionID uint64, pageCount uint32, pages []PageEntry) uint64 {
	hasher := fnv.New64a()
	var scratch [8]byte
	binary.LittleEndian.PutUint64(scratch[:], transactionID)
	_, _ = hasher.Write(scratch[:])
	binary.LittleEndian.PutUint32(scratch[:4], pageCount)
	_, _ = hasher.Write(scratch[:4])
	for _, page := range pages {
		binary.LittleEndian.PutUint64(scratch[:], page.Pgid)
		_, _ = hasher.Write(scratch[:])
		binary.LittleEndian.PutUint32(scratch[:4], page.Overflow)
		_, _ = hasher.Write(scratch[:4])
		_, _ = hasher.Write(page.Bytes)
	}
	return hasher.Sum64()
}

func commitChecksum(transactionID uint64, metaPage []byte) uint64 {
	hasher := fnv.New64a()
	var scratch [8]byte
	binary.LittleEndian.PutUint64(scratch[:], transactionID)
	_, _ = hasher.Write(scratch[:])
	_, _ = hasher.Write(metaPage)
	return hasher.Sum64()
}

// appendFrame encodes one frame onto dst.
func appendFrame(dst []byte, transactionID uint64, pages []PageEntry) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, frameMagic)
	dst = binary.LittleEndian.AppendUint64(dst, transactionID)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(pages)))
	dst = binary.LittleEndian.AppendUint64(dst, frameChecksum(transactionID, uint32(len(pages)), pages))
	for _, page := range pages {
		dst = binary.LittleEndian.AppendUint64(dst, page.Pgid)
		dst = binary.LittleEndian.AppendUint32(dst, page.Overflow)
		dst = append(dst, page.Bytes...)
	}
	return dst
}

// appendCommit encodes one commit record onto dst.
func appendCommit(dst []byte, transactionID uint64, metaPage []byte) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, commitMagic)
	dst = binary.LittleEndian.AppendUint64(dst, transactionID)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(metaPage)))
	dst = append(dst, metaPage...)
	dst = binary.LittleEndian.AppendUint64(dst, commitChecksum(transactionID, metaPage))
	return dst
}

// decodeFrame parses one frame at the start of buffer.
// It returns errShortBuffer when the declared extents run past buffer.
func decodeFrame(buffer []byte, pageSize int) (frame, int, error) {
	var decoded frame
	if pageSize <= 0 {
		return decoded, 0, fmt.Errorf("wal: invalid page size %d", pageSize)
	}
	if len(buffer) < frameHeaderSize {
		return decoded, 0, errShortBuffer
	}
	if magic := binary.LittleEndian.Uint32(buffer[0:4]); magic != frameMagic {
		return decoded, 0, fmt.Errorf("wal: bad frame magic %#x: %w", magic, ErrCorrupt)
	}
	transactionID := binary.LittleEndian.Uint64(buffer[4:12])
	pageCount := binary.LittleEndian.Uint32(buffer[12:16])
	storedChecksum := binary.LittleEndian.Uint64(buffer[16:24])
	if pageCount > maxPagesPerFrame {
		return decoded, 0, fmt.Errorf("wal: frame page count %d exceeds cap: %w", pageCount, ErrCorrupt)
	}
	decoded.TransactionID = transactionID
	decoded.Pages = make([]PageEntry, 0, pageCount)
	offset := frameHeaderSize
	for index := uint32(0); index < pageCount; index++ {
		if len(buffer)-offset < framePageHeaderSize {
			return decoded, 0, errShortBuffer
		}
		pgid := binary.LittleEndian.Uint64(buffer[offset : offset+8])
		overflow := binary.LittleEndian.Uint32(buffer[offset+8 : offset+12])
		dataLength := (uint64(overflow) + 1) * uint64(pageSize)
		if dataLength > maxPagePayloadLen {
			return decoded, 0, fmt.Errorf("wal: page payload %d exceeds cap: %w", dataLength, ErrCorrupt)
		}
		if uint64(len(buffer)-offset-framePageHeaderSize) < dataLength {
			return decoded, 0, errShortBuffer
		}
		pageBytes := buffer[offset+framePageHeaderSize : offset+framePageHeaderSize+int(dataLength)]
		decoded.Pages = append(decoded.Pages, PageEntry{Pgid: pgid, Overflow: overflow, Bytes: pageBytes})
		offset += framePageHeaderSize + int(dataLength)
	}
	if want := frameChecksum(transactionID, pageCount, decoded.Pages); want != storedChecksum {
		return decoded, 0, fmt.Errorf("wal: frame checksum mismatch for tx %d: %w", transactionID, ErrCorrupt)
	}
	return decoded, offset, nil
}

// decodeCommit parses one commit record at the start of buffer and requires
// it to match the given transaction ID. It returns errShortBuffer when the
// declared extents run past buffer.
func decodeCommit(buffer []byte, transactionID uint64, pageSize int) ([]byte, int, error) {
	if pageSize <= 0 {
		return nil, 0, fmt.Errorf("wal: invalid page size %d", pageSize)
	}
	if len(buffer) < commitHeaderSize {
		return nil, 0, errShortBuffer
	}
	if magic := binary.LittleEndian.Uint32(buffer[0:4]); magic != commitMagic {
		return nil, 0, fmt.Errorf("wal: bad commit magic %#x: %w", magic, ErrCorrupt)
	}
	recordTransactionID := binary.LittleEndian.Uint64(buffer[4:12])
	if recordTransactionID != transactionID {
		return nil, 0, fmt.Errorf("wal: commit tx %d follows frame tx %d: %w", recordTransactionID, transactionID, ErrCorrupt)
	}
	metaLength := binary.LittleEndian.Uint32(buffer[12:16])
	if int(metaLength) != pageSize {
		return nil, 0, fmt.Errorf("wal: commit meta length %d, want page size %d: %w", metaLength, pageSize, ErrCorrupt)
	}
	if len(buffer)-commitHeaderSize < pageSize+commitChecksumSize {
		return nil, 0, errShortBuffer
	}
	metaPage := buffer[commitHeaderSize : commitHeaderSize+pageSize]
	storedChecksum := binary.LittleEndian.Uint64(buffer[commitHeaderSize+pageSize : commitHeaderSize+pageSize+commitChecksumSize])
	if want := commitChecksum(transactionID, metaPage); want != storedChecksum {
		return nil, 0, fmt.Errorf("wal: commit checksum mismatch for tx %d: %w", transactionID, ErrCorrupt)
	}
	return metaPage, commitHeaderSize + pageSize + commitChecksumSize, nil
}

// scanCommitted decodes every committed record in data, in file order.
func scanCommitted(data []byte, pageSize int) ([]Committed, error) {
	records := make([]Committed, 0)
	position := 0
	for position < len(data) {
		if len(data)-position < magicSize {
			// Trailing stub: kill -9 mid-header. Clean stop.
			return records, nil
		}
		if magic := binary.LittleEndian.Uint32(data[position : position+magicSize]); magic != frameMagic {
			return records, fmt.Errorf("wal: record at offset %d is not a frame: %w", position, ErrCorrupt)
		}
		decoded, consumed, err := decodeFrame(data[position:], pageSize)
		if err != nil {
			if errors.Is(err, errShortBuffer) {
				return records, nil
			}
			return nil, fmt.Errorf("wal: record at offset %d: %w", position, err)
		}
		rest := data[position+consumed:]
		if len(rest) == 0 {
			// Complete frame, no commit record: uncommitted tail. Clean stop.
			return records, nil
		}
		if len(rest) >= magicSize && binary.LittleEndian.Uint32(rest[:magicSize]) == frameMagic {
			// Uncommitted frame followed by newer work: skip it cleanly.
			position += consumed
			continue
		}
		metaPage, commitConsumed, err := decodeCommit(rest, decoded.TransactionID, pageSize)
		if err != nil {
			if errors.Is(err, errShortBuffer) {
				return records, nil
			}
			return nil, fmt.Errorf("wal: record at offset %d: %w", position, err)
		}
		record := Committed{TransactionID: decoded.TransactionID, Meta: slices.Clone(metaPage)}
		record.Pages = make([]PageEntry, 0, len(decoded.Pages))
		for _, page := range decoded.Pages {
			record.Pages = append(record.Pages, PageEntry{
				Pgid:     page.Pgid,
				Overflow: page.Overflow,
				Bytes:    slices.Clone(page.Bytes),
			})
		}
		records = append(records, record)
		position += consumed + commitConsumed
	}
	return records, nil
}

// ReadCommitted returns every fully committed WAL transaction in file order.
func ReadCommitted(path string, pageSize int) ([]Committed, error) {
	if pageSize <= 0 {
		return nil, fmt.Errorf("wal: invalid page size %d", pageSize)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(data) > maxWALBytes {
		return nil, fmt.Errorf("wal: file %d bytes exceeds cap: %w", len(data), ErrCorrupt)
	}
	return scanCommitted(data, pageSize)
}

// ApplyCommitted writes committed records to the database file: every page
// image at pgid*pageSize, every meta page at slot (transactionID%2)*pageSize,
// then a single fsync covering the whole replay. Replay is idempotent:
// applying the same bytes twice is a no-op, so a crash mid-replay simply
// replays again on the next open.
func ApplyCommitted(file *os.File, pageSize int, records []Committed, doSync bool) error {
	if pageSize <= 0 {
		return fmt.Errorf("wal: invalid page size %d", pageSize)
	}
	ordered := slices.Clone(records)
	slices.SortFunc(ordered, func(left, right Committed) int {
		switch {
		case left.TransactionID < right.TransactionID:
			return -1
		case left.TransactionID > right.TransactionID:
			return 1
		default:
			return 0
		}
	})
	for _, record := range ordered {
		if len(record.Meta) != pageSize {
			return fmt.Errorf("wal: replay tx %d meta length %d, want %d: %w",
				record.TransactionID, len(record.Meta), pageSize, ErrCorrupt)
		}
		for _, page := range record.Pages {
			dataLength := (uint64(page.Overflow) + 1) * uint64(pageSize)
			if uint64(len(page.Bytes)) != dataLength {
				return fmt.Errorf("wal: replay tx %d page %d length %d, want %d: %w",
					record.TransactionID, page.Pgid, len(page.Bytes), dataLength, ErrCorrupt)
			}
			if page.Pgid > uint64(math.MaxInt64)/uint64(pageSize) {
				return fmt.Errorf("wal: replay tx %d page %d offset overflows: %w",
					record.TransactionID, page.Pgid, ErrCorrupt)
			}
			if err := writeFullAt(file, int64(page.Pgid)*int64(pageSize), page.Bytes); err != nil {
				return err
			}
		}
		metaOffset := int64(record.TransactionID%2) * int64(pageSize)
		if err := writeFullAt(file, metaOffset, record.Meta); err != nil {
			return err
		}
	}
	if doSync {
		if err := file.Sync(); err != nil {
			return fmt.Errorf("wal: replay sync failed: %w", err)
		}
	}
	return nil
}

func writeFullAt(file *os.File, offset int64, content []byte) error {
	written := 0
	for written < len(content) {
		count, err := file.WriteAt(content[written:], offset+int64(written))
		if err != nil {
			return fmt.Errorf("wal: write at offset %d failed: %w", offset+int64(written), err)
		}
		if count == 0 {
			return fmt.Errorf("wal: short write at offset %d", offset+int64(written))
		}
		written += count
	}
	return nil
}

// Writer is the WAL append side. It is safe for concurrent use; in practice
// all calls happen under the database writer lock, so the mutex is a leaf
// that never nests against database locks.
type Writer struct {
	mutex    sync.Mutex
	file     *os.File
	path     string
	openFile func(string, int, os.FileMode) (*os.File, error)
	pageSize int
	doSync   bool
	safeUpTo uint64
}

// OpenWriter opens (creating if needed) the WAL file for appends.
// doSync=false disables fsync after commit records (follows DB NoSync).
// A nil openFile defaults to os.OpenFile (hermetic tests inject a seam).
func OpenWriter(path string, pageSize int, doSync bool, openFile func(string, int, os.FileMode) (*os.File, error)) (*Writer, error) {
	if pageSize <= 0 {
		return nil, fmt.Errorf("wal: invalid page size %d", pageSize)
	}
	if openFile == nil {
		openFile = os.OpenFile
	}
	file, err := openFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("wal: open %s failed: %w", path, err)
	}
	return &Writer{file: file, path: path, openFile: openFile, pageSize: pageSize, doSync: doSync}, nil
}

// nilHandleError fails closed for calls on a nil or closed Writer: the
// handle is broken (failed post-rename reopen, or use after Close) and the
// database must be reopened. It reuses the shared ErrDatabaseNotOpen
// sentinel (no new sentinel) and cites the WAL path where one exists.
func nilHandleError(operation, path string) error {
	if path == "" {
		return fmt.Errorf("wal: %s: wal handle broken, reopen database: %w", operation, berrors.ErrDatabaseNotOpen)
	}
	return fmt.Errorf("wal: %s %s: wal handle broken, reopen database: %w", operation, path, berrors.ErrDatabaseNotOpen)
}

// reopenHintError wraps a post-rename reopen failure. Permission failures
// hint at the operator rule (check uid/mode); other errors pass through
// with the path cited and nothing deleted.
func reopenHintError(path string, err error) error {
	if os.IsPermission(err) {
		return fmt.Errorf("wal: truncate reopen %s failed (check uid/mode): %w", path, err)
	}
	return fmt.Errorf("wal: truncate reopen %s failed: %w", path, err)
}

// into the WAL file synchronously, so the caller may reuse its buffers after
// Append returns. No fsync happens here: durability comes from Commit.
func (writer *Writer) Append(transactionID uint64, pages []PageEntry) error {
	if writer == nil {
		return nilHandleError("append", "")
	}
	writer.mutex.Lock()
	defer writer.mutex.Unlock()
	if writer.file == nil {
		return nilHandleError("append", writer.path)
	}
	for _, page := range pages {
		wantLength := (uint64(page.Overflow) + 1) * uint64(writer.pageSize)
		if uint64(len(page.Bytes)) != wantLength {
			return fmt.Errorf("wal: append tx %d page %d length %d, want %d",
				transactionID, page.Pgid, len(page.Bytes), wantLength)
		}
	}
	encoded := appendFrame(nil, transactionID, pages)
	if _, err := writer.file.Write(encoded); err != nil {
		return fmt.Errorf("wal: append tx %d failed: %w", transactionID, err)
	}
	return nil
}

// Commit records the meta page of one transaction and fsyncs the WAL (unless
// opened with doSync=false). Only after Commit returns may the database meta
// page be written: order is always data → WAL+fsync → meta+fsync.
func (writer *Writer) Commit(transactionID uint64, metaPage []byte) error {
	if writer == nil {
		return nilHandleError("commit", "")
	}
	writer.mutex.Lock()
	defer writer.mutex.Unlock()
	if writer.file == nil {
		return nilHandleError("commit", writer.path)
	}
	if len(metaPage) != writer.pageSize {
		return fmt.Errorf("wal: commit tx %d meta length %d, want %d",
			transactionID, len(metaPage), writer.pageSize)
	}
	encoded := appendCommit(nil, transactionID, metaPage)
	if _, err := writer.file.Write(encoded); err != nil {
		return fmt.Errorf("wal: commit tx %d failed: %w", transactionID, err)
	}
	if writer.doSync {
		if err := writer.file.Sync(); err != nil {
			return fmt.Errorf("wal: commit tx %d sync failed: %w", transactionID, err)
		}
	}
	return nil
}

// SetDoSync updates whether Commit fsyncs. DB.NoSync is mutable after
// Open, so Tx.writeMeta refreshes it from the current DB flag before every
// commit. All commits run under the database writer lock, so the check and
// the Commit that follows it are atomic with respect to other commits.
func (writer *Writer) SetDoSync(doSync bool) {
	writer.mutex.Lock()
	defer writer.mutex.Unlock()
	writer.doSync = doSync
}

// MarkSafeUpTo records the transaction ID up to which the WAL may later be
// truncated. It performs no I/O by design (passive checkpoint mark, C2).
func (writer *Writer) MarkSafeUpTo(transactionID uint64) {
	writer.mutex.Lock()
	defer writer.mutex.Unlock()
	if transactionID > writer.safeUpTo {
		writer.safeUpTo = transactionID
	}
}

// SafeUpTo returns the last mark set by MarkSafeUpTo.
func (writer *Writer) SafeUpTo() uint64 {
	writer.mutex.Lock()
	defer writer.mutex.Unlock()
	return writer.safeUpTo
}

// Size reports the current WAL file size in bytes. The read is best-effort:
// a concurrent append may grow the file immediately after the stat. A nil
// or closed writer fails closed with the shared ErrDatabaseNotOpen sentinel
// (no new sentinel).
//
// Operators: Size is the checkpoint signal (see NeedsCheckpoint). The
// guidance is 256MiB by default with a caller-chosen threshold per
// workload; the library never logs or checkpoints by itself.
func (writer *Writer) Size() (uint64, error) {
	if writer == nil {
		return 0, nilHandleError("size", "")
	}
	writer.mutex.Lock()
	path := writer.path
	broken := writer.file == nil
	writer.mutex.Unlock()
	if broken {
		return 0, nilHandleError("size", path)
	}
	info, err := os.Stat(path)
	if err != nil {
		return 0, fmt.Errorf("wal: size %s failed: %w", path, err)
	}
	return uint64(info.Size()), nil
}

// NeedsCheckpoint reports whether Size has reached the given threshold in
// bytes. The threshold is caller-chosen (pin with tiny values in tests,
// never real GiBs); production guidance is 256MiB by default. There is no
// auto-truncate: the application decides when to call Truncate.
func (writer *Writer) NeedsCheckpoint(threshold uint64) (bool, error) {
	size, err := writer.Size()
	if err != nil {
		return false, err
	}
	return size >= threshold, nil
}

// Truncate drops every committed record with transactionID <= upTo and keeps
// the rest. It is explicit and runs outside the hot commit path. Rewriting a
// corrupt WAL is refused: fix or remove the file instead.
//
// The rewrite is atomic: the kept records are written to a tmp sidecar file
// (fsynced, then closed) while the original stays untouched, and only then
// does an atomic rename replace the original. A crash before the rename
// leaves the original intact; a crash after it leaves the fully fsynced
// replacement in place. The result file is byte-identical to the in-place
// rewrite it replaces.
func (writer *Writer) Truncate(upTo uint64) error {
	if writer == nil {
		return nilHandleError("truncate", "")
	}
	writer.mutex.Lock()
	defer writer.mutex.Unlock()
	if writer.file == nil {
		return nilHandleError("truncate", writer.path)
	}
	tmpPath := writer.path + ".tmp"
	// Best-effort cleanup of a stale tmp file from an interrupted
	// truncate. The error is ignored on purpose: a missing file is the
	// common case, and a surviving tmp surfaces at the tmp open below.
	_ = os.Remove(tmpPath)
	data, err := os.ReadFile(writer.path)
	if err != nil {
		return fmt.Errorf("wal: truncate read failed: %w", err)
	}
	records, err := scanCommitted(data, writer.pageSize)
	if err != nil {
		return fmt.Errorf("wal: truncate refused on corrupt WAL: %w", err)
	}
	kept := make([]Committed, 0, len(records))
	for _, record := range records {
		if record.TransactionID > upTo {
			kept = append(kept, record)
		}
	}
	if len(kept) == len(records) {
		return nil
	}
	var rebuilt []byte
	for _, record := range kept {
		rebuilt = appendFrame(rebuilt, record.TransactionID, record.Pages)
		rebuilt = appendCommit(rebuilt, record.TransactionID, record.Meta)
	}
	// The original is never touched until the rename below: every fallible
	// step before it fails with the WAL exactly as it was.
	tmpFile, err := writer.openFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("wal: truncate tmp open %s failed: %w", tmpPath, err)
	}
	if _, err := tmpFile.Write(rebuilt); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("wal: truncate tmp write %s failed: %w", tmpPath, err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("wal: truncate tmp sync %s failed: %w", tmpPath, err)
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("wal: truncate tmp close %s failed: %w", tmpPath, err)
	}
	if err := writer.file.Close(); err != nil {
		return fmt.Errorf("wal: truncate close failed: %w", err)
	}
	if err := os.Rename(tmpPath, writer.path); err != nil {
		// The rename never touched the original: reopen it untouched and
		// cite the tmp path so the stale file can be inspected.
		file, reopenErr := writer.openFile(writer.path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
		if reopenErr != nil {
			writer.file = nil
			_ = os.Remove(tmpPath)
			return fmt.Errorf("wal: truncate rename %s failed and %w: %v", tmpPath, reopenHintError(writer.path, reopenErr), err)
		}
		writer.file = file
		_ = os.Remove(tmpPath)
		return fmt.Errorf("wal: truncate rename %s failed: %w", tmpPath, err)
	}
	// Persist the rename itself; best-effort (see syncDir).
	_ = syncDir(filepath.Dir(writer.path))
	file, err := writer.openFile(writer.path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		writer.file = nil
		return reopenHintError(writer.path, err)
	}
	writer.file = file
	if writer.doSync {
		if err := writer.file.Sync(); err != nil {
			return fmt.Errorf("wal: truncate sync failed: %w", err)
		}
	}
	return nil
}

// syncDir fsyncs a directory so a freshly renamed file inside it survives
// a crash. Best-effort by design: on Windows it returns nil (NTFS journals
// metadata updates, so no directory fsync is needed); on POSIX it opens
// the directory and syncs it, and the caller ignores any error.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	dirFile, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := dirFile.Sync()
	closeErr := dirFile.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// Close closes the WAL file. Committed records were already fsynced.
func (writer *Writer) Close() error {
	writer.mutex.Lock()
	defer writer.mutex.Unlock()
	if writer.file == nil {
		return nil
	}
	err := writer.file.Close()
	writer.file = nil
	return err
}
