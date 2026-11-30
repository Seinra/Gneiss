// Package wal white-box unit tests (R1 T2, TDD).
//
// Behavior under test: frame encode/decode round-trip, corrupt checksum is a
// hard error, torn tail stops cleanly, uncommitted frames are skipped, replay
// applies pages plus meta bytes, truncate drops up to the safe point.
package wal

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const walUnitPageSize = 4096

func fillBytes(count int, seed byte) []byte {
	page := make([]byte, count)
	for index := range page {
		page[index] = seed + byte(index%251)
	}
	return page
}

func TestFrame_RoundTrip(t *testing.T) {
	tests := []struct {
		name          string
		transactionID uint64
		pages         []PageEntry
	}{
		{
			name:          "no pages",
			transactionID: 7,
			pages:         nil,
		},
		{
			name:          "single page",
			transactionID: 8,
			pages: []PageEntry{
				{Pgid: 3, Overflow: 0, Bytes: fillBytes(walUnitPageSize, 0xA1)},
			},
		},
		{
			name:          "overflow page",
			transactionID: 9,
			pages: []PageEntry{
				{Pgid: 5, Overflow: 2, Bytes: fillBytes(3*walUnitPageSize, 0x3C)},
			},
		},
		{
			name:          "mixed pages",
			transactionID: 10,
			pages: []PageEntry{
				{Pgid: 3, Overflow: 0, Bytes: fillBytes(walUnitPageSize, 0x11)},
				{Pgid: 9, Overflow: 1, Bytes: fillBytes(2*walUnitPageSize, 0x22)},
				{Pgid: 40, Overflow: 0, Bytes: fillBytes(walUnitPageSize, 0x33)},
			},
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			encoded := appendFrame(nil, testCase.transactionID, testCase.pages)
			decoded, consumed, err := decodeFrame(encoded, walUnitPageSize)
			if err != nil {
				t.Fatalf("decodeFrame failed: %v", err)
			}
			if consumed != len(encoded) {
				t.Fatalf("consumed %d bytes, want %d", consumed, len(encoded))
			}
			if decoded.TransactionID != testCase.transactionID {
				t.Fatalf("transactionID %d, want %d", decoded.TransactionID, testCase.transactionID)
			}
			if len(decoded.Pages) != len(testCase.pages) {
				t.Fatalf("decoded %d pages, want %d", len(decoded.Pages), len(testCase.pages))
			}
			for index, want := range testCase.pages {
				got := decoded.Pages[index]
				if got.Pgid != want.Pgid || got.Overflow != want.Overflow {
					t.Fatalf("page %d header mismatch: got %+v want %+v", index, got, want)
				}
				if !bytes.Equal(got.Bytes, want.Bytes) {
					t.Fatalf("page %d bytes differ", index)
				}
			}

			metaPage := fillBytes(walUnitPageSize, 0x5A)
			commitEncoded := appendCommit(nil, testCase.transactionID, metaPage)
			commitDecoded, commitConsumed, err := decodeCommit(commitEncoded, testCase.transactionID, walUnitPageSize)
			if err != nil {
				t.Fatalf("decodeCommit failed: %v", err)
			}
			if commitConsumed != len(commitEncoded) {
				t.Fatalf("commit consumed %d bytes, want %d", commitConsumed, len(commitEncoded))
			}
			if !bytes.Equal(commitDecoded, metaPage) {
				t.Fatalf("commit meta bytes differ")
			}
		})
	}
}

func TestFrame_CorruptChecksum(t *testing.T) {
	pages := []PageEntry{{Pgid: 3, Overflow: 0, Bytes: fillBytes(walUnitPageSize, 0xA1)}}
	encoded := appendFrame(nil, 12, pages)
	// Corrupt one body byte (past the 24-byte header), checksum must fail.
	encoded[30] ^= 0xFF
	if _, _, err := decodeFrame(encoded, walUnitPageSize); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("decodeFrame with corrupt body: got %v, want ErrCorrupt", err)
	}

	// Corrupt the stored checksum itself.
	encoded = appendFrame(nil, 12, pages)
	encoded[len(encoded)-1] ^= 0xFF
	// NOTE: the last bytes of a frame are page payload, which has no
	// per-frame trailing checksum; corrupting payload must still trip the
	// header checksum validated over the payload.
	if _, _, err := decodeFrame(encoded, walUnitPageSize); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("decodeFrame with corrupt payload: got %v, want ErrCorrupt", err)
	}

	metaPage := fillBytes(walUnitPageSize, 0x5A)
	commitEncoded := appendCommit(nil, 12, metaPage)
	commitEncoded[len(commitEncoded)-1] ^= 0xFF
	if _, _, err := decodeCommit(commitEncoded, 12, walUnitPageSize); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("decodeCommit with corrupt checksum: got %v, want ErrCorrupt", err)
	}
}

func TestWriter_ReadCommitted_RoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "roundtrip.wal")
	writer, err := OpenWriter(path, walUnitPageSize, true, nil)
	if err != nil {
		t.Fatalf("OpenWriter failed: %v", err)
	}

	firstPages := []PageEntry{{Pgid: 3, Overflow: 0, Bytes: fillBytes(walUnitPageSize, 0x11)}}
	firstMeta := fillBytes(walUnitPageSize, 0x51)
	secondPages := []PageEntry{{Pgid: 4, Overflow: 1, Bytes: fillBytes(2*walUnitPageSize, 0x22)}}
	secondMeta := fillBytes(walUnitPageSize, 0x52)

	if err := writer.Append(11, firstPages); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	if err := writer.Commit(11, firstMeta); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
	if err := writer.Append(12, secondPages); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	if err := writer.Commit(12, secondMeta); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	records, err := ReadCommitted(path, walUnitPageSize)
	if err != nil {
		t.Fatalf("ReadCommitted failed: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("decoded %d records, want 2", len(records))
	}
	if records[0].TransactionID != 11 || !bytes.Equal(records[0].Meta, firstMeta) {
		t.Fatalf("record 0 mismatch: %+v", records[0].TransactionID)
	}
	if len(records[0].Pages) != 1 || !bytes.Equal(records[0].Pages[0].Bytes, firstPages[0].Bytes) {
		t.Fatalf("record 0 pages mismatch")
	}
	if records[1].TransactionID != 12 || !bytes.Equal(records[1].Meta, secondMeta) {
		t.Fatalf("record 1 mismatch")
	}
	if len(records[1].Pages) != 1 || !bytes.Equal(records[1].Pages[0].Bytes, secondPages[0].Bytes) {
		t.Fatalf("record 1 pages mismatch")
	}
}

func TestReadCommitted_TornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "torn.wal")
	writer, err := OpenWriter(path, walUnitPageSize, true, nil)
	if err != nil {
		t.Fatalf("OpenWriter failed: %v", err)
	}
	metaPage := fillBytes(walUnitPageSize, 0x51)
	if err := writer.Append(21, []PageEntry{{Pgid: 3, Overflow: 0, Bytes: fillBytes(walUnitPageSize, 0x11)}}); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	if err := writer.Commit(21, metaPage); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Simulate kill -9 mid-commit-record: append a valid frame header plus a
	// truncated body for the next transaction.
	raw, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	torn := appendFrame(nil, 22, []PageEntry{{Pgid: 6, Overflow: 0, Bytes: fillBytes(walUnitPageSize, 0x77)}})
	if _, err := raw.Write(torn[:len(torn)-100]); err != nil {
		t.Fatalf("torn write failed: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	records, err := ReadCommitted(path, walUnitPageSize)
	if err != nil {
		t.Fatalf("torn tail must stop cleanly, got error: %v", err)
	}
	if len(records) != 1 || records[0].TransactionID != 21 {
		t.Fatalf("want only committed record 21, got %+v", records)
	}
}

func TestReadCommitted_SkipsUncommittedFrame(t *testing.T) {
	path := filepath.Join(t.TempDir(), "skip.wal")
	writer, err := OpenWriter(path, walUnitPageSize, true, nil)
	if err != nil {
		t.Fatalf("OpenWriter failed: %v", err)
	}
	// Frame for tx 31 without a commit record (rollback / crash before
	// commit record), followed by a fully committed tx 32.
	if err := writer.Append(31, []PageEntry{{Pgid: 3, Overflow: 0, Bytes: fillBytes(walUnitPageSize, 0x31)}}); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	goodPages := []PageEntry{{Pgid: 4, Overflow: 0, Bytes: fillBytes(walUnitPageSize, 0x32)}}
	goodMeta := fillBytes(walUnitPageSize, 0x99)
	if err := writer.Append(32, goodPages); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	if err := writer.Commit(32, goodMeta); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	records, err := ReadCommitted(path, walUnitPageSize)
	if err != nil {
		t.Fatalf("uncommitted frame must be skipped cleanly, got error: %v", err)
	}
	if len(records) != 1 || records[0].TransactionID != 32 {
		t.Fatalf("want only committed record 32, got %+v", records)
	}
	if !bytes.Equal(records[0].Meta, goodMeta) {
		t.Fatalf("record 32 meta mismatch")
	}
}

func TestReadCommitted_CorruptChecksumIsError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "corrupt.wal")
	writer, err := OpenWriter(path, walUnitPageSize, true, nil)
	if err != nil {
		t.Fatalf("OpenWriter failed: %v", err)
	}
	if err := writer.Append(41, []PageEntry{{Pgid: 3, Overflow: 0, Bytes: fillBytes(walUnitPageSize, 0x41)}}); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	if err := writer.Commit(41, fillBytes(walUnitPageSize, 0x42)); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	raw[40] ^= 0xFF
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("rewrite failed: %v", err)
	}

	if _, err := ReadCommitted(path, walUnitPageSize); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("corrupt WAL: got %v, want ErrCorrupt", err)
	}
}

func TestApplyCommitted_AppliesPagesAndMeta(t *testing.T) {
	const pageSize = walUnitPageSize
	dbPath := filepath.Join(t.TempDir(), "apply.db")
	// Fake db file: 2 meta slots + 4 data pages, all zeroed.
	blank := make([]byte, 6*pageSize)
	if err := os.WriteFile(dbPath, blank, 0o600); err != nil {
		t.Fatalf("seed failed: %v", err)
	}

	walPath := filepath.Join(t.TempDir(), "apply.wal")
	writer, err := OpenWriter(walPath, pageSize, true, nil)
	if err != nil {
		t.Fatalf("OpenWriter failed: %v", err)
	}
	changedPage := fillBytes(pageSize, 0xAB)
	changedMeta := fillBytes(pageSize, 0xCD)
	// txid 4 → meta slot 0 (4 % 2 == 0).
	if err := writer.Append(4, []PageEntry{{Pgid: 3, Overflow: 0, Bytes: changedPage}}); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	if err := writer.Commit(4, changedMeta); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	records, err := ReadCommitted(walPath, pageSize)
	if err != nil {
		t.Fatalf("ReadCommitted failed: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("want 1 record, got %d", len(records))
	}

	dbFile, err := os.OpenFile(dbPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open db failed: %v", err)
	}
	defer dbFile.Close()
	if err := ApplyCommitted(dbFile, pageSize, records, true); err != nil {
		t.Fatalf("ApplyCommitted failed: %v", err)
	}

	back, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("reread failed: %v", err)
	}
	if !bytes.Equal(back[3*pageSize:4*pageSize], changedPage) {
		t.Fatalf("page 3 was not replayed")
	}
	if !bytes.Equal(back[0:pageSize], changedMeta) {
		t.Fatalf("meta slot 0 was not replayed")
	}
	if !bytes.Equal(back[4*pageSize:5*pageSize], make([]byte, pageSize)) {
		t.Fatalf("page 4 must stay untouched")
	}
}

func TestWriter_Truncate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trunc.wal")
	writer, err := OpenWriter(path, walUnitPageSize, true, nil)
	if err != nil {
		t.Fatalf("OpenWriter failed: %v", err)
	}
	for _, transactionID := range []uint64{51, 52, 53} {
		pages := []PageEntry{{Pgid: transactionID, Overflow: 0, Bytes: fillBytes(walUnitPageSize, byte(transactionID))}}
		if err := writer.Append(transactionID, pages); err != nil {
			t.Fatalf("Append failed: %v", err)
		}
		if err := writer.Commit(transactionID, fillBytes(walUnitPageSize, byte(transactionID))); err != nil {
			t.Fatalf("Commit failed: %v", err)
		}
	}
	writer.MarkSafeUpTo(52)
	if got := writer.SafeUpTo(); got != 52 {
		t.Fatalf("SafeUpTo %d, want 52", got)
	}
	if err := writer.Truncate(writer.SafeUpTo()); err != nil {
		t.Fatalf("Truncate failed: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	records, err := ReadCommitted(path, walUnitPageSize)
	if err != nil {
		t.Fatalf("ReadCommitted failed: %v", err)
	}
	if len(records) != 1 || records[0].TransactionID != 53 {
		t.Fatalf("want only record 53 after truncate, got %+v", records)
	}
}

func TestWriter_Truncate_TmpFailureKeepsOriginal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "truncate-tmpfail.wal")
	writer, err := OpenWriter(path, walUnitPageSize, true, nil)
	if err != nil {
		t.Fatalf("OpenWriter failed: %v", err)
	}
	for _, transactionID := range []uint64{61, 62, 63} {
		pages := []PageEntry{{Pgid: transactionID, Overflow: 0, Bytes: fillBytes(walUnitPageSize, byte(transactionID))}}
		if err := writer.Append(transactionID, pages); err != nil {
			t.Fatalf("Append failed: %v", err)
		}
		if err := writer.Commit(transactionID, fillBytes(walUnitPageSize, byte(transactionID))); err != nil {
			t.Fatalf("Commit failed: %v", err)
		}
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read before failed: %v", err)
	}

	// Force the tmp-file step to fail: a non-empty directory at the tmp
	// path survives the best-effort stale cleanup (os.Remove cannot drop
	// a non-empty directory) and refuses the tmp open.
	tmpPath := path + ".tmp"
	if err := os.Mkdir(tmpPath, 0o755); err != nil {
		t.Fatalf("mkdir tmp dir failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tmpPath, "sentinel"), []byte("stale"), 0o600); err != nil {
		t.Fatalf("seed sentinel failed: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpPath) })

	if err := writer.Truncate(62); err == nil {
		t.Fatalf("Truncate with blocked tmp path: got nil error, want failure")
	} else if !strings.Contains(err.Error(), tmpPath) {
		t.Fatalf("Truncate error %v does not cite tmp path %s", err, tmpPath)
	}

	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after failed: %v", err)
	}
	if !bytes.Equal(after, before) {
		t.Fatalf("original WAL changed after failed truncate: %d bytes before, %d after", len(before), len(after))
	}
	records, err := ReadCommitted(path, walUnitPageSize)
	if err != nil {
		t.Fatalf("ReadCommitted failed: %v", err)
	}
	if len(records) != 3 {
		t.Fatalf("want 3 intact records after failed truncate, got %d", len(records))
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

func TestWriter_Truncate_HappyPathRebuiltAndAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "truncate-happy.wal")
	writer, err := OpenWriter(path, walUnitPageSize, true, nil)
	if err != nil {
		t.Fatalf("OpenWriter failed: %v", err)
	}
	metas := make(map[uint64][]byte)
	for _, transactionID := range []uint64{71, 72, 73} {
		pages := []PageEntry{{Pgid: transactionID, Overflow: 0, Bytes: fillBytes(walUnitPageSize, byte(transactionID))}}
		metas[transactionID] = fillBytes(walUnitPageSize, byte(transactionID))
		if err := writer.Append(transactionID, pages); err != nil {
			t.Fatalf("Append failed: %v", err)
		}
		if err := writer.Commit(transactionID, metas[transactionID]); err != nil {
			t.Fatalf("Commit failed: %v", err)
		}
	}

	if err := writer.Truncate(72); err != nil {
		t.Fatalf("Truncate failed: %v", err)
	}

	// The result must be byte-identical to the rebuilt log the old
	// in-place rewrite produced: only the kept records, re-encoded.
	var want []byte
	keptPages := []PageEntry{{Pgid: 73, Overflow: 0, Bytes: fillBytes(walUnitPageSize, byte(73))}}
	want = appendFrame(want, 73, keptPages)
	want = appendCommit(want, 73, metas[73])
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after truncate failed: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("truncated WAL differs: got %d bytes, want %d", len(got), len(want))
	}

	// The writer must stay usable: append after truncate, replay in order.
	freshPages := []PageEntry{{Pgid: 74, Overflow: 0, Bytes: fillBytes(walUnitPageSize, byte(74))}}
	freshMeta := fillBytes(walUnitPageSize, byte(74))
	if err := writer.Append(74, freshPages); err != nil {
		t.Fatalf("Append after truncate failed: %v", err)
	}
	if err := writer.Commit(74, freshMeta); err != nil {
		t.Fatalf("Commit after truncate failed: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	records, err := ReadCommitted(path, walUnitPageSize)
	if err != nil {
		t.Fatalf("ReadCommitted failed: %v", err)
	}
	if len(records) != 2 || records[0].TransactionID != 73 || records[1].TransactionID != 74 {
		t.Fatalf("want records [73 74] in order, got %+v", records)
	}
	if !bytes.Equal(records[1].Meta, freshMeta) {
		t.Fatalf("record 74 meta mismatch")
	}
}

func TestWriter_Truncate_NoOpKeepsBytes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "truncate-noop.wal")
	writer, err := OpenWriter(path, walUnitPageSize, true, nil)
	if err != nil {
		t.Fatalf("OpenWriter failed: %v", err)
	}
	for _, transactionID := range []uint64{81, 82} {
		pages := []PageEntry{{Pgid: transactionID, Overflow: 0, Bytes: fillBytes(walUnitPageSize, byte(transactionID))}}
		if err := writer.Append(transactionID, pages); err != nil {
			t.Fatalf("Append failed: %v", err)
		}
		if err := writer.Commit(transactionID, fillBytes(walUnitPageSize, byte(transactionID))); err != nil {
			t.Fatalf("Commit failed: %v", err)
		}
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read before failed: %v", err)
	}

	// Frozen no-op: nothing to drop when upTo sits below every record
	// (kept == records), so the file must stay byte-identical.
	if err := writer.Truncate(80); err != nil {
		t.Fatalf("no-op Truncate failed: %v", err)
	}

	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after failed: %v", err)
	}
	if !bytes.Equal(after, before) {
		t.Fatalf("no-op truncate changed the WAL: %d bytes before, %d after", len(before), len(after))
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

func TestWriter_Truncate_StaleTmpCleaned(t *testing.T) {
	path := filepath.Join(t.TempDir(), "truncate-stale.wal")
	writer, err := OpenWriter(path, walUnitPageSize, true, nil)
	if err != nil {
		t.Fatalf("OpenWriter failed: %v", err)
	}
	for _, transactionID := range []uint64{91, 92} {
		pages := []PageEntry{{Pgid: transactionID, Overflow: 0, Bytes: fillBytes(walUnitPageSize, byte(transactionID))}}
		if err := writer.Append(transactionID, pages); err != nil {
			t.Fatalf("Append failed: %v", err)
		}
		if err := writer.Commit(transactionID, fillBytes(walUnitPageSize, byte(transactionID))); err != nil {
			t.Fatalf("Commit failed: %v", err)
		}
	}

	// A stale tmp file from an interrupted truncate must not block the
	// next truncate: entry cleanup removes it and the run succeeds.
	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, []byte("stale-garbage"), 0o600); err != nil {
		t.Fatalf("seed stale tmp failed: %v", err)
	}
	if err := writer.Truncate(91); err != nil {
		t.Fatalf("Truncate with stale tmp failed: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	records, err := ReadCommitted(path, walUnitPageSize)
	if err != nil {
		t.Fatalf("ReadCommitted failed: %v", err)
	}
	if len(records) != 1 || records[0].TransactionID != 92 {
		t.Fatalf("want only record 92 after truncate, got %+v", records)
	}
	if _, err := os.Stat(tmpPath); !os.IsNotExist(err) {
		t.Fatalf("stale tmp path still present after truncate: %v", err)
	}
}

func TestWriter_Truncate_DropAllEmpties(t *testing.T) {
	path := filepath.Join(t.TempDir(), "truncate-dropall.wal")
	writer, err := OpenWriter(path, walUnitPageSize, true, nil)
	if err != nil {
		t.Fatalf("OpenWriter failed: %v", err)
	}
	for _, transactionID := range []uint64{81, 82} {
		pages := []PageEntry{{Pgid: transactionID, Overflow: 0, Bytes: fillBytes(walUnitPageSize, byte(transactionID))}}
		if err := writer.Append(transactionID, pages); err != nil {
			t.Fatalf("Append failed: %v", err)
		}
		if err := writer.Commit(transactionID, fillBytes(walUnitPageSize, byte(transactionID))); err != nil {
			t.Fatalf("Commit failed: %v", err)
		}
	}

	// upTo >= maxTxid drops every record (the vacuum reset path): the
	// result is an empty file that replays to zero records.
	if err := writer.Truncate(82); err != nil {
		t.Fatalf("drop-all Truncate failed: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after truncate failed: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("drop-all truncate left %d bytes, want empty file", len(got))
	}
	records, err := ReadCommitted(path, walUnitPageSize)
	if err != nil {
		t.Fatalf("ReadCommitted failed: %v", err)
	}
	if len(records) != 0 {
		t.Fatalf("want 0 records after drop-all, got %d", len(records))
	}

	// The writer must stay usable after a drop-all.
	freshPages := []PageEntry{{Pgid: 83, Overflow: 0, Bytes: fillBytes(walUnitPageSize, byte(83))}}
	freshMeta := fillBytes(walUnitPageSize, byte(83))
	if err := writer.Append(83, freshPages); err != nil {
		t.Fatalf("Append after drop-all failed: %v", err)
	}
	if err := writer.Commit(83, freshMeta); err != nil {
		t.Fatalf("Commit after drop-all failed: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	records, err = ReadCommitted(path, walUnitPageSize)
	if err != nil {
		t.Fatalf("ReadCommitted failed: %v", err)
	}
	if len(records) != 1 || records[0].TransactionID != 83 {
		t.Fatalf("want only record 83 after drop-all + append, got %+v", records)
	}
}
