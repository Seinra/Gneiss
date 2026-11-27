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
