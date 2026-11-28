package gneiss

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// r3TestValue returns a deterministic, highly compressible value for key index.
func r3TestValue(index int) []byte {
	head := []byte(fmt.Sprintf("key-%06d:", index))
	return append(head, bytes.Repeat([]byte("x"), 100)...)
}

// r3BulkValue returns a deterministic ~2KB highly compressible value. Values
// this large force multi-page leaves, which is where leaf compression saves
// on-disk pages (single-page leaves cost one page either way).
func r3BulkValue(index int) []byte {
	head := []byte(fmt.Sprintf("key-%06d:", index))
	return append(head, bytes.Repeat([]byte("bulkdata-0123456789"), 128)...)
}

func r3OpenDB(t *testing.T, name string) (*DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	db, err := Open(path, 0600, nil)
	if err != nil {
		t.Fatalf("Open(%q) returned error: %v", path, err)
	}
	return db, path
}

func r3WriteDataset(t *testing.T, db *DB, compress bool, count int, val func(int) []byte) {
	t.Helper()
	err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucketIfNotExists([]byte("data"))
		if err != nil {
			return err
		}
		bucket.CompressLZ4 = compress
		for i := 0; i < count; i++ {
			key := []byte(fmt.Sprintf("key-%06d", i))
			if err := bucket.Put(key, val(i)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Update(compress=%v) returned error: %v", compress, err)
	}
}

// r3ReadAll returns every key/value in read order plus a lookup map.
func r3ReadAll(t *testing.T, db *DB) ([]string, map[string][]byte) {
	t.Helper()
	var order []string
	values := make(map[string][]byte)
	err := db.View(func(tx *Tx) error {
		bucket := tx.Bucket([]byte("data"))
		if bucket == nil {
			return fmt.Errorf("bucket data not found")
		}
		return bucket.ForEach(func(key, value []byte) error {
			order = append(order, string(key))
			values[string(key)] = bytes.Clone(value)
			return nil
		})
	})
	if err != nil {
		t.Fatalf("View returned error: %v", err)
	}
	return order, values
}

// r3LeafStats returns leaf allocation stats for the data bucket.
func r3LeafStats(t *testing.T, db *DB) BucketStats {
	t.Helper()
	var stats BucketStats
	err := db.View(func(tx *Tx) error {
		bucket := tx.Bucket([]byte("data"))
		if bucket == nil {
			return fmt.Errorf("bucket data not found")
		}
		stats = bucket.Stats()
		return nil
	})
	if err != nil {
		t.Fatalf("View(stats) returned error: %v", err)
	}
	return stats
}

func r3FileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat(%q) returned error: %v", path, err)
	}
	return info.Size()
}

// TestPageCodec_FlagOffIdentical writes the same dataset with the flag on and
// off and requires identical logical reads, including after reopening the
// compressed database without the flag set.
func TestPageCodec_FlagOffIdentical(t *testing.T) {
	const count = 2000

	plainDB, _ := r3OpenDB(t, "plain.db")
	defer plainDB.Close()
	r3WriteDataset(t, plainDB, false, count, r3TestValue)

	compressedDB, compressedPath := r3OpenDB(t, "compressed.db")
	r3WriteDataset(t, compressedDB, true, count, r3TestValue)

	plainOrder, plainValues := r3ReadAll(t, plainDB)
	compressedOrder, compressedValues := r3ReadAll(t, compressedDB)
	if err := compressedDB.Close(); err != nil {
		t.Fatalf("Close(compressed) returned error: %v", err)
	}

	if len(plainOrder) != count || len(compressedOrder) != count {
		t.Fatalf("key count mismatch: plain=%d compressed=%d want=%d", len(plainOrder), len(compressedOrder), count)
	}
	for i := range plainOrder {
		if plainOrder[i] != compressedOrder[i] {
			t.Fatalf("order mismatch at %d: plain=%q compressed=%q", i, plainOrder[i], compressedOrder[i])
		}
		key := plainOrder[i]
		if !bytes.Equal(plainValues[key], compressedValues[key]) {
			t.Fatalf("value mismatch for key %q", key)
		}
		if !bytes.Equal(plainValues[key], r3TestValue(i)) {
			t.Fatalf("value for key %q does not match expected dataset", key)
		}
	}

	// Reopen the compressed database without setting the flag: mixed and
	// compressed pages must still read back identically.
	reopened, err := Open(compressedPath, 0600, nil)
	if err != nil {
		t.Fatalf("reopen returned error: %v", err)
	}
	defer reopened.Close()
	reopenedOrder, reopenedValues := r3ReadAll(t, reopened)
	if len(reopenedOrder) != count {
		t.Fatalf("reopened key count = %d, want %d", len(reopenedOrder), count)
	}
	for i, key := range reopenedOrder {
		if key != plainOrder[i] || !bytes.Equal(reopenedValues[key], plainValues[key]) {
			t.Fatalf("reopened data mismatch at index %d (key %q)", i, key)
		}
	}
}

// TestR3_BulkCompress10k appends 10k keys with the flag on and off, verifies
// every value in both databases, and requires the compressed file to be
// strictly smaller.
func TestR3_BulkCompress10k(t *testing.T) {
	const count = 10000

	plainDB, plainPath := r3OpenDB(t, "bulk-plain.db")
	r3WriteDataset(t, plainDB, false, count, r3BulkValue)
	plainStats := r3LeafStats(t, plainDB)
	if err := plainDB.Close(); err != nil {
		t.Fatalf("Close(plain) returned error: %v", err)
	}

	compressedDB, compressedPath := r3OpenDB(t, "bulk-compressed.db")
	r3WriteDataset(t, compressedDB, true, count, r3BulkValue)
	compressedStats := r3LeafStats(t, compressedDB)
	if err := compressedDB.Close(); err != nil {
		t.Fatalf("Close(compressed) returned error: %v", err)
	}

	plainSize := r3FileSize(t, plainPath)
	compressedSize := r3FileSize(t, compressedPath)
	t.Logf("bulk 10k: file plain=%d compressed=%d ratio=%.3f", plainSize, compressedSize, float64(compressedSize)/float64(plainSize))
	t.Logf("bulk 10k: leaf pages plain=%d compressed=%d leafAlloc plain=%d compressed=%d",
		plainStats.LeafPageN, compressedStats.LeafPageN, plainStats.LeafAlloc, compressedStats.LeafAlloc)
	if compressedStats.LeafAlloc >= plainStats.LeafAlloc {
		t.Fatalf("expected leaf allocation shrinkage: plain=%d compressed=%d", plainStats.LeafAlloc, compressedStats.LeafAlloc)
	}
	if compressedSize >= plainSize {
		t.Fatalf("expected file shrinkage: plain=%d compressed=%d", plainSize, compressedSize)
	}

	for _, path := range []string{plainPath, compressedPath} {
		db, err := Open(path, 0600, nil)
		if err != nil {
			t.Fatalf("reopen(%q) returned error: %v", path, err)
		}
		order, values := r3ReadAll(t, db)
		if err := db.Close(); err != nil {
			t.Fatalf("Close(%q) returned error: %v", path, err)
		}
		if len(order) != count {
			t.Fatalf("%s: key count = %d, want %d", path, len(order), count)
		}
		for i, key := range order {
			wantKey := fmt.Sprintf("key-%06d", i)
			if key != wantKey {
				t.Fatalf("%s: order mismatch at %d: got %q want %q", path, i, key, wantKey)
			}
			if !bytes.Equal(values[key], r3BulkValue(i)) {
				t.Fatalf("%s: value mismatch for key %q", path, key)
			}
		}
	}
}

// r3LargeValue returns a deterministic ~16KB mostly-incompressible value: a
// single key/value this large forces a multi-page leaf allocation, which is
// where the compressed write path must preserve the overflow count.
func r3LargeValue() []byte {
	source := rand.New(rand.NewSource(42))
	value := make([]byte, 16*1024)
	for i := range value {
		value[i] = byte(source.Intn(256))
	}
	return value
}

// TestR3_MultiPageLeafRoundTrip is the R1-1/R3-1 regression test: a leaf
// whose writeSize spans more than one page must keep its overflow count
// through the compressed write path (frame and no-shrink fallback alike),
// or reads size a single page and the data comes back truncated (or panics).
func TestR3_MultiPageLeafRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "multipage.db")
	db, err := Open(path, 0600, nil)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	want := r3LargeValue()
	err = db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucketIfNotExists([]byte("data"))
		if err != nil {
			return err
		}
		bucket.CompressLZ4 = true
		return bucket.Put([]byte("bigkey"), want)
	})
	if err != nil {
		t.Fatalf("put failed: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}
	reopened, err := Open(path, 0o600, nil)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer reopened.Close()
	var got []byte
	if err := reopened.View(func(tx *Tx) error {
		got = bytes.Clone(tx.Bucket([]byte("data")).Get([]byte("bigkey")))
		return nil
	}); err != nil {
		t.Fatalf("view failed: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("roundtrip mismatch: got %d bytes, want %d", len(got), len(want))
	}
}
