package chunks_test

// T4 RED (S1-S3): content-addressed chunks + refcount + GC over the public
// Tx API only. Table-driven + TempDir. Expected hashes are hand-derived
// with crypto/sha256 in this file, never via the code under test.

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/chunks"
	"github.com/Seinra/gneiss/v2/records"
)

func chunkOpenDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, err := gneiss.Open(filepath.Join(t.TempDir(), "chunks.db"), 0o600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// chunkHash is the independent oracle: hex SHA-256 straight from stdlib.
func chunkHash(piece []byte) string {
	sum := sha256.Sum256(piece)
	return hex.EncodeToString(sum[:])
}

// chunkCount counts keys in bucket; exists=false when absent.
func chunkCount(t *testing.T, db *gneiss.DB, bucket []byte) (n int, exists bool) {
	t.Helper()
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket(bucket)
		if bkt == nil {
			return nil
		}
		exists = true
		return bkt.ForEach(func(_, _ []byte) error { n++; return nil })
	}))
	return n, exists
}

func TestSplitDeterminism(t *testing.T) {
	payloads := []struct {
		name string
		data []byte
		size int
	}{
		{name: "empty", data: nil, size: 8},
		{name: "short", data: []byte("abc"), size: 8},
		{name: "exact-multiple", data: bytes.Repeat([]byte("x"), 16), size: 8},
		{name: "non-multiple", data: []byte("0123456789abcdefg"), size: 8},
		{name: "binary", data: []byte{0x00, 0xff, 0x01, 0xfe, 0x02}, size: 2},
	}
	for _, tt := range payloads {
		t.Run(tt.name, func(t *testing.T) {
			first := chunks.Split(tt.data, tt.size)
			// Interleave a different payload, then split again: order and
			// timing must not move the chunk IDs.
			_ = chunks.Split([]byte("unrelated-timing-noise"), tt.size)
			second := chunks.Split(tt.data, tt.size)
			require.Equal(t, len(first), len(second))
			for i := range first {
				require.Equal(t, first[i], second[i])
				require.Equal(t, chunkHash(first[i]), records.ChunkKey(first[i]))
			}
			require.True(t, bytes.Equal(tt.data, bytes.Join(first, nil)))
		})
	}
}

func TestPutDedupSharedContent(t *testing.T) {
	db := chunkOpenDB(t)
	ns := "doc"
	payload := []byte("0123456789abcdefg") // 17 bytes, size 8 -> 3 chunks
	var keysA, keysB []string
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		var err error
		keysA, err = chunks.Put(tx, ns, "rec-a", payload, 8)
		return err
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		var err error
		keysB, err = chunks.Put(tx, ns, "rec-b", payload, 8)
		return err
	}))
	require.Len(t, keysA, 3)
	require.Equal(t, keysA, keysB) // same bytes -> same chunk IDs
	n, exists := chunkCount(t, db, chunks.DataBucketName(ns))
	require.True(t, exists)
	require.Equal(t, 3, n) // identical content stored once, not 6 rows
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		for i, key := range keysA {
			got, err := chunks.Get(tx, ns, key)
			if err != nil {
				return err
			}
			want := chunks.Split(payload, 8)[i]
			require.Equal(t, want, got)
		}
		return nil
	}))
	// Dropping one referrer leaves the shared chunks referenced: GC finds
	// nothing to collect.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return chunks.Drop(tx, ns, "rec-a", keysA)
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		collected, err := chunks.Collect(tx, ns)
		if err != nil {
			return err
		}
		require.Equal(t, 0, collected)
		return nil
	}))
}

func TestRefcountAddDropIdempotent(t *testing.T) {
	db := chunkOpenDB(t)
	ns := "doc"
	payload := []byte("refcount-me")
	var keys []string
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		var err error
		keys, err = chunks.Put(tx, ns, "rec-1", payload, 8)
		return err
	}))
	// Re-putting the same referrer is idempotent: one Drop must release.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		again, err := chunks.Put(tx, ns, "rec-1", payload, 8)
		if err != nil {
			return err
		}
		require.Equal(t, keys, again)
		return nil
	}))
	// Dropping a never-added referrer is a no-op, not an error.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return chunks.Drop(tx, ns, "ghost", keys)
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		if err := chunks.Drop(tx, ns, "rec-1", keys); err != nil {
			return err
		}
		collected, err := chunks.Collect(tx, ns)
		if err != nil {
			return err
		}
		require.Greater(t, collected, 0) // set semantics: one drop releases
		return nil
	}))
	n, _ := chunkCount(t, db, chunks.DataBucketName(ns))
	require.Equal(t, 0, n)
}

func TestGCCollectsOnlyUnreferenced(t *testing.T) {
	db := chunkOpenDB(t)
	ns := "doc"
	kept := []byte("abcdefghijklmnopqrst")
	verdict := []byte("ABCDEFGHIJKLMNOPQRST")
	var keptKeys, verdictKeys []string
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		var err error
		if keptKeys, err = chunks.Put(tx, ns, "rec-keep", kept, 8); err != nil {
			return err
		}
		return nil
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		var err error
		if verdictKeys, err = chunks.Put(tx, ns, "rec-drop", verdict, 8); err != nil {
			return err
		}
		return chunks.Drop(tx, ns, "rec-drop", verdictKeys)
	}))
	var collected int
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		var err error
		collected, err = chunks.Collect(tx, ns)
		return err
	}))
	require.Equal(t, len(verdictKeys), collected)
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		for i, key := range keptKeys {
			got, err := chunks.Get(tx, ns, key)
			if err != nil {
				return err
			}
			require.Equal(t, chunks.Split(kept, 8)[i], got)
		}
		for _, key := range verdictKeys {
			_, err := chunks.Get(tx, ns, key)
			require.ErrorIs(t, err, chunks.ErrNoSuchChunk)
		}
		return nil
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		again, err := chunks.Collect(tx, ns)
		if err != nil {
			return err
		}
		require.Equal(t, 0, again)
		return nil
	}))
}

func TestEmptyPayloadStoresNothing(t *testing.T) {
	db := chunkOpenDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		keys, err := chunks.Put(tx, "doc", "rec-0", nil, 8)
		if err != nil {
			return err
		}
		require.Empty(t, keys)
		return nil
	}))
	_, dataExists := chunkCount(t, db, chunks.DataBucketName("doc"))
	_, refsExists := chunkCount(t, db, chunks.RefsBucketName("doc"))
	require.False(t, dataExists)
	require.False(t, refsExists)
}

func TestPutFailClosed(t *testing.T) {
	payload := []byte("fail-closed")
	cases := []struct {
		name      string
		namespace string
		referrer  string
		size      int
	}{
		{name: "empty-namespace", namespace: "", referrer: "rec-1", size: 8},
		{name: "empty-referrer", namespace: "doc", referrer: "", size: 8},
		{name: "zero-size", namespace: "doc", referrer: "rec-1", size: 0},
		{name: "negative-size", namespace: "doc", referrer: "rec-1", size: -4},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			db := chunkOpenDB(t)
			err := db.Update(func(tx *gneiss.Tx) error {
				_, putErr := chunks.Put(tx, tt.namespace, tt.referrer, payload, tt.size)
				return putErr
			})
			require.Error(t, err)
			_, dataExists := chunkCount(t, db, chunks.DataBucketName(tt.namespace))
			_, refsExists := chunkCount(t, db, chunks.RefsBucketName(tt.namespace))
			require.False(t, dataExists)
			require.False(t, refsExists)
		})
	}
}

func TestCorruptRefsFailClosed(t *testing.T) {
	db := chunkOpenDB(t)
	ns := "doc"
	payload := []byte("corrupt-refs-guard")
	var keys []string
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		var err error
		keys, err = chunks.Put(tx, ns, "rec-1", payload, 8)
		return err
	}))
	require.NotEmpty(t, keys)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bkt, err := tx.CreateBucketIfNotExists(chunks.RefsBucketName(ns))
		if err != nil {
			return err
		}
		return bkt.Put([]byte(keys[0]), []byte{0xff, 0xff, 0xff})
	}))
	stored, err := func() ([]byte, error) {
		var raw []byte
		viewErr := db.View(func(tx *gneiss.Tx) error {
			var getErr error
			raw, getErr = chunks.Get(tx, ns, keys[0])
			return getErr
		})
		return raw, viewErr
	}()
	require.NoError(t, err)
	require.Equal(t, chunks.Split(payload, 8)[0], stored)
	// Every mutating path refuses the corrupt row with stored bytes intact.
	require.Error(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := chunks.Put(tx, ns, "rec-2", payload, 8)
		return err
	}))
	require.Error(t, db.Update(func(tx *gneiss.Tx) error {
		return chunks.Drop(tx, ns, "rec-1", keys[:1])
	}))
	require.Error(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := chunks.Collect(tx, ns)
		return err
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		got, err := chunks.Get(tx, ns, keys[0])
		if err != nil {
			return err
		}
		require.Equal(t, stored, got)
		return nil
	}))
}
