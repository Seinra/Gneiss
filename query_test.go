package gneiss_test

import (
	"encoding/binary"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	gerr "github.com/Seinra/gneiss/v2/errors"
)

func openQueryTestDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, err := gneiss.Open(filepath.Join(t.TempDir(), "query.db"), 0o600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func queryRowKey(id uint64) []byte {
	var k [8]byte
	binary.BigEndian.PutUint64(k[:], id)
	return k[:]
}

func queryWords(key, val []byte) ([]string, error) {
	var out []string
	start := -1
	for i, c := range val {
		if c == ' ' {
			if start >= 0 {
				out = append(out, string(val[start:i]))
				start = -1
			}
		} else if start < 0 {
			start = i
		}
	}
	if start >= 0 {
		out = append(out, string(val[start:]))
	}
	return out, nil
}

// queryFixture builds bucket "items": 8-byte rowid keys with text values,
// a secondary index "byword", and an FTS index "q" over the same rowids.
func queryFixture(t *testing.T, db *gneiss.DB) {
	t.Helper()
	texts := map[uint64]string{
		1: "alpha bravo",
		2: "alpha charlie",
		3: "bravo charlie delta",
	}
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bkt, err := tx.CreateBucketIfNotExists([]byte("items"))
		if err != nil {
			return err
		}
		for id, text := range texts {
			if err := bkt.Put(queryRowKey(id), []byte(text)); err != nil {
				return err
			}
		}
		return nil
	}))
	gneiss.RegisterExtract([]byte("byword"), queryWords)
	t.Cleanup(func() { gneiss.RegisterExtract([]byte("byword"), nil) })
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		if err := tx.CreateIndex([]byte("byword"), []byte("items"), gneiss.IndexOpts{VersionKey: "v1"}); err != nil {
			return err
		}
		for id, text := range texts {
			if err := tx.PutIndexed([]byte("items"), queryRowKey(id), []byte(text)); err != nil {
				return err
			}
		}
		return tx.CreateFTSIndex([]byte("q"))
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		for id, text := range texts {
			if err := tx.FTSIndex([]byte("q"), id, text); err != nil {
				return err
			}
		}
		return nil
	}))
}

func queryCollect(t *testing.T, db *gneiss.DB, q gneiss.Query) []gneiss.KV {
	t.Helper()
	var out []gneiss.KV
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		rows, err := q.Scan(tx)
		require.NoError(t, err)
		for _, kv := range rows {
			out = append(out, gneiss.KV{K: append([]byte(nil), kv.K...), V: append([]byte(nil), kv.V...)})
		}
		return nil
	}))
	return out
}

func queryKeys(rows []gneiss.KV) []uint64 {
	var out []uint64
	for _, kv := range rows {
		out = append(out, binary.BigEndian.Uint64(kv.K))
	}
	return out
}

// T5 S3: builder compiles WhereIndex to a prefix scan over the
// secondary index; Limit/Offset apply post-order.
func TestT5QueryIndexScan(t *testing.T) {
	db := openQueryTestDB(t)
	queryFixture(t, db)

	rows := queryCollect(t, db, gneiss.Find([]byte("items")).WhereIndex([]byte("byword"), []byte("alpha")).Build())
	require.Equal(t, []uint64{1, 2}, queryKeys(rows))

	paged := queryCollect(t, db, gneiss.Find([]byte("items")).WhereIndex([]byte("byword"), []byte("alpha")).Limit(1).Offset(1).Build())
	require.Equal(t, []uint64{2}, queryKeys(paged))

	empty := queryCollect(t, db, gneiss.Find([]byte("items")).WhereIndex([]byte("byword"), []byte("zzz")).Build())
	require.Empty(t, empty)
}

// T5 S3: builder compiles WhereFTS to FTSSearchQ; default order follows
// the FTS rank.
func TestT5QueryFTSScan(t *testing.T) {
	db := openQueryTestDB(t)
	queryFixture(t, db)

	rows := queryCollect(t, db, gneiss.Find([]byte("items")).WhereFTS([]byte("q"), gneiss.FTSQuery{Any: []string{"bravo"}}).Build())
	ids := queryKeys(rows)
	require.Len(t, ids, 2)
	require.Contains(t, ids, uint64(1))
	require.Contains(t, ids, uint64(3))
}

// T5 S3: index + FTS constraints intersect; OrderByKey re-sorts by key.
func TestT5QueryIntersect(t *testing.T) {
	db := openQueryTestDB(t)
	queryFixture(t, db)

	rows := queryCollect(t, db, gneiss.Find([]byte("items")).
		WhereIndex([]byte("byword"), []byte("alpha")).
		WhereFTS([]byte("q"), gneiss.FTSQuery{Any: []string{"charlie"}}).
		OrderByKey().
		Build())
	require.Equal(t, []uint64{2}, queryKeys(rows))
}

// T5 pin: index+FTS intersect with disjoint hits is empty; an index
// miss joined with an FTS hit is also empty.
func TestT5QueryIntersectHitMissEmpty(t *testing.T) {
	db := openQueryTestDB(t)
	queryFixture(t, db)
	rows := queryCollect(t, db, gneiss.Find([]byte("items")).WhereIndex([]byte("byword"), []byte("alpha")).WhereFTS([]byte("q"), gneiss.FTSQuery{Any: []string{"delta"}}).Build())
	require.Empty(t, rows)
	rows2 := queryCollect(t, db, gneiss.Find([]byte("items")).WhereIndex([]byte("byword"), []byte("zzz")).WhereFTS([]byte("q"), gneiss.FTSQuery{Any: []string{"bravo"}}).Build())
	require.Empty(t, rows2)
}

// T5 pin: the FTS join key is the 8-byte rowid; a bucket keyed by plain
// strings never joins, so the intersect is empty even when both sides
// hit logically.
func TestT5QueryIntersectNonRowidEmpty(t *testing.T) {
	db := openQueryTestDB(t)
	queryFixture(t, db)
	gneiss.RegisterExtract([]byte("byword_str"), queryWords)
	t.Cleanup(func() { gneiss.RegisterExtract([]byte("byword_str"), nil) })
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bkt, err := tx.CreateBucketIfNotExists([]byte("stritems"))
		if err != nil {
			return err
		}
		if err := bkt.Put([]byte("s1"), []byte("alpha bravo")); err != nil {
			return err
		}
		return bkt.Put([]byte("s2"), []byte("alpha charlie"))
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		if err := tx.CreateIndex([]byte("byword_str"), []byte("stritems"), gneiss.IndexOpts{VersionKey: "v1"}); err != nil {
			return err
		}
		if err := tx.PutIndexed([]byte("stritems"), []byte("s1"), []byte("alpha bravo")); err != nil {
			return err
		}
		return tx.PutIndexed([]byte("stritems"), []byte("s2"), []byte("alpha charlie"))
	}))
	idxOnly := queryCollect(t, db, gneiss.Find([]byte("stritems")).WhereIndex([]byte("byword_str"), []byte("alpha")).Build())
	require.Len(t, idxOnly, 2)
	ftsOnly := queryCollect(t, db, gneiss.Find([]byte("items")).WhereFTS([]byte("q"), gneiss.FTSQuery{Any: []string{"alpha"}}).Build())
	require.NotEmpty(t, ftsOnly)
	joined := queryCollect(t, db, gneiss.Find([]byte("stritems")).WhereIndex([]byte("byword_str"), []byte("alpha")).WhereFTS([]byte("q"), gneiss.FTSQuery{Any: []string{"alpha"}}).Build())
	require.Empty(t, joined)
}

// T5 S3: no constraints = ordered full scan with Limit/Offset.
func TestT5QueryFullScan(t *testing.T) {
	db := openQueryTestDB(t)
	queryFixture(t, db)

	rows := queryCollect(t, db, gneiss.Find([]byte("items")).Limit(2).Offset(1).Build())
	require.Equal(t, []uint64{2, 3}, queryKeys(rows))
}

// T5 S3: missing bucket and missing indexes fail closed.
func TestT5QueryFailsClosed(t *testing.T) {
	db := openQueryTestDB(t)
	queryFixture(t, db)

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, err := gneiss.Find([]byte("nope")).Build().Scan(tx)
		require.ErrorIs(t, err, gerr.ErrBucketNotFound)
		_, err = gneiss.Find([]byte("items")).WhereIndex([]byte("noidx"), []byte("v")).Build().Scan(tx)
		require.Error(t, err)
		_, err = gneiss.Find([]byte("items")).WhereFTS([]byte("noids"), gneiss.FTSQuery{Any: []string{"x"}}).Build().Scan(tx)
		require.Error(t, err)
		return nil
	}))
}
