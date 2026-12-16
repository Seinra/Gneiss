package index_test

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/records"
)

// Declarative record-index tests (T3, S1-S3). Table-driven + TempDir.
// The Definition registry is process-global: no t.Parallel anywhere in
// this file, unique buckets per test, cleanup undefines.

func rdbOpen(t *testing.T) *gneiss.DB {
	t.Helper()
	db, err := gneiss.Open(filepath.Join(t.TempDir(), "ridx.db"), 0o600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// fieldExtractor indexes one payload field as a single value.
func fieldExtractor(field string) index.ExtractFunc {
	return func(rec records.Record) ([]string, error) {
		fields, err := records.DecodePayload(rec.Data)
		if err != nil {
			return nil, err
		}
		v, _ := fields[field].(string)
		if v == "" {
			return nil, nil
		}
		return []string{v}, nil
	}
}

// tagsExtractor indexes the payload "tags" array as multi-entry values.
func tagsExtractor(rec records.Record) ([]string, error) {
	fields, err := records.DecodePayload(rec.Data)
	if err != nil {
		return nil, err
	}
	raw, _ := fields["tags"].([]any)
	var out []string
	for _, v := range raw {
		if s, ok := v.(string); ok && s != "" {
			out = append(out, s)
		}
	}
	return out, nil
}

func rdefine(t *testing.T, bucket, name string, unique bool, fn index.ExtractFunc) {
	t.Helper()
	index.Define(index.Definition{Name: name, Bucket: bucket, Unique: unique, Extract: fn})
	t.Cleanup(func() { index.Undefine(bucket, name) })
}

func mkPayload(t *testing.T, fields map[string]any) []byte {
	t.Helper()
	raw, err := records.EncodePayload(fields)
	require.NoError(t, err)
	return raw
}

func rcreate(t *testing.T, db *gneiss.DB, recordType string, payload []byte, reg *records.Registry) records.Record {
	t.Helper()
	var rec records.Record
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		var err error
		rec, err = tx.CreateRecord(recordType, payload, reg)
		return err
	}))
	return rec
}

func rseek(t *testing.T, db *gneiss.DB, bucket, name, value string) []string {
	t.Helper()
	var out []string
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		seq, err := tx.SeekRecordIndex([]byte(bucket), []byte(name), []byte(value))
		require.NoError(t, err)
		for k := range seq {
			out = append(out, string(k))
		}
		return nil
	}))
	return out
}

func rcount(t *testing.T, db *gneiss.DB, bucket []byte) int {
	t.Helper()
	n := 0
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket(bucket)
		if b == nil {
			return nil
		}
		return b.ForEach(func(_, _ []byte) error { n++; return nil })
	}))
	return n
}

// valueBucketExists reports whether the nested value bucket
// _ridx/bucket/name/v/value is present.
func valueBucketExists(t *testing.T, db *gneiss.DB, bucket, name, value string) bool {
	t.Helper()
	found := false
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		root := tx.Bucket([]byte(index.RootBucket))
		if root == nil {
			return nil
		}
		b := root.Bucket([]byte(bucket))
		if b == nil {
			return nil
		}
		n := b.Bucket([]byte(name))
		if n == nil {
			return nil
		}
		v := n.Bucket([]byte(index.ValuesSegment))
		if v == nil {
			return nil
		}
		found = v.Bucket([]byte(value)) != nil
		return nil
	}))
	return found
}

// storedBytes reads the raw envelope bytes for key in bucket.
func storedBytes(t *testing.T, db *gneiss.DB, bucket string, key []byte) []byte {
	t.Helper()
	var out []byte
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket([]byte(bucket))
		require.NotNil(t, b)
		out = append([]byte(nil), b.Get(key)...)
		return nil
	}))
	return out
}

// R-put: CreateRecord maintains the index in the same Tx; stored bytes
// equal records.Marshal of the returned record (first prod Marshal caller).
func TestRecordPutSeekHit(t *testing.T) {
	db := rdbOpen(t)
	rdefine(t, "doc", "by_tag", false, tagsExtractor)

	rec := rcreate(t, db, "doc", mkPayload(t, map[string]any{"tags": []string{"alpha", "beta"}}), nil)

	require.Equal(t, []string{string(rec.Key())}, rseek(t, db, "doc", "by_tag", "alpha"))
	require.Equal(t, []string{string(rec.Key())}, rseek(t, db, "doc", "by_tag", "beta"))
	require.Empty(t, rseek(t, db, "doc", "by_tag", "gamma"))

	raw := storedBytes(t, db, "doc", rec.Key())
	want, err := records.Marshal(rec)
	require.NoError(t, err)
	require.Equal(t, want, raw)

	got, err := func() (records.Record, error) {
		var out records.Record
		err := db.View(func(tx *gneiss.Tx) error {
			var err error
			out, err = tx.GetRecord([]byte("doc"), rec.Key())
			return err
		})
		return out, err
	}()
	require.NoError(t, err)
	require.Equal(t, rec.ID, got.ID)
	require.Equal(t, rec.Type, got.Type)
	require.Equal(t, rec.Data, got.Data)
}

// R-overwrite: re-putting the same record id prunes stale values.
func TestRecordOverwritePrunes(t *testing.T) {
	db := rdbOpen(t)
	rdefine(t, "doc", "by_tag", false, tagsExtractor)

	rec := rcreate(t, db, "doc", mkPayload(t, map[string]any{"tags": []string{"old"}}), nil)
	require.Equal(t, []string{string(rec.Key())}, rseek(t, db, "doc", "by_tag", "old"))

	rec.Data = mkPayload(t, map[string]any{"tags": []string{"new"}})
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.PutRecord(rec, nil)
	}))

	require.Empty(t, rseek(t, db, "doc", "by_tag", "old"))
	require.Equal(t, []string{string(rec.Key())}, rseek(t, db, "doc", "by_tag", "new"))
	require.False(t, valueBucketExists(t, db, "doc", "by_tag", "old"))
	require.Equal(t, 1, rcount(t, db, []byte("doc")))
}

// R-delete: DeleteRecord prunes entries, bykey rows, and the data row in
// the same Tx; shared values survive until the last record goes.
func TestRecordDeletePrunes(t *testing.T) {
	db := rdbOpen(t)
	rdefine(t, "doc", "by_tag", false, tagsExtractor)

	r1 := rcreate(t, db, "doc", mkPayload(t, map[string]any{"tags": []string{"shared", "one"}}), nil)
	r2 := rcreate(t, db, "doc", mkPayload(t, map[string]any{"tags": []string{"shared", "two"}}), nil)

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.DeleteRecord([]byte("doc"), r1.Key())
	}))
	require.Equal(t, []string{string(r2.Key())}, rseek(t, db, "doc", "by_tag", "shared"))
	require.Empty(t, rseek(t, db, "doc", "by_tag", "one"))
	require.Equal(t, 1, rcount(t, db, []byte("doc")))

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.DeleteRecord([]byte("doc"), r2.Key())
	}))
	require.Empty(t, rseek(t, db, "doc", "by_tag", "shared"))
	require.False(t, valueBucketExists(t, db, "doc", "by_tag", "shared"))
	require.Equal(t, 0, rcount(t, db, []byte("doc")))

	// Idempotent: deleting a missing key is nil and writes nothing.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.DeleteRecord([]byte("doc"), r2.Key())
	}))
}

// R-unique: second record carrying the value fails with ErrIndexConflict;
// stored data, index rows, and counters are unchanged.
func TestRecordUniqueConflict(t *testing.T) {
	db := rdbOpen(t)
	rdefine(t, "user", "by_email", true, fieldExtractor("email"))

	r1 := rcreate(t, db, "user", mkPayload(t, map[string]any{"email": "a@x.y"}), nil)

	rec2, err := records.NewRecord("user", mkPayload(t, map[string]any{"email": "a@x.y"}))
	require.NoError(t, err)
	err = db.Update(func(tx *gneiss.Tx) error {
		return tx.PutRecord(rec2, nil)
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, index.ErrIndexConflict), "want ErrIndexConflict, got %v", err)

	// Rejected input left stored data and counters unchanged.
	require.Equal(t, 1, rcount(t, db, []byte("user")))
	require.Equal(t, []string{string(r1.Key())}, rseek(t, db, "user", "by_email", "a@x.y"))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, err := tx.GetRecord([]byte("user"), rec2.Key())
		require.True(t, errors.Is(err, index.ErrRecordNotFound))
		return nil
	}))

	// Re-putting the same record is idempotent, never a self-conflict.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.PutRecord(r1, nil)
	}))
	require.Equal(t, []string{string(r1.Key())}, rseek(t, db, "user", "by_email", "a@x.y"))

	// Moving r1 off the value frees it for a newcomer.
	r1.Data = mkPayload(t, map[string]any{"email": "b@x.y"})
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.PutRecord(r1, nil)
	}))
	r3 := rcreate(t, db, "user", mkPayload(t, map[string]any{"email": "a@x.y"}), nil)
	require.Equal(t, []string{string(r3.Key())}, rseek(t, db, "user", "by_email", "a@x.y"))
}

// R-unique-multi: with two indexes on the bucket, one conflict aborts the
// whole write (validate-before-mutate): no partial rows anywhere.
func TestRecordUniqueConflictAtomic(t *testing.T) {
	db := rdbOpen(t)
	rdefine(t, "user", "by_email", true, fieldExtractor("email"))
	rdefine(t, "user", "by_tag", false, tagsExtractor)

	r1 := rcreate(t, db, "user", mkPayload(t, map[string]any{
		"email": "a@x.y", "tags": []string{"keep"},
	}), nil)
	_ = r1

	err := db.Update(func(tx *gneiss.Tx) error {
		_, err := tx.CreateRecord("user", mkPayload(t, map[string]any{
			"email": "a@x.y", "tags": []string{"fresh"},
		}), nil)
		return err
	})
	require.True(t, errors.Is(err, index.ErrIndexConflict), "got %v", err)
	require.Empty(t, rseek(t, db, "user", "by_tag", "fresh"))
	require.Equal(t, 1, rcount(t, db, []byte("user")))
}

// R-schema: the registry snapshot round-trips through the engine bucket
// in the same Tx as the record write, and survives close/reopen via the
// DB-level loader (open path).
func TestRecordSchemaRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "schema.db")
	db, err := gneiss.Open(path, 0o600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	rdefine(t, "user", "by_email", true, fieldExtractor("email"))

	reg := records.NewRegistry()
	reg.Register("user", 1, 2, func(r records.Record) (records.Record, error) { return r, nil })

	rcreate(t, db, "user", mkPayload(t, map[string]any{"email": "a@x.y"}), reg)

	want := reg.Export()
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		b := tx.Bucket([]byte(records.SchemaBucketName))
		require.NotNil(t, b)
		got, err := records.UnmarshalSchemaVersions(b.Get([]byte("snapshot")))
		require.NoError(t, err)
		require.Equal(t, want, got)
		return nil
	}))
	got, err := db.LoadRecordSchemaVersions()
	require.NoError(t, err)
	require.Equal(t, want, got)

	require.NoError(t, db.Close())
	db2, err := gneiss.Open(path, 0o600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db2.Close() })
	got, err = db2.LoadRecordSchemaVersions()
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// R-schema-absent: fresh databases load an empty map, nil error.
func TestRecordSchemaAbsent(t *testing.T) {
	db := rdbOpen(t)
	got, err := db.LoadRecordSchemaVersions()
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Empty(t, got)
}

// R-fail-closed: no live Definition for the bucket refuses the write and
// changes nothing.
func TestRecordNoDefinitionFailClosed(t *testing.T) {
	db := rdbOpen(t)

	rec, err := records.NewRecord("ghost", mkPayload(t, map[string]any{"x": "y"}))
	require.NoError(t, err)
	err = db.Update(func(tx *gneiss.Tx) error {
		return tx.PutRecord(rec, nil)
	})
	require.True(t, errors.Is(err, index.ErrNoSuchIndex), "got %v", err)
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.Nil(t, tx.Bucket([]byte("ghost")))
		return nil
	}))

	err = db.Update(func(tx *gneiss.Tx) error {
		return tx.DeleteRecord([]byte("ghost"), rec.Key())
	})
	require.True(t, errors.Is(err, index.ErrNoSuchIndex), "got %v", err)

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, err := tx.SeekRecordIndex([]byte("ghost"), []byte("nope"), []byte("v"))
		require.True(t, errors.Is(err, index.ErrNoSuchIndex))
		return nil
	}))
}

// R-corrupt: a hand-edited bykey row fails DeleteRecord closed with the
// record row untouched.
func TestRecordDeleteCorruptBykey(t *testing.T) {
	db := rdbOpen(t)
	rdefine(t, "doc", "by_tag", false, tagsExtractor)

	rec := rcreate(t, db, "doc", mkPayload(t, map[string]any{"tags": []string{"a"}}), nil)

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bykey := tx.Bucket([]byte(index.RootBucket)).
			Bucket([]byte("doc")).
			Bucket([]byte("by_tag")).
			Bucket([]byte(index.ByKeySegment))
		require.NotNil(t, bykey)
		return bykey.Put(rec.Key(), []byte{0xff, 0x00})
	}))

	err := db.Update(func(tx *gneiss.Tx) error {
		return tx.DeleteRecord([]byte("doc"), rec.Key())
	})
	require.Error(t, err)

	raw := storedBytes(t, db, "doc", rec.Key())
	require.NotEmpty(t, raw, "record row must survive a corrupt-bykey abort")
}

// R-validation: empty and reserved types fail closed and write nothing.
func TestRecordCreateValidation(t *testing.T) {
	db := rdbOpen(t)
	rdefine(t, "doc", "by_tag", false, tagsExtractor)

	for _, tc := range []struct {
		name string
		typ  string
	}{
		{"empty-type", ""},
		{"reserved-root", index.RootBucket},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := db.Update(func(tx *gneiss.Tx) error {
				_, err := tx.CreateRecord(tc.typ, mkPayload(t, map[string]any{"x": "y"}), nil)
				return err
			})
			require.Error(t, err)
		})
	}
	require.Equal(t, 0, rcount(t, db, []byte("doc")))
}

// R-mapping: the Type names the bucket (identity mapping); sibling types
// stay isolated.
func TestRecordTypeBucketIsolation(t *testing.T) {
	db := rdbOpen(t)
	rdefine(t, "cats", "by_tag", false, tagsExtractor)
	rdefine(t, "dogs", "by_tag", false, tagsExtractor)

	c := rcreate(t, db, "cats", mkPayload(t, map[string]any{"tags": []string{"miau"}}), nil)
	d := rcreate(t, db, "dogs", mkPayload(t, map[string]any{"tags": []string{"miau"}}), nil)

	require.Equal(t, []string{string(c.Key())}, rseek(t, db, "cats", "by_tag", "miau"))
	require.Equal(t, []string{string(d.Key())}, rseek(t, db, "dogs", "by_tag", "miau"))
	require.Equal(t, 1, rcount(t, db, []byte("cats")))
	require.Equal(t, 1, rcount(t, db, []byte("dogs")))
}
