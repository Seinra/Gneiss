package importsqlite_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/internal/importsqlite"
)

func writeDump(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	return p
}

const miniDump = `PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE "users" ("id" INTEGER PRIMARY KEY, "name" TEXT, "age" INTEGER);
INSERT INTO "users" VALUES(1,'ada',36);
INSERT INTO "users" VALUES(2,'grace',85);
INSERT INTO "users" VALUES(3,'linn',44);
COMMIT;
`

func openImportDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, err := gneiss.Open(filepath.Join(t.TempDir(), "dst.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func bucketCount(t *testing.T, db *gneiss.DB, bucket string) int {
	t.Helper()
	n := 0
	err := db.View(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket([]byte(bucket))
		if bkt == nil {
			return nil
		}
		return bkt.ForEach(func(k, v []byte) error {
			if v != nil {
				n++
			}
			return nil
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestImportCanonicalEndToEnd(t *testing.T) {
	dump := writeDump(t, "mini.dump", miniDump)
	db := openImportDB(t)
	var progressed uint64
	rep, err := importsqlite.Import(db, importsqlite.ImportOptions{
		Dialect:          importsqlite.DialectSQLite,
		DumpPath:         dump,
		TxMaxSize:        40, // tiny: forces multiple chunks.
		ProgressInterval: 1,
		OnProgress:       func(rows uint64) { progressed = rows },
		SpotN:            100,
	})
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	if rep.RowCounts["users"] != 3 {
		t.Fatalf("rows = %v", rep.RowCounts)
	}
	if rep.Chunks < 2 {
		t.Fatalf("chunks = %d, want >1 (tiny TxMaxSize must split)", rep.Chunks)
	}
	if progressed != 3 {
		t.Fatalf("progressed = %d, want 3", progressed)
	}
	if n := bucketCount(t, db, "users"); n != 3 {
		t.Fatalf("bucket users = %d keys, want 3", n)
	}
	// Exact stored bytes are hand-derived from the mapper contract.
	err = db.View(func(tx *gneiss.Tx) error {
		got := tx.Bucket([]byte("users")).Get(mustRowKey(t, 1))
		if string(got) != `{"id":1,"name":"ada","age":36}` {
			t.Fatalf("row1 = %s", got)
		}
		for chk := range tx.Check() {
			t.Fatalf("Check: %v", chk)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Resume-by-rerun is idempotent: same keys, same bytes.
	rep2, err := importsqlite.Import(db, importsqlite.ImportOptions{
		Dialect:  importsqlite.DialectSQLite,
		DumpPath: dump,
	})
	if err != nil {
		t.Fatalf("rerun Import: %v", err)
	}
	if rep2.RowCounts["users"] != 3 || bucketCount(t, db, "users") != 3 {
		t.Fatalf("rerun changed data: %+v", rep2.RowCounts)
	}
}

func mustRowKey(t *testing.T, id int64) []byte {
	t.Helper()
	k, err := importsqlite.EncodeKey(usersTable(), convFor("users"),
		importsqlite.Row{Table: "users", Columns: []string{"id"}, Values: []importsqlite.Value{intVal(id)}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

const mapDump = `PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE "t" ("id" INTEGER PRIMARY KEY, "name" TEXT);
INSERT INTO "t" VALUES(1,'ada');
INSERT INTO "t" VALUES(2,'grace');
COMMIT;
`

func TestImportWithMapReindexAndVerify(t *testing.T) {
	dump := writeDump(t, "m.dump", mapDump)
	mp := writeTempMap(t, "m.json", `{"tables":{"t":{"bucket":"b","indexes":[{"name":"byname","column":"name"}],"fts":[{"name":"docs","columns":["name"]}],"ttl_secs":60}}}`)
	db := openImportDB(t)
	rep, err := importsqlite.Import(db, importsqlite.ImportOptions{
		Dialect:  importsqlite.DialectSQLite,
		DumpPath: dump,
		MapPath:  mp,
	})
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	if strings.Join(rep.IndexNames, ",") != "byname" || strings.Join(rep.FTSNames, ",") != "docs" {
		t.Fatalf("rep = %+v", rep)
	}
	if strings.Join(rep.TTLBuckets, ",") != "b" {
		t.Fatalf("ttl buckets = %+v", rep.TTLBuckets)
	}
	// Reindex ran, not just verified trivially: sidecars are populated.
	if n := bucketCount(t, db, "_idx_byname_entry"); n != 2 {
		t.Fatalf("index entries = %d, want 2", n)
	}
	if n := bucketCount(t, db, "_fts_docs_docs"); n != 2 {
		t.Fatalf("fts docs = %d, want 2", n)
	}
	if err := db.VerifyIndex([]byte("byname")); err != nil {
		t.Fatalf("VerifyIndex: %v", err)
	}
	if err := db.VerifyTTL([]byte("b")); err != nil {
		t.Fatalf("VerifyTTL: %v", err)
	}
}

func TestVerifyFailsClosedOnDrift(t *testing.T) {
	dump := writeDump(t, "d.dump", mapDump)
	mp := writeTempMap(t, "d.json", `{"tables":{"t":{"bucket":"b","indexes":[{"name":"byname","column":"name"}]}}}`)
	db := openImportDB(t)
	lr, err := importsqlite.Load(db, importsqlite.ImportOptions{
		Dialect:  importsqlite.DialectSQLite,
		DumpPath: dump,
		MapPath:  mp,
	})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if err := importsqlite.Reindex(db, lr); err != nil {
		t.Fatalf("Reindex: %v", err)
	}
	if err := importsqlite.Verify(db, lr); err != nil {
		t.Fatalf("Verify clean: %v", err)
	}
	// Drift after reindex: bare extra write with no reindex.
	err = db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("b")).Put(mustRowKey(t, 9), []byte(`{"id":9,"name":"new"}`))
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := importsqlite.Verify(db, lr); err == nil {
		t.Fatal("Verify after drift: want count/index mismatch error, got nil")
	}
	// And spot corruption is caught: restore count, poison a sample.
	err = db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte("b")).Delete(mustRowKey(t, 9))
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(lr.Samples) == 0 {
		t.Fatal("want non-empty spot samples (foundSeed guard)")
	}
	err = db.Update(func(tx *gneiss.Tx) error {
		return tx.Bucket([]byte(lr.Samples[0].Bucket)).Put(lr.Samples[0].Key, []byte(`{"id":1,"name":"POISON"}`))
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := importsqlite.Verify(db, lr); err == nil {
		t.Fatal("Verify after spot corruption: want mismatch error, got nil")
	}
}

func TestImportFailClosedTable(t *testing.T) {
	dump := writeDump(t, "f.dump", miniDump)
	db := openImportDB(t)
	base := importsqlite.ImportOptions{Dialect: importsqlite.DialectSQLite, DumpPath: dump}
	for _, tc := range []struct {
		name string
		mut  func(*importsqlite.ImportOptions)
	}{
		{"missing-dump", func(o *importsqlite.ImportOptions) { o.DumpPath = filepath.Join(t.TempDir(), "nope.dump") }},
		{"missing-map", func(o *importsqlite.ImportOptions) { o.MapPath = filepath.Join(t.TempDir(), "nope.json") }},
		{"sqlrite-needs-schema", func(o *importsqlite.ImportOptions) { o.Dialect = importsqlite.DialectSqlriteCSV }},
		{"sqlrite-needs-table", func(o *importsqlite.ImportOptions) {
			o.Dialect = importsqlite.DialectSqlriteCSV
			o.SchemaPath = writeDump(t, "s.sql", "CREATE TABLE t(a TEXT);\n")
		}},
		{"table-forbidden-for-sql", func(o *importsqlite.ImportOptions) { o.Table = "users" }},
		{"unknown-table-insert", func(o *importsqlite.ImportOptions) {
			o.DumpPath = writeDump(t, "u.dump", "CREATE TABLE a(x TEXT);\nINSERT INTO b VALUES(1);\n")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := base
			tc.mut(&opts)
			if _, err := importsqlite.Import(db, opts); err == nil {
				t.Fatalf("%s: want error, got nil", tc.name)
			}
		})
	}
}

func TestImportSkipRowsStableKeys(t *testing.T) {
	dump := writeDump(t, "s.dump", miniDump)
	db := openImportDB(t)
	rep, err := importsqlite.Import(db, importsqlite.ImportOptions{
		Dialect:  importsqlite.DialectSQLite,
		DumpPath: dump,
		SkipRows: 1,
	})
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	if rep.RowCounts["users"] != 2 || rep.SkippedRows != 1 {
		t.Fatalf("rep = %+v skipped=%d", rep.RowCounts, rep.SkippedRows)
	}
	if n := bucketCount(t, db, "users"); n != 2 {
		t.Fatalf("bucket = %d, want 2", n)
	}
	full := openImportDB(t)
	if _, err := importsqlite.Import(full, importsqlite.ImportOptions{
		Dialect:  importsqlite.DialectSQLite,
		DumpPath: dump,
	}); err != nil {
		t.Fatal(err)
	}
	// Keys are dump-ordinal: skipped rerun reproduces identical bytes.
	err = db.View(func(tx *gneiss.Tx) error {
		return full.View(func(ftx *gneiss.Tx) error {
			b, fb := tx.Bucket([]byte("users")), ftx.Bucket([]byte("users"))
			return b.ForEach(func(k, v []byte) error {
				if fv := fb.Get(k); string(fv) != string(v) {
					t.Fatalf("key %x differs between skip/full runs", k)
				}
				return nil
			})
		})
	})
	if err != nil {
		t.Fatal(err)
	}
}
