package importsqlite_test

import (
	"encoding/json"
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

// T3 freeze pin (S1,S2): per-row Load MUST be bare Put only — one data
// write per row, zero index/FTS/TTL fan-out — with Reindex paying the
// declared secondaries/FTS exactly once afterwards. If Load ever calls
// PutIndexed/PutWithTTL/FTSIndex per row, the zero-sidecar assertions
// below go red.
func TestLoadDefersFanOutToReindex(t *testing.T) {
	dump := writeDump(t, "fan.dump", mapDump)
	mp := writeTempMap(t, "fan.json", `{"tables":{"t":{"bucket":"b","indexes":[{"name":"byname","column":"name"}],"fts":[{"name":"docs","columns":["name"]}]}}}`)
	db := openImportDB(t)
	lr, err := importsqlite.Load(db, importsqlite.ImportOptions{
		Dialect:  importsqlite.DialectSQLite,
		DumpPath: dump,
		MapPath:  mp,
	})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if lr.RowCounts["t"] != 2 {
		t.Fatalf("rows = %v, want 2", lr.RowCounts)
	}
	if n := bucketCount(t, db, "b"); n != 2 {
		t.Fatalf("bucket b = %d keys, want 2", n)
	}
	// Load phase: every declared sidecar exists (creation reserves it)
	// but stays empty — no per-row fan-out happened.
	for _, name := range []string{"_idx_byname_entry", "_idx_byname_bykey", "_fts_docs_docs", "_fts_docs_terms"} {
		if n := bucketCount(t, db, name); n != 0 {
			t.Fatalf("Load-phase sidecar %s = %d keys, want 0 (bare Put only)", name, n)
		}
	}
	// The stale sidecar is detectable: index verification fails until
	// Reindex runs (reindex is necessary).
	if err := db.VerifyIndex([]byte("byname")); err == nil {
		t.Fatal("VerifyIndex clean right after Load: want mismatch (reindex necessary)")
	}
	// Reindex phase: pays each declared index exactly once.
	if err := importsqlite.Reindex(db, lr); err != nil {
		t.Fatalf("Reindex: %v", err)
	}
	if n := bucketCount(t, db, "_idx_byname_entry"); n != 2 {
		t.Fatalf("index entries = %d, want 2", n)
	}
	if n := bucketCount(t, db, "_fts_docs_docs"); n != 2 {
		t.Fatalf("fts docs = %d, want 2", n)
	}
	if err := db.VerifyIndex([]byte("byname")); err != nil {
		t.Fatalf("VerifyIndex after Reindex: %v", err)
	}
	if err := importsqlite.Verify(db, lr); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

const ttlOptDump = `PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE "t" ("id" INTEGER PRIMARY KEY, "name" TEXT, "ttl" INTEGER);
INSERT INTO "t" VALUES(1,'ada',60);
INSERT INTO "t" VALUES(2,'grace',NULL);
COMMIT;
`

// T3 freeze pin (S1,S2): TTL is opt-in per row via TTLForRow.hasTTL — a
// row without TTL is exactly one bare Put with no sidecars, while a row
// with TTL pays PutWithTTL. If Load ever applies TTL unconditionally,
// the __ttl_b_at count below goes red (want 1, only the ttl=60 row).
func TestLoadTTLIsOptInPerRow(t *testing.T) {
	dump := writeDump(t, "ttl.dump", ttlOptDump)
	mp := writeTempMap(t, "ttl.json", `{"tables":{"t":{"bucket":"b","ttl_column":"ttl"}}}`)
	db := openImportDB(t)
	lr, err := importsqlite.Load(db, importsqlite.ImportOptions{
		Dialect:  importsqlite.DialectSQLite,
		DumpPath: dump,
		MapPath:  mp,
	})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if lr.RowCounts["t"] != 2 || bucketCount(t, db, "b") != 2 {
		t.Fatalf("rows = %v", lr.RowCounts)
	}
	if strings.Join(lr.TTLBuckets, ",") != "b" {
		t.Fatalf("ttl buckets = %+v, want [b]", lr.TTLBuckets)
	}
	// Exactly the ttl=60 row carries expiry sidecars; the NULL-ttl row
	// is one bare Put with nothing extra.
	if n := bucketCount(t, db, "__ttl_b_at"); n != 1 {
		t.Fatalf("__ttl_b_at = %d keys, want 1 (only the ttl=60 row)", n)
	}
	if n := bucketCount(t, db, "__ttl_b_byexp"); n != 1 {
		t.Fatalf("__ttl_b_byexp = %d keys, want 1", n)
	}
	if err := db.VerifyTTL([]byte("b")); err != nil {
		t.Fatalf("VerifyTTL: %v", err)
	}
	// No TTL declared anywhere: zero TTL sidecars, TTL verifies clean.
	plain := openImportDB(t)
	plr, err := importsqlite.Load(plain, importsqlite.ImportOptions{
		Dialect:  importsqlite.DialectSQLite,
		DumpPath: dump,
	})
	if err != nil {
		t.Fatalf("plain Load: %v", err)
	}
	if len(plr.TTLBuckets) != 0 {
		t.Fatalf("ttl buckets = %+v, want none", plr.TTLBuckets)
	}
	if n := bucketCount(t, plain, dbBucketName()); n != 2 {
		t.Fatalf("plain bucket t = %d keys, want 2", n)
	}
	if n := bucketCount(t, plain, "__ttl_t_at"); n != 0 {
		t.Fatalf("__ttl_t_at = %d keys, want 0 (no TTL configured)", n)
	}
	if err := plain.VerifyTTL([]byte("t")); err != nil {
		t.Fatalf("plain VerifyTTL: %v", err)
	}
}

func dbBucketName() string { return "t" }

const blobIdxDump = `PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE "t" ("id" INTEGER PRIMARY KEY, "bin" BLOB);
INSERT INTO "t" VALUES(1,X'0102');
INSERT INTO "t" VALUES(2,X'FF');
COMMIT;
`

// T3 freeze pin (S1,S3): never index a blob column. Load stays bare
// (extraction never runs per row, so blobs load fine), and Reindex
// fails closed BEFORE mutating — the reduced index stays empty, data
// untouched, codec unchanged.
func TestReindexBlobColumnFailsClosed(t *testing.T) {
	dump := writeDump(t, "blob.dump", blobIdxDump)
	mp := writeTempMap(t, "blob.json", `{"tables":{"t":{"bucket":"b","indexes":[{"name":"bybin","column":"bin"}]}}}`)
	db := openImportDB(t)
	lr, err := importsqlite.Load(db, importsqlite.ImportOptions{
		Dialect:  importsqlite.DialectSQLite,
		DumpPath: dump,
		MapPath:  mp,
	})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if n := bucketCount(t, db, "b"); n != 2 {
		t.Fatalf("bucket b = %d keys, want 2 (blobs load as data)", n)
	}
	err = importsqlite.Reindex(db, lr)
	if err == nil {
		t.Fatal("Reindex blob column: want cannot-index error, got nil")
	}
	if !strings.Contains(err.Error(), "cannot index") {
		t.Fatalf("Reindex blob column: want cannot-index error, got %v", err)
	}
	// Validation precedes mutation: no half-built index, data intact.
	if n := bucketCount(t, db, "_idx_bybin_entry"); n != 0 {
		t.Fatalf("_idx_bybin_entry = %d keys, want 0 (fail-closed before mutation)", n)
	}
	if n := bucketCount(t, db, "b"); n != 2 {
		t.Fatalf("bucket b = %d keys, want 2 (data untouched)", n)
	}
	if verr := db.VerifyIndex([]byte("bybin")); verr == nil {
		t.Fatal("VerifyIndex clean after refused reindex: want mismatch")
	}
}

// T3 interplay pin (S1,S2): DB.BulkPut must not reintroduce per-row
// fan-out. BulkPut's body is bare bucket.Put only (db.go BulkPut), so a
// bulk-loaded bucket leaves _idx_*/_fts_* sidecars empty exactly like
// the importer Load phase does; Reindex stays necessary + sufficient.
func TestBulkPutIntroducesNoFanOut(t *testing.T) {
	db := openImportDB(t)
	gneiss.RegisterExtract([]byte("byname"), func(_, val []byte) ([]string, error) {
		var obj map[string]any
		if err := json.Unmarshal(val, &obj); err != nil {
			return nil, err
		}
		s, _ := obj["name"].(string)
		if s == "" {
			return nil, nil
		}
		return []string{s}, nil
	})
	t.Cleanup(func() { gneiss.RegisterExtract([]byte("byname"), nil) })
	err := db.Update(func(tx *gneiss.Tx) error {
		if _, err := tx.CreateBucketIfNotExists([]byte("users")); err != nil {
			return err
		}
		if err := tx.CreateIndex([]byte("byname"), []byte("users"), gneiss.IndexOpts{VersionKey: "v1"}); err != nil {
			return err
		}
		return tx.CreateFTSIndex([]byte("docs"))
	})
	if err != nil {
		t.Fatal(err)
	}
	rep, err := db.BulkPut([]byte("users"), []gneiss.BulkPair{
		{Key: []byte("user:1"), Value: []byte(`{"name":"ada"}`)},
		{Key: []byte("user:2"), Value: []byte(`{"name":"grace"}`)},
	}, 1)
	if err != nil {
		t.Fatalf("BulkPut: %v", err)
	}
	if rep.CommittedKeys != 2 {
		t.Fatalf("CommittedKeys = %d, want 2", rep.CommittedKeys)
	}
	if n := bucketCount(t, db, "users"); n != 2 {
		t.Fatalf("bucket users = %d keys, want 2", n)
	}
	for _, name := range []string{"_idx_byname_entry", "_idx_byname_bykey", "_fts_docs_terms", "_fts_docs_docs"} {
		if n := bucketCount(t, db, name); n != 0 {
			t.Fatalf("BulkPut sidecar %s = %d keys, want 0 (bare Put only)", name, n)
		}
	}
	if err := db.VerifyIndex([]byte("byname")); err == nil {
		t.Fatal("VerifyIndex clean after BulkPut: want mismatch (reindex necessary)")
	}
}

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
