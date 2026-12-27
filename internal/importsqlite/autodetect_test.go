package importsqlite_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Seinra/gneiss/v2/internal/importsqlite"
)

// A dump whose first non-empty line is BEGIN TRANSACTION: DetectDialect
// semantics say sqlite (anything but the turso preamble).
const autoSQLiteDump = `BEGIN TRANSACTION;
CREATE TABLE "t" ("id" INTEGER PRIMARY KEY, "name" TEXT);
INSERT INTO "t" VALUES(1,'ada');
COMMIT;
`

func TestLoadAutoDetectsTursoFixture(t *testing.T) {
	db := openImportDB(t)
	rep, err := importsqlite.Load(db, importsqlite.ImportOptions{
		DumpPath: filepath.Join("testdata", "turso.dump"),
	})
	if err != nil {
		t.Fatalf("Load turso fixture with empty dialect: %v", err)
	}
	if rep.Dialect != importsqlite.DialectTurso {
		t.Fatalf("resolved dialect = %v, want turso", rep.Dialect)
	}
	if rep.RowCounts["notes"] != 2 {
		t.Fatalf("rows = %v, want notes=2", rep.RowCounts)
	}
	if n := bucketCount(t, db, "notes"); n != 2 {
		t.Fatalf("bucket notes = %d keys, want 2", n)
	}
	if rep.Skipped["turso-type"] == 0 || rep.Skipped["turso-internal"] == 0 {
		t.Fatalf("skipped = %v, want turso-type and turso-internal counted", rep.Skipped)
	}
	if n := bucketCount(t, db, "__turso_sync_meta"); n != 0 {
		t.Fatalf("internal turso bucket = %d keys, want 0 (skipped)", n)
	}
}

func TestLoadAutoDetectsSQLiteDump(t *testing.T) {
	dump := writeDump(t, "auto-sqlite.dump", autoSQLiteDump)
	db := openImportDB(t)
	rep, err := importsqlite.Load(db, importsqlite.ImportOptions{DumpPath: dump})
	if err != nil {
		t.Fatalf("Load sqlite dump with empty dialect: %v", err)
	}
	if rep.Dialect != importsqlite.DialectSQLite {
		t.Fatalf("resolved dialect = %v, want sqlite", rep.Dialect)
	}
	if rep.RowCounts["t"] != 1 || bucketCount(t, db, "t") != 1 {
		t.Fatalf("rows = %v, want t=1", rep.RowCounts)
	}
}

func TestLoadExplicitDialectWinsOverDetection(t *testing.T) {
	// Explicit sqlite on a turso dump still fails closed at parse:
	// detection must never override an explicit dialect.
	db := openImportDB(t)
	if _, err := importsqlite.Load(db, importsqlite.ImportOptions{
		Dialect:  importsqlite.DialectSQLite,
		DumpPath: filepath.Join("testdata", "turso.dump"),
	}); err == nil {
		t.Fatal("explicit sqlite on turso dump: want CREATE TYPE fail-closed error, got nil")
	}
	if n := bucketCount(t, db, "notes"); n != 0 {
		t.Fatalf("explicit sqlite on turso dump wrote %d keys, want 0", n)
	}
	// Explicit turso on a sqlite-first-line dump loads as turso.
	db2 := openImportDB(t)
	rep, err := importsqlite.Load(db2, importsqlite.ImportOptions{
		Dialect:  importsqlite.DialectTurso,
		DumpPath: writeDump(t, "exp-turso.dump", autoSQLiteDump),
	})
	if err != nil {
		t.Fatalf("explicit turso on sqlite dump: %v", err)
	}
	if rep.RowCounts["t"] != 1 {
		t.Fatalf("rows = %v, want t=1", rep.RowCounts)
	}
	if rep.Dialect != importsqlite.DialectTurso {
		t.Fatalf("resolved dialect = %v, want explicit turso", rep.Dialect)
	}
}

func TestLoadAutoRejectsSchemaAndTable(t *testing.T) {
	dump := writeDump(t, "auto.dump", autoSQLiteDump)
	db := openImportDB(t)
	if _, err := importsqlite.Load(db, importsqlite.ImportOptions{
		DumpPath:   dump,
		SchemaPath: writeDump(t, "s.sql", "CREATE TABLE \"t\" (\"id\" INTEGER);\n"),
	}); err == nil || !strings.Contains(err.Error(), "auto-detect") {
		t.Fatalf("auto + --schema: want auto-detect error, got %v", err)
	}
	if _, err := importsqlite.Load(db, importsqlite.ImportOptions{
		DumpPath: dump,
		Table:    "t",
	}); err == nil || !strings.Contains(err.Error(), "auto-detect") {
		t.Fatalf("auto + --table: want auto-detect error, got %v", err)
	}
	if n := bucketCount(t, db, "t"); n != 0 {
		t.Fatalf("auto + schema/table wrote %d keys, want 0", n)
	}
}

func TestLoadAutoOversizeFirstLineFailsClosed(t *testing.T) {
	// A first line far beyond the sniff bound must surface as an error,
	// never a silent sqlite fallback that loads the file anyway.
	content := "-- " + strings.Repeat("x", 70000) + "\n" + autoSQLiteDump
	dump := writeDump(t, "bigfirst.dump", content)
	db := openImportDB(t)
	_, err := importsqlite.Load(db, importsqlite.ImportOptions{DumpPath: dump})
	if err == nil || !strings.Contains(err.Error(), "sniff") {
		t.Fatalf("oversize first line: want sniff error, got %v", err)
	}
	if n := bucketCount(t, db, "t"); n != 0 {
		t.Fatalf("oversize first line wrote %d keys, want 0", n)
	}
}

func TestLoadAutoEmptyFileDefaultsSQLite(t *testing.T) {
	dump := writeDump(t, "empty.dump", "")
	db := openImportDB(t)
	rep, err := importsqlite.Load(db, importsqlite.ImportOptions{DumpPath: dump})
	if err != nil {
		t.Fatalf("Load empty file with empty dialect: %v", err)
	}
	if rep.Dialect != importsqlite.DialectSQLite {
		t.Fatalf("resolved dialect = %v, want sqlite for empty file", rep.Dialect)
	}
	if len(rep.Tables) != 0 {
		t.Fatalf("tables = %+v, want none", rep.Tables)
	}
}

func TestLoadAutoDirectoryFailsClosed(t *testing.T) {
	db := openImportDB(t)
	if _, err := importsqlite.Load(db, importsqlite.ImportOptions{DumpPath: t.TempDir()}); err == nil {
		t.Fatal("auto-detect on a directory: want error, got nil")
	}
}

// Native-review advisory R3-001: documented first-non-empty-line sniff
// must skip leading blank/whitespace-only lines before the turso marker.
func TestLoadAutoLeadingBlankLinesBeforeTursoMarker(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "turso.dump"))
	if err != nil {
		t.Fatal(err)
	}
	dump := writeDump(t, "blank-turso.dump", "\n   \n\t\n"+string(raw))
	db := openImportDB(t)
	rep, err := importsqlite.Load(db, importsqlite.ImportOptions{DumpPath: dump})
	if err != nil {
		t.Fatalf("Load blank-prefixed turso dump with empty dialect: %v", err)
	}
	if rep.Dialect != importsqlite.DialectTurso {
		t.Fatalf("resolved dialect = %v, want turso", rep.Dialect)
	}
	if rep.RowCounts["notes"] != 2 || bucketCount(t, db, "notes") != 2 {
		t.Fatalf("rows = %v, want notes=2 loaded", rep.RowCounts)
	}
}

func TestLoadAutoAllBlankFileDefaultsSQLite(t *testing.T) {
	dump := writeDump(t, "allblank.dump", "\n   \n\t\n\n")
	db := openImportDB(t)
	rep, err := importsqlite.Load(db, importsqlite.ImportOptions{DumpPath: dump})
	if err != nil {
		t.Fatalf("Load all-blank file with empty dialect: %v", err)
	}
	if rep.Dialect != importsqlite.DialectSQLite {
		t.Fatalf("resolved dialect = %v, want sqlite for all-blank file", rep.Dialect)
	}
	if len(rep.Tables) != 0 {
		t.Fatalf("tables = %+v, want none", rep.Tables)
	}
}
