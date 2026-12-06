package importsqlite_test

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Seinra/gneiss/v2/internal/importsqlite"
)

var updateGolden = flag.Bool("update", false, "regenerate golden files")

func readFixture(t *testing.T, name string) *os.File {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func schemaMap(tables []*importsqlite.Table) map[string]*importsqlite.Table {
	m := make(map[string]*importsqlite.Table, len(tables))
	for _, tb := range tables {
		m[tb.Name] = tb
	}
	return m
}

func collectRows(t *testing.T, src string, dialect importsqlite.Dialect, schema map[string]*importsqlite.Table) ([]importsqlite.Row, *importsqlite.Stats) {
	t.Helper()
	var rows []importsqlite.Row
	stats, err := importsqlite.ScanRows(strings.NewReader(src), dialect, schema, func(r importsqlite.Row) error {
		rows = append(rows, r)
		return nil
	})
	if err != nil {
		t.Fatalf("ScanRows: %v", err)
	}
	return rows, stats
}

func TestParseSchemaCanonical(t *testing.T) {
	tables, stats, err := importsqlite.ParseSchema(readFixture(t, "users.dump"), importsqlite.DialectSQLite)
	if err != nil {
		t.Fatalf("ParseSchema: %v", err)
	}
	if len(tables) != 1 {
		t.Fatalf("got %d tables, want 1 (users; sqlite_sequence is system)", len(tables))
	}
	tb := tables[0]
	if tb.Name != "users" {
		t.Fatalf("table = %q, want users", tb.Name)
	}
	wantCols := []string{"id", "name", "age", "score", "avatar"}
	if strings.Join(tb.Columns, ",") != strings.Join(wantCols, ",") {
		t.Fatalf("columns = %v, want %v", tb.Columns, wantCols)
	}
	if stats.Skipped["system"] == 0 {
		t.Fatalf("want sqlite_sequence skips counted, got %+v", stats.Skipped)
	}
	if stats.Skipped["index"] == 0 || stats.Skipped["analyze"] == 0 || stats.Skipped["pragma"] == 0 {
		t.Fatalf("want index/analyze/pragma skips counted, got %+v", stats.Skipped)
	}
}

func TestScanRowsCanonical(t *testing.T) {
	tables, _, err := importsqlite.ParseSchema(readFixture(t, "users.dump"), importsqlite.DialectSQLite)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join("testdata", "users.dump"))
	if err != nil {
		t.Fatal(err)
	}
	rows, stats := collectRows(t, string(raw), importsqlite.DialectSQLite, schemaMap(tables))
	if len(rows) != 3 {
		t.Fatalf("got %d rows, want 3", len(rows))
	}
	if stats.Rows != 3 {
		t.Fatalf("stats.Rows = %d, want 3", stats.Rows)
	}
	r0 := rows[0]
	if r0.Table != "users" || len(r0.Columns) != 5 || len(r0.Values) != 5 {
		t.Fatalf("r0 = %#v", r0)
	}
	if !r0.Values[0].IsInt || r0.Values[0].I != 1 {
		t.Fatalf("r0 id = %#v", r0.Values[0])
	}
	if !r0.Values[4].IsBlob {
		t.Fatalf("r0 avatar = %#v, want blob", r0.Values[4])
	}
	if !rows[1].Values[1].IsText || rows[1].Values[1].S != "o'brien" {
		t.Fatalf("r1 name = %#v", rows[1].Values[1])
	}
	if !rows[1].Values[2].IsNull {
		t.Fatalf("r1 age = %#v, want NULL", rows[1].Values[2])
	}
}

func TestScanRowsPreserveRowidForm(t *testing.T) {
	tables, _, err := importsqlite.ParseSchema(readFixture(t, "preserve_rowid.dump"), importsqlite.DialectSQLite)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join("testdata", "preserve_rowid.dump"))
	if err != nil {
		t.Fatal(err)
	}
	rows, _ := collectRows(t, string(raw), importsqlite.DialectSQLite, schemaMap(tables))
	if len(rows) != 2 {
		t.Fatalf("got %d rows, want 2", len(rows))
	}
	if strings.Join(rows[0].Columns, ",") != "rowid,k,v" {
		t.Fatalf("columns = %v", rows[0].Columns)
	}
	if !rows[0].Values[0].IsInt || rows[0].Values[0].I != 41 {
		t.Fatalf("rowid = %#v", rows[0].Values[0])
	}
	if !rows[1].Values[2].IsText || rows[1].Values[2].S != "it's; quoted -- yes /* ok */" {
		t.Fatalf("quoted text = %#v", rows[1].Values[2])
	}
}

func TestTursoDeltasAccepted(t *testing.T) {
	tables, stats, err := importsqlite.ParseSchema(readFixture(t, "turso.dump"), importsqlite.DialectTurso)
	if err != nil {
		t.Fatalf("ParseSchema turso: %v", err)
	}
	if len(tables) != 1 || tables[0].Name != "notes" {
		t.Fatalf("tables = %+v, want only notes", tables)
	}
	if stats.Skipped["turso-type"] == 0 {
		t.Fatalf("want CREATE TYPE skip counted, got %+v", stats.Skipped)
	}
	if stats.Skipped["turso-internal"] == 0 {
		t.Fatalf("want __turso_* skip counted, got %+v", stats.Skipped)
	}
	raw, err := os.ReadFile(filepath.Join("testdata", "turso.dump"))
	if err != nil {
		t.Fatal(err)
	}
	rows, _ := collectRows(t, string(raw), importsqlite.DialectTurso, schemaMap(tables))
	if len(rows) != 2 {
		t.Fatalf("got %d rows, want 2 (internal insert skipped)", len(rows))
	}
	if !rows[0].Values[1].IsText || rows[0].Values[1].S != "hello; world -- not a comment /* nope */" {
		t.Fatalf("quoted payload split: %#v", rows[0].Values[1])
	}
}

func TestSQLiteDialectRejectsTursoTypeFailsClosed(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "turso.dump"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := importsqlite.ParseSchema(strings.NewReader(string(raw)), importsqlite.DialectSQLite); err == nil {
		t.Fatal("sqlite dialect on turso dump: want fail-closed error for CREATE TYPE, got nil")
	}
}

func TestUnknownTableInsertFailsClosed(t *testing.T) {
	tables, _, err := importsqlite.ParseSchema(readFixture(t, "users.dump"), importsqlite.DialectSQLite)
	if err != nil {
		t.Fatal(err)
	}
	_, err = importsqlite.ScanRows(
		strings.NewReader("INSERT INTO nope VALUES(1);"),
		importsqlite.DialectSQLite, schemaMap(tables),
		func(r importsqlite.Row) error { return nil },
	)
	if err == nil {
		t.Fatal("insert into unknown table: want error, got nil")
	}
}

func TestArityMismatchFailsClosed(t *testing.T) {
	tables, _, err := importsqlite.ParseSchema(readFixture(t, "users.dump"), importsqlite.DialectSQLite)
	if err != nil {
		t.Fatal(err)
	}
	_, err = importsqlite.ScanRows(
		strings.NewReader("INSERT INTO \"users\" VALUES(1,'x');"),
		importsqlite.DialectSQLite, schemaMap(tables),
		func(r importsqlite.Row) error { return nil },
	)
	if err == nil {
		t.Fatal("arity mismatch: want error, got nil")
	}
}

func TestDialectParseAndDetect(t *testing.T) {
	for in, want := range map[string]importsqlite.Dialect{
		"sqlite": DialectOf("sqlite"), "turso": DialectOf("turso"),
		"sqlrite-csv": DialectOf("sqlrite-csv"), "sqlrite-json": DialectOf("sqlrite-json"),
	} {
		d, err := importsqlite.ParseDialect(in)
		if err != nil || d != want {
			t.Fatalf("ParseDialect(%q) = %v,%v want %v,nil", in, d, err, want)
		}
	}
	if _, err := importsqlite.ParseDialect("parquet"); err == nil {
		t.Fatal("ParseDialect(parquet): want error, got nil")
	}
	if got := importsqlite.DetectDialect("PRAGMA foreign_keys=OFF;\n"); got != importsqlite.DialectTurso {
		t.Fatalf("DetectDialect pragma = %v, want turso", got)
	}
	if got := importsqlite.DetectDialect("CREATE TYPE x AS ENUM ('a');\n"); got != importsqlite.DialectTurso {
		t.Fatalf("DetectDialect create-type = %v, want turso", got)
	}
	if got := importsqlite.DetectDialect("BEGIN TRANSACTION;\n"); got != importsqlite.DialectSQLite {
		t.Fatalf("DetectDialect begin = %v, want sqlite", got)
	}
}

func DialectOf(s string) importsqlite.Dialect { return importsqlite.Dialect(s) }

func TestGoldenCanonicalParse(t *testing.T) {
	tables, _, err := importsqlite.ParseSchema(readFixture(t, "users.dump"), importsqlite.DialectSQLite)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join("testdata", "users.dump"))
	if err != nil {
		t.Fatal(err)
	}
	rows, stats := collectRows(t, string(raw), importsqlite.DialectSQLite, schemaMap(tables))
	type goldenRow struct {
		Table string   `json:"table"`
		Line  int      `json:"line"`
		Vals  []string `json:"vals"`
	}
	var gr []goldenRow
	for _, r := range rows {
		var vals []string
		for _, v := range r.Values {
			vals = append(vals, v.String())
		}
		gr = append(gr, goldenRow{Table: r.Table, Line: r.Line, Vals: vals})
	}
	out, err := json.MarshalIndent(map[string]any{
		"tables":  tables,
		"rows":    gr,
		"skipped": stats.Skipped,
	}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	gpath := filepath.Join("testdata", "users.golden")
	if *updateGolden {
		if err := os.WriteFile(gpath, append(out, '\n'), 0644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(gpath)
	if err != nil {
		t.Fatalf("golden missing (run with -update once, inspect diff): %v", err)
	}
	if string(want) != string(out)+"\n" {
		t.Fatalf("golden mismatch:\n got %s\nwant %s", out, want)
	}
}
