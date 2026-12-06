package importsqlite_test

import (
	"os"
	"path/filepath"
	"strings"
	testing "testing"

	"github.com/Seinra/gneiss/v2/internal/importsqlite"
)

func TestParseDDLSidecar(t *testing.T) {
	tables, stats, err := importsqlite.ParseDDL(readFixture(t, "orders.sql"))
	if err != nil {
		t.Fatalf("ParseDDL: %v", err)
	}
	if len(tables) != 2 {
		t.Fatalf("got %d tables, want 2 (orders, shippers)", len(tables))
	}
	if tables[0].Name != "orders" || strings.Join(tables[0].Columns, ",") != "id,item,qty" {
		t.Fatalf("orders = %+v", tables[0])
	}
	if stats.Skipped["index"] != 1 {
		t.Fatalf("want 1 index skip, got %+v", stats.Skipped)
	}
}

func TestParseDDLRejectsGarbage(t *testing.T) {
	if _, _, err := importsqlite.ParseDDL(strings.NewReader("DROP TABLE x;\n")); err == nil {
		t.Fatal("DROP TABLE in DDL sidecar: want error, got nil")
	}
}

func TestScanCSVRows(t *testing.T) {
	tables, _, err := importsqlite.ParseDDL(readFixture(t, "orders.sql"))
	if err != nil {
		t.Fatal(err)
	}
	raw := readAll(t, "orders.csv")
	var rows []importsqlite.Row
	n, err := importsqlite.ScanCSV(strings.NewReader(raw), "orders", schemaMap(tables), func(r importsqlite.Row) error {
		rows = append(rows, r)
		return nil
	})
	if err != nil {
		t.Fatalf("ScanCSV: %v", err)
	}
	if n != 3 || len(rows) != 3 {
		t.Fatalf("got %d rows, want 3", n)
	}
	if strings.Join(rows[0].Columns, ",") != "id,item,qty" {
		t.Fatalf("columns = %v", rows[0].Columns)
	}
	if !rows[0].Values[0].IsText || rows[0].Values[0].S != "1" {
		t.Fatalf("csv values stay TEXT: %#v", rows[0].Values[0])
	}
	// Empty field is NULL by documented .import-shaped convention.
	if !rows[1].Values[2].IsNull {
		t.Fatalf("empty csv field = %#v, want NULL", rows[1].Values[2])
	}
	if !rows[1].Values[1].IsText || rows[1].Values[1].S != "gadget, deluxe" {
		t.Fatalf("quoted comma = %#v", rows[1].Values[1])
	}
	if !rows[2].Values[1].IsText || rows[2].Values[1].S != "zoë" {
		t.Fatalf("unicode = %#v", rows[2].Values[1])
	}
}

func TestScanCSVUnknownColumnFailsClosed(t *testing.T) {
	tables, _, err := importsqlite.ParseDDL(readFixture(t, "orders.sql"))
	if err != nil {
		t.Fatal(err)
	}
	_, serr := importsqlite.ScanCSV(strings.NewReader("id,nope\n1,2\n"), "orders", schemaMap(tables), func(r importsqlite.Row) error {
		return nil
	})
	if serr == nil {
		t.Fatal("unknown csv column: want error, got nil")
	}
}

func TestScanCSVArityMismatchFailsClosed(t *testing.T) {
	tables, _, err := importsqlite.ParseDDL(readFixture(t, "orders.sql"))
	if err != nil {
		t.Fatal(err)
	}
	_, serr := importsqlite.ScanCSV(strings.NewReader("id,item,qty\n1,2\n"), "orders", schemaMap(tables), func(r importsqlite.Row) error {
		return nil
	})
	if serr == nil {
		t.Fatal("short csv record: want error, got nil")
	}
}

func TestScanJSONRows(t *testing.T) {
	schema := map[string]*importsqlite.Table{
		"orders": {Name: "orders", Columns: []string{"id", "item", "qty", "bin"}},
	}
	raw := readAll(t, "orders.jsonl")
	var rows []importsqlite.Row
	n, err := importsqlite.ScanJSON(strings.NewReader(raw), "orders", schema, func(r importsqlite.Row) error {
		rows = append(rows, r)
		return nil
	})
	if err != nil {
		t.Fatalf("ScanJSON: %v", err)
	}
	if n != 3 || len(rows) != 3 {
		t.Fatalf("got %d rows, want 3", n)
	}
	// Column order follows the schema, not the JSON text.
	if strings.Join(rows[0].Columns, ",") != "id,item,qty,bin" {
		t.Fatalf("columns = %v", rows[0].Columns)
	}
	if !rows[0].Values[0].IsInt || rows[0].Values[0].I != 1 {
		t.Fatalf("json int = %#v", rows[0].Values[0])
	}
	if !rows[1].Values[2].IsReal || rows[1].Values[2].F != 1.5 {
		t.Fatalf("json real = %#v", rows[1].Values[2])
	}
	if !rows[1].Values[1].IsNull {
		t.Fatalf("json null = %#v", rows[1].Values[1])
	}
	// Missing key is NULL.
	if !rows[0].Values[3].IsNull {
		t.Fatalf("missing key = %#v, want NULL", rows[0].Values[3])
	}
	if !rows[2].Values[3].IsBlob || len(rows[2].Values[3].B) != 3 || rows[2].Values[3].B[0] != 1 {
		t.Fatalf("json $blob = %#v", rows[2].Values[3])
	}
}

func TestScanJSONUnknownKeyFailsClosed(t *testing.T) {
	schema := map[string]*importsqlite.Table{
		"orders": {Name: "orders", Columns: []string{"id"}},
	}
	_, err := importsqlite.ScanJSON(strings.NewReader("{\"id\": 1, \"nope\": 2}\n"), "orders", schema, func(r importsqlite.Row) error {
		return nil
	})
	if err == nil {
		t.Fatal("unknown json key: want error, got nil")
	}
}

func TestScanJSONBadBlobFailsClosed(t *testing.T) {
	schema := map[string]*importsqlite.Table{
		"orders": {Name: "orders", Columns: []string{"bin"}},
	}
	_, err := importsqlite.ScanJSON(strings.NewReader("{\"bin\": {\"$blob\": \"!!!\"}}\n"), "orders", schema, func(r importsqlite.Row) error {
		return nil
	})
	if err == nil {
		t.Fatal("bad base64 blob: want error, got nil")
	}
}

func readAll(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
