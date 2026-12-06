package importsqlite_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Seinra/gneiss/v2/internal/importsqlite"
)

func writeTempMap(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestMapperConventionDefaults(t *testing.T) {
	var mf *importsqlite.MapFile
	tm := mf.ForTable("users")
	if tm.Bucket != "users" {
		t.Fatalf("bucket = %q, want users", tm.Bucket)
	}
	if tm.KeyColumn != "" || len(tm.Indexes) != 0 || len(tm.FTS) != 0 || tm.TTLSecs != 0 {
		t.Fatalf("convention must declare nothing: %+v", tm)
	}
}

func TestLoadMapFile(t *testing.T) {
	mf, err := importsqlite.LoadMapFile(filepath.Join("testdata", "map.json"))
	if err != nil {
		t.Fatalf("LoadMapFile: %v", err)
	}
	tm := mf.ForTable("orders")
	if tm.Bucket != "shop_orders" {
		t.Fatalf("bucket = %q", tm.Bucket)
	}
	if len(tm.Indexes) != 1 || tm.Indexes[0].Name != "byitem" || tm.Indexes[0].Column != "item" {
		t.Fatalf("indexes = %+v", tm.Indexes)
	}
	if len(tm.FTS) != 1 || tm.FTS[0].Name != "orderdocs" || strings.Join(tm.FTS[0].Columns, ",") != "item" {
		t.Fatalf("fts = %+v", tm.FTS)
	}
	if tm.TTLSecs != 60 {
		t.Fatalf("ttl = %d", tm.TTLSecs)
	}
	if kv := mf.ForTable("kv"); kv.KeyColumn != "rowid" {
		t.Fatalf("kv key = %q", kv.KeyColumn)
	}
}

func TestLoadMapFileValidation(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "nope.json")
	if _, err := importsqlite.LoadMapFile(missing); err == nil {
		t.Fatal("missing map: want error, got nil")
	}
	bad := writeTempMap(t, "bad.json", "{oops")
	if _, err := importsqlite.LoadMapFile(bad); err == nil {
		t.Fatal("malformed json: want error, got nil")
	}
	yaml := writeTempMap(t, "map.yaml", "tables: {}\n")
	if _, err := importsqlite.LoadMapFile(yaml); err == nil {
		t.Fatal("yaml map: want fail-closed error (no new deps), got nil")
	}
	dup := writeTempMap(t, "dup.json", `{"tables":{"a":{"bucket":"same"},"b":{"bucket":"same"}}}`)
	if _, err := importsqlite.LoadMapFile(dup); err == nil {
		t.Fatal("duplicate buckets: want error, got nil")
	}
	noIdx := writeTempMap(t, "noidx.json", `{"tables":{"a":{"indexes":[{"name":"","column":"c"}]}}}`)
	if _, err := importsqlite.LoadMapFile(noIdx); err == nil {
		t.Fatal("empty index name: want error, got nil")
	}
	dupFTS := writeTempMap(t, "dupfts.json", `{"tables":{"a":{"fts":[{"name":"f","columns":["c"]}]},"b":{"fts":[{"name":"f","columns":["c"]}]}}}`)
	if _, err := importsqlite.LoadMapFile(dupFTS); err == nil {
		t.Fatal("duplicate fts names: want error, got nil")
	}
}

func convFor(table string) importsqlite.TableMap {
	var mf importsqlite.MapFile
	return mf.ForTable(table)
}

func usersTable() *importsqlite.Table {
	return &importsqlite.Table{
		Name:    "users",
		DDL:     `CREATE TABLE "users" ("id" INTEGER PRIMARY KEY, "name" TEXT)`,
		Columns: []string{"id", "name"},
	}
}

func TestEncodeKeyPreserveRowidWins(t *testing.T) {
	tm := convFor("kv")
	r := importsqlite.Row{Table: "kv", Columns: []string{"rowid", "k"}, Values: []importsqlite.Value{intVal(41), textVal("a")}}
	k, err := importsqlite.EncodeKey(nil, tm, r, 99)
	if err != nil {
		t.Fatalf("EncodeKey: %v", err)
	}
	if id, err := importsqlite.DecodeKeyRowID(k); err != nil || id != 41 {
		t.Fatalf("roundtrip = %d,%v want 41", id, err)
	}
}

func TestEncodeKeyIPKFromDDL(t *testing.T) {
	tm := convFor("users")
	r := importsqlite.Row{Table: "users", Columns: []string{"id", "name"}, Values: []importsqlite.Value{intVal(-5), textVal("x")}}
	k, err := importsqlite.EncodeKey(usersTable(), tm, r, 99)
	if err != nil {
		t.Fatalf("EncodeKey: %v", err)
	}
	if id, err := importsqlite.DecodeKeyRowID(k); err != nil || int64(id) != -5 {
		t.Fatalf("roundtrip = %d,%v want -5", id, err)
	}
}

func TestEncodeKeySeqFallbackOrdered(t *testing.T) {
	tm := convFor("shippers")
	tb := &importsqlite.Table{Name: "shippers", DDL: `CREATE TABLE "shippers" ("code" TEXT, "name" TEXT)`, Columns: []string{"code", "name"}}
	r := importsqlite.Row{Table: "shippers", Columns: []string{"code", "name"}, Values: []importsqlite.Value{textVal("a"), textVal("b")}}
	k1, err := importsqlite.EncodeKey(tb, tm, r, 1)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := importsqlite.EncodeKey(tb, tm, r, 2)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Compare(k1, k2) >= 0 {
		t.Fatal("seq keys must sort numerically")
	}
	if id, _ := importsqlite.DecodeKeyRowID(k1); id != 1 {
		t.Fatalf("seq1 = %d", id)
	}
	kneg, err := importsqlite.EncodeKey(usersTable(), convFor("users"),
		importsqlite.Row{Columns: []string{"id"}, Values: []importsqlite.Value{intVal(-1)}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	kpos, err := importsqlite.EncodeKey(usersTable(), convFor("users"),
		importsqlite.Row{Columns: []string{"id"}, Values: []importsqlite.Value{intVal(1)}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Compare(kneg, kpos) >= 0 {
		t.Fatal("negative keys must sort before positive (sign-flip BE)")
	}
}

func TestEncodeKeyTextKeyFailsClosed(t *testing.T) {
	tm := importsqlite.TableMap{Bucket: "s", KeyColumn: "code"}
	tb := &importsqlite.Table{Name: "s", Columns: []string{"code"}}
	r := importsqlite.Row{Table: "s", Columns: []string{"code"}, Values: []importsqlite.Value{textVal("a")}}
	if _, err := importsqlite.EncodeKey(tb, tm, r, 1); err == nil {
		t.Fatal("text key column: want error, got nil")
	}
}

func TestEncodeValueBlobTagged(t *testing.T) {
	r := importsqlite.Row{Columns: []string{"a", "b", "c", "d", "e"}, Values: []importsqlite.Value{
		intVal(1), realVal(9.5), textVal("x'y"), blobVal([]byte{1, 2, 3}), nullVal(),
	}}
	got, err := importsqlite.EncodeValue(r)
	if err != nil {
		t.Fatalf("EncodeValue: %v", err)
	}
	want := `{"a":1,"b":9.5,"c":"x'y","d":{"$blob":"AQID"},"e":null}`
	if string(got) != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

func TestTTLForRow(t *testing.T) {
	tm := importsqlite.TableMap{Bucket: "s", TTLColumn: "ttl"}
	r := importsqlite.Row{Columns: []string{"ttl"}, Values: []importsqlite.Value{intVal(30)}}
	d, ok, err := importsqlite.TTLForRow(tm, r)
	if err != nil || !ok || d != 30*time.Second {
		t.Fatalf("ttl = %v,%v,%v", d, ok, err)
	}
	fixed := importsqlite.TableMap{Bucket: "s", TTLSecs: 60}
	d, ok, err = importsqlite.TTLForRow(fixed, importsqlite.Row{})
	if err != nil || !ok || d != time.Minute {
		t.Fatalf("fixed ttl = %v,%v,%v", d, ok, err)
	}
	none := importsqlite.TableMap{Bucket: "s"}
	if _, ok, err := importsqlite.TTLForRow(none, importsqlite.Row{}); err != nil || ok {
		t.Fatalf("no ttl = %v,%v", ok, err)
	}
	bad := importsqlite.Row{Columns: []string{"ttl"}, Values: []importsqlite.Value{textVal("soon")}}
	if _, _, err := importsqlite.TTLForRow(tm, bad); err == nil {
		t.Fatal("text ttl: want error, got nil")
	}
}

func TestTTLForRowMissingColumnFailsClosed(t *testing.T) {
	tm := importsqlite.TableMap{Bucket: "s", TTLColumn: "ttl_typo"}
	r := importsqlite.Row{Columns: []string{"ttl"}, Values: []importsqlite.Value{intVal(30)}}
	_, _, err := importsqlite.TTLForRow(tm, r)
	if !errors.Is(err, importsqlite.ErrUnknownTTLColumn) {
		t.Fatalf("typo'd ttl_column: want ErrUnknownTTLColumn, got %v", err)
	}
}

func intVal(i int64) importsqlite.Value    { return importsqlite.MustInt(i) }
func realVal(f float64) importsqlite.Value { return importsqlite.MustReal(f) }
func textVal(s string) importsqlite.Value  { return importsqlite.MustText(s) }
func blobVal(b []byte) importsqlite.Value  { return importsqlite.MustBlob(b) }
func nullVal() importsqlite.Value          { return importsqlite.Value{} }
