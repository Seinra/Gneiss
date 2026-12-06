package importsqlite_test

import (
	"errors"
	"testing"

	"github.com/Seinra/gneiss/v2/internal/importsqlite"
)

func TestLoadRejectsUnknownIndexColumn(t *testing.T) {
	dump := writeDump(t, "mini.dump", miniDump)
	mp := writeTempMap(t, "badidx.json", `{"tables":{"users":{"indexes":[{"name":"bybad","column":"nosuch"}]}}}`)
	db := openImportDB(t)
	_, err := importsqlite.Load(db, importsqlite.ImportOptions{
		Dialect:  importsqlite.DialectSQLite,
		DumpPath: dump,
		MapPath:  mp,
	})
	if !errors.Is(err, importsqlite.ErrUnknownIndexColumn) {
		t.Fatalf("unknown index column: want ErrUnknownIndexColumn, got %v", err)
	}
	if n := bucketCount(t, db, "users"); n != 0 {
		t.Fatalf("unknown index column: want nothing written, got %d keys in users", n)
	}
}

func TestLoadRejectsUnknownFTSColumn(t *testing.T) {
	dump := writeDump(t, "mini.dump", miniDump)
	mp := writeTempMap(t, "badfts.json", `{"tables":{"users":{"fts":[{"name":"docs","columns":["nosuch"]}]}}}`)
	db := openImportDB(t)
	_, err := importsqlite.Load(db, importsqlite.ImportOptions{
		Dialect:  importsqlite.DialectSQLite,
		DumpPath: dump,
		MapPath:  mp,
	})
	if !errors.Is(err, importsqlite.ErrUnknownFTSColumn) {
		t.Fatalf("unknown fts column: want ErrUnknownFTSColumn, got %v", err)
	}
	if n := bucketCount(t, db, "users"); n != 0 {
		t.Fatalf("unknown fts column: want nothing written, got %d keys in users", n)
	}
}
