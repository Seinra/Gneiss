package command_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/cmd/gneiss/command"
)

const importSqliteMiniDump = `PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE "users" ("id" INTEGER PRIMARY KEY, "name" TEXT);
INSERT INTO "users" VALUES(1,'ada');
INSERT INTO "users" VALUES(2,'grace');
COMMIT;
`

func writeImportFile(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(p, []byte(content), 0600))
	return p
}

func runImportSqlite(t *testing.T, args ...string) (string, error) {
	t.Helper()
	rootCmd := command.NewRootCommand()
	buf := new(bytes.Buffer)
	rootCmd.SetOut(buf)
	rootCmd.SetErr(buf)
	rootCmd.SetArgs(append([]string{"import-sqlite"}, args...))
	err := rootCmd.Execute()
	return buf.String(), err
}

func TestImportSqliteCommandEndToEnd(t *testing.T) {
	dump := writeImportFile(t, "mini.dump", importSqliteMiniDump)
	dst := filepath.Join(t.TempDir(), "dst.db")
	out, err := runImportSqlite(t, "-o", dst, dump)
	require.NoError(t, err)
	require.Contains(t, out, "2 rows")

	db, err := gneiss.Open(dst, 0600, &gneiss.Options{ReadOnly: true})
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket([]byte("users"))
		require.NotNil(t, bkt)
		n := 0
		require.NoError(t, bkt.ForEach(func(k, v []byte) error { n++; return nil }))
		require.Equal(t, 2, n)
		return nil
	}))
}

func TestImportSqliteCommandNoArgs(t *testing.T) {
	_, err := runImportSqlite(t)
	require.ErrorContains(t, err, "requires at least 1 arg(s)")
}

func TestImportSqliteCommandOutputRequired(t *testing.T) {
	dump := writeImportFile(t, "mini.dump", importSqliteMiniDump)
	_, err := runImportSqlite(t, dump)
	require.ErrorContains(t, err, `required flag(s) "output" not set`)
}

func TestImportSqliteCommandMissingSource(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "dst.db")
	_, err := runImportSqlite(t, "-o", dst, filepath.Join(t.TempDir(), "nope.dump"))
	require.ErrorContains(t, err, "doesn't exist")
}

func TestImportSqliteCommandBadDialect(t *testing.T) {
	dump := writeImportFile(t, "mini.dump", importSqliteMiniDump)
	dst := filepath.Join(t.TempDir(), "dst.db")
	_, err := runImportSqlite(t, "-o", dst, "--dialect", "parquet", dump)
	require.ErrorContains(t, err, "unknown dialect")
}

func TestImportSqliteCommandWithMap(t *testing.T) {
	dump := writeImportFile(t, "m.dump", importSqliteMiniDump)
	mp := writeImportFile(t, "m.json", `{"tables":{"users":{"bucket":"people","indexes":[{"name":"pname","column":"name"}]}}}`)
	dst := filepath.Join(t.TempDir(), "dst.db")
	out, err := runImportSqlite(t, "-o", dst, "--map", mp, dump)
	require.NoError(t, err)
	require.Contains(t, out, "2 rows")

	db, err := gneiss.Open(dst, 0600, &gneiss.Options{ReadOnly: true})
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.VerifyIndex([]byte("pname")))
}

func TestImportSqliteCommandSqlriteCSV(t *testing.T) {
	schema := writeImportFile(t, "s.sql", "CREATE TABLE \"t\" (\"a\" TEXT, \"b\" TEXT);\n")
	data := writeImportFile(t, "d.csv", "a,b\nx,1\ny,2\n")
	dst := filepath.Join(t.TempDir(), "dst.db")
	out, err := runImportSqlite(t, "-o", dst, "--dialect", "sqlrite-csv", "--schema", schema, "--table", "t", data)
	require.NoError(t, err)
	require.Contains(t, out, "2 rows")

	db, err := gneiss.Open(dst, 0600, &gneiss.Options{ReadOnly: true})
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.NotNil(t, tx.Bucket([]byte("t")))
		return nil
	}))
}

func TestImportSqliteCommandSqlriteNeedsSchema(t *testing.T) {
	data := writeImportFile(t, "d.csv", "a,b\nx,1\n")
	dst := filepath.Join(t.TempDir(), "dst.db")
	_, err := runImportSqlite(t, "-o", dst, "--dialect", "sqlrite-csv", "--table", "t", data)
	require.ErrorContains(t, err, "--schema")
}

func TestImportSqliteCommandSchemaRejectedOnSQL(t *testing.T) {
	// Explicit sqlite (was relying on the old implicit "sqlite" flag
	// default; --dialect now defaults to auto, so spell it out to pin
	// the explicit-dialect rejection S3).
	dump := writeImportFile(t, "mini.dump", importSqliteMiniDump)
	schema := writeImportFile(t, "s.sql", "CREATE TABLE \"users\" (\"id\" INTEGER PRIMARY KEY);\n")
	dst := filepath.Join(t.TempDir(), "dst.db")
	_, err := runImportSqlite(t, "-o", dst, "--dialect", "sqlite", "--schema", schema, dump)
	require.ErrorIs(t, err, command.ErrImportSqliteSchemaNotApplicable)
}

const importSqliteTursoDump = `PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TYPE mood AS ENUM ('ok','tired');
CREATE TABLE "notes" ("id" INTEGER PRIMARY KEY, "body" TEXT);
INSERT INTO "notes" VALUES(1,'hello');
INSERT INTO "notes" VALUES(2,'bye');
COMMIT;
`

func TestImportSqliteCommandAutoDetectsTurso(t *testing.T) {
	dump := writeImportFile(t, "turso.dump", importSqliteTursoDump)
	dst := filepath.Join(t.TempDir(), "dst.db")
	out, err := runImportSqlite(t, "-o", dst, dump)
	require.NoError(t, err)
	require.Contains(t, out, "2 rows")

	db, err := gneiss.Open(dst, 0600, &gneiss.Options{ReadOnly: true})
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket([]byte("notes"))
		require.NotNil(t, bkt)
		n := 0
		require.NoError(t, bkt.ForEach(func(k, v []byte) error { n++; return nil }))
		require.Equal(t, 2, n)
		return nil
	}))
}

func TestImportSqliteCommandExplicitDialectWins(t *testing.T) {
	dump := writeImportFile(t, "turso.dump", importSqliteTursoDump)
	dst := filepath.Join(t.TempDir(), "dst.db")
	_, err := runImportSqlite(t, "-o", dst, "--dialect", "sqlite", dump)
	require.ErrorContains(t, err, "CREATE TYPE")
}

func TestImportSqliteCommandWhitespaceDialectRejected(t *testing.T) {
	dump := writeImportFile(t, "turso.dump", importSqliteTursoDump)
	dst := filepath.Join(t.TempDir(), "dst.db")
	_, err := runImportSqlite(t, "-o", dst, "--dialect", " ", dump)
	require.ErrorContains(t, err, "unknown dialect")
	_, statErr := os.Stat(dst)
	require.True(t, os.IsNotExist(statErr))
}

func TestImportSqliteCommandAutoRejectsSchema(t *testing.T) {
	dump := writeImportFile(t, "mini.dump", importSqliteMiniDump)
	schema := writeImportFile(t, "s.sql", "CREATE TABLE \"users\" (\"id\" INTEGER PRIMARY KEY);\n")
	dst := filepath.Join(t.TempDir(), "dst.db")
	_, err := runImportSqlite(t, "-o", dst, "--schema", schema, dump)
	require.ErrorContains(t, err, "auto-detect")
	_, statErr := os.Stat(dst)
	require.True(t, os.IsNotExist(statErr), "auto+--schema must fail before creating dst, stat err = %v", statErr)
}

func TestImportSqliteCommandAutoRejectsTable(t *testing.T) {
	dump := writeImportFile(t, "mini.dump", importSqliteMiniDump)
	dst := filepath.Join(t.TempDir(), "dst.db")
	_, err := runImportSqlite(t, "-o", dst, "--table", "users", dump)
	require.ErrorContains(t, err, "auto-detect")
	_, statErr := os.Stat(dst)
	require.True(t, os.IsNotExist(statErr), "auto+--table must fail before creating dst, stat err = %v", statErr)
}
