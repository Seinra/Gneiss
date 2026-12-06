package command

import (
	"errors"
	"fmt"
	"os"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/internal/importsqlite"
)

// ErrImportSqliteSourceIsDestination fails closed when the destination
// database path resolves to the same file as the dump input: the load
// would clobber its own source.
var ErrImportSqliteSourceIsDestination = errors.New("import-sqlite: source and destination are the same file")

// ErrImportSqliteSchemaNotApplicable fails closed when --schema is passed
// on SQL dialects (R3): the DDL sidecar is sqlrite-legs only.
var ErrImportSqliteSchemaNotApplicable = errors.New("import-sqlite: --schema only applies to sqlrite dialects")

type importSqliteOptions struct {
	dstPath          string
	dialect          string
	mapPath          string
	schemaPath       string
	table            string
	txMaxSize        int64
	dstNoSync        bool
	progressInterval uint64
	skipRows         uint64
}

func newImportSqliteCommand() *cobra.Command {
	var o importSqliteOptions
	importCmd := &cobra.Command{
		Use:   "import-sqlite [options] -o <dst-gneiss-file> <dump.sql>",
		Short: "imports a SQLite dump (or sqlrite CSV/JSON plus a DDL sidecar) into a new Gneiss database.",
		Long: `import-sqlite parses a SQLite-family export and loads it into a new Gneiss database.

Input dialects (--dialect, default "sqlite"):
  sqlite       sqlite3 CLI .dump SQL text (canonical): schema lines plus
               per-table INSERT INTO ... VALUES(...) rows.
  turso        turso CLI .dump SQL text: sqlite shape plus CREATE TYPE
               preamble and __turso_* internal objects, both skipped.
  sqlrite-csv  sqlrite SELECT output as header+rows CSV (--table names the
               single data table, --schema carries the DDL sidecar from
               SELECT sql FROM sqlrite_master).
  sqlrite-json sqlrite SELECT output as one JSON object per line, same
               --table/--schema rules as sqlrite-csv.

Mapping (D3): one Gneiss bucket per source table by convention; row keys
are the source INTEGER PRIMARY KEY / rowid (fixed-width big-endian, so
keys sort numerically), else 1-based dump order. Row values are JSON
objects {col: value} with BLOBs tagged as {"$blob": base64}. A --map
JSON file declares table renames, key columns, secondary indexes, FTS
indexes, and TTL columns:

  {"tables": {"users": {"bucket": "people",
    "key_column": "id",
    "ttl_column": "ttl_secs",
    "indexes": [{"name": "byname", "column": "name"}],
    "fts": [{"name": "docs", "columns": ["name"]}]}}}

YAML maps are rejected: they would need a new dependency (S1).

The load writes data rows with bare Put (chunked, --tx-max-size bytes
per commit, idempotent resume-by-rerun), then rebuilds each declared
index once (ReindexIndex / FTS clear+re-add), then verifies: tx.Check
clean, per-bucket counts equal, spot re-Get byte comparison, and the
read-only VerifyTTL/VerifyIndex sidecar checks. Any mismatch aborts
with a non-zero exit and leaves data as-is, never auto-repaired.

Unsupported SQL (CREATE INDEX/TRIGGER/VIEW, ANALYZE, PRAGMA, CREATE
TYPE outside turso) is skipped with a counted warning on stderr;
indexes are rebuilt on the Gneiss side, never executed as SQL.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := o.Validate(args[0]); err != nil {
				return err
			}
			return o.Run(cmd, args[0])
		},
	}
	o.AddFlags(importCmd.Flags())
	return importCmd
}

func (o *importSqliteOptions) AddFlags(fs *pflag.FlagSet) {
	fs.StringVarP(&o.dstPath, "output", "o", "", "")
	fs.StringVar(&o.dialect, "dialect", "sqlite", "input dialect: sqlite|turso|sqlrite-csv|sqlrite-json")
	fs.StringVar(&o.mapPath, "map", "", "declarative JSON mapping file (table renames, key columns, indexes, FTS, TTL)")
	fs.StringVar(&o.schemaPath, "schema", "", "DDL sidecar file (required for sqlrite-csv/sqlrite-json)")
	fs.StringVar(&o.table, "table", "", "single data table (required for sqlrite-csv/sqlrite-json)")
	fs.Int64Var(&o.txMaxSize, "tx-max-size", 65536, "")
	fs.BoolVar(&o.dstNoSync, "no-sync", false, "")
	fs.Uint64Var(&o.progressInterval, "progress-interval", 100000, "report progress every N rows loaded (0 disables progress reports)")
	fs.Uint64Var(&o.skipRows, "skip-rows", 0, "skip the first N data rows (resume fast-forward; keys stay dump-ordinal)")
	_ = cobra.MarkFlagRequired(fs, "output")
}

func (o *importSqliteOptions) Validate(srcPath string) (err error) {
	if o.dstPath == "" {
		return errors.New("output file required")
	}
	d, err := importsqlite.ParseDialect(o.dialect)
	if err != nil {
		return err
	}
	if d == importsqlite.DialectSqlriteCSV || d == importsqlite.DialectSqlriteJSON {
		if o.schemaPath == "" {
			return fmt.Errorf("import-sqlite: dialect %q needs --schema (DDL sidecar)", d)
		}
		if o.table == "" {
			return fmt.Errorf("import-sqlite: dialect %q needs --table (single data table)", d)
		}
	} else if o.schemaPath != "" {
		return fmt.Errorf("import-sqlite: dialect %q ignores --schema (sqlrite-legs only): %w", d, ErrImportSqliteSchemaNotApplicable)
	}
	return nil
}

func (o *importSqliteOptions) Run(cmd *cobra.Command, srcPath string) (err error) {
	// ensure source input exists.
	fi, err := checkSourceDBPath(srcPath)
	if err != nil {
		return err
	}
	if dstInfo, err := os.Stat(o.dstPath); err == nil && os.SameFile(fi, dstInfo) {
		return ErrImportSqliteSourceIsDestination
	}

	dialect, err := importsqlite.ParseDialect(o.dialect)
	if err != nil {
		return err
	}

	// open destination database.
	dst, err := gneiss.Open(o.dstPath, 0600, &gneiss.Options{NoSync: o.dstNoSync})
	if err != nil {
		return err
	}
	defer dst.Close()

	report := func(rows uint64) {
		if o.progressInterval > 0 && rows%o.progressInterval == 0 {
			fmt.Fprintf(cmd.OutOrStdout(), "imported %d rows...\n", rows)
		}
	}
	rep, err := importsqlite.Import(dst, importsqlite.ImportOptions{
		Dialect:          dialect,
		DumpPath:         srcPath,
		SchemaPath:       o.schemaPath,
		Table:            o.table,
		MapPath:          o.mapPath,
		TxMaxSize:        o.txMaxSize,
		SkipRows:         o.skipRows,
		ProgressInterval: o.progressInterval,
		OnProgress:       report,
	})
	if err != nil {
		return err
	}

	var total int64
	for _, lt := range rep.Tables {
		total += lt.Rows
		fmt.Fprintf(cmd.OutOrStdout(), "%s: %d rows -> bucket %q\n", lt.Table, lt.Rows, lt.Bucket)
	}
	for reason, n := range rep.Skipped {
		if n > 0 {
			fmt.Fprintf(cmd.ErrOrStderr(), "import-sqlite: skipped %s: %d\n", reason, n)
		}
	}
	fmt.Fprintf(cmd.OutOrStdout(), "imported %d rows in %d tables (%d chunks) into %s\n", total, len(rep.Tables), rep.Chunks, o.dstPath)
	return nil
}
