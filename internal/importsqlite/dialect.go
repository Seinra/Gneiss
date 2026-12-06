// Package importsqlite parses the canonical inputs of the generic
// SQLite→Gneiss importer (D1/D2): sqlite3 CLI `.dump` SQL text (default),
// turso `.dump` with its deltas, and the sqlrite CSV/JSON legs with a
// master DDL sidecar. Additive-only surface for T3; no engine changes.
package importsqlite

import (
	"fmt"
	"strings"
)

// Dialect selects the accepted input shape (D2, --dialect flag).
type Dialect string

const (
	// DialectSQLite is the canonical sqlite3 CLI `.dump` SQL text (D1).
	DialectSQLite Dialect = "sqlite"
	// DialectTurso is turso CLI `.dump` SQL text: D1 plus CREATE TYPE
	// preamble and __turso_* internal objects, both skipped (D2).
	DialectTurso Dialect = "turso"
	// DialectSqlriteCSV is sqlrite SELECT output as header+rows CSV plus
	// a DDL sidecar file from SELECT sql FROM sqlrite_master (D2).
	DialectSqlriteCSV Dialect = "sqlrite-csv"
	// DialectSqlriteJSON is sqlrite SELECT output as JSON lines plus a
	// DDL sidecar file (D2).
	DialectSqlriteJSON Dialect = "sqlrite-json"
)

// ParseDialect validates a --dialect flag value, fail-closed.
func ParseDialect(s string) (Dialect, error) {
	switch d := Dialect(strings.ToLower(strings.TrimSpace(s))); d {
	case DialectSQLite, DialectTurso, DialectSqlriteCSV, DialectSqlriteJSON:
		return d, nil
	default:
		return "", fmt.Errorf("importsqlite: unknown dialect %q (want sqlite|turso|sqlrite-csv|sqlrite-json)", s)
	}
}

// DetectDialect sniffs the first non-empty dump line as a convenience
// only (D2): PRAGMA foreign_keys=OFF or CREATE TYPE implies turso,
// anything else defaults to sqlite. An explicit --dialect always wins;
// a wrong guess fails closed later at parse time, never mis-loads.
func DetectDialect(firstLine string) Dialect {
	u := strings.ToUpper(strings.TrimSpace(firstLine))
	if strings.HasPrefix(u, "PRAGMA FOREIGN_KEYS=OFF;") || strings.HasPrefix(u, "PRAGMA FOREIGN_KEYS=OFF") ||
		strings.HasPrefix(u, "CREATE TYPE") {
		return DialectTurso
	}
	return DialectSQLite
}
