// Package importsqlite parses the canonical inputs of the generic
// SQLite→Gneiss importer (D1/D2): sqlite3 CLI `.dump` SQL text,
// turso `.dump` with its deltas (both auto-detected when no dialect
// is given), and the sqlrite CSV/JSON legs with a
// master DDL sidecar. Additive-only surface for T3; no engine changes.
package importsqlite

import (
	"bufio"
	"fmt"
	"io"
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

// DetectDialect sniffs the first non-empty dump line (D2): PRAGMA
// foreign_keys=OFF or CREATE TYPE implies turso, anything else
// defaults to sqlite. It backs auto-detection when no explicit
// dialect is given. An explicit --dialect always wins; a wrong guess
// fails closed later at parse time, never mis-loads.
func DetectDialect(firstLine string) Dialect {
	u := strings.ToUpper(strings.TrimSpace(firstLine))
	if strings.HasPrefix(u, "PRAGMA FOREIGN_KEYS=OFF;") || strings.HasPrefix(u, "PRAGMA FOREIGN_KEYS=OFF") ||
		strings.HasPrefix(u, "CREATE TYPE") {
		return DialectTurso
	}
	return DialectSQLite
}

// maxSniffBytes bounds dialect auto-detection: the sniff fails closed
// once more than this many bytes have been read (leading blank lines
// plus the first non-empty line), never reading the whole dump.
const maxSniffBytes = 64 << 10

// sniffDialect reads the first non-empty line of the dump at path
// (bounded by maxSniffBytes) and returns DetectDialect of it. An
// empty or all-blank file has no first line and detects as sqlite,
// per DetectDialect semantics. IO errors and an oversize sniff
// surface as errors; there is never a silent sqlite fallback.
func sniffDialect(path string) (Dialect, error) {
	f, err := openInput(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	r := bufio.NewReader(f)
	total := 0
	for {
		var line []byte
		for {
			frag, rerr := r.ReadSlice('\n')
			total += len(frag)
			if total > maxSniffBytes {
				return "", fmt.Errorf("importsqlite: dialect sniff %q: exceeds %d-byte sniff limit while sniffing the first non-empty line", path, maxSniffBytes)
			}
			line = append(line, frag...)
			switch rerr {
			case nil: // complete line
				if strings.TrimSpace(string(line)) != "" {
					return DetectDialect(string(line)), nil
				}
			case bufio.ErrBufferFull:
				continue // same line, next fragment
			case io.EOF:
				// Final line without a newline (possibly none at all).
				return DetectDialect(string(line)), nil
			default:
				return "", fmt.Errorf("importsqlite: dialect sniff %q: %v", path, rerr)
			}
			break // completed blank line; read the next one
		}
	}
}
