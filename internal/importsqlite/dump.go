package importsqlite

import (
	"fmt"
	"io"
	"strings"
)

// Table is one source table: its dequoted name, raw DDL, and ordered
// column names parsed from the DDL (empty only if the DDL has no
// column list, which real dumps always carry).
type Table struct {
	Name    string   `json:"name"`
	DDL     string   `json:"ddl"`
	Columns []string `json:"columns"`
}

// Row is one parsed INSERT row: the table, the 1-based dump line, the
// effective column names (explicit list or schema order), and values.
type Row struct {
	Table   string
	Line    int
	Columns []string
	Values  []Value
}

// Stats counts what the parser saw. Skipped maps reason → count (int64
// to match LoadReport without conversion).
// pragma, index, trigger, view, analyze, system (sqlite_% preamble),
// turso-type, turso-internal, delete-system.
type Stats struct {
	Statements int
	Tables     int
	Rows       int
	Skipped    map[string]int64
}

func newStats() *Stats { return &Stats{Skipped: make(map[string]int64)} }

func (s *Stats) skip(reason string) { s.Skipped[reason]++ }

// schemaName dequotes one identifier: "x" (with "" escape), [x], `x`,
// or a bare token.
func schemaName(src string) (string, error) {
	s := strings.TrimSpace(src)
	if s == "" {
		return "", fmt.Errorf("importsqlite: empty identifier")
	}
	switch s[0] {
	case '"':
		end := -1
		for i := 1; i < len(s); i++ {
			if s[i] == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i++
					continue
				}
				end = i
				break
			}
		}
		if end < 0 {
			return "", fmt.Errorf("importsqlite: unterminated identifier %q", src)
		}
		rest := strings.TrimSpace(s[end+1:])
		if rest != "" && rest != "." && !strings.HasPrefix(rest, ".") {
			return "", fmt.Errorf("importsqlite: trailing garbage after identifier %q", src)
		}
		return strings.ReplaceAll(s[1:end], `""`, `"`), nil
	case '[':
		end := strings.IndexByte(s, ']')
		if end < 0 {
			return "", fmt.Errorf("importsqlite: unterminated identifier %q", src)
		}
		return s[1:end], nil
	case '`':
		end := strings.IndexByte(s[1:], '`')
		if end < 0 {
			return "", fmt.Errorf("importsqlite: unterminated identifier %q", src)
		}
		return s[1 : 1+end], nil
	default:
		i := 0
		for i < len(s) && s[i] != ' ' && s[i] != '\t' && s[i] != '\r' && s[i] != '\n' && s[i] != '(' && s[i] != ')' && s[i] != ',' && s[i] != ';' && s[i] != '.' {
			i++
		}
		return s[:i], nil
	}
}

// splitQualified drops a schema qualifier: main."users" → users.
func splitQualified(name string) string {
	depth := 0
	inSingle, inDouble, inBack := false, false, false
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case inSingle:
			if c == '\'' {
				if i+1 < len(name) && name[i+1] == '\'' {
					i++
				} else {
					inSingle = false
				}
			}
		case inDouble:
			if c == '"' {
				if i+1 < len(name) && name[i+1] == '"' {
					i++
				} else {
					inDouble = false
				}
			}
		case inBack:
			if c == '`' {
				inBack = false
			}
		case c == '\'':
			inSingle = true
		case c == '"':
			inDouble = true
		case c == '`':
			inBack = true
		case c == '[':
			depth++
		case c == ']':
			if depth > 0 {
				depth--
			}
		case c == '.' && depth == 0:
			tail, err := schemaName(strings.TrimSpace(name[i+1:]))
			if err != nil {
				return name
			}
			return tail
		}
	}
	n, err := schemaName(strings.TrimSpace(name))
	if err != nil {
		return strings.TrimSpace(name)
	}
	return n
}

// firstToken returns the leading quoted-or-bare token of a column definition.
func firstToken(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	switch s[0] {
	case '"', '\'', '`':
		q := s[0]
		for i := 1; i < len(s); i++ {
			if s[i] == q {
				if (q == '"' || q == '\'') && i+1 < len(s) && s[i+1] == q {
					i++
					continue
				}
				return s[:i+1]
			}
		}
		return s
	case '[':
		if end := strings.IndexByte(s, ']'); end >= 0 {
			return s[:end+1]
		}
		return s
	default:
		i := 0
		for i < len(s) && s[i] != ' ' && s[i] != '\t' && s[i] != '\r' && s[i] != '\n' && s[i] != '(' {
			i++
		}
		return s[:i]
	}
}

// firstWord uppercases the leading keyword of a statement.
func firstWord(s string) string {
	s = strings.TrimSpace(s)
	i := 0
	for i < len(s) && s[i] != ' ' && s[i] != '\t' && s[i] != '\r' && s[i] != '\n' && s[i] != '(' {
		i++
	}
	return strings.ToUpper(s[:i])
}

// splitTopLevel splits on commas at paren depth 0 outside quotes.
func splitTopLevel(s string) ([]string, error) {
	var parts []string
	depth := 0
	inSingle, inDouble, inBack := false, false, false
	inBracket := 0
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case inSingle:
			if c == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
				} else {
					inSingle = false
				}
			}
		case inDouble:
			if c == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i++
				} else {
					inDouble = false
				}
			}
		case inBack:
			if c == '`' {
				inBack = false
			}
		case c == '\'':
			inSingle = true
		case c == '"':
			inDouble = true
		case c == '`':
			inBack = true
		case c == '[':
			inBracket++
		case c == ']':
			if inBracket > 0 {
				inBracket--
			}
		case c == '(':
			depth++
		case c == ')':
			if depth == 0 {
				return nil, fmt.Errorf("importsqlite: unbalanced parenthesis in %q", s)
			}
			depth--
		case c == ',' && depth == 0 && inBracket == 0:
			parts = append(parts, s[start:i])
			start = i + 1
		}
	}
	if inSingle || inDouble || inBack {
		return nil, fmt.Errorf("importsqlite: unterminated string in %q", s)
	}
	if depth != 0 {
		return nil, fmt.Errorf("importsqlite: unbalanced parenthesis in %q", s)
	}
	parts = append(parts, s[start:])
	return parts, nil
}

var constraintLead = map[string]bool{
	"PRIMARY": true, "FOREIGN": true, "CHECK": true, "UNIQUE": true, "CONSTRAINT": true, "LIKE": true,
}

// parseCreateTable parses CREATE TABLE name(col defs...) into a Table.
// fail-closed on malformed DDL.
func parseCreateTable(text string) (*Table, error) {
	rest := strings.TrimSpace(text[len("CREATE TABLE"):])
	if u := strings.ToUpper(rest); strings.HasPrefix(u, "IF NOT EXISTS") {
		rest = strings.TrimSpace(rest[len("IF NOT EXISTS"):])
	}
	open := strings.IndexByte(rest, '(')
	if open < 0 {
		return nil, fmt.Errorf("importsqlite: CREATE TABLE without column list: %q", text)
	}
	name := splitQualified(strings.TrimSpace(rest[:open]))
	if name == "" {
		return nil, fmt.Errorf("importsqlite: CREATE TABLE without name: %q", text)
	}
	body := strings.TrimSpace(rest[open:])
	if !strings.HasSuffix(body, ")") {
		return nil, fmt.Errorf("importsqlite: CREATE TABLE unbalanced: %q", text)
	}
	inner := body[1 : len(body)-1]
	parts, err := splitTopLevel(inner)
	if err != nil {
		return nil, err
	}
	tb := &Table{Name: name, DDL: strings.TrimSpace(text)}
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		head := firstWord(p)
		if constraintLead[head] {
			continue
		}
		cn, err := schemaName(firstToken(p))
		if err != nil || cn == "" {
			continue
		}
		tb.Columns = append(tb.Columns, cn)
	}
	return tb, nil
}

func isSystemTable(name string) bool {
	return len(name) >= 7 && strings.EqualFold(name[:7], "sqlite_")
}

func isTursoInternal(name string) bool {
	return strings.HasPrefix(strings.ToLower(name), "__turso")
}

// classifyCreate returns the skip reason ("" = keep) for a CREATE
// statement, enforcing dialect deltas fail-closed (D2).
func classifyCreate(text string, dialect Dialect) (keep bool, skipReason string, err error) {
	u := strings.ToUpper(strings.TrimSpace(text))
	switch {
	case strings.HasPrefix(u, "CREATE TABLE"):
		tb, perr := parseCreateTable(text)
		if perr != nil {
			return false, "", perr
		}
		if isSystemTable(tb.Name) {
			return false, "system", nil
		}
		if isTursoInternal(tb.Name) {
			if dialect != DialectTurso {
				return false, "", fmt.Errorf("importsqlite: turso-internal table %q in sqlite dialect (wrong --dialect?)", tb.Name)
			}
			return false, "turso-internal", nil
		}
		return true, "", nil
	case strings.HasPrefix(u, "CREATE TYPE"):
		if dialect != DialectTurso {
			return false, "", fmt.Errorf("importsqlite: CREATE TYPE in sqlite dialect (wrong --dialect? want turso)")
		}
		return false, "turso-type", nil
	case strings.HasPrefix(u, "CREATE INDEX"):
		return false, "index", nil
	case strings.HasPrefix(u, "CREATE TRIGGER"):
		return false, "trigger", nil
	case strings.HasPrefix(u, "CREATE VIEW"):
		return false, "view", nil
	default:
		return false, "", fmt.Errorf("importsqlite: unsupported statement: %.60q", text)
	}
}

// insertHead parses INSERT [OR x] INTO name[(cols)] VALUES... heads.
func insertHead(text string) (table string, columns []string, tuples string, err error) {
	rest := strings.TrimSpace(text[len("INSERT"):])
	if u := strings.ToUpper(rest); strings.HasPrefix(u, "OR ") {
		sp := strings.IndexAny(rest, " \t\r\n")
		if sp < 0 {
			return "", nil, "", fmt.Errorf("importsqlite: malformed INSERT: %.60q", text)
		}
		rest = strings.TrimSpace(rest[sp:])
		sp2 := strings.IndexAny(rest, " \t\r\n(")
		if sp2 < 0 {
			return "", nil, "", fmt.Errorf("importsqlite: malformed INSERT: %.60q", text)
		}
		rest = strings.TrimSpace(rest[sp2:])
	}
	if u := strings.ToUpper(rest); !strings.HasPrefix(u, "INTO") {
		return "", nil, "", fmt.Errorf("importsqlite: malformed INSERT (want INTO): %.60q", text)
	}
	rest = strings.TrimSpace(rest[len("INTO"):])
	// Table name ends at whitespace or '(' starting the column list.
	nameEnd := -1
	inQ := byte(0)
	for i := 0; i < len(rest); i++ {
		c := rest[i]
		if inQ != 0 {
			if c == inQ {
				if (inQ == '"' || inQ == '\'') && i+1 < len(rest) && rest[i+1] == inQ {
					i++
					continue
				}
				inQ = 0
			}
			continue
		}
		switch c {
		case '"', '\'', '`':
			inQ = c
		case '[':
			inQ = ']'
		case ' ', '\t', '\r', '\n', '(':
			nameEnd = i
			i = len(rest)
		}
	}
	if nameEnd < 0 {
		return "", nil, "", fmt.Errorf("importsqlite: malformed INSERT (no VALUES): %.60q", text)
	}
	table = splitQualified(strings.TrimSpace(rest[:nameEnd]))
	rest = strings.TrimSpace(rest[nameEnd:])
	if strings.HasPrefix(rest, "(") {
		depth := 0
		end := -1
		var q byte
		for i := 0; i < len(rest); i++ {
			c := rest[i]
			if q != 0 {
				if c == q {
					q = 0
				}
				continue
			}
			switch c {
			case '\'', '"', '`':
				q = c
			case '(':
				depth++
			case ')':
				depth--
				if depth == 0 {
					end = i
					i = len(rest)
				}
			}
		}
		if end < 0 {
			return "", nil, "", fmt.Errorf("importsqlite: unbalanced column list: %.60q", text)
		}
		items, serr := splitTopLevel(rest[1:end])
		if serr != nil {
			return "", nil, "", serr
		}
		for _, it := range items {
			cn, cerr := schemaName(it)
			if cerr != nil {
				return "", nil, "", cerr
			}
			columns = append(columns, cn)
		}
		rest = strings.TrimSpace(rest[end+1:])
	}
	if u := strings.ToUpper(rest); !strings.HasPrefix(u, "VALUES") {
		return "", nil, "", fmt.Errorf("importsqlite: only INSERT ... VALUES is supported: %.60q", text)
	}
	return table, columns, strings.TrimSpace(rest[len("VALUES"):]), nil
}

// splitTuples splits (v,...),(v,...) top-level groups.
func splitTuples(s string) ([]string, error) {
	var out []string
	depth := 0
	start := -1
	var q byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if q != 0 {
			if c == q {
				if (q == '\'' || q == '"') && i+1 < len(s) && s[i+1] == q {
					i++
					continue
				}
				q = 0
			}
			continue
		}
		switch c {
		case '\'', '"', '`':
			q = c
		case '(':
			if depth == 0 {
				start = i
			}
			depth++
		case ')':
			depth--
			if depth < 0 {
				return nil, fmt.Errorf("importsqlite: unbalanced VALUES tuple in %.60q", s)
			}
			if depth == 0 && start >= 0 {
				out = append(out, s[start:i+1])
				start = -1
			}
		case ',':
			// separators between tuples need no action; anything else
			// surfaces as unbalanced input below.
		}
	}
	if q != 0 || depth != 0 {
		return nil, fmt.Errorf("importsqlite: unbalanced VALUES in %.60q", s)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("importsqlite: no VALUES tuples in %.60q", s)
	}
	return out, nil
}

func parseTuple(tuple string) ([]Value, error) {
	t := strings.TrimSpace(tuple)
	if !strings.HasPrefix(t, "(") || !strings.HasSuffix(t, ")") {
		return nil, fmt.Errorf("importsqlite: bad tuple %.60q", tuple)
	}
	items, err := splitTopLevel(t[1 : len(t)-1])
	if err != nil {
		return nil, err
	}
	vals := make([]Value, 0, len(items))
	for _, it := range items {
		v, err := ParseLiteral(it)
		if err != nil {
			return nil, err
		}
		vals = append(vals, v)
	}
	return vals, nil
}

// ParseSchema collects CREATE TABLE schema in one streaming pass,
// skipping (with counts) PRAGMA/ANALYZE/indexes/triggers/views, the
// sqlite_sequence preamble, and turso deltas per dialect (D1/D2).
func ParseSchema(r io.Reader, dialect Dialect) ([]*Table, *Stats, error) {
	stats := newStats()
	var tables []*Table
	sc := NewScanner(r)
	for {
		st, err := sc.Next()
		if err == io.EOF {
			return tables, stats, nil
		}
		if err != nil {
			return nil, nil, err
		}
		stats.Statements++
		u := strings.ToUpper(st.Text)
		switch {
		case strings.HasPrefix(u, "CREATE TABLE") || strings.HasPrefix(u, "CREATE TYPE") ||
			strings.HasPrefix(u, "CREATE INDEX") || strings.HasPrefix(u, "CREATE TRIGGER") ||
			strings.HasPrefix(u, "CREATE VIEW"):
			keep, reason, cerr := classifyCreate(st.Text, dialect)
			if cerr != nil {
				return nil, nil, fmt.Errorf("importsqlite: line %d: %v", st.Line, cerr)
			}
			if !keep {
				stats.skip(reason)
				continue
			}
			tb, perr := parseCreateTable(st.Text)
			if perr != nil {
				return nil, nil, fmt.Errorf("importsqlite: line %d: %v", st.Line, perr)
			}
			tables = append(tables, tb)
			stats.Tables++
		case strings.HasPrefix(u, "PRAGMA"):
			stats.skip("pragma")
		case strings.HasPrefix(u, "ANALYZE"):
			stats.skip("analyze")
		case strings.HasPrefix(u, "BEGIN") || strings.HasPrefix(u, "COMMIT") ||
			strings.HasPrefix(u, "ROLLBACK") || strings.HasPrefix(u, "END"):
			// transaction framing: structural, silently skipped.
		case strings.HasPrefix(u, "INSERT"):
			// rows belong to the row pass; count system preamble here.
			table, _, _, herr := insertHead(st.Text)
			if herr != nil {
				return nil, nil, fmt.Errorf("importsqlite: line %d: %v", st.Line, herr)
			}
			if isSystemTable(table) {
				stats.skip("system")
			} else if isTursoInternal(table) {
				if dialect != DialectTurso {
					return nil, nil, fmt.Errorf("importsqlite: line %d: turso-internal insert in sqlite dialect", st.Line)
				}
				stats.skip("turso-internal")
			}
		case strings.HasPrefix(u, "DELETE"):
			tail := strings.TrimSpace(st.Text[len("DELETE"):])
			if tu := strings.ToUpper(tail); strings.HasPrefix(tu, "FROM") {
				tn := splitQualified(strings.TrimSpace(tail[len("FROM"):]))
				if sp := strings.IndexAny(tn, " \t\r\n;"); sp >= 0 {
					tn = tn[:sp]
				}
				if cn, cerr := schemaName(tn); cerr == nil {
					tn = cn
				}
				if isSystemTable(tn) {
					stats.skip("system")
					continue
				}
			}
			return nil, nil, fmt.Errorf("importsqlite: line %d: unsupported statement: %.60q", st.Line, st.Text)
		default:
			return nil, nil, fmt.Errorf("importsqlite: line %d: unsupported statement: %.60q", st.Line, st.Text)
		}
	}
}

// ScanRows streams INSERT rows in dump order, calling fn per row.
// Unknown tables, arity mismatches, and malformed tuples fail closed
// with the dump line number (D8).
func ScanRows(r io.Reader, dialect Dialect, schema map[string]*Table, fn func(Row) error) (*Stats, error) {
	stats := newStats()
	sc := NewScanner(r)
	for {
		st, err := sc.Next()
		if err == io.EOF {
			return stats, nil
		}
		if err != nil {
			return nil, err
		}
		stats.Statements++
		u := strings.ToUpper(st.Text)
		if !strings.HasPrefix(u, "INSERT") {
			switch {
			case strings.HasPrefix(u, "CREATE TABLE") || strings.HasPrefix(u, "CREATE TYPE") ||
				strings.HasPrefix(u, "CREATE INDEX") || strings.HasPrefix(u, "CREATE TRIGGER") ||
				strings.HasPrefix(u, "CREATE VIEW"):
				keep, reason, cerr := classifyCreate(st.Text, dialect)
				if cerr != nil {
					return nil, fmt.Errorf("importsqlite: line %d: %v", st.Line, cerr)
				}
				if !keep {
					stats.skip(reason)
				}
			case strings.HasPrefix(u, "PRAGMA"):
				stats.skip("pragma")
			case strings.HasPrefix(u, "ANALYZE"):
				stats.skip("analyze")
			case strings.HasPrefix(u, "DELETE"):
				stats.skip("system")
			case strings.HasPrefix(u, "BEGIN") || strings.HasPrefix(u, "COMMIT") ||
				strings.HasPrefix(u, "ROLLBACK") || strings.HasPrefix(u, "END"):
			default:
				return nil, fmt.Errorf("importsqlite: line %d: unsupported statement: %.60q", st.Line, st.Text)
			}
			continue
		}
		table, columns, tuples, herr := insertHead(st.Text)
		if herr != nil {
			return nil, fmt.Errorf("importsqlite: line %d: %v", st.Line, herr)
		}
		if isSystemTable(table) {
			stats.skip("system")
			continue
		}
		if isTursoInternal(table) {
			if dialect != DialectTurso {
				return nil, fmt.Errorf("importsqlite: line %d: turso-internal insert in sqlite dialect", st.Line)
			}
			stats.skip("turso-internal")
			continue
		}
		tb := schema[table]
		if tb == nil {
			return nil, fmt.Errorf("importsqlite: line %d: INSERT into unknown table %q (no CREATE TABLE seen)", st.Line, table)
		}
		cols := columns
		if len(cols) == 0 {
			cols = tb.Columns
		}
		if len(cols) == 0 {
			return nil, fmt.Errorf("importsqlite: line %d: table %q has no column names (need explicit column list)", st.Line, table)
		}
		groups, terr := splitTuples(tuples)
		if terr != nil {
			return nil, fmt.Errorf("importsqlite: line %d: %v", st.Line, terr)
		}
		for _, g := range groups {
			vals, verr := parseTuple(g)
			if verr != nil {
				return nil, fmt.Errorf("importsqlite: line %d: %v", st.Line, verr)
			}
			if len(vals) != len(cols) {
				return nil, fmt.Errorf("importsqlite: line %d: table %q: got %d values for %d columns", st.Line, table, len(vals), len(cols))
			}
			stats.Rows++
			if err := fn(Row{Table: table, Line: st.Line, Columns: append([]string(nil), cols...), Values: vals}); err != nil {
				return nil, err
			}
		}
	}
}
