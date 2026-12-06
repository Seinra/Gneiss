package importsqlite

import (
	"bufio"
	"encoding/base64"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// ParseDDL parses a sqlrite DDL sidecar file: the output of
// SELECT sql FROM sqlrite_master, one CREATE TABLE per line (or
// ;-separated). Index/trigger/view DDL is skipped with counts; anything
// else fails closed.
func ParseDDL(r io.Reader) ([]*Table, *Stats, error) {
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
		keep, reason, cerr := classifyCreate(st.Text, DialectSQLite)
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
		if isSystemTable(tb.Name) {
			stats.skip("system")
			continue
		}
		tables = append(tables, tb)
		stats.Tables++
	}
}

// ScanCSV streams header+rows CSV for one table (sqlrite SELECT output,
// .import-shaped). Every value stays TEXT except empty fields, which are
// NULL by documented convention. Header names must exist in the schema.
func ScanCSV(r io.Reader, table string, schema map[string]*Table, fn func(Row) error) (int64, error) {
	tb := schema[table]
	if tb == nil {
		return 0, fmt.Errorf("importsqlite: csv for unknown table %q (no DDL sidecar entry)", table)
	}
	known := make(map[string]bool, len(tb.Columns))
	for _, c := range tb.Columns {
		known[c] = true
	}
	cr := csv.NewReader(bufio.NewReader(r))
	cr.FieldsPerRecord = -1
	header, err := cr.Read()
	if err != nil {
		return 0, fmt.Errorf("importsqlite: csv %q: missing header: %v", table, err)
	}
	for i, h := range header {
		header[i] = strings.TrimSpace(h)
		if !known[header[i]] {
			return 0, fmt.Errorf("importsqlite: csv %q: unknown column %q", table, header[i])
		}
	}
	var n int64
	line := 1
	for {
		rec, rerr := cr.Read()
		line++
		if rerr == io.EOF {
			return n, nil
		}
		if rerr != nil {
			return n, fmt.Errorf("importsqlite: csv %q line %d: %v", table, line, rerr)
		}
		if len(rec) != len(header) {
			return n, fmt.Errorf("importsqlite: csv %q line %d: got %d fields for %d columns", table, line, len(rec), len(header))
		}
		vals := make([]Value, 0, len(rec))
		for _, f := range rec {
			if f == "" {
				vals = append(vals, mkValue(KindNull))
			} else {
				v := mkValue(KindText)
				v.S = f
				vals = append(vals, v)
			}
		}
		n++
		if err := fn(Row{Table: table, Line: line, Columns: append([]string(nil), header...), Values: vals}); err != nil {
			return n, err
		}
	}
}

// ScanJSON streams JSON-lines rows for one table (sqlrite SELECT
// output): one {"col": value} object per line. Column order follows the
// schema, not the JSON text, so encoding is deterministic. Values:
// null, integer/float numbers, strings, {"$blob": base64}. Unknown keys,
// missing-schema tables, and non-object lines fail closed.
func ScanJSON(r io.Reader, table string, schema map[string]*Table, fn func(Row) error) (int64, error) {
	tb := schema[table]
	if tb == nil {
		return 0, fmt.Errorf("importsqlite: json for unknown table %q (no DDL sidecar entry)", table)
	}
	known := make(map[string]bool, len(tb.Columns))
	for _, c := range tb.Columns {
		known[c] = true
	}
	dec := json.NewDecoder(bufio.NewReader(r))
	dec.UseNumber()
	var n int64
	line := 0
	for {
		var obj map[string]any
		if derr := dec.Decode(&obj); derr == io.EOF {
			return n, nil
		} else if derr != nil {
			return n, fmt.Errorf("importsqlite: json %q line %d: %v", table, line+1, derr)
		}
		line++
		if obj == nil {
			return n, fmt.Errorf("importsqlite: json %q line %d: want object per line", table, line)
		}
		vals := make([]Value, 0, len(tb.Columns))
		for _, c := range tb.Columns {
			raw, ok := obj[c]
			if !ok {
				vals = append(vals, mkValue(KindNull))
				continue
			}
			v, verr := jsonValue(raw)
			if verr != nil {
				return n, fmt.Errorf("importsqlite: json %q line %d column %q: %v", table, line, c, verr)
			}
			vals = append(vals, v)
		}
		for k := range obj {
			if !known[k] {
				return n, fmt.Errorf("importsqlite: json %q line %d: unknown key %q", table, line, k)
			}
		}
		n++
		if err := fn(Row{Table: table, Line: line, Columns: append([]string(nil), tb.Columns...), Values: vals}); err != nil {
			return n, err
		}
	}
}

// jsonValue converts one decoded JSON scalar to a Value.
func jsonValue(raw any) (Value, error) {
	switch t := raw.(type) {
	case nil:
		return mkValue(KindNull), nil
	case string:
		v := mkValue(KindText)
		v.S = t
		return v, nil
	case json.Number:
		if i, err := t.Int64(); err == nil {
			v := mkValue(KindInt)
			v.I = i
			return v, nil
		}
		if f, err := t.Float64(); err == nil {
			v := mkValue(KindReal)
			v.F = f
			return v, nil
		}
		return Value{}, fmt.Errorf("bad number %q", t.String())
	case map[string]any:
		if len(t) == 1 {
			if b64, ok := t["$blob"].(string); ok {
				rawB, err := base64.StdEncoding.DecodeString(b64)
				if err != nil {
					return Value{}, fmt.Errorf("bad $blob base64: %v", err)
				}
				v := mkValue(KindBlob)
				v.B = rawB
				return v, nil
			}
		}
		return Value{}, fmt.Errorf("objects must be {\"$blob\": base64}")
	default:
		return Value{}, fmt.Errorf("unsupported JSON value of type %T", raw)
	}
}
