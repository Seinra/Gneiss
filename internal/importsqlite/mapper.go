package importsqlite

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// IndexDecl names one secondary index and the single source column its
// extractor reads (D3). The extractor code ships with the importer;
// the map only NAMES it, never invents one (D8: no planner).
type IndexDecl struct {
	Name   string `json:"name"`
	Column string `json:"column"`
}

// FTSDecl names one FTS index and the source columns concatenated into
// the indexed text (D3).
type FTSDecl struct {
	Name    string   `json:"name"`
	Columns []string `json:"columns"`
}

// TableMap is the declarative per-table mapping (D3, --map file).
// Zero value is the convention: bucket = table name, key = rowid/IPK
// with 1-based dump-order fallback, no indexes, no TTL.
type TableMap struct {
	Bucket    string      `json:"bucket"`
	KeyColumn string      `json:"key_column,omitempty"`
	TTLColumn string      `json:"ttl_column,omitempty"`
	TTLSecs   int64       `json:"ttl_secs,omitempty"`
	Indexes   []IndexDecl `json:"indexes,omitempty"`
	FTS       []FTSDecl   `json:"fts,omitempty"`
}

// MapFile is the decoded --map file: table name → mapping.
type MapFile struct {
	Tables map[string]TableMap `json:"tables"`
}

// LoadMapFile loads a declarative --map file. JSON only: YAML would
// need a new dependency, which S1 forbids, so .yaml/.yml fail closed
// with a conversion hint instead of a silent misread (D8).
func LoadMapFile(path string) (*MapFile, error) {
	if ext := strings.ToLower(filepath.Ext(path)); ext == ".yaml" || ext == ".yml" {
		return nil, fmt.Errorf("importsqlite: --map %q: YAML needs a new dependency (S1); convert to JSON", path)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("importsqlite: --map %q: %v", path, err)
	}
	var mf MapFile
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if derr := dec.Decode(&mf); derr != nil {
		return nil, fmt.Errorf("importsqlite: --map %q: %v", path, derr)
	}
	if mf.Tables == nil {
		mf.Tables = make(map[string]TableMap)
	}
	seenBuckets := make(map[string]string)
	seenFTS := make(map[string]string)
	for table, tm := range mf.Tables {
		if strings.TrimSpace(table) == "" {
			return nil, fmt.Errorf("importsqlite: --map: empty table name")
		}
		bucket := tm.Bucket
		if bucket == "" {
			bucket = table
		}
		if prev, dup := seenBuckets[bucket]; dup {
			return nil, fmt.Errorf("importsqlite: --map: tables %q and %q share bucket %q", prev, table, bucket)
		}
		seenBuckets[bucket] = table
		for _, ix := range tm.Indexes {
			if strings.TrimSpace(ix.Name) == "" || strings.TrimSpace(ix.Column) == "" {
				return nil, fmt.Errorf("importsqlite: --map: table %q: index needs name and column", table)
			}
		}
		for _, f := range tm.FTS {
			if strings.TrimSpace(f.Name) == "" || len(f.Columns) == 0 {
				return nil, fmt.Errorf("importsqlite: --map: table %q: fts needs name and columns", table)
			}
			if prev, dup := seenFTS[f.Name]; dup {
				return nil, fmt.Errorf("importsqlite: --map: tables %q and %q share fts index %q", prev, table, f.Name)
			}
			seenFTS[f.Name] = table
		}
	}
	return &mf, nil
}

// ForTable returns the mapping for a table, or the convention when the
// table (or the whole file) is unmapped. A nil receiver is the empty
// map: pure convention.
func (m *MapFile) ForTable(table string) TableMap {
	if m != nil {
		if tm, ok := m.Tables[table]; ok {
			if tm.Bucket == "" {
				tm.Bucket = table
			}
			return tm
		}
	}
	return TableMap{Bucket: table}
}

// encodeIntKey encodes an integer row key fixed-width big-endian with
// the sign bit flipped, so keys sort numerically (D3, L2 freeze).
func encodeIntKey(i int64) []byte {
	k := make([]byte, 8)
	binary.BigEndian.PutUint64(k, uint64(i)^(1<<63))
	return k
}

// DecodeKeyRowID inverts encodeIntKey for the FTS rowid path.
func DecodeKeyRowID(key []byte) (uint64, error) {
	if len(key) != 8 {
		return 0, fmt.Errorf("importsqlite: bad row key length %d (want 8)", len(key))
	}
	return binary.BigEndian.Uint64(key) ^ (1 << 63), nil
}

func findColumn(r Row, name string) (Value, bool) {
	for i, c := range r.Columns {
		if strings.EqualFold(c, name) {
			return r.Values[i], true
		}
	}
	return Value{}, false
}

// findIPKColumn returns the single INTEGER PRIMARY KEY column named by
// DDL, or "" when the DDL names none (light parse, convention path).
func findIPKColumn(ddl string) string {
	open := strings.IndexByte(ddl, '(')
	close := strings.LastIndexByte(ddl, ')')
	if open < 0 || close <= open {
		return ""
	}
	parts, err := splitTopLevel(ddl[open+1 : close])
	if err != nil {
		return ""
	}
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		u := strings.ToUpper(" " + strings.Join(strings.Fields(p), " ") + " ")
		if !strings.Contains(u, " INTEGER ") || !strings.Contains(u, " PRIMARY KEY ") {
			continue
		}
		if constraintLead[firstWord(p)] {
			continue
		}
		if cn, cerr := schemaName(firstToken(p)); cerr == nil && cn != "" {
			return cn
		}
	}
	return ""
}

// EncodeKey maps a row to its fixed-width BE row key (D3): the
// preserve-rowid column when the dump carries it, else the declared
// --map key column, else the DDL INTEGER PRIMARY KEY column, else the
// 1-based dump-order sequence. Non-integer key values fail closed.
func EncodeKey(tb *Table, tm TableMap, r Row, seq int64) ([]byte, error) {
	if v, ok := findColumn(r, "rowid"); ok {
		if !v.IsInt {
			return nil, fmt.Errorf("importsqlite: table %q: rowid key must be INTEGER, got %s", r.Table, v.String())
		}
		return encodeIntKey(v.I), nil
	}
	if tm.KeyColumn != "" {
		v, ok := findColumn(r, tm.KeyColumn)
		if !ok {
			return nil, fmt.Errorf("importsqlite: table %q: key column %q missing", r.Table, tm.KeyColumn)
		}
		if !v.IsInt {
			return nil, fmt.Errorf("importsqlite: table %q: key column %q must be INTEGER, got %s", r.Table, tm.KeyColumn, v.String())
		}
		return encodeIntKey(v.I), nil
	}
	if tb != nil {
		if ipk := findIPKColumn(tb.DDL); ipk != "" {
			if v, ok := findColumn(r, ipk); ok && v.IsInt {
				return encodeIntKey(v.I), nil
			} else if ok {
				return nil, fmt.Errorf("importsqlite: table %q: primary key %q must be INTEGER, got %s", r.Table, ipk, v.String())
			}
		}
	}
	if seq < 1 {
		return nil, fmt.Errorf("importsqlite: table %q: no usable integer key (need rowid, key_column, or INTEGER PRIMARY KEY)", r.Table)
	}
	return encodeIntKey(seq), nil
}

// EncodeValue renders a row as one JSON object in column order
// (D3): NULL→null, INTEGER/REAL→number, TEXT→string,
// BLOB→{"$blob":"<base64>"} tagged form, never silent text coercion.
func EncodeValue(r Row) ([]byte, error) {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, c := range r.Columns {
		if i > 0 {
			b.WriteByte(',')
		}
		cn, err := json.Marshal(c)
		if err != nil {
			return nil, err
		}
		b.Write(cn)
		b.WriteByte(':')
		v := r.Values[i]
		switch v.K {
		case KindNull:
			b.WriteString("null")
		case KindInt:
			b.WriteString(strconv.FormatInt(v.I, 10))
		case KindReal:
			b.WriteString(strconv.FormatFloat(v.F, 'g', -1, 64))
		case KindText:
			sn, err := json.Marshal(v.S)
			if err != nil {
				return nil, err
			}
			b.Write(sn)
		case KindBlob:
			b.WriteString(`{"$blob":"`)
			b.WriteString(base64.StdEncoding.EncodeToString(v.B))
			b.WriteString(`"}`)
		default:
			return nil, fmt.Errorf("importsqlite: untyped value in column %q", c)
		}
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// ErrUnknownTTLColumn fails closed on a typo'd ttl_column (R3).
var ErrUnknownTTLColumn = errors.New("importsqlite: unknown ttl column")

// TTLForRow resolves the row TTL: the TTL column (INTEGER seconds)
// wins when present and non-null; otherwise the fixed per-table
// ttl_secs; otherwise no TTL. Non-integer TTL values fail closed.
func TTLForRow(tm TableMap, r Row) (time.Duration, bool, error) {
	if tm.TTLColumn != "" {
		v, ok := findColumn(r, tm.TTLColumn)
		if !ok {
			return 0, false, fmt.Errorf("importsqlite: ttl column %q not in row: %w", tm.TTLColumn, ErrUnknownTTLColumn)
		}
		if v.K != KindNull {
			if !v.IsInt {
				return 0, false, fmt.Errorf("importsqlite: ttl column %q must be INTEGER seconds, got %s", tm.TTLColumn, v.String())
			}
			if v.I < 0 {
				return 0, false, fmt.Errorf("importsqlite: ttl column %q is negative", tm.TTLColumn)
			}
			return time.Duration(v.I) * time.Second, true, nil
		}
	}
	if tm.TTLSecs > 0 {
		return time.Duration(tm.TTLSecs) * time.Second, true, nil
	}
	if tm.TTLSecs < 0 {
		return 0, false, fmt.Errorf("importsqlite: ttl_secs is negative")
	}
	return 0, false, nil
}

// MustNull is the NULL test/fixture constructor (the zero Value is also
// NULL: K is authoritative, flags are convenience).
func MustNull() Value { return mkValue(KindNull) }

// MustInt/MustReal/MustText/MustBlob are test/fixture constructors.
func MustInt(i int64) Value    { v := mkValue(KindInt); v.I = i; return v }
func MustReal(f float64) Value { v := mkValue(KindReal); v.F = f; return v }
func MustText(s string) Value  { v := mkValue(KindText); v.S = s; return v }
func MustBlob(b []byte) Value  { v := mkValue(KindBlob); v.B = b; return v }
