package importsqlite

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"time"

	gneiss "github.com/Seinra/gneiss/v2"
)

// DefaultTxMaxSize mirrors Compact's --tx-max-size default: commits
// trigger when the accumulated key+value bytes exceed it (0 disables).
const DefaultTxMaxSize = int64(65536)

// DefaultSpotN is the default reservoir size for post-load spot checks.
const DefaultSpotN = 64

// indexVersionPrefix namespaces the extractor version stored in
// _cfg, so a changed indexed column fails closed with
// ErrIdxNeedsReindex instead of silently reindexing under new rules.
const indexVersionPrefix = "importsqlite/col="

var (
	// ErrUnknownIndexColumn fails closed on undeclared index columns (R3).
	ErrUnknownIndexColumn = errors.New("importsqlite: unknown index column")
	// ErrUnknownFTSColumn fails closed on undeclared FTS columns (R3).
	ErrUnknownFTSColumn = errors.New("importsqlite: unknown fts column")
)

func hasTableColumn(tb *Table, name string) bool {
	for _, c := range tb.Columns {
		if strings.EqualFold(c, name) {
			return true
		}
	}
	return false
}

// ImportOptions configures one import run (D6: --dialect/--map/
// --tx-max-size/--no-sync/--progress-interval live in the CLI; the
// engine-relevant subset lives here).
type ImportOptions struct {
	// Dialect selects the input shape. Empty auto-detects sqlite vs
	// turso from the first non-empty line of DumpPath (SQL-text legs
	// only); the sqlrite dialects are explicit-only.
	Dialect          Dialect
	DumpPath         string
	SchemaPath       string // required for sqlrite-csv / sqlrite-json
	Table            string // the single data table for sqlrite legs
	MapPath          string // optional --map JSON file
	TxMaxSize        int64
	SkipRows         uint64 // fast-forward: skip the first N data rows
	ProgressInterval uint64 // report every N loaded rows (0 disables)
	OnProgress       func(rows uint64)
	SpotN            int
}

// SpotSample is one reservoir-sampled row for the post-load spot check.
type SpotSample struct {
	Bucket string
	Key    []byte
	Val    []byte
}

// LoadedTable binds a source table to its destination bucket.
type LoadedTable struct {
	Table  string
	Bucket string
	Rows   int64
	Map    TableMap
}

// LoadReport is the auditable outcome of Load: counts, skips, samples,
// and the declared index inventory Reindex/Verify consume.
type LoadReport struct {
	// Dialect is the resolved dialect: the explicit one, or the
	// auto-detected one when ImportOptions.Dialect was empty.
	Dialect     Dialect
	Tables      []LoadedTable
	RowCounts   map[string]int64
	Skipped     map[string]int64
	SkippedRows uint64
	Chunks      int64
	Samples     []SpotSample
	IndexNames  []string
	FTSNames    []string
	TTLBuckets  []string
}

func (o *ImportOptions) normalized() ImportOptions {
	out := *o
	// Dialect is deliberately not defaulted here: empty means
	// auto-detect, which Load resolves by sniffing DumpPath.
	if out.TxMaxSize == 0 {
		out.TxMaxSize = DefaultTxMaxSize
	}
	if out.SpotN == 0 {
		out.SpotN = DefaultSpotN
	}
	return out
}

func openInput(path string) (*os.File, error) {
	fi, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("importsqlite: input %q doesn't exist", path)
		}
		return nil, fmt.Errorf("importsqlite: input %q: %v", path, err)
	}
	if fi.IsDir() {
		return nil, fmt.Errorf("importsqlite: input %q is a directory", path)
	}
	return os.Open(path)
}

// columnExtractor builds the process-registered extractor for one
// secondary index: it reads the single mapped JSON column (D3). The map
// only NAMES the extractor; the code ships here (D8: no inference).
func columnExtractor(column string) gneiss.ExtractFunc {
	return func(_, val []byte) ([]string, error) {
		obj, err := decodeObject(val)
		if err != nil {
			return nil, err
		}
		s, ok, err := indexString(obj[column])
		if err != nil {
			return nil, fmt.Errorf("importsqlite: column %q: %v", column, err)
		}
		if !ok {
			return nil, nil
		}
		return []string{s}, nil
	}
}

func decodeObject(val []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(val))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil {
		return nil, fmt.Errorf("importsqlite: bad stored JSON: %v", err)
	}
	return obj, nil
}

// numString formats a decoded JSON number exactly like EncodeValue did,
// so index values match the stored text deterministically.
func numString(n json.Number) (string, error) {
	if i, err := n.Int64(); err == nil {
		return strconv.FormatInt(i, 10), nil
	}
	f, err := n.Float64()
	if err != nil {
		return "", fmt.Errorf("bad number %q", n.String())
	}
	if f == math.Trunc(f) && math.Abs(f) < 9e15 {
		return strconv.FormatInt(int64(f), 10), nil
	}
	return strconv.FormatFloat(f, 'g', -1, 64), nil
}

// indexString renders one stored value for a secondary index entry:
// missing/null/empty contribute nothing; blobs and objects fail closed
// (an indexed blob column is operator error, caught before mutation by
// ReindexIndex validation).
func indexString(raw any) (string, bool, error) {
	switch t := raw.(type) {
	case nil:
		return "", false, nil
	case string:
		if t == "" {
			return "", false, nil
		}
		return t, true, nil
	case json.Number:
		s, err := numString(t)
		if err != nil {
			return "", false, err
		}
		return s, true, nil
	case float64:
		s, err := numString(json.Number(strconv.FormatFloat(t, 'g', -1, 64)))
		if err != nil {
			return "", false, err
		}
		return s, true, nil
	default:
		return "", false, fmt.Errorf("cannot index value of type %T", raw)
	}
}

// ftsText concatenates the mapped FTS columns of one stored row.
// Blobs and objects are skipped: they carry no tokenizable text.
func ftsText(obj map[string]any, cols []string) string {
	var parts []string
	for _, c := range cols {
		raw, ok := obj[c]
		if !ok || raw == nil {
			continue
		}
		switch t := raw.(type) {
		case string:
			if t != "" {
				parts = append(parts, t)
			}
		case json.Number:
			if s, err := numString(t); err == nil {
				parts = append(parts, s)
			}
		case float64:
			if s, err := numString(json.Number(strconv.FormatFloat(t, 'g', -1, 64))); err == nil {
				parts = append(parts, s)
			}
		}
	}
	return strings.Join(parts, " ")
}

// Load parses the input (two streaming passes for SQL text, DDL sidecar
// + data scan for sqlrite) and writes data rows with bare Put /
// PutWithTTL in txMaxSize-byte chunks committed via db.Batch (D4: the
// batch fn is pure puts, idempotent by construction). Indexes and FTS
// are only DECLARED here; Reindex builds them (D5).
func Load(db *gneiss.DB, opts ImportOptions) (*LoadReport, error) {
	o := opts.normalized()
	if o.DumpPath == "" {
		return nil, fmt.Errorf("importsqlite: no input file")
	}
	if _, err := os.Stat(o.DumpPath); err != nil {
		return nil, fmt.Errorf("importsqlite: input %q: %v", o.DumpPath, err)
	}
	if o.Dialect == "" {
		if o.SchemaPath != "" || o.Table != "" {
			flag := "--schema"
			if o.SchemaPath == "" {
				flag = "--table"
			}
			return nil, fmt.Errorf("importsqlite: %s needs an explicit sqlrite dialect (empty --dialect auto-detects sqlite|turso only)", flag)
		}
		detected, err := sniffDialect(o.DumpPath)
		if err != nil {
			return nil, err
		}
		o.Dialect = detected
	}
	isSQL := o.Dialect == DialectSQLite || o.Dialect == DialectTurso
	if !isSQL && o.Dialect != DialectSqlriteCSV && o.Dialect != DialectSqlriteJSON {
		return nil, fmt.Errorf("importsqlite: unknown dialect %q", o.Dialect)
	}
	if !isSQL {
		if o.SchemaPath == "" {
			return nil, fmt.Errorf("importsqlite: dialect %q needs a DDL sidecar (--schema)", o.Dialect)
		}
		if o.Table == "" {
			return nil, fmt.Errorf("importsqlite: dialect %q needs --table (single data table)", o.Dialect)
		}
	} else if o.Table != "" {
		return nil, fmt.Errorf("importsqlite: --table only applies to sqlrite dialects")
	}

	var mf *MapFile
	if o.MapPath != "" {
		var err error
		mf, err = LoadMapFile(o.MapPath)
		if err != nil {
			return nil, err
		}
	} else {
		mf = &MapFile{}
	}

	// Pass 1: schema.
	schema := make(map[string]*Table)
	var tables []*Table
	var skipped map[string]int64
	if isSQL {
		f, err := openInput(o.DumpPath)
		if err != nil {
			return nil, err
		}
		var stats *Stats
		tables, stats, err = ParseSchema(f, o.Dialect)
		_ = f.Close()
		if err != nil {
			return nil, err
		}
		skipped = stats.Skipped
	} else {
		f, err := openInput(o.SchemaPath)
		if err != nil {
			return nil, err
		}
		var stats *Stats
		tables, stats, err = ParseDDL(f)
		_ = f.Close()
		if err != nil {
			return nil, err
		}
		skipped = stats.Skipped
		if _, ok := findTable(tables, o.Table); !ok {
			return nil, fmt.Errorf("importsqlite: table %q not in DDL sidecar", o.Table)
		}
	}
	for _, tb := range tables {
		schema[tb.Name] = tb
	}

	rep := &LoadReport{Dialect: o.Dialect, RowCounts: make(map[string]int64), Skipped: skipped}
	seenIndex := make(map[string]string)
	for _, tb := range tables {
		tm := mf.ForTable(tb.Name)
		rep.Tables = append(rep.Tables, LoadedTable{Table: tb.Name, Bucket: tm.Bucket, Map: tm})
		for _, ix := range tm.Indexes {
			if !hasTableColumn(tb, ix.Column) {
				return nil, fmt.Errorf("importsqlite: table %q: index %q: unknown column %q: %w", tb.Name, ix.Name, ix.Column, ErrUnknownIndexColumn)
			}
			if prev, dup := seenIndex[ix.Name]; dup {
				return nil, fmt.Errorf("importsqlite: tables %q and %q share index %q", prev, tb.Name, ix.Name)
			}
			seenIndex[ix.Name] = tb.Name
			rep.IndexNames = append(rep.IndexNames, ix.Name)
		}
		for _, f := range tm.FTS {
			for _, col := range f.Columns {
				if !hasTableColumn(tb, col) {
					return nil, fmt.Errorf("importsqlite: table %q: fts %q: unknown column %q: %w", tb.Name, f.Name, col, ErrUnknownFTSColumn)
				}
			}
			rep.FTSNames = append(rep.FTSNames, f.Name)
		}
		if tm.TTLColumn != "" || tm.TTLSecs > 0 {
			rep.TTLBuckets = append(rep.TTLBuckets, tm.Bucket)
		}
	}

	// Declare buckets + indexes (data untouched yet).
	if err := db.Update(func(tx *gneiss.Tx) error {
		for _, lt := range rep.Tables {
			if _, err := tx.CreateBucketIfNotExists([]byte(lt.Bucket)); err != nil {
				return fmt.Errorf("importsqlite: create bucket %q: %v", lt.Bucket, err)
			}
			for _, ix := range lt.Map.Indexes {
				gneiss.RegisterExtract([]byte(ix.Name), columnExtractor(ix.Column))
				if err := tx.CreateIndex([]byte(ix.Name), []byte(lt.Bucket), gneiss.IndexOpts{VersionKey: indexVersionPrefix + ix.Column}); err != nil {
					return fmt.Errorf("importsqlite: create index %q: %v", ix.Name, err)
				}
			}
			for _, f := range lt.Map.FTS {
				if err := tx.CreateFTSIndex([]byte(f.Name)); err != nil {
					return fmt.Errorf("importsqlite: create fts %q: %v", f.Name, err)
				}
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}

	// Pass 2: rows → chunks → Batch.
	type pending struct {
		bucket string
		key    []byte
		val    []byte
		ttl    time.Duration
		hasTTL bool
	}
	oldSize, oldDelay := db.MaxBatchSize, db.MaxBatchDelay
	db.MaxBatchSize, db.MaxBatchDelay = 1, 0
	defer func() { db.MaxBatchSize, db.MaxBatchDelay = oldSize, oldDelay }()

	ordinals := make(map[string]int64)
	var skippedRows uint64
	var loaded uint64
	var size int64
	var chunk []pending
	var chunks int64
	flush := func() error {
		if len(chunk) == 0 {
			return nil
		}
		batch := chunk
		chunk = nil
		size = 0
		n := len(batch)
		if err := db.Batch(func(tx *gneiss.Tx) error {
			for _, p := range batch {
				bkt := tx.Bucket([]byte(p.bucket))
				if bkt == nil {
					return fmt.Errorf("importsqlite: bucket %q vanished mid-load", p.bucket)
				}
				if p.hasTTL {
					if err := tx.PutWithTTL([]byte(p.bucket), p.key, p.val, p.ttl); err != nil {
						return err
					}
				} else if err := bkt.Put(p.key, p.val); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("importsqlite: chunk %d (%d rows): %v", chunks+1, n, err)
		}
		chunks++
		return nil
	}

	rng := rand.New(rand.NewSource(1))
	spotCap := o.SpotN
	emit := func(lt *LoadedTable, r Row) error {
		ordinals[r.Table]++
		if skippedRows < o.SkipRows {
			skippedRows++
			return nil
		}
		key, err := EncodeKey(schema[r.Table], lt.Map, r, ordinals[r.Table])
		if err != nil {
			return fmt.Errorf("importsqlite: %s:%d: %v", r.Table, r.Line, err)
		}
		val, err := EncodeValue(r)
		if err != nil {
			return fmt.Errorf("importsqlite: %s:%d: %v", r.Table, r.Line, err)
		}
		ttl, hasTTL, err := TTLForRow(lt.Map, r)
		if err != nil {
			return fmt.Errorf("importsqlite: %s:%d: %v", r.Table, r.Line, err)
		}
		sz := int64(len(key) + len(val))
		if o.TxMaxSize != 0 && size+sz > o.TxMaxSize && len(chunk) > 0 {
			if err := flush(); err != nil {
				return err
			}
		}
		chunk = append(chunk, pending{bucket: lt.Bucket, key: key, val: val, ttl: ttl, hasTTL: hasTTL})
		size += sz
		loaded++
		rep.RowCounts[r.Table]++
		if o.ProgressInterval > 0 && loaded%o.ProgressInterval == 0 && o.OnProgress != nil {
			o.OnProgress(loaded)
		}
		if spotCap > 0 {
			cp := SpotSample{Bucket: lt.Bucket, Key: append([]byte(nil), key...), Val: append([]byte(nil), val...)}
			if len(rep.Samples) < spotCap {
				rep.Samples = append(rep.Samples, cp)
			} else if j := rng.Intn(int(loaded)); j < spotCap {
				rep.Samples[j] = cp
			}
		}
		return nil
	}

	byTable := make(map[string]*LoadedTable)
	for i := range rep.Tables {
		byTable[rep.Tables[i].Table] = &rep.Tables[i]
	}
	if isSQL {
		f, err := openInput(o.DumpPath)
		if err != nil {
			return nil, err
		}
		stats, serr := ScanRows(f, o.Dialect, schema, func(r Row) error {
			lt := byTable[r.Table]
			if lt == nil {
				return fmt.Errorf("importsqlite: row for undeclared table %q", r.Table)
			}
			return emit(lt, r)
		})
		cerr := f.Close()
		if serr != nil {
			return nil, serr
		}
		if cerr != nil {
			return nil, cerr
		}
		rep.Skipped = stats.Skipped
	} else {
		f, err := openInput(o.DumpPath)
		if err != nil {
			return nil, err
		}
		lt := byTable[o.Table]
		var n int64
		var serr error
		if o.Dialect == DialectSqlriteCSV {
			n, serr = ScanCSV(f, o.Table, schema, func(r Row) error { return emit(lt, r) })
		} else {
			n, serr = ScanJSON(f, o.Table, schema, func(r Row) error { return emit(lt, r) })
		}
		cerr := f.Close()
		if serr != nil {
			return nil, serr
		}
		if cerr != nil {
			return nil, cerr
		}
		_ = n
	}
	if err := flush(); err != nil {
		return nil, err
	}
	rep.Chunks = chunks
	rep.SkippedRows = skippedRows
	for i := range rep.Tables {
		rep.Tables[i].Rows = rep.RowCounts[rep.Tables[i].Table]
	}
	return rep, nil
}

func findTable(tables []*Table, name string) (*Table, bool) {
	for _, tb := range tables {
		if tb.Name == name {
			return tb, true
		}
	}
	return nil, false
}

// Reindex rebuilds every declared index from the loaded buckets, one
// index per write tx (D5): secondary indexes via ReindexIndex, FTS via
// ReindexFTSClear + re-FTSIndex per row. A tokenizer version mismatch
// aborts fail-closed; nothing is auto-repaired (D8).
func Reindex(db *gneiss.DB, lr *LoadReport) error {
	for _, name := range lr.IndexNames {
		if err := db.Update(func(tx *gneiss.Tx) error {
			return tx.ReindexIndex([]byte(name))
		}); err != nil {
			return fmt.Errorf("importsqlite: reindex %q: %v", name, err)
		}
	}
	for _, lt := range lr.Tables {
		if len(lt.Map.FTS) == 0 {
			continue
		}
		for _, f := range lt.Map.FTS {
			fdecl := f
			bucket := lt.Bucket
			if err := db.Update(func(tx *gneiss.Tx) error {
				if err := tx.ReindexFTSClear([]byte(fdecl.Name)); err != nil {
					return err
				}
				bkt := tx.Bucket([]byte(bucket))
				if bkt == nil {
					return fmt.Errorf("bucket %q missing", bucket)
				}
				return bkt.ForEach(func(k, v []byte) error {
					if v == nil {
						return nil
					}
					obj, err := decodeObject(v)
					if err != nil {
						return err
					}
					rowid, err := DecodeKeyRowID(k)
					if err != nil {
						return err
					}
					return tx.FTSIndex([]byte(fdecl.Name), rowid, ftsText(obj, fdecl.Columns))
				})
			}); err != nil {
				return fmt.Errorf("importsqlite: reindex fts %q: %v", fdecl.Name, err)
			}
		}
	}
	return nil
}

// Verify runs the mandatory post-load verification (D5, mirroring
// verifyCompact): tx.Check clean, per-bucket row counts equal to the
// parsed counts, deterministic spot re-Get byte comparison, and the
// read-only T2 sidecar verifiers VerifyTTL/VerifyIndex. Any mismatch
// fails closed with a non-zero-exit error; data is left as-is, never
// auto-repaired (D8).
func Verify(db *gneiss.DB, lr *LoadReport) error {
	if err := db.View(func(tx *gneiss.Tx) error {
		for err := range tx.Check() {
			return fmt.Errorf("importsqlite: verify: destination check failed: %v", err)
		}
		for _, lt := range lr.Tables {
			var n int64
			bkt := tx.Bucket([]byte(lt.Bucket))
			if bkt == nil {
				return fmt.Errorf("importsqlite: verify: bucket %q missing", lt.Bucket)
			}
			if err := bkt.ForEach(func(k, v []byte) error {
				if v != nil {
					n++
				}
				return nil
			}); err != nil {
				return err
			}
			if want := lr.RowCounts[lt.Table]; n != want {
				return fmt.Errorf("importsqlite: verify: table %q: bucket %q has %d keys, want %d rows", lt.Table, lt.Bucket, n, want)
			}
		}
		for _, s := range lr.Samples {
			got := tx.Bucket([]byte(s.Bucket)).Get(s.Key)
			if got == nil {
				return fmt.Errorf("importsqlite: verify: spot sample vanished in bucket %q", s.Bucket)
			}
			if !bytes.Equal(got, s.Val) {
				return fmt.Errorf("importsqlite: verify: spot mismatch in bucket %q", s.Bucket)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for _, b := range lr.TTLBuckets {
		if err := db.VerifyTTL([]byte(b)); err != nil {
			return fmt.Errorf("importsqlite: verify ttl %q: %v", b, err)
		}
	}
	for _, name := range lr.IndexNames {
		if err := db.VerifyIndex([]byte(name)); err != nil {
			return fmt.Errorf("importsqlite: verify index %q: %v", name, err)
		}
	}
	return nil
}

// Import runs the full pipeline: Load → Reindex → Verify (D5).
func Import(db *gneiss.DB, opts ImportOptions) (*LoadReport, error) {
	lr, err := Load(db, opts)
	if err != nil {
		return nil, err
	}
	if err := Reindex(db, lr); err != nil {
		return nil, err
	}
	if err := Verify(db, lr); err != nil {
		return nil, err
	}
	return lr, nil
}
