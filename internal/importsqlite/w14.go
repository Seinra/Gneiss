// W14 real-corpus harness (T6, S1-S3): imports the Engram snapshot
// corpus into records and exercises bulk write + vector search +
// history + the sweep wiring on real-world bytes.
//
// Input contract (read-only): the canonical input is sqlite3 CLI
// `.dump` SQL text exported from benchdata/engram-snapshot-20261127.db
// — benchdata is NEVER modified. Produce the dump with:
//
//	sqlite3 benchdata/engram-snapshot-20261127.db .dump > /tmp/engram.dump
//
// (the full-corpus test copies the db to scratch first, so not even
// -wal/-shm sidecars can land in benchdata). The importer precedent
// (doc.go D1-D5) applies: two streaming passes, bare Put data rows,
// no auto-repair.
//
// Corpus choice (stated): rows are stored CHUNKED. Each record payload
// is split with chunks.Put (pieceSize from options) under referrer =
// the 16-byte record key, and the chunk manifest is recorded with
// history.SetManifest. Chunking exercises the T4 refcount/GC story on
// real bytes and yields chunk-level IDs for the vector sidecar.
//
// Vectors (stated): the snapshot carries NO real embeddings (verified:
// COUNT(embedding) = 0 over 7679 observations), so the harness derives
// deterministic pseudo-embeddings from chunk bytes (sha256(seed,
// bytes) → splitmix64 stream → normalized f32). Same bytes, same
// vectors, every run — recall is exactly reproducible.
//
// Scheduler decision (the T4+T5 need, owned by this slice): NO
// background sweeper. GC is caller-driven (single-writer discipline):
// SweepW14 wires history.ExpireHook into SweepDomain (watermark 1:
// history capture + chunk referrer drops while the record is still
// present) and follows with history.SweepExpired (watermark 2). The
// sweep-wire test pins this caller; NumGoroutine parity pins the
// no-thread rule.
//
// Query builder: untouched. Recall joins chunk IDs to records with
// point lookups only (no join, no cost model — a join is a new spec,
// out of scope).
package importsqlite

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"sort"
	"time"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/chunks"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/records"
	"github.com/Seinra/gneiss/v2/vector"
)

// W14 corpus constants.
const (
	w14DefaultTable     = "observations"
	w14DefaultBucket    = "w14_observations"
	w14DefaultNamespace = "w14"
	w14DefaultDim       = 32
	w14DefaultPieceSize = 512
	w14CommitRows       = 512
	w14RecallSample     = 64
	w14ManifestSchemaV  = 1
)

// Key choice (stated, forced by the sweep contract): bucket keys are the
// record ULID strings. history.Append keys history rows by rec.ID while
// history.ExpireHook marks expiry under the bucket key, and
// history.SweepExpired joins the two by string equality — so watermark-2
// pruning reaches a record only when bucket key == record ID. The 16B
// sesión+seq shape from the r4-bench W14 sketch predates records and
// cannot satisfy that join; the session/seq provenance stays inside the
// record payload (row JSON), not the key.
//
// W14Options configures one real-corpus harness run.
type W14Options struct {
	DumpPath   string // required: .dump SQL text (read-only input)
	Table      string // default "observations"
	Bucket     string // default "w14_observations"
	Namespace  string // history+chunks namespace, default "w14"
	Dim        int    // vector dim, default 32
	Seed       int64  // embedding seed, default 1
	PieceSize  int    // chunk split size, default 512
	TTL        time.Duration
	SidecarDir string // required: vector sidecar dir (caller-owned TempDir)
}

// W14Report is the auditable outcome of RunW14.
type W14Report struct {
	Rows              int64
	Bucket            string
	Chunks            int64
	Vectors           int64
	Dim               int
	CorpusFingerprint string
	RecallQueries     int
	RecallTop1        float64
	BulkWrite         time.Duration
	Search            time.Duration
}

func (o *W14Options) normalized() W14Options {
	out := *o
	if out.Table == "" {
		out.Table = w14DefaultTable
	}
	if out.Bucket == "" {
		out.Bucket = w14DefaultBucket
	}
	if out.Namespace == "" {
		out.Namespace = w14DefaultNamespace
	}
	if out.Dim == 0 {
		out.Dim = w14DefaultDim
	}
	if out.PieceSize == 0 {
		out.PieceSize = w14DefaultPieceSize
	}
	return out
}

func w14Column(r Row, name string) (Value, bool) {
	for i, c := range r.Columns {
		if c == name && i < len(r.Values) {
			return r.Values[i], true
		}
	}
	return Value{}, false
}

// embedChunk derives the deterministic pseudo-embedding for one chunk.
func embedChunk(seed int64, chunk []byte, dim int) []float32 {
	var seedBytes [8]byte
	binary.LittleEndian.PutUint64(seedBytes[:], uint64(seed))
	h := sha256.New()
	h.Write(seedBytes[:])
	h.Write(chunk)
	sum := h.Sum(nil)
	state := binary.LittleEndian.Uint64(sum[:8])
	next := func() uint64 {
		state += 0x9E3779B97F4A7C15
		z := state
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
		z = (z ^ (z >> 27)) * 0x94D049BB133111EB
		return z ^ (z >> 31)
	}
	out := make([]float32, dim)
	for i := range out {
		out[i] = float32(next()>>11)/float32(1<<53) - 0.5
	}
	norm, err := vector.Normalize(out)
	if err != nil {
		// Unreachable: splitmix output is never all-zero/NaN, and
		// Normalize is total over finite inputs. Fail closed anyway.
		panic(fmt.Sprintf("importsqlite: w14 embed: %v", err))
	}
	return norm
}

// RunW14 imports the corpus dump (chunked records + manifests), builds
// the vector sidecar, and runs the recall/latency path. Bulk write and
// search durations are reported, never threshold-asserted (thresholds
// would be flaky; correctness pins are exact).
func RunW14(db *gneiss.DB, opts W14Options) (*W14Report, error) {
	o := opts.normalized()
	if o.DumpPath == "" {
		return nil, fmt.Errorf("importsqlite: w14: no dump file")
	}
	if o.SidecarDir == "" {
		return nil, fmt.Errorf("importsqlite: w14: no sidecar dir")
	}
	f, err := os.Open(o.DumpPath)
	if err != nil {
		return nil, fmt.Errorf("importsqlite: w14: input %q: %v", o.DumpPath, err)
	}
	tables, _, err := ParseSchema(f, DialectSQLite)
	_ = f.Close()
	if err != nil {
		return nil, err
	}
	var target *Table
	for _, tb := range tables {
		if tb.Name == o.Table {
			target = tb
		}
	}
	if target == nil {
		return nil, fmt.Errorf("importsqlite: w14: table %q not in dump", o.Table)
	}

	type pending struct {
		key []byte
		val []byte
	}
	var (
		rep      = &W14Report{Bucket: o.Bucket, Dim: o.Dim}
		chunkIDs = map[string][]byte{}
		backlog  []pending
		rows     int64
	)
	bulkStart := time.Now()
	flush := func() error {
		if len(backlog) == 0 {
			return nil
		}
		batch := backlog
		backlog = nil
		return db.Update(func(tx *gneiss.Tx) error {
			bkt, err := tx.CreateBucketIfNotExists([]byte(o.Bucket))
			if err != nil {
				return err
			}
			for _, p := range batch {
				if o.TTL > 0 {
					if err := tx.PutWithTTL([]byte(o.Bucket), p.key, p.val, o.TTL); err != nil {
						return err
					}
				} else if err := bkt.Put(p.key, p.val); err != nil {
					return err
				}
				ids, err := chunks.Put(tx, o.Namespace, string(p.key), p.val, o.PieceSize)
				if err != nil {
					return err
				}
				if err := history.SetManifest(tx, o.Namespace, string(p.key), w14ManifestSchemaV, ids); err != nil {
					return err
				}
				for _, id := range ids {
					raw, err := chunks.Get(tx, o.Namespace, id)
					if err != nil {
						return err
					}
					chunkIDs[id] = raw
				}
			}
			return nil
		})
	}
	f2, err := os.Open(o.DumpPath)
	if err != nil {
		return nil, fmt.Errorf("importsqlite: w14: input %q: %v", o.DumpPath, err)
	}
	schema := map[string]*Table{target.Name: target}
	_, serr := ScanRows(f2, DialectSQLite, schema, func(r Row) error {
		if r.Table != o.Table {
			return nil
		}
		rows++
		idVal, ok := w14Column(r, "id")
		if !ok || !idVal.IsInt {
			return fmt.Errorf("importsqlite: w14: row %d: need INTEGER id", r.Line)
		}
		recType := "observation"
		if t, ok := w14Column(r, "type"); ok && t.String() != "" {
			recType = t.String()
		}
		val, err := EncodeValue(r)
		if err != nil {
			return fmt.Errorf("importsqlite: w14: row %d: %v", r.Line, err)
		}
		rec, err := records.NewRecord(recType, val)
		if err != nil {
			return fmt.Errorf("importsqlite: w14: row %d: %v", r.Line, err)
		}
		raw, err := records.Marshal(rec)
		if err != nil {
			return fmt.Errorf("importsqlite: w14: row %d: %v", r.Line, err)
		}
		// Bucket key = record ID: the sweep identity join requires it.
		backlog = append(backlog, pending{key: []byte(rec.ID.String()), val: raw})
		if len(backlog) >= w14CommitRows {
			if err := flush(); err != nil {
				return err
			}
		}
		return nil
	})
	cerr := f2.Close()
	if serr != nil {
		return nil, serr
	}
	if cerr != nil {
		return nil, cerr
	}
	if err := flush(); err != nil {
		return nil, err
	}
	rep.Rows = rows
	rep.BulkWrite = time.Since(bulkStart)

	ids := make([]string, 0, len(chunkIDs))
	for id := range chunkIDs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	rep.Chunks = int64(len(ids))
	fph := sha256.New()
	vecs := make([]vector.Vector, 0, len(ids))
	for _, id := range ids {
		body := chunkIDs[id]
		fph.Write([]byte(id))
		fph.Write([]byte{0})
		fph.Write(body)
		vecs = append(vecs, vector.Vector{ID: id, Values: embedChunk(o.Seed, body, o.Dim)})
	}
	rep.CorpusFingerprint = hex.EncodeToString(fph.Sum(nil))

	store, err := vector.Open(o.SidecarDir, nil)
	if err != nil {
		return nil, fmt.Errorf("importsqlite: w14: sidecar open: %v", err)
	}
	if err := store.Rebuild(vecs, vector.SourceInfo{
		SourceTxID:        "w14:" + o.DumpPath,
		CorpusFingerprint: rep.CorpusFingerprint,
	}); err != nil {
		return nil, fmt.Errorf("importsqlite: w14: sidecar rebuild: %v", err)
	}
	if n := len(store.Rejected()); n != 0 {
		return nil, fmt.Errorf("importsqlite: w14: %d quarantined (deterministic embed must be clean)", n)
	}
	rep.Vectors = int64(store.Manifest().Count)

	// Recall/latency path: self-query a deterministic sample; every
	// top-1 must be the queried chunk (exact backend ⇒ 1.0 or a bug).
	searchStart := time.Now()
	sample := ids
	if len(sample) > w14RecallSample {
		step := len(sample) / w14RecallSample
		picked := make([]string, 0, w14RecallSample)
		for i := 0; i < len(sample) && len(picked) < w14RecallSample; i += step {
			picked = append(picked, sample[i])
		}
		sample = picked
	}
	perfect := 0
	for _, id := range sample {
		hits, err := store.Search(embedChunk(o.Seed, chunkIDs[id], o.Dim), 1)
		if err != nil {
			return nil, fmt.Errorf("importsqlite: w14: recall %q: %v", id, err)
		}
		rep.RecallQueries++
		if len(hits) == 1 && hits[0].ID == id {
			perfect++
		}
	}
	rep.Search = time.Since(searchStart)
	if rep.RecallQueries > 0 {
		rep.RecallTop1 = float64(perfect) / float64(rep.RecallQueries)
	}
	return rep, nil
}

// SweepW14 is the caller-driven GC for the W14 path (the scheduler
// decision): watermark 1 runs SweepDomain over bucket with
// history.ExpireHook wired, then watermark 2 prunes with
// history.SweepExpired. No background goroutines; the caller owns the
// clock (now) and the retention policy.
func SweepW14(db *gneiss.DB, bucket, namespace string, limit int, now time.Time, retention time.Duration) (domain, expired int, err error) {
	domain, _, err = db.SweepDomain([]byte(bucket), limit, now, history.ExpireHook(namespace))
	if err != nil {
		return 0, 0, fmt.Errorf("importsqlite: w14 sweep domain: %v", err)
	}
	err = db.Update(func(tx *gneiss.Tx) error {
		expired, err = history.SweepExpired(tx, namespace, limit, now, retention)
		return err
	})
	if err != nil {
		return 0, 0, fmt.Errorf("importsqlite: w14 sweep expired: %v", err)
	}
	return domain, expired, nil
}
