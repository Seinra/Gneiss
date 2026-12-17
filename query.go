// Query builder (T5, S3): Find/WhereIndex/WhereFTS/OrderByKey/Limit/Scan over secondary
// indexes (T3) + FTS (E2 S5 FTSSearchQ). Go only, no parser.
//
// Spirit: ~dumb, no planner, no costs. One source decides the candidate
// set: a WhereIndex prefix scan (tx.SeekIndex), a WhereFTS rank scan
// (tx.FTSSearchQ), or — with neither — an ordered full scan of the
// bucket. With both, the two candidate sets intersect; the intersection
// key is the raw bucket key, so the FTS side addresses buckets keyed by
// 8-byte big-endian rowid (the same encoding FTSSearch uses for its
// _docs keys; PutAndIndex-style rowid keys compose directly, anything
// else intersects empty — documented, not guessed).
//
// Ordering: OrderByKey sorts by key bytes ascending; the default keeps
// the source order (index scans arrive ordered, FTS arrives in BM25
// score-desc/rowid-asc rank). Limit <= 0 means no limit, Offset < 0 is 0,
// Offset past the end yields empty. Limit/Offset apply post-order, same
// contract as FTSSearchQ pagination.
//
// Reads only: Scan works in a read or write tx. Returned K/V slices alias
// the mmap and are valid only during the tx (same rule as Bucket.All and
// the TTL live views). Fail-closed: missing bucket, missing index, or
// missing FTS index surfaces the sentinel; it never degrades to a wider
// scan. E2 S5 wiring: the FTS branch calls tx.FTSSearchQ directly, so no
// e2.go change was needed (minimal diff = none).
package gneiss

import (
	"bytes"
	"sort"

	berrors "github.com/Seinra/gneiss/v2/errors"
)

// QueryOrder selects the Scan output order.
type QueryOrder int

const (
	// QueryOrderSource keeps the source order: index key order for
	// index scans, BM25 rank for FTS scans, bucket order for full scans.
	QueryOrderSource QueryOrder = iota
	// QueryOrderKey sorts by key bytes ascending regardless of source.
	QueryOrderKey
)

// Query is a compiled find: one bucket, optional index and FTS
// constraints, ordering, and pagination. Build it with Find and Scan it
// inside a tx. The zero value is invalid (no bucket); Find always sets
// one.
type Query struct {
	bucket     []byte
	hasIndex   bool
	indexName  []byte
	indexValue []byte
	hasFTS     bool
	ftsIndex   []byte
	ftsQuery   FTSQuery
	order      QueryOrder
	limit      int
	offset     int
}

// queryBuilder is the fluent builder for Query: Find(...).WhereIndex(...)
// .WhereFTS(...).OrderByKey().Limit().Offset().Build().
type queryBuilder struct {
	query Query
}

// Find starts a builder over bucket. The bucket must exist at Scan time.
func Find(bucket []byte) *queryBuilder {
	return &queryBuilder{query: Query{bucket: bucket}}
}

// WhereIndex constrains the scan to keys indexed under value in the
// secondary index name (a T3 prefix scan via tx.SeekIndex).
func (b *queryBuilder) WhereIndex(name, value []byte) *queryBuilder {
	b.query.hasIndex = true
	b.query.indexName = name
	b.query.indexValue = value
	return b
}

// WhereFTS constrains the scan to the FTSSearchQ matches of q over the
// FTS index name, in BM25 rank order.
func (b *queryBuilder) WhereFTS(name []byte, q FTSQuery) *queryBuilder {
	b.query.hasFTS = true
	b.query.ftsIndex = name
	b.query.ftsQuery = q
	return b
}

// OrderByKey sorts the output by key bytes ascending.
func (b *queryBuilder) OrderByKey() *queryBuilder {
	b.query.order = QueryOrderKey
	return b
}

// Limit caps the number of rows (<= 0 = no limit).
func (b *queryBuilder) Limit(n int) *queryBuilder {
	b.query.limit = n
	return b
}

// Offset skips the first n rows of the ordered output (< 0 = 0).
func (b *queryBuilder) Offset(n int) *queryBuilder {
	b.query.offset = n
	return b
}

// Build materializes the Query.
func (b *queryBuilder) Build() Query {
	return b.query
}

// queryFTSRow converts an FTS rowid to the bucket key the FTS branch
// joins on: 8-byte big-endian, the _docs key encoding.
func queryFTSRow(rowid uint64) []byte {
	return ftsRowIDKey(rowid)
}

// Scan executes the query in tx and returns the matching rows. Works in
// a read or write tx.
func (q Query) Scan(tx *Tx) ([]KV, error) {
	const op = "query-scan"
	if tx.db == nil {
		return nil, WrapE2(op, q.bucket, nil, berrors.ErrTxClosed)
	}
	bkt := tx.Bucket(q.bucket)
	if bkt == nil {
		return nil, WrapE2(op, q.bucket, nil, berrors.ErrBucketNotFound)
	}
	var rows []KV
	var ftsRank map[string]int
	if q.hasIndex && q.hasFTS {
		indexed, err := queryIndexKeys(tx, q.indexName, q.indexValue)
		if err != nil {
			return nil, WrapE2(op, q.bucket, nil, err)
		}
		ranked, err := queryFTSKeys(tx, q.ftsIndex, q.ftsQuery)
		if err != nil {
			return nil, WrapE2(op, q.bucket, nil, err)
		}
		rankSet := make(map[string]int, len(ranked))
		for i, k := range ranked {
			key := string(k)
			if _, seen := rankSet[key]; !seen {
				rankSet[key] = i
			}
		}
		for _, k := range indexed {
			if rank, ok := rankSet[string(k)]; ok {
				v := bkt.Get(k)
				if v == nil {
					continue
				}
				rows = append(rows, KV{K: k, V: v})
				if ftsRank == nil {
					ftsRank = make(map[string]int)
				}
				ftsRank[string(k)] = rank
			}
		}
	} else if q.hasIndex {
		keys, err := queryIndexKeys(tx, q.indexName, q.indexValue)
		if err != nil {
			return nil, WrapE2(op, q.bucket, nil, err)
		}
		for _, k := range keys {
			if v := bkt.Get(k); v != nil {
				rows = append(rows, KV{K: k, V: v})
			}
		}
	} else if q.hasFTS {
		ranked, err := queryFTSKeys(tx, q.ftsIndex, q.ftsQuery)
		if err != nil {
			return nil, WrapE2(op, q.bucket, nil, err)
		}
		for _, k := range ranked {
			if v := bkt.Get(k); v != nil {
				rows = append(rows, KV{K: k, V: v})
			}
		}
	} else {
		for kv := range bkt.All() {
			rows = append(rows, kv)
		}
	}
	queryOrderRows(rows, q.order, ftsRank)
	return queryPaginate(rows, q.limit, q.offset), nil
}

// queryIndexKeys runs one secondary-index prefix scan and clones the
// keys (the iterator aliases the mmap; Scan fetches values after).
func queryIndexKeys(tx *Tx, name, value []byte) ([][]byte, error) {
	seq, err := tx.SeekIndex(name, value)
	if err != nil {
		return nil, err
	}
	var out [][]byte
	for k := range seq {
		out = append(out, append([]byte(nil), k...))
	}
	return out, nil
}

// queryFTSKeys runs FTSSearchQ and maps rowids to join keys in rank
// order.
func queryFTSKeys(tx *Tx, name []byte, q FTSQuery) ([][]byte, error) {
	results, err := tx.FTSSearchQ(name, q)
	if err != nil {
		return nil, err
	}
	out := make([][]byte, 0, len(results))
	for _, r := range results {
		out = append(out, queryFTSRow(r.RowID))
	}
	return out, nil
}

// queryOrderRows applies the output order: OrderByKey sorts by key;
// source order keeps the scan order except the index+FTS intersection,
// which restores FTS rank (the only case where the candidate order is
// neither scan's own).
func queryOrderRows(rows []KV, order QueryOrder, ftsRank map[string]int) {
	if order == QueryOrderKey {
		sort.Slice(rows, func(i, j int) bool {
			return bytes.Compare(rows[i].K, rows[j].K) < 0
		})
		return
	}
	if ftsRank != nil {
		sort.SliceStable(rows, func(i, j int) bool {
			return ftsRank[string(rows[i].K)] < ftsRank[string(rows[j].K)]
		})
	}
}

// queryPaginate applies Offset/Limit post-order (same contract as
// FTSSearchQ pagination).
func queryPaginate(rows []KV, limit, offset int) []KV {
	if offset < 0 {
		offset = 0
	}
	if offset >= len(rows) {
		return nil
	}
	rows = rows[offset:]
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
	}
	return rows
}
