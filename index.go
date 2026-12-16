// Native secondary index (T3, S2+S3+S4).
//
// FTS-shaped, app-maintained: the engine never touches the write path.
// Bare Bucket.Put/Delete neither read nor maintain indexes; the
// application writes data + index in the SAME tx via PutIndexed /
// DeleteIndexed (atomicity precedent PutAndIndex, e2.go:515).
//
// Per index <name>, three regular buckets (no format change, no
// migration; S3):
//
//	_idx_<name>_entry: uvarint(len(v)) || v || 0x00 || datakey -> empty.
//	                   Uniqueness via the datakey suffix; lexicographic
//	                   grouping by value (encoding precedents
//	                   ftsEncodePostings uvarint pairs, fts.go, and BE
//	                   sequence keys, append.go).
//	_idx_<name>_bykey: data-key -> uvarint-framed sorted extracted values
//	                   (needed to prune on overwrite/delete; precedent
//	                   _fts_<name>_docs, fts.go).
//	_idx_<name>_cfg:   "bucket" (source bucket) + "version" (opaque
//	                   version key; precedent tokenizer-version
//	                   fail-closed gate, fts.go:506
//	                   ftsCheckTokenizerVersion — mismatch is a reindex
//	                   error, never silent wrong answers).
//
// MVP: string/bytes values only; no multi-type ordering, no composition
// (follow-ups). No background work, no combined PutIndexedWithTTL helper
// (follow-ups): same-tx composition already covers atomic TTL+index
// writes via one Update.
package gneiss

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"iter"
	"sort"
	"sync"

	berrors "github.com/Seinra/gneiss/v2/errors"
	recidx "github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/records"
)

// idxSep separates the framed value from the data key in entry keys.
const idxSep = 0x00

// idxPrefix/idxCfgSuffix frame index bucket names; idxFindIndexes scans
// them to resolve which indexes source a data bucket.
var (
	idxPrefix    = []byte("_idx_")
	idxCfgSuffix = []byte("_cfg")
)

// Configuration keys inside the _idx_<name>_cfg bucket.
var (
	idxCfgBucketKey  = []byte("bucket")
	idxCfgVersionKey = []byte("version")
)

// IndexOpts carries the opaque pipeline version stored in _cfg at
// creation. Re-creating the index with a different source bucket or
// version fails closed with ErrIdxNeedsReindex.
type IndexOpts struct {
	VersionKey string
}

// ExtractFunc derives index values from one data record. It must be
// deterministic: the same (key, val) must yield the same values, or
// overwrite-prune and reindex diverge.
type ExtractFunc func(key, val []byte) ([]string, error)

var (
	idxExtractMu  sync.RWMutex
	idxExtractors = make(map[string]ExtractFunc)
)

// RegisterExtract registers (or, with fn == nil, unregisters) the
// extractor for index name. PutIndexed/ReindexIndex without a registered
// extractor fail closed with ErrIdxNoExtractor and write nothing.
func RegisterExtract(name []byte, fn ExtractFunc) {
	idxExtractMu.Lock()
	defer idxExtractMu.Unlock()
	if fn == nil {
		delete(idxExtractors, string(name))
		return
	}
	idxExtractors[string(name)] = fn
}

func idxLookupExtractor(name []byte) (ExtractFunc, bool) {
	idxExtractMu.RLock()
	defer idxExtractMu.RUnlock()
	fn, ok := idxExtractors[string(name)]
	return fn, ok
}

// idxBucketNames derives the three index buckets and validates the name.
func idxBucketNames(name []byte) (entry, bykey, cfg []byte, err error) {
	if len(name) == 0 {
		return nil, nil, nil, berrors.ErrBucketNameRequired
	}
	entry = append(append([]byte("_idx_"), name...), []byte("_entry")...)
	bykey = append(append([]byte("_idx_"), name...), []byte("_bykey")...)
	cfg = append(append([]byte("_idx_"), name...), []byte("_cfg")...)
	if len(entry) > MaxKeySize || len(bykey) > MaxKeySize || len(cfg) > MaxKeySize {
		return nil, nil, nil, berrors.ErrKeyTooLarge
	}
	return entry, bykey, cfg, nil
}

// idxCreateBuckets reserves the three index buckets (idempotent).
func idxCreateBuckets(tx *Tx, name []byte) (entry, bykey, cfg *Bucket, err error) {
	en, bn, cn, err := idxBucketNames(name)
	if err != nil {
		return nil, nil, nil, err
	}
	if entry, err = tx.CreateBucketIfNotExists(en); err != nil {
		return nil, nil, nil, err
	}
	if bykey, err = tx.CreateBucketIfNotExists(bn); err != nil {
		return nil, nil, nil, err
	}
	if cfg, err = tx.CreateBucketIfNotExists(cn); err != nil {
		return nil, nil, nil, err
	}
	return entry, bykey, cfg, nil
}

// idxOpenBuckets opens the three index buckets or ErrBucketNotFound when
// the index does not exist (fail-closed: call CreateIndex first).
func idxOpenBuckets(tx *Tx, name []byte) (entry, bykey, cfg *Bucket, err error) {
	en, bn, cn, err := idxBucketNames(name)
	if err != nil {
		return nil, nil, nil, err
	}
	entry = tx.Bucket(en)
	bykey = tx.Bucket(bn)
	cfg = tx.Bucket(cn)
	if entry == nil || bykey == nil || cfg == nil {
		return nil, nil, nil, berrors.ErrBucketNotFound
	}
	return entry, bykey, cfg, nil
}

// idxFindIndexes resolves the indexes sourcing bucket by scanning the
// _idx_*_cfg buckets and comparing their stored source. Partial indexes
// (cfg without entry/bykey, only reachable by hand-deleting buckets) are
// skipped: index buckets must not be deleted individually.
func idxFindIndexes(tx *Tx, bucket []byte) ([][]byte, error) {
	var cfgNames [][]byte
	if err := tx.ForEach(func(name []byte, _ *Bucket) error {
		if len(name) > len(idxPrefix)+len(idxCfgSuffix) &&
			bytes.HasPrefix(name, idxPrefix) &&
			bytes.HasSuffix(name, idxCfgSuffix) {
			inner := name[len(idxPrefix) : len(name)-len(idxCfgSuffix)]
			cfgNames = append(cfgNames, cloneBytes(inner))
		}
		return nil
	}); err != nil {
		return nil, err
	}
	var out [][]byte
	for _, n := range cfgNames {
		_, _, cfg, err := idxOpenBuckets(tx, n)
		if err != nil {
			continue
		}
		if bytes.Equal(cfg.Get(idxCfgBucketKey), bucket) {
			out = append(out, n)
		}
	}
	return out, nil
}

// idxNormalizeValues sorts + dedupes extractor output so bykey encoding
// is deterministic and re-put is idempotent.
func idxNormalizeValues(vals []string) []string {
	if len(vals) == 0 {
		return nil
	}
	sorted := append([]string(nil), vals...)
	sort.Strings(sorted)
	out := sorted[:1]
	for _, v := range sorted[1:] {
		if v != out[len(out)-1] {
			out = append(out, v)
		}
	}
	return out
}

// idxEncodeValues frames sorted values as uvarint(len) || bytes each.
// Empty input encodes to nil (absent and empty decode identically: no
// old entries to prune).
func idxEncodeValues(vals []string) []byte {
	var out []byte
	var tmp [binary.MaxVarintLen64]byte
	for _, v := range vals {
		n := binary.PutUvarint(tmp[:], uint64(len(v)))
		out = append(out, tmp[:n]...)
		out = append(out, v...)
	}
	return out
}

// idxDecodeValues inverts idxEncodeValues; malformed bytes fail closed
// with ErrIdxCorrupt.
func idxDecodeValues(raw []byte) ([]string, error) {
	var out []string
	for len(raw) > 0 {
		n, m := binary.Uvarint(raw)
		if m <= 0 {
			return nil, berrors.ErrIdxCorrupt
		}
		raw = raw[m:]
		if uint64(len(raw)) < n {
			return nil, berrors.ErrIdxCorrupt
		}
		out = append(out, string(raw[:n]))
		raw = raw[n:]
	}
	return out, nil
}

// idxEntryKey builds the ordering key: uvarint(len(v)) || v || 0x00 ||
// datakey. Framings are prefix-free across distinct values (uvarints are
// self-delimiting), so an exact-value prefix scan matches exactly one
// value's entries.
func idxEntryKey(value, datakey []byte) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], uint64(len(value)))
	out := make([]byte, 0, n+len(value)+1+len(datakey))
	out = append(out, tmp[:n]...)
	out = append(out, value...)
	out = append(out, idxSep)
	return append(out, datakey...)
}

// idxEntryPrefix is the exact-match scan prefix for value.
func idxEntryPrefix(value []byte) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], uint64(len(value)))
	out := make([]byte, 0, n+len(value))
	out = append(out, tmp[:n]...)
	return append(out, value...)
}

// idxSplitEntryKey strips prefix + separator, yielding the data key
// (mmap alias, valid only during the tx). Malformed keys fail closed.
func idxSplitEntryKey(key, prefix []byte) ([]byte, error) {
	if len(key) < len(prefix)+1 || !bytes.HasPrefix(key, prefix) || key[len(prefix)] != idxSep {
		return nil, berrors.ErrIdxCorrupt
	}
	return key[len(prefix)+1:], nil
}

// CreateIndex reserves the three buckets for index name over source
// bucket and stores source + opts.VersionKey in _cfg. Idempotent when
// called with identical opts; a different source bucket or version key
// fails closed with ErrIdxNeedsReindex and changes nothing. Requires a
// write tx.
func (tx *Tx) CreateIndex(name, bucket []byte, opts IndexOpts) error {
	const op = "idx-create"
	if err := ttlCheckWritable(tx); err != nil {
		return WrapE2(op, bucket, name, err)
	}
	if _, _, _, err := idxBucketNames(name); err != nil {
		return WrapE2(op, bucket, name, err)
	}
	_, _, cfgName, _ := idxBucketNames(name)
	if cfg := tx.Bucket(cfgName); cfg != nil {
		if storedSrc := cfg.Get(idxCfgBucketKey); storedSrc != nil {
			if storedVer := cfg.Get(idxCfgVersionKey); storedVer != nil {
				if bytes.Equal(storedSrc, bucket) && string(storedVer) == opts.VersionKey {
					if _, _, _, err := idxCreateBuckets(tx, name); err != nil {
						return WrapE2(op, bucket, name, err)
					}
					return nil
				}
				return WrapE2(op, bucket, name, berrors.ErrIdxNeedsReindex)
			}
		}
	}
	_, _, cfg, err := idxCreateBuckets(tx, name)
	if err != nil {
		return WrapE2(op, bucket, name, err)
	}
	if err := cfg.Put(idxCfgBucketKey, append([]byte(nil), bucket...)); err != nil {
		return WrapE2(op, bucket, name, err)
	}
	if err := cfg.Put(idxCfgVersionKey, []byte(opts.VersionKey)); err != nil {
		return WrapE2(op, bucket, name, err)
	}
	return nil
}

// idxWrite is one index's validated put plan: prune oldVals entries,
// write newVals entries, store newVals in bykey. Planning validates
// everything (index presence, extractor, bykey codecs) before any
// mutation so rejections leave stored data + index buckets unchanged.
type idxWrite struct {
	entry, bykey *Bucket
	oldVals      []string
	newVals      []string
}

func idxPlanWrites(tx *Tx, bucket, key, val []byte) ([]idxWrite, error) {
	names, err := idxFindIndexes(tx, bucket)
	if err != nil {
		return nil, err
	}
	if len(names) == 0 {
		return nil, berrors.ErrBucketNotFound
	}
	writes := make([]idxWrite, 0, len(names))
	for _, n := range names {
		fn, ok := idxLookupExtractor(n)
		if !ok {
			return nil, berrors.ErrIdxNoExtractor
		}
		entry, bykey, _, err := idxOpenBuckets(tx, n)
		if err != nil {
			return nil, err
		}
		var oldVals []string
		if raw := bykey.Get(key); raw != nil {
			oldVals, err = idxDecodeValues(raw)
			if err != nil {
				return nil, err
			}
		}
		newVals, err := fn(key, val)
		if err != nil {
			return nil, err
		}
		writes = append(writes, idxWrite{
			entry:   entry,
			bykey:   bykey,
			oldVals: oldVals,
			newVals: idxNormalizeValues(newVals),
		})
	}
	return writes, nil
}

func idxApplyPut(w idxWrite, datakey []byte) error {
	for _, v := range w.oldVals {
		if err := w.entry.Delete(idxEntryKey([]byte(v), datakey)); err != nil {
			return err
		}
	}
	for _, v := range w.newVals {
		if err := w.entry.Put(idxEntryKey([]byte(v), datakey), nil); err != nil {
			return err
		}
	}
	if len(w.newVals) == 0 {
		return w.bykey.Delete(datakey)
	}
	return w.bykey.Put(datakey, idxEncodeValues(w.newVals))
}

// PutIndexed writes the data record and maintains every index sourcing
// bucket in the SAME tx (bare Put + per-key prune + new entries;
// targeted O(old values), never a full-term scan). Overwriting a key
// prunes its stale entries first, so exactly one entry per live value
// survives. The plan phase validates before any write: missing index,
// missing extractor, corrupt bykey, or extractor error aborts with the
// stored data untouched. Requires a write tx.
func (tx *Tx) PutIndexed(bucket, key, val []byte) error {
	const op = "idx-put"
	if err := ttlCheckWritable(tx); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	bkt, err := ttlDataBucket(tx, bucket)
	if err != nil {
		return WrapE2(op, bucket, key, err)
	}
	writes, err := idxPlanWrites(tx, bucket, key, val)
	if err != nil {
		return WrapE2(op, bucket, key, err)
	}
	if err := bkt.Put(key, val); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	for _, w := range writes {
		if err := idxApplyPut(w, key); err != nil {
			return WrapE2(op, bucket, key, err)
		}
	}
	return nil
}

// DeleteIndexed deletes the data record and prunes its index entries in
// the SAME tx. Idempotent: deleting a missing key (or a key with no
// index rows) is nil. No extractor needed: old values come from bykey.
// A corrupt bykey aborts with the data row untouched. Requires a write
// tx.
func (tx *Tx) DeleteIndexed(bucket, key []byte) error {
	const op = "idx-delete"
	if err := ttlCheckWritable(tx); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	bkt, err := ttlDataBucket(tx, bucket)
	if err != nil {
		return WrapE2(op, bucket, key, err)
	}
	names, err := idxFindIndexes(tx, bucket)
	if err != nil {
		return WrapE2(op, bucket, key, err)
	}
	if len(names) == 0 {
		return WrapE2(op, bucket, key, berrors.ErrBucketNotFound)
	}
	type prune struct {
		entry, bykey *Bucket
		oldVals      []string
	}
	prunes := make([]prune, 0, len(names))
	for _, n := range names {
		entry, bykey, _, err := idxOpenBuckets(tx, n)
		if err != nil {
			return WrapE2(op, bucket, key, err)
		}
		var oldVals []string
		if raw := bykey.Get(key); raw != nil {
			oldVals, err = idxDecodeValues(raw)
			if err != nil {
				return WrapE2(op, bucket, key, err)
			}
		}
		prunes = append(prunes, prune{entry: entry, bykey: bykey, oldVals: oldVals})
	}
	if err := bkt.Delete(key); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	for _, p := range prunes {
		for _, v := range p.oldVals {
			if err := p.entry.Delete(idxEntryKey([]byte(v), key)); err != nil {
				return WrapE2(op, bucket, key, err)
			}
		}
		if err := p.bykey.Delete(key); err != nil {
			return WrapE2(op, bucket, key, err)
		}
	}
	return nil
}

// SeekIndex returns the data keys carrying value in index name, in
// lexicographic order (prefix scan over the entry bucket; exact match =
// encoded-value prefix). A fresh cursor backs each iteration; do not
// mutate the bucket during iteration. Slices alias the mmap: valid only
// during the tx. Missing index → ErrBucketNotFound. Works in read or
// write tx.
func (tx *Tx) SeekIndex(name, value []byte) (iter.Seq[[]byte], error) {
	const op = "idx-seek"
	if tx.db == nil {
		return nil, WrapE2(op, name, value, berrors.ErrTxClosed)
	}
	entry, _, _, err := idxOpenBuckets(tx, name)
	if err != nil {
		return nil, WrapE2(op, name, value, err)
	}
	prefix := idxEntryPrefix(value)
	return func(yield func([]byte) bool) {
		cursor := entry.Cursor()
		for k, _ := cursor.Seek(prefix); k != nil; k, _ = cursor.Next() {
			if !bytes.HasPrefix(k, prefix) {
				return
			}
			dk, serr := idxSplitEntryKey(k, prefix)
			if serr != nil {
				continue // defensive: engine-written keys are well-formed
			}
			if !yield(dk) {
				return
			}
		}
	}, nil
}

// ReindexIndexClear empties the entry + bykey buckets of index name
// (collect-then-delete, precedent ftsClearBucket) and resets nothing
// else: data and _cfg (source + version) are preserved, so the caller
// re-adds rows with PutIndexed. Missing index → ErrBucketNotFound.
// Requires a write tx.
func (tx *Tx) ReindexIndexClear(name []byte) error {
	const op = "idx-reindex-clear"
	if err := ttlCheckWritable(tx); err != nil {
		return WrapE2(op, name, nil, err)
	}
	entry, bykey, _, err := idxOpenBuckets(tx, name)
	if err != nil {
		return WrapE2(op, name, nil, err)
	}
	if err := ftsClearBucket(entry); err != nil {
		return WrapE2(op, name, nil, err)
	}
	if err := ftsClearBucket(bykey); err != nil {
		return WrapE2(op, name, nil, err)
	}
	return nil
}

// ReindexIndex rebuilds index name from its source data bucket in one
// tx: clear entry+bykey, then re-extract every record with the
// registered extractor. Validation (index presence, extractor, data
// bucket, per-record extraction) precedes mutation: missing extractor
// or extractor error aborts with stored data + index unchanged. Only
// the targeted index is rebuilt; sibling indexes sourcing the same
// bucket are untouched. Requires a write tx.
func (tx *Tx) ReindexIndex(name []byte) error {
	const op = "idx-reindex"
	if err := ttlCheckWritable(tx); err != nil {
		return WrapE2(op, name, nil, err)
	}
	entry, bykey, cfg, err := idxOpenBuckets(tx, name)
	if err != nil {
		return WrapE2(op, name, nil, err)
	}
	fn, ok := idxLookupExtractor(name)
	if !ok {
		return WrapE2(op, name, nil, berrors.ErrIdxNoExtractor)
	}
	bkt, err := ttlDataBucket(tx, cfg.Get(idxCfgBucketKey))
	if err != nil {
		return WrapE2(op, name, nil, err)
	}
	type row struct {
		key  []byte
		vals []string
	}
	var rows []row
	if err := bkt.ForEach(func(k, v []byte) error {
		vals, err := fn(k, v)
		if err != nil {
			return err
		}
		rows = append(rows, row{key: cloneBytes(k), vals: idxNormalizeValues(vals)})
		return nil
	}); err != nil {
		return WrapE2(op, name, nil, err)
	}
	if err := ftsClearBucket(entry); err != nil {
		return WrapE2(op, name, nil, err)
	}
	if err := ftsClearBucket(bykey); err != nil {
		return WrapE2(op, name, nil, err)
	}
	for _, r := range rows {
		for _, v := range r.vals {
			if err := entry.Put(idxEntryKey([]byte(v), r.key), nil); err != nil {
				return WrapE2(op, name, nil, err)
			}
		}
		if len(r.vals) > 0 {
			if err := bykey.Put(r.key, idxEncodeValues(r.vals)); err != nil {
				return WrapE2(op, name, nil, err)
			}
		}
	}
	return nil
}

// idxEqualValueSets reports whether two normalized value lists match
// exactly (same length, same order; extractor output is normalized before
// comparison).
func idxEqualValueSets(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// idxValueContains reports whether vals holds v. Value lists are short;
// a linear scan keeps the verifier dependency-free.
func idxValueContains(vals []string, v string) bool {
	for _, s := range vals {
		if s == v {
			return true
		}
	}
	return false
}

// VerifyIndex checks the entry/bykey/data consistency of index name
// without writing anything, for tests and health-checks (precedent
// VerifyAppendChain). It reports the first mismatch as a WrapE2
// "idx-verify" error naming the index and the offending key (sentinel
// ErrTxClosed / ErrBucketNotFound / ErrIdxNoExtractor / ErrIdxCorrupt),
// and nil when the index is clean:
//
//   - every data key carries a bykey row exactly when its extractor output
//     is non-empty, and the stored values equal the normalized extractor
//     output (no bykey/data skew, e.g. after a bare Put);
//   - every bykey row decodes and names an existing data key;
//   - every entry row decodes, names an existing data key, and its value
//     is backed by that key's bykey row (no orphan entries), and every
//     bykey value has its entry row.
//
// Missing indexes fail closed with ErrBucketNotFound; a missing extractor
// fails closed with ErrIdxNoExtractor (without it the bykey rows cannot be
// checked); an extractor error for a stored record is reported wrapped
// with that record's key. Works in a read or write tx; the DB wrapper
// opens its own View (never nests inside another Update/View).
func (tx *Tx) VerifyIndex(name []byte) error {
	const op = "idx-verify"
	if tx.db == nil {
		return WrapE2(op, name, nil, berrors.ErrTxClosed)
	}
	entry, bykey, cfg, err := idxOpenBuckets(tx, name)
	if err != nil {
		return WrapE2(op, name, nil, err)
	}
	src := cfg.Get(idxCfgBucketKey)
	if len(src) == 0 {
		return WrapE2(op, name, nil, berrors.ErrIdxCorrupt)
	}
	bkt := tx.Bucket(src)
	if bkt == nil {
		return WrapE2(op, name, nil, berrors.ErrBucketNotFound)
	}
	fn, ok := idxLookupExtractor(name)
	if !ok {
		return WrapE2(op, name, nil, berrors.ErrIdxNoExtractor)
	}
	if err := bkt.ForEach(func(k, v []byte) error {
		vals, err := fn(k, v)
		if err != nil {
			return WrapE2(op, name, cloneBytes(k), err)
		}
		want := idxNormalizeValues(vals)
		raw := bykey.Get(k)
		if len(want) == 0 {
			if raw != nil {
				return WrapE2(op, name, cloneBytes(k), berrors.ErrIdxCorrupt)
			}
			return nil
		}
		if raw == nil {
			return WrapE2(op, name, cloneBytes(k), berrors.ErrIdxCorrupt)
		}
		got, err := idxDecodeValues(raw)
		if err != nil {
			return WrapE2(op, name, cloneBytes(k), err)
		}
		if !idxEqualValueSets(got, want) {
			return WrapE2(op, name, cloneBytes(k), berrors.ErrIdxCorrupt)
		}
		for _, val := range want {
			if entry.Get(idxEntryKey([]byte(val), k)) == nil {
				return WrapE2(op, name, cloneBytes(k), berrors.ErrIdxCorrupt)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := bykey.ForEach(func(k, raw []byte) error {
		if _, err := idxDecodeValues(raw); err != nil {
			return WrapE2(op, name, cloneBytes(k), err)
		}
		if bkt.Get(k) == nil {
			return WrapE2(op, name, cloneBytes(k), berrors.ErrIdxCorrupt)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := entry.ForEach(func(k, _ []byte) error {
		n, m := binary.Uvarint(k)
		if m <= 0 {
			return WrapE2(op, name, cloneBytes(k), berrors.ErrIdxCorrupt)
		}
		tail := k[m:]
		if uint64(len(tail)) <= n {
			return WrapE2(op, name, cloneBytes(k), berrors.ErrIdxCorrupt)
		}
		val := string(tail[:n])
		rest := tail[n:]
		if len(rest) < 2 || rest[0] != idxSep {
			return WrapE2(op, name, cloneBytes(k), berrors.ErrIdxCorrupt)
		}
		dk := cloneBytes(rest[1:])
		if bkt.Get(dk) == nil {
			return WrapE2(op, name, dk, berrors.ErrIdxCorrupt)
		}
		raw := bykey.Get(dk)
		if raw == nil {
			return WrapE2(op, name, dk, berrors.ErrIdxCorrupt)
		}
		vals, err := idxDecodeValues(raw)
		if err != nil {
			return WrapE2(op, name, dk, err)
		}
		if !idxValueContains(vals, val) {
			return WrapE2(op, name, dk, berrors.ErrIdxCorrupt)
		}
		return nil
	}); err != nil {
		return err
	}
	return nil
}

// VerifyIndex opens its own View: read-only entry/bykey/data check.
func (db *DB) VerifyIndex(name []byte) error {
	return db.View(func(tx *Tx) error {
		return tx.VerifyIndex(name)
	})
}

// ---------------------------------------------------------------------------
// Declarative record indexes (T3, S1-S3).
//
// Typed records (records.Record) live in the bucket naming their Type
// (index.BucketForType, identity mapping — one Type per bucket, so
// per-bucket schema versions stay sound). PutRecord/CreateRecord write
// the records.Marshal envelope plus every declared index entry plus the
// records.Registry schema snapshot in the SAME tx (atomicity precedent
// PutIndexed/DeleteIndexed above); DeleteRecord prunes entries via the
// stored bykey rows without needing the extractor. Bare Bucket.Put/Delete
// neither read nor maintain record indexes. Definitions are process-global
// (index.Define, same precedent as RegisterExtract) and must be
// re-declared after every restart.
//
// Record storage key: rec.Key() (ULID string bytes). Schema snapshot:
// records.SchemaBucketName bucket, key recSchemaSnapshotKey, encoded with
// records.MarshalSchemaVersions (T2 handoff need 1).
// ---------------------------------------------------------------------------

// recSchemaSnapshotKey is the single key holding the whole schema-version
// snapshot inside records.SchemaBucketName.
var recSchemaSnapshotKey = []byte("snapshot")

// recIdxPlan is one index's validated put plan: entry rows to prune and
// to add, plus the bykey row to store. Planning validates everything
// before any mutation so rejections leave stored data + index + schema
// bytes untouched (precedent: idxWrite/idxPlanWrites).
type recIdxPlan struct {
	def     recidx.Definition
	oldVals []string
	newVals []string
	remove  []string
	add     []string
}

// recIdxRootName is the index root as engine bytes.
func recIdxRootName() []byte {
	return []byte(recidx.RootBucket)
}

// recIdxOpen navigates the nested index path root/bucket/name read-only;
// any absent level yields nil (miss, not an error).
func recIdxOpen(tx *Tx, bucket, name []byte) (values, bykey *Bucket) {
	root := tx.Bucket(recIdxRootName())
	if root == nil {
		return nil, nil
	}
	bkt := root.Bucket(bucket)
	if bkt == nil {
		return nil, nil
	}
	idx := bkt.Bucket(name)
	if idx == nil {
		return nil, nil
	}
	return idx.Bucket([]byte(recidx.ValuesSegment)), idx.Bucket([]byte(recidx.ByKeySegment))
}

// recIdxEnsure navigates or creates the nested index path
// root/bucket/name/{v,bykey}. Requires a write tx.
func recIdxEnsure(tx *Tx, bucket, name []byte) (values, bykey *Bucket, err error) {
	root, err := tx.CreateBucketIfNotExists(recIdxRootName())
	if err != nil {
		return nil, nil, err
	}
	bkt, err := root.CreateBucketIfNotExists(bucket)
	if err != nil {
		return nil, nil, err
	}
	idx, err := bkt.CreateBucketIfNotExists(name)
	if err != nil {
		return nil, nil, err
	}
	if values, err = idx.CreateBucketIfNotExists([]byte(recidx.ValuesSegment)); err != nil {
		return nil, nil, err
	}
	if bykey, err = idx.CreateBucketIfNotExists([]byte(recidx.ByKeySegment)); err != nil {
		return nil, nil, err
	}
	return values, bykey, nil
}

// recIdxOldVals resolves what is currently indexed for key: the bykey
// row when present (source of truth — survives extractor changes), else
// the extractor output of the stored envelope (legacy/hand-put rows).
// Corrupt bytes fail closed with the stored data untouched.
func recIdxOldVals(def recidx.Definition, bykey *Bucket, key, oldRaw []byte) ([]string, error) {
	if bykey != nil {
		if raw := bykey.Get(key); raw != nil {
			return recidx.DecodeValues(raw)
		}
	}
	if oldRaw == nil {
		return nil, nil
	}
	oldRec, err := records.Unmarshal(oldRaw)
	if err != nil {
		return nil, err
	}
	vals, err := def.Extract(oldRec)
	if err != nil {
		return nil, err
	}
	return recidx.NormalizeValues(vals), nil
}

// recIdxCheckUnique fails closed with ErrIndexConflict when any new value
// bucket already carries a different record id. Same-record re-put is
// idempotent, never a conflict. Read-only: runs before any mutation.
func recIdxCheckUnique(values *Bucket, plan recIdxPlan, key []byte) error {
	if !plan.def.Unique || values == nil {
		return nil
	}
	for _, v := range plan.newVals {
		if v == "" {
			continue
		}
		vb := values.Bucket([]byte(v))
		if vb == nil {
			continue
		}
		conflict := false
		if err := vb.ForEach(func(k, _ []byte) error {
			if !bytes.Equal(k, key) {
				conflict = true
			}
			return nil
		}); err != nil {
			return err
		}
		if conflict {
			return fmt.Errorf("%w: value %q", recidx.ErrIndexConflict, v)
		}
	}
	return nil
}

// recIdxApplyPut writes one index's planned rows: prune removals (dropping
// emptied value buckets so no litter accumulates), add additions, store
// the bykey row (delete when the record indexes nothing).
func recIdxApplyPut(values, bykey *Bucket, plan recIdxPlan, key []byte) error {
	for _, v := range plan.remove {
		if v == "" {
			continue
		}
		vb := values.Bucket([]byte(v))
		if vb == nil {
			continue
		}
		if err := vb.Delete(key); err != nil {
			return err
		}
		if k, _ := vb.Cursor().First(); k == nil {
			if err := values.DeleteBucket([]byte(v)); err != nil {
				return err
			}
		}
	}
	for _, v := range plan.add {
		vb, err := values.CreateBucketIfNotExists([]byte(v))
		if err != nil {
			return err
		}
		if err := vb.Put(key, nil); err != nil {
			return err
		}
	}
	if len(plan.newVals) == 0 {
		return bykey.Delete(key)
	}
	return bykey.Put(key, recidx.EncodeValues(plan.newVals))
}

// recIdxPlanPut validates one record write against every declared index:
// old/new values, set diff, value sizes. Unique occupancy is checked here
// too, before the first mutation.
func recIdxPlanPut(tx *Tx, rec records.Record, key []byte, defs []recidx.Definition, oldRaw []byte) ([]recIdxPlan, error) {
	valuesByDef := make([]*Bucket, len(defs))
	bykeyByDef := make([]*Bucket, len(defs))
	plans := make([]recIdxPlan, 0, len(defs))
	for i, def := range defs {
		values, bykey := recIdxOpen(tx, []byte(def.Bucket), []byte(def.Name))
		oldVals, err := recIdxOldVals(def, bykey, key, oldRaw)
		if err != nil {
			return nil, err
		}
		newVals, err := def.Extract(rec)
		if err != nil {
			return nil, err
		}
		newVals = recidx.NormalizeValues(newVals)
		for _, v := range newVals {
			if len(v) > MaxKeySize {
				return nil, fmt.Errorf("%w: index value of %d bytes", berrors.ErrKeyTooLarge, len(v))
			}
		}
		remove, add := recidx.DiffValues(oldVals, newVals)
		plans = append(plans, recIdxPlan{
			def:     def,
			oldVals: oldVals,
			newVals: newVals,
			remove:  remove,
			add:     add,
		})
		valuesByDef[i], bykeyByDef[i] = values, bykey
	}
	for i, plan := range plans {
		if err := recIdxCheckUnique(valuesByDef[i], plan, key); err != nil {
			return nil, err
		}
	}
	return plans, nil
}

// CreateRecord mints a record via records.NewRecord (T2 handoff need 3:
// NewRecord call sites are the first prod callers of Marshal) and writes
// it with PutRecord in the same tx. Empty types fail closed with
// records.ErrEmptyRecordType and write nothing.
func (tx *Tx) CreateRecord(recordType string, payload []byte, reg *records.Registry) (records.Record, error) {
	const op = "ridx-create"
	rec, err := records.NewRecord(recordType, payload)
	if err != nil {
		return records.Record{}, WrapE2(op, []byte(recordType), nil, err)
	}
	if err := tx.PutRecord(rec, reg); err != nil {
		return records.Record{}, err
	}
	return rec, nil
}

// PutRecord writes rec (records.Marshal envelope) under rec.Key() in the
// bucket naming rec.Type, maintains every index declared for that bucket,
// and persists reg.Export() via records.MarshalSchemaVersions in the SAME
// tx. No live Definition for the bucket fails closed with
// index.ErrNoSuchIndex and writes nothing; a unique-index value already
// carried by another record fails closed with index.ErrIndexConflict and
// likewise writes nothing (validated before the first mutation).
// Requires a write tx.
func (tx *Tx) PutRecord(rec records.Record, reg *records.Registry) error {
	const op = "ridx-put"
	if err := ttlCheckWritable(tx); err != nil {
		return WrapE2(op, nil, nil, err)
	}
	if rec.Type == "" {
		return WrapE2(op, nil, nil, records.ErrEmptyRecordType)
	}
	bucket := []byte(recidx.BucketForType(rec.Type))
	key := rec.Key()
	// Marshal first: the envelope codec failing aborts before anything is
	// read or written.
	raw, err := records.Marshal(rec)
	if err != nil {
		return WrapE2(op, bucket, key, err)
	}
	defs := recidx.Definitions(string(bucket))
	if len(defs) == 0 {
		// Declare first, fail closed. The reserved root can never hold
		// definitions (Define panics), so writes there land here too.
		return WrapE2(op, bucket, key, recidx.ErrNoSuchIndex)
	}
	var oldRaw []byte
	if bkt := tx.Bucket(bucket); bkt != nil {
		oldRaw = bkt.Get(key)
	}
	plans, err := recIdxPlanPut(tx, rec, key, defs, oldRaw)
	if err != nil {
		return WrapE2(op, bucket, key, err)
	}
	dataBkt, err := tx.CreateBucketIfNotExists(bucket)
	if err != nil {
		return WrapE2(op, bucket, key, err)
	}
	if err := dataBkt.Put(key, raw); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	for _, plan := range plans {
		values, bykey, err := recIdxEnsure(tx, []byte(plan.def.Bucket), []byte(plan.def.Name))
		if err != nil {
			return WrapE2(op, bucket, key, err)
		}
		if err := recIdxApplyPut(values, bykey, plan, key); err != nil {
			return WrapE2(op, bucket, key, err)
		}
	}
	if err := tx.PersistRecordSchema(reg); err != nil {
		return err
	}
	return nil
}

// GetRecord decodes the record stored under key in bucket. Missing
// buckets and missing keys fail closed with index.ErrRecordNotFound;
// malformed envelopes fail closed with records.ErrMalformedEnvelope.
// Works in a read or write tx.
func (tx *Tx) GetRecord(bucket, key []byte) (records.Record, error) {
	const op = "ridx-get"
	if tx.db == nil {
		return records.Record{}, WrapE2(op, bucket, key, berrors.ErrTxClosed)
	}
	bkt := tx.Bucket(bucket)
	if bkt == nil {
		return records.Record{}, WrapE2(op, bucket, key, recidx.ErrRecordNotFound)
	}
	raw := bkt.Get(key)
	if raw == nil {
		return records.Record{}, WrapE2(op, bucket, key, recidx.ErrRecordNotFound)
	}
	rec, err := records.Unmarshal(raw)
	if err != nil {
		return records.Record{}, WrapE2(op, bucket, key, err)
	}
	return rec, nil
}

// DeleteRecord deletes the record under key in bucket and prunes its
// index entries in the SAME tx. Idempotent: deleting a missing key is
// nil and writes nothing. A corrupt bykey row fails closed with the
// record row untouched. Requires a write tx.
func (tx *Tx) DeleteRecord(bucket, key []byte) error {
	const op = "ridx-delete"
	if err := ttlCheckWritable(tx); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	defs := recidx.Definitions(string(bucket))
	if len(defs) == 0 {
		return WrapE2(op, bucket, key, recidx.ErrNoSuchIndex)
	}
	bkt := tx.Bucket(bucket)
	var oldRaw []byte
	if bkt != nil {
		oldRaw = bkt.Get(key)
	}
	if oldRaw == nil {
		return nil // idempotent: missing keys are nil and write nothing
	}
	type prune struct {
		values, bykey *Bucket
		oldVals       []string
	}
	prunes := make([]prune, 0, len(defs))
	for _, def := range defs {
		values, bykey := recIdxOpen(tx, []byte(def.Bucket), []byte(def.Name))
		oldVals, err := recIdxOldVals(def, bykey, key, oldRaw)
		if err != nil {
			// Corrupt bykey aborts with the record row untouched.
			return WrapE2(op, bucket, key, err)
		}
		prunes = append(prunes, prune{values: values, bykey: bykey, oldVals: oldVals})
	}
	// Prune index rows first so every abort below leaves the record row
	// intact; the data delete lands last in the same tx.
	for _, p := range prunes {
		for _, v := range p.oldVals {
			if v == "" {
				continue
			}
			if p.values == nil {
				continue
			}
			vb := p.values.Bucket([]byte(v))
			if vb == nil {
				continue
			}
			if err := vb.Delete(key); err != nil {
				return WrapE2(op, bucket, key, err)
			}
			if k, _ := vb.Cursor().First(); k == nil {
				if err := p.values.DeleteBucket([]byte(v)); err != nil {
					return WrapE2(op, bucket, key, err)
				}
			}
		}
		if p.bykey != nil {
			if err := p.bykey.Delete(key); err != nil {
				return WrapE2(op, bucket, key, err)
			}
		}
	}
	if err := bkt.Delete(key); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	return nil
}

// SeekRecordIndex returns the record keys carrying value in index name
// over bucket, in lexicographic (ULID time) order. Unknown indexes fail
// closed with index.ErrNoSuchIndex; unknown values yield an empty
// sequence. Slices alias the mmap: valid only during the tx. Works in a
// read or write tx.
func (tx *Tx) SeekRecordIndex(bucket, name, value []byte) (iter.Seq[[]byte], error) {
	const op = "ridx-seek"
	if tx.db == nil {
		return nil, WrapE2(op, bucket, name, berrors.ErrTxClosed)
	}
	if _, ok := recidx.Lookup(string(bucket), string(name)); !ok {
		return nil, WrapE2(op, bucket, name, recidx.ErrNoSuchIndex)
	}
	values, _ := recIdxOpen(tx, bucket, name)
	if values == nil {
		return func(yield func([]byte) bool) {}, nil
	}
	vb := values.Bucket(value)
	if vb == nil {
		return func(yield func([]byte) bool) {}, nil
	}
	return func(yield func([]byte) bool) {
		cursor := vb.Cursor()
		for k, _ := cursor.First(); k != nil; k, _ = cursor.Next() {
			if !yield(k) {
				return
			}
		}
	}, nil
}

// PersistRecordSchema writes reg.Export() encoded with
// records.MarshalSchemaVersions into records.SchemaBucketName in this tx.
// A nil registry is a no-op. Requires a write tx.
func (tx *Tx) PersistRecordSchema(reg *records.Registry) error {
	const op = "ridx-schema-save"
	if reg == nil {
		return nil
	}
	if err := ttlCheckWritable(tx); err != nil {
		return WrapE2(op, nil, nil, err)
	}
	snap, err := records.MarshalSchemaVersions(reg.Export())
	if err != nil {
		return WrapE2(op, nil, nil, err)
	}
	bkt, err := tx.CreateBucketIfNotExists([]byte(records.SchemaBucketName))
	if err != nil {
		return WrapE2(op, nil, nil, err)
	}
	if err := bkt.Put(recSchemaSnapshotKey, snap); err != nil {
		return WrapE2(op, nil, nil, err)
	}
	return nil
}

// LoadRecordSchemaVersions reads the persisted schema snapshot back
// (records.UnmarshalSchemaVersions). Absent bucket or key yields an empty
// map and nil error (fresh database). Works in a read or write tx.
func (tx *Tx) LoadRecordSchemaVersions() (map[string]uint64, error) {
	const op = "ridx-schema-load"
	if tx.db == nil {
		return nil, WrapE2(op, nil, nil, berrors.ErrTxClosed)
	}
	bkt := tx.Bucket([]byte(records.SchemaBucketName))
	if bkt == nil {
		return map[string]uint64{}, nil
	}
	raw := bkt.Get(recSchemaSnapshotKey)
	if raw == nil {
		return map[string]uint64{}, nil
	}
	snap, err := records.UnmarshalSchemaVersions(raw)
	if err != nil {
		return nil, WrapE2(op, nil, nil, err)
	}
	return snap, nil
}

// LoadRecordSchemaVersions opens its own View: read-only schema-snapshot
// load (precedent: DB.VerifyIndex). Callers invoke it at open (T2
// handoff need 1: UnmarshalSchemaVersions on open); db.go owns the open
// path and is outside the T3 surfaces, so no automatic hook ships here.
func (db *DB) LoadRecordSchemaVersions() (map[string]uint64, error) {
	var snap map[string]uint64
	if err := db.View(func(tx *Tx) error {
		var err error
		snap, err = tx.LoadRecordSchemaVersions()
		return err
	}); err != nil {
		return nil, err
	}
	return snap, nil
}
