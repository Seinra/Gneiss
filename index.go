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
	"iter"
	"sort"
	"sync"

	berrors "github.com/Seinra/gneiss/v2/errors"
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
