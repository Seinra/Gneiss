// Native TTL/expiry (T2, S1+S3+S4).
//
// Two sidecars per data bucket <b>, both regular buckets (no format change,
// no migration; S3):
//
//	__ttl_<b>_at:    user key -> deadline UnixNano BE (8 bytes).
//	__ttl_<b>_byexp: BE deadline || 0x00 || key -> empty. Lexicographic
//	                 order is expiry order: the sweep is an ordered cursor
//	                 scan.
//
// Discipline contract (D2): shared write/read paths stay untouched —
// Bucket.Put/Delete/Get, Cursor, ForEach, All/SeekPrefix neither filter
// nor maintain sidecars. TTL keys are written via
// PutWithTTL/SetExpiry/ClearExpiry; a stale sidecar after a bare Put keeps
// its deadline (documented), and after a bare Delete it converges on the
// next sweep (missing data key prunes sidecars).
//
// Passive reads: GetLive/SeekLivePrefix filter expired keys without
// mutating. Physical deletion: explicit batched SweepTTL,
// collect-then-mutate with report-only `next`, atomic per batch (the
// normal rollback path covers a mid-sweep crash), fail-closed. No
// background sweeper in the MVP (follow-up).
package gneiss

import (
	"bytes"
	"encoding/binary"
	"iter"
	"sync"
	"time"

	berrors "github.com/Seinra/gneiss/v2/errors"
)

// TTLNow is the clock for TTL writes (PutWithTTL deadline) and passive
// reads (GetLive, SeekLivePrefix). Default time.Now; tests pin it.
// SweepTTL/SweepDomain take now explicitly so batch jobs stay
// deterministic without mutating this global.
var TTLNow func() time.Time = time.Now

// ExpiryAction selects what a two-watermark domain sweep (SweepDomain)
// does with due data keys. T5 establishes this per-domain policy
// registry: no T3 decision record existed in-repo, so the {drop |
// tombstone, history_retention} contract from the T5 spec lives here,
// next to the sidecars it governs.
type ExpiryAction string

const (
	// ExpiryDrop deletes due data keys with their sidecars (watermark 1)
	// and lets history fall to the second watermark per retention.
	ExpiryDrop ExpiryAction = "drop"
	// ExpiryTombstone replaces due data values with TombstoneValue and
	// drops the sidecars: live reads miss, but the key still occupies
	// the bucket until the application deletes it.
	ExpiryTombstone ExpiryAction = "tombstone"
)

// TombstoneValue marks an expired-but-retained data key. Live reads
// (GetLive, SeekLivePrefix) treat it as missing. Never write it as a
// plain value: it would read back as missing.
var TombstoneValue = []byte("\x00gneiss-tombstone\x00")

// ExpiryPolicy is the per-domain expiry contract: the watermark-1
// action plus how long history for expired records is retained before
// the watermark-2 sweep may drop it.
type ExpiryPolicy struct {
	Action           ExpiryAction
	HistoryRetention time.Duration
}

// expiryPolicies is the process-level policy registry (precedent:
// index.Define, RegisterExtract). Zero value = default policy.
var expiryPolicies = struct {
	mu sync.RWMutex
	by map[string]ExpiryPolicy
}{by: make(map[string]ExpiryPolicy)}

// SetExpiryPolicy installs the expiry policy for domain bucket. The zero
// policy restores the default (drop, zero retention).
func SetExpiryPolicy(bucket string, p ExpiryPolicy) {
	expiryPolicies.mu.Lock()
	defer expiryPolicies.mu.Unlock()
	if p == (ExpiryPolicy{}) {
		delete(expiryPolicies.by, bucket)
		return
	}
	expiryPolicies.by[bucket] = p
}

// ExpiryPolicyFor returns the policy for domain bucket, or the default
// (drop, zero retention) when none was installed.
func ExpiryPolicyFor(bucket string) ExpiryPolicy {
	expiryPolicies.mu.RLock()
	defer expiryPolicies.mu.RUnlock()
	if p, ok := expiryPolicies.by[bucket]; ok {
		return p
	}
	return ExpiryPolicy{Action: ExpiryDrop}
}

// ExpireFunc is the watermark-1 hook SweepDomain runs per due key BEFORE
// the record delete/tombstone (GC-before-delete ordering, the T4 need:
// referrer drops happen while the record is still present, and a hook
// error aborts the batch with data and sidecars untouched). A nil hook
// is allowed and means "no extra work".
type ExpireFunc func(tx *Tx, bucket, key []byte, deadline time.Time) error

// ttlSep separates the BE deadline from the user key in byexp keys.
const ttlSep = 0x00

func ttlAtName(bucket []byte) []byte {
	out := make([]byte, 0, len("__ttl_")+len(bucket)+len("_at"))
	out = append(out, "__ttl_"...)
	out = append(out, bucket...)
	return append(out, "_at"...)
}

func ttlByExpName(bucket []byte) []byte {
	out := make([]byte, 0, len("__ttl_")+len(bucket)+len("_byexp"))
	out = append(out, "__ttl_"...)
	out = append(out, bucket...)
	return append(out, "_byexp"...)
}

func ttlEncodeDeadline(at time.Time) []byte {
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], uint64(at.UnixNano()))
	return raw[:]
}

func ttlDecodeDeadline(raw []byte) (time.Time, error) {
	if len(raw) != 8 {
		return time.Time{}, berrors.ErrTTLCorrupt
	}
	return time.Unix(0, int64(binary.BigEndian.Uint64(raw))).UTC(), nil
}

// ttlByExpKey builds the ordering key: BE deadline || 0x00 || user key.
// The user key is copied: it must stay valid past mmap remaps held in the
// collect phase (mutate-after-iterate clones anyway).
func ttlByExpKey(deadline time.Time, userKey []byte) []byte {
	out := make([]byte, 0, 9+len(userKey))
	out = append(out, ttlEncodeDeadline(deadline)...)
	out = append(out, ttlSep)
	return append(out, userKey...)
}

// ttlSplitByExpKey inverts ttlByExpKey. Malformed keys fail closed.
func ttlSplitByExpKey(byKey []byte) (time.Time, []byte, error) {
	if len(byKey) < 9 || byKey[8] != ttlSep {
		return time.Time{}, nil, berrors.ErrTTLCorrupt
	}
	dl, err := ttlDecodeDeadline(byKey[:8])
	if err != nil {
		return time.Time{}, nil, err
	}
	return dl, append([]byte(nil), byKey[9:]...), nil
}

// ttlCheckWritable maps tx state to the shared sentinels.
func ttlCheckWritable(tx *Tx) error {
	if tx.db == nil {
		return berrors.ErrTxClosed
	}
	if !tx.writable {
		return berrors.ErrTxNotWritable
	}
	return nil
}

// ttlDataBucket resolves the data bucket or ErrBucketNotFound.
func ttlDataBucket(tx *Tx, bucket []byte) (*Bucket, error) {
	bkt := tx.Bucket(bucket)
	if bkt == nil {
		return nil, berrors.ErrBucketNotFound
	}
	return bkt, nil
}

// ttlOpenSidecars creates the sidecar buckets lazily. Writable tx required.
func ttlOpenSidecars(tx *Tx, bucket []byte) (at, byexp *Bucket, err error) {
	var errAt, errBy error
	if at, errAt = tx.CreateBucketIfNotExists(ttlAtName(bucket)); errAt != nil {
		return nil, nil, errAt
	}
	if byexp, errBy = tx.CreateBucketIfNotExists(ttlByExpName(bucket)); errBy != nil {
		return nil, nil, errBy
	}
	return at, byexp, nil
}

// ttlReadSidecars resolves sidecars without creating them; either may be
// nil when no TTL was ever written for the bucket.
func ttlReadSidecars(tx *Tx, bucket []byte) (at, byexp *Bucket) {
	return tx.Bucket(ttlAtName(bucket)), tx.Bucket(ttlByExpName(bucket))
}

// ttlDeleteEntry removes one TTL triple member-wise (missing members are
// no-ops, so orphans converge).
func ttlDeleteEntry(bkt, at, byexp *Bucket, userKey, byKey []byte) {
	_ = bkt.Delete(userKey)
	if at != nil {
		_ = at.Delete(userKey)
	}
	if byexp != nil {
		_ = byexp.Delete(byKey)
	}
}

// PutWithTTL writes value and its expiry atomically in the caller's tx:
// data Put + sidecar writes, one tx. Missing bucket fails closed with
// ErrBucketNotFound. Overwriting a TTL key replaces the old byexp entry,
// so exactly one byexp entry survives per key.
func (tx *Tx) PutWithTTL(bucket, key, val []byte, ttl time.Duration) error {
	const op = "ttl-put"
	if err := ttlCheckWritable(tx); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	bkt, err := ttlDataBucket(tx, bucket)
	if err != nil {
		return WrapE2(op, bucket, key, err)
	}
	deadline := TTLNow().Add(ttl)

	// Validate the old sidecar BEFORE the data write so a corrupt entry
	// aborts with the stored value untouched.
	var oldByKey []byte
	if at := tx.Bucket(ttlAtName(bucket)); at != nil {
		if old := at.Get(key); old != nil {
			oldDl, err := ttlDecodeDeadline(old)
			if err != nil {
				return WrapE2(op, bucket, key, err)
			}
			if !oldDl.Equal(deadline) {
				oldByKey = ttlByExpKey(oldDl, key)
			}
		}
	}

	if err := bkt.Put(key, val); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	at, byexp, err := ttlOpenSidecars(tx, bucket)
	if err != nil {
		return WrapE2(op, bucket, key, err)
	}
	if oldByKey != nil {
		if err := byexp.Delete(oldByKey); err != nil {
			return WrapE2(op, bucket, key, err)
		}
	}
	if err := at.Put(key, ttlEncodeDeadline(deadline)); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	if err := byexp.Put(ttlByExpKey(deadline, key), nil); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	return nil
}

// SetExpiry changes only the deadline of an existing data key (no value
// rewrite). The key must exist: missing bucket → ErrBucketNotFound,
// missing key → ErrTTLKeyNotFound.
func (tx *Tx) SetExpiry(bucket, key []byte, at time.Time) error {
	const op = "ttl-set-expiry"
	if err := ttlCheckWritable(tx); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	bkt, err := ttlDataBucket(tx, bucket)
	if err != nil {
		return WrapE2(op, bucket, key, err)
	}
	if bkt.Get(key) == nil {
		return WrapE2(op, bucket, key, berrors.ErrTTLKeyNotFound)
	}
	sat, byexp, err := ttlOpenSidecars(tx, bucket)
	if err != nil {
		return WrapE2(op, bucket, key, err)
	}
	if old := sat.Get(key); old != nil {
		oldDl, err := ttlDecodeDeadline(old)
		if err != nil {
			return WrapE2(op, bucket, key, err)
		}
		if !oldDl.Equal(at) {
			if err := byexp.Delete(ttlByExpKey(oldDl, key)); err != nil {
				return WrapE2(op, bucket, key, err)
			}
		}
	}
	if err := sat.Put(key, ttlEncodeDeadline(at)); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	if err := byexp.Put(ttlByExpKey(at, key), nil); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	return nil
}

// ClearExpiry removes both sidecar entries, restoring plain-key behavior.
// Missing bucket → ErrBucketNotFound; missing key → ErrTTLKeyNotFound.
// A plain key with no expiry is a no-op nil.
func (tx *Tx) ClearExpiry(bucket, key []byte) error {
	const op = "ttl-clear-expiry"
	if err := ttlCheckWritable(tx); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	bkt, err := ttlDataBucket(tx, bucket)
	if err != nil {
		return WrapE2(op, bucket, key, err)
	}
	if bkt.Get(key) == nil {
		return WrapE2(op, bucket, key, berrors.ErrTTLKeyNotFound)
	}
	at, byexp := ttlReadSidecars(tx, bucket)
	raw := []byte(nil)
	if at != nil {
		raw = at.Get(key)
	}
	if raw == nil {
		return nil
	}
	dl, err := ttlDecodeDeadline(raw)
	if err != nil {
		return WrapE2(op, bucket, key, err)
	}
	if err := at.Delete(key); err != nil {
		return WrapE2(op, bucket, key, err)
	}
	if byexp != nil {
		if err := byexp.Delete(ttlByExpKey(dl, key)); err != nil {
			return WrapE2(op, bucket, key, err)
		}
	}
	return nil
}

// ttlExpiredAt reports whether raw (nil = no expiry) is expired at now.
// Corrupt entries fail closed toward hidden: treated as expired here;
// GetExpiry/SweepTTL surface the typed error.
func ttlExpiredAt(raw []byte, now time.Time) bool {
	if raw == nil {
		return false
	}
	dl, err := ttlDecodeDeadline(raw)
	if err != nil {
		return true
	}
	return !now.Before(dl)
}

// isTombstoned reports whether v is a watermark-1 tombstone marker.
func isTombstoned(v []byte) bool {
	return bytes.Equal(v, TombstoneValue)
}

// GetLive returns the value for key, or nil when the key is missing, its
// bucket is missing, or its deadline has passed (passive filter, no
// mutation). Tombstoned keys (SweepDomain under ExpiryTombstone) also
// read nil. Slices alias the mmap: valid only during the tx, same as
// Bucket.Get. A corrupt sidecar entry hides the key (nil); use GetExpiry
// or SweepTTL to surface the corruption as an error.
func (tx *Tx) GetLive(bucket, key []byte) []byte {
	if tx.db == nil {
		return nil
	}
	bkt := tx.Bucket(bucket)
	if bkt == nil {
		return nil
	}
	v := bkt.Get(key)
	if v == nil || isTombstoned(v) {
		return nil
	}
	var raw []byte
	if at := tx.Bucket(ttlAtName(bucket)); at != nil {
		raw = at.Get(key)
	}
	if ttlExpiredAt(raw, TTLNow()) {
		return nil
	}
	return v
}

// GetExpiry returns the deadline and whether the key carries one. A key
// without TTL (or a missing key) reports (zero, false, nil); an expired
// but unswept key still reports its deadline. Missing bucket →
// ErrBucketNotFound; corrupt entry → ErrTTLCorrupt.
func (tx *Tx) GetExpiry(bucket, key []byte) (time.Time, bool, error) {
	const op = "ttl-get-expiry"
	if tx.db == nil {
		return time.Time{}, false, WrapE2(op, bucket, key, berrors.ErrTxClosed)
	}
	if _, err := ttlDataBucket(tx, bucket); err != nil {
		return time.Time{}, false, WrapE2(op, bucket, key, err)
	}
	at := tx.Bucket(ttlAtName(bucket))
	if at == nil {
		return time.Time{}, false, nil
	}
	raw := at.Get(key)
	if raw == nil {
		return time.Time{}, false, nil
	}
	dl, err := ttlDecodeDeadline(raw)
	if err != nil {
		return time.Time{}, false, WrapE2(op, bucket, key, err)
	}
	return dl, true, nil
}

// ttlDueEntry is one collected sweep candidate (cloned keys: mutation
// follows collection, never during iteration).
type ttlDueEntry struct {
	userKey  []byte
	byKey    []byte
	deadline time.Time
}

// SweepTTL deletes up to limit expired entries (deadline <= now) from the
// bucket plus their sidecar members, in byexp order. Collect-then-mutate:
// candidates are collected (and validated) before any delete, so a corrupt
// entry aborts the batch with zero deletes committed.
//
// It returns swept (processed entries, including data-less orphans that
// only prune sidecars) and next, a report-only signal: a copy of the first
// unvisited byexp key when the scan stopped at the limit, nil when the scan
// reached a not-due entry or the end (byexp order means no more due entries
// remain). next is informational only — SweepTTL takes no resume cursor, so
// callers resume by calling again (processed keys were already deleted, so
// the next call re-scans from the head). limit <= 0 is a (0, nil, nil)
// no-op. Once every due entry is swept, (data, at, byexp) counts converge to
// exactly (0, 0, 0) for an all-due bucket (R3-tail).
//
// Fail-closed: missing bucket → ErrBucketNotFound; read-only/closed tx →
// ErrTxNotWritable/ErrTxClosed; a bucket holding an append-log counter
// (appendCounterKey) is refused with ErrTTLRefused and nothing deleted;
// corrupt at-entry or at/byexp disagreement → ErrTTLCorrupt with zero
// deletes committed.
func (tx *Tx) SweepTTL(bucket []byte, limit int, now time.Time) (swept int, next []byte, err error) {
	const op = "ttl-sweep"
	if err := ttlCheckWritable(tx); err != nil {
		return 0, nil, WrapE2(op, bucket, nil, err)
	}
	bkt, err := ttlDataBucket(tx, bucket)
	if err != nil {
		return 0, nil, WrapE2(op, bucket, nil, err)
	}
	if bkt.Get(appendCounterKey) != nil {
		return 0, nil, WrapE2(op, bucket, nil, berrors.ErrTTLRefused)
	}
	if limit <= 0 {
		return 0, nil, nil
	}
	byexp := tx.Bucket(ttlByExpName(bucket))
	if byexp == nil {
		return 0, nil, nil
	}
	at := tx.Bucket(ttlAtName(bucket))

	// Collect phase: ordered scan from the head. Continuation needs no
	// input cursor: processed byexp keys are deleted in the mutate phase,
	// so the next call re-scans from the next due entry. `next` only
	// reports whether work remains (nil when done).
	c := byexp.Cursor()
	k, _ := c.First()
	var due []ttlDueEntry
	var resume []byte
	for ; k != nil; k, _ = c.Next() {
		dl, userKey, splitErr := ttlSplitByExpKey(k)
		if splitErr != nil {
			return 0, nil, WrapE2(op, bucket, nil, splitErr)
		}
		if dl.After(now) {
			// Ordered scan: everything past this key is not due either.
			break
		}
		if len(due) >= limit {
			resume = append([]byte(nil), k...)
			break
		}
		due = append(due, ttlDueEntry{
			userKey:  userKey,
			byKey:    append([]byte(nil), k...),
			deadline: dl,
		})
	}
	// Validate sidecars before mutating: any corrupt entry aborts the
	// whole batch with zero deletes committed.
	for _, e := range due {
		var raw []byte
		if at != nil {
			raw = at.Get(e.userKey)
		}
		if raw == nil {
			continue // orphan: data key already gone, prune sidecars.
		}
		dl, decErr := ttlDecodeDeadline(raw)
		if decErr != nil {
			return 0, nil, WrapE2(op, bucket, e.userKey, decErr)
		}
		if !dl.Equal(e.deadline) {
			return 0, nil, WrapE2(op, bucket, e.userKey, berrors.ErrTTLCorrupt)
		}
	}

	// Mutate phase: never while iterating (cursor-invalidation rule).
	for _, e := range due {
		ttlDeleteEntry(bkt, at, byexp, e.userKey, e.byKey)
	}
	return len(due), resume, nil
}

// SeekLivePrefix walks keys with the given prefix in lexicographic order
// minus expired keys (passive filter; expired-but-unswept keys stay stored
// until SweepTTL). Empty prefix yields all live keys. A fresh cursor backs
// each iteration; do not mutate the bucket during iteration. Slices alias
// the mmap: valid only during the tx. Missing bucket → ErrBucketNotFound.
// Corrupt sidecar entries are skipped (treated as expired).
func (tx *Tx) SeekLivePrefix(bucket, prefix []byte) (iter.Seq[KV], error) {
	const op = "ttl-seek-live"
	if tx.db == nil {
		return nil, WrapE2(op, bucket, prefix, berrors.ErrTxClosed)
	}
	bkt, err := ttlDataBucket(tx, bucket)
	if err != nil {
		return nil, WrapE2(op, bucket, prefix, err)
	}
	at := tx.Bucket(ttlAtName(bucket))
	return func(yield func(KV) bool) {
		cursor := bkt.Cursor()
		for k, v := cursor.Seek(prefix); k != nil; k, v = cursor.Next() {
			if !bytes.HasPrefix(k, prefix) {
				return
			}
			if isTombstoned(v) {
				continue
			}
			if at != nil && ttlExpiredAt(at.Get(k), TTLNow()) {
				continue
			}
			if !yield(KV{K: k, V: v}) {
				return
			}
		}
	}, nil
}

// SweepDomain is the two-watermark domain sweep, watermark 1: it deletes
// (or tombstones, per ExpiryPolicyFor) up to limit entries whose deadline
// has passed, in byexp order, with the same collect-then-mutate, atomic
// batch, and fail-closed contract as SweepTTL. The difference is the
// onExpire hook: it runs per due key BEFORE the record delete/tombstone
// (GC-before-delete, the T4 need — chunk referrer drops and history
// capture happen while the record is still present), and a hook error
// aborts the batch with zero deletes committed. A nil hook means no
// extra work. Watermark 2 (history past retention) is the history
// package's SweepExpired: this function only records nothing itself, it
// just applies the domain action; the hook owns the history capture.
//
// Tombstone action: the data value becomes TombstoneValue and both
// sidecar entries are removed, so a later sweep never revisits the key
// and live reads miss it. Tombstoned keys still occupy the bucket until
// the application deletes them.
//
// limit <= 0 is a (0, nil, nil) no-op. next mirrors SweepTTL: the first
// unvisited byexp key when the scan stopped at the limit, nil when done.
func (tx *Tx) SweepDomain(bucket []byte, limit int, now time.Time, onExpire ExpireFunc) (swept int, next []byte, err error) {
	const op = "ttl-sweep-domain"
	if err := ttlCheckWritable(tx); err != nil {
		return 0, nil, WrapE2(op, bucket, nil, err)
	}
	bkt, err := ttlDataBucket(tx, bucket)
	if err != nil {
		return 0, nil, WrapE2(op, bucket, nil, err)
	}
	if bkt.Get(appendCounterKey) != nil {
		return 0, nil, WrapE2(op, bucket, nil, berrors.ErrTTLRefused)
	}
	if limit <= 0 {
		return 0, nil, nil
	}
	byexp := tx.Bucket(ttlByExpName(bucket))
	if byexp == nil {
		return 0, nil, nil
	}
	at := tx.Bucket(ttlAtName(bucket))

	c := byexp.Cursor()
	k, _ := c.First()
	var due []ttlDueEntry
	var resume []byte
	for ; k != nil; k, _ = c.Next() {
		dl, userKey, splitErr := ttlSplitByExpKey(k)
		if splitErr != nil {
			return 0, nil, WrapE2(op, bucket, nil, splitErr)
		}
		if dl.After(now) {
			break
		}
		if len(due) >= limit {
			resume = append([]byte(nil), k...)
			break
		}
		due = append(due, ttlDueEntry{
			userKey:  userKey,
			byKey:    append([]byte(nil), k...),
			deadline: dl,
		})
	}
	for _, e := range due {
		var raw []byte
		if at != nil {
			raw = at.Get(e.userKey)
		}
		if raw == nil {
			continue
		}
		dl, decErr := ttlDecodeDeadline(raw)
		if decErr != nil {
			return 0, nil, WrapE2(op, bucket, e.userKey, decErr)
		}
		if !dl.Equal(e.deadline) {
			return 0, nil, WrapE2(op, bucket, e.userKey, berrors.ErrTTLCorrupt)
		}
	}

	// Hook phase, still before any mutation: GC-before-delete. A hook
	// error aborts with zero deletes committed.
	if onExpire != nil {
		for _, e := range due {
			if err := onExpire(tx, bucket, e.userKey, e.deadline); err != nil {
				return 0, nil, WrapE2(op, bucket, e.userKey, err)
			}
		}
	}

	action := ExpiryPolicyFor(string(bucket)).Action
	if action == "" {
		action = ExpiryDrop
	}
	for _, e := range due {
		if action == ExpiryTombstone {
			if bkt.Get(e.userKey) == nil {
				ttlDeleteEntry(bkt, at, byexp, e.userKey, e.byKey)
				continue
			}
			if err := bkt.Put(e.userKey, TombstoneValue); err != nil {
				return 0, nil, WrapE2(op, bucket, e.userKey, err)
			}
			if at != nil {
				if err := at.Delete(e.userKey); err != nil {
					return 0, nil, WrapE2(op, bucket, e.userKey, err)
				}
			}
			if err := byexp.Delete(e.byKey); err != nil {
				return 0, nil, WrapE2(op, bucket, e.userKey, err)
			}
			continue
		}
		ttlDeleteEntry(bkt, at, byexp, e.userKey, e.byKey)
	}
	return len(due), resume, nil
}

// SweepDomain opens its own Update: batched domain sweep with the
// watermark-1 hook. Do NOT call inside another Update/View.
func (db *DB) SweepDomain(bucket []byte, limit int, now time.Time, onExpire ExpireFunc) (int, []byte, error) {
	var swept int
	var next []byte
	err := db.Update(func(tx *Tx) error {
		var err error
		swept, next, err = tx.SweepDomain(bucket, limit, now, onExpire)
		return err
	})
	if err != nil {
		return 0, nil, err
	}
	return swept, next, nil
}

// DB wrappers open their own tx: do NOT call them inside another
// Update/View (same no-nesting rule as the CAS, FTS, and seam helpers).
// DB.GetLive returns a copy (the View tx closes before return); Tx.GetLive
// aliases the mmap instead.

// PutWithTTL opens its own Update: data + expiry atomically.
func (db *DB) PutWithTTL(bucket, key, val []byte, ttl time.Duration) error {
	return db.Update(func(tx *Tx) error {
		return tx.PutWithTTL(bucket, key, val, ttl)
	})
}

// SetExpiry opens its own Update: deadline-only change.
func (db *DB) SetExpiry(bucket, key []byte, at time.Time) error {
	return db.Update(func(tx *Tx) error {
		return tx.SetExpiry(bucket, key, at)
	})
}

// ClearExpiry opens its own Update: both sidecar entries removed.
func (db *DB) ClearExpiry(bucket, key []byte) error {
	return db.Update(func(tx *Tx) error {
		return tx.ClearExpiry(bucket, key)
	})
}

// GetLive opens its own View and returns a copy of the live value (nil
// when missing or expired).
func (db *DB) GetLive(bucket, key []byte) []byte {
	var out []byte
	_ = db.View(func(tx *Tx) error {
		out = append([]byte(nil), tx.GetLive(bucket, key)...)
		return nil
	})
	return out
}

// GetExpiry opens its own View: deadline + presence.
func (db *DB) GetExpiry(bucket, key []byte) (time.Time, bool, error) {
	var at time.Time
	var ok bool
	err := db.View(func(tx *Tx) error {
		var err error
		at, ok, err = tx.GetExpiry(bucket, key)
		return err
	})
	if err != nil {
		return time.Time{}, false, err
	}
	return at, ok, nil
}

// SweepTTL opens its own Update: batched explicit sweep.
func (db *DB) SweepTTL(bucket []byte, limit int, now time.Time) (int, []byte, error) {
	var swept int
	var next []byte
	err := db.Update(func(tx *Tx) error {
		var err error
		swept, next, err = tx.SweepTTL(bucket, limit, now)
		return err
	})
	if err != nil {
		return 0, nil, err
	}
	return swept, next, nil
}

// VerifyTTL checks the expiry triple-consistency of bucket without writing
// anything, for tests and health-checks (precedent VerifyAppendChain).
// It reports the first mismatch as a WrapE2 "ttl-verify" error naming the
// bucket and the offending key (sentinel ErrTxClosed / ErrBucketNotFound /
// ErrTTLCorrupt), and nil when the bucket is clean:
//
//   - every at-entry decodes (8-byte deadline), names an existing data key,
//     and has its matching byexp row (deadline || 0x00 || key);
//   - every byexp row splits, has a matching at-entry with the same
//     deadline, and names an existing data key (no orphan sidecars for
//     missing data keys, e.g. after a bare Delete);
//
// A bucket without sidecars (plain keys only) verifies clean. Corrupt or
// orphaned sidecars fail closed; the next SweepTTL converges bare-Delete
// orphans. Works in a read or write tx; the DB wrapper opens its own
// View (never nests inside another Update/View).
func (tx *Tx) VerifyTTL(bucket []byte) error {
	const op = "ttl-verify"
	if tx.db == nil {
		return WrapE2(op, bucket, nil, berrors.ErrTxClosed)
	}
	bkt := tx.Bucket(bucket)
	if bkt == nil {
		return WrapE2(op, bucket, nil, berrors.ErrBucketNotFound)
	}
	at := tx.Bucket(ttlAtName(bucket))
	byexp := tx.Bucket(ttlByExpName(bucket))
	if at == nil && byexp == nil {
		return nil
	}
	if at != nil {
		if err := at.ForEach(func(k, v []byte) error {
			dl, err := ttlDecodeDeadline(v)
			if err != nil {
				return WrapE2(op, bucket, cloneBytes(k), err)
			}
			if bkt.Get(k) == nil {
				return WrapE2(op, bucket, cloneBytes(k), berrors.ErrTTLCorrupt)
			}
			if byexp == nil || byexp.Get(ttlByExpKey(dl, k)) == nil {
				return WrapE2(op, bucket, cloneBytes(k), berrors.ErrTTLCorrupt)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	if byexp != nil {
		if err := byexp.ForEach(func(k, _ []byte) error {
			dl, userKey, err := ttlSplitByExpKey(k)
			if err != nil {
				return WrapE2(op, bucket, cloneBytes(k), err)
			}
			key := cloneBytes(userKey)
			var raw []byte
			if at != nil {
				raw = at.Get(userKey)
			}
			if raw == nil {
				return WrapE2(op, bucket, key, berrors.ErrTTLCorrupt)
			}
			stored, err := ttlDecodeDeadline(raw)
			if err != nil {
				return WrapE2(op, bucket, key, err)
			}
			if !stored.Equal(dl) {
				return WrapE2(op, bucket, key, berrors.ErrTTLCorrupt)
			}
			if bkt.Get(userKey) == nil {
				return WrapE2(op, bucket, key, berrors.ErrTTLCorrupt)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// VerifyTTL opens its own View: read-only triple-consistency check.
func (db *DB) VerifyTTL(bucket []byte) error {
	return db.View(func(tx *Tx) error {
		return tx.VerifyTTL(bucket)
	})
}
