package history

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/chunks"
	"github.com/Seinra/gneiss/v2/records"
)

// Watermark-2 sweep + watermark-1 hook (T5, S1-S2).
//
// Ordering (the T4 need, decided): GC runs BEFORE the record delete.
// SweepDomain invokes the ExpireHook per due key while the record is
// still present, so chunk referrer drops and history capture observe the
// final state; a hook error aborts the batch with data and sidecars
// untouched (pinned by TestT5SweepDomainHookErrorAborts and
// TestT5SweepTwoWatermarksDrop's hookSawKey).

// encodeExpiryMark frames an expiry mark: the watermark-1 deadline as
// UnixNano big-endian (8 bytes).
func encodeExpiryMark(at time.Time) []byte {
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], uint64(at.UnixNano()))
	return raw[:]
}

// decodeExpiryMark inverts encodeExpiryMark. Malformed marks fail closed.
func decodeExpiryMark(raw []byte) (time.Time, error) {
	if len(raw) != 8 {
		return time.Time{}, fmt.Errorf("%w: expiry mark", ErrManifestCorrupt)
	}
	return time.Unix(0, int64(binary.BigEndian.Uint64(raw))).UTC(), nil
}

// MarkExpired records the watermark-1 deadline for id in namespace.
// Requires a write tx. Idempotent: later marks overwrite earlier ones.
func MarkExpired(tx *gneiss.Tx, namespace, id string, at time.Time) error {
	const op = "history-mark-expired"
	if !tx.Writable() {
		return gneiss.WrapE2(op, ExpiredBucketName(namespace), nil, ErrTxNotWritable)
	}
	bkt, err := tx.CreateBucketIfNotExists(ExpiredBucketName(namespace))
	if err != nil {
		return gneiss.WrapE2(op, ExpiredBucketName(namespace), []byte(id), err)
	}
	return gneiss.WrapE2(op, ExpiredBucketName(namespace), []byte(id),
		bkt.Put([]byte(id), encodeExpiryMark(at)))
}

// ExpiredAt returns the watermark-1 deadline for id and whether a mark
// exists. Works in any tx.
func ExpiredAt(tx *gneiss.Tx, namespace, id string) (time.Time, bool, error) {
	const op = "history-expired-at"
	bkt := tx.Bucket(ExpiredBucketName(namespace))
	if bkt == nil {
		return time.Time{}, false, nil
	}
	raw := bkt.Get([]byte(id))
	if raw == nil {
		return time.Time{}, false, nil
	}
	at, err := decodeExpiryMark(raw)
	if err != nil {
		return time.Time{}, false, gneiss.WrapE2(op, ExpiredBucketName(namespace), []byte(id), err)
	}
	return at, true, nil
}

// ExpireHook builds the watermark-1 hook to wire into SweepDomain for
// namespace: for each due key it captures the final record version into
// history, drops the record's chunk referrers (via the manifest, so the
// bytes become collectable), drops the manifest entry, and marks the
// expiry. Corrupt envelopes or manifests fail closed (the batch aborts
// with the record intact); dataless keys only get the mark.
func ExpireHook(namespace string) gneiss.ExpireFunc {
	return func(tx *gneiss.Tx, bucket, key []byte, deadline time.Time) error {
		const op = "history-expire-hook"
		id := string(key)
		if raw := tx.Bucket(bucket).Get(key); raw != nil {
			rec, err := records.Unmarshal(raw)
			if err != nil {
				return gneiss.WrapE2(op, bucket, key, err)
			}
			if _, err := Append(tx, namespace, rec); err != nil {
				return err
			}
			if _, ids, err := GetManifest(tx, namespace, id); err == nil {
				if err := chunks.Drop(tx, namespace, id, ids); err != nil {
					return gneiss.WrapE2(op, bucket, key, err)
				}
				if err := DropManifest(tx, namespace, id); err != nil {
					return err
				}
			} else if !isNoSuchManifest(err) {
				return err
			}
		}
		return MarkExpired(tx, namespace, id, deadline)
	}
}

// isNoSuchManifest reports the fail-open case: records without chunked
// payloads carry no manifest entry, so expiry only marks them.
func isNoSuchManifest(err error) bool {
	return errors.Is(err, ErrNoSuchManifest)
}

// SweepExpired is watermark 2: for namespace it drops history versions
// (and the expiry mark) of every record whose mark + retention has
// elapsed, up to limit records. Returns the number of records swept.
// A record is due when mark+retention <= now: the exact ==now boundary
// sweeps (1ns before does not). Retention is the domain's
// ExpiryPolicy.HistoryRetention: pass it in (the caller owns the policy
// lookup, same as SweepDomain's caller owns the hook). limit <= 0 is a
// (0, nil) no-op. limit caps records per call; unlike SweepTTL/SweepDomain
// there is no next cursor to resume from: swept marks are deleted, so
// callers resume by calling again and the next call rescans from the
// head. Requires a write tx.
func SweepExpired(tx *gneiss.Tx, namespace string, limit int, now time.Time, retention time.Duration) (int, error) {
	const op = "history-sweep-expired"
	if !tx.Writable() {
		return 0, gneiss.WrapE2(op, ExpiredBucketName(namespace), nil, ErrTxNotWritable)
	}
	if limit <= 0 {
		return 0, nil
	}
	exp := tx.Bucket(ExpiredBucketName(namespace))
	if exp == nil {
		return 0, nil
	}
	var due [][]byte
	c := exp.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		mark, err := decodeExpiryMark(v)
		if err != nil {
			return 0, gneiss.WrapE2(op, ExpiredBucketName(namespace), append([]byte(nil), k...), err)
		}
		if mark.Add(retention).After(now) {
			continue
		}
		due = append(due, append([]byte(nil), k...))
		if len(due) >= limit {
			break
		}
	}
	hist := tx.Bucket(HistoryBucketName(namespace))
	for _, id := range due {
		if hist != nil {
			prefix := append(append([]byte(nil), id...), '/')
			var keys [][]byte
			hc := hist.Cursor()
			for k, _ := hc.Seek(prefix); k != nil; k, _ = hc.Next() {
				if len(k) <= len(prefix) || string(k[:len(prefix)]) != string(prefix) {
					break
				}
				keys = append(keys, append([]byte(nil), k...))
			}
			for _, k := range keys {
				if err := hist.Delete(k); err != nil {
					return 0, gneiss.WrapE2(op, HistoryBucketName(namespace), k, err)
				}
			}
		}
		if err := exp.Delete(id); err != nil {
			return 0, gneiss.WrapE2(op, ExpiredBucketName(namespace), id, err)
		}
	}
	return len(due), nil
}
