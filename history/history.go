package history

import (
	"errors"
	"fmt"
	"strings"
	"time"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/records"
)

var (
	// ErrNoSuchVersion fails closed for unknown record IDs, pruned
	// sequences, and AsOf timestamps older than the first version.
	ErrNoSuchVersion = errors.New("history: no such version")
	// ErrNoSuchManifest fails closed for records with no manifest entry.
	ErrNoSuchManifest = errors.New("history: no such manifest")
	// ErrManifestVersion fails closed when a manifest entry carries a
	// schema version different from the expected one.
	ErrManifestVersion = errors.New("history: manifest schema version mismatch")
	// ErrManifestCorrupt fails closed on malformed manifest rows.
	ErrManifestCorrupt = errors.New("history: corrupt manifest")
	// ErrTxNotWritable fails closed when a mutating history call runs in
	// a read tx. Typed so callers match with errors.Is.
	ErrTxNotWritable = errors.New("history: write requires a writable tx")
)

// HistoryBucketName derives the version bucket for a namespace.
func HistoryBucketName(namespace string) []byte {
	return []byte("_history_" + namespace)
}

// ExpiredBucketName derives the watermark-1 expiry-mark bucket.
func ExpiredBucketName(namespace string) []byte {
	return []byte("_history_exp_" + namespace)
}

// ManifestBucketName derives the chunk-manifest bucket.
func ManifestBucketName(namespace string) []byte {
	return []byte("_manifest_" + namespace)
}

// historyKey builds the version key: <id>/<seq fixed-width 10 digits>.
// Fixed width keeps lexicographic order == sequence order, so Latest is
// a last-cursor-step and pruning is a head cut. Record IDs are ULIDs
// (no "/" inside), so SplitN(key, "/", 2) is unambiguous.
func historyKey(id string, seq uint64) []byte {
	return []byte(fmt.Sprintf("%s/%010d", id, seq))
}

// splitHistoryKey inverts historyKey. Malformed keys fail closed.
func splitHistoryKey(key []byte) (string, uint64, error) {
	id, seqStr, found := strings.Cut(string(key), "/")
	if !found || id == "" || seqStr == "" {
		return "", 0, fmt.Errorf("%w: %q", ErrNoSuchVersion, key)
	}
	var seq uint64
	for i := 0; i < len(seqStr); i++ {
		if seqStr[i] < '0' || seqStr[i] > '9' {
			return "", 0, fmt.Errorf("%w: %q", ErrNoSuchVersion, key)
		}
		seq = seq*10 + uint64(seqStr[i]-'0')
	}
	return id, seq, nil
}

// historyBucket resolves the version bucket or fails closed when no
// history was ever appended for the namespace.
func historyBucket(tx *gneiss.Tx, namespace, op string) (*gneiss.Bucket, error) {
	bkt := tx.Bucket(HistoryBucketName(namespace))
	if bkt == nil {
		return nil, gneiss.WrapE2(op, HistoryBucketName(namespace), nil, ErrNoSuchVersion)
	}
	return bkt, nil
}

// Append stores rec as a new version for its record ID and returns the
// sequence number (1-based, monotonic per ID). Requires a write tx.
// History rows hold the marshaled record envelope, so AsOf can compare
// UpdatedAt without touching the live bucket.
func Append(tx *gneiss.Tx, namespace string, rec records.Record) (uint64, error) {
	const op = "history-append"
	if !tx.Writable() {
		return 0, gneiss.WrapE2(op, HistoryBucketName(namespace), nil, ErrTxNotWritable)
	}
	bkt, err := tx.CreateBucketIfNotExists(HistoryBucketName(namespace))
	if err != nil {
		return 0, gneiss.WrapE2(op, HistoryBucketName(namespace), nil, err)
	}
	id := rec.ID.String()
	prefix := []byte(id + "/")
	var last uint64
	c := bkt.Cursor()
	for k, _ := c.Seek(prefix); k != nil; k, _ = c.Next() {
		if len(k) <= len(prefix) || string(k[:len(prefix)]) != string(prefix) {
			break
		}
		_, seq, err := splitHistoryKey(k)
		if err != nil {
			return 0, gneiss.WrapE2(op, HistoryBucketName(namespace), append([]byte(nil), k...), err)
		}
		if seq > last {
			last = seq
		}
	}
	raw, err := records.Marshal(rec)
	if err != nil {
		return 0, gneiss.WrapE2(op, HistoryBucketName(namespace), rec.Key(), err)
	}
	seq := last + 1
	if err := bkt.Put(historyKey(id, seq), raw); err != nil {
		return 0, gneiss.WrapE2(op, HistoryBucketName(namespace), rec.Key(), err)
	}
	return seq, nil
}

// Get returns version seq of record id. Missing bucket, ID, or sequence
// fails closed with ErrNoSuchVersion. Works in a read or write tx.
func Get(tx *gneiss.Tx, namespace, id string, seq uint64) (records.Record, error) {
	const op = "history-get"
	bkt, err := historyBucket(tx, namespace, op)
	if err != nil {
		return records.Record{}, err
	}
	raw := bkt.Get(historyKey(id, seq))
	if raw == nil {
		return records.Record{}, gneiss.WrapE2(op, HistoryBucketName(namespace), []byte(id), ErrNoSuchVersion)
	}
	rec, err := records.Unmarshal(raw)
	if err != nil {
		return records.Record{}, gneiss.WrapE2(op, HistoryBucketName(namespace), []byte(id), err)
	}
	return rec, nil
}

// Latest returns the newest version of record id and its sequence.
// No versions fail closed with ErrNoSuchVersion. Works in any tx.
func Latest(tx *gneiss.Tx, namespace, id string) (records.Record, uint64, error) {
	const op = "history-latest"
	bkt, err := historyBucket(tx, namespace, op)
	if err != nil {
		return records.Record{}, 0, err
	}
	prefix := []byte(id + "/")
	var lastKey, lastVal []byte
	c := bkt.Cursor()
	for k, v := c.Seek(prefix); k != nil; k, v = c.Next() {
		if len(k) <= len(prefix) || string(k[:len(prefix)]) != string(prefix) {
			break
		}
		lastKey = append([]byte(nil), k...)
		lastVal = append([]byte(nil), v...)
	}
	if lastKey == nil {
		return records.Record{}, 0, gneiss.WrapE2(op, HistoryBucketName(namespace), []byte(id), ErrNoSuchVersion)
	}
	_, seq, err := splitHistoryKey(lastKey)
	if err != nil {
		return records.Record{}, 0, gneiss.WrapE2(op, HistoryBucketName(namespace), lastKey, err)
	}
	rec, err := records.Unmarshal(lastVal)
	if err != nil {
		return records.Record{}, 0, gneiss.WrapE2(op, HistoryBucketName(namespace), lastKey, err)
	}
	return rec, seq, nil
}

// AsOf returns the latest version of record id with UpdatedAt <= ts.
// A timestamp older than the first version fails closed with
// ErrNoSuchVersion. Works in any tx.
func AsOf(tx *gneiss.Tx, namespace, id string, ts time.Time) (records.Record, error) {
	const op = "history-asof"
	bkt, err := historyBucket(tx, namespace, op)
	if err != nil {
		return records.Record{}, err
	}
	prefix := []byte(id + "/")
	var best records.Record
	var found bool
	c := bkt.Cursor()
	for k, v := c.Seek(prefix); k != nil; k, v = c.Next() {
		if len(k) <= len(prefix) || string(k[:len(prefix)]) != string(prefix) {
			break
		}
		rec, err := records.Unmarshal(v)
		if err != nil {
			return records.Record{}, gneiss.WrapE2(op, HistoryBucketName(namespace), append([]byte(nil), k...), err)
		}
		if rec.UpdatedAt.After(ts) {
			continue
		}
		if !found || !rec.UpdatedAt.Before(best.UpdatedAt) {
			best, found = rec, true
		}
	}
	if !found {
		return records.Record{}, gneiss.WrapE2(op, HistoryBucketName(namespace), []byte(id), ErrNoSuchVersion)
	}
	return best, nil
}

// Prune drops the oldest versions of record id, keeping the newest keep
// (keep 0 drops all). Returns the number of versions removed. Requires a
// write tx.
func Prune(tx *gneiss.Tx, namespace, id string, keep uint64) (int, error) {
	const op = "history-prune"
	if !tx.Writable() {
		return 0, gneiss.WrapE2(op, HistoryBucketName(namespace), nil, ErrTxNotWritable)
	}
	bkt := tx.Bucket(HistoryBucketName(namespace))
	if bkt == nil {
		return 0, nil
	}
	prefix := []byte(id + "/")
	var keys [][]byte
	c := bkt.Cursor()
	for k, _ := c.Seek(prefix); k != nil; k, _ = c.Next() {
		if len(k) <= len(prefix) || string(k[:len(prefix)]) != string(prefix) {
			break
		}
		keys = append(keys, append([]byte(nil), k...))
	}
	drop := len(keys) - int(keep)
	if drop <= 0 {
		return 0, nil
	}
	for _, k := range keys[:drop] {
		if err := bkt.Delete(k); err != nil {
			return 0, gneiss.WrapE2(op, HistoryBucketName(namespace), k, err)
		}
	}
	return drop, nil
}
