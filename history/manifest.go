package history

import (
	"bytes"
	"encoding/binary"
	"fmt"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/chunks"
	berrors "github.com/Seinra/gneiss/v2/errors"
	"github.com/Seinra/gneiss/v2/records"
)

// Chunk manifest (T5, S3; T4 need): the persist path for the
// record-Key -> ordered-chunk-IDs mapping, plus the rebuild/verifier over
// record buckets.
//
// Row codec: uvarint schemaVersion, uvarint count, then per chunk ID
// uvarint length + bytes. The version stamps the T2 registry
// schema_version the caller passes to RebuildManifest, so a migrate that
// bumps the registry without rebuilding fails closed in VerifyManifest
// with ErrManifestVersion instead of silently serving stale chunks.

// encodeManifest frames one manifest row.
func encodeManifest(schemaVersion uint64, chunkIDs []string) []byte {
	var buf []byte
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], schemaVersion)
	buf = append(buf, tmp[:n]...)
	n = binary.PutUvarint(tmp[:], uint64(len(chunkIDs)))
	buf = append(buf, tmp[:n]...)
	for _, id := range chunkIDs {
		n = binary.PutUvarint(tmp[:], uint64(len(id)))
		buf = append(buf, tmp[:n]...)
		buf = append(buf, id...)
	}
	return buf
}

// decodeManifest inverts encodeManifest. Malformed rows fail closed with
// ErrManifestCorrupt.
func decodeManifest(raw []byte) (uint64, []string, error) {
	ver, n := binary.Uvarint(raw)
	if n <= 0 {
		return 0, nil, fmt.Errorf("%w: version", ErrManifestCorrupt)
	}
	raw = raw[n:]
	count, n := binary.Uvarint(raw)
	if n <= 0 {
		return 0, nil, fmt.Errorf("%w: count", ErrManifestCorrupt)
	}
	raw = raw[n:]
	ids := make([]string, 0, count)
	for range count {
		ln, n := binary.Uvarint(raw)
		if n <= 0 {
			return 0, nil, fmt.Errorf("%w: id length", ErrManifestCorrupt)
		}
		raw = raw[n:]
		if uint64(len(raw)) < ln {
			return 0, nil, fmt.Errorf("%w: id bytes", ErrManifestCorrupt)
		}
		ids = append(ids, string(raw[:ln]))
		raw = raw[ln:]
	}
	if len(raw) != 0 {
		return 0, nil, fmt.Errorf("%w: trailing bytes", ErrManifestCorrupt)
	}
	return ver, ids, nil
}

// SetManifest persists the ordered chunk IDs for recordKey in namespace
// under schemaVersion. Requires a write tx. Overwriting replaces the
// row; an empty chunkIDs list persists an explicit empty entry (records
// with empty Data verify clean).
func SetManifest(tx *gneiss.Tx, namespace, recordKey string, schemaVersion uint64, chunkIDs []string) error {
	const op = "history-manifest-set"
	if !tx.Writable() {
		return gneiss.WrapE2(op, ManifestBucketName(namespace), nil, ErrTxNotWritable)
	}
	if namespace == "" || recordKey == "" {
		return gneiss.WrapE2(op, ManifestBucketName(namespace), []byte(recordKey), chunks.ErrEmptyNamespace)
	}
	bkt, err := tx.CreateBucketIfNotExists(ManifestBucketName(namespace))
	if err != nil {
		return gneiss.WrapE2(op, ManifestBucketName(namespace), []byte(recordKey), err)
	}
	return gneiss.WrapE2(op, ManifestBucketName(namespace), []byte(recordKey),
		bkt.Put([]byte(recordKey), encodeManifest(schemaVersion, chunkIDs)))
}

// GetManifest returns the schema version and ordered chunk IDs for
// recordKey. Missing entries fail closed with ErrNoSuchManifest.
// Works in any tx.
func GetManifest(tx *gneiss.Tx, namespace, recordKey string) (uint64, []string, error) {
	const op = "history-manifest-get"
	bkt := tx.Bucket(ManifestBucketName(namespace))
	if bkt == nil {
		return 0, nil, gneiss.WrapE2(op, ManifestBucketName(namespace), []byte(recordKey), ErrNoSuchManifest)
	}
	raw := bkt.Get([]byte(recordKey))
	if raw == nil {
		return 0, nil, gneiss.WrapE2(op, ManifestBucketName(namespace), []byte(recordKey), ErrNoSuchManifest)
	}
	ver, ids, err := decodeManifest(raw)
	if err != nil {
		return 0, nil, gneiss.WrapE2(op, ManifestBucketName(namespace), []byte(recordKey), err)
	}
	return ver, ids, nil
}

// DropManifest removes the manifest entry for recordKey. Missing entries
// are a no-op nil. Requires a write tx.
func DropManifest(tx *gneiss.Tx, namespace, recordKey string) error {
	const op = "history-manifest-drop"
	if !tx.Writable() {
		return gneiss.WrapE2(op, ManifestBucketName(namespace), nil, ErrTxNotWritable)
	}
	bkt := tx.Bucket(ManifestBucketName(namespace))
	if bkt == nil {
		return nil
	}
	return gneiss.WrapE2(op, ManifestBucketName(namespace), []byte(recordKey),
		bkt.Delete([]byte(recordKey)))
}

// RebuildManifest re-derives every manifest entry of namespace from the
// record bucket: for each record key it unmarshals the envelope, splits
// Data with chunkSize, and stamps schemaVersion. Chunk bytes themselves
// are untouched (they belong to the chunks package; VerifyManifest checks
// their presence). Corrupt envelopes fail closed with zero manifest
// writes committed: rows are validated before the first write
// (collect-then-mutate). Returns the number of records rebuilt. Requires
// a write tx.
func RebuildManifest(tx *gneiss.Tx, namespace string, chunkSize int, schemaVersion uint64) (int, error) {
	const op = "history-manifest-rebuild"
	if !tx.Writable() {
		return 0, gneiss.WrapE2(op, ManifestBucketName(namespace), nil, ErrTxNotWritable)
	}
	if namespace == "" {
		return 0, gneiss.WrapE2(op, ManifestBucketName(namespace), nil, chunks.ErrEmptyNamespace)
	}
	data := tx.Bucket([]byte(namespace))
	if data == nil {
		return 0, gneiss.WrapE2(op, []byte(namespace), nil, berrors.ErrBucketNotFound)
	}
	type entry struct {
		key []byte
		ids []string
	}
	var entries []entry
	if err := data.ForEach(func(k, v []byte) error {
		if bytes.Equal(v, gneiss.TombstoneValue) {
			return nil
		}
		rec, err := records.Unmarshal(v)
		if err != nil {
			return gneiss.WrapE2(op, []byte(namespace), append([]byte(nil), k...), err)
		}
		var ids []string
		for _, piece := range chunks.Split(rec.Data, chunkSize) {
			ids = append(ids, records.ChunkKey(piece))
		}
		entries = append(entries, entry{key: append([]byte(nil), k...), ids: ids})
		return nil
	}); err != nil {
		return 0, err
	}
	bkt, err := tx.CreateBucketIfNotExists(ManifestBucketName(namespace))
	if err != nil {
		return 0, gneiss.WrapE2(op, ManifestBucketName(namespace), nil, err)
	}
	for _, e := range entries {
		if err := bkt.Put(e.key, encodeManifest(schemaVersion, e.ids)); err != nil {
			return 0, gneiss.WrapE2(op, ManifestBucketName(namespace), e.key, err)
		}
	}
	return len(entries), nil
}

// VerifyManifest checks the manifest of namespace against the record
// bucket, failing closed on the first mismatch:
//
//   - every record key has a manifest entry (dataless records carry an
//     explicit empty entry from RebuildManifest/SetManifest);
//   - every entry carries schemaVersion (else ErrManifestVersion);
//   - every listed chunk ID is present in the chunk-bytes bucket (else
//     the chunks.ErrNoSuchChunk chain);
//
// Malformed rows fail with ErrManifestCorrupt. Works in any tx; writes
// nothing.
// Tombstone rule: data keys holding gneiss.TombstoneValue (watermark-1
// tombstone action) carry no manifest entry. VerifyManifest skips them
// and RebuildManifest does not re-derive entries for them.
func VerifyManifest(tx *gneiss.Tx, namespace string, schemaVersion uint64) error {
	const op = "history-manifest-verify"
	if namespace == "" {
		return gneiss.WrapE2(op, ManifestBucketName(namespace), nil, chunks.ErrEmptyNamespace)
	}
	data := tx.Bucket([]byte(namespace))
	if data == nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, berrors.ErrBucketNotFound)
	}
	manifest := tx.Bucket(ManifestBucketName(namespace))
	chunkBytes := tx.Bucket(chunks.DataBucketName(namespace))
	if err := data.ForEach(func(k, v []byte) error {
		if bytes.Equal(v, gneiss.TombstoneValue) {
			return nil
		}
		key := append([]byte(nil), k...)
		var raw []byte
		if manifest != nil {
			raw = manifest.Get(key)
		}
		if raw == nil {
			return gneiss.WrapE2(op, ManifestBucketName(namespace), key, ErrNoSuchManifest)
		}
		ver, ids, err := decodeManifest(raw)
		if err != nil {
			return gneiss.WrapE2(op, ManifestBucketName(namespace), key, err)
		}
		if ver != schemaVersion {
			return gneiss.WrapE2(op, ManifestBucketName(namespace), key,
				fmt.Errorf("%w: have %d want %d", ErrManifestVersion, ver, schemaVersion))
		}
		for _, id := range ids {
			if chunkBytes == nil || chunkBytes.Get([]byte(id)) == nil {
				return gneiss.WrapE2(op, ManifestBucketName(namespace), key,
					fmt.Errorf("%w: %s", chunks.ErrNoSuchChunk, id))
			}
		}
		return nil
	}); err != nil {
		return err
	}
	return nil
}
