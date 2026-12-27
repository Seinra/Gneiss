package gneiss

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"time"

	"github.com/Seinra/gneiss/v2/records"
)

// jsonlLine is the one-line JSON wire shape: the envelope identity as
// the Record surface exposes it (storage key, ULID id, type,
// millisecond UTC timestamps in RFC 3339, schema version) plus the
// payload map embedded as raw JSON. Field order is declaration order,
// so a given record set always renders byte-identical lines.
type jsonlLine struct {
	Key       string          `json:"key"`
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	CreatedAt time.Time       `json:"created_at"`
	UpdatedAt time.Time       `json:"updated_at"`
	Version   uint64          `json:"version"`
	Data      json.RawMessage `json:"data"`
}

// ExportJSONL writes every LIVE record of recordType as one JSON line
// per record to writer, in deterministic storage-key order, and
// returns the line count. The type names its bucket
// (tx.Bucket([]byte(recordType)) — the index.BucketForType identity),
// and the walk follows Bucket.ForEach order, lexicographic by storage
// key, so the dump order is the bucket's key order with no sorting.
//
// The bucket is walked twice. Pass 1 decodes, validates, and encodes
// every row discarding the output, so any failure — malformed
// envelope, type or key mismatch, non-JSON payload — returns zero
// bytes written. Pass 2 re-walks and streams each line to writer as
// it is encoded. Memory stays O(one line): no all-records or
// all-lines materialization. A failing writer may still receive a
// partial write (standard io.Writer contract); the returned count is
// then 0 with the wrapped write error.
//
// Live rows only, by construction: the bucket holds one row per live
// record and deletion removes the row (DeleteRecord tombstones via
// row removal; history keeps the last version elsewhere), so deleted
// records are absent from the dump without any tombstone filtering
// here. A row that is not a decodable envelope fails closed with
// records.ErrMalformedEnvelope; a row decoding to another type fails
// closed with records.ErrRecordTypeMismatch; a row stored under a key
// other than its record's Key() fails closed with
// records.ErrRecordKeyMismatch. Either way the dump writes zero
// bytes.
//
// Payload policy (fail closed, never lossy): empty Data renders as
// JSON null. Non-empty Data must decode via records.DecodePayload
// (canonical CBOR of a JSON-shaped map, the payload convention) and
// marshal via encoding/json; both failure kinds — undecodable bytes
// and unmarshalable values such as NaN — fail the whole dump with
// records.ErrNonJSONPayload before anything is written. CBOR
// byte-string field values render as base64 JSON strings
// (encoding/json semantics), the one documented rendering a JSON
// line can carry.
//
// Encoding keeps encoding/json's default HTML escaping: <, >, and &
// inside strings render as \u003c, \u003e, and \u0026. That is
// deliberate and documented here, not a silent surprise.
//
// An unknown type (no bucket exists for it) dumps zero lines with no
// error: (0, nil). An empty recordType string fails closed with
// records.ErrEmptyRecordType. A nil writer, or a typed-nil writer
// such as (*bytes.Buffer)(nil), fails closed before any walk.
func (tx *Tx) ExportJSONL(writer io.Writer, recordType string) (int, error) {
	if recordType == "" {
		return 0, records.ErrEmptyRecordType
	}
	// The typed-nil guard is load-bearing: (*bytes.Buffer)(nil)
	// arrives as a non-nil io.Writer interface whose Write panics, so
	// the nil check must see through the interface (isNilWriter).
	if isNilWriter(writer) {
		return 0, errors.New("gneiss: ExportJSONL: nil writer")
	}
	dumpBucket := tx.Bucket([]byte(recordType))
	if dumpBucket == nil {
		return 0, nil
	}
	encodeRow := func(bucketKey, bucketValue []byte) ([]byte, error) {
		decodedRecord, errUnmarshal := records.Unmarshal(bucketValue)
		if errUnmarshal != nil {
			return nil, errUnmarshal
		}
		if decodedRecord.Type != recordType {
			return nil, fmt.Errorf("%w: key %q holds type %q, want %q",
				records.ErrRecordTypeMismatch, bucketKey, decodedRecord.Type, recordType)
		}
		if !bytes.Equal(bucketKey, decodedRecord.Key()) {
			return nil, fmt.Errorf("%w: key %q holds record %s, want key %q",
				records.ErrRecordKeyMismatch, bucketKey, decodedRecord.ID, decodedRecord.Key())
		}
		return marshalJSONLLine(decodedRecord)
	}
	// Pass 1: validate and encode every row, discarding output, so a
	// bad row anywhere fails the dump before a single byte is written.
	errValidate := dumpBucket.ForEach(func(bucketKey, bucketValue []byte) error {
		_, errEncode := encodeRow(bucketKey, bucketValue)
		return errEncode
	})
	if errValidate != nil {
		return 0, errValidate
	}
	// Pass 2: stream lines to the writer one at a time.
	lineCount := 0
	errWriteWalk := dumpBucket.ForEach(func(bucketKey, bucketValue []byte) error {
		encodedLine, errEncode := encodeRow(bucketKey, bucketValue)
		if errEncode != nil {
			return errEncode
		}
		if _, errWrite := writer.Write(encodedLine); errWrite != nil {
			return fmt.Errorf("gneiss: write JSONL dump: %w", errWrite)
		}
		lineCount++
		return nil
	})
	if errWriteWalk != nil {
		return 0, errWriteWalk
	}
	return lineCount, nil
}

// marshalJSONLLine renders one record as its JSONL line (newline
// included) under the fail-closed payload policy documented on
// ExportJSONL.
func marshalJSONLLine(record records.Record) ([]byte, error) {
	var payload json.RawMessage
	if len(record.Data) == 0 {
		payload = json.RawMessage("null")
	} else {
		fields, errDecode := records.DecodePayload(record.Data)
		if errDecode != nil {
			return nil, fmt.Errorf("%w: record %s: %v", records.ErrNonJSONPayload, record.ID, errDecode)
		}
		normalizedFields, errNormalize := normalizeJSONValue(fields)
		if errNormalize != nil {
			return nil, fmt.Errorf("%w: record %s: %v", records.ErrNonJSONPayload, record.ID, errNormalize)
		}
		rawPayload, errMarshal := json.Marshal(normalizedFields)
		if errMarshal != nil {
			return nil, fmt.Errorf("%w: record %s: %v", records.ErrNonJSONPayload, record.ID, errMarshal)
		}
		payload = rawPayload
	}
	line, errMarshal := json.Marshal(jsonlLine{
		Key:       string(record.Key()),
		ID:        record.ID.String(),
		Type:      record.Type,
		CreatedAt: record.CreatedAt.UTC(),
		UpdatedAt: record.UpdatedAt.UTC(),
		Version:   record.Version,
		Data:      payload,
	})
	if errMarshal != nil {
		return nil, fmt.Errorf("gneiss: marshal JSONL line for %s: %w", record.ID, errMarshal)
	}
	return append(line, '\n'), nil
}

// normalizeJSONValue converts a decoded CBOR payload tree into a
// JSON-marshalable one: nested CBOR maps decode as map[any]any,
// which encoding/json refuses, so maps are rebuilt as
// map[string]any recursively (lists element-wise). Non-string map
// keys fail closed — silently stringifying them could alias two
// distinct keys onto one JSON name.
func normalizeJSONValue(value any) (any, error) {
	switch typedValue := value.(type) {
	case map[any]any:
		normalized := make(map[string]any, len(typedValue))
		for mapKey, mapValue := range typedValue {
			textKey, isString := mapKey.(string)
			if !isString {
				return nil, fmt.Errorf("non-string CBOR map key %v", mapKey)
			}
			normalizedValue, errNormalize := normalizeJSONValue(mapValue)
			if errNormalize != nil {
				return nil, errNormalize
			}
			normalized[textKey] = normalizedValue
		}
		return normalized, nil
	case map[string]any:
		normalized := make(map[string]any, len(typedValue))
		for mapKey, mapValue := range typedValue {
			normalizedValue, errNormalize := normalizeJSONValue(mapValue)
			if errNormalize != nil {
				return nil, errNormalize
			}
			normalized[mapKey] = normalizedValue
		}
		return normalized, nil
	case []any:
		normalized := make([]any, len(typedValue))
		for indexValue, element := range typedValue {
			normalizedValue, errNormalize := normalizeJSONValue(element)
			if errNormalize != nil {
				return nil, errNormalize
			}
			normalized[indexValue] = normalizedValue
		}
		return normalized, nil
	default:
		return value, nil
	}
}

// isNilWriter reports whether writer is absent: a nil interface, or a
// typed nil such as (*bytes.Buffer)(nil) boxed into io.Writer. The
// interface-nil check alone misses typed nils, whose Write call would
// run on a nil receiver and panic, so the check goes through
// reflection over pointer-shaped dynamic values.
func isNilWriter(writer io.Writer) bool {
	if writer == nil {
		return true
	}
	reflected := reflect.ValueOf(writer)
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return reflected.IsNil()
	default:
		return false
	}
}
