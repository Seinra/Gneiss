package gneiss_test

// Tx.ExportJSONL pins (T2, S4/S7): DB-backed tests over real
// Tx.Bucket semantics, replacing the former records-package walker
// fakes and BucketWalker DB tests. The index definition registry is
// process-global: no t.Parallel anywhere in this file, unique record
// types per test, cleanup undefines.

import (
	"bytes"
	"errors"
	"io"
	"math"
	"path/filepath"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/index"
	"github.com/Seinra/gneiss/v2/records"
)

func openExportJSONLDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, errOpen := gneiss.Open(filepath.Join(t.TempDir(), "export.db"), 0o600, nil)
	require.NoError(t, errOpen)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// exportJSONLExtractor tolerates payloads the dump must reject
// (undecodable CBOR, non-map CBOR, empty Data) so the fail-closed
// pins can seed them through CreateRecord; the index content itself
// is irrelevant to the dump.
func exportJSONLExtractor(rec records.Record) ([]string, error) {
	fields, errDecode := records.DecodePayload(rec.Data)
	if errDecode != nil {
		return nil, nil
	}
	nameValue, isString := fields["name"].(string)
	if !isString || nameValue == "" {
		return nil, nil
	}
	return []string{nameValue}, nil
}

// defineExportJSONLIndex declares the minimal index PutRecord
// requires for the bucket (definitions are process memory; writes
// fail closed without one).
func defineExportJSONLIndex(t *testing.T, recordType string) {
	t.Helper()
	index.Define(index.Definition{
		Name:    "by_name",
		Bucket:  index.BucketForType(recordType),
		Extract: exportJSONLExtractor,
	})
	t.Cleanup(func() { index.Undefine(index.BucketForType(recordType), "by_name") })
}

func createExportJSONLRecord(t *testing.T, db *gneiss.DB, recordType string, payload []byte) records.Record {
	t.Helper()
	var created records.Record
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		var errCreate error
		created, errCreate = tx.CreateRecord(recordType, payload, nil)
		return errCreate
	}))
	return created
}

// createExportJSONLRecordAfterKey creates a record whose storage key
// sorts after afterKey. CreateRecord mints ULIDs from the wall clock
// plus crypto/rand entropy, so two records minted in the same
// millisecond can sort either way; delete-and-recreate until the
// order holds (bounded, and it fails loudly instead of flaking).
// Fail-closed dump pins need a valid record ahead of the bad one in
// key order, or a single-pass dump would never have written anything
// for the bad row to contradict.
func createExportJSONLRecordAfterKey(t *testing.T, db *gneiss.DB, recordType string, payload []byte, afterKey []byte) records.Record {
	t.Helper()
	for attempt := 0; attempt < 100; attempt++ {
		created := createExportJSONLRecord(t, db, recordType, payload)
		if string(created.Key()) > string(afterKey) {
			return created
		}
		putRecordType := recordType
		createdKey := created.Key()
		require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
			return tx.DeleteRecord([]byte(putRecordType), createdKey)
		}))
	}
	t.Fatalf("could not mint record key after %q in 100 attempts", afterKey)
	return records.Record{}
}

func runExportJSONL(t *testing.T, db *gneiss.DB, recordType string, writer io.Writer) (int, error) {
	t.Helper()
	var capturedCount int
	var capturedErr error
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		capturedCount, capturedErr = tx.ExportJSONL(writer, recordType)
		return nil
	}))
	return capturedCount, capturedErr
}

// exportJSONLExpectedLine hand-renders one expected dump line from
// the stored envelope fields: an oracle independent of the encoder
// under test, with the payload JSON supplied as a literal.
func exportJSONLExpectedLine(record records.Record, dataJSON string) string {
	return `{"key":"` + string(record.Key()) +
		`","id":"` + record.ID.String() +
		`","type":"` + record.Type +
		`","created_at":"` + record.CreatedAt.UTC().Format(time.RFC3339Nano) +
		`","updated_at":"` + record.UpdatedAt.UTC().Format(time.RFC3339Nano) +
		`","version":` + strconv.FormatUint(record.Version, 10) +
		`,"data":` + dataJSON + `}` + "\n"
}

// Seeded type with 3 records, 1 deleted: the dump carries exactly the
// 2 live records, byte-exact lines in storage-key order, and the
// deleted key is absent.
func TestTxExportJSONLExactLinesLiveOnlyInKeyOrder(t *testing.T) {
	db := openExportJSONLDB(t)
	const recordType = "gneiss.test/export-exact"
	defineExportJSONLIndex(t, recordType)

	payloadAlpha, errAlpha := records.EncodePayload(map[string]any{"count": uint64(2), "name": "alpha"})
	require.NoError(t, errAlpha)
	payloadGone, errGone := records.EncodePayload(map[string]any{"name": "gone"})
	require.NoError(t, errGone)
	payloadBeta, errBeta := records.EncodePayload(map[string]any{"name": "beta"})
	require.NoError(t, errBeta)

	first := createExportJSONLRecord(t, db, recordType, payloadAlpha)
	deleted := createExportJSONLRecord(t, db, recordType, payloadGone)
	third := createExportJSONLRecord(t, db, recordType, payloadBeta)

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.DeleteRecord([]byte(recordType), deleted.Key())
	}))

	var output bytes.Buffer
	count, errExport := runExportJSONL(t, db, recordType, &output)
	require.NoError(t, errExport)
	require.Equal(t, 2, count)
	require.NotContains(t, output.String(), deleted.ID.String(), "deleted record leaked into dump")

	survivors := []records.Record{first, third}
	sort.Slice(survivors, func(leftIndex, rightIndex int) bool {
		return string(survivors[leftIndex].Key()) < string(survivors[rightIndex].Key())
	})
	payloadByKey := map[string]string{
		string(first.Key()): `{"count":2,"name":"alpha"}`,
		string(third.Key()): `{"name":"beta"}`,
	}
	want := ""
	for _, survivor := range survivors {
		want += exportJSONLExpectedLine(survivor, payloadByKey[string(survivor.Key())])
	}
	require.Equal(t, want, output.String())
}

// An empty payload (no Data bytes) dumps as explicit JSON null rather
// than failing: absence of payload is a legitimate record shape.
func TestTxExportJSONLEmptyPayloadIsNull(t *testing.T) {
	db := openExportJSONLDB(t)
	const recordType = "gneiss.test/export-empty-payload"
	defineExportJSONLIndex(t, recordType)

	created := createExportJSONLRecord(t, db, recordType, nil)
	require.Empty(t, created.Data)

	var output bytes.Buffer
	count, errExport := runExportJSONL(t, db, recordType, &output)
	require.NoError(t, errExport)
	require.Equal(t, 1, count)
	require.Equal(t, exportJSONLExpectedLine(created, "null"), output.String())
}

// Payloads that are not JSON-representable fail closed BEFORE
// anything is written: a valid record ahead of the bad one in key
// order must not leak a single line. Seeded through CreateRecord so
// the rows are real bucket rows.
func TestTxExportJSONLNonJSONPayloadFailsClosed(t *testing.T) {
	nanPayload, errNan := records.EncodePayload(map[string]any{"reading": math.NaN()})
	require.NoError(t, errNan)

	tests := []struct {
		name       string
		payload    []byte
		recordType string
	}{
		{name: "NaN float payload", payload: nanPayload, recordType: "gneiss.test/export-nan"},
		{name: "non-map CBOR payload", payload: []byte{0x82, 0x01, 0x02}, recordType: "gneiss.test/export-nonmap"},
		{name: "undecodable payload bytes", payload: []byte{0xff, 0x01}, recordType: "gneiss.test/export-undecodable"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			db := openExportJSONLDB(t)
			defineExportJSONLIndex(t, tc.recordType)

			goodPayload, errGood := records.EncodePayload(map[string]any{"name": "good"})
			require.NoError(t, errGood)
			good := createExportJSONLRecord(t, db, tc.recordType, goodPayload)
			bad := createExportJSONLRecordAfterKey(t, db, tc.recordType, tc.payload, good.Key())
			require.Less(t, string(good.Key()), string(bad.Key()),
				"precondition: valid record must precede the bad one in key order")

			var output bytes.Buffer
			count, errExport := runExportJSONL(t, db, tc.recordType, &output)
			require.ErrorIs(t, errExport, records.ErrNonJSONPayload)
			require.Equal(t, 0, count)
			require.Empty(t, output.String(), "failed dump wrote bytes")
		})
	}
}

// CBOR byte-string field values render as base64 JSON strings
// (encoding/json semantics for []byte).
func TestTxExportJSONLByteFieldRendersBase64(t *testing.T) {
	db := openExportJSONLDB(t)
	const recordType = "gneiss.test/export-bytes"
	defineExportJSONLIndex(t, recordType)

	payload, errPayload := records.EncodePayload(map[string]any{"blob": []byte{0x01, 0x02, 0x03}})
	require.NoError(t, errPayload)
	created := createExportJSONLRecord(t, db, recordType, payload)

	var output bytes.Buffer
	count, errExport := runExportJSONL(t, db, recordType, &output)
	require.NoError(t, errExport)
	require.Equal(t, 1, count)
	require.Equal(t, exportJSONLExpectedLine(created, `{"blob":"AQID"}`), output.String())
}

// encoding/json's default HTML escaping is retained and documented:
// <, >, and & in strings render as unicode escapes, not literally.
func TestTxExportJSONLHTMLEscapingRetained(t *testing.T) {
	db := openExportJSONLDB(t)
	const recordType = "gneiss.test/export-html"
	defineExportJSONLIndex(t, recordType)

	payload, errPayload := records.EncodePayload(map[string]any{"name": "a<b>&c"})
	require.NoError(t, errPayload)
	created := createExportJSONLRecord(t, db, recordType, payload)

	var output bytes.Buffer
	count, errExport := runExportJSONL(t, db, recordType, &output)
	require.NoError(t, errExport)
	require.Equal(t, 1, count)
	require.Equal(t, exportJSONLExpectedLine(created, "{\"name\":\"a\\u003cb\\u003e\\u0026c\"}"), output.String())
}

// Unknown type: no bucket exists, so the dump reports zero lines and
// no error.
func TestTxExportJSONLUnknownTypeZeroLines(t *testing.T) {
	db := openExportJSONLDB(t)
	var output bytes.Buffer
	count, errExport := runExportJSONL(t, db, "gneiss.test/export-no-such-type", &output)
	require.NoError(t, errExport)
	require.Equal(t, 0, count)
	require.Empty(t, output.String())
}

// Existing but empty bucket (type with no records): zero lines, no error.
func TestTxExportJSONLEmptyBucketZeroLines(t *testing.T) {
	db := openExportJSONLDB(t)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, errCreate := tx.CreateBucketIfNotExists([]byte("gneiss.test/export-empty-bucket"))
		return errCreate
	}))
	var output bytes.Buffer
	count, errExport := runExportJSONL(t, db, "gneiss.test/export-empty-bucket", &output)
	require.NoError(t, errExport)
	require.Equal(t, 0, count)
	require.Empty(t, output.String())
}

// An empty recordType argument fails closed with ErrEmptyRecordType
// and writes nothing.
func TestTxExportJSONLEmptyTypeFailsClosed(t *testing.T) {
	db := openExportJSONLDB(t)
	var output bytes.Buffer
	count, errExport := runExportJSONL(t, db, "", &output)
	require.ErrorIs(t, errExport, records.ErrEmptyRecordType)
	require.Equal(t, 0, count)
	require.Empty(t, output.String())
}

// A nil writer — untyped nil interface or typed-nil *bytes.Buffer —
// fails closed with an error before any walk, never panics.
func TestTxExportJSONLNilWriterFailsClosed(t *testing.T) {
	db := openExportJSONLDB(t)
	const recordType = "gneiss.test/export-nil-writer"
	defineExportJSONLIndex(t, recordType)
	payload, errPayload := records.EncodePayload(map[string]any{"name": "seeded"})
	require.NoError(t, errPayload)
	createExportJSONLRecord(t, db, recordType, payload)

	t.Run("untyped nil writer", func(t *testing.T) {
		count, errExport := runExportJSONL(t, db, recordType, nil)
		require.Error(t, errExport)
		require.Equal(t, 0, count)
	})
	t.Run("typed nil buffer writer", func(t *testing.T) {
		var nilBuffer *bytes.Buffer
		count, errExport := runExportJSONL(t, db, recordType, nilBuffer)
		require.Error(t, errExport)
		require.Equal(t, 0, count)
	})
}

// A row stored under a key other than its record's Key() fails
// closed with ErrRecordKeyMismatch (W2) and writes nothing. Seeded
// by raw bucket Put of a marshaled record under a wrong key sorting
// after the valid record's key.
func TestTxExportJSONLKeyMismatchFailsClosed(t *testing.T) {
	db := openExportJSONLDB(t)
	const recordType = "gneiss.test/export-key-mismatch"
	defineExportJSONLIndex(t, recordType)

	goodPayload, errGood := records.EncodePayload(map[string]any{"name": "good"})
	require.NoError(t, errGood)
	good := createExportJSONLRecord(t, db, recordType, goodPayload)

	stamped := time.Date(2026, time.December, 15, 12, 0, 0, 0, time.UTC)
	entropySource := bytes.NewReader(bytes.Repeat([]byte{0x66}, 16))
	misplaced, errMint := records.NewRecordWithEntropy(recordType, goodPayload, stamped, entropySource)
	require.NoError(t, errMint)
	rawMisplaced, errMarshal := records.Marshal(misplaced)
	require.NoError(t, errMarshal)
	const wrongKey = "zz-wrong-key"
	require.Less(t, string(good.Key()), wrongKey,
		"precondition: wrong key must sort after the valid record's key")
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bucket, errCreate := tx.CreateBucketIfNotExists([]byte(recordType))
		if errCreate != nil {
			return errCreate
		}
		return bucket.Put([]byte(wrongKey), rawMisplaced)
	}))

	var output bytes.Buffer
	count, errExport := runExportJSONL(t, db, recordType, &output)
	require.ErrorIs(t, errExport, records.ErrRecordKeyMismatch)
	require.NotErrorIs(t, errExport, records.ErrRecordTypeMismatch)
	require.Equal(t, 0, count)
	require.Empty(t, output.String(), "failed dump wrote bytes")
}

// A row whose envelope decodes to a different type than requested is
// corruption (one type per bucket): fail closed with
// ErrRecordTypeMismatch and write nothing. Seeded by raw bucket Put
// of a marshaled foreign record under its own Key(), so only the
// type disagrees.
func TestTxExportJSONLTypeMismatchFailsClosed(t *testing.T) {
	db := openExportJSONLDB(t)
	const recordType = "gneiss.test/export-type-mismatch"

	payload, errPayload := records.EncodePayload(map[string]any{"name": "foreign"})
	require.NoError(t, errPayload)
	stamped := time.Date(2026, time.December, 15, 12, 0, 0, 0, time.UTC)
	entropySource := bytes.NewReader(bytes.Repeat([]byte{0x55}, 16))
	foreign, errMint := records.NewRecordWithEntropy("gneiss.test/export-foreign", payload, stamped, entropySource)
	require.NoError(t, errMint)
	rawForeign, errMarshal := records.Marshal(foreign)
	require.NoError(t, errMarshal)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bucket, errCreate := tx.CreateBucketIfNotExists([]byte(recordType))
		if errCreate != nil {
			return errCreate
		}
		return bucket.Put(foreign.Key(), rawForeign)
	}))

	var output bytes.Buffer
	count, errExport := runExportJSONL(t, db, recordType, &output)
	require.ErrorIs(t, errExport, records.ErrRecordTypeMismatch)
	require.NotErrorIs(t, errExport, records.ErrRecordKeyMismatch)
	require.Equal(t, 0, count)
	require.Empty(t, output.String(), "failed dump wrote bytes")
}

// A row that is not a record envelope at all fails closed with
// ErrMalformedEnvelope and writes nothing.
func TestTxExportJSONLCorruptRowFailsClosed(t *testing.T) {
	db := openExportJSONLDB(t)
	const recordType = "gneiss.test/export-corrupt"
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bucket, errCreate := tx.CreateBucketIfNotExists([]byte(recordType))
		if errCreate != nil {
			return errCreate
		}
		return bucket.Put([]byte("01AAAAAAAAAAAAAAAAAAAAAAAA"), []byte("not-an-envelope"))
	}))

	var output bytes.Buffer
	count, errExport := runExportJSONL(t, db, recordType, &output)
	require.ErrorIs(t, errExport, records.ErrMalformedEnvelope)
	require.Equal(t, 0, count)
	require.Empty(t, output.String(), "failed dump wrote bytes")
}

var errExportWrite = errors.New("export write failure")

type exportFailWriter struct {
	calls  int
	failOn int
	buf    bytes.Buffer
}

func (w *exportFailWriter) Write(p []byte) (int, error) {
	w.calls++
	if w.calls >= w.failOn {
		return 0, errExportWrite
	}
	return w.buf.Write(p)
}

// Documented partial-write contract (S4): lines stream one Write
// per record; a failing writer surfaces count 0 + wrapped sentinel
// with earlier lines already out.
func TestTxExportJSONLFailingWriter(t *testing.T) {
	db := openExportJSONLDB(t)
	const recordType = "gneiss.test/export-write-fail"
	defineExportJSONLIndex(t, recordType)
	for _, name := range []string{"one", "two"} {
		payload, errEncode := records.EncodePayload(map[string]any{"name": name})
		require.NoError(t, errEncode)
		createExportJSONLRecord(t, db, recordType, payload)
	}
	okWriter := &exportFailWriter{failOn: 99}
	count, errExport := runExportJSONL(t, db, recordType, okWriter)
	require.NoError(t, errExport)
	require.Equal(t, 2, count)
	require.Equal(t, 2, okWriter.calls, "streams one Write per line")

	badWriter := &exportFailWriter{failOn: 2}
	count, errExport = runExportJSONL(t, db, recordType, badWriter)
	require.ErrorIs(t, errExport, errExportWrite)
	require.Equal(t, 0, count)
	require.Contains(t, badWriter.buf.String(), "\n", "first line out before the failure: documented partial write")
}

// Nested CBOR maps (e.g. file-provenance spans) decode as
// map[any]any; ExportJSONL must normalize them to string-keyed maps
// and render them instead of failing the whole dump closed.
func TestTxExportJSONLNestedPayloadSpansRender(t *testing.T) {
	db := openExportJSONLDB(t)
	const recordType = "gneiss.test/export-nested"
	defineExportJSONLIndex(t, recordType)
	payload, errEncode := records.EncodePayload(map[string]any{
		"path": "main.go",
		"spans": []any{
			map[string]any{"name": "main", "kind": "function", "line": 1, "end_line": 9},
		},
	})
	require.NoError(t, errEncode)
	createExportJSONLRecord(t, db, recordType, payload)
	var output bytes.Buffer
	count, errExport := runExportJSONL(t, db, recordType, &output)
	require.NoError(t, errExport)
	require.Equal(t, 1, count)
	require.Contains(t, output.String(), `"spans":[{"end_line":9,"kind":"function","line":1,"name":"main"}]`, "nested spans must render as JSON objects")
}
