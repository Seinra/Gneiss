package records

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/oklog/ulid"
)

// fixedRecordSeed returns a deterministic record body for tests: fixed ULID,
// fixed millisecond timestamps, fixed version. Tests pin byte-level behavior,
// so wall-clock time and crypto entropy stay out of every assertion.
func fixedRecordSeed(payload []byte) Record {
	fixedTime := time.Date(2026, time.December, 15, 12, 0, 0, 0, time.UTC)
	entropySource := bytes.NewReader(bytes.Repeat([]byte{0x42}, 16))
	fixedID := ulid.MustNew(ulid.Timestamp(fixedTime), entropySource)
	return Record{
		ID:        fixedID,
		Type:      "gneiss.test/record",
		CreatedAt: fixedTime,
		UpdatedAt: fixedTime,
		Version:   InitialRecordVersion,
		Data:      payload,
	}
}

// reversedFields builds the same logical map with reversed insertion order.
// Map iteration order is randomized by the runtime, so insertion order alone
// never proves determinism; the canonical encoder must sort regardless.
func reversedFields(pairs [][2]string) (forward map[string]any, reverse map[string]any) {
	forward = make(map[string]any, len(pairs))
	reverse = make(map[string]any, len(pairs))
	for _, pair := range pairs {
		forward[pair[0]] = pair[1]
	}
	for idx := len(pairs) - 1; idx >= 0; idx-- {
		reverse[pairs[idx][0]] = pairs[idx][1]
	}
	return forward, reverse
}

func TestRecordEnvelopeDeterministic(t *testing.T) {
	t.Parallel()
	pairs := [][2]string{
		{"zeta", "last"},
		{"alpha", "first"},
		{"mid-key with unicode ñ", "välüe"},
		{"numeric-ish", "42"},
	}
	forward, reverse := reversedFields(pairs)

	forwardRaw, errForward := EncodePayload(forward)
	if errForward != nil {
		t.Fatalf("EncodePayload(forward) error = %v", errForward)
	}
	reverseRaw, errReverse := EncodePayload(reverse)
	if errReverse != nil {
		t.Fatalf("EncodePayload(reverse) error = %v", errReverse)
	}
	if !bytes.Equal(forwardRaw, reverseRaw) {
		t.Fatalf("payload bytes differ by insertion order: %x vs %x", forwardRaw, reverseRaw)
	}

	first := fixedRecordSeed(forwardRaw)
	second := fixedRecordSeed(reverseRaw)
	firstRaw, errFirst := Marshal(first)
	if errFirst != nil {
		t.Fatalf("Marshal(first) error = %v", errFirst)
	}
	secondRaw, errSecond := Marshal(second)
	if errSecond != nil {
		t.Fatalf("Marshal(second) error = %v", errSecond)
	}
	if !bytes.Equal(firstRaw, secondRaw) {
		t.Fatalf("envelope bytes differ by insertion order: %x vs %x", firstRaw, secondRaw)
	}

	againRaw, errAgain := Marshal(first)
	if errAgain != nil {
		t.Fatalf("Marshal(first) second call error = %v", errAgain)
	}
	if !bytes.Equal(firstRaw, againRaw) {
		t.Fatalf("repeated Marshal differs: %x vs %x", firstRaw, againRaw)
	}
}

func TestRecordRoundTrip(t *testing.T) {
	t.Parallel()
	bigPayload, errBig := EncodePayload(map[string]any{
		"blob": string(bytes.Repeat([]byte("abcdefgh"), 10000)), // 80KB: crosses multi-byte length prefixes
	})
	if errBig != nil {
		t.Fatalf("EncodePayload(big) error = %v", errBig)
	}
	smallPayload, errSmall := EncodePayload(map[string]any{"hello": "world"})
	if errSmall != nil {
		t.Fatalf("EncodePayload(small) error = %v", errSmall)
	}

	tests := []struct {
		name    string
		payload []byte
	}{
		{name: "empty payload", payload: nil},
		{name: "small payload", payload: smallPayload},
		{name: "large payload crossing length prefix", payload: bigPayload},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want := fixedRecordSeed(tc.payload)

			raw, errMarshal := Marshal(want)
			if errMarshal != nil {
				t.Fatalf("Marshal error = %v", errMarshal)
			}
			if len(raw) == 0 {
				t.Fatal("Marshal returned empty bytes")
			}

			// File-stable bytes: what lands on disk must decode back.
			// TempDir keeps the real HOME/registry untouched (floor Ban #24).
			roundPath := filepath.Join(t.TempDir(), "record.cbor")
			if errWrite := os.WriteFile(roundPath, raw, 0o600); errWrite != nil {
				t.Fatalf("WriteFile error = %v", errWrite)
			}
			fromDisk, errRead := os.ReadFile(roundPath)
			if errRead != nil {
				t.Fatalf("ReadFile error = %v", errRead)
			}

			got, errUnmarshal := Unmarshal(fromDisk)
			if errUnmarshal != nil {
				t.Fatalf("Unmarshal error = %v", errUnmarshal)
			}
			if got.ID != want.ID {
				t.Fatalf("ID mismatch: got %s want %s", got.ID, want.ID)
			}
			if got.Type != want.Type || got.Version != want.Version {
				t.Fatalf("header mismatch: got %+v want %+v", got, want)
			}
			if !got.CreatedAt.Equal(want.CreatedAt) || !got.UpdatedAt.Equal(want.UpdatedAt) {
				t.Fatalf("timestamp mismatch: got %v/%v want %v/%v",
					got.CreatedAt, got.UpdatedAt, want.CreatedAt, want.UpdatedAt)
			}
			if !bytes.Equal(got.Data, want.Data) {
				t.Fatalf("payload mismatch: got %x want %x", got.Data, want.Data)
			}

			// Canonical stability: decode + re-encode is a fixed point.
			if len(got.Data) > 0 {
				decoded, errDecode := DecodePayload(got.Data)
				if errDecode != nil {
					t.Fatalf("DecodePayload error = %v", errDecode)
				}
				if len(decoded) == 0 {
					t.Fatal("DecodePayload returned empty map for non-empty payload")
				}
				recoded, errRecode := EncodePayload(decoded)
				if errRecode != nil {
					t.Fatalf("EncodePayload(recode) error = %v", errRecode)
				}
				if !bytes.Equal(recoded, got.Data) {
					t.Fatalf("payload not canonical fixed point: %x vs %x", recoded, got.Data)
				}
			}
		})
	}
}

func TestRecordUnmarshalRejectsFraming(t *testing.T) {
	t.Parallel()
	want := fixedRecordSeed(nil)
	raw, errMarshal := Marshal(want)
	if errMarshal != nil {
		t.Fatalf("Marshal error = %v", errMarshal)
	}

	tests := []struct {
		name    string
		input   []byte
		wantErr error
	}{
		{name: "empty input", input: nil, wantErr: ErrMalformedEnvelope},
		{name: "truncated input", input: raw[:len(raw)/2], wantErr: ErrMalformedEnvelope},
		{name: "trailing bytes after envelope", input: append(append([]byte(nil), raw...), 0x00), wantErr: ErrMalformedEnvelope},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, errDecode := Unmarshal(tc.input); !errors.Is(errDecode, tc.wantErr) {
				t.Fatalf("Unmarshal error = %v, want errors.Is %v", errDecode, tc.wantErr)
			}
		})
	}
}

// failEntropy always fails reads: the constructor must fail closed instead
// of minting a record with weak randomness.
type failEntropy struct{}

func (failEntropy) Read(_ []byte) (int, error) { return 0, errors.New("records: entropy unavailable") }

func TestNewRecordValidation(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, time.December, 15, 12, 0, 0, 0, time.UTC)
	goodEntropy := bytes.NewReader(bytes.Repeat([]byte{0x11}, 64))

	record, errMade := NewRecordWithEntropy("orders/v1", []byte{0x01}, now, goodEntropy)
	if errMade != nil {
		t.Fatalf("NewRecordWithEntropy error = %v", errMade)
	}
	if record.Version != InitialRecordVersion {
		t.Fatalf("Version = %d, want %d", record.Version, InitialRecordVersion)
	}
	if !record.CreatedAt.Equal(record.UpdatedAt) {
		t.Fatalf("fresh record timestamps diverge: %v vs %v", record.CreatedAt, record.UpdatedAt)
	}
	var zeroULID ulid.ULID
	if record.ID == zeroULID {
		t.Fatal("fresh record has zero ULID")
	}

	if _, errEmpty := NewRecordWithEntropy("", []byte{0x01}, now, bytes.NewReader(bytes.Repeat([]byte{0x11}, 64))); !errors.Is(errEmpty, ErrEmptyRecordType) {
		t.Fatalf("empty type error = %v, want errors.Is %v", errEmpty, ErrEmptyRecordType)
	}
	if _, errEntropy := NewRecordWithEntropy("orders/v1", []byte{0x01}, now, failEntropy{}); errEntropy == nil {
		t.Fatal("failing entropy source must fail the constructor")
	}
}

// addStatusField is the v1->v2 migration used across the registry tests:
// backfills a default status so old records read whole under the new shape.
func addStatusField(record Record) (Record, error) {
	decoded, errDecode := DecodePayload(record.Data)
	if errDecode != nil {
		return Record{}, errDecode
	}
	if _, present := decoded["status"]; !present {
		decoded["status"] = "open"
	}
	recoded, errEncode := EncodePayload(decoded)
	if errEncode != nil {
		return Record{}, errEncode
	}
	record.Data = recoded
	record.Version = 2
	return record, nil
}

func TestRegistryMigrationIdempotent(t *testing.T) {
	t.Parallel()
	registry := NewRegistry()
	registry.Register("orders", 1, 2, addStatusField)

	legacyPayload, errLegacy := EncodePayload(map[string]any{"total": "100"})
	if errLegacy != nil {
		t.Fatalf("EncodePayload error = %v", errLegacy)
	}
	legacy := fixedRecordSeed(legacyPayload)

	once, errOnce := registry.Migrate("orders", legacy)
	if errOnce != nil {
		t.Fatalf("Migrate(first) error = %v", errOnce)
	}
	if once.Version != 2 {
		t.Fatalf("migrated Version = %d, want 2", once.Version)
	}
	migratedFields, errFields := DecodePayload(once.Data)
	if errFields != nil {
		t.Fatalf("DecodePayload(migrated) error = %v", errFields)
	}
	if migratedFields["status"] != "open" {
		t.Fatalf("migrated payload missing backfill: %v", migratedFields)
	}

	twice, errTwice := registry.Migrate("orders", once)
	if errTwice != nil {
		t.Fatalf("Migrate(second) error = %v", errTwice)
	}
	onceRaw, errOnceRaw := Marshal(once)
	if errOnceRaw != nil {
		t.Fatalf("Marshal(once) error = %v", errOnceRaw)
	}
	twiceRaw, errTwiceRaw := Marshal(twice)
	if errTwiceRaw != nil {
		t.Fatalf("Marshal(twice) error = %v", errTwiceRaw)
	}
	if !bytes.Equal(onceRaw, twiceRaw) {
		t.Fatalf("migrate twice != migrate once: %x vs %x", onceRaw, twiceRaw)
	}
	if !reflect.DeepEqual(twice, once) {
		t.Fatalf("second Migrate mutated the record: %+v vs %+v", twice, once)
	}
}

func TestRegistryMigrationEdges(t *testing.T) {
	t.Parallel()
	registry := NewRegistry()
	registry.Register("orders", 1, 2, addStatusField)
	registry.Register("orders", 2, 3, func(record Record) (Record, error) {
		// No version stamp here on purpose: the registry must stamp
		// step.toVersion itself (idempotency invariant lives in Migrate).
		return record, nil
	})

	legacyPayload, errLegacy := EncodePayload(map[string]any{"total": "100"})
	if errLegacy != nil {
		t.Fatalf("EncodePayload error = %v", errLegacy)
	}

	t.Run("chained migration converges to latest", func(t *testing.T) {
		t.Parallel()
		legacy := fixedRecordSeed(legacyPayload)
		got, errMigrate := registry.Migrate("orders", legacy)
		if errMigrate != nil {
			t.Fatalf("Migrate error = %v", errMigrate)
		}
		if got.Version != 3 {
			t.Fatalf("chained Version = %d, want 3", got.Version)
		}
	})

	t.Run("already current is zero-diff", func(t *testing.T) {
		t.Parallel()
		current := fixedRecordSeed(legacyPayload)
		current.Version = 3
		got, errMigrate := registry.Migrate("orders", current)
		if errMigrate != nil {
			t.Fatalf("Migrate error = %v", errMigrate)
		}
		if !reflect.DeepEqual(got, current) {
			t.Fatalf("current record mutated: %+v vs %+v", got, current)
		}
	})

	t.Run("unknown bucket passes through", func(t *testing.T) {
		t.Parallel()
		record := fixedRecordSeed(legacyPayload)
		got, errMigrate := registry.Migrate("unregistered", record)
		if errMigrate != nil {
			t.Fatalf("Migrate error = %v", errMigrate)
		}
		if !reflect.DeepEqual(got, record) {
			t.Fatalf("unregistered bucket mutated: %+v vs %+v", got, record)
		}
	})

	t.Run("gap in chain fails closed", func(t *testing.T) {
		t.Parallel()
		gapped := NewRegistry()
		gapped.Register("orders", 2, 3, func(record Record) (Record, error) {
			record.Version = 3
			return record, nil
		})
		record := fixedRecordSeed(legacyPayload)
		if _, errMigrate := gapped.Migrate("orders", record); !errors.Is(errMigrate, ErrNoMigrationPath) {
			t.Fatalf("gap error = %v, want errors.Is %v", errMigrate, ErrNoMigrationPath)
		}
	})

	t.Run("record beyond registry fails closed", func(t *testing.T) {
		t.Parallel()
		future := fixedRecordSeed(legacyPayload)
		future.Version = 9
		if _, errMigrate := registry.Migrate("orders", future); !errors.Is(errMigrate, ErrRecordVersionTooNew) {
			t.Fatalf("future error = %v, want errors.Is %v", errMigrate, ErrRecordVersionTooNew)
		}
	})
}

func TestRegistrySchemaVersionSnapshot(t *testing.T) {
	t.Parallel()
	registry := NewRegistry()
	if got := registry.SchemaVersion("orders"); got != 0 {
		t.Fatalf("unregistered SchemaVersion = %d, want 0", got)
	}
	registry.Register("orders", 1, 2, addStatusField)

	if got := registry.SchemaVersion("orders"); got != 2 {
		t.Fatalf("SchemaVersion = %d, want 2", got)
	}

	snapshot := registry.Export()
	if snapshot["orders"] != 2 {
		t.Fatalf("Export missing bucket version: %v", snapshot)
	}
	raw, errEncode := MarshalSchemaVersions(snapshot)
	if errEncode != nil {
		t.Fatalf("MarshalSchemaVersions error = %v", errEncode)
	}
	restored, errDecode := UnmarshalSchemaVersions(raw)
	if errDecode != nil {
		t.Fatalf("UnmarshalSchemaVersions error = %v", errDecode)
	}
	if !reflect.DeepEqual(restored, snapshot) {
		t.Fatalf("snapshot mismatch: got %v want %v", restored, snapshot)
	}
	if _, errTrailing := UnmarshalSchemaVersions(append(append([]byte(nil), raw...), 0x00)); !errors.Is(errTrailing, ErrMalformedEnvelope) {
		t.Fatalf("trailing-bytes error = %v, want errors.Is %v", errTrailing, ErrMalformedEnvelope)
	}
}
