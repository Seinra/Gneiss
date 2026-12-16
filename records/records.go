// Package records implements the Gneiss substrate record primitive.
//
// A Record is a typed, versioned envelope around an opaque payload: a ULID
// identity, millisecond timestamps, a monotonically bumped Version, and raw
// Data bytes. Both the envelope and map-shaped payloads encode as Canonical
// CBOR (RFC 7049 Section 3.9: shortest-form integers, length-first sorted
// map keys, definite lengths), which is deterministic: the same logical
// record always yields byte-identical output regardless of Go map insertion
// or iteration order, so cross-language readers reproduce the same bytes.
//
// No gob anywhere: gob framing is Go-specific and non-deterministic, and the
// existing binary codecs stay untouched. Pure Go, no cgo.
//
// Schema versions live per bucket in the well-known SchemaBucketName bucket
// managed by this package (Registry.Export snapshots what T3 persists there;
// UnmarshalSchemaVersions reads it back). Migrations are shape changes
// registered as versioned steps and applied idempotently: Migrate on an
// already-current record is a no-op returning the record unchanged.
//
// Follow-up owner: T3 (indices + Tx wiring). Reason: persisting envelopes
// and stamping SchemaBucketName inside engine Buckets needs Tx/Bucket
// access, which is explicitly outside the T2 allowed surfaces
// (records/** + go.mod/go.sum only), so no prod engine caller ships here.
package records

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/oklog/ulid"
)

const (
	// SchemaBucketName is the well-known bucket holding per-bucket schema
	// versions. The package owns the name and the snapshot codec; T3 owns
	// the engine persistence wiring.
	SchemaBucketName = "_records_schema"

	// InitialRecordVersion is the Version stamped on freshly minted records.
	// Migrations register forward from here (1->2, 2->3, ...).
	InitialRecordVersion uint64 = 1

	// ulidByteLen is the fixed byte length of a ULID identity.
	ulidByteLen = 16
)

var (
	// ErrEmptyRecordType refuses records without a type tag: untyped
	// records are unroutable and would poison per-bucket migrations.
	ErrEmptyRecordType = errors.New("records: empty record type")
	// ErrMalformedEnvelope refuses inputs that are not exactly one
	// canonical envelope: empty, truncated, wrongly typed, or trailed by
	// extra bytes.
	ErrMalformedEnvelope = errors.New("records: malformed envelope")
	// ErrNoMigrationPath fails a record whose Version has no registered
	// step forward: the chain has a gap, so migrating would skip a shape.
	ErrNoMigrationPath = errors.New("records: no migration path for version")
	// ErrRecordVersionTooNew fails a record newer than the registry: the
	// reader predates the writer, so downgrading silently would lose shape.
	ErrRecordVersionTooNew = errors.New("records: record version newer than registered")
)

// Record is the substrate primitive: identity + type + timestamps +
// migration version + opaque payload bytes.
type Record struct {
	ID        ulid.ULID
	Type      string
	CreatedAt time.Time
	UpdatedAt time.Time
	Version   uint64
	Data      []byte
}

// envelope is the canonical CBOR wire shape. Times ride as Unix
// milliseconds (int64, UTC) so monotonic clocks and locations never leak
// into bytes; the ULID rides as its 16 raw bytes; Data rides untouched.
type envelope struct {
	ID        []byte `cbor:"id"`
	Type      string `cbor:"type"`
	CreatedAt int64  `cbor:"created_at"`
	UpdatedAt int64  `cbor:"updated_at"`
	Version   uint64 `cbor:"version"`
	Data      []byte `cbor:"data"`
}

var canonicalMode = func() cbor.EncMode {
	mode, errBuild := cbor.CanonicalEncOptions().EncMode()
	if errBuild != nil {
		panic(fmt.Sprintf("records: canonical CBOR options invalid: %v", errBuild))
	}
	return mode
}()

// standardDec decodes envelopes and payloads with default limits.
var standardDec = func() cbor.DecMode {
	mode, errBuild := cbor.DecOptions{}.DecMode()
	if errBuild != nil {
		panic(fmt.Sprintf("records: CBOR decoder options invalid: %v", errBuild))
	}
	return mode
}()

// NewRecord mints a record with a fresh ULID, millisecond UTC timestamps,
// and InitialRecordVersion. Production entry point; crypto/rand entropy.
func NewRecord(recordType string, payload []byte) (Record, error) {
	return NewRecordWithEntropy(recordType, payload, time.Now().UTC(), rand.Reader)
}

// NewRecordWithEntropy is the testable seam behind NewRecord: callers pin
// the clock and the entropy source, so tests assert exact IDs and times
// instead of pattern-matching randomness.
func NewRecordWithEntropy(recordType string, payload []byte, now time.Time, entropy io.Reader) (Record, error) {
	if recordType == "" {
		return Record{}, ErrEmptyRecordType
	}
	stamped := now.UTC().Truncate(time.Millisecond)
	id, errMint := ulid.New(ulid.Timestamp(stamped), entropy)
	if errMint != nil {
		return Record{}, fmt.Errorf("records: mint ULID: %w", errMint)
	}
	return Record{
		ID:        id,
		Type:      recordType,
		CreatedAt: stamped,
		UpdatedAt: stamped,
		Version:   InitialRecordVersion,
		Data:      append([]byte(nil), payload...),
	}, nil
}

// EncodePayload encodes a field map as Canonical CBOR, so insertion order
// never affects bytes. Payloads stay inside Data untouched by the envelope.
func EncodePayload(fields map[string]any) ([]byte, error) {
	raw, errEncode := canonicalMode.Marshal(fields)
	if errEncode != nil {
		return nil, fmt.Errorf("records: encode payload: %w", errEncode)
	}
	return raw, nil
}

// DecodePayload decodes Canonical CBOR payload bytes back to a field map.
func DecodePayload(raw []byte) (map[string]any, error) {
	var fields map[string]any
	if errDecode := decodeSingle(raw, &fields); errDecode != nil {
		return nil, fmt.Errorf("%w: decode payload: %v", ErrMalformedEnvelope, errDecode)
	}
	return fields, nil
}

// decodeSingle decodes exactly one CBOR value and refuses trailing bytes:
// after the value, a terminal read must hit io.EOF (framing pin). It
// decodes into target and returns the underlying failure for wrapping.
func decodeSingle(raw []byte, target any) error {
	decoder := standardDec.NewDecoder(bytes.NewReader(raw))
	if errDecode := decoder.Decode(target); errDecode != nil {
		return errDecode
	}
	if errTrailing := decoder.Decode(&struct{}{}); errTrailing != io.EOF {
		return fmt.Errorf("trailing bytes after value")
	}
	return nil
}

// Marshal encodes a record as one Canonical CBOR envelope: byte-identical
// for the same logical record on every call, in every language.
func Marshal(record Record) ([]byte, error) {
	idRaw := append([]byte(nil), record.ID[:]...)
	raw, errEncode := canonicalMode.Marshal(envelope{
		ID:        idRaw,
		Type:      record.Type,
		CreatedAt: record.CreatedAt.UTC().UnixMilli(),
		UpdatedAt: record.UpdatedAt.UTC().UnixMilli(),
		Version:   record.Version,
		Data:      record.Data,
	})
	if errEncode != nil {
		return nil, fmt.Errorf("records: encode envelope: %w", errEncode)
	}
	return raw, nil
}

// Unmarshal decodes exactly one envelope and refuses anything else: empty,
// truncated, mistyped, or trailed by extra bytes all fail closed with
// ErrMalformedEnvelope.
func Unmarshal(raw []byte) (Record, error) {
	var wire envelope
	if errDecode := decodeSingle(raw, &wire); errDecode != nil {
		return Record{}, fmt.Errorf("%w: decode envelope: %v", ErrMalformedEnvelope, errDecode)
	}
	if len(wire.ID) != ulidByteLen {
		return Record{}, fmt.Errorf("%w: ULID holds %d bytes, want %d", ErrMalformedEnvelope, len(wire.ID), ulidByteLen)
	}
	var id ulid.ULID
	copy(id[:], wire.ID)
	return Record{
		ID:        id,
		Type:      wire.Type,
		CreatedAt: time.UnixMilli(wire.CreatedAt).UTC(),
		UpdatedAt: time.UnixMilli(wire.UpdatedAt).UTC(),
		Version:   wire.Version,
		Data:      append([]byte(nil), wire.Data...),
	}, nil
}

// Migration is one shape step: it reads a record at its registered source
// version and returns the record at the target version. Steps must be
// total on their source shape; the registry guarantees each step runs at
// most once per record, which is what makes Migrate idempotent.
type Migration func(Record) (Record, error)

// migrationStep is one directed edge fromVersion -> toVersion.
type migrationStep struct {
	toVersion uint64
	apply     Migration
}

// Registry holds per-bucket schema versions plus their migration chains.
// Register-time programmer errors panic fast (mirroring gneiss
// RegisterSchemaUpgrade); record-time gaps fail closed with sentinels.
type Registry struct {
	chainLock sync.RWMutex
	steps     map[string]map[uint64]migrationStep
}

// NewRegistry returns an empty migration registry.
func NewRegistry() *Registry {
	return &Registry{steps: make(map[string]map[uint64]migrationStep)}
}

// Register adds one directed step fromVersion -> toVersion for a bucket.
// It panics on programmer error (empty bucket, non-forward range, nil step,
// duplicate source) so misconfiguration fails at setup, never mid-migrate.
func (registry *Registry) Register(bucket string, fromVersion, toVersion uint64, migrate Migration) {
	if bucket == "" {
		panic("records: Register: empty bucket")
	}
	if toVersion <= fromVersion {
		panic(fmt.Sprintf("records: Register: non-forward step %d->%d for bucket %q", fromVersion, toVersion, bucket))
	}
	if migrate == nil {
		panic(fmt.Sprintf("records: Register: nil migration for bucket %q step %d->%d", bucket, fromVersion, toVersion))
	}
	registry.chainLock.Lock()
	defer registry.chainLock.Unlock()
	chain, present := registry.steps[bucket]
	if !present {
		chain = make(map[uint64]migrationStep)
		registry.steps[bucket] = chain
	}
	if _, duplicate := chain[fromVersion]; duplicate {
		panic(fmt.Sprintf("records: Register: duplicate step from version %d for bucket %q", fromVersion, bucket))
	}
	chain[fromVersion] = migrationStep{toVersion: toVersion, apply: migrate}
}

// SchemaVersion returns the newest registered target version for a bucket,
// or 0 when the bucket has no migrations.
func (registry *Registry) SchemaVersion(bucket string) uint64 {
	registry.chainLock.RLock()
	defer registry.chainLock.RUnlock()
	var latest uint64
	for _, chain := range registry.steps[bucket] {
		if chain.toVersion > latest {
			latest = chain.toVersion
		}
	}
	return latest
}

// Migrate walks a record forward along its bucket chain until the record
// reaches the newest registered version. Already-current records (and
// buckets without migrations) return unchanged, so migrating twice equals
// migrating once. Gaps and from-the-future records fail closed.
func (registry *Registry) Migrate(bucket string, record Record) (Record, error) {
	registry.chainLock.RLock()
	chain := make(map[uint64]migrationStep, len(registry.steps[bucket]))
	for fromVersion, step := range registry.steps[bucket] {
		chain[fromVersion] = step
	}
	registry.chainLock.RUnlock()

	if len(chain) == 0 {
		return record, nil
	}
	var latest uint64
	for _, step := range chain {
		if step.toVersion > latest {
			latest = step.toVersion
		}
	}
	if record.Version > latest {
		return Record{}, fmt.Errorf("%w: bucket %q record at %d, newest registered %d",
			ErrRecordVersionTooNew, bucket, record.Version, latest)
	}
	for record.Version < latest {
		step, present := chain[record.Version]
		if !present {
			return Record{}, fmt.Errorf("%w: bucket %q has no step from version %d (newest %d)",
				ErrNoMigrationPath, bucket, record.Version, latest)
		}
		migrated, errApply := step.apply(record)
		if errApply != nil {
			return Record{}, fmt.Errorf("records: migrate bucket %q to %d: %w", bucket, step.toVersion, errApply)
		}
		migrated.Version = step.toVersion
		record = migrated
	}
	return record, nil
}

// Export snapshots per-bucket schema versions for persistence into
// SchemaBucketName. T3 owns writing this snapshot to the engine.
func (registry *Registry) Export() map[string]uint64 {
	registry.chainLock.RLock()
	defer registry.chainLock.RUnlock()
	snapshot := make(map[string]uint64, len(registry.steps))
	for bucket, chain := range registry.steps {
		var latest uint64
		for _, step := range chain {
			if step.toVersion > latest {
				latest = step.toVersion
			}
		}
		snapshot[bucket] = latest
	}
	return snapshot
}

// MarshalSchemaVersions encodes a version snapshot as Canonical CBOR for
// storage under SchemaBucketName.
func MarshalSchemaVersions(versions map[string]uint64) ([]byte, error) {
	raw, errEncode := canonicalMode.Marshal(versions)
	if errEncode != nil {
		return nil, fmt.Errorf("records: encode schema versions: %w", errEncode)
	}
	return raw, nil
}

// UnmarshalSchemaVersions decodes a snapshot and refuses trailing bytes,
// mirroring the envelope framing pin.
func UnmarshalSchemaVersions(raw []byte) (map[string]uint64, error) {
	var versions map[string]uint64
	if errDecode := decodeSingle(raw, &versions); errDecode != nil {
		return nil, fmt.Errorf("%w: decode schema versions: %v", ErrMalformedEnvelope, errDecode)
	}
	if versions == nil {
		versions = make(map[string]uint64)
	}
	return versions, nil
}
