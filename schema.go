package gneiss

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

// Schema versioning (fail-closed).
//
// Every Gneiss database carries its schema version in the _meta bucket under
// the schema_version key, as a semver "MAJOR.MINOR.PATCH" string. Databases
// created before versioning existed read as "0.0.0" and open normally, so
// adoption never breaks existing files.
//
// Open refuses to open a database it cannot handle: a stored version newer
// than the newest registered upgrade target fails with ErrSchemaTooNew, and
// a stored version older than the current one fails with
// ErrSchemaUpgradeRequired — the owner then runs Upgrade explicitly. Nothing
// ever migrates silently at open time. Downgrades are unsupported: restore
// the file from backup to go back to an older schema.
const (
	// SchemaMetaBucket holds schema metadata (currently just the version).
	SchemaMetaBucket = "_meta"
	// SchemaVersionKey is the key of the schema version inside SchemaMetaBucket.
	SchemaVersionKey = "schema_version"
	// SchemaZeroVersion is the implicit version of databases created before
	// versioning existed.
	SchemaZeroVersion = "0.0.0"
)

var (
	// ErrSchemaTooNew is returned when the stored schema version is newer
	// than the newest registered upgrade target: upgrade Gneiss first.
	ErrSchemaTooNew = errors.New("gneiss: schema version newer than supported")
	// ErrSchemaUpgradeRequired is returned when the stored schema version is
	// older than the current one: call Upgrade explicitly. It is also
	// returned by Upgrade itself when no upgrade path covers the gap.
	ErrSchemaUpgradeRequired = errors.New("gneiss: schema upgrade required: call Upgrade")
	// ErrSchemaMalformed is returned when a stored or registered version is
	// not a strict "MAJOR.MINOR.PATCH" numeric triple.
	ErrSchemaMalformed = errors.New("gneiss: malformed schema version")
)

// schemaUpgrade is one directed migration step between two schema versions.
type schemaUpgrade struct {
	from, to  string
	upgradeFn func(*Tx) error
}

// schemaRegistry is the process-global ordered set of upgrade steps.
// Registration happens at setup time (typically init); Upgrade only reads.
var schemaRegistry struct {
	sync.RWMutex
	steps []schemaUpgrade
}

// RegisterSchemaUpgrade registers one directed migration step. It panics on
// programmer errors (malformed versions, nil upgradeFn) so misconfiguration fails
// fast at setup instead of mid-upgrade.
func RegisterSchemaUpgrade(from, to string, upgradeFn func(*Tx) error) {
	if _, err := parseSemver(from); err != nil {
		panic(fmt.Sprintf("gneiss: RegisterSchemaUpgrade: invalid from version: %v", err))
	}
	if _, err := parseSemver(to); err != nil {
		panic(fmt.Sprintf("gneiss: RegisterSchemaUpgrade: invalid to version: %v", err))
	}
	if upgradeFn == nil {
		panic("gneiss: RegisterSchemaUpgrade: nil upgrade func")
	}
	// A self-loop would repeat the same transaction forever: the Upgrade
	// visited-guard would catch it, but rejecting it here fails faster
	// and names the mistake.
	if from == to {
		panic(fmt.Sprintf("gneiss: RegisterSchemaUpgrade: no-op step %s to itself would loop forever", from))
	}
	schemaRegistry.Lock()
	defer schemaRegistry.Unlock()
	schemaRegistry.steps = append(schemaRegistry.steps, schemaUpgrade{from: from, to: to, upgradeFn: upgradeFn})
}

// currentSchemaVersion is the newest registered upgrade target, or
// SchemaZeroVersion when nothing is registered.
func currentSchemaVersion() string {
	schemaRegistry.RLock()
	defer schemaRegistry.RUnlock()
	cur := SchemaZeroVersion
	for _, s := range schemaRegistry.steps {
		if cmp, err := compareSemver(s.to, cur); err == nil && cmp > 0 {
			cur = s.to
		}
	}
	return cur
}

// findSchemaUpgrade returns a copy of the registered step starting at
// version v (copy, so it stays valid past Unlock even if Register appends
// and reallocates), or false when the gap has no cover.
func findSchemaUpgrade(v string) (schemaUpgrade, bool) {
	schemaRegistry.RLock()
	defer schemaRegistry.RUnlock()
	for _, s := range schemaRegistry.steps {
		if s.from == v {
			return s, true
		}
	}
	return schemaUpgrade{}, false
}

// semver is a strict numeric MAJOR.MINOR.PATCH triple.
type semver struct{ major, minor, patch int }

// parseSemver rejects anything that is not exactly three dot-separated
// non-negative integers.
func parseSemver(v string) (semver, error) {
	var s semver
	parts := strings.Split(v, ".")
	if len(parts) != 3 {
		return s, fmt.Errorf("%w: %q", ErrSchemaMalformed, v)
	}
	nums := make([]int, 3)
	for i, p := range parts {
		// Bare canonical digits only: Atoi accepts a leading '+', and
		// "01"/"-0" spellings would compare equal numerically while
		// missing their registered path under string lookup. Reject all
		// non-canonical spellings so stored versions always match
		// registered steps exactly.
		if p == "" {
			return s, fmt.Errorf("%w: %q", ErrSchemaMalformed, v)
		}
		for _, r := range p {
			if r < '0' || r > '9' {
				return s, fmt.Errorf("%w: %q", ErrSchemaMalformed, v)
			}
		}
		if len(p) > 1 && p[0] == '0' {
			return s, fmt.Errorf("%w: %q", ErrSchemaMalformed, v)
		}
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return s, fmt.Errorf("%w: %q", ErrSchemaMalformed, v)
		}
		nums[i] = n
	}
	return semver{major: nums[0], minor: nums[1], patch: nums[2]}, nil
}

// compareSemver orders two strict semver strings.
func compareSemver(a, b string) (int, error) {
	sa, err := parseSemver(a)
	if err != nil {
		return 0, err
	}
	sb, err := parseSemver(b)
	if err != nil {
		return 0, err
	}
	switch {
	case sa.major != sb.major:
		if sa.major < sb.major {
			return -1, nil
		}
		return 1, nil
	case sa.minor != sb.minor:
		if sa.minor < sb.minor {
			return -1, nil
		}
		return 1, nil
	case sa.patch != sb.patch:
		if sa.patch < sb.patch {
			return -1, nil
		}
		return 1, nil
	default:
		return 0, nil
	}
}

// SchemaVersion returns the stored schema version of an open database, or
// SchemaZeroVersion when the database predates versioning.
func SchemaVersion(db *DB) (string, error) {
	var stored string
	err := db.View(func(tx *Tx) error {
		b := tx.Bucket([]byte(SchemaMetaBucket))
		if b == nil {
			stored = SchemaZeroVersion
			return nil
		}
		v := b.Get([]byte(SchemaVersionKey))
		if v == nil {
			stored = SchemaZeroVersion
			return nil
		}
		stored = string(v)
		return nil
	})
	if err != nil {
		return "", err
	}
	if _, err := parseSemver(stored); err != nil {
		return "", err
	}
	return stored, nil
}

// setSchemaVersion stamps version v inside tx (caller owns the transaction).
func setSchemaVersion(tx *Tx, v string) error {
	b, err := tx.CreateBucketIfNotExists([]byte(SchemaMetaBucket))
	if err != nil {
		return err
	}
	return b.Put([]byte(SchemaVersionKey), []byte(v))
}

// checkSchemaVersion implements the Open gate: unknown (malformed), newer,
// or older-than-current stored versions fail instead of opening.
// orderStoredVersion loads the stored schema version and orders it against
// the current one. checkSchemaVersion and Upgrade share it so the gate
// semantics live in exactly one place.
func orderStoredVersion(db *DB) (stored, cur string, cmp int, err error) {
	stored, err = SchemaVersion(db)
	if err != nil {
		return "", "", 0, err
	}
	cur = currentSchemaVersion()
	cmp, err = compareSemver(stored, cur)
	if err != nil {
		return "", "", 0, err
	}
	return stored, cur, cmp, nil
}

func (db *DB) checkSchemaVersion() (err error) {
	// Reading the version walks the bucket tree, which on a corrupt
	// database panics like any other traversal (Tx.Check recovers those
	// into errors the same way). A tree too corrupt to read has no usable
	// version: pass through and leave it to the pre-existing corruption
	// paths instead of inventing a new Open-time failure.
	defer func() {
		if recover() != nil {
			err = nil
		}
	}()
	stored, cur, cmp, err := orderStoredVersion(db)
	if err != nil {
		return err
	}
	switch {
	case cmp > 0:
		return fmt.Errorf("%w: have %s, newest supported %s", ErrSchemaTooNew, stored, cur)
	case cmp < 0:
		return fmt.Errorf("%w: have %s, current %s", ErrSchemaUpgradeRequired, stored, cur)
	default:
		return nil
	}
}

// Upgrade applies the registered upgrade chain from the stored version up to
// the current one. Each step runs in its own write transaction and the
// version is stamped only after its step commits, so a failed upgrade leaves
// the database at the last good version and the next Upgrade call resumes.
// Upgrade functions must not touch the schema version themselves.
//
// A handle opened normally is always current (Open gates on it), so this is
// mostly useful when the registry grew after open; the closed-file path is
// the package-level Upgrade func.
func (db *DB) Upgrade() error {
	// visited guards against upgrade cycles: without it, steps that loop
	// back (a->b, b->a below the current version) would repeat the same
	// write transactions forever instead of failing.
	seen := make(map[string]struct{})
	for {
		stored, cur, cmp, err := orderStoredVersion(db)
		if err != nil {
			return err
		}
		if cmp > 0 {
			return fmt.Errorf("%w: have %s, newest supported %s", ErrSchemaTooNew, stored, cur)
		}
		if cmp == 0 {
			return nil
		}
		if _, dup := seen[stored]; dup {
			return fmt.Errorf("%w: upgrade cycle at %s (no path to %s)", ErrSchemaUpgradeRequired, stored, cur)
		}
		seen[stored] = struct{}{}
		step, ok := findSchemaUpgrade(stored)
		if !ok {
			return fmt.Errorf("%w: no upgrade path from %s to %s", ErrSchemaUpgradeRequired, stored, cur)
		}
		err = db.Update(func(tx *Tx) error {
			if err := step.upgradeFn(tx); err != nil {
				return err
			}
			return setSchemaVersion(tx, step.to)
		})
		if err != nil {
			return err
		}
	}
}

// Upgrade opens the database at path past the schema gate, applies the
// registered upgrade chain up to the current version (step semantics as in
// DB.Upgrade), and closes it. Use it when Open refuses the file with
// ErrSchemaUpgradeRequired: Open itself never migrates.
func Upgrade(path string, mode os.FileMode, options *Options) error {
	o := *DefaultOptions
	if options != nil {
		o = *options
	}
	o.skipSchemaCheck = true
	options = &o
	db, err := Open(path, mode, options)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	return db.Upgrade()
}
