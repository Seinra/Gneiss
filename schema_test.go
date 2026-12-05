package gneiss

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// resetSchemaRegistryForTest clears the process-global upgrade registry.
// Registration is global by design; tests that register steps must defer
// this so the rest of the suite keeps opening version-less databases.
//
// Ordering rule for every test below: create the database file FIRST (with
// an empty registry, so it opens as SchemaZeroVersion), THEN register steps.
// Registering first would make even the creation open fail closed.
func resetSchemaRegistryForTest(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		schemaRegistry.Lock()
		defer schemaRegistry.Unlock()
		schemaRegistry.steps = nil
	})
}

func openSchemaTestDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "db"), 0o600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestSchemaVersionFreshDBIsZero(t *testing.T) {
	db := openSchemaTestDB(t)
	v, err := SchemaVersion(db)
	require.NoError(t, err)
	require.Equal(t, SchemaZeroVersion, v)
	require.NoError(t, db.checkSchemaVersion())
}

func TestSchemaOpenFailsClosedOnNewer(t *testing.T) {
	db := openSchemaTestDB(t)
	path := db.Path()

	resetSchemaRegistryForTest(t)
	RegisterSchemaUpgrade("0.0.0", "1.0.0", func(tx *Tx) error { return nil })

	// Stamp a version from the future through the already-open handle,
	// then reopen: must refuse.
	require.NoError(t, db.Update(func(tx *Tx) error {
		return setSchemaVersion(tx, "9.9.9")
	}))
	require.NoError(t, db.Close())

	db2, err := Open(path, 0o600, nil)
	require.ErrorIs(t, err, ErrSchemaTooNew)
	require.Nil(t, db2)
}

func TestSchemaOpenFailsClosedOnMalformed(t *testing.T) {
	resetSchemaRegistryForTest(t)
	path := filepath.Join(t.TempDir(), "db")
	db, err := Open(path, 0o600, nil)
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *Tx) error {
		return setSchemaVersion(tx, "bogus")
	}))
	require.NoError(t, db.Close())

	db2, err := Open(path, 0o600, nil)
	require.ErrorIs(t, err, ErrSchemaMalformed)
	require.Nil(t, db2)
}

func TestSchemaUpgradeChainAppliesInOrder(t *testing.T) {
	db := openSchemaTestDB(t)
	path := db.Path()
	require.NoError(t, db.Close())

	resetSchemaRegistryForTest(t)
	var order []string
	RegisterSchemaUpgrade("0.0.0", "1.0.0", func(tx *Tx) error {
		order = append(order, "1.0.0")
		b, err := tx.CreateBucketIfNotExists([]byte("v1data"))
		if err != nil {
			return err
		}
		return b.Put([]byte("k"), []byte("v1"))
	})
	RegisterSchemaUpgrade("1.0.0", "2.0.0", func(tx *Tx) error {
		order = append(order, "2.0.0")
		b := tx.Bucket([]byte("v1data"))
		if b == nil {
			return errors.New("v1data bucket missing in 2.0.0 step")
		}
		return b.Put([]byte("k2"), []byte("v2"))
	})

	// Fresh 0.0.0 against current 2.0.0 refuses to open implicitly:
	// the owner upgrades explicitly.
	_, err := Open(path, 0o600, nil)
	require.ErrorIs(t, err, ErrSchemaUpgradeRequired)

	// Explicit upgrade applies the chain in order and stamps each step.
	require.NoError(t, Upgrade(path, 0o600, nil))
	require.Equal(t, []string{"1.0.0", "2.0.0"}, order)

	db2, err := Open(path, 0o600, nil)
	require.NoError(t, err)
	defer db2.Close()
	v, err := SchemaVersion(db2)
	require.NoError(t, err)
	require.Equal(t, "2.0.0", v)
	require.NoError(t, db2.View(func(tx *Tx) error {
		b := tx.Bucket([]byte("v1data"))
		require.NotNil(t, b)
		require.Equal(t, []byte("v1"), b.Get([]byte("k")))
		require.Equal(t, []byte("v2"), b.Get([]byte("k2")))
		return nil
	}))
}

func TestSchemaUpgradeMissingPathFailsClosed(t *testing.T) {
	db := openSchemaTestDB(t)
	path := db.Path()
	require.NoError(t, db.Close())

	resetSchemaRegistryForTest(t)
	RegisterSchemaUpgrade("1.0.0", "2.0.0", func(tx *Tx) error { return nil })

	// Gap from 0.0.0 with no covering step: clean refusal, no partial state.
	err := Upgrade(path, 0o600, nil)
	require.ErrorIs(t, err, ErrSchemaUpgradeRequired)

	// Registering the missing link lets the same file upgrade cleanly,
	// proving the failed attempt left nothing behind.
	RegisterSchemaUpgrade("0.0.0", "1.0.0", func(tx *Tx) error { return nil })
	require.NoError(t, Upgrade(path, 0o600, nil))
	db2, err := Open(path, 0o600, nil)
	require.NoError(t, err)
	defer db2.Close()
	v, err := SchemaVersion(db2)
	require.NoError(t, err)
	require.Equal(t, "2.0.0", v)
}

func TestSchemaUpgradeStepFailureRollsBack(t *testing.T) {
	db := openSchemaTestDB(t)
	path := db.Path()
	require.NoError(t, db.Close())

	resetSchemaRegistryForTest(t)
	boom := errors.New("boom")
	RegisterSchemaUpgrade("0.0.0", "1.0.0", func(tx *Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("half"))
		if err != nil {
			return err
		}
		if err := b.Put([]byte("k"), []byte("v")); err != nil {
			return err
		}
		return boom
	})

	err := Upgrade(path, 0o600, nil)
	require.ErrorIs(t, err, boom)

	// The failed step rolled back: with the registry cleared the untouched
	// 0.0.0 file opens, and nothing was half-written.
	clearSchemaUpgradesNow(t)
	db2, err := Open(path, 0o600, nil)
	require.NoError(t, err)
	defer db2.Close()
	require.NoError(t, db2.View(func(tx *Tx) error {
		require.Nil(t, tx.Bucket([]byte("half")))
		return nil
	}))
	v, err := SchemaVersion(db2)
	require.NoError(t, err)
	require.Equal(t, SchemaZeroVersion, v)
}

func TestParseSemverPins(t *testing.T) {
	for _, tc := range []struct {
		in      string
		want    semver
		wantErr bool
	}{
		{"0.0.0", semver{0, 0, 0}, false},
		{"1.2.3", semver{1, 2, 3}, false},
		{"1.10.0", semver{1, 10, 0}, false},
		{"", semver{}, true},
		{"1.0", semver{}, true},
		{"1.0.0.0", semver{}, true},
		{"v1.0.0", semver{}, true},
		{"1.0.x", semver{}, true},
		{"-1.0.0", semver{}, true},
		{" 1.0.0", semver{}, true},
		{"+1.0.0", semver{}, true},
		{"01.0.0", semver{}, true},
		{"-0.0.0", semver{}, true},
		{"", semver{}, true},
	} {
		t.Run(tc.in, func(t *testing.T) {
			got, err := parseSemver(tc.in)
			if tc.wantErr {
				require.ErrorIs(t, err, ErrSchemaMalformed)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestCompareSemverOrdersNumerically(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		want int
	}{
		{"0.0.0", "0.0.0", 0},
		{"1.0.0", "2.0.0", -1},
		{"2.0.0", "1.0.0", 1},
		{"1.10.0", "1.9.0", 1},
		{"1.0.10", "1.0.9", 1},
		{"0.9.9", "1.0.0", -1},
	} {
		t.Run(tc.a+"/"+tc.b, func(t *testing.T) {
			got, err := compareSemver(tc.a, tc.b)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// clearSchemaUpgradesNow empties the registry immediately (as opposed to
// resetSchemaRegistryForTest, which defers the cleanup). Use it when a test
// must drop registered steps mid-flight and keep going.
func clearSchemaUpgradesNow(t *testing.T) {
	t.Helper()
	schemaRegistry.Lock()
	defer schemaRegistry.Unlock()
	schemaRegistry.steps = nil
}

func TestUpgradeNilOptionsDoesNotMutateDefault(t *testing.T) {
	db := openSchemaTestDB(t)
	path := db.Path()
	require.NoError(t, db.Close())
	resetSchemaRegistryForTest(t)
	RegisterSchemaUpgrade("0.0.0", "1.0.0", func(tx *Tx) error { return nil })
	require.NoError(t, Upgrade(path, 0o600, nil))
	require.False(t, DefaultOptions.skipSchemaCheck)
	// The gate stays armed process-wide: a fresh stale file is still refused.
	db2, err := Open(filepath.Join(t.TempDir(), "other"), 0o600, nil)
	require.ErrorIs(t, err, ErrSchemaUpgradeRequired)
	require.Nil(t, db2)
}

func TestSchemaGateBypassOpensStaleDB(t *testing.T) {
	db := openSchemaTestDB(t)
	path := db.Path()
	require.NoError(t, db.Close())
	resetSchemaRegistryForTest(t)
	RegisterSchemaUpgrade("0.0.0", "1.0.0", func(tx *Tx) error { return nil })
	// Gate bypassed: the stale file opens past the check.
	bypassed, err := Open(path, 0o600, &Options{skipSchemaCheck: true})
	require.NoError(t, err)
	require.NoError(t, bypassed.Close())
	// Gate armed: the same file is refused.
	_, err = Open(path, 0o600, nil)
	require.ErrorIs(t, err, ErrSchemaUpgradeRequired)
}

func TestSchemaUpgradeResumesAfterStepFailure(t *testing.T) {
	db := openSchemaTestDB(t)
	path := db.Path()
	require.NoError(t, db.Close())
	resetSchemaRegistryForTest(t)
	var order []string
	failOnce := true
	RegisterSchemaUpgrade("0.0.0", "1.0.0", func(tx *Tx) error {
		order = append(order, "1.0.0")
		return nil
	})
	RegisterSchemaUpgrade("1.0.0", "2.0.0", func(tx *Tx) error {
		order = append(order, "2.0.0")
		if failOnce {
			failOnce = false
			return errors.New("boom once")
		}
		return nil
	})
	err := Upgrade(path, 0o600, nil)
	require.Error(t, err)
	require.NoError(t, Upgrade(path, 0o600, nil))
	require.Equal(t, []string{"1.0.0", "2.0.0", "2.0.0"}, order)
	db2, err := Open(path, 0o600, nil)
	require.NoError(t, err)
	defer db2.Close()
	v, err := SchemaVersion(db2)
	require.NoError(t, err)
	require.Equal(t, "2.0.0", v)
}

func TestUpgradeRefusesNewer(t *testing.T) {
	db := openSchemaTestDB(t)
	path := db.Path()
	require.NoError(t, db.Update(func(tx *Tx) error {
		return setSchemaVersion(tx, "9.9.9")
	}))
	require.NoError(t, db.Close())
	resetSchemaRegistryForTest(t)
	RegisterSchemaUpgrade("0.0.0", "1.0.0", func(tx *Tx) error { return nil })
	err := Upgrade(path, 0o600, nil)
	require.ErrorIs(t, err, ErrSchemaTooNew)
	// Version untouched: read it back past the gate.
	bypassed, err := Open(path, 0o600, &Options{skipSchemaCheck: true})
	require.NoError(t, err)
	defer bypassed.Close()
	v, err := SchemaVersion(bypassed)
	require.NoError(t, err)
	require.Equal(t, "9.9.9", v)
}

func TestUpgradeCycleFailsClosed(t *testing.T) {
	db := openSchemaTestDB(t)
	path := db.Path()
	require.NoError(t, db.Close())
	resetSchemaRegistryForTest(t)
	// Loop below the current version: 0->1->0 with 2.0.0 reachable only
	// from a version the loop never produces. Without the visited guard
	// this would repeat write transactions forever.
	RegisterSchemaUpgrade("0.0.0", "1.0.0", func(tx *Tx) error { return nil })
	RegisterSchemaUpgrade("1.0.0", "0.0.0", func(tx *Tx) error { return nil })
	RegisterSchemaUpgrade("5.0.0", "2.0.0", func(tx *Tx) error { return nil })
	err := Upgrade(path, 0o600, nil)
	require.ErrorIs(t, err, ErrSchemaUpgradeRequired)
}

func TestRegisterSchemaUpgradeRejectsSelfLoop(t *testing.T) {
	resetSchemaRegistryForTest(t)
	require.Panics(t, func() {
		RegisterSchemaUpgrade("1.0.0", "1.0.0", func(tx *Tx) error { return nil })
	})
}

func TestSchemaGateTransparentOnCorruptTree(t *testing.T) {
	// Same corrupt-tree fixture as TestTxPageBoundsCheck: a branch element
	// points above the high-water mark, so any bucket walk panics. The gate
	// must not invent an Open-time failure for it — corruption stays on the
	// pre-existing traversal paths (Check, surgery).
	data, err := os.ReadFile(filepath.Join("testdata", "issue1318", "bbolt_db.go_1055.db"))
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "db")
	require.NoError(t, os.WriteFile(path, data, 0o600))
	db, err := Open(path, 0o600, &Options{PreLoadFreelist: true})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
}
