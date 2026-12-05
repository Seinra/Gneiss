package gneiss

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Seinra/gneiss/v2/internal/common"
)

// TestLoadFreelistRejectsInvalidEntries is a regression test for
// https://github.com/etcd-io/bbolt/issues/1319: a corrupt freelist was
// accepted at open and only died later, mid-commit, with a panic
// ("invalid page allocation: 0", "page N already freed", or
// "freelist pgid (N) above high water mark"). Open now fails with a
// clear error instead. Fixtures are the reproducer databases attached
// to the issue.
func TestLoadFreelistRejectsInvalidEntries(t *testing.T) {
	for _, tc := range []struct {
		fixture string
		want    string
	}{
		{"bbolt_freelist.go_117.db", "freelist contains invalid page id 0"},
		{"bbolt_freelist.go_175.db", "freelist contains invalid page id 0"},
		{"bbolt_node.go_375.db", "freelist page id 8960 is at or above the high-water mark 4"},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join("testdata", "issue1319", tc.fixture))
			require.NoError(t, err)
			path := filepath.Join(t.TempDir(), "db")
			require.NoError(t, os.WriteFile(path, data, 0o600))
			_, err = Open(path, 0o600, &Options{PreLoadFreelist: true})
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.want)
		})
	}
}

// TestValidateFreelistDuplicateUnreachableByConstruction pins the
// enforcement that keeps the duplicate branch of validateFreelist
// unreachable: on the single span backend, init merges duplicate free ids
// and Free panics on any free/pending overlap, so a duplicate can never be
// staged via the public API. The branch itself stays as defense-in-depth.
func TestValidateFreelistDuplicateUnreachableByConstruction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, err := Open(path, 0o600, nil)
	require.NoError(t, err)
	defer db.Close()

	// A fresh database has meta pages 0/1, freelist page 2 and root
	// page 3, so 2 is a plausible free page id below the high-water
	// mark; freeing it twice is the corruption attempt under test.
	db.freelist.InitFromPageIds(common.Pgids{2})
	require.PanicsWithValue(t, "page 2 already freed", func() {
		db.freelist.Free(common.Txid(3), common.NewPage(2, common.LeafPageFlag, 0, 0))
	})
}
