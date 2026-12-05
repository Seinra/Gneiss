package common

import (
	"fmt"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/Seinra/gneiss/v2/errors"
)

func TestMeta_Validate(t *testing.T) {
	newMeta := func(pageSize uint32) *Meta {
		m := &Meta{}
		m.SetMagic(Magic)
		m.SetVersion(Version)
		m.SetPageSize(pageSize)
		m.SetChecksum(m.Sum64())
		return m
	}

	require.NoError(t, newMeta(4096).Validate())

	// A zero page size is rejected even when the checksum matches.
	require.ErrorIs(t, newMeta(0).Validate(), errors.ErrInvalid)
}

func TestMeta_Write_RejectsPgidNoFreelistWhenSync(t *testing.T) {
	newPage := func() *Page {
		buf := make([]byte, 4096)
		return (*Page)(unsafe.Pointer(&buf[0]))
	}
	newMeta := func() *Meta {
		m := &Meta{}
		m.root.root = 1
		m.freelist = PgidNoFreelist
		m.pgid = 3
		m.txid = 4
		return m
	}

	// NoFreelistSync=true: PgidNoFreelist is the expected persisted value.
	require.NotPanics(t, func() { newMeta().Write(newPage(), true) })

	// NoFreelistSync=false: a synced freelist must be a real pgid,
	// so PgidNoFreelist panics fail-closed.
	func() {
		defer func() {
			r := recover()
			require.NotNil(t, r)
			require.Contains(t, fmt.Sprint(r), "freelist pgid")
		}()
		newMeta().Write(newPage(), false)
	}()
}

func TestMeta_Write_RejectsRealFreelistAboveHWM(t *testing.T) {
	newPage := func() *Page {
		buf := make([]byte, 4096)
		return (*Page)(unsafe.Pointer(&buf[0]))
	}
	newMeta := func() *Meta {
		m := &Meta{}
		m.root.root = 1
		m.freelist = 9
		m.pgid = 3
		m.txid = 4
		return m
	}

	// A real freelist pgid at/above the high water mark panics under both
	// flag values — the exemption covers only PgidNoFreelist with sync off.
	require.Panics(t, func() { newMeta().Write(newPage(), true) })
	require.Panics(t, func() { newMeta().Write(newPage(), false) })
}
