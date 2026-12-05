package gneiss

import (
	"testing"

	"github.com/Seinra/gneiss/v2/internal/common"
	"github.com/Seinra/gneiss/v2/internal/freelist"
)

func TestTx_allocatePageStats(t *testing.T) {
	f := freelist.NewHashMapFreelist()
	ids := []common.Pgid{2, 3}
	f.InitFromPageIds(ids)

	tx := &Tx{
		db: &DB{
			freelist: f,
			pageSize: common.DefaultPageSize,
		},
		meta:  &common.Meta{},
		pages: make(map[common.Pgid]*common.Page),
	}

	txStats := tx.Stats()
	prePageCnt := txStats.GetPageCount()
	allocateCnt := f.FreeCount()

	if _, err := tx.allocate(allocateCnt); err != nil {
		t.Fatal(err)
	}

	txStats = tx.Stats()
	if txStats.GetPageCount() != prePageCnt+int64(allocateCnt) {
		t.Errorf("Allocated %d but got %d page in stats", allocateCnt, txStats.GetPageCount())
	}
}
