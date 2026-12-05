package surgeon

import (
	"fmt"

	"github.com/Seinra/gneiss/v2/internal/common"
	"github.com/Seinra/gneiss/v2/internal/guts_cli"
	"github.com/Seinra/gneiss/v2/internal/pagecodec"
)

func CopyPage(path string, srcPage common.Pgid, target common.Pgid) error {
	p1, d1, err1 := guts_cli.ReadPage(path, uint64(srcPage))
	if err1 != nil {
		return err1
	}
	p1.SetId(target)
	return guts_cli.WritePage(path, d1)
}

func ClearPage(path string, pgId common.Pgid) (bool, error) {
	return ClearPageElements(path, pgId, 0, -1, false)
}

// ClearPageElements supports clearing elements in both branch and leaf
// pages. Note if the ${abandonFreelist} is true, the freelist may be cleaned
// in the meta pages in the following two cases, and bbolt needs to scan the
// db to reconstruct free list. It may cause some delay on next startup,
// depending on the db size.
//  1. Any branch elements are cleared;
//  2. An object saved in overflow pages is cleared;
//
// Usually ${abandonFreelist} defaults to false, it means it will not clear the
// freelist in meta pages automatically. Users will receive a warning message
// to remind them to explicitly execute `bbolt surgery abandom-freelist`
// afterwards; the first return parameter will be true in such case. But if
// the freelist isn't synced at all, no warning message will be displayed.
func ClearPageElements(path string, pgId common.Pgid, start, end int, abandonFreelist bool) (bool, error) {
	// Read the page
	p, buf, err := guts_cli.ReadPage(path, uint64(pgId))
	if err != nil {
		return false, fmt.Errorf("ReadPage failed: %w", err)
	}

	if !p.IsLeafPage() && !p.IsBranchPage() {
		return false, fmt.Errorf("can't clear elements in %q page", p.Typ())
	}

	// Encoded leaves decode to a heap image so indices address real
	// elements; corrupt frames fail closed instead of scrambling the frame.
	// Detect the frame explicitly via its magic: DecodeLeafFrameIfEncoded returns
	// a heap image for frames and the input page otherwise, so comparing
	// pointers would hide this branch behind an implicit contract.
	encoded := p.IsLeafPage() && pagecodec.IsEncoded(buf[int(common.PageHeaderSize):])
	dp, dbuf := p, buf
	if encoded {
		var derr error
		dp, dbuf, derr = pagecodec.DecodeLeafFrameIfEncoded(p, buf)
		if derr != nil {
			return false, fmt.Errorf("decode leaf frame failed: %w", derr)
		}
	}
	wasEncoded := encoded

	elementCnt := int(dp.Count())

	if elementCnt == 0 {
		return false, nil
	}

	if start < 0 || start >= elementCnt {
		return false, fmt.Errorf("the start index (%d) is out of range [0, %d)", start, elementCnt)
	}

	if (end < 0 || end > elementCnt) && end != -1 {
		return false, fmt.Errorf("the end index (%d) is out of range [0, %d]", end, elementCnt)
	}

	if start > end && end != -1 {
		return false, fmt.Errorf("the start index (%d) is bigger than the end index (%d)", start, end)
	}

	if start == end {
		return false, fmt.Errorf("invalid: the start index (%d) is equal to the end index (%d)", start, end)
	}

	preOverflow := dp.Overflow()

	var (
		dataWritten uint32
	)
	if end == int(dp.Count()) || end == -1 {
		inodes := common.ReadInodeFromPage(dp)
		inodes = inodes[:start]

		dp.SetCount(uint16(start))
		// no need to write inode & data again, we just need to get
		// the data size which will be kept.
		dataWritten = common.UsedSpaceInPage(inodes, dp)
	} else {
		inodes := common.ReadInodeFromPage(dp)
		inodes = append(inodes[:start], inodes[end:]...)

		dp.SetCount(uint16(len(inodes)))
		dataWritten = common.WriteInodeToPage(inodes, dp)
	}

	pageSize, _, err := guts_cli.ReadPageAndHWMSize(path)
	if err != nil {
		return false, fmt.Errorf("ReadPageAndHWMSize failed: %w", err)
	}

	headerSize := int(common.PageHeaderSize)
	var out []byte
	if wasEncoded {
		// Re-encode when it still shrinks the payload, otherwise keep the
		// plain image: both forms are self-describing to readers.
		rawPayload := dbuf[headerSize:int(dataWritten)]
		finalPayload := rawPayload
		if frame, ferr := pagecodec.EncodeLeaf(rawPayload); ferr == nil && len(frame) < len(rawPayload) {
			finalPayload = frame
		}
		finalLen := uint64(headerSize + len(finalPayload))
		var overflow uint32
		if finalLen%pageSize == 0 {
			overflow = uint32(finalLen/pageSize) - 1
		} else {
			overflow = uint32(finalLen / pageSize)
		}
		dp.SetOverflow(overflow)
		out = make([]byte, pageSize*(uint64(overflow)+1))
		copy(out, dbuf[:headerSize])
		copy(out[headerSize:], finalPayload)
	} else {
		if dataWritten%uint32(pageSize) == 0 {
			dp.SetOverflow(dataWritten/uint32(pageSize) - 1)
		} else {
			dp.SetOverflow(dataWritten / uint32(pageSize))
		}

		datasz := pageSize * (uint64(dp.Overflow()) + 1)
		out = buf[0:datasz]
	}
	if err := guts_cli.WritePage(path, out); err != nil {
		return false, fmt.Errorf("WritePage failed: %w", err)
	}

	if preOverflow != dp.Overflow() || dp.IsBranchPage() {
		if abandonFreelist {
			return false, ClearFreelist(path)
		}
		return true, nil
	}

	return false, nil
}

func ClearFreelist(path string) error {
	if err := clearFreelistInMetaPage(path, 0); err != nil {
		return fmt.Errorf("clearFreelist on meta page 0 failed: %w", err)
	}
	if err := clearFreelistInMetaPage(path, 1); err != nil {
		return fmt.Errorf("clearFreelist on meta page 1 failed: %w", err)
	}
	return nil
}

func clearFreelistInMetaPage(path string, pageId uint64) error {
	_, buf, err := guts_cli.ReadPage(path, pageId)
	if err != nil {
		return fmt.Errorf("ReadPage %d failed: %w", pageId, err)
	}

	meta := common.LoadPageMeta(buf)
	meta.SetFreelist(common.PgidNoFreelist)
	meta.SetChecksum(meta.Sum64())

	if err := guts_cli.WritePage(path, buf); err != nil {
		return fmt.Errorf("WritePage %d failed: %w", pageId, err)
	}

	return nil
}

// RevertMetaPage replaces the newer metadata page with the older.
// It usually means that one transaction is being lost. But frequently
// data corruption happens on the last transaction pages and the
// previous state is consistent.
func RevertMetaPage(path string) error {
	_, activeMetaPage, err := guts_cli.GetRootPage(path)
	if err != nil {
		return err
	}
	if activeMetaPage == 0 {
		return CopyPage(path, 1, 0)
	} else {
		return CopyPage(path, 0, 1)
	}
}
