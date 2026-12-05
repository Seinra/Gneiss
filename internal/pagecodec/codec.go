// Package pagecodec implements the R3 opt-in leaf-page compression codec.
//
// A leaf payload is stored as one self-describing frame:
//
//	magic u32 | version u32 | origLen u32 | compLen u32 | checksum u64 | lz4 bytes
//
// All integers are little-endian and checksum is FNV-1a 64 over the original
// (uncompressed) payload. DecodeLeaf decodes the leading frame and ignores
// trailing bytes, so frames can sit inside zero-padded page images. Every
// validation failure wraps ErrCorrupt: readers must fail closed, mirroring
// internal/wal.
package pagecodec

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"

	"github.com/pierrec/lz4/v4"

	"github.com/Seinra/gneiss/v2/internal/common"
)

const (
	leafMagic   uint32 = 0x344C4E47 // "GNL4" little-endian: Gneiss LZ4 leaf frame
	leafVersion uint32 = 1

	frameHeaderSize = 4 + 4 + 4 + 4 + 8 // magic + version + origLen + compLen + checksum

	// maxPayloadLen bounds untrusted length fields before any allocation,
	// mirroring the caps in internal/wal.
	maxPayloadLen = 1 << 26
)

// ErrCorrupt reports frame bytes that fail validation. Callers must fail
// closed: refuse to read rather than guess.
var ErrCorrupt = errors.New("pagecodec: corrupt frame")

func checksum(payload []byte) uint64 {
	sum := fnv.New64a()
	_, _ = sum.Write(payload)
	return sum.Sum64()
}

// EncodeLeaf compresses payload with the lz4 block format and wraps it in a
// self-describing frame. It returns an error when the payload exceeds the
// frame caps or compression itself fails; callers decide whether the frame
// is worth storing.
func EncodeLeaf(payload []byte) ([]byte, error) {
	if len(payload) > maxPayloadLen {
		return nil, fmt.Errorf("pagecodec: payload %d bytes exceeds cap %d", len(payload), maxPayloadLen)
	}

	var compressed []byte
	if len(payload) > 0 {
		buffer := make([]byte, lz4.CompressBlockBound(len(payload)))
		var compressor lz4.Compressor
		size, err := compressor.CompressBlock(payload, buffer)
		if err != nil {
			return nil, fmt.Errorf("pagecodec: compress %d bytes: %w", len(payload), err)
		}
		compressed = buffer[:size]
	}

	frame := make([]byte, 0, frameHeaderSize+len(compressed))
	frame = binary.LittleEndian.AppendUint32(frame, leafMagic)
	frame = binary.LittleEndian.AppendUint32(frame, leafVersion)
	frame = binary.LittleEndian.AppendUint32(frame, uint32(len(payload)))
	frame = binary.LittleEndian.AppendUint32(frame, uint32(len(compressed)))
	frame = binary.LittleEndian.AppendUint64(frame, checksum(payload))
	frame = append(frame, compressed...)
	return frame, nil
}

// DecodeLeaf parses and validates the leading frame in input and returns the
// original payload. Trailing bytes after the frame are ignored so frames can
// live inside padded page images. Any mismatch — magic, version, lengths,
// lz4 errors, size or checksum — returns an error wrapping ErrCorrupt.
func DecodeLeaf(input []byte) ([]byte, error) {
	if len(input) < frameHeaderSize {
		return nil, fmt.Errorf("pagecodec: frame %d bytes, want header %d: %w", len(input), frameHeaderSize, ErrCorrupt)
	}
	if magic := binary.LittleEndian.Uint32(input[0:4]); magic != leafMagic {
		return nil, fmt.Errorf("pagecodec: bad magic %#x: %w", magic, ErrCorrupt)
	}
	if version := binary.LittleEndian.Uint32(input[4:8]); version != leafVersion {
		return nil, fmt.Errorf("pagecodec: version %d, want %d: %w", version, leafVersion, ErrCorrupt)
	}
	origLen := binary.LittleEndian.Uint32(input[8:12])
	compLen := binary.LittleEndian.Uint32(input[12:16])
	stored := binary.LittleEndian.Uint64(input[16:24])
	if origLen > maxPayloadLen || compLen > maxPayloadLen {
		return nil, fmt.Errorf("pagecodec: lengths %d/%d exceed cap %d: %w", origLen, compLen, maxPayloadLen, ErrCorrupt)
	}
	if uint64(len(input))-frameHeaderSize < uint64(compLen) {
		return nil, fmt.Errorf("pagecodec: truncated frame: need %d bytes, have %d: %w", compLen, len(input)-frameHeaderSize, ErrCorrupt)
	}

	compressed := input[frameHeaderSize : frameHeaderSize+compLen]
	payload := make([]byte, origLen)
	if compLen > 0 {
		size, err := lz4.UncompressBlock(compressed, payload)
		if err != nil {
			return nil, fmt.Errorf("pagecodec: lz4 decode: %v: %w", err, ErrCorrupt)
		}
		if uint64(size) != uint64(origLen) {
			return nil, fmt.Errorf("pagecodec: decoded %d bytes, want %d: %w", size, origLen, ErrCorrupt)
		}
	}
	if checksum(payload) != stored {
		return nil, fmt.Errorf("pagecodec: checksum mismatch: %w", ErrCorrupt)
	}
	return payload, nil
}

// IsEncoded reports whether input starts with a leaf frame header. It checks
// length and magic only; DecodeLeaf must follow for full validation.
func IsEncoded(input []byte) bool {
	return len(input) >= frameHeaderSize && binary.LittleEndian.Uint32(input[0:4]) == leafMagic
}

// DecodeLeafFrameIfEncoded returns a decoded heap image when the leaf page image in
// buf holds a pagecodec frame; otherwise it returns page and buf unchanged.
// The header is preserved verbatim, so id, flags, count and overflow survive
// the round trip. A corrupt frame returns an error wrapping ErrCorrupt:
// callers must fail closed, never guess.
func DecodeLeafFrameIfEncoded(page *common.Page, buf []byte) (*common.Page, []byte, error) {
	if page == nil || !page.IsLeafPage() {
		return page, buf, nil
	}
	headerSize := int(common.PageHeaderSize)
	if len(buf) < headerSize+frameHeaderSize {
		return page, buf, nil
	}
	region := buf[headerSize:]
	if !IsEncoded(region) {
		return page, buf, nil
	}
	payload, err := DecodeLeaf(region)
	if err != nil {
		return nil, nil, err
	}
	image := make([]byte, headerSize+len(payload))
	copy(image, buf[:headerSize])
	copy(image[headerSize:], payload)
	return common.LoadPage(image), image, nil
}
