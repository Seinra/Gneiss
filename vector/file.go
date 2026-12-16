// File layout + checksum-before-use (vector sidecar durability).
//
// Vec file (little-endian):
//
//	magic "GVEC" (4) | file version u32 (4) | dim u32 (4) | count u32 (4)
//	per vector: idLen u16 | id bytes | dim x f32
//
// The manifest records sha256(file) as FileHash. Load maps the file,
// verifies the hash BEFORE decoding or serving any byte
// (checksum-before-mmap on unix, checksum-before-read elsewhere), then
// bounds-checks every frame: truncation or trailing garbage fails
// closed with ErrCorrupt and never reaches the live set.
package vector

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
)

var vecMagic = [4]byte{'G', 'V', 'E', 'C'}

const vecFileVersion = 1

// fingerprintVecs derives a corpus fingerprint from content.
func fingerprintVecs(vecs []Vector) string {
	cp := append([]Vector(nil), vecs...)
	sort.Slice(cp, func(i, j int) bool { return cp[i].ID < cp[j].ID })
	h := sha256.New()
	var scratch [4]byte
	for _, v := range cp {
		h.Write([]byte(v.ID))
		h.Write([]byte{0})
		for _, f := range v.Values {
			binary.LittleEndian.PutUint32(scratch[:], math.Float32bits(f))
			h.Write(scratch[:])
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func bytesReader(raw []byte) *bytes.Reader { return bytes.NewReader(raw) }

func vecFileName(gen uint64) string { return fmt.Sprintf("gen_%d.vec", gen) }

func stageFileName(gen uint64) string { return fmt.Sprintf("stage_%d.vec.tmp", gen) }

func pointerPath(dir string) string { return filepath.Join(dir, "active.json") }

func rejectLogPath(dir string) string { return filepath.Join(dir, "reject.log") }

// writeVecFile encodes normalized vectors to a temp file and renames it
// to path atomically (caller picks the name). It returns the sha256 hex
// of the finished bytes for the manifest.
func writeVecFile(path string, vecs []Vector, dim int) (string, error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), "vecwrite-*.tmp")
	if err != nil {
		return "", fmt.Errorf("vector: stage write: %w", err)
	}
	tmpName := tmp.Name()
	h := sha256.New()
	write := func(b []byte) error {
		if _, err := tmp.Write(b); err != nil {
			return err
		}
		h.Write(b)
		return nil
	}
	var hdr [16]byte
	copy(hdr[:4], vecMagic[:])
	binary.LittleEndian.PutUint32(hdr[4:8], vecFileVersion)
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(dim))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(len(vecs)))
	if err := write(hdr[:]); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return "", err
	}
	var scratch [8]byte
	for _, v := range vecs {
		if len(v.ID) > 0xFFFF {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
			return "", fmt.Errorf("%w: id too long", ErrCorrupt)
		}
		binary.LittleEndian.PutUint16(scratch[:2], uint16(len(v.ID)))
		if err := write(scratch[:2]); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
			return "", err
		}
		if err := write([]byte(v.ID)); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
			return "", err
		}
		for _, f := range v.Values {
			binary.LittleEndian.PutUint32(scratch[:4], math.Float32bits(f))
			if err := write(scratch[:4]); err != nil {
				_ = tmp.Close()
				_ = os.Remove(tmpName)
				return "", err
			}
		}
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("vector: stage sync: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("vector: stage close: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("vector: stage rename: %w", err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// loadVecFile maps path, verifies hash, bounds-check decodes, and
// returns normalized vectors. Any integrity failure is ErrCorrupt or
// ErrChecksumMismatch; nothing is returned on failure.
func loadVecFile(path, wantHash string) ([]Vector, int, error) {
	const op = "vector: load"
	data, release, err := mapFile(path)
	if err != nil {
		return nil, 0, fmt.Errorf("%s: %w", op, err)
	}
	defer func() { _ = release() }()
	sum := sha256.Sum256(data)
	if got := hex.EncodeToString(sum[:]); got != wantHash {
		return nil, 0, fmt.Errorf("%s: %w: want %s got %s", op, ErrChecksumMismatch, wantHash, got)
	}
	vecs, dim, err := decodeVecFile(data)
	if err != nil {
		return nil, 0, err
	}
	return vecs, dim, nil
}

// decodeVecFile bounds-check decodes mapped bytes (hash already
// verified by the caller).
func decodeVecFile(data []byte) ([]Vector, int, error) {
	const op = "vector: decode"
	if len(data) < 16 {
		return nil, 0, fmt.Errorf("%s: %w: short header", op, ErrCorrupt)
	}
	if !bytes.Equal(data[:4], vecMagic[:]) {
		return nil, 0, fmt.Errorf("%s: %w: bad magic", op, ErrCorrupt)
	}
	if v := binary.LittleEndian.Uint32(data[4:8]); v != vecFileVersion {
		return nil, 0, fmt.Errorf("%s: %w: file version %d", op, ErrCorrupt, v)
	}
	dim := int(binary.LittleEndian.Uint32(data[8:12]))
	count := int(binary.LittleEndian.Uint32(data[12:16]))
	if dim < 0 || dim > 1<<20 || count < 0 || count > 1<<28 {
		return nil, 0, fmt.Errorf("%s: %w: absurd header", op, ErrCorrupt)
	}
	off := 16
	vecs := make([]Vector, 0, count)
	for i := 0; i < count; i++ {
		if off+2 > len(data) {
			return nil, 0, fmt.Errorf("%s: %w: truncated id length", op, ErrCorrupt)
		}
		idLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
		off += 2
		if off+idLen > len(data) {
			return nil, 0, fmt.Errorf("%s: %w: truncated id", op, ErrCorrupt)
		}
		id := string(data[off : off+idLen])
		off += idLen
		if id == "" {
			return nil, 0, fmt.Errorf("%s: %w: empty stored id", op, ErrCorrupt)
		}
		if off+4*dim > len(data) {
			return nil, 0, fmt.Errorf("%s: %w: truncated values", op, ErrCorrupt)
		}
		vals := make([]float32, dim)
		for d := 0; d < dim; d++ {
			vals[d] = math.Float32frombits(binary.LittleEndian.Uint32(data[off : off+4]))
			off += 4
		}
		vecs = append(vecs, Vector{ID: id, Values: vals})
	}
	if off != len(data) {
		return nil, 0, fmt.Errorf("%s: %w: %d trailing bytes", op, ErrCorrupt, len(data)-off)
	}
	return vecs, dim, nil
}
