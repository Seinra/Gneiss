package pagecodec

import (
	"bytes"
	"testing"
)

// deterministicBytes returns length bytes from a fixed-seed xorshift64star.
// It is intentionally incompressible-ish and fully deterministic.
func deterministicBytes(length int) []byte {
	out := make([]byte, length)
	state := uint64(0x9E3779B97F4A7C15)
	for i := range out {
		state ^= state >> 12
		state ^= state << 25
		state ^= state >> 27
		out[i] = byte((state * 0x2545F4914F6CDD1D) >> 56)
	}
	return out
}

func TestEncodeDecodeLeaf_Roundtrip(t *testing.T) {
	tests := []struct {
		name       string
		payload    []byte
		wantShrink bool
	}{
		{name: "empty payload", payload: []byte{}},
		{name: "single byte", payload: []byte{0x61}},
		{name: "short text", payload: []byte("hello gneiss leaf compression")},
		{name: "compressible 4k", payload: bytes.Repeat([]byte("abcdefgh"), 512), wantShrink: true},
		{name: "incompressible 1k", payload: deterministicBytes(1024)},
		{name: "compressible 64k", payload: bytes.Repeat([]byte("0123456789abcdef"), 4096), wantShrink: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoded, err := EncodeLeaf(tt.payload)
			if err != nil {
				t.Fatalf("EncodeLeaf returned error: %v", err)
			}
			if len(encoded) == 0 {
				t.Fatal("EncodeLeaf returned empty frame")
			}
			if tt.wantShrink && len(encoded) >= len(tt.payload) {
				t.Fatalf("expected shrink: payload %d bytes, frame %d bytes", len(tt.payload), len(encoded))
			}

			decoded, err := DecodeLeaf(encoded)
			if err != nil {
				t.Fatalf("DecodeLeaf returned error: %v", err)
			}
			if !bytes.Equal(decoded, tt.payload) {
				t.Fatalf("roundtrip mismatch: got %d bytes, want %d bytes", len(decoded), len(tt.payload))
			}
		})
	}
}

func TestDecodeLeaf_RejectsGarbage(t *testing.T) {
	compressible := bytes.Repeat([]byte("0123456789abcdef"), 64)
	valid, err := EncodeLeaf(compressible)
	if err != nil {
		t.Fatalf("EncodeLeaf returned error: %v", err)
	}
	if len(valid) < frameHeaderSize+1 {
		t.Fatalf("valid frame too short for mutation cases: %d bytes", len(valid))
	}

	mutate := func(base []byte, offset int, value byte) []byte {
		out := bytes.Clone(base)
		out[offset] ^= value
		return out
	}

	tests := []struct {
		name  string
		input []byte
	}{
		{name: "empty input", input: []byte{}},
		{name: "shorter than header", input: []byte{0x50, 0x34, 0x4C, 0x5A, 0x01}},
		{name: "bad magic", input: mutate(valid, 0, 0xFF)},
		{name: "bad version", input: mutate(valid, 4, 0xFF)},
		{name: "truncated tail", input: valid[:len(valid)-1]},
		{name: "truncated header", input: valid[:frameHeaderSize-1]},
		{name: "corrupt payload", input: mutate(valid, len(valid)-1, 0xFF)},
		{name: "corrupt checksum", input: mutate(valid, frameHeaderSize-1, 0xFF)},
		{name: "inflated compLen", input: mutate(valid, 12, 0xFF)},
		{name: "inflated origLen", input: mutate(valid, 8, 0xFF)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := DecodeLeaf(tt.input); err == nil {
				t.Fatalf("DecodeLeaf(%s) succeeded, want corruption error", tt.name)
			}
		})
	}
}
