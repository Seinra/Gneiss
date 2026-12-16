package vector_test

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/Seinra/gneiss/v2/vector"
)

func float32NaN() float32 { return float32(math.NaN()) }

func float32Inf(sign int) float32 { return float32(math.Inf(sign)) }

// mustVec returns the known-good vector for an id indexed in the
// quarantine test (chunk-a = e1, chunk-ok = e2 in 3-space).
func mustVec(id string) []float32 {
	switch id {
	case "chunk-a":
		return []float32{1, 0, 0}
	case "chunk-ok":
		return []float32{0, 1, 0}
	default:
		return []float32{0, 0, 1}
	}
}

// tamperFile flips the last byte of the file at path.
func tamperFile(path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	raw[len(raw)-1] ^= 0xFF
	return os.WriteFile(path, raw, 0600)
}

// T6 RED: version pin + envelope determinism. The on-disk manifest
// envelope is versioned and canonical: same input bytes must marshal
// identically every run.
func TestVectorManifestVersionPinned(t *testing.T) {
	if vector.ManifestVersion != 1 {
		t.Fatalf("ManifestVersion = %d, want 1", vector.ManifestVersion)
	}
	m := vector.Manifest{
		Version:           vector.ManifestVersion,
		Gen:               3,
		SourceTxID:        "tx-9",
		CorpusFingerprint: "fp-abc",
		FileHash:          "hash-def",
		Dim:               4,
		Count:             2,
		KeyID:             "unsigned",
	}
	a, err := m.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	b, err := m.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	if string(a) != string(b) {
		t.Fatalf("canonical bytes not deterministic:\n%s\n%s", a, b)
	}
	var decoded vector.Manifest
	if err := decoded.UnmarshalCanonical(a); err != nil {
		t.Fatal(err)
	}
	if decoded.Gen != 3 || decoded.Dim != 4 || decoded.Count != 2 {
		t.Fatalf("round trip lost fields: %+v", decoded)
	}
}

// T6 RED: exact brute-force backend. Every indexed vector queried with
// itself must come back top-1 with score ~1.0 (cosine, normalized f32).
func TestVectorSearchExactRecall(t *testing.T) {
	dir := t.TempDir()
	st, err := vector.Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	vecs := []vector.Vector{
		{ID: "chunk-a", Values: []float32{1, 0, 0, 0}},
		{ID: "chunk-b", Values: []float32{0, 1, 0, 0}},
		{ID: "chunk-c", Values: []float32{0.5, 0.5, 0.5, 0.5}},
	}
	if err := st.Rebuild(vecs, vector.SourceInfo{SourceTxID: "tx-1", CorpusFingerprint: "fp-1"}); err != nil {
		t.Fatal(err)
	}
	for _, v := range vecs {
		hits, err := st.Search(v.Values, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(hits) != 1 || hits[0].ID != v.ID {
			t.Fatalf("query %s: got %+v, want top-1 %s", v.ID, hits, v.ID)
		}
		if hits[0].Score < 0.9999 {
			t.Fatalf("query %s: self-score %f, want ~1.0", v.ID, hits[0].Score)
		}
	}
	// topK wider than the corpus returns the whole corpus, best first.
	hits, err := st.Search([]float32{1, 0, 0, 0}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 3 || hits[0].ID != "chunk-a" {
		t.Fatalf("wide topK: got %+v", hits)
	}
}

// T6 RED: quarantine. Dim-mismatched, NaN/Inf, and empty-ID vectors are
// rejected into the reject log while the store keeps serving last-good.
func TestVectorQuarantineServesLastGood(t *testing.T) {
	dir := t.TempDir()
	st, err := vector.Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	good := []vector.Vector{{ID: "chunk-a", Values: []float32{1, 0, 0}}}
	if err := st.Rebuild(good, vector.SourceInfo{SourceTxID: "tx-1"}); err != nil {
		t.Fatal(err)
	}
	bad := []vector.Vector{
		{ID: "chunk-bad-dim", Values: []float32{1, 0}},            // dim mismatch
		{ID: "", Values: []float32{1, 0, 0}},                      // empty ID
		{ID: "chunk-nan", Values: []float32{1, 0, float32NaN()}},  // NaN
		{ID: "chunk-inf", Values: []float32{1, 0, float32Inf(1)}}, // +Inf
		{ID: "chunk-ok", Values: []float32{0, 1, 0}},              // good, same batch
	}
	if err := st.Rebuild(append(good, bad...), vector.SourceInfo{SourceTxID: "tx-2"}); err != nil {
		t.Fatal(err)
	}
	rej := st.Rejected()
	if len(rej) != 4 {
		t.Fatalf("rejected = %d, want 4: %+v", len(rej), rej)
	}
	// Last-good + new-good still serve: chunk-a and chunk-ok searchable.
	for _, id := range []string{"chunk-a", "chunk-ok"} {
		found := false
		hits, err := st.Search(mustVec(id), 5)
		if err != nil {
			t.Fatal(err)
		}
		for _, h := range hits {
			if h.ID == id {
				found = true
			}
		}
		if !found {
			t.Fatalf("id %s missing after quarantine batch: %+v", id, hits)
		}
	}
	// Single Add of a bad vector fails closed with a typed refusal and
	// leaves stored data and counts untouched.
	nBefore := st.Manifest().Count
	if err := st.Add("bad-single", []float32{1, 2}); err == nil {
		t.Fatal("Add dim mismatch: want error, got nil")
	}
	if got := st.Manifest().Count; got != nBefore {
		t.Fatalf("count after refused Add = %d, want %d", got, nBefore)
	}
	if len(st.Rejected()) != 5 {
		t.Fatalf("rejected after refused Add = %d, want 5", len(st.Rejected()))
	}
}

// T6 RED: atomic swap. A staged gen N+1 abandoned before the pointer
// swap (crash) leaves readers on gen N; a tampered stage fails closed
// on commit with gen N still serving.
func TestVectorAtomicSwapCrashStaysOnN(t *testing.T) {
	dir := t.TempDir()
	st, err := vector.Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	gen1 := []vector.Vector{{ID: "chunk-a", Values: []float32{1, 0, 0}}}
	if err := st.Rebuild(gen1, vector.SourceInfo{SourceTxID: "tx-1"}); err != nil {
		t.Fatal(err)
	}
	if got := st.Manifest().Gen; got != 1 {
		t.Fatalf("gen after first rebuild = %d, want 1", got)
	}
	// Crash before pointer swap: stage gen 2, never commit.
	gen2 := []vector.Vector{{ID: "chunk-b", Values: []float32{0, 1, 0}}}
	staged, err := st.Stage(gen2, vector.SourceInfo{SourceTxID: "tx-2"})
	if err != nil {
		t.Fatal(err)
	}
	_ = staged
	// Readers still on gen 1.
	if got := st.Manifest().Gen; got != 1 {
		t.Fatalf("gen after abandoned stage = %d, want 1", got)
	}
	hits, err := st.Search([]float32{1, 0, 0}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ID != "chunk-a" {
		t.Fatalf("post-crash search: got %+v, want [chunk-a]", hits)
	}
	// Tampered stage fails closed on commit; gen 1 still serves.
	staged2, err := st.Stage(gen2, vector.SourceInfo{SourceTxID: "tx-2"})
	if err != nil {
		t.Fatal(err)
	}
	if err := tamperFile(staged2.FilePath()); err != nil {
		t.Fatal(err)
	}
	if err := st.Commit(staged2); err == nil {
		t.Fatal("Commit tampered stage: want error, got nil")
	}
	if got := st.Manifest().Gen; got != 1 {
		t.Fatalf("gen after refused commit = %d, want 1", got)
	}
	// Clean stage + commit advances the generation.
	staged3, err := st.Stage(gen2, vector.SourceInfo{SourceTxID: "tx-2"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Commit(staged3); err != nil {
		t.Fatal(err)
	}
	if got := st.Manifest().Gen; got != 2 {
		t.Fatalf("gen after commit = %d, want 2", got)
	}
}

// T6 RED: checksum-before-use. A vec file whose bytes no longer match
// the manifest hash fails closed on open; the in-memory last-good keeps
// serving in the meantime (proven by the pre-tamper handle).
func TestVectorChecksumBeforeUse(t *testing.T) {
	dir := t.TempDir()
	st, err := vector.Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Rebuild(
		[]vector.Vector{{ID: "chunk-a", Values: []float32{1, 0, 0}}},
		vector.SourceInfo{SourceTxID: "tx-1"},
	); err != nil {
		t.Fatal(err)
	}
	activeFile := st.ActiveFile()
	raw, err := os.ReadFile(activeFile)
	if err != nil {
		t.Fatal(err)
	}
	// In-memory handle still serves last-good.
	hits, err := st.Search([]float32{1, 0, 0}, 1)
	if err != nil || len(hits) != 1 {
		t.Fatalf("last-good search before reopen: %+v, %v", hits, err)
	}
	// Tamper one byte on disk, then reopen: must fail closed.
	raw[len(raw)-1] ^= 0xFF
	if err := os.WriteFile(activeFile, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := vector.Open(dir, nil); err == nil {
		t.Fatal("Open tampered vec file: want error, got nil")
	}
}

// T6 RED: rebuild carries gen + source linkage. Rebuild bumps the
// generation, records source_tx_id and corpus fingerprint, and exposes
// them in the manifest.
func TestVectorRebuildGenAndSource(t *testing.T) {
	dir := t.TempDir()
	st, err := vector.Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	mk := func(id string, v float32) vector.Vector {
		return vector.Vector{ID: id, Values: []float32{v, 1 - v, 0}}
	}
	if err := st.Rebuild([]vector.Vector{mk("a", 1)},
		vector.SourceInfo{SourceTxID: "tx-1", CorpusFingerprint: "fp-1"}); err != nil {
		t.Fatal(err)
	}
	if err := st.Rebuild([]vector.Vector{mk("a", 1), mk("b", 0)},
		vector.SourceInfo{SourceTxID: "tx-2", CorpusFingerprint: "fp-2"}); err != nil {
		t.Fatal(err)
	}
	m := st.Manifest()
	if m.Gen != 2 || m.Count != 2 {
		t.Fatalf("manifest = %+v, want gen 2 count 2", m)
	}
	if m.SourceTxID != "tx-2" || m.CorpusFingerprint != "fp-2" {
		t.Fatalf("manifest source linkage = %+v", m)
	}
}

// T6 RED: reader pinning. A pinned snapshot survives a swap: it keeps
// searching the old generation after Rebuild moves the store forward.
func TestVectorReaderPinningAcrossSwap(t *testing.T) {
	dir := t.TempDir()
	st, err := vector.Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Rebuild([]vector.Vector{
		{ID: "chunk-a", Values: []float32{1, 0}},
	}, vector.SourceInfo{SourceTxID: "tx-1"}); err != nil {
		t.Fatal(err)
	}
	snap := st.Pin()
	defer snap.Release()
	if err := st.Rebuild([]vector.Vector{
		{ID: "chunk-b", Values: []float32{0, 1}},
	}, vector.SourceInfo{SourceTxID: "tx-2"}); err != nil {
		t.Fatal(err)
	}
	if got := st.Manifest().Gen; got != 2 {
		t.Fatalf("store gen = %d, want 2", got)
	}
	// Pinned reader still sees gen 1.
	hits, err := snap.Search([]float32{1, 0}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ID != "chunk-a" {
		t.Fatalf("pinned search: got %+v, want [chunk-a]", hits)
	}
	// Live store sees gen 2.
	hits, err = st.Search([]float32{0, 1}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ID != "chunk-b" {
		t.Fatalf("live search: got %+v, want [chunk-b]", hits)
	}
}

// T6 RED: signed manifest. A deterministic test-key signature verifies;
// tampering fails; unsigned stores carry the explicit unsigned marker.
func TestVectorSignedManifest(t *testing.T) {
	var seed [32]byte
	for i := range seed {
		seed[i] = byte(i + 1)
	}
	signer := vector.NewEphemeralSigner(seed)
	dir := t.TempDir()
	st, err := vector.Open(dir, signer)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Rebuild([]vector.Vector{
		{ID: "chunk-a", Values: []float32{1, 0}},
	}, vector.SourceInfo{SourceTxID: "tx-1"}); err != nil {
		t.Fatal(err)
	}
	if st.Manifest().KeyID == "unsigned" {
		t.Fatal("signed store manifest carries unsigned marker")
	}
	if err := st.VerifySignature(); err != nil {
		t.Fatalf("VerifySignature on fresh signed manifest: %v", err)
	}
	// Reopen with the same key: signature still verifies.
	st2, err := vector.Open(dir, signer)
	if err != nil {
		t.Fatal(err)
	}
	if err := st2.VerifySignature(); err != nil {
		t.Fatalf("VerifySignature after reopen: %v", err)
	}
	// Unsigned store: explicit marker, no signature.
	udir := t.TempDir()
	ust, err := vector.Open(udir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := ust.Rebuild([]vector.Vector{
		{ID: "chunk-a", Values: []float32{1, 0}},
	}, vector.SourceInfo{}); err != nil {
		t.Fatal(err)
	}
	if ust.Manifest().KeyID != "unsigned" {
		t.Fatalf("unsigned manifest KeyID = %q, want unsigned", ust.Manifest().KeyID)
	}
}

// T6 RED: file-backed keys round trip (0600 seed file); wrong key fails.
func TestVectorFileBackedKeys(t *testing.T) {
	dir := t.TempDir()
	seedPath := filepath.Join(dir, "vec.seed")
	if err := vector.GenerateSeedFile(seedPath); err != nil {
		t.Fatal(err)
	}
	signer, err := vector.LoadSigner(seedPath)
	if err != nil {
		t.Fatal(err)
	}
	msg := []byte("manifest-core-bytes")
	sig := signer.Sign(msg)
	if !signer.Verify(msg, sig) {
		t.Fatal("own signature does not verify")
	}
	if signer.Verify([]byte("tampered"), sig) {
		t.Fatal("tampered message verifies: want failure")
	}
	other, err := vector.LoadSigner(seedPath)
	if err != nil {
		t.Fatal(err)
	}
	if !other.Verify(msg, sig) {
		t.Fatal("reloaded signer does not verify")
	}
}

// T6 fix R3-001: sequential Pins mint independent handles. Releasing each
// exactly once must not panic; double Release of the SAME handle still
// fails closed with a panic.
func TestVectorDoublePinIndependentRelease(t *testing.T) {
	dir := t.TempDir()
	st, err := vector.Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Rebuild([]vector.Vector{
		{ID: "chunk-a", Values: []float32{1, 0}},
		{ID: "chunk-ok", Values: []float32{0, 1}},
	}, vector.SourceInfo{SourceTxID: "tx-1"}); err != nil {
		t.Fatal(err)
	}
	a := st.Pin()
	b := st.Pin()
	if a == b {
		t.Fatal("Pin returned shared handle; want independent handles")
	}
	if _, err := a.Search([]float32{1, 0}, 5); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Search([]float32{0, 1}, 5); err != nil {
		t.Fatal(err)
	}
	a.Release()
	b.Release() // must not panic: independent handles
}

func TestVectorSameHandleDoubleReleasePanics(t *testing.T) {
	dir := t.TempDir()
	st, err := vector.Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Rebuild([]vector.Vector{
		{ID: "chunk-a", Values: []float32{1, 0}},
	}, vector.SourceInfo{SourceTxID: "tx-1"}); err != nil {
		t.Fatal(err)
	}
	snap := st.Pin()
	snap.Release()
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic on double Release of same handle")
		}
	}()
	snap.Release()
}
