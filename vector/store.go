// Store: the exact Index backend with atomic double-buffer swap,
// reader pinning, quarantine, and signed versioned manifests.
//
// Mutation model (single-writer, no goroutines anywhere): every change
// — Add or Rebuild — stages a full gen N+1 vec file plus a signed
// manifest, then Commit verifies (checksum, signature, decode) and
// swaps the active pointer with an atomic file rename. A crash between
// Stage and Commit, or a refused Commit, leaves gen N live: readers
// never observe a half-written generation.
//
// Reader pinning: Pin returns a Snapshot bound to the generation that
// was active at pin time with refcounting; a later swap retires (never
// mutates) the old snapshot, so pinned readers keep searching N while
// the live store serves N+1. Release drops the reference.
//
// Quarantine: inputs refused at Stage/Add time (empty ID, dim
// mismatch, NaN/Inf/zero-norm) are appended to the in-memory reject
// log (plus a best-effort reject.log line) and skipped; the commit
// still lands the good vectors, so the store always serves last-good.
// A batch with zero good vectors fails closed with the first refusal
// and commits nothing.
package vector

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// Index is the vector sidecar seam: exact search over chunk-level IDs,
// atomic rebuilds, and manifest/reject observability.
type Index interface {
	Add(id string, vec []float32) error
	Search(query []float32, topK int) ([]Hit, error)
	Stage(src []Vector, info SourceInfo) (*Pending, error)
	Commit(p *Pending) error
	Rebuild(src []Vector, info SourceInfo) error
	Manifest() Manifest
	ActiveFile() string
	Rejected() []Rejected
	Pin() *Snapshot
	VerifySignature() error
}

// Pending is a staged gen N+1: fully written, checksummed, and signed,
// but not yet live. Abandoning it (no Commit) is the crash path — the
// store stays on gen N.
type Pending struct {
	gen      int
	manifest Manifest
	file     string
	store    *Store
}

// FilePath exposes the staged vec file (tests tamper it to prove the
// commit path fails closed).
func (p *Pending) FilePath() string { return p.file }

// Snapshot is a pinned read view of one generation.
type Snapshot struct {
	vecs     []Vector
	dim      int
	gen      int
	store    *Store
	released bool
}

// Search runs exact top-K cosine search over the pinned generation.
func (s *Snapshot) Search(query []float32, topK int) ([]Hit, error) {
	return searchVecs(s.vecs, s.dim, query, topK)
}

// Release drops the pin. Double release fails closed.
func (s *Snapshot) Release() {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	if s.released {
		panic("vector: double Release of pinned snapshot")
	}
	s.released = true
	s.store.unpinLocked(s)
}

// Store is the file-backed exact Index.
type Store struct {
	mu       sync.Mutex
	dir      string
	signer   Signer
	active   *Snapshot
	manifest Manifest
	rejected []Rejected
	refs     map[int]int // generation -> live Pin handles; Pin mints a fresh handle per call
	pins     int
}

// Open opens (or creates) the sidecar directory. A missing pointer
// file means an empty gen-0 store. A present pointer is verified:
// version pin, checksum-before-use of the vec file, and signature when
// the manifest carries one (a signed manifest with a nil signer fails
// closed with ErrNeedSigner).
func Open(dir string, signer Signer) (*Store, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, fmt.Errorf("vector: open dir: %w", err)
	}
	// Best-effort cleanup of abandoned stages from a crashed writer.
	left, _ := filepath.Glob(filepath.Join(dir, "stage_*.vec.tmp"))
	for _, f := range left {
		_ = os.Remove(f)
	}
	s := &Store{dir: dir, signer: signer, refs: make(map[int]int)}
	raw, err := os.ReadFile(pointerPath(dir))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.active = &Snapshot{store: s}
			s.manifest = Manifest{Version: ManifestVersion, KeyID: UnsignedKeyID}
			return s, nil
		}
		return nil, fmt.Errorf("vector: open pointer: %w", err)
	}
	var m Manifest
	if err := m.UnmarshalCanonical(raw); err != nil {
		return nil, err
	}
	if m.Version != ManifestVersion {
		return nil, fmt.Errorf("%w: manifest version %d", ErrCorrupt, m.Version)
	}
	if m.Signature != "" {
		if signer == nil {
			return nil, fmt.Errorf("%w: gen %d", ErrNeedSigner, m.Gen)
		}
		if err := verifyManifest(m, signer); err != nil {
			return nil, err
		}
	}
	vecs, dim, err := loadVecFile(filepath.Join(dir, vecFileName(m.Gen)), m.FileHash)
	if err != nil {
		return nil, err
	}
	if dim != m.Dim || len(vecs) != m.Count {
		return nil, fmt.Errorf("%w: header/manifest drift", ErrCorrupt)
	}
	s.active = &Snapshot{vecs: vecs, dim: dim, gen: int(m.Gen), store: s}
	s.manifest = m
	return s, nil
}

// Manifest returns the active generation envelope.
func (s *Store) Manifest() Manifest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.manifest
}

// ActiveFile returns the live vec file path.
func (s *Store) ActiveFile() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return filepath.Join(s.dir, vecFileName(s.manifest.Gen))
}

// Rejected returns the quarantine log (copy).
func (s *Store) Rejected() []Rejected {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Rejected(nil), s.rejected...)
}

// Pin pins the active generation for reading across swaps. Each call
// mints a fresh handle sharing the generation's vectors, so sequential
// Pins release independently; double Release of the SAME handle panics.
func (s *Store) Pin() *Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := *s.active
	s.refs[snap.gen]++
	s.pins++
	return &snap
}

func (s *Store) unpinLocked(snap *Snapshot) {
	if n, ok := s.refs[snap.gen]; ok {
		if n <= 1 {
			delete(s.refs, snap.gen)
		} else {
			s.refs[snap.gen] = n - 1
		}
	}
}

// Search runs exact top-K cosine search over the active generation.
func (s *Store) Search(query []float32, topK int) ([]Hit, error) {
	s.mu.Lock()
	vecs, dim := s.active.vecs, s.active.dim
	s.mu.Unlock()
	return searchVecs(vecs, dim, query, topK)
}

func searchVecs(vecs []Vector, dim int, query []float32, topK int) ([]Hit, error) {
	if topK <= 0 || len(vecs) == 0 {
		return nil, nil
	}
	nq, err := Normalize(query)
	if err != nil {
		return nil, fmt.Errorf("vector: query: %w", err)
	}
	if len(nq) != dim {
		return nil, fmt.Errorf("%w: query dim %d, store dim %d", ErrDimMismatch, len(nq), dim)
	}
	hits := make([]Hit, 0, len(vecs))
	for _, v := range vecs {
		hits = append(hits, Hit{ID: v.ID, Score: cosine(nq, v.Values)})
	}
	sort.Slice(hits, func(i, j int) bool {
		if hits[i].Score == hits[j].Score {
			return hits[i].ID < hits[j].ID
		}
		return hits[i].Score > hits[j].Score
	})
	if len(hits) > topK {
		hits = hits[:topK]
	}
	return hits, nil
}

// Add indexes one vector through the atomic swap path: a refused input
// is quarantined (typed error + reject log) with stored data and
// counts untouched.
func (s *Store) Add(id string, vec []float32) error {
	norm, rej, err := checkOne(id, vec, s.currentDim())
	if err != nil {
		s.quarantine(rej)
		return err
	}
	s.mu.Lock()
	cur := append([]Vector(nil), s.active.vecs...)
	info := SourceInfo{SourceTxID: s.manifest.SourceTxID, CorpusFingerprint: ""}
	s.mu.Unlock()
	next := append(cur, Vector{ID: id, Values: norm})
	staged, err := s.Stage(next, info)
	if err != nil {
		return err
	}
	return s.Commit(staged)
}

func (s *Store) currentDim() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active.dim
}

// checkOne validates a single input against the target dim (0 = unset,
// takes the input dim).
func checkOne(id string, vec []float32, dim int) ([]float32, Rejected, error) {
	if id == "" {
		return nil, Rejected{Reason: "empty-id"},
			fmt.Errorf("%w: empty id", ErrEmptyID)
	}
	if dim != 0 && len(vec) != dim {
		return nil, Rejected{ID: id, Reason: "dim-mismatch"},
			fmt.Errorf("%w: id %q dim %d, want %d", ErrDimMismatch, id, len(vec), dim)
	}
	norm, err := Normalize(vec)
	if err != nil {
		return nil, Rejected{ID: id, Reason: "bad-value"},
			fmt.Errorf("vector: id %q: %w", id, err)
	}
	return norm, Rejected{}, nil
}

func (s *Store) quarantine(r Rejected) {
	s.mu.Lock()
	s.rejected = append(s.rejected, r)
	s.mu.Unlock()
	// Best-effort operational line; the in-memory log is the contract.
	if f, err := os.OpenFile(rejectLogPath(s.dir), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600); err == nil {
		raw, _ := json.Marshal(r)
		_, _ = f.Write(append(raw, '\n'))
		_ = f.Close()
	}
}

// Stage validates src (quarantining bad inputs), writes gen N+1, and
// returns it uncommitted: abandoning the Pending is the crash path.
func (s *Store) Stage(src []Vector, info SourceInfo) (*Pending, error) {
	s.mu.Lock()
	dim := s.active.dim
	gen := s.manifest.Gen
	s.mu.Unlock()
	good := make([]Vector, 0, len(src))
	target := dim
	for _, v := range src {
		norm, rej, err := checkOne(v.ID, v.Values, target)
		if err != nil {
			s.quarantine(rej)
			continue
		}
		if target == 0 {
			target = len(v.Values)
		}
		good = append(good, Vector{ID: v.ID, Values: norm})
	}
	if len(good) == 0 {
		return nil, fmt.Errorf("vector: stage: %w: no valid vectors", ErrCorrupt)
	}
	next := gen + 1
	stagedPath := filepath.Join(s.dir, stageFileName(next))
	hash, err := writeVecFile(stagedPath, good, target)
	if err != nil {
		return nil, err
	}
	fp := info.CorpusFingerprint
	if fp == "" {
		fp = fingerprintVecs(good)
	}
	m := Manifest{
		Version:           ManifestVersion,
		Gen:               next,
		SourceTxID:        info.SourceTxID,
		CorpusFingerprint: fp,
		FileHash:          hash,
		Dim:               target,
		Count:             len(good),
		KeyID:             UnsignedKeyID,
	}
	s.mu.Lock()
	signer := s.signer
	s.mu.Unlock()
	if signer != nil {
		m.KeyID = signer.KeyID()
		sb, err := signingBytes(m)
		if err != nil {
			_ = os.Remove(stagedPath)
			return nil, err
		}
		m.Signature = encodeSig(signer.Sign(sb))
	}
	return &Pending{gen: int(next), manifest: m, file: stagedPath, store: s}, nil
}

// Commit verifies the staged generation (checksum, signature, decode)
// and swaps the active pointer atomically. Any failure leaves gen N
// live and serving.
func (s *Store) Commit(p *Pending) error {
	if p == nil || p.store != s {
		return fmt.Errorf("%w: foreign stage", ErrCorrupt)
	}
	vecs, dim, err := loadVecFile(p.file, p.manifest.FileHash)
	if err != nil {
		return fmt.Errorf("vector: commit refused: %w", err)
	}
	if dim != p.manifest.Dim || len(vecs) != p.manifest.Count {
		return fmt.Errorf("%w: commit header/manifest drift", ErrCorrupt)
	}
	if p.manifest.Signature != "" {
		s.mu.Lock()
		signer := s.signer
		s.mu.Unlock()
		if signer == nil {
			return fmt.Errorf("%w: staged gen %d", ErrNeedSigner, p.gen)
		}
		if err := verifyManifest(p.manifest, signer); err != nil {
			return fmt.Errorf("vector: commit refused: %w", err)
		}
	}
	final := filepath.Join(s.dir, vecFileName(p.manifest.Gen))
	if err := os.Rename(p.file, final); err != nil {
		return fmt.Errorf("vector: commit swap data: %w", err)
	}
	raw, err := p.manifest.CanonicalBytes()
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(s.dir, "active-*.tmp")
	if err != nil {
		return fmt.Errorf("vector: commit pointer write: %w", err)
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("vector: commit pointer write: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("vector: commit pointer sync: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("vector: commit pointer close: %w", err)
	}
	if err := os.Rename(tmpName, pointerPath(s.dir)); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("vector: commit pointer swap: %w", err)
	}
	s.mu.Lock()
	s.active = &Snapshot{vecs: vecs, dim: dim, gen: p.gen, store: s}
	s.manifest = p.manifest
	s.mu.Unlock()
	return nil
}

// Rebuild stages src and commits it: the atomic bulk path.
func (s *Store) Rebuild(src []Vector, info SourceInfo) error {
	staged, err := s.Stage(src, info)
	if err != nil {
		return err
	}
	return s.Commit(staged)
}

// VerifySignature verifies the active manifest signature. Unsigned
// manifests (explicit "unsigned" marker) verify trivially.
func (s *Store) VerifySignature() error {
	s.mu.Lock()
	m, signer := s.manifest, s.signer
	s.mu.Unlock()
	if m.Signature == "" {
		if m.KeyID == UnsignedKeyID {
			return nil
		}
		return fmt.Errorf("%w: key id without signature", ErrSignatureMismatch)
	}
	if signer == nil {
		return fmt.Errorf("%w: gen %d", ErrNeedSigner, m.Gen)
	}
	return verifyManifest(m, signer)
}

func verifyManifest(m Manifest, signer Signer) error {
	sb, err := signingBytes(m)
	if err != nil {
		return err
	}
	sig, err := decodeSig(m.Signature)
	if err != nil {
		return err
	}
	if !signer.Verify(sb, sig) {
		return fmt.Errorf("%w: gen %d", ErrSignatureMismatch, m.Gen)
	}
	return nil
}
