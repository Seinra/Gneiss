// Package history implements record versioning, per-record chunk
// manifests, and the watermark-2 expiry sweep (T5, S1-S3) on top of the
// gneiss engine.
//
// Layout decision (why a package, not root files): history rides beside
// TTL and chunk state (the T4 follow-up note in chunks/chunks.go assigns
// T5 the record->chunks manifest, TTL interplay, and the rebuild/verifier
// story), and it needs both the engine API and the chunks package. A root
// file cannot import chunks (chunks imports the root: cycle), while a
// separate package reuses the public Tx API only — same precedent as
// chunks/, index/, and records/. The engine files stay additive: fts.go
// and ttl.go grow new paths, none rewritten.
//
// Buckets per record namespace <ns> (flat top-level buckets, no engine
// changes; precedent: the _idx_ flat buckets and the chunks _chunk_
// buckets — flat wins here because history keys carry fixed-width
// sequences with no escaping needs):
//
//	_history_<ns>     <id>/<seq:10-digit> -> marshaled records.Record.
//	_history_exp_<ns> <id> -> expiry UnixNano BE (8 bytes, watermark-1 mark).
//	_manifest_<ns>    <record key> -> schemaVersion + ordered chunk IDs.
//
// No background goroutines: single-writer discipline, the caller invokes
// SweepExpired on its own write tx. History writes are explicit — the
// engine write path is untouched; the application (or the ExpireHook
// wired into SweepDomain) calls Append.
package history
