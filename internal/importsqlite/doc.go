// Package importsqlite implements the generic SQLite→Gneiss importer:
// SQL-text dump parsing, sqlrite CSV/JSON legs, declarative mapping,
// chunked Batch loading, Reindex* rebuild, and count/spot/sidecar
// verification.
//
// Input contract. Canonical input is sqlite3 CLI `.dump` SQL
// text: schema lines plus per-table INSERT INTO ... VALUES(...) rows in
// MODE_Insert quoting, plus the tolerated preamble
// (PRAGMA writable_schema=ON, ANALYZE sqlite_schema, the
// sqlite_sequence repopulation). The turso dialect adds a CREATE TYPE
// preamble and __turso_* internal objects, both skipped. The sqlrite
// legs (no .dump exists there) are header+rows CSV or JSON-lines rows
// plus a DDL sidecar file from SELECT sql FROM sqlrite_master.
// Dialect selection: an explicit --dialect always wins, and a wrong
// explicit dialect fails closed at parse time, never mis-loads. With
// no explicit dialect (empty ImportOptions.Dialect, the CLI default),
// Load auto-detects sqlite vs turso from the first non-empty dump
// line via DetectDialect, reading at most a bounded sniff: IO or
// oversize failures surface as errors, never a silent sqlite
// fallback, and an empty file (no first line) detects as sqlite.
// The sqlrite legs stay explicit-only: auto together with
// --schema/--table fails closed.
//
// Mapping. Convention first: one bucket per table, row key from
// the preserve-rowid column, the declared key column, the DDL
// INTEGER PRIMARY KEY column, else 1-based dump order, encoded
// fixed-width big-endian with the sign bit flipped so keys sort
// numerically. Values are JSON objects in column order with BLOBs
// tagged {"$blob": base64}. The --map JSON file declares renames, key
// columns, secondary indexes, FTS indexes, and TTL columns; it never
// invents extractors (the code ships here) and supports JSON only,
// because YAML would need a new dependency.
//
// Loading. Two streaming passes (schema, then chunked rows); only
// the current chunk sits in RAM. Commits go through db.Batch with an
// idempotent pure-Put fn, sized by the Compact txMaxSize byte rule.
// Data rows use bare Put during the load (a pinned test proves bare Put
// leaves _idx_*/_fts_* sidecars untouched); only rows whose TTLForRow
// reports hasTTL use PutWithTTL, row by row opt-in (pinned test: a row
// without TTL is exactly one bare Put with no __ttl_* sidecars). Never
// PutIndexed/FTSIndex per row: fan-out is deferred to Reindex.
// Declare only secondary/FTS indexes in real use: each declared index
// costs one Reindex pass plus permanent _idx_*/_fts_* sidecar bytes, so
// an unused index is pure write amplification — prune secondaries to
// real use. Never index a BLOB column: secondary extraction fails
// closed at Reindex before mutating (pinned test, codec unchanged),
// and FTS skips blob values (no tokenizable text). Resume is re-run:
// Put overwrites and Reindex rebuilds, so no checkpoint sidecar
// exists; --skip-rows fast-forwards while keeping dump-ordinal keys
// stable.
//
// Reindex + verify. One write tx per declared index: ReindexIndex
// for secondary indexes, ReindexFTSClear plus per-row FTSIndex for FTS
// (tokenizer version mismatch aborts fail-closed). Verification mirrors
// verifyCompact: tx.Check clean, per-bucket counts equal to parsed
// counts, deterministic reservoir spot re-Get byte comparison, and the
// read-only verifiers VerifyTTL/VerifyIndex. Mismatches fail closed;
// data is left as-is, never auto-repaired (no auto-maintenance, no query
// language, no planner, no background work).
package importsqlite
