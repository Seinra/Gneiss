<hr>

## v2.2.0

### Gneiss
- Bulk writes: `DB.BulkPut` (one Tx per N rows) and `DB.BulkPutNoSync`
  (same, inside an explicit NoSync batch); `WithNoSyncWindow` scopes a
  NoSync window with defer-restore plus a mandatory durable epilogue
  (data Sync + WAL sync + CheckpointWAL), fail-closed on active writer.
  `Commit()==nil` under NoSync is explicitly NOT durable.
- Opt-in tuning knobs (defaults untouched): `Options.MaxReleaseBatch`,
  `Options.AllocSize`, `DB.CheckpointIfNeeded(threshold)`, and named
  append-only `FillPercent` presets (`AppendOnlyFillPercent=0.9`,
  `AppendOnlyDenseFillPercent=0.95`; default stays 0.5).
- Checkpoint-vs-writer race closed: `CheckpointWAL` holds `metalock` over
  check+snapshot+truncate (fail closed or wait, never truncate under a
  live writer); racing overlap pinned by test.
- Importer Load frozen as bare Put + deferred Reindex (no per-row fan-out),
  TTL opt-in per row; pinned by tests.
- `Options.NoSync` marked `Deprecated` (still honored): new enablings are
  blocked by the `nosync-guard` ast-grep rule wired into CI; use the
  scoped window instead.

<hr>
