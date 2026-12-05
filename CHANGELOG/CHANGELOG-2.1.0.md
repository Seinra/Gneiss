<hr>

## v2.1.0

### Gneiss
- Schema versioning: `_meta` bucket with semver `schema_version`
  (absent reads as `0.0.0`) + fail-closed `Upgrade` chain over a global
  `RegisterSchemaUpgrade` registry (additive; downgrade = restore backup).
- Append-only log with hash chain: `DB.Append` (auto-seq) and `DB.AppendAt`
  (idempotent replay) returning the sequence; `ErrSeqConflict` matches both
  `errors.Is(err, ErrSeqConflict)` and `errors.Is(err, ErrCASConflict)`;
  per-record `prevHash || hash || payload` with `VerifyAppendChain`.
- Native per-key TTL: `PutWithTTL`/`SetExpiry`/`ClearExpiry`/`GetLive`/
  `GetExpiry`/`SeekLivePrefix` + explicit batched `SweepTTL` (no background
  sweeper; additive sidecar buckets, values byte-identical, no migration).
- Secondary indexes: `CreateIndex`/`PutIndexed`/`DeleteIndexed`/
  `SeekIndex` + `RegisterExtract` registry and rebuild path (additive
  `_idx_*` buckets, application-maintained like FTS, no migration).
- Backup runbook + mmap policy docs (`README.md`, `cmd/gneiss/README.md`):
  hot full recipe, manual WAL-retain incremental procedure, checkpoint
  discipline, and the `MaxSize`/`NoSync`/`InitialMmapSize` table including
  the Windows resize rule (docs only).

<hr>
