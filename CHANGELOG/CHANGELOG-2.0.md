<hr>

## v2.0.0

### Gneiss
- [Drop array freelist backend; hashmap is the only backend](https://github.com/Seinra/Gneiss/pull/69)

**BREAKING:** removes `Options.FreelistType`, `DB.FreelistType`, the
`FreelistArrayType`/`FreelistMapType` constants and the `bench --freelist-type`
flag. CI and bench now run a single backend leg.

On-disk format is unchanged (shared freelist codec) — no migration needed:
existing databases open normally under the hashmap backend. Corrupt freelist
data is still rejected at open with an error (never a panic), including under
`BBOLT_VERIFY=all`.

<hr>
