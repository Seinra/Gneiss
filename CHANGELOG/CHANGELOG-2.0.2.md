<hr>

## v2.0.2

### Gneiss
- Adopt `/v2` module path (`github.com/Seinra/gneiss/v2`) so v2 tags satisfy
  Go Semantic Import Versioning and resolve over the network without replace
  directives. This release supersedes the retracted `v2.0.0`/`v2.0.1` tags,
  which pointed at pre-`/v2` trees and could not be required.
- Drop array freelist backend; hashmap is the only backend (**BREAKING:**
  removes `Options.FreelistType`, `DB.FreelistType`, the
  `FreelistArrayType`/`FreelistMapType` constants and the
  `bench --freelist-type` flag; CI and bench run a single backend leg).
  On-disk format unchanged (shared freelist codec) — no migration needed.
- Export Spanish stemmer: new public `gneiss.StemSpanish(word string) string`
  (additive) — thin wrapper over the vendored Snowball stemmer; folds input
  with `strings.ToLower`; `""` stems to `""`; pure function.

<hr>
