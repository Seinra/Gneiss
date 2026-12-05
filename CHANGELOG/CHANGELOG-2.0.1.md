<hr>

## v2.0.1

### Gneiss
- Export Spanish stemmer for Astrin T2.

Additive: new public `gneiss.StemSpanish(word string) string` — thin wrapper
over the vendored Snowball stemmer (`internal/stem/spanish`, not importable
from outside the module). Folds input with `strings.ToLower`, so raw tokens
are accepted; `""` stems to `""`. Pure function: deterministic, no mutable
global state (Snowball tables are read-only), no errors possible.

<hr>
