package gneiss

import (
	"strings"

	spanish "github.com/Seinra/gneiss/v2/internal/stem/spanish"
)

// StemSpanish stems a single Spanish token with the vendored Snowball
// stemmer (internal/stem/spanish) and returns the stem.
//
// It folds the input with strings.ToLower first, so callers can pass raw
// tokens (accents intact, never ASCII-folded before stemming — same contract
// as the FTS tokenizer). This is the Astrin-facing export seam for T2:
// internal/stem is not importable from outside the module, so this thin
// wrapper is the only public entry point to the stemmer.
func StemSpanish(word string) string {
	return spanish.StemWord(strings.ToLower(word))
}
