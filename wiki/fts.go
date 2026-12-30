package wiki

import (
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/index"
)

// ftsBucketSuffix separates the FTS index a namespace owns from
// the namespace itself. It is a fixed suffix distinct from
// pagesBucketSuffix (_pages) and linksBucketSuffix (_links), so
// the derivation is injective across kinds and across namespaces
// (the codegraph argument — see FTSIndexName).
const ftsBucketSuffix = "_fts"

// FTSIndexName derives the per-namespace FTS index name:
// namespace+"_fts". Pure derivation, no validation — operations
// validate through namespaceBuckets. The literal "<ns>_fts" name
// is reserved by this derivation: a caller using the substrate
// FTS directly in the same database must not choose that name
// for an unrelated index (the codegraph _edges reservation is
// the same convention).
//
// Collision argument (mirroring codegraph's edge-bucket proof
// and the substrate's ftsBucketNames derivation, which maps an
// index name X to the buckets _fts_<X>_terms, _fts_<X>_docs,
// _fts_<X>_cfg, and _fts_<X>_pos):
//
//   - Index names: _fts is a fixed suffix, so stripping it is
//     injective in the namespace within this kind. Across kinds,
//     a derived name ends in exactly one of _pages/_links/_fts —
//     equality between different kinds would require one string
//     to end in two distinct fixed suffixes, so no FTS index
//     name ever equals another namespace's pages/links bucket.
//   - Substrate buckets: with X = <ns>_fts, every substrate
//     bucket starts with the fixed "_fts_" prefix and ends in
//     exactly one of the pairwise-distinct fixed suffixes
//     _terms/_docs/_cfg/_pos, so the four bucket kinds never
//     equal each other, and stripping the fixed prefix+suffix
//     is injective in the namespace within a kind. A substrate
//     FTS bucket therefore never equals a <ns>_pages/_links
//     bucket of any namespace (it ends in a term suffix, never
//     in _pages/_links). It also never equals a history or
//     manifest bucket: those start with _history_/_manifest_,
//     FTS buckets start with _fts_, and namespaceBuckets refuses
//     the _history_/_manifest_-deriving namespaces outright.
func FTSIndexName(namespace string) []byte {
	return []byte(namespace + ftsBucketSuffix)
}

// RowIDForPath derives the substrate FTS rowid for a page path:
// FNV-1a 64 (hash/fnv) over the path bytes. The rowid is stable
// across replace-on-path (Path is the identity, D1), mirroring
// how the computed body hash gives PutPage a deterministic
// provenance value at the same byte cost.
//
// Collision bound: a 64-bit hash collides appreciably only near
// the birthday bound (~2^32 paths), orders of magnitude beyond
// per-namespace wiki scale — the accepted v1 bound, documented
// here rather than silently assumed. A collision would alias
// two paths' postings under one rowid; resolution through
// by_fts_rowid then returns the first decoded match (the
// findPageByPath precedent for duplicate identity rows). Because
// decode always computes this value, a stored row's rowid is
// never the caller-supplied zero sentinel: FTSRowID == 0 on a
// caller-constructed Page means "unset", never a real rowid.
func RowIDForPath(path string) uint64 {
	rowIDHash := fnv.New64a()
	rowIDHash.Write([]byte(path))
	return rowIDHash.Sum64()
}

// composedFTSText renders the single v1 FTS text for a page:
// Title, then the tags joined by spaces, then Body, newline
// separated. One composed index in v1 — no per-field weights;
// the producer's BM25 field weights stay consumer-side rerank
// over the resolved hits (D5).
func composedFTSText(page Page) string {
	return page.Title + "\n" + strings.Join(page.Tags, " ") + "\n" + page.Body
}

// ftsIndexableText adapts the composed text to the substrate's
// key bound: FTS term keys are bucket keys, so a single
// letter/number run longer than the engine key limit (a giant
// unbroken body token, say) can never be indexed and would fail
// the whole PutPage. Runs longer than the limit are segmented
// with a space separator at the limit; every run at or under the
// limit — all ordinary page text — passes through byte-identical,
// so the composed text above is what gets indexed. The run
// definition mirrors the substrate tokenizer's (unicode
// letter/number runes accumulate, everything else separates);
// only the length fence is wiki-side. The stored page itself is
// never altered: Body stays uncapped payload bytes (D2).
func ftsIndexableText(composed string) string {
	if len(composed) <= gneiss.MaxKeySize {
		return composed
	}
	var segmented strings.Builder
	segmented.Grow(len(composed) + len(composed)/gneiss.MaxKeySize + 1)
	tokenBytes := 0
	for byteIndex := 0; byteIndex < len(composed); {
		runeValue, runeBytes := utf8.DecodeRuneInString(composed[byteIndex:])
		if unicode.IsLetter(runeValue) || unicode.IsNumber(runeValue) {
			if tokenBytes+runeBytes > gneiss.MaxKeySize {
				segmented.WriteByte(' ')
				tokenBytes = 0
			}
			tokenBytes += runeBytes
		} else {
			tokenBytes = 0
		}
		segmented.WriteString(composed[byteIndex : byteIndex+runeBytes])
		byteIndex += runeBytes
	}
	return segmented.String()
}

// EnsureFTSIndex creates the namespace's FTS index
// (FTSIndexName) in tx, wrapping the substrate call with op
// "wiki-ensure-fts". Idempotent (CreateFTSIndex is): ensuring an
// existing index changes nothing. PutPage creates the index
// lazily in the same tx as the write, so EnsureFTSIndex is for
// consumers that want reads to see an empty index instead of a
// missing one before the first put.
//
// Validation mirrors PutPage: namespace shape fails with this
// package's sentinels before anything is read or written, a
// read tx fails with ErrTxNotWritable (checked BEFORE
// delegating), and an unregistered namespace fails with
// index.ErrNoSuchIndex before any substrate FTS call. Existing
// index state is never cleared here —
// reindexing (substrate ReindexFTSClear + re-put) stays an
// explicit consumer operation.
func EnsureFTSIndex(tx *gneiss.Tx, namespace string) error {
	const op = "wiki-ensure-fts"
	pagesBucket, _, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if !tx.Writable() {
		return gneiss.WrapE2(op, []byte(pagesBucket), nil, ErrTxNotWritable)
	}
	if _, declared := index.Lookup(pagesBucket, IndexByPath); !declared {
		return gneiss.WrapE2(op, []byte(pagesBucket), []byte(IndexByPath), index.ErrNoSuchIndex)
	}
	ftsName := FTSIndexName(namespace)
	if errCreate := tx.CreateFTSIndex(ftsName); errCreate != nil {
		return gneiss.WrapE2(op, []byte(pagesBucket), ftsName, errCreate)
	}
	return nil
}

// SearchHit is one FTS candidate resolved back to its live page.
// The substrate FTSResult carries exactly RowID and Score: the
// RowID is consumed by resolution here and surfaces on the Page
// as FTSRowID, so only Score — the substrate BM25 score, in
// substrate order — is carried alongside the page.
type SearchHit struct {
	Page  Page
	Score float64
}

// findPageByFTSRowID resolves the live record indexed under
// rowID through the by_fts_rowid index. Found=false means no
// live page carries the rowid (a clean miss, never an error at
// this layer). A corrupt payload decoded before the match fails
// closed, mirroring findPageByPath.
func findPageByFTSRowID(tx *gneiss.Tx, pagesBucket string, rowID uint64) (Page, bool, error) {
	keys, errSeek := tx.SeekRecordIndex([]byte(pagesBucket), []byte(IndexByFTSRowID), []byte(strconv.FormatUint(rowID, 10)))
	if errSeek != nil {
		return Page{}, false, errSeek
	}
	for key := range keys {
		rec, errGet := tx.GetRecord([]byte(pagesBucket), append([]byte(nil), key...))
		if errGet != nil {
			return Page{}, false, errGet
		}
		storedPage, errDecode := decodePagePayload(rec.Data)
		if errDecode != nil {
			return Page{}, false, errDecode
		}
		if storedPage.FTSRowID == rowID {
			return storedPage, true, nil
		}
	}
	return Page{}, false, nil
}

// resolveFTSHits resolves substrate results to live pages in
// substrate order (score descending, rowid ascending on ties) —
// never re-sorted here. A hit with no live page is corruption
// (only PutPage/DeletePage maintain the pairing, atomically), so
// it fails closed with ErrCorruptPage under the caller's op.
func resolveFTSHits(tx *gneiss.Tx, pagesBucket, op string, results []gneiss.FTSResult) ([]SearchHit, error) {
	hits := make([]SearchHit, 0, len(results))
	for _, result := range results {
		page, found, errResolve := findPageByFTSRowID(tx, pagesBucket, result.RowID)
		if errResolve != nil {
			return nil, gneiss.WrapE2(op, []byte(pagesBucket), []byte(IndexByFTSRowID), errResolve)
		}
		if !found {
			return nil, gneiss.WrapE2(op, []byte(pagesBucket), []byte(IndexByFTSRowID),
				fmt.Errorf("%w: fts rowid %d has no live page", ErrCorruptPage, result.RowID))
		}
		hits = append(hits, SearchHit{Page: page, Score: result.Score})
	}
	return hits, nil
}

// Search returns the live pages matching query over the composed
// Title+Tags+Body text, in substrate BM25 order (score
// descending, rowid ascending on ties) — the order is inherited,
// never re-sorted, and per-field weights/reranking stay
// consumer-side (D5). An empty or tokenless query returns an
// empty slice. Works in a read or write tx; the namespace must
// be Registered.
//
// Fail-closed edges, all wrapped under op "wiki-search": a
// namespace whose FTS index was never created propagates the
// substrate bucket-not-found sentinel (errors.Is reaches it;
// call EnsureFTSIndex or PutPage first), and an FTS hit with no
// live page fails with ErrCorruptPage.
func Search(tx *gneiss.Tx, namespace, query string) ([]SearchHit, error) {
	const op = "wiki-search"
	pagesBucket, _, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return nil, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if _, declared := index.Lookup(pagesBucket, IndexByPath); !declared {
		return nil, gneiss.WrapE2(op, []byte(pagesBucket), []byte(IndexByPath), index.ErrNoSuchIndex)
	}
	ftsName := FTSIndexName(namespace)
	results, errSearch := tx.FTSSearch(ftsName, query)
	if errSearch != nil {
		return nil, gneiss.WrapE2(op, []byte(pagesBucket), ftsName, errSearch)
	}
	return resolveFTSHits(tx, pagesBucket, op, results)
}

// SearchPhrase returns the live pages where every token of
// phrase occurs in consecutive positions of the composed
// Title+Tags+Body text, in substrate BM25 order (same ranking
// inputs as Search, restricted to the phrase tokens). Works in
// a read or write tx; the namespace must be Registered. The
// fail-closed edges mirror Search, under op
// "wiki-search-phrase": a missing FTS index propagates the
// substrate bucket-not-found sentinel through the wrap, and a
// hit with no live page fails with ErrCorruptPage.
func SearchPhrase(tx *gneiss.Tx, namespace, phrase string) ([]SearchHit, error) {
	const op = "wiki-search-phrase"
	pagesBucket, _, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return nil, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if _, declared := index.Lookup(pagesBucket, IndexByPath); !declared {
		return nil, gneiss.WrapE2(op, []byte(pagesBucket), []byte(IndexByPath), index.ErrNoSuchIndex)
	}
	ftsName := FTSIndexName(namespace)
	results, errSearch := tx.FTSSearchPhrase(ftsName, phrase)
	if errSearch != nil {
		return nil, gneiss.WrapE2(op, []byte(pagesBucket), ftsName, errSearch)
	}
	return resolveFTSHits(tx, pagesBucket, op, results)
}

// SearchQ evaluates the substrate query builder q over the
// composed text and resolves the surviving hits to live pages.
// Builder semantics are inherited unchanged from the substrate:
// Any phrases sum (OR), All phrases must all match (intersection
// before scoring), Not phrases exclude, and Limit/Offset apply
// after the score-descending order (Limit <= 0 means no limit).
// Works in a read or write tx; the namespace must be
// Registered. The fail-closed edges mirror Search, under op
// "wiki-search-q": a missing FTS index propagates the substrate
// bucket-not-found sentinel through the wrap, and a hit with no
// live page fails with ErrCorruptPage.
func SearchQ(tx *gneiss.Tx, namespace string, query gneiss.FTSQuery) ([]SearchHit, error) {
	const op = "wiki-search-q"
	pagesBucket, _, errValidate := namespaceBuckets(namespace)
	if errValidate != nil {
		return nil, gneiss.WrapE2(op, []byte(namespace), nil, errValidate)
	}
	if _, declared := index.Lookup(pagesBucket, IndexByPath); !declared {
		return nil, gneiss.WrapE2(op, []byte(pagesBucket), []byte(IndexByPath), index.ErrNoSuchIndex)
	}
	ftsName := FTSIndexName(namespace)
	results, errSearch := tx.FTSSearchQ(ftsName, query)
	if errSearch != nil {
		return nil, gneiss.WrapE2(op, []byte(pagesBucket), ftsName, errSearch)
	}
	return resolveFTSHits(tx, pagesBucket, op, results)
}
