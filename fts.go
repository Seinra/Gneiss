package gneiss

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"unicode"

	berrors "github.com/Seinra/gneiss/v2/errors"
	spanish "github.com/Seinra/gneiss/v2/internal/stem/spanish"
)

// FTS E1 (S1+S2): índice invertido en buckets propios + API explícita.
//
// Layout (sin tocar el formato existente, todo en buckets nuevos por índice
// `<name>`):
//
//	_fts_<name>_terms/<term> → postings (pares rowid→tf, uvarint-packed,
//	  ordenados por rowid ascendente)
//	_fts_<name>_docs/<rowid>  → doclen (nº de tokens del doc, uvarint;
//	  clave = rowid en big-endian de 8 bytes)
//	_fts_<name>_cfg           → "docs" (nº de docs, uvarint),
//	                             "tokens" (nº total de tokens, uvarint),
//	                             "tokenizerVersion" ("snowball-es-v1")
//
// Tokenizer unicode + Snowball español: segmenta por runas (range string),
// conserva unicode.IsLetter/IsNumber, pliega con unicode.ToLower (acentos
// intactos, nunca ASCII-fold antes de stemmear) y stemmea cada token con
// internal/stem/spanish (Snowball vendoreado). CJK corre como tokens
// (IsLetter los agrupa): DOCUMENTADO FUERA DE SCOPE — no hay claim de
// calidad para CJK, solo garantía de no-crash. Sin stopwords.
//
// Ranking BM25 con k1=1.5 b=0.75 (valores sqlrite); la query es OR
// (cualquier término suma) y el orden es score-desc/rowid-asc. Postings
// posicionales (T5, S2): _fts_<name>_pos/<term> guarda doc → posiciones
// y habilita FTSSearchPhrase (consecutivas) + FTSSnippet (ventana sobre
// el texto indexado con highlight **). Stemming sí ON.
//
// Version-key-lite: _cfg guarda tokenizerVersion; FTSIndex/FTSSearch y
// todo path posicional fallan cerrado con ErrNeedsReindex ante mismatch
// (índice viejo sin reindex). ReindexFTSClear vacía postings +
// posicionales para re-agregar docs stemmeados.
//
// API explícita sin auto-trigger: el motor no toca el write path. La
// aplicación escribe su dato con Bucket.Put y el índice con FTSIndex en
// la MISMA tx (atómico, ver TestFTSAtomicWithAppPut). Los wrappers db.*
// abren su propia transacción y, como los helpers CAS (cas.go), NO deben
// llamarse dentro de otra tx/Update/View (bloquearían al escritor).

// FTSResult es un documento matcheado por FTSSearch con su score BM25.
type FTSResult struct {
	RowID uint64
	Score float64
}

// Constantes BM25 del MVP (valores sqlrite).
const (
	ftsBM25K1 = 1.5
	ftsBM25B  = 0.75
)

// Configuration keys inside the _fts_<name>_cfg bucket.
var (
	ftsCfgDocsKey             = []byte("docs")
	ftsCfgTokensKey           = []byte("tokens")
	ftsCfgTokenizerVersionKey = []byte("tokenizerVersion")
)

// ftsTokenizerVersion identifies the tokenizer+stemmer pipeline that produced
// the postings. Changing the pipeline requires a bump + reindex (fail-closed).
// v2 adds the positional postings bucket: pre-v2 indexes (no _pos bucket
// or old stamp) fail closed with ErrNeedsReindex on every path, including
// the positional ones.
const ftsTokenizerVersion = "snowball-es-v2"

// ErrFTSNoMatch reports that a positional lookup found nothing to show:
// the rowid is not indexed, no query term occurs in it, or the snippet
// text does not reproduce the indexed token stream. Fail-closed (empty
// string + error, never a guessed window).
var ErrFTSNoMatch = errors.New("fts: no positional match for snippet or phrase")

// ErrNeedsReindex reports that the FTS index was created with a different
// tokenizer (or without a version key) and must be reindexed: call
// ReindexFTSClear in a write tx and re-add the docs. Corrupt _cfg counters
// (malformed uvarint) map here too: corrupt metadata means a suspect index,
// so reindex rather than serving wrong counts. It is fail-closed and
// NOT retryable (retrying without reindexing returns the same error).
var ErrNeedsReindex = errors.New("fts: tokenizer version mismatch: reindex required")

// CreateFTSIndex validates the name and reserves the index buckets.
// It is idempotent: if the index already exists it does nothing.
// Requires a write tx.
func (tx *Tx) CreateFTSIndex(name []byte) error {
	if tx.db == nil {
		return berrors.ErrTxClosed
	}
	if !tx.writable {
		return berrors.ErrTxNotWritable
	}
	if _, _, cfgBucket, err := ftsCreateBuckets(tx, name); err != nil {
		return err
	} else if _, err := ftsEnsurePosBucket(tx, name); err != nil {
		return err
	} else {
		docCount, err := ftsCfgGet(cfgBucket, ftsCfgDocsKey)
		if err != nil {
			return ErrNeedsReindex
		}
		tokenCount, err := ftsCfgGet(cfgBucket, ftsCfgTokensKey)
		if err != nil {
			return ErrNeedsReindex
		}
		if cfgBucket.Get(ftsCfgTokenizerVersionKey) == nil && docCount == 0 && tokenCount == 0 {
			if err := cfgBucket.Put(ftsCfgTokenizerVersionKey, []byte(ftsTokenizerVersion)); err != nil {
				return err
			}
		}
	}
	return nil
}

// FTSIndex indexa text bajo rowid en el índice name. Si rowid ya estaba
// indexado, sus postings viejos se podan primero (reindex = reemplazo).
// El índice debe existir (CreateFTSIndex); si no, ErrBucketNotFound.
// Requiere tx de escritura; atómico con el Put del app en la misma tx.
func (tx *Tx) FTSIndex(name []byte, rowid uint64, text string) error {
	if tx.db == nil {
		return berrors.ErrTxClosed
	}
	if !tx.writable {
		return berrors.ErrTxNotWritable
	}
	terms, docs, cfg, err := ftsOpenBuckets(tx, name)
	if err != nil {
		return err
	}
	if err := ftsCheckTokenizerVersion(cfg); err != nil {
		return err
	}

	posBucket, err := ftsEnsurePosBucket(tx, name)
	if err != nil {
		return err
	}

	ttoks := ftsTokenizeWithPos(text)
	tf := make(map[string]uint64, len(ttoks))
	positions := make(map[string][]uint64, len(ttoks))
	for _, tp := range ttoks {
		tf[tp.tok]++
		positions[tp.tok] = append(positions[tp.tok], tp.pos)
	}

	rowKey := ftsRowIDKey(rowid)
	docCount, err := ftsCfgGet(cfg, ftsCfgDocsKey)
	if err != nil {
		return ErrNeedsReindex
	}
	totalTokens, err := ftsCfgGet(cfg, ftsCfgTokensKey)
	if err != nil {
		return ErrNeedsReindex
	}

	// Podar postings viejos del reindex sin tocar el docCount.
	if old := docs.Get(rowKey); old != nil {
		oldLen, err := ftsDecodeUvarintValue(old)
		if err != nil {
			return err
		}
		if err := ftsPruneRowID(terms, rowid); err != nil {
			return err
		}
		if err := ftsPruneRowIDPos(posBucket, rowid); err != nil {
			return err
		}
		totalTokens -= oldLen
	} else {
		docCount++
	}
	totalTokens += uint64(len(ttoks))

	for term, count := range tf {
		postings, err := ftsDecodePostings(terms.Get([]byte(term)))
		if err != nil {
			return err
		}
		postings = ftsUpsertPosting(postings, rowid, count)
		if err := terms.Put([]byte(term), ftsEncodePostings(postings)); err != nil {
			return err
		}
	}
	for term, poss := range positions {
		posPostings, err := ftsDecodePosPostings(posBucket.Get([]byte(term)))
		if err != nil {
			return err
		}
		posPostings = ftsUpsertPosPosting(posPostings, rowid, poss)
		if err := posBucket.Put([]byte(term), ftsEncodePosPostings(posPostings)); err != nil {
			return err
		}
	}

	if err := docs.Put(rowKey, ftsEncodeUvarintValue(uint64(len(ttoks)))); err != nil {
		return err
	}
	if err := ftsCfgSet(cfg, ftsCfgDocsKey, docCount); err != nil {
		return err
	}
	return ftsCfgSet(cfg, ftsCfgTokensKey, totalTokens)
}

// FTSDelete elimina rowid del índice name y poda sus postings (las claves
// de término sin postings se borran). Eliminar un rowid ausente es
// idempotente (nil). Índice inexistente → ErrBucketNotFound.
// Requiere tx de escritura.
func (tx *Tx) FTSDelete(name []byte, rowid uint64) error {
	if tx.db == nil {
		return berrors.ErrTxClosed
	}
	if !tx.writable {
		return berrors.ErrTxNotWritable
	}
	terms, docs, cfg, err := ftsOpenBuckets(tx, name)
	if err != nil {
		return err
	}
	if err := ftsCheckTokenizerVersion(cfg); err != nil {
		return err
	}
	posBucket, err := ftsOpenPosBucket(tx, name)
	if err != nil {
		return err
	}

	rowKey := ftsRowIDKey(rowid)
	old := docs.Get(rowKey)
	if old == nil {
		return nil
	}
	oldLen, err := ftsDecodeUvarintValue(old)
	if err != nil {
		return err
	}
	if err := ftsPruneRowID(terms, rowid); err != nil {
		return err
	}
	if err := ftsPruneRowIDPos(posBucket, rowid); err != nil {
		return err
	}
	if err := docs.Delete(rowKey); err != nil {
		return err
	}
	docCount, err := ftsCfgGet(cfg, ftsCfgDocsKey)
	if err != nil {
		return ErrNeedsReindex
	}
	if docCount > 0 {
		docCount--
	}
	totalTokens, err := ftsCfgGet(cfg, ftsCfgTokensKey)
	if err != nil {
		return ErrNeedsReindex
	}
	totalTokens -= oldLen
	if err := ftsCfgSet(cfg, ftsCfgDocsKey, docCount); err != nil {
		return err
	}
	return ftsCfgSet(cfg, ftsCfgTokensKey, totalTokens)
}

// FTSSearch devuelve los docs que contienen cualquier término de la query
// (OR), ordenados por score BM25 descendente y rowid ascendente.
// Funciona en tx de lectura o escritura. Índice inexistente →
// ErrBucketNotFound; query sin tokens → resultado vacío.
func (tx *Tx) FTSSearch(name []byte, query string) ([]FTSResult, error) {
	if tx.db == nil {
		return nil, berrors.ErrTxClosed
	}
	terms, docs, cfg, err := ftsOpenBuckets(tx, name)
	if err != nil {
		return nil, err
	}
	if err := ftsCheckTokenizerVersion(cfg); err != nil {
		return nil, err
	}

	qtoks := ftsTokenize(query)
	if len(qtoks) == 0 {
		return nil, nil
	}
	uniq := make(map[string]struct{}, len(qtoks))
	for _, tok := range qtoks {
		uniq[tok] = struct{}{}
	}

	docCount, err := ftsCfgGet(cfg, ftsCfgDocsKey)
	if err != nil {
		return nil, ErrNeedsReindex
	}
	totalTokens, err := ftsCfgGet(cfg, ftsCfgTokensKey)
	if err != nil {
		return nil, ErrNeedsReindex
	}
	if docCount == 0 {
		return nil, nil
	}
	n := float64(docCount)
	avgdl := float64(totalTokens) / n

	var matched []ftsTermMatch
	candidates := make(map[uint64]map[string]uint64)
	for tok := range uniq {
		raw := terms.Get([]byte(tok))
		if raw == nil {
			continue
		}
		postings, err := ftsDecodePostings(raw)
		if err != nil {
			return nil, err
		}
		if len(postings) == 0 {
			continue
		}
		matched = append(matched, ftsTermMatch{term: tok, df: float64(len(postings))})
		for _, p := range postings {
			m := candidates[p.rowid]
			if m == nil {
				m = make(map[string]uint64)
				candidates[p.rowid] = m
			}
			m[tok] = p.tf
		}
	}
	if len(candidates) == 0 {
		return nil, nil
	}

	results := make([]FTSResult, 0, len(candidates))
	for rowid, tfs := range candidates {
		rawLen := docs.Get(ftsRowIDKey(rowid))
		if rawLen == nil {
			continue
		}
		docLen, err := ftsDecodeUvarintValue(rawLen)
		if err != nil {
			return nil, err
		}
		var score float64
		for _, m := range matched {
			tf, ok := tfs[m.term]
			if !ok {
				continue
			}
			idf := math.Log(1 + (n-m.df+0.5)/(m.df+0.5))
			tfF := float64(tf)
			denom := tfF + ftsBM25K1*(1-ftsBM25B+ftsBM25B*float64(docLen)/avgdl)
			score += idf * tfF * (ftsBM25K1 + 1) / denom
		}
		results = append(results, FTSResult{RowID: rowid, Score: score})
	}
	sort.Slice(results, func(i, j int) bool {
		if results[i].Score != results[j].Score {
			return results[i].Score > results[j].Score
		}
		return results[i].RowID < results[j].RowID
	})
	return results, nil
}

// CreateFTSIndex abre su propia tx de escritura.
// NO llamar dentro de otra tx/Update/View (como los helpers CAS).
func (db *DB) CreateFTSIndex(name []byte) error {
	return db.Update(func(tx *Tx) error {
		return tx.CreateFTSIndex(name)
	})
}

// FTSIndex abre su propia tx de escritura.
// NO llamar dentro de otra tx/Update/View (como los helpers CAS).
func (db *DB) FTSIndex(name []byte, rowid uint64, text string) error {
	return db.Update(func(tx *Tx) error {
		return tx.FTSIndex(name, rowid, text)
	})
}

// FTSDelete abre su propia tx de escritura.
// NO llamar dentro de otra tx/Update/View (como los helpers CAS).
func (db *DB) FTSDelete(name []byte, rowid uint64) error {
	return db.Update(func(tx *Tx) error {
		return tx.FTSDelete(name, rowid)
	})
}

// FTSSearch abre su propia tx de lectura.
// NO llamar dentro de otra tx/Update/View (como los helpers CAS).
func (db *DB) FTSSearch(name []byte, query string) ([]FTSResult, error) {
	var out []FTSResult
	err := db.View(func(tx *Tx) error {
		var err error
		out, err = tx.FTSSearch(name, query)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// FTSSearchPhrase returns the docs where every token of phrase occurs in
// consecutive positions, ordered by BM25 score descending and rowid
// ascending (same ranking inputs as FTSSearch, restricted to the phrase
// tokens). Single-token phrases behave like one FTSSearch term. Empty
// tokenization yields an empty result. Missing index → ErrBucketNotFound;
// pre-v2 index (old stamp or absent _pos bucket) → ErrNeedsReindex.
// Works in a read or write tx.
func (tx *Tx) FTSSearchPhrase(name []byte, phrase string) ([]FTSResult, error) {
	if tx.db == nil {
		return nil, berrors.ErrTxClosed
	}
	terms, docs, cfg, err := ftsOpenBuckets(tx, name)
	if err != nil {
		return nil, err
	}
	if err := ftsCheckTokenizerVersion(cfg); err != nil {
		return nil, err
	}
	posBucket, err := ftsOpenPosBucket(tx, name)
	if err != nil {
		return nil, err
	}

	ptoks := ftsTokenize(phrase)
	if len(ptoks) == 0 {
		return nil, nil
	}
	uniq := make([]string, 0, len(ptoks))
	seen := make(map[string]struct{}, len(ptoks))
	for _, tok := range ptoks {
		if _, dup := seen[tok]; !dup {
			seen[tok] = struct{}{}
			uniq = append(uniq, tok)
		}
	}

	docPositions := make(map[uint64]map[string][]uint64)
	for _, tok := range uniq {
		raw := posBucket.Get([]byte(tok))
		if raw == nil {
			return nil, nil
		}
		postings, err := ftsDecodePosPostings(raw)
		if err != nil {
			return nil, err
		}
		if len(postings) == 0 {
			return nil, nil
		}
		for _, p := range postings {
			m := docPositions[p.rowid]
			if m == nil {
				m = make(map[string][]uint64)
				docPositions[p.rowid] = m
			}
			m[tok] = p.positions
		}
	}

	docCount, err := ftsCfgGet(cfg, ftsCfgDocsKey)
	if err != nil {
		return nil, ErrNeedsReindex
	}
	totalTokens, err := ftsCfgGet(cfg, ftsCfgTokensKey)
	if err != nil {
		return nil, ErrNeedsReindex
	}
	if docCount == 0 {
		return nil, nil
	}

	var matched []ftsTermMatch
	for _, tok := range uniq {
		raw := terms.Get([]byte(tok))
		if raw == nil {
			continue
		}
		postings, err := ftsDecodePostings(raw)
		if err != nil {
			return nil, err
		}
		if len(postings) == 0 {
			continue
		}
		matched = append(matched, ftsTermMatch{term: tok, df: float64(len(postings))})
	}

	results := make([]FTSResult, 0, len(docPositions))
	for rowid, m := range docPositions {
		if !ftsPhraseHolds(ptoks, m) {
			continue
		}
		rawLen := docs.Get(ftsRowIDKey(rowid))
		if rawLen == nil {
			continue
		}
		docLen, err := ftsDecodeUvarintValue(rawLen)
		if err != nil {
			return nil, err
		}
		tfs := make(map[string]uint64, len(m))
		for tok, poss := range m {
			tfs[tok] = uint64(len(poss))
		}
		score := ftsBM25(docCount, totalTokens, docLen, matched, tfs)
		results = append(results, FTSResult{RowID: rowid, Score: score})
	}
	sort.Slice(results, func(i, j int) bool {
		if results[i].Score != results[j].Score {
			return results[i].Score > results[j].Score
		}
		return results[i].RowID < results[j].RowID
	})
	return results, nil
}

// FTSSearchPhrase opens its own tx of lectura.
// NO llamar dentro de otra tx/Update/View (como FTSSearch y los helpers CAS).
func (db *DB) FTSSearchPhrase(name []byte, phrase string) ([]FTSResult, error) {
	var out []FTSResult
	err := db.View(func(tx *Tx) error {
		var err error
		out, err = tx.FTSSearchPhrase(name, phrase)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// FTSSnippet centers a window of width tokens on each side of the first
// query-term occurrence in rowid and highlights every query term in the
// window with ** markers. text must reproduce the indexed token stream
// (the text the caller indexed); width is in tokens, width <= 0 shows
// only the matched tokens. Ellipses mark trimming on either side.
// No match (rowid not indexed, no query term in it, or text diverging
// from the indexed stream) → ("", ErrFTSNoMatch). Missing index →
// ErrBucketNotFound; pre-v2 index → ErrNeedsReindex. Works in a read
// or write tx.
func (tx *Tx) FTSSnippet(name []byte, rowid uint64, query, text string, width int) (string, error) {
	if tx.db == nil {
		return "", berrors.ErrTxClosed
	}
	_, docs, cfg, err := ftsOpenBuckets(tx, name)
	if err != nil {
		return "", err
	}
	if err := ftsCheckTokenizerVersion(cfg); err != nil {
		return "", err
	}
	posBucket, err := ftsOpenPosBucket(tx, name)
	if err != nil {
		return "", err
	}
	if docs.Get(ftsRowIDKey(rowid)) == nil {
		return "", ErrFTSNoMatch
	}
	qtoks := ftsTokenize(query)
	if len(qtoks) == 0 {
		return "", ErrFTSNoMatch
	}
	wanted := make(map[string]struct{}, len(qtoks))
	for _, tok := range qtoks {
		wanted[tok] = struct{}{}
	}
	first := -1
	for tok := range wanted {
		postings, err := ftsDecodePosPostings(posBucket.Get([]byte(tok)))
		if err != nil {
			return "", err
		}
		for _, p := range postings {
			if p.rowid != rowid {
				continue
			}
			for _, pos := range p.positions {
				if first < 0 || int(pos) < first {
					first = int(pos)
				}
			}
		}
	}
	if first < 0 {
		return "", ErrFTSNoMatch
	}

	stream := ftsTokenizeWithPos(text)
	if first >= len(stream) {
		return "", ErrFTSNoMatch
	}
	if _, ok := wanted[stream[first].tok]; !ok {
		return "", ErrFTSNoMatch
	}
	if width < 0 {
		width = 0
	}
	lo := first - width
	if lo < 0 {
		lo = 0
	}
	hi := first + width + 1
	if hi > len(stream) {
		hi = len(stream)
	}
	parts := make([]string, 0, hi-lo)
	for _, tp := range stream[lo:hi] {
		if _, ok := wanted[tp.tok]; ok {
			parts = append(parts, "**"+tp.raw+"**")
		} else {
			parts = append(parts, tp.raw)
		}
	}
	snip := ""
	if lo > 0 {
		snip += "... "
	}
	for i, p := range parts {
		if i > 0 {
			snip += " "
		}
		snip += p
	}
	if hi < len(stream) {
		snip += " ..."
	}
	return snip, nil
}

// FTSSnippet opens its own tx of lectura.
// NO llamar dentro de otra tx/Update/View (como FTSSearch y los helpers CAS).
func (db *DB) FTSSnippet(name []byte, rowid uint64, query, text string, width int) (string, error) {
	var out string
	err := db.View(func(tx *Tx) error {
		var err error
		out, err = tx.FTSSnippet(name, rowid, query, text, width)
		return err
	})
	if err != nil {
		return "", err
	}
	return out, nil
}

// ReindexFTSClear empties the postings of index name (terms, docs, and
// positional postings) and
// resets the counters, leaving tokenizerVersion at the current value so the
// caller re-adds the already-stemmed docs. Requires a write tx; missing
// index → ErrBucketNotFound. It does not check the version (it is the
// repair path for ErrNeedsReindex): it reuses Delete for terms/docs and
// ftsCfgSet for docs/tokens.
func (tx *Tx) ReindexFTSClear(name []byte) error {
	if tx.db == nil {
		return berrors.ErrTxClosed
	}
	if !tx.writable {
		return berrors.ErrTxNotWritable
	}
	terms, docs, cfgBucket, err := ftsOpenBuckets(tx, name)
	if err != nil {
		return err
	}
	posBucket, err := ftsEnsurePosBucket(tx, name)
	if err != nil {
		return err
	}
	if err := ftsClearBucket(terms); err != nil {
		return err
	}
	if err := ftsClearBucket(docs); err != nil {
		return err
	}
	if err := ftsClearBucket(posBucket); err != nil {
		return err
	}
	if err := ftsCfgSet(cfgBucket, ftsCfgDocsKey, 0); err != nil {
		return err
	}
	if err := ftsCfgSet(cfgBucket, ftsCfgTokensKey, 0); err != nil {
		return err
	}
	return cfgBucket.Put(ftsCfgTokenizerVersionKey, []byte(ftsTokenizerVersion))
}

// ReindexFTSClear abre su propia tx de escritura.
// NO llamar dentro de otra tx/Update/View (como los helpers CAS y FTS).
func (db *DB) ReindexFTSClear(name []byte) error {
	return db.Update(func(tx *Tx) error {
		return tx.ReindexFTSClear(name)
	})
}

// ftsPosting es una entrada rowid→tf del postings de un término.
type ftsPosting struct {
	rowid uint64
	tf    uint64
}

// ftsPosBucketName deriva el bucket de postings posicionales del índice
// y valida el nombre (mismo límite MaxKeySize que los otros buckets).
func ftsPosBucketName(name []byte) ([]byte, error) {
	if len(name) == 0 {
		return nil, berrors.ErrBucketNameRequired
	}
	pos := append(append([]byte("_fts_"), name...), []byte("_pos")...)
	if len(pos) > MaxKeySize {
		return nil, berrors.ErrKeyTooLarge
	}
	return pos, nil
}

// ftsEnsurePosBucket crea el bucket posicional si falta (idempotente).
// FTSIndex y ReindexFTSClear lo usan para quedar siempre en forma v2.
func ftsEnsurePosBucket(tx *Tx, name []byte) (*Bucket, error) {
	posName, err := ftsPosBucketName(name)
	if err != nil {
		return nil, err
	}
	return tx.CreateBucketIfNotExists(posName)
}

// ftsOpenPosBucket abre el bucket posicional o ErrNeedsReindex si el
// índice es pre-v2 (sin _pos): índice viejo sin reindex, mismo sentinel
// que el version-key.
func ftsOpenPosBucket(tx *Tx, name []byte) (*Bucket, error) {
	posName, err := ftsPosBucketName(name)
	if err != nil {
		return nil, err
	}
	posBucket := tx.Bucket(posName)
	if posBucket == nil {
		return nil, ErrNeedsReindex
	}
	return posBucket, nil
}

// ftsTokPos es un token con su posición en el stream (0-based). raw es
// la forma superficial en minúsculas antes de stemmear: los snippets
// resaltan raw (legible) mientras el match corre sobre tok (stem).
type ftsTokPos struct {
	tok string
	raw string
	pos uint64
}

// ftsTokenizeWithPos es ftsTokenize con posiciones: mismo pipeline
// (runas, lower, Snowball), más el índice del token en el stream.
// Choke point único con ftsTokenize: ambos alimentan FTSIndex (términos
// + posiciones) y FTSSnippet (alineación texto-índice).
func ftsTokenizeWithPos(text string) []ftsTokPos {
	var out []ftsTokPos
	var current []rune
	var pos uint64
	flush := func() {
		if len(current) == 0 {
			return
		}
		token := string(current)
		current = current[:0]
		stemmed := spanish.StemWord(token)
		if stemmed == "" {
			return
		}
		out = append(out, ftsTokPos{tok: stemmed, raw: token, pos: pos})
		pos++
	}
	for _, runeValue := range text {
		if unicode.IsLetter(runeValue) || unicode.IsNumber(runeValue) {
			current = append(current, unicode.ToLower(runeValue))
		} else {
			flush()
		}
	}
	flush()
	return out
}

// ftsPosPosting es una entrada rowid → posiciones del postings de un término.
type ftsPosPosting struct {
	rowid     uint64
	positions []uint64
}

// ftsUpsertPosPosting inserta o reemplaza las posiciones de rowid
// manteniendo el orden ascendente por rowid.
func ftsUpsertPosPosting(postings []ftsPosPosting, rowid uint64, positions []uint64) []ftsPosPosting {
	for i, p := range postings {
		if p.rowid == rowid {
			postings[i].positions = positions
			return postings
		}
		if p.rowid > rowid {
			postings = append(postings, ftsPosPosting{})
			copy(postings[i+1:], postings[i:])
			postings[i] = ftsPosPosting{rowid: rowid, positions: positions}
			return postings
		}
	}
	return append(postings, ftsPosPosting{rowid: rowid, positions: positions})
}

// ftsEncodePosPostings serializa postings posicionales como
// uvarint(rowid), uvarint(npos), posiciones... en orden de rowid.
func ftsEncodePosPostings(postings []ftsPosPosting) []byte {
	var buf []byte
	var tmp [binary.MaxVarintLen64]byte
	for _, p := range postings {
		n := binary.PutUvarint(tmp[:], p.rowid)
		buf = append(buf, tmp[:n]...)
		n = binary.PutUvarint(tmp[:], uint64(len(p.positions)))
		buf = append(buf, tmp[:n]...)
		for _, pos := range p.positions {
			n = binary.PutUvarint(tmp[:], pos)
			buf = append(buf, tmp[:n]...)
		}
	}
	return buf
}

// ftsDecodePosPostings deserializa postings posicionales; nil/empty →
// lista vacía. Bytes malformados → error (fail-closed).
func ftsDecodePosPostings(v []byte) ([]ftsPosPosting, error) {
	var postings []ftsPosPosting
	for len(v) > 0 {
		rowid, n := binary.Uvarint(v)
		if n <= 0 {
			return nil, fmt.Errorf("fts: malformed pos postings (rowid)")
		}
		v = v[n:]
		count, n := binary.Uvarint(v)
		if n <= 0 {
			return nil, fmt.Errorf("fts: malformed pos postings (count)")
		}
		v = v[n:]
		positions := make([]uint64, 0, count)
		for range count {
			pos, n := binary.Uvarint(v)
			if n <= 0 {
				return nil, fmt.Errorf("fts: malformed pos postings (pos)")
			}
			v = v[n:]
			positions = append(positions, pos)
		}
		postings = append(postings, ftsPosPosting{rowid: rowid, positions: positions})
	}
	return postings, nil
}

// ftsPruneRowIDPos elimina rowid de todos los postings posicionales;
// las claves de término que quedan vacías se borran (misma
// collect-then-delete que ftsPruneRowID por el veto de mutar iterando).
func ftsPruneRowIDPos(posBucket *Bucket, rowid uint64) error {
	var keys [][]byte
	if err := posBucket.ForEach(func(k, _ []byte) error {
		keys = append(keys, cloneBytes(k))
		return nil
	}); err != nil {
		return err
	}
	for _, k := range keys {
		postings, err := ftsDecodePosPostings(posBucket.Get(k))
		if err != nil {
			return err
		}
		kept := postings[:0]
		found := false
		for _, p := range postings {
			if p.rowid == rowid {
				found = true
				continue
			}
			kept = append(kept, p)
		}
		if !found {
			continue
		}
		if len(kept) == 0 {
			if err := posBucket.Delete(k); err != nil {
				return err
			}
			continue
		}
		if err := posBucket.Put(k, ftsEncodePosPostings(kept)); err != nil {
			return err
		}
	}
	return nil
}

// ftsPhraseHolds reports whether ptoks (in phrase order, duplicates kept)
// occur consecutively in the doc: some position p with p+i in the set of
// token i for every i.
func ftsPhraseHolds(ptoks []string, m map[string][]uint64) bool {
	if len(ptoks) == 0 {
		return false
	}
	first, ok := m[ptoks[0]]
	if !ok {
		return false
	}
	sets := make([]map[uint64]struct{}, len(ptoks))
	for i, tok := range ptoks {
		poss, ok := m[tok]
		if !ok {
			return false
		}
		set := make(map[uint64]struct{}, len(poss))
		for _, p := range poss {
			set[p] = struct{}{}
		}
		sets[i] = set
	}
	for _, p := range first {
		holds := true
		for i := 1; i < len(ptoks); i++ {
			if _, ok := sets[i][p+uint64(i)]; !ok {
				holds = false
				break
			}
		}
		if holds {
			return true
		}
	}
	return false
}

// ftsBM25 puntúa un candidato con el mismo BM25 (k1=1.5 b=0.75) y orden
// que FTSSearch: helper nuevo solo para paths nuevos (phrase); FTSSearch
// y ftsQScore quedan intactos.
func ftsBM25(docCount, totalTokens, docLen uint64, matched []ftsTermMatch, tfs map[string]uint64) float64 {
	n := float64(docCount)
	avgdl := float64(totalTokens) / n
	var score float64
	for _, m := range matched {
		tf, ok := tfs[m.term]
		if !ok {
			continue
		}
		idf := math.Log(1 + (n-m.df+0.5)/(m.df+0.5))
		tfF := float64(tf)
		denom := tfF + ftsBM25K1*(1-ftsBM25B+ftsBM25B*float64(docLen)/avgdl)
		score += idf * tfF * (ftsBM25K1 + 1) / denom
	}
	return score
}

// ftsTokenize segmenta text en runas, conserva unicode.IsLetter/IsNumber,
// pliega con unicode.ToLower (acentos intactos) y stemmea cada token con el
// Snowball español vendoreado. CJK corre como tokens (IsLetter los agrupa):
// fuera de scope en calidad, garantizado no-crash. Choke point único:
// alimenta FTSIndex, FTSSearch y (vía ftsTokenizeAll) FTSSearchQ en e2.go.
func ftsTokenize(text string) []string {
	var out []string
	var current []rune
	flush := func() {
		if len(current) == 0 {
			return
		}
		token := string(current)
		current = current[:0]
		stemmed := spanish.StemWord(token)
		if stemmed == "" {
			return
		}
		out = append(out, stemmed)
	}
	for _, runeValue := range text {
		if unicode.IsLetter(runeValue) || unicode.IsNumber(runeValue) {
			current = append(current, unicode.ToLower(runeValue))
		} else {
			flush()
		}
	}
	flush()
	return out
}

// ftsRowIDKey codifica el rowid como 8 bytes big-endian para que las
// claves del bucket _docs ordenen lexicográficamente por rowid.
func ftsRowIDKey(rowid uint64) []byte {
	var k [8]byte
	binary.BigEndian.PutUint64(k[:], rowid)
	return k[:]
}

// ftsBucketNames deriva los tres buckets del índice y valida el nombre.
func ftsBucketNames(name []byte) (terms, docs, cfg []byte, err error) {
	if len(name) == 0 {
		return nil, nil, nil, berrors.ErrBucketNameRequired
	}
	terms = append(append([]byte("_fts_"), name...), []byte("_terms")...)
	docs = append(append([]byte("_fts_"), name...), []byte("_docs")...)
	cfg = append(append([]byte("_fts_"), name...), []byte("_cfg")...)
	if len(terms) > MaxKeySize || len(docs) > MaxKeySize || len(cfg) > MaxKeySize {
		return nil, nil, nil, berrors.ErrKeyTooLarge
	}
	return terms, docs, cfg, nil
}

// ftsCreateBuckets reserva los tres buckets del índice (idempotente).
func ftsCreateBuckets(tx *Tx, name []byte) (*Bucket, *Bucket, *Bucket, error) {
	tn, dn, cn, err := ftsBucketNames(name)
	if err != nil {
		return nil, nil, nil, err
	}
	terms, err := tx.CreateBucketIfNotExists(tn)
	if err != nil {
		return nil, nil, nil, err
	}
	docs, err := tx.CreateBucketIfNotExists(dn)
	if err != nil {
		return nil, nil, nil, err
	}
	cfg, err := tx.CreateBucketIfNotExists(cn)
	if err != nil {
		return nil, nil, nil, err
	}
	return terms, docs, cfg, nil
}

// ftsOpenBuckets abre los tres buckets del índice o ErrBucketNotFound si
// el índice no existe (fail-closed: usar CreateFTSIndex primero).
func ftsOpenBuckets(tx *Tx, name []byte) (*Bucket, *Bucket, *Bucket, error) {
	tn, dn, cn, err := ftsBucketNames(name)
	if err != nil {
		return nil, nil, nil, err
	}
	terms := tx.Bucket(tn)
	docs := tx.Bucket(dn)
	cfg := tx.Bucket(cn)
	if terms == nil || docs == nil || cfg == nil {
		return nil, nil, nil, berrors.ErrBucketNotFound
	}
	return terms, docs, cfg, nil
}

// ftsCheckTokenizerVersion fail-closes on tokenizer mismatch: the cfg bucket
// must carry the current ftsTokenizerVersion, otherwise the caller must run
// ReindexFTSClear + re-add. Shared by FTSIndex/FTSSearch and e2.go FTSSearchQ.
func ftsCheckTokenizerVersion(configBucket *Bucket) error {
	if string(configBucket.Get(ftsCfgTokenizerVersionKey)) != ftsTokenizerVersion {
		return ErrNeedsReindex
	}
	return nil
}

// ftsClearBucket vacia un bucket recolectando las claves antes de borrar
// (ForEach prohibe mutar el bucket iterado). Lo usan los buckets terms y
// docs de ReindexFTSClear.
func ftsClearBucket(bucketToClear *Bucket) error {
	var keys [][]byte
	if err := bucketToClear.ForEach(func(key, _ []byte) error {
		keys = append(keys, cloneBytes(key))
		return nil
	}); err != nil {
		return err
	}
	for _, key := range keys {
		if err := bucketToClear.Delete(key); err != nil {
			return err
		}
	}
	return nil
}

// ftsPruneRowID elimina rowid de todos los postings; las claves de
// término que quedan vacías se borran. Recolecta las claves antes de
// modificar (ForEach prohíbe mutar el bucket iterado).
//
// Escala: recorre TODOS los términos del índice (O(terms)) por cada rowid
// podado, con un decode+encode de postings por término. Barato para
// reemplazos puntuales (FTSIndex) y deletes aislados (FTSDelete); costoso
// en reindex masivo o borrado por lotes — ahi preferir ReindexFTSClear +
// re-agregar en vez de podar rowid por rowid.
func ftsPruneRowID(terms *Bucket, rowid uint64) error {
	var keys [][]byte
	if err := terms.ForEach(func(k, v []byte) error {
		keys = append(keys, cloneBytes(k))
		return nil
	}); err != nil {
		return err
	}
	for _, k := range keys {
		postings, err := ftsDecodePostings(terms.Get(k))
		if err != nil {
			return err
		}
		kept := postings[:0]
		found := false
		for _, p := range postings {
			if p.rowid == rowid {
				found = true
				continue
			}
			kept = append(kept, p)
		}
		if !found {
			continue
		}
		if len(kept) == 0 {
			if err := terms.Delete(k); err != nil {
				return err
			}
			continue
		}
		if err := terms.Put(k, ftsEncodePostings(kept)); err != nil {
			return err
		}
	}
	return nil
}

// ftsUpsertPosting inserta o reemplaza el tf de rowid manteniendo el
// orden ascendente por rowid.
func ftsUpsertPosting(postings []ftsPosting, rowid, tf uint64) []ftsPosting {
	for i, p := range postings {
		if p.rowid == rowid {
			postings[i].tf = tf
			return postings
		}
		if p.rowid > rowid {
			postings = append(postings, ftsPosting{})
			copy(postings[i+1:], postings[i:])
			postings[i] = ftsPosting{rowid: rowid, tf: tf}
			return postings
		}
	}
	return append(postings, ftsPosting{rowid: rowid, tf: tf})
}

// ftsEncodePostings serializa postings como pares uvarint(rowid),
// uvarint(tf) en orden de rowid ascendente.
func ftsEncodePostings(postings []ftsPosting) []byte {
	var buf []byte
	var tmp [binary.MaxVarintLen64]byte
	for _, p := range postings {
		n := binary.PutUvarint(tmp[:], p.rowid)
		buf = append(buf, tmp[:n]...)
		n = binary.PutUvarint(tmp[:], p.tf)
		buf = append(buf, tmp[:n]...)
	}
	return buf
}

// ftsDecodePostings deserializa postings; nil/empty → lista vacía.
// Bytes malformados → error (fail-closed).
func ftsDecodePostings(v []byte) ([]ftsPosting, error) {
	var postings []ftsPosting
	for len(v) > 0 {
		rowid, n := binary.Uvarint(v)
		if n <= 0 {
			return nil, fmt.Errorf("fts: malformed postings (rowid)")
		}
		v = v[n:]
		tf, n := binary.Uvarint(v)
		if n <= 0 {
			return nil, fmt.Errorf("fts: malformed postings (tf)")
		}
		v = v[n:]
		postings = append(postings, ftsPosting{rowid: rowid, tf: tf})
	}
	return postings, nil
}

// ftsEncodeUvarintValue codifica un contador (doclen, cfg) como uvarint.
func ftsEncodeUvarintValue(v uint64) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	return append([]byte(nil), tmp[:n]...)
}

// ftsDecodeUvarintValue decodifica un contador; clave ausente → 0.
func ftsDecodeUvarintValue(v []byte) (uint64, error) {
	if v == nil {
		return 0, nil
	}
	n, m := binary.Uvarint(v)
	if m <= 0 {
		return 0, fmt.Errorf("fts: malformed counter")
	}
	return n, nil
}

// ftsCfgGet lee un contador del bucket cfg: clave ausente → (0, nil)
// (ausente no es corrupto); bytes malformados → error, y los callers lo
// mapean a ErrNeedsReindex (metadata corrupta = índice sospechoso =
// reindex, mismo sentinel que el version-key, NO retryable).
func ftsCfgGet(cfg *Bucket, key []byte) (uint64, error) {
	return ftsDecodeUvarintValue(cfg.Get(key))
}

// ftsCfgSet escribe un contador del bucket cfg.
func ftsCfgSet(cfg *Bucket, key []byte, v uint64) error {
	return cfg.Put(key, ftsEncodeUvarintValue(v))
}

// ftsTermMatch asocia un término matcheado de la query con su document
// frequency, para el cómputo BM25 por documento candidato.
type ftsTermMatch struct {
	term string
	df   float64
}
