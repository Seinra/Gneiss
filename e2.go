// E2 API v2 (aditiva sobre v1 frozen).
//
// Principio: v1 queda frozen por construcción — todo lo nuevo vive en este
// archivo y ningún archivo existente se modifica (salvo las 2 líneas %s→%w
// en tx.go, que preservan texto y agregan Unwrap). Mismo paquete, así que
// los métodos nuevos sobre DB/Tx/Bucket acceden a lo no-exportado sin
// tocar su declaración.
//
// S1 Contextos: UpdateContext/ViewContext/BatchContext replican
// Update/View/Batch con chequeo de ctx antes de Begin y aborto sin commit
// si ctx muere mid-fn. VacuumInPlaceContext chequea ctx antes del rwlock
// y en el loop largo de copia, con progress opcional; el tmp se borra vía
// el mismo diferido de VacuumInPlace. LÍMITE DOCUMENTADO: el chequeo previo
// no desbloquea una espera ya bloqueada en el rwlock de escritura — si otro
// escritor lo retiene, esta llamada espera sin interrupción (LockChan es
// follow-up explícito).
//
// S2 Iteradores: KV + Bucket.All/SeekPrefix como iter.Seq[KV] con cursor
// fresco por iteración. Sin mutación durante la iteración (igual que
// ForEach): mutar el bucket invalida el cursor. Los slices K/V aliasan el
// mmap y solo son válidos dentro de la tx.
//
// S3 Errores: E2Error{Op, Bucket, Key} + Unwrap + WrapE2, composable con
// errors.As/errors.Is. Contadores y hooks profundos (reintentos CAS,
// coalescencia de batch, latencia de commit) quedan PARKED: requieren
// instrumentación interna del write path, fuera del MVP aditivo.
//
// S4 Batch coherente: tx.PutMany itera Put en la tx sin Commit interno
// (fail-closed: bucket inexistente → ErrBucketNotFound). UpdateCASMerge
// (+ variante tx inline) reintenta con merge sobre UpdateCASWithRetry.
// tx.PutAndIndex + wrapper db escriben dato + índice FTS en una sola tx
// (atómico, documentado).
//
// S5 Query builder FTS: FTSQuery{Any, All, Not, Limit, Offset} +
// tx.FTSSearchQ (AND = intersección pre-score; Limit/Offset post-orden
// score-desc/rowid-asc) + builder fluido FQ().Any().All().Not().
// Limit().Offset().Build(). FTSSearch(name, q) queda intacta y equivale a
// FTSSearchQ con Any = tokenize(q).
package gneiss

import (
	"bytes"
	"context"
	"fmt"
	"iter"
	"math"
	"os"
	"sort"
	"time"

	berrors "github.com/Seinra/gneiss/errors"
)

// ---------------------------------------------------------------------------
// S1: contextos.
// ---------------------------------------------------------------------------

// UpdateContext replica Update con cancelación: chequea ctx antes de Begin
// y aborta sin commit si ctx muere mid-fn (el error de ctx prevalece sobre
// el resultado de fn cuando fn reportó nil).
func (db *DB) UpdateContext(ctx context.Context, fn func(*Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tx, err := db.Begin(true)
	if err != nil {
		return err
	}
	defer func() {
		if tx.db != nil {
			tx.rollback()
		}
	}()
	tx.managed = true
	fnErr := fn(tx)
	tx.managed = false
	if fnErr != nil {
		_ = tx.Rollback()
		return fnErr
	}
	if err := ctx.Err(); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// ViewContext replica View con cancelación: chequea ctx antes de Begin y
// reporta ctx.Err() si ctx muere mid-fn aunque fn haya reportado nil (no
// hay commit en lectura, pero el llamador debe ver la cancelación).
func (db *DB) ViewContext(ctx context.Context, fn func(*Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tx, err := db.Begin(false)
	if err != nil {
		return err
	}
	defer func() {
		if tx.db != nil {
			tx.rollback()
		}
	}()
	tx.managed = true
	fnErr := fn(tx)
	tx.managed = false
	if fnErr != nil {
		_ = tx.Rollback()
		return fnErr
	}
	if err := ctx.Err(); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Rollback()
}

// BatchContext replica Batch con cancelación: chequea ctx antes de encolar,
// mientras espera el resultado del lote y tras recibirlo. Si ctx muere
// esperando, retorna ctx.Err(); la llamada ya encolada puede aún ejecutarse
// en el lote (el canal de resultado tiene buffer 1, el lote nunca se
// bloquea por el abandono). Tras recibir el resultado, el error de fn
// prevalece siempre; sobre un resultado nil prevalece ctx.Err() (igual que
// UpdateContext). El reintento solo (trySolo) usa UpdateContext con el
// mismo ctx. Nota: enqueue/timer/calls duplica a db.Batch a propósito
// (variante ctx + UpdateContext en trySolo); mantener ambas en sync.
func (db *DB) BatchContext(ctx context.Context, fn func(*Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	errCh := make(chan error, 1)

	db.batchMu.Lock()
	if (db.batch == nil) || (db.batch != nil && len(db.batch.calls) >= db.MaxBatchSize) {
		db.batch = &batch{
			db: db,
		}
		db.batch.timer = time.AfterFunc(db.MaxBatchDelay, db.batch.trigger)
	}
	db.batch.calls = append(db.batch.calls, call{fn: fn, err: errCh})
	if len(db.batch.calls) >= db.MaxBatchSize {
		go db.batch.trigger()
	}
	db.batchMu.Unlock()

	select {
	case err := <-errCh:
		if err == trySolo {
			err = db.UpdateContext(ctx, fn)
		}
		if err != nil {
			return err
		}
		// R3-001: ctx puede haber muerto en la ventana entre el envío del
		// resultado y su recepción; sin este chequeo un nil enmascara la
		// cancelación (carrera entre ambos casos del select).
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// VacuumInPlaceContext reconstruye el archivo igual que VacuumInPlace pero
// con cancelación y progreso. Chequea ctx antes de tomar el rwlock y en el
// loop largo de copia de bytes; progress (opcional, puede ser nil) recibe
// (done, total) en bytes por chunk copiado. El tmp se borra con el mismo
// diferido de VacuumInPlace en todo camino donde el archivo origen no fue
// tocado; si la copia se aborta con el mapping abajo, el tmp se conserva y
// su path se reporta en el error (igual que VacuumInPlace).
//
// LÍMITE: no desbloquea una espera ya bloqueada en el rwlock — si otro
// escritor lo retiene, esta llamada espera sin interrupción. La copia
// posterior al munmap no es abortable: un ctx cancelado a mitad de copia
// completa el copiado para no dejar la DB torn (cancel-safe).
func (db *DB) VacuumInPlaceContext(ctx context.Context, allowOpenReaders bool, progress func(done, total uint64)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	db.rwlock.Lock()
	defer db.rwlock.Unlock()

	if !db.opened {
		return berrors.ErrDatabaseNotOpen
	}
	if db.readOnly {
		return berrors.ErrDatabaseReadOnly
	}
	if db.freelist == nil {
		if err := db.loadFreelist(); err != nil {
			return fmt.Errorf("vacuum: load freelist: %w", err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !allowOpenReaders {
		if n := db.openReadTxCount(); n > 0 {
			return fmt.Errorf("vacuum: %d open read transactions: %w", n, ErrVacuumOpenReaders)
		}
	}

	tmpPath, srcCount, err := db.compactToTemp()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		_ = os.Remove(tmpPath)
		_ = os.Remove(tmpPath + walFileSuffix)
		return err
	}
	removeTmp := true
	defer func() {
		if removeTmp {
			_ = os.Remove(tmpPath)
			_ = os.Remove(tmpPath + walFileSuffix)
		}
	}()

	db.metalock.Lock()
	if !allowOpenReaders {
		if n := db.openReadTxCount(); n > 0 {
			db.metalock.Unlock()
			return fmt.Errorf("vacuum: %d open read transactions: %w", n, ErrVacuumOpenReaders)
		}
	}
	swapErr := db.e2ReplaceFileWith(ctx, tmpPath, progress)
	db.metalock.Unlock()
	if swapErr != nil {
		removeTmp = false
		return swapErr
	}
	if err := vacuumCheckClean(db); err != nil {
		removeTmp = false
		return fmt.Errorf("vacuum: post-swap check failed, backup at %s: %w", tmpPath, err)
	}
	if n, err := vacuumCount(db); err != nil {
		removeTmp = false
		return fmt.Errorf("vacuum: post-swap count failed, backup at %s: %w", tmpPath, err)
	} else if n != srcCount {
		removeTmp = false
		return fmt.Errorf("vacuum: post-swap count mismatch src=%d dst=%d, backup at %s",
			srcCount, n, tmpPath)
	}
	if err := db.vacuumProbeWrite(tmpPath); err != nil {
		removeTmp = false
		return err
	}
	// The probe commit is durable in the meta page, so the WAL is redundant
	// again: re-drop it to restore the zero-log post-vacuum invariant pinned
	// by TestE2VacuumWALBoundary (same composition as VacuumInPlace).
	if db.wal != nil {
		if err := db.resetWALAfterVacuum(); err != nil {
			removeTmp = false
			return fmt.Errorf("vacuum: post-probe wal reset failed, backup at %s: %w", tmpPath, err)
		}
	}
	return nil
}

// e2ReplaceFileWith espeja replaceFileWith (vacuum.go) con progreso en el
// loop de copia. Cancel-safe: ctx solo se honra antes de bajar el mapping;
// una vez iniciado el copiado se completa aunque ctx se cancele, para no
// dejar el archivo vivo a medio sobrescribir (torn). El llamador debe
// retener los locks de escritor y meta con ventana de lectores vacía.
// progress corre sincrónico bajo ambos locks: debe ser rápido, no
// bloqueante y sin reentrar al DB.
func (db *DB) e2ReplaceFileWith(ctx context.Context, tmpPath string, progress func(done, total uint64)) error {
	size, err := vacuumImageSize(tmpPath)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := vacuumPreflightImage(tmpPath, size); err != nil {
		return err
	}
	if err := db.munmap(); err != nil {
		return fmt.Errorf("vacuum: unmap: %w", err)
	}
	if err := db.e2CopyImageBytes(ctx, tmpPath, size, progress); err != nil {
		_ = db.mmap(0)
		return fmt.Errorf("vacuum: copy failed, backup at %s: %w", tmpPath, err)
	}
	if err := db.mmap(0); err != nil {
		return fmt.Errorf("vacuum: remap: %w", err)
	}
	db.rebuildFreelistAfterVacuum()
	if db.wal != nil {
		if err := db.resetWALAfterVacuum(); err != nil {
			return err
		}
	}
	return nil
}

// e2CopyImageCore es el núcleo compartido de copia con copyImageBytes
// (vacuum.go): mismo open/chunk-1MiB/writeAt/Truncate/fdatasync y mismos
// mensajes `vacuum: …`. vacuum.go es la referencia intocable; el núcleo
// vive aquí para que la variante e2 no duplique el loop. Lo solo-e2
// (aborto por ctx antes del primer byte, progreso nil-safe por chunk)
// entra como hooks: beforeFirst corre una vez tras abrir el backup y
// antes de sobrescribir; onChunk corre tras cada chunk con el offset ya
// avanzado (nil = sin reporte).
//
// La puerta VerifyAfterCopy vive aquí como una llamada al helper del lado
// vacuum vacuumVerifyCopiedBytes (definido en vacuum.go): el sitio Truncate
// e2 está en este loop, así que la puerta debe estar aquí — un truncate sin
// verificar es la forma de pérdida de datos que esto bloquea. El helper
// sigue del lado vacuum (definición compartida, no una tercera copia) y la
// cita del backup la agrega e2CopyImageBytes al envolver; esta llamada es
// el único toque al núcleo.
func (db *DB) e2CopyImageCore(tmpPath string, size int64, beforeFirst func() error, onChunk func(off int64)) error {
	tmpFile, err := os.Open(tmpPath)
	if err != nil {
		return fmt.Errorf("vacuum: open backup: %w", err)
	}
	defer func() { _ = tmpFile.Close() }()

	if beforeFirst != nil {
		if err := beforeFirst(); err != nil {
			return err
		}
	}
	const chunk = 1 << 20
	buf := make([]byte, chunk)
	var off int64
	for off < size {
		n, rerr := tmpFile.ReadAt(buf[:min(int64(len(buf)), size-off)], off)
		if n > 0 {
			if _, werr := db.ops.writeAt(buf[:n], off); werr != nil {
				return fmt.Errorf("vacuum: copy at offset %d: %w", off, werr)
			}
			off += int64(n)
			if onChunk != nil {
				onChunk(off)
			}
		}
		if rerr != nil {
			return fmt.Errorf("vacuum: read backup at offset %d: %w", off, rerr)
		}
	}
	// Puerta VerifyAfterCopy antes del Truncate (ver doc del núcleo): el
	// error del helper se devuelve sin envolver; e2CopyImageBytes cita el
	// backup al envolver todo error del núcleo.
	if err := vacuumVerifyCopiedBytes(db, tmpPath, size); err != nil {
		return err
	}
	if err := db.file.Truncate(size); err != nil {
		return fmt.Errorf("vacuum: truncate: %w", err)
	}
	if err := fdatasync(db); err != nil {
		return fmt.Errorf("vacuum: sync: %w", err)
	}
	return nil
}

// e2CopyImageBytes espeja copyImageBytes (vacuum.go) delegando en
// e2CopyImageCore: solo agrega el aborto por ctx antes del primer byte
// (error ctx sin envolver) y el reporte progress(done, total) nil-safe
// tras cada chunk. Cancel-safe: tras iniciar la sobrescritura el ctx se
// ignora para no dejar imagen torn. En error con el mapping abajo
// conserva el tmp (removeTmp=false en el llamador) y el error cita su
// path para recuperación, igual que el original.
func (db *DB) e2CopyImageBytes(ctx context.Context, tmpPath string, size int64, progress func(done, total uint64)) error {
	var onChunk func(off int64)
	if progress != nil {
		onChunk = func(off int64) { progress(uint64(off), uint64(size)) }
	}
	if err := db.e2CopyImageCore(tmpPath, size, func() error { return ctx.Err() }, onChunk); err != nil {
		return fmt.Errorf("vacuum: copy failed, backup at %s: %w", tmpPath, err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// S2: iteradores range-over-func.
// ---------------------------------------------------------------------------

// KV es un par clave/valor de Bucket.All/SeekPrefix. Los slices aliasan el
// mmap y solo son válidos durante la tx, igual que ForEach/Cursor.
type KV struct {
	K, V []byte
}

// All recorre todo el bucket en orden lexicográfico (equivale a
// ForEach + cursor First/Next). Crea un cursor fresco por iteración, así
// que el mismo Seq puede rangearse varias veces. No mutar el bucket
// durante la iteración: invalida el cursor (igual que ForEach).
func (b *Bucket) All() iter.Seq[KV] {
	return func(yield func(KV) bool) {
		cursor := b.Cursor()
		for k, v := cursor.First(); k != nil; k, v = cursor.Next() {
			if !yield(KV{K: k, V: v}) {
				return
			}
		}
	}
}

// SeekPrefix recorre las claves con el prefijo dado en orden
// lexicográfico (equivale a cursor Seek + Next con corte por prefijo).
// Crea un cursor fresco por iteración. Prefijo vacío equivale a All. No
// mutar el bucket durante la iteración. Slices aliasan el mmap, válidos
// solo en la tx.
func (b *Bucket) SeekPrefix(prefix []byte) iter.Seq[KV] {
	return func(yield func(KV) bool) {
		cursor := b.Cursor()
		for k, v := cursor.Seek(prefix); k != nil; k, v = cursor.Next() {
			if !bytes.HasPrefix(k, prefix) {
				return
			}
			if !yield(KV{K: k, V: v}) {
				return
			}
		}
	}
}

// ---------------------------------------------------------------------------
// S3: errores tipados.
// ---------------------------------------------------------------------------

// E2Error es el error tipado de la API v2: nombra la operación, el bucket
// y la clave donde ocurrió, y envuelve el error origen (Unwrap), por lo
// que errors.As encuentra *E2Error y errors.Is atraviesa hasta el
// centinela (p. ej. berrors.ErrBucketNotFound). Los slices Bucket/Key son
// propiedad del llamador (clonarlos si deben sobrevivir a la tx).
type E2Error struct {
	Op          string
	Bucket, Key []byte
	Err         error
}

// Error implementa error.
func (e *E2Error) Error() string {
	if e == nil || e.Err == nil {
		return "gneiss e2: <nil>"
	}
	return fmt.Sprintf("gneiss e2 %s bucket=%q key=%q: %v", e.Op, e.Bucket, e.Key, e.Err)
}

// Unwrap expone el error origen para errors.Is/As.
func (e *E2Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// WrapE2 envuelve err con contexto operativo v2. Con err == nil retorna
// nil (pass-through, no fabrica errores).
func WrapE2(op string, bucket, key []byte, err error) error {
	if err == nil {
		return nil
	}
	return &E2Error{Op: op, Bucket: bucket, Key: key, Err: err}
}

// ---------------------------------------------------------------------------
// S4: batch coherente.
// ---------------------------------------------------------------------------

// PutMany escribe cada par de maps en el bucket dentro de la tx, en orden
// de maps y claves ordenadas por determinismo. Sin Commit interno: el
// llamador decide (Update/UpdateContext/Batch). Fail-closed: bucket
// inexistente → ErrBucketNotFound sin escribir nada.
func (tx *Tx) PutMany(bucket []byte, maps ...map[string]string) error {
	bkt := tx.Bucket(bucket)
	if bkt == nil {
		return berrors.ErrBucketNotFound
	}
	for _, pairs := range maps {
		keys := make([]string, 0, len(pairs))
		for k := range pairs {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if err := bkt.Put([]byte(k), []byte(pairs[k])); err != nil {
				return err
			}
		}
	}
	return nil
}

// MergeFunc combina la base observada al iniciar el merge con el valor
// actual leído en cada intento, produciendo el siguiente valor. Retornar
// error aborta sin reintentar.
type MergeFunc func(base, cur []byte) (next []byte, err error)

// UpdateCASMerge lee la base una vez y delega en UpdateCASWithRetry con
// updateFn(cur) = merge(base, cur): converge bajo contención cuando merge
// es conmutativa respecto a reintentos (p. ej. contador, unión de sets).
// Un error de merge aborta sin reintentar; reintentos agotados devuelven el
// último ErrCASConflict. Sobrecarga intencional junto a
// Tx.UpdateCASMerge (bucket,key,base,merge): esta es nivel DB con
// reintentos; no unificar, cada una sirve a su capa.
func (db *DB) UpdateCASMerge(bucket, key []byte, merge MergeFunc, maxRetries int) error {
	var base []byte
	if err := db.View(func(tx *Tx) error {
		if bkt := tx.Bucket(bucket); bkt != nil {
			base = append([]byte(nil), bkt.Get(key)...)
		}
		return nil
	}); err != nil {
		return err
	}
	snapshot := append([]byte(nil), base...)
	return db.UpdateCASWithRetry(bucket, key, func(cur []byte) ([]byte, error) {
		return merge(snapshot, cur)
	}, maxRetries)
}

// UpdateCASMerge aplica merge(base, cur) y escribe el resultado dentro de
// la tx en curso (lectura + Put inline, sin reintento: la política de
// conflicto vive en merge — puede retornar ErrCASConflict para abortar la
// tx exterior). base la provee el llamador (snapshot previo); cur se lee en
// esta tx. Fail-closed: bucket inexistente → ErrBucketNotFound.
func (tx *Tx) UpdateCASMerge(bucket, key, base []byte, merge MergeFunc) error {
	bkt := tx.Bucket(bucket)
	if bkt == nil {
		return berrors.ErrBucketNotFound
	}
	cur := append([]byte(nil), bkt.Get(key)...)
	next, err := merge(base, cur)
	if err != nil {
		return err
	}
	return bkt.Put(key, next)
}

// PutAndIndex escribe value en bucket/key e indexa text bajo rowid en el
// índice FTS name dentro de la MISMA tx: atómico (ambos o ninguno — si el
// índice no existe o el Put falla, la tx exterior decide; con el wrapper
// db ambas operaciones hacen rollback juntas). Requiere tx de escritura.
func (tx *Tx) PutAndIndex(bucket, key, value []byte, ftsIndexName []byte, rowid uint64, text string) error {
	bkt := tx.Bucket(bucket)
	if bkt == nil {
		return berrors.ErrBucketNotFound
	}
	if err := bkt.Put(key, value); err != nil {
		return err
	}
	return tx.FTSIndex(ftsIndexName, rowid, text)
}

// PutAndIndex abre su propia tx de escritura: dato + índice FTS atómicos.
// NO llamar dentro de otra tx/Update/View (como los helpers CAS y FTS).
func (db *DB) PutAndIndex(bucket, key, value []byte, ftsIndexName []byte, rowid uint64, text string) error {
	return db.Update(func(tx *Tx) error {
		return tx.PutAndIndex(bucket, key, value, ftsIndexName, rowid, text)
	})
}

// ---------------------------------------------------------------------------
// S5: query builder FTS.
// ---------------------------------------------------------------------------

// FTSQuery es la consulta estructurada para FTSSearchQ. Any/All/Not son
// frases (cada una se tokeniza como FTSSearch): Any suma (OR), All exige
// todos los tokens (intersección pre-score), Not excluye docs que contengan
// cualquiera de sus tokens. Sin tokens en Any ni All → resultado vacío
// (igual que FTSSearch sin tokens). Limit <= 0 = sin límite; Offset < 0 se
// trata como 0; Offset más allá del total → vacío. Limit/Offset se aplican
// post-orden (score-desc/rowid-asc).
type FTSQuery struct {
	Any, All, Not []string
	Limit, Offset int
}

// ftsQueryBuilder es el builder fluido de FTSQuery: FQ().Any(...).All(...)
// .Not(...).Limit(n).Offset(m).Build().
type ftsQueryBuilder struct {
	query FTSQuery
}

// FQ inicia un builder fluido de FTSQuery.
func FQ() *ftsQueryBuilder {
	return &ftsQueryBuilder{}
}

// Any agrega frases OR (cualquiera suma).
func (qb *ftsQueryBuilder) Any(phrases ...string) *ftsQueryBuilder {
	qb.query.Any = append(qb.query.Any, phrases...)
	return qb
}

// All agrega frases AND (todas deben matchear).
func (qb *ftsQueryBuilder) All(phrases ...string) *ftsQueryBuilder {
	qb.query.All = append(qb.query.All, phrases...)
	return qb
}

// Not agrega frases de exclusión.
func (qb *ftsQueryBuilder) Not(phrases ...string) *ftsQueryBuilder {
	qb.query.Not = append(qb.query.Not, phrases...)
	return qb
}

// Limit fija el máximo de resultados (<= 0 = sin límite).
func (qb *ftsQueryBuilder) Limit(n int) *ftsQueryBuilder {
	qb.query.Limit = n
	return qb
}

// Offset salta los primeros resultados del orden total (< 0 = 0).
func (qb *ftsQueryBuilder) Offset(n int) *ftsQueryBuilder {
	qb.query.Offset = n
	return qb
}

// Build materializa el FTSQuery.
func (qb *ftsQueryBuilder) Build() FTSQuery {
	return qb.query
}

// FTSSearchQ evalúa q sobre el índice name con ranking BM25 idéntico a
// FTSSearch: AND (All) = intersección pre-score, Limit/Offset post-orden.
// Funciona en tx de lectura o escritura. Índice inexistente →
// ErrBucketNotFound.
func (tx *Tx) FTSSearchQ(name []byte, q FTSQuery) ([]FTSResult, error) {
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

	anyToks, allToks, notToks := ftsQTokenize(q)
	if len(anyToks) == 0 && len(allToks) == 0 {
		return nil, nil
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

	_, matched, candidates, err := ftsQPostings(terms, anyToks, allToks)
	if err != nil {
		return nil, err
	}
	results, err := ftsQScore(terms, docs, docCount, totalTokens, candidates, matched, anyToks, allToks, notToks)
	if err != nil {
		return nil, err
	}
	return ftsQPaginate(results, q.Limit, q.Offset), nil
}

// ftsQTokenize es la etapa 1 de FTSSearchQ: tokeniza cada frase de
// Any/All/Not y une los tokens sin duplicados (igual que FTSSearch
// tokeniza su query).
func ftsQTokenize(q FTSQuery) (anyToks, allToks, notToks []string) {
	return ftsTokenizeAll(q.Any), ftsTokenizeAll(q.All), ftsTokenizeAll(q.Not)
}

// ftsQPostings es la etapa 2 de FTSSearchQ: lee los postings una sola vez
// por token distinto de Any/All y construye el mapa de candidatos
// (rowid → token → tf) más los matches para el score BM25. Sin cambio de
// semántica respecto al bloque original inline.
func ftsQPostings(terms *Bucket, anyToks, allToks []string) (map[string][]ftsPosting, []ftsTermMatch, map[uint64]map[string]uint64, error) {
	postingsOf := make(map[string][]ftsPosting, len(anyToks)+len(allToks))
	var matched []ftsTermMatch
	seen := make(map[string]struct{})
	for _, tok := range append(append([]string(nil), anyToks...), allToks...) {
		if _, dup := seen[tok]; dup {
			continue
		}
		seen[tok] = struct{}{}
		raw := terms.Get([]byte(tok))
		if raw == nil {
			continue
		}
		postings, err := ftsDecodePostings(raw)
		if err != nil {
			return nil, nil, nil, err
		}
		if len(postings) == 0 {
			continue
		}
		postingsOf[tok] = postings
		matched = append(matched, ftsTermMatch{term: tok, df: float64(len(postings))})
	}

	candidates := make(map[uint64]map[string]uint64)
	for tok, postings := range postingsOf {
		for _, p := range postings {
			tfs := candidates[p.rowid]
			if tfs == nil {
				tfs = make(map[string]uint64)
				candidates[p.rowid] = tfs
			}
			// tf ya fijado por el primer posting del token; postings
			// ordenados por rowid, un token aparece una vez por doc.
			if _, ok := tfs[tok]; !ok {
				tfs[tok] = p.tf
			}
		}
	}
	return postingsOf, matched, candidates, nil
}

// ftsQScore es la etapa 3 de FTSSearchQ: filtra candidatos (All =
// intersección pre-score; con Any no vacío exige ≥1 Any; Not excluye) y
// puntúa con el mismo BM25 + orden score-desc/rowid-asc de FTSSearch.
// Sin cambio de semántica respecto al bloque original inline.
func ftsQScore(terms, docs *Bucket, docCount, totalTokens uint64, candidates map[uint64]map[string]uint64, matched []ftsTermMatch, anyToks, allToks, notToks []string) ([]FTSResult, error) {
	n := float64(docCount)
	avgdl := float64(totalTokens) / n

	allSet := make(map[string]struct{}, len(allToks))
	for _, tok := range allToks {
		allSet[tok] = struct{}{}
	}
	anySet := make(map[string]struct{}, len(anyToks))
	for _, tok := range anyToks {
		anySet[tok] = struct{}{}
	}
	filtered := make([]uint64, 0, len(candidates))
	for rowid, tfs := range candidates {
		ok := true
		for tok := range allSet {
			if _, has := tfs[tok]; !has {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		if len(anySet) > 0 {
			hit := false
			for tok := range anySet {
				if _, has := tfs[tok]; has {
					hit = true
					break
				}
			}
			if !hit {
				continue
			}
		}
		filtered = append(filtered, rowid)
	}

	// Set de exclusión Not (cualquier token Not elimina el doc).
	if len(notToks) > 0 {
		excluded := make(map[uint64]struct{})
		for _, tok := range notToks {
			raw := terms.Get([]byte(tok))
			if raw == nil {
				continue
			}
			postings, err := ftsDecodePostings(raw)
			if err != nil {
				return nil, err
			}
			for _, p := range postings {
				excluded[p.rowid] = struct{}{}
			}
		}
		kept := filtered[:0]
		for _, rowid := range filtered {
			if _, bad := excluded[rowid]; !bad {
				kept = append(kept, rowid)
			}
		}
		filtered = kept
	}

	results := make([]FTSResult, 0, len(filtered))
	for _, rowid := range filtered {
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
			tf, ok := candidates[rowid][m.term]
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

// ftsQPaginate es la etapa 4 de FTSSearchQ: aplica Offset/Limit post-orden
// (Offset < 0 = 0; Offset más allá del total = vacío; Limit <= 0 = sin
// límite). Sin cambio de semántica respecto al bloque original inline.
func ftsQPaginate(results []FTSResult, limit, offset int) []FTSResult {
	if offset < 0 {
		offset = 0
	}
	if offset >= len(results) {
		return nil
	}
	results = results[offset:]
	if limit > 0 && len(results) > limit {
		results = results[:limit]
	}
	return results
}

// FTSSearchQ abre su propia tx de lectura.
// NO llamar dentro de otra tx/Update/View (como FTSSearch y los helpers CAS).
func (db *DB) FTSSearchQ(name []byte, q FTSQuery) ([]FTSResult, error) {
	var out []FTSResult
	err := db.View(func(tx *Tx) error {
		var err error
		out, err = tx.FTSSearchQ(name, q)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ftsTokenizeAll tokenizes each phrase and joins the tokens (no duplicates).
func ftsTokenizeAll(phrases []string) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, phrase := range phrases {
		for _, tok := range ftsTokenize(phrase) {
			if _, dup := seen[tok]; dup {
				continue
			}
			seen[tok] = struct{}{}
			out = append(out, tok)
		}
	}
	return out
}
