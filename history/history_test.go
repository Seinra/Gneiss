package history_test

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	gneiss "github.com/Seinra/gneiss/v2"
	"github.com/Seinra/gneiss/v2/chunks"
	"github.com/Seinra/gneiss/v2/history"
	"github.com/Seinra/gneiss/v2/records"
)

func openHistoryTestDB(t *testing.T) *gneiss.DB {
	t.Helper()
	db, err := gneiss.Open(filepath.Join(t.TempDir(), "history.db"), 0o600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func historyRecord(t *testing.T, typ string, payload string, now time.Time) records.Record {
	t.Helper()
	rec, err := records.NewRecordWithEntropy(typ, []byte(payload), now, bytes.NewReader(make([]byte, 32)))
	require.NoError(t, err)
	return rec
}

func historyPutRecord(t *testing.T, db *gneiss.DB, bucket string, rec records.Record) {
	t.Helper()
	raw, err := records.Marshal(rec)
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bkt, err := tx.CreateBucketIfNotExists([]byte(bucket))
		if err != nil {
			return err
		}
		return bkt.Put(rec.Key(), raw)
	}))
}

// T5 S1: new versions on update; AsOf resolves the latest version at ts.
func TestT5HistoryAppendLatestAsOf(t *testing.T) {
	db := openHistoryTestDB(t)
	ns := "notes"
	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Hour)

	rec := historyRecord(t, ns, "v1", t1)
	v1, err := appendVersion(t, db, ns, rec)
	require.NoError(t, err)
	require.Equal(t, uint64(1), v1)

	rec.Data = []byte("v2")
	rec.UpdatedAt = t2
	v2, err := appendVersion(t, db, ns, rec)
	require.NoError(t, err)
	require.Equal(t, uint64(2), v2)

	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		latest, seq, err := history.Latest(tx, ns, rec.ID.String())
		require.NoError(t, err)
		require.Equal(t, uint64(2), seq)
		require.Equal(t, []byte("v2"), latest.Data)

		got, err := history.Get(tx, ns, rec.ID.String(), 1)
		require.NoError(t, err)
		require.Equal(t, []byte("v1"), got.Data)

		atV1, err := history.AsOf(tx, ns, rec.ID.String(), t1.Add(30*time.Minute))
		require.NoError(t, err)
		require.Equal(t, []byte("v1"), atV1.Data)

		atV2, err := history.AsOf(tx, ns, rec.ID.String(), t2.Add(time.Minute))
		require.NoError(t, err)
		require.Equal(t, []byte("v2"), atV2.Data)

		_, err = history.AsOf(tx, ns, rec.ID.String(), t1.Add(-time.Minute))
		require.ErrorIs(t, err, history.ErrNoSuchVersion)
		return nil
	}))
}

func appendVersion(t *testing.T, db *gneiss.DB, ns string, rec records.Record) (uint64, error) {
	t.Helper()
	var seq uint64
	err := db.Update(func(tx *gneiss.Tx) error {
		var err error
		seq, err = history.Append(tx, ns, rec)
		return err
	})
	return seq, err
}

// T5 S1: Prune keeps the newest N versions.
func TestT5HistoryPrune(t *testing.T) {
	db := openHistoryTestDB(t)
	ns := "notes"
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	rec := historyRecord(t, ns, "v1", base)
	for i := uint64(1); i <= 3; i++ {
		rec.UpdatedAt = base.Add(time.Duration(i) * time.Hour)
		rec.Data = []byte{byte('a' + i)}
		_, err := appendVersion(t, db, ns, rec)
		require.NoError(t, err)
	}
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		dropped, err := history.Prune(tx, ns, rec.ID.String(), 2)
		require.NoError(t, err)
		require.Equal(t, 1, dropped)
		return nil
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, _, err := history.Latest(tx, ns, rec.ID.String())
		require.NoError(t, err)
		_, err = history.Get(tx, ns, rec.ID.String(), 1)
		require.ErrorIs(t, err, history.ErrNoSuchVersion)
		got, err := history.Get(tx, ns, rec.ID.String(), 3)
		require.NoError(t, err)
		require.Equal(t, []byte("d"), got.Data)
		return nil
	}))
}

// T5 chunk manifest: persist path round-trip (Key -> ordered chunk IDs)
// plus explicit drop.
func TestT5ManifestRoundTrip(t *testing.T) {
	db := openHistoryTestDB(t)
	ns := "docs"
	ids := []string{"c1", "c2", "c3"}
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return history.SetManifest(tx, ns, "rec-1", 7, ids)
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		ver, got, err := history.GetManifest(tx, ns, "rec-1")
		require.NoError(t, err)
		require.Equal(t, uint64(7), ver)
		require.Equal(t, ids, got)
		_, _, err = history.GetManifest(tx, ns, "missing")
		require.ErrorIs(t, err, history.ErrNoSuchManifest)
		return nil
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return history.DropManifest(tx, ns, "rec-1")
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, _, err := history.GetManifest(tx, ns, "rec-1")
		require.ErrorIs(t, err, history.ErrNoSuchManifest)
		return nil
	}))
}

// T5 manifest rebuild/verifier over record buckets (T4 need): rebuild
// derives the manifest from record Data; the verifier checks version +
// chunk presence in both directions.
func TestT5ManifestRebuildVerify(t *testing.T) {
	db := openHistoryTestDB(t)
	ns := "docs"
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	recA := historyRecord(t, ns, "payload-alpha-payload", base)
	recB := historyRecord(t, ns, "payload-beta-payload!", base.Add(time.Minute))
	historyPutRecord(t, db, ns, recA)
	historyPutRecord(t, db, ns, recB)

	// Chunk rows exist (written through the T4 path), manifest absent.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		if _, err := chunks.Put(tx, ns, string(recA.Key()), recA.Data, 8); err != nil {
			return err
		}
		_, err := chunks.Put(tx, ns, string(recB.Key()), recB.Data, 8)
		return err
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		n, err := history.RebuildManifest(tx, ns, 8, 3)
		require.NoError(t, err)
		require.Equal(t, 2, n)
		return history.VerifyManifest(tx, ns, 3)
	}))

	// Wrong schema version fails closed.
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		err := history.VerifyManifest(tx, ns, 4)
		require.ErrorIs(t, err, history.ErrManifestVersion)
		return nil
	}))

	// Missing chunk bytes fail closed.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, ids, err := history.GetManifest(tx, ns, string(recA.Key()))
		require.NoError(t, err)
		require.NotEmpty(t, ids)
		bkt := tx.Bucket(chunks.DataBucketName(ns))
		require.NotNil(t, bkt)
		return bkt.Delete([]byte(ids[0]))
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.Error(t, db.View(func(tx *gneiss.Tx) error {
			return history.VerifyManifest(tx, ns, 3)
		}))
		return nil
	}))
}

// T5 two watermarks, drop action: watermark 1 drops data + chunk
// referrers but keeps history; watermark 2 (past retention) drops
// history. GC runs before the record delete (hook observes the key).
func TestT5SweepTwoWatermarksDrop(t *testing.T) {
	db := openHistoryTestDB(t)
	ns := "docs"
	gneiss.SetExpiryPolicy(ns, gneiss.ExpiryPolicy{Action: gneiss.ExpiryDrop, HistoryRetention: time.Hour})
	t.Cleanup(func() { gneiss.SetExpiryPolicy(ns, gneiss.ExpiryPolicy{}) })
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	rec := historyRecord(t, ns, "0123456789abcdef", base)
	historyPutRecord(t, db, ns, rec)
	pinExpiry(t, db, ns, rec, base.Add(time.Minute))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		if _, err := chunks.Put(tx, ns, string(rec.Key()), rec.Data, 4); err != nil {
			return err
		}
		return history.SetManifest(tx, ns, string(rec.Key()), 1, manifestIDs(rec.Data, 4))
	}))

	hookSawKey := false
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		hook := history.ExpireHook(ns)
		wrapped := func(tx *gneiss.Tx, bucket, key []byte, dl time.Time) error {
			hookSawKey = tx.Bucket(bucket).Get(key) != nil
			return hook(tx, bucket, key, dl)
		}
		swept, _, err := tx.SweepDomain([]byte(ns), 10, base.Add(2*time.Minute), wrapped)
		require.NoError(t, err)
		require.Equal(t, 1, swept)
		return nil
	}))
	require.True(t, hookSawKey, "GC hook must run before the record delete")

	// Watermark 1: data + manifest + referrers gone, history kept.
	// (Collect needs a write tx, so it runs in its own Update.)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		collected, err := chunks.Collect(tx, ns)
		require.NoError(t, err)
		require.Equal(t, 4, collected)
		return nil
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.Nil(t, tx.GetLive([]byte(ns), rec.Key()))
		_, _, err := history.GetManifest(tx, ns, string(rec.Key()))
		require.ErrorIs(t, err, history.ErrNoSuchManifest)
		_, _, err = history.Latest(tx, ns, rec.ID.String())
		require.NoError(t, err)
		return nil
	}))

	// Watermark 2: deadline is base+1m and retention is 1h, so history is
	// due only after base+61m. Before that it survives; after, gone.
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		n, err := history.SweepExpired(tx, ns, 10, base.Add(30*time.Minute), time.Hour)
		require.NoError(t, err)
		require.Equal(t, 0, n)
		return nil
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		n, err := history.SweepExpired(tx, ns, 10, base.Add(2*time.Hour+time.Minute), time.Hour)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		return nil
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, _, err := history.Latest(tx, ns, rec.ID.String())
		require.ErrorIs(t, err, history.ErrNoSuchVersion)
		return nil
	}))
}

// T5 tombstone action: expired data is replaced by a tombstone (reads
// miss), history is kept per retention.
func TestT5SweepTombstoneKeepsHistory(t *testing.T) {
	db := openHistoryTestDB(t)
	ns := "tombs"
	gneiss.SetExpiryPolicy(ns, gneiss.ExpiryPolicy{Action: gneiss.ExpiryTombstone, HistoryRetention: time.Hour})
	t.Cleanup(func() { gneiss.SetExpiryPolicy(ns, gneiss.ExpiryPolicy{}) })
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	rec := historyRecord(t, ns, "payload", base)
	historyPutRecord(t, db, ns, rec)
	pinExpiry(t, db, ns, rec, base.Add(time.Minute))

	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		swept, _, err := tx.SweepDomain([]byte(ns), 10, base.Add(2*time.Minute), history.ExpireHook(ns))
		require.NoError(t, err)
		require.Equal(t, 1, swept)
		return nil
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		require.Nil(t, tx.GetLive([]byte(ns), rec.Key()))
		raw := tx.Bucket([]byte(ns)).Get(rec.Key())
		require.Equal(t, gneiss.TombstoneValue, raw)
		_, _, err := history.Latest(tx, ns, rec.ID.String())
		require.NoError(t, err)
		return nil
	}))
}

// T5 fix: tombstoned keys carry no manifest; Verify passes and Rebuild
// skips tombstone values.
func TestT5ManifestTombstoneAware(t *testing.T) {
	db := openHistoryTestDB(t)
	ns := "tombs2"
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	rec := historyRecord(t, ns, "payload-data-1234", base)
	historyPutRecord(t, db, ns, rec)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		if _, err := chunks.Put(tx, ns, string(rec.Key()), rec.Data, 4); err != nil {
			return err
		}
		return history.SetManifest(tx, ns, string(rec.Key()), 1, manifestIDs(rec.Data, 4))
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bkt := tx.Bucket([]byte(ns))
		require.NotNil(t, bkt)
		if err := bkt.Put(rec.Key(), gneiss.TombstoneValue); err != nil {
			return err
		}
		return history.DropManifest(tx, ns, string(rec.Key()))
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		return history.VerifyManifest(tx, ns, 1)
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		n, err := history.RebuildManifest(tx, ns, 4, 1)
		require.NoError(t, err)
		require.Equal(t, 0, n)
		return nil
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, _, err := history.GetManifest(tx, ns, string(rec.Key()))
		require.ErrorIs(t, err, history.ErrNoSuchManifest)
		return history.VerifyManifest(tx, ns, 1)
	}))
}

// T5 pin: SweepExpired due boundary is mark+retention <= now; exact ==now
// sweeps, 1ns before does not.
func TestT5SweepExpiredExactBoundary(t *testing.T) {
	db := openHistoryTestDB(t)
	ns := "bnd"
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	rec := historyRecord(t, ns, "v1", base)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		_, err := history.Append(tx, ns, rec)
		return err
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return history.MarkExpired(tx, ns, rec.ID.String(), base.Add(time.Minute))
	}))
	due := base.Add(time.Minute).Add(time.Hour)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		n, err := history.SweepExpired(tx, ns, 10, due.Add(-time.Nanosecond), time.Hour)
		require.NoError(t, err)
		require.Equal(t, 0, n)
		return nil
	}))
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		n, err := history.SweepExpired(tx, ns, 10, due, time.Hour)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		return nil
	}))
}

// T5 fix: empty seq part rejects with ErrNoSuchVersion.
func TestT5SplitHistoryKeyEmptySeq(t *testing.T) {
	db := openHistoryTestDB(t)
	ns := "badseq"
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	rec := historyRecord(t, ns, "v1", base)
	raw, err := records.Marshal(rec)
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		bkt, err := tx.CreateBucketIfNotExists(history.HistoryBucketName(ns))
		require.NoError(t, err)
		return bkt.Put([]byte(rec.ID.String()+"/"), raw)
	}))
	require.NoError(t, db.View(func(tx *gneiss.Tx) error {
		_, _, err := history.Latest(tx, ns, rec.ID.String())
		require.ErrorIs(t, err, history.ErrNoSuchVersion)
		return nil
	}))
}

func pinExpiry(t *testing.T, db *gneiss.DB, ns string, rec records.Record, dl time.Time) {
	t.Helper()
	require.NoError(t, db.Update(func(tx *gneiss.Tx) error {
		return tx.SetExpiry([]byte(ns), rec.Key(), dl)
	}))
}

func manifestIDs(payload []byte, size int) []string {
	var out []string
	for _, p := range chunks.Split(payload, size) {
		out = append(out, records.ChunkKey(p))
	}
	return out
}
