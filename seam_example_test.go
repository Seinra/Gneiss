package gneiss_test

// Runnable caller pins for the seam: any consumer (Astrin T2b or
// otherwise) follows these flows. No consumer-specific types involved.

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	gneiss "github.com/Seinra/gneiss/v2"
	gerr "github.com/Seinra/gneiss/v2/errors"
)

func mustSeam(err error) {
	if err != nil {
		panic(err)
	}
}

func openSeamExampleDB() (*gneiss.DB, func()) {
	dir, err := os.MkdirTemp("", "seam-example")
	mustSeam(err)
	db, err := gneiss.Open(filepath.Join(dir, "ex.db"), 0600, nil)
	mustSeam(err)
	mustSeam(db.DBEnsureSeamBuckets(gneiss.SeamRegistryBucket, gneiss.SeamDeliveryQueueBucket, gneiss.SeamIdempotencyBucket))
	return db, func() {
		mustSeam(db.Close())
		mustSeam(os.RemoveAll(dir))
	}
}

// ExampleDB_DBRegistryUpsert pins registry upsert + prefix scan.
func ExampleDB_DBRegistryUpsert() {
	db, done := openSeamExampleDB()
	defer done()

	mustSeam(db.DBRegistryUpsert(gneiss.SeamRegistryBucket, []byte("svc/api"), []byte("v1")))
	mustSeam(db.DBRegistryUpsert(gneiss.SeamRegistryBucket, []byte("svc/web"), []byte("v2")))

	mustSeam(db.View(func(tx *gneiss.Tx) error {
		seq, err := tx.SeamScan(gneiss.SeamRegistryBucket, []byte("svc/"))
		if err != nil {
			return err
		}
		n := 0
		for range seq {
			n++
		}
		fmt.Println("registry:", n)
		return nil
	}))
	// Output:
	// registry: 2
}

// ExampleDB_DBDeliveryEnqueue pins enqueue + claim + double-claim conflict.
func ExampleDB_DBDeliveryEnqueue() {
	db, done := openSeamExampleDB()
	defer done()

	key, err := db.DBDeliveryEnqueue(gneiss.SeamDeliveryQueueBucket, []byte("PENDING|job-1"))
	mustSeam(err)
	mustSeam(db.DBDeliveryClaim(gneiss.SeamDeliveryQueueBucket, key, []byte("PENDING|job-1"), []byte("CLAIMED|job-1")))

	err = db.DBDeliveryClaim(gneiss.SeamDeliveryQueueBucket, key, []byte("PENDING|job-1"), []byte("CLAIMED|job-1"))
	fmt.Println("conflict:", errors.Is(err, gerr.ErrCASConflict))
	// Output:
	// conflict: true
}

// ExampleTx_IdempotencyCreateOnly pins idempotency composed with enqueue
// in a single Update: a retried key aborts the whole tx, no duplicate.
func ExampleTx_IdempotencyCreateOnly() {
	db, done := openSeamExampleDB()
	defer done()

	mustSeam(db.Update(func(tx *gneiss.Tx) error {
		if err := tx.IdempotencyCreateOnly(gneiss.SeamIdempotencyBucket, []byte("op-1"), []byte("seen")); err != nil {
			return err
		}
		_, err := tx.DeliveryEnqueue(gneiss.SeamDeliveryQueueBucket, []byte("PENDING|job-1"))
		return err
	}))

	err := db.Update(func(tx *gneiss.Tx) error {
		if err := tx.IdempotencyCreateOnly(gneiss.SeamIdempotencyBucket, []byte("op-1"), []byte("seen")); err != nil {
			return err
		}
		_, err := tx.DeliveryEnqueue(gneiss.SeamDeliveryQueueBucket, []byte("PENDING|job-1-dup"))
		return err
	})
	fmt.Println("duplicate refused:", errors.Is(err, gerr.ErrCASConflict))

	mustSeam(db.View(func(tx *gneiss.Tx) error {
		seq, err := tx.SeamScan(gneiss.SeamDeliveryQueueBucket, nil)
		if err != nil {
			return err
		}
		n := 0
		for range seq {
			n++
		}
		fmt.Println("queue:", n)
		return nil
	}))
	// Output:
	// duplicate refused: true
	// queue: 1
}
