Gneiss
=====

Gneiss **aims to be an embedded knowledge substrate for agents**: a durable,
queryable source of truth that lives inside your process. Its identity has
two layers that never break each other:

- *Type (does not change):* ordered key/value core in the bbolt lineage —
  B+tree, single-writer, ACID transactions.
- *Role (what is new):* the stable base behind every index an agent needs.
  If it is rebuildable from the primary, it may live outside it:
  replaceable derived indexes, and a rebuildable vector sidecar module
  in-repo (`Index`/`Search`/`Rebuild`, versioned alongside the engine).

Gneiss is **never a server database**: no network, no cluster, no RPC.
It embeds into agents and MCP servers as a library, with all data access
going through the host process. There is one data file plus a WAL sidecar
written on every commit, one writer at a time, and as many concurrent
readers as you need.

Architectural lineage: Gneiss descends from [bbolt][bbolt-upstream] (itself
a port of [Bolt][bolt], inspired by [LMDB][lmdb]) — B+tree, ACID, MVCC
with a single writer and multiple lock-free readers.

[bbolt-upstream]: https://github.com/etcd-io/bbolt
[bolt]: https://github.com/boltdb/bolt
[lmdb]: https://www.symas.com/symas-embedded-database-lmdb

**New here? Start with the [Quickstart](docs/quickstart.md), then come back here for the full manual.**

## Project Status

The on-disk format is stable and the API is fixed within major versions.
Unit tests and randomized black-box testing are used to ensure
database consistency and thread safety.

## Project versioning

Gneiss uses [semantic versioning](https://semver.org).
API should not change between patch and minor releases.
New minor versions may add additional features to the API.
New major versions may remove previously exported API (v2.0.2 superseded the
retracted v2.0.0/v2.0.1 tags and shipped the array freelist backend removal
as BREAKING; see [CHANGELOG/CHANGELOG-2.0.2.md](CHANGELOG/CHANGELOG-2.0.2.md)).

## Gneiss (this fork)

Fork of bbolt: same on-disk format (v1 readers ignore new
buckets), plus evolved Go APIs (v2.0.2 superseded the retracted
v2.0.0/v2.0.1 tags and shipped the array freelist backend removal as
BREAKING; see [CHANGELOG/CHANGELOG-2.0.2.md](CHANGELOG/CHANGELOG-2.0.2.md)). Behavior is pinned by `seam_test.go`,
`e2_test.go`, `cas_test.go` and the `BBOLT_VERIFY=all` suite (single `hashmap` backend).

Core identity: single-writer ACID primary, replaceable derived indexes
(FTS lives beside the core, not inside it), vector sidecar as an in-repo
rebuildable module, never a server. No domain-specific logic lives in the
engine — domains are packages on top.

| Area | What | Source |
| --- | --- | --- |
| E2 API v2 | Context-aware Tx, `SeekPrefix`/`All` iterators, FTS search builder (`FTSSearchQ`), `PutAndIndex` | `e2.go` |
| FTS index | Positional FTS index and postings, `CreateFTSIndex` | `fts.go` |
| CAS | `UpdateCAS`, `CreateOnly`, `UpdateCASWithRetry`, `PutAutoKey` | `cas.go` |
| Seam buckets | `registry` / `delivery_queue` / `idempotency` buckets: upsert, scan, enqueue, claim (`ErrCASConflict` on conflict) | `seam.go` |
| Bench | `bench` (single `hashmap` backend) | `cmd/gneiss` |
| Typed records | Deterministic CBOR record envelopes with schema-version migrations | `records/` |
| Declarative indexes | Secondary indexes declared per record type, maintained in-Tx | `index/` |
| Chunks | Content-addressed chunks with referrer refcount and GC | `chunks/` |
| History | Per-record history with chunk manifest and expiry sweep | `history/` |
| TTL policy | Per-key expiry sidecars with explicit batched sweep | `ttl.go` |
| Query builder | Composable `Find`/`Where`/`OrderBy`/`Limit` scans over indexes and FTS | `query.go` |
| Vector sidecar | `Index`/`Search`/`Rebuild` over a versioned on-disk store, per-handle `Pin` snapshots | `vector/` |
| SQLite import (W14) | SQLite/Limbo dump import harness over records, chunks, history, and vectors | `internal/importsqlite/w14.go` |
| WAL sidecar | `<db>.wal` commit log; explicit `CheckpointWAL` / `CheckpointIfNeeded` — normal commits never auto-checkpoint | `db.go`, `internal/wal/wal.go` |

## Table of Contents

- [Project Status](#project-status)
- [Project versioning](#project-versioning)
- [Gneiss (this fork)](#gneiss-this-fork)
- [Getting Started](#getting-started)
  - [Installing](#installing)
  - [Importing Gneiss](#importing-gneiss)
  - [Opening a database](#opening-a-database)
  - [Transactions](#transactions)
    - [Read-write transactions](#read-write-transactions)
    - [Read-only transactions](#read-only-transactions)
    - [Batch read-write transactions](#batch-read-write-transactions)
    - [Managing transactions manually](#managing-transactions-manually)
  - [Using buckets](#using-buckets)
  - [Using key/value pairs](#using-keyvalue-pairs)
  - [Autoincrementing integer for the bucket](#autoincrementing-integer-for-the-bucket)
  - [Iterating over keys](#iterating-over-keys)
    - [Prefix scans](#prefix-scans)
    - [Range scans](#range-scans)
    - [ForEach()](#foreach)
  - [Nested buckets](#nested-buckets)
  - [Database backups](#database-backups)
    - [Hot full backup](#hot-full-backup)
    - [Manual incremental backup](#manual-incremental-backup)
    - [WAL checkpoint discipline](#wal-checkpoint-discipline)
    - [Mmap and sync policy](#mmap-and-sync-policy)
  - [Statistics](#statistics)
  - [Read-Only Mode](#read-only-mode)
- [Caveats & Limitations](#caveats--limitations)
- [Reading the Source](#reading-the-source)
- [Known Issues](#known-issues)

## Getting Started

### Installing

To start using `gneiss` as a library:

```sh
$ go get github.com/Seinra/gneiss/v2@latest
```

Prerequisites, version pinning, and a runnable first program live in the
[Quickstart](docs/quickstart.md) — that page is the canonical getting-started
path; this README is the full manual.

To run the command line utility, execute:
```sh
$ go run github.com/Seinra/gneiss/v2/cmd/gneiss@latest
```

Run `go install` to install the `gneiss` command line utility into
your `$GOBIN` path, which defaults to `$GOPATH/bin` or `$HOME/go/bin` if the
`GOPATH` environment variable is not set.
```sh
$ go install github.com/Seinra/gneiss/v2/cmd/gneiss@latest
```

### Importing Gneiss

To use Gneiss as an embedded key-value store, import as:

```go
import "github.com/Seinra/gneiss/v2"

db, err := gneiss.Open(path, 0600, nil)
if err != nil {
  return err
}
defer db.Close()
```


### Opening a database

The top-level object in Gneiss is a `DB`. It is represented as a single file on
your disk and represents a consistent snapshot of your data.

To open your database, use the `gneiss.Open()` function. The
[Quickstart](docs/quickstart.md#run-a-small-program) shows a complete
`package main` program (open, create a bucket, store, read back, expected
output); the opening call itself is:

```go
db, err := gneiss.Open("my.db", 0600, nil)
```

Please note that Gneiss obtains a file lock on the data file so multiple processes
cannot open the same database at the same time. Opening an already open
database will cause it to hang until the other process closes it. To prevent
an indefinite wait you can pass a timeout option to the `Open()` function:

```go
db, err := gneiss.Open("my.db", 0600, &gneiss.Options{Timeout: 1 * time.Second})
```


### Transactions

Gneiss allows only one read-write transaction at a time but allows as many
read-only transactions as you want at a time. Each transaction has a consistent
view of the data as it existed when the transaction started.

Individual transactions and all objects created from them (e.g. buckets, keys)
are not thread safe. To work with data in multiple goroutines you must start
a transaction for each one or use locking to ensure only one goroutine accesses
a transaction at a time. Creating transaction from the `DB` is thread safe.

Transactions should not depend on one another and generally shouldn't be opened
simultaneously in the same goroutine. This can cause a deadlock as the read-write
transaction needs to periodically re-map the data file but it cannot do so while
any read-only transaction is open. Even a nested read-only transaction can cause
a deadlock, as the child transaction can block the parent transaction from releasing
its resources.

#### Read-write transactions

To start a read-write transaction, you can use the `DB.Update()` function:

```go
err := db.Update(func(tx *gneiss.Tx) error {
	...
	return nil
})
```

Inside the closure, you have a consistent view of the database. You commit the
transaction by returning `nil` at the end. You can also rollback the transaction
at any point by returning an error. All database operations are allowed inside
a read-write transaction.

Always check the return error as it will report any disk failures that can cause
your transaction to not complete. If you return an error within your closure
it will be passed through.


#### Read-only transactions

To start a read-only transaction, you can use the `DB.View()` function:

```go
err := db.View(func(tx *gneiss.Tx) error {
	...
	return nil
})
```

You also get a consistent view of the database within this closure, however,
no mutating operations are allowed within a read-only transaction. You can only
retrieve buckets, retrieve values, and copy the database within a read-only
transaction.


#### Batch read-write transactions

Each `DB.Update()` waits for disk to commit the writes. This overhead
can be minimized by combining multiple updates with the `DB.Batch()`
function:

```go
err := db.Batch(func(tx *gneiss.Tx) error {
	...
	return nil
})
```

Concurrent Batch calls are opportunistically combined into larger
transactions. Batch is only useful when there are multiple goroutines
calling it.

The trade-off is that `Batch` can call the given
function multiple times, if parts of the transaction fail. The
function must be idempotent and side effects must take effect only
after a successful return from `DB.Batch()`.

For example: don't display messages from inside the function, instead
set variables in the enclosing scope:

```go
var id uint64
err := db.Batch(func(tx *gneiss.Tx) error {
	// Find last key in bucket, decode as bigendian uint64, increment
	// by one, encode back to []byte, and add new key.
	...
	id = newValue
	return nil
})
if err != nil {
	return ...
}
fmt.Printf("Allocated ID %d\n", id)
```

In Gneiss, batched commits still go through the WAL sidecar like any other
commit; `Batch` saves syscalls by grouping, it does not change durability.
See [WAL checkpoint discipline](#wal-checkpoint-discipline) for how to bound
WAL growth under heavy batch writers.


#### Managing transactions manually

The `DB.View()` and `DB.Update()` functions are wrappers around the `DB.Begin()`
function. These helper functions start the transaction, execute a function,
and then safely close the transaction if an error is returned. This is the
recommended way to use transactions.

If you need the transaction handle itself (for example, to call `Tx.WriteTo`
or `Tx.CopyFile` for backups), use `DB.Begin()` directly and **always**
`Rollback` or `Commit`:

```go
// Start a writable transaction.
tx, err := db.Begin(true)
if err != nil {
    return err
}
defer tx.Rollback()

// Use the transaction...
_, err := tx.CreateBucket([]byte("MyBucket"))
if err != nil {
    return err
}

// Commit the transaction and check for error.
if err := tx.Commit(); err != nil {
    return err
}
```

The first argument to `DB.Begin()` is a boolean stating if the transaction
should be writable.


### Using buckets

Buckets are collections of key/value pairs within the database. All keys in a
bucket must be unique. You can create a bucket using the `Tx.CreateBucket()`
function:

```go
db.Update(func(tx *gneiss.Tx) error {
	b, err := tx.CreateBucket([]byte("MyBucket"))
	if err != nil {
		return fmt.Errorf("create bucket: %s", err)
	}
	return nil
})
```

You can retrieve an existing bucket using the `Tx.Bucket()` function:
```go
db.Update(func(tx *gneiss.Tx) error {
	b := tx.Bucket([]byte("MyBucket"))
	if b == nil {
		return errors.New("bucket does not exist")
	}
	return nil
})
```

You can also create a bucket only if it doesn't exist by using the
`Tx.CreateBucketIfNotExists()` function. It's a common pattern to call this
function for all your top-level buckets after you open your database so you can
guarantee that they exist for future transactions.

To delete a bucket, simply call the `Tx.DeleteBucket()` function.

### Using key/value pairs

To save a key/value pair to a bucket, use the `Bucket.Put()` function:

```go
db.Update(func(tx *gneiss.Tx) error {
	b := tx.Bucket([]byte("MyBucket"))
	err := b.Put([]byte("answer"), []byte("42"))
	return err
})
```

This will set the value of the `"answer"` key to `"42"` in the `MyBucket`
bucket. To retrieve this value, we can use the `Bucket.Get()` function:

```go
db.View(func(tx *gneiss.Tx) error {
	b := tx.Bucket([]byte("MyBucket"))
	v := b.Get([]byte("answer"))
	fmt.Printf("The answer is: %s\n", v)
	return nil
})
```

The `Get()` function does not return an error because its operation is
guaranteed to work (unless there is some kind of system failure). If the key
exists then it will return its byte slice value. If it doesn't exist then it
will return `nil`. It's important to note that you can have a zero-length value
set to a key which is different than the key not existing.

Use the `Bucket.Delete()` function to delete a key from the bucket:

```go
db.Update(func (tx *gneiss.Tx) error {
    b := tx.Bucket([]byte("MyBucket"))
    err := b.Delete([]byte("answer"))
    return err
})
```

Please note that values returned from `Get()` are only valid while the
transaction is open. If you need to use a value outside of the transaction
then you must use `copy()` to copy it to another byte slice.


### Autoincrementing integer for the bucket
By using the `NextSequence()` function, you can let Gneiss determine a sequence
which can be used as the unique identifier for your key/value pairs. See the
example below. This is a sketch: `Store`, `User`, and helpers such as `itob`
are your own types that you define.

```go
// CreateUser saves u to the store. The new user ID is set on u once the data is persisted.
func (s *Store) CreateUser(u *User) error {
    return s.db.Update(func(tx *gneiss.Tx) error {
        // Retrieve the users bucket.
        // This should be created when the DB is first opened.
        b := tx.Bucket([]byte("users"))

        // Generate ID for the user.
        // This returns an error only if the Tx is closed or not writeable.
        // That can't happen in an Update() call so I ignore the error check.
        id, _ := b.NextSequence()
        u.ID = int(id)

        // Marshal user data into bytes.
        buf, err := json.Marshal(u)
        if err != nil {
            return err
        }

        // Persist bytes to users bucket.
        return b.Put(itob(u.ID), buf)
    })
}

// itob returns an 8-byte big endian representation of v.
func itob(v int) []byte {
    b := make([]byte, 8)
    binary.BigEndian.PutUint64(b, uint64(v))
    return b
}

type User struct {
    ID int
    ...
}
```

### Iterating over keys

Gneiss stores its keys in byte-sorted order within a bucket. This makes sequential
iteration over these keys extremely fast. To iterate over keys we'll use a
`Cursor`:

```go
db.View(func(tx *gneiss.Tx) error {
	// Assume bucket exists and has keys
	b := tx.Bucket([]byte("MyBucket"))

	c := b.Cursor()

	for k, v := c.First(); k != nil; k, v = c.Next() {
		fmt.Printf("key=%s, value=%s\n", k, v)
	}

	return nil
})
```

The cursor allows you to move to a specific point in the list of keys and move
forward or backward through the keys one at a time.

The following functions are available on the cursor:

```
First()  Move to the first key.
Last()   Move to the last key.
Seek()   Move to a specific key.
Next()   Move to the next key.
Prev()   Move to the previous key.
```

Each of those functions has a return signature of `(key []byte, value []byte)`.
You must seek to a position using `First()`, `Last()`, or `Seek()` before calling
`Next()` or `Prev()`. If you do not seek to a position then these functions will
return a `nil` key.

If you remove key/value pairs during iteration, the cursor may automatically
move to the next position if present in current node each time removing a key.
When you call `c.Next()` after removing a key, it may skip one key/value pair.

During iteration, if the key is non-`nil` but the value is `nil`, that means
the key refers to a bucket rather than a value. Use `Bucket.Bucket()` to
access the sub-bucket.


#### Prefix scans

To iterate over a key prefix, combine `Seek()` with `bytes.HasPrefix()` — or,
in Gneiss code, use the `Bucket.SeekPrefix()` iterator (`e2.go`):

```go
db.View(func(tx *gneiss.Tx) error {
	// Assume bucket exists and has keys
	c := tx.Bucket([]byte("MyBucket")).Cursor()

	prefix := []byte("1234")
	for k, v := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
		fmt.Printf("key=%s, value=%s\n", k, v)
	}

	return nil
})
```

#### Range scans

Another common use case is scanning over a range such as a time range. If you
use a sortable time encoding such as RFC3339 then you can query a specific
date range like this:

```go
db.View(func(tx *gneiss.Tx) error {
	// Assume our events bucket exists and has RFC3339 encoded time keys.
	c := tx.Bucket([]byte("Events")).Cursor()

	// Our time range spans the 90's decade.
	min := []byte("1990-01-01T00:00:00Z")
	max := []byte("2000-01-01T00:00:00Z")

	// Iterate over the 90's.
	for k, v := c.Seek(min); k != nil && bytes.Compare(k, max) <= 0; k, v = c.Next() {
		fmt.Printf("%s: %s\n", k, v)
	}

	return nil
})
```

Note that, while RFC3339 is sortable, the Golang implementation of RFC3339Nano does not use a fixed number of digits after the decimal point and is therefore not sortable.


#### ForEach()

You can also use the function `ForEach()` if you know you'll be iterating over
all the keys in a bucket (or `Bucket.All()` for a Gneiss iterator, `e2.go`):

```go
db.View(func(tx *gneiss.Tx) error {
	// Assume bucket exists and has keys
	b := tx.Bucket([]byte("MyBucket"))

	b.ForEach(func(k, v []byte) error {
		fmt.Printf("key=%s, value=%s\n", k, v)
		return nil
	})
	return nil
})
```

Please note that keys and values in `ForEach()` are only valid while
the transaction is open. If you need to use a key or value outside of
the transaction, you must use `copy()` to copy it to another byte
slice.

### Nested buckets

You can also store a bucket in a key to create nested buckets. The API is the
same as the bucket management API on the `DB` object:

```go
func (*Bucket) CreateBucket(key []byte) (*Bucket, error)
func (*Bucket) CreateBucketIfNotExists(key []byte) (*Bucket, error)
func (*Bucket) DeleteBucket(key []byte) error
```

Say you had a multi-tenant application where the root level bucket was the account bucket. Inside of this bucket was a sequence of accounts which themselves are buckets. And inside the sequence bucket you could have many buckets pertaining to the Account itself (Users, Notes, etc) isolating the information into logical groupings — or, in substrate terms, one domain package per nested bucket, each with its own schema and migrations.




### Database backups

Gneiss is a single file so it's easy to backup. You can use the `Tx.WriteTo()`
function to write a consistent view of the database to a writer. If you call
this from a read-only transaction, it will perform a hot backup and not block
your other database reads and writes.

By default, it will use a regular file handle which will utilize the operating
system's page cache. See the [`Tx`](https://pkg.go.dev/github.com/Seinra/gneiss/v2#Tx)
documentation for information about optimizing for larger-than-RAM datasets.

One common use case is to backup over HTTP so you can use tools like `cURL` to
do database backups:

```go
func BackupHandleFunc(w http.ResponseWriter, req *http.Request) {
	err := db.View(func(tx *gneiss.Tx) error {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="my.db"`)
		w.Header().Set("Content-Length", strconv.Itoa(int(tx.Size())))
		_, err := tx.WriteTo(w)
		return err
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}
```

Then you can backup using this command:

```sh
$ curl http://localhost/backup > my.db
```

Or you can open your browser to `http://localhost/backup` and it will download
automatically.

If you want to backup to another file you can use the `Tx.CopyFile()` helper
function. A reader transaction is maintained during the copy, so it is safe to
keep using the database while a copy is in progress.

#### Hot full backup

You get a consistent point-in-time copy without stopping writers:

1. Open a read transaction with `db.View`.
2. Inside it, call `tx.WriteTo(w)` (any writer, e.g. an HTTP response) or
   `tx.CopyFile(path, mode)` (a file destination).
3. Alternatively, run `compact -o <dst> <src>`: it walks the source under a
   single read transaction and verifies the copy before reporting sizes.
   Verification is mandatory and always on — there is no opt-out flag.

- [ ] The copy ran inside a read transaction, so writers were never blocked.
- [ ] With `compact`, the `old -> new bytes (gain=...)` line printed, which only happens after verification passes.

#### Manual incremental backup

Gneiss does not ship automatic incremental backup; you assemble it from these
primitives:

1. Take a baseline with `db.View` + `tx.CopyFile(baseline, mode)`.
2. Retain the WAL sidecar (`<db>.wal`): copy the `.wal` file alongside the
   baseline, and do NOT call `CheckpointWAL` until the delta is safely
   copied — checkpointing discards the prefix you need.
3. On restore, keep the `<db>.wal` sidecar beside the restored baseline
   database file and simply reopen the database: replay happens on open.
   Copy the WAL before closing the original database, because a clean
   `Close` removes the `.wal` sidecar. A missing or mispaired `.wal`
   replays nothing. (Replay itself uses internal helpers that are not
   importable; keeping the sidecar beside the baseline is the public
   restore path.)

- [ ] Baseline and WAL delta cover the same point in time.
- [ ] No `CheckpointWAL` ran between the baseline and the delta copy.
- [ ] Restore keeps `<db>.wal` beside the baseline and reopens it, instead of concatenating raw files.

#### WAL checkpoint discipline

The WAL sidecar accepts at most 1 GiB of untrusted bytes
(`internal/wal/wal.go`); `Truncate` keeps files far below that. Normal
commits never auto-checkpoint — poll on your own schedule with
`db.CheckpointIfNeeded(threshold)` (production guidance: 256 MiB threshold)
or call `db.CheckpointWAL()` directly when your schedule allows. Call either
with no active write transaction. (`NeedsCheckpoint` itself lives on the
internal `wal.Writer`; outside `internal/wal`, use the `DB`-level helpers.)

- [ ] You checkpoint on your own schedule; normal commits do not do it for you (the `WithNoSyncWindow` / `BulkPutNoSync` epilogues call `CheckpointWAL` as their mandatory final step).
- [ ] `CheckpointWAL` runs with no active write transaction (it fails closed otherwise).
- [ ] `CheckpointWAL` never races vacuum: serialize the two by contract — a checkpoint racing vacuum fails closed while the vacuum probe transaction is installed.

#### Mmap and sync policy

| Option | Default | Effect |
|--------|---------|--------|
| `MaxSize` | `0` (no limit) | Refuses growth past this data-file size with an error instead of growing. |
| `NoSync` | `false` | **Deprecated.** Skips every fsync — data file and WAL sidecar alike. Unsafe: use only when you can replay or rebuild after a crash. Prefer `WithNoSyncWindow` / `BulkPutNoSync`, which sync before returning. |
| `InitialMmapSize` | `0` | Floor for the initial mapping. Read transactions stop blocking the writer once it is large enough to hold the mapping. |

Windows rule: on Windows the file is truncated to the mapping size at open
(`bolt_windows.go`), so opening with `InitialMmapSize` resizes the file
immediately (aligned to the page size). On other platforms the file grows
dynamically with written data regardless of `InitialMmapSize`.

`NoSync` is mutable after `Open` (`db.NoSync`), and the flag governs both
files together — flipping it changes WAL durability too, not just the data
file.


### Statistics

The database keeps a running count of many of the internal operations it
performs so you can better understand what's going on. Grab a snapshot with
`db.Stats()` and diff two points in time to see what happened in between:

```go
prev := db.Stats()
// ... work ...
cur := db.Stats()
diff := cur.Sub(&prev)
json.NewEncoder(os.Stderr).Encode(diff)
```

Pipe these stats to a service such as statsd for monitoring, or serve them
from an HTTP endpoint that performs a fixed-length sample.


### Read-Only Mode

Sometimes it is useful to open a shared, read-only database. Set the
`Options.ReadOnly` flag when opening. Read-only mode uses a shared lock to
allow multiple processes to read from the database, but it will block any
processes from opening the database in read-write mode.

```go
db, err := gneiss.Open("my.db", 0600, &gneiss.Options{ReadOnly: true})
if err != nil {
	log.Fatal(err)
}
```


## Caveats & Limitations

It's important to pick the right tool for the job and Gneiss is no exception.
Here are a few things to note when evaluating and using it:

* Gneiss is good for read intensive workloads. Sequential write performance is
  also fast but random writes can be slow. Use `DB.Batch()` to group
  concurrent writers; the WAL sidecar already journals every commit, and
  `CheckpointIfNeeded` bounds its growth — Gneiss ships that write-ahead
  log itself, so there is no separate one for you to add or run.

* Gneiss uses a B+tree internally so there can be a lot of random page access.
  SSDs provide a significant performance boost over spinning disks.

* Try to avoid long running read transactions. Gneiss uses copy-on-write so
  old pages cannot be reclaimed while an old transaction is using them.

* Byte slices returned from Gneiss are only valid during a transaction. Once the
  transaction has been committed or rolled back then the memory they point to
  can be reused by a new page or can be unmapped from virtual memory and you'll
  see an `unexpected fault address` panic when accessing it.

* Gneiss uses an exclusive write lock on the database file so it cannot be
  shared by multiple processes. A single writer, many readers — that is the
  whole concurrency model; there is no multi-writer mode to tune.

* Be careful when using `Bucket.FillPercent`. The default is 50%
  (`DefaultFillPercent`); setting a high fill percent for buckets with random
  inserts causes very poor page utilization. (`DB.BulkPut` sets an append-only
  preset per-Tx internally — that override never leaks into your buckets.)

* Use larger buckets in general. Smaller buckets causes poor page utilization
  once they become larger than the page size (typically 4KB).

* Bulk loading a lot of random writes into a new bucket can be slow as the
  page will not split until the transaction is committed. Randomly inserting
  more than 100,000 key/value pairs into a single new bucket in a single
  transaction is not advised. Prefer `DB.BulkPut` / `DB.BulkPutNoSync` for the
  bulk-load path (the `NoSync` variant keeps the caller's durability knob
  untouched and its batches survive close/reopen like any `Update` commit).

* Gneiss uses a memory-mapped file so the underlying operating system handles the
  caching of the data. Typically, the OS will cache as much of the file as it
  can in memory and will release memory as needed to other processes. This means
  that Gneiss can show very high memory usage when working with large databases.
  However, this is expected and the OS will release memory as needed. Gneiss can
  handle databases much larger than the available physical RAM, provided its
  memory-map fits in the process virtual address space. It may be problematic
  on 32-bits systems.

* The data structures in the database are memory mapped so the data file
  will be endian specific. This means that you cannot copy a database file from a
  little endian machine to a big endian machine and have it work. For most
  users this is not a concern since most modern CPUs are little endian.

* Because of the way pages are laid out on disk, Gneiss cannot truncate data files
  and return free pages back to the disk. Instead, Gneiss maintains a free list
  of unused pages within its data file. These free pages can be reused by later
  transactions. This works well for many use cases as databases generally tend
  to grow. However, it's important to note that deleting large chunks of data
  will not allow you to reclaim that space on disk — use `compact` to rewrite
  a smaller file.

* Removing key/value pairs in a bucket during iteration on the bucket using
  a cursor may not work properly. Each time when removing a key/value pair, the
  cursor may automatically move to the next position if present. When users
  call `c.Next()` after removing a key, it may skip one key/value pair.

* `DB.NoSync` (**Deprecated**) governs both files: with it on, every commit
  that returns `nil` can still be lost on crash — including the WAL sidecar
  fsync. Keep `NoSync` off and use `DB.Batch()` or `DB.BulkPut` for speed;
  for a bounded fast window use `WithNoSyncWindow` / `BulkPutNoSync`, which
  sync before returning `nil`. Reach for global `NoSync` only when you can
  replay or rebuild after a crash.


## Reading the Source

Gneiss is a relatively small code base for an embedded, serializable,
transactional key/value substrate, so it is a good starting point for people
interested in how agent memory engines work. Tour it as two layers — stable
core, replaceable derivation:

Core entry points (the primary — never broken apart):

- `Open()` (`db.go`) — Initializes the reference to the database: creates
  the file if needed, takes the exclusive lock, reads the meta pages,
  memory-maps the file, and replays the WAL sidecar when present.

- `DB.Begin()` (`db.go`) — Starts a read-only or read-write transaction.
  Only one read-write transaction can exist at a time (single-writer); the
  meta lock tracks open transactions for MVCC readers.

- `Bucket.Put()` / `Bucket.Get()` (`bucket.go`) — Write and read a key/value
  pair. `Put` traverses the B+tree with a cursor and materializes pages into
  in-memory nodes; `Get` returns a direct reference into the mmap (read-only
  Tx) or into a node (read-write Tx) — no allocation overhead, but the bytes
  die with the transaction.

- `Cursor` (`cursor.go`) — Traverses the B+tree of on-disk pages or in-memory
  nodes: `First`/`Last`/`Seek`/`Next`/`Prev`, transparent to the caller.

- `Tx.Commit()` (`tx.go`) — Flushes dirty nodes in durability order: data
  pages, then the WAL record plus `fsync`, then a checksummed meta page
  plus `fsync`, so a crash can never promote a half-written page. When the
  WAL sidecar is active the data-file `fdatasync` is skipped, because the
  WAL `fsync` makes the page images durable and the meta `fsync` flushes
  the same file's data pages.

Gneiss derivation layer (replaceable without migrating the truth):

- `e2.go` — Context-aware transactions (`UpdateContext`/`ViewContext`/
  `BatchContext`), `SeekPrefix`/`All` iterators, the FTS search builder
  (`FTSSearchQ`), `PutAndIndex`, CAS-merge helpers. The FTS index itself
  (creation and postings) lives in `fts.go`.

- `cas.go` — Compare-and-swap primitives: `UpdateCAS`, `CreateOnly`,
  `UpdateCASWithRetry`, `PutAutoKey`.

- `seam.go` — Ready-made bucket protocols on the same Tx: `registry`
  upserts and scans, `delivery_queue` enqueue/claim, `idempotency`
  create-only — conflicts surface as `ErrCASConflict`.

- WAL (`internal/wal/wal.go`, `db.go`) — The commit journal beside the data
  file: `ReadCommitted`/`ApplyCommitted` replay, explicit `CheckpointWAL` /
  `CheckpointIfNeeded`, 1 GiB untrusted-bytes cap.

- `records/` — Typed records: deterministic CBOR envelopes, record keys,
  and `schema_version` migrations.

- `index/` — Declarative secondary indexes over typed records, declared
  per type and maintained in-Tx.

- `chunks/` — Content-addressed chunk storage with referrer refcount and
  explicit garbage collection.

- `history/` — Per-record history with chunk manifests and a caller-driven
  expiry sweep.

- `ttl.go` — TTL policy: per-key expiry sidecars, passive live reads, and
  an explicit batched sweep (no background goroutine).

- `query.go` — Composable query builder (`Find`/`Where`/`OrderBy`/`Limit`)
  over secondary indexes and FTS.

- `vector/` — Vector sidecar: `Index`/`Search`/`Rebuild` over a versioned,
  signed on-disk store with per-handle `Pin` snapshots.

- `internal/importsqlite/w14.go` — W14 real-corpus harness converting
  SQLite/Limbo dumps into records, chunks, history, and vectors.

- `bench` (`cmd/gneiss`) — Single-`hashmap`-backend benchmark harness for
  measuring the substrate before changing it.

## Known Issues

- On Linux with the [ext4 fast-commit](https://lwn.net/Articles/842385/)
  feature enabled (kernel v5.10), database initialization can corrupt on
  abrupt power loss. Fixed in stable LTS patchlevels 5.10.94+ and 5.15.17+
  (ftruncate tracking), plus 5.15.27+ (ineligible-commit fallback); see
  [etcd-io/bbolt#562](https://github.com/etcd-io/bbolt/issues/562). This
  affects only first initialization of a new file, never an initialized one.

- Writing a zero-length value reads back as an empty `[]byte{}`, never `nil`.
  See [bbolt#726](https://github.com/etcd-io/bbolt/issues/726#issuecomment-2061694802).
