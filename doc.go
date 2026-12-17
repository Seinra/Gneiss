/*
package gneiss implements a low-level key/value store in pure Go. It supports
fully serializable transactions, ACID semantics, and lock-free MVCC with
multiple readers and a single writer. Gneiss can be used for projects that
want a simple data store without the need to add large dependencies such as
Postgres or MySQL.

Gneiss is a single-level, zero-copy, B+tree data store. This means that
Gneiss is optimized for fast read access and does not require recovery in
the event of a system crash. Transactions which have not finished
committing will simply be rolled back in the event of a crash — with one
qualification: on commit, dirty data pages are written, then the WAL
commit record is appended and fsynced, then the meta page is written and
fsynced (the data-file fsync is skipped when the WAL sidecar is active).
On Open, WAL-committed transactions newer than the durable meta page are
replayed, so a crash after the WAL fsync but before the meta fsync can
make that transaction visible on reopen.

The design of Gneiss is based on Howard Chu's LMDB database project.

Gneiss currently works on Windows, macOS, and Linux, with ports for AIX,
Android, OpenBSD, and Solaris. Wasm targets are compile-only: mmap is
unsupported there, so opening a database fails at Open.

# Basics

There are only a few types in Gneiss: DB, Bucket, Tx, and Cursor. The DB is
a collection of buckets and is represented by a data file plus its
`<db>.wal` WAL sidecar on disk. A bucket is
a collection of unique keys that are associated with values.

Transactions provide either read-only or read-write access to the database.
Read-only transactions can retrieve key/value pairs and can use Cursors to
iterate over the dataset sequentially. Read-write transactions can create and
delete buckets and can insert and remove keys. Only one read-write transaction
is allowed at a time.

# Caveats

The database uses a read-only, memory-mapped data file to ensure that
applications cannot corrupt the database, however, this means that keys and
values returned from Gneiss cannot be changed. Writing to a read-only byte slice
will cause Go to panic.

Keys and values retrieved from the database are only valid for the life of
the transaction. When used outside the transaction, these byte slices can
point to different data or can point to invalid memory which will cause a panic.

# Schema versions

Gneiss databases carry a schema version in the _meta bucket (see
SchemaVersion, Upgrade, RegisterSchemaUpgrade). Open fails closed on
unknown versions; upgrades are explicit and resumable. Downgrades are not
supported: restore the file from backup to go back to an older schema.
*/
package gneiss
