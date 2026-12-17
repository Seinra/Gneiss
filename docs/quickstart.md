# Gneiss quickstart

This page is the canonical getting-started path for the Gneiss Go
library: prerequisites, install, and one runnable program. For the full
manual (transactions, buckets, backups, tuning), see the
[README](../README.md).

## Prerequisites

- Go 1.27 or newer

## Install

```sh
go get github.com/Seinra/gneiss/v2@latest
```

This retrieves the library and updates your `go.mod` and `go.sum` files.

### Pin a version

For reproducible builds, pin an exact release instead of `@latest`:

```sh
go get github.com/Seinra/gneiss/v2@v2.3.0
```

The module path is lowercase `gneiss` with the `/v2` major-version suffix;
the package name is also `gneiss`, so no import alias is needed.

## Run a small program

Create a directory, run `go mod init example`, save the program below as
`main.go` in it, then run `go mod tidy && go run .`. The program opens a
database in a temporary directory, stores a key, and reads it back:

```go
package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/Seinra/gneiss/v2"
)

func main() {
	dir, err := os.MkdirTemp("", "gneiss-quickstart-*")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	db, err := gneiss.Open(filepath.Join(dir, "example.db"), 0600, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// Create a bucket and store a key/value pair in one transaction.
	err = db.Update(func(tx *gneiss.Tx) error {
		b, err := tx.CreateBucket([]byte("MyBucket"))
		if err != nil {
			return err
		}
		return b.Put([]byte("answer"), []byte("42"))
	})
	if err != nil {
		log.Fatal(err)
	}

	// Read the value back in a read-only transaction.
	err = db.View(func(tx *gneiss.Tx) error {
		v := tx.Bucket([]byte("MyBucket")).Get([]byte("answer"))
		fmt.Printf("The answer is: %s\n", v)
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
```

Expected output:

```text
The answer is: 42
```

File locking and open options are covered in
[Opening a database](../README.md#opening-a-database).

## What to read next

- [Transactions](../README.md#transactions) — read-write, read-only, and
  batch transactions, and managing them manually.
- [Using buckets](../README.md#using-buckets) — creating, retrieving, and
  deleting buckets, and storing key/value pairs in them.
- [WAL checkpoint discipline](../README.md#wal-checkpoint-discipline) —
  how the write-ahead log sidecar grows and how you bound it.
