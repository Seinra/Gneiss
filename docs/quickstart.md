# Gneiss quickstart

Gneiss is an embedded key/value store that runs inside your Go process:
one writer, many concurrent readers, ACID transactions. This page takes
you from an empty directory to a database file you can open, write to,
and read back.

## Prerequisites

- Go 1.27 or newer

## Install

```sh
go get github.com/Seinra/gneiss/v2@latest
```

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

Open creates the database file if it does not exist yet and exclusively
locks it while your process holds it, so a second read-write process
opening the same file waits until the first one closes it.

## What to read next

- [Transactions](../README.md#transactions) — read-write, read-only, and
  batch transactions, and managing them manually.
- [Using buckets](../README.md#using-buckets) — creating, retrieving, and
  deleting buckets, and storing key/value pairs in them.
- [WAL checkpoint discipline](../README.md#wal-checkpoint-discipline) —
  how the write-ahead log sidecar grows and how you bound it.
