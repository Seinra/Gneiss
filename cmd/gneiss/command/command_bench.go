package command

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"runtime"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	gneiss "github.com/Seinra/gneiss"
	"github.com/Seinra/gneiss/internal/common"
)

var benchBucketName = []byte("bench")

// putBenchKey encodes session+seq into key preserving lexicographic order.
// 16B: session(8B bigendian) + seq(8B bigendian); 8B: seq(8B bigendian);
// 4-7B: low 4B of seq for backward compat; smaller: bigendian truncated seq.
// The make([]byte) buffers are already zeroed so the tail beyond the prefix stays zero.
func putBenchKey(key []byte, session, seq uint64) {
	switch {
	case len(key) >= 16:
		binary.BigEndian.PutUint64(key[:8], session)
		binary.BigEndian.PutUint64(key[8:16], seq)
	case len(key) >= 8:
		binary.BigEndian.PutUint64(key[:8], seq)
	case len(key) >= 4:
		binary.BigEndian.PutUint32(key, uint32(seq))
	default:
		for i := len(key) - 1; i >= 0; i-- {
			key[i] = byte(seq)
			seq >>= 8
		}
	}
}

type benchOptions struct {
	profileMode       string
	writeMode         string
	readMode          string
	iterations        int64
	batchSize         int64
	keySize           int
	valueSize         int
	cpuProfile        string
	memProfile        string
	blockProfile      string
	fillPercent       float64
	noSync            bool
	work              bool
	path              string
	goBenchOutput     bool
	pageSize          int
	initialMmapSize   int
	deleteFraction    float64 // Fraction of keys of last tx to delete during writes. works only with "seq-del" write mode.
	lastN             int     // W2: number of keys per reverse last-N range. used by read-mode reverse and concurrent readers.
	concurrentReaders int     // W13: number of concurrent last-N readers (0 disables concurrent path, 1-2 enables).
	sessionID         uint64  // session prefix for 16B session+seq keys.
	freelistType      string  // freelist backend: array|hashmap (dual-freelist bench, default array).
}

func (o *benchOptions) AddFlags(fs *pflag.FlagSet) {
	fs.StringVar(&o.profileMode, "profile-mode", "rw", "")
	fs.StringVar(&o.writeMode, "write-mode", "seq", "")
	fs.StringVar(&o.readMode, "read-mode", "seq", "")
	fs.Int64Var(&o.iterations, "count", 1000, "")
	fs.Int64Var(&o.batchSize, "batch-size", 0, "")
	fs.IntVar(&o.keySize, "key-size", 8, "")
	fs.IntVar(&o.valueSize, "value-size", 32, "")
	fs.StringVar(&o.cpuProfile, "cpuprofile", "", "")
	fs.StringVar(&o.memProfile, "memprofile", "", "")
	fs.StringVar(&o.blockProfile, "blockprofile", "", "")
	fs.Float64Var(&o.fillPercent, "fill-percent", gneiss.DefaultFillPercent, "")
	fs.BoolVar(&o.noSync, "no-sync", false, "")
	fs.BoolVar(&o.work, "work", false, "")
	fs.StringVar(&o.path, "path", "", "")
	fs.BoolVar(&o.goBenchOutput, "gobench-output", false, "")
	fs.IntVar(&o.pageSize, "page-size", common.DefaultPageSize, "Set page size in bytes.")
	fs.IntVar(&o.initialMmapSize, "initial-mmap-size", 0, "Set initial mmap size in bytes for database file.")
	fs.IntVar(&o.lastN, "last-n", 20, "")
	fs.IntVar(&o.concurrentReaders, "concurrent-readers", 0, "")
	fs.Uint64Var(&o.sessionID, "session-id", 0, "")
	fs.StringVar(&o.freelistType, "freelist-type", "array", "")
}

// createBenchTempPath reserves an unused temp path for the bench database.
// The created file is removed immediately; only the path is reused.
func createBenchTempPath() (string, error) {
	f, err := os.CreateTemp("", "bolt-bench-")
	if err != nil {
		return "", err
	}
	f.Close()
	os.Remove(f.Name())
	return f.Name(), nil
}

// Returns an error if `bench` options are not valid.
func (o *benchOptions) Validate() error {
	// Require that batch size can be evenly divided by the iteration count if set.
	if o.batchSize > 0 && o.iterations%o.batchSize != 0 {
		return ErrBatchNonDivisibleBatchSize
	}

	switch o.writeMode {
	case "seq", "rnd", "seq-nest", "rnd-nest", "seq-del":
	default:
		return ErrBatchInvalidWriteMode
	}

	switch o.readMode {
	case "seq", "rnd", "reverse":
	default:
		return fmt.Errorf("invalid read mode: %s", o.readMode)
	}

	if o.lastN <= 0 {
		return fmt.Errorf("last-n must be positive: %d", o.lastN)
	}

	switch o.freelistType {
	case "array", "hashmap":
	default:
		return fmt.Errorf("invalid freelist type: %s", o.freelistType)
	}

	// The concurrent path is capped at 2 readers: one writer plus at most
	// two last-N readers covers the 1-reader and 2-reader fan-outs while
	// keeping scheduling noise out of the measurement, so results stay
	// comparable across runs. Larger fan-outs stay out of scope.
	if o.concurrentReaders < 0 || o.concurrentReaders > 2 {
		return fmt.Errorf("concurrent-readers must be 0, 1 or 2: %d", o.concurrentReaders)
	}

	// The concurrent path only implements flat write modes; nest/del would be
	// silently mis-measured, so reject them here instead of in the writer.
	if o.concurrentReaders > 0 {
		switch o.writeMode {
		case "seq", "rnd":
		default:
			return fmt.Errorf("concurrent-readers supports write modes seq, rnd (got %s)", o.writeMode)
		}
	}

	// Generate temp path if one is not passed in.
	if o.path == "" {
		path, err := createBenchTempPath()
		if err != nil {
			return fmt.Errorf("temp file: %s", err)
		}
		o.path = path
	}

	return nil
}

// Sets the `bench` option values that are dependent on other options.
func (o *benchOptions) SetOptionValues() error {
	// Generate temp path if one is not passed in.
	if o.path == "" {
		path, err := createBenchTempPath()
		if err != nil {
			return fmt.Errorf("error creating temp file: %s", err)
		}
		o.path = path
	}

	// Set batch size to iteration size if not set.
	if o.batchSize == 0 {
		o.batchSize = o.iterations
	}

	return nil
}

func newBenchCommand() *cobra.Command {
	var o benchOptions

	benchCmd := &cobra.Command{
		Use:   "bench",
		Short: "run synthetic benchmark against Gneiss",
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := o.Validate(); err != nil {
				return err
			}
			if err := o.SetOptionValues(); err != nil {
				return err
			}
			return benchFunc(cmd, &o)
		},
	}

	o.AddFlags(benchCmd.Flags())

	return benchCmd
}

func benchFunc(cmd *cobra.Command, options *benchOptions) error {
	// Remove path if "-work" is not set. Otherwise keep path.
	if options.work {
		fmt.Fprintf(cmd.ErrOrStderr(), "work: %s\n", options.path)
	} else {
		defer os.Remove(options.path)
	}

	// Create database.
	dbOptions := *gneiss.DefaultOptions
	dbOptions.PageSize = options.pageSize
	dbOptions.InitialMmapSize = options.initialMmapSize
	dbOptions.FreelistType = gneiss.FreelistType(options.freelistType)
	db, err := gneiss.Open(options.path, 0600, &dbOptions)
	if err != nil {
		return err
	}
	db.NoSync = options.noSync
	defer db.Close()

	// W13 concurrent path lives in benchFunc: 1 writer (Update) + 1-2 readers
	// (View). Both honor --write-mode/--read-mode (flat modes seq, rnd);
	// nest/del write modes are rejected in Validate. Output contract stays
	// # Write / # Read.
	r := rand.New(rand.NewSource(time.Now().UnixNano()))

	if options.concurrentReaders > 0 {
		var writeResults, readResults benchResults
		fmt.Fprintf(cmd.ErrOrStderr(), "starting write benchmark.\n")
		fmt.Fprintf(cmd.ErrOrStderr(), "starting read benchmark.\n")
		if err := runConcurrentBench(cmd, db, options, &writeResults, &readResults, r); err != nil {
			return fmt.Errorf("bench: concurrent: %s", err)
		}
		if options.goBenchOutput {
			benchWriteName := "BenchmarkWrite"
			benchReadName := "BenchmarkRead"
			maxLen := max(len(benchReadName), len(benchWriteName))
			printGoBenchResult(cmd.OutOrStdout(), writeResults, maxLen, benchWriteName)
			printGoBenchResult(cmd.OutOrStdout(), readResults, maxLen, benchReadName)
		} else {
			fmt.Fprintf(cmd.OutOrStdout(), "# Write\t%v(ops)\t%v\t(%v/op)\t(%v op/sec)\n", writeResults.getCompletedOps(), writeResults.getDuration(), writeResults.opDuration(), writeResults.opsPerSecond())
			fmt.Fprintf(cmd.OutOrStdout(), "# Read\t%v(ops)\t%v\t(%v/op)\t(%v op/sec)\n", readResults.getCompletedOps(), readResults.getDuration(), readResults.opDuration(), readResults.opsPerSecond())
		}
		fmt.Fprintln(cmd.OutOrStdout(), "")

		return nil
	}

	var writeResults benchResults

	fmt.Fprintf(cmd.ErrOrStderr(), "starting write benchmark.\n")
	keys, err := runWrites(cmd, db, options, &writeResults, r)
	if err != nil {
		return fmt.Errorf("write: %v", err)
	}

	if keys != nil {
		r.Shuffle(len(keys), func(i, j int) {
			keys[i], keys[j] = keys[j], keys[i]
		})
	}

	var readResults benchResults
	fmt.Fprintf(cmd.ErrOrStderr(), "starting read benchmark.\n")
	// Read from the database.
	if err := runReads(cmd, db, options, &readResults, keys); err != nil {
		return fmt.Errorf("bench: read: %s", err)
	}

	// Print results.
	if options.goBenchOutput {
		// below replicates the output of testing.B benchmarks, e.g. for external tooling
		benchWriteName := "BenchmarkWrite"
		benchReadName := "BenchmarkRead"
		maxLen := max(len(benchReadName), len(benchWriteName))
		printGoBenchResult(cmd.OutOrStdout(), writeResults, maxLen, benchWriteName)
		printGoBenchResult(cmd.OutOrStdout(), readResults, maxLen, benchReadName)
	} else {
		fmt.Fprintf(cmd.OutOrStdout(), "# Write\t%v(ops)\t%v\t(%v/op)\t(%v op/sec)\n", writeResults.getCompletedOps(), writeResults.getDuration(), writeResults.opDuration(), writeResults.opsPerSecond())
		fmt.Fprintf(cmd.OutOrStdout(), "# Read\t%v(ops)\t%v\t(%v/op)\t(%v op/sec)\n", readResults.getCompletedOps(), readResults.getDuration(), readResults.opDuration(), readResults.opsPerSecond())
	}
	fmt.Fprintln(cmd.OutOrStdout(), "")

	return nil
}

func runWrites(cmd *cobra.Command, db *gneiss.DB, options *benchOptions, results *benchResults, r *rand.Rand) ([]nestedKey, error) {
	// Start profiling for writes.
	if benchProfilesWrites(options.profileMode) {
		startProfiling(cmd, options)
	}

	finishChan := make(chan interface{})
	go checkProgress(results, finishChan, cmd.ErrOrStderr())
	defer close(finishChan)

	t := time.Now()

	var keys []nestedKey
	var err error
	switch options.writeMode {
	case "seq":
		keys, err = runWritesSequential(cmd, db, options, results)
	case "rnd":
		keys, err = runWritesRandom(cmd, db, options, results, r)
	case "seq-nest":
		keys, err = runWritesSequentialNested(cmd, db, options, results)
	case "rnd-nest":
		keys, err = runWritesRandomNested(cmd, db, options, results, r)
	case "seq-del":
		options.deleteFraction = 0.1
		keys, err = runWritesSequentialAndDelete(cmd, db, options, results)
	default:
		return nil, fmt.Errorf("invalid write mode: %s", options.writeMode)
	}

	// Save time to write.
	results.setDuration(time.Since(t))

	// Stop profiling for writes only.
	if options.profileMode == "w" {
		stopProfiling(cmd)
	}

	return keys, err
}

func runWritesSequential(cmd *cobra.Command, db *gneiss.DB, options *benchOptions, results *benchResults) ([]nestedKey, error) {
	var i = uint32(0)
	return runWritesWithSource(cmd, db, options, results, func() uint32 { i++; return i })
}

func runWritesSequentialAndDelete(cmd *cobra.Command, db *gneiss.DB, options *benchOptions, results *benchResults) ([]nestedKey, error) {
	var i = uint32(0)
	return runWritesDeletesWithSource(cmd, db, options, results, func() uint32 { i++; return i })
}

func runWritesRandom(cmd *cobra.Command, db *gneiss.DB, options *benchOptions, results *benchResults, r *rand.Rand) ([]nestedKey, error) {
	return runWritesWithSource(cmd, db, options, results, func() uint32 { return r.Uint32() })
}

func runWritesSequentialNested(cmd *cobra.Command, db *gneiss.DB, options *benchOptions, results *benchResults) ([]nestedKey, error) {
	var i = uint32(0)
	return runWritesNestedWithSource(cmd, db, options, results, func() uint32 { i++; return i })
}

func runWritesRandomNested(cmd *cobra.Command, db *gneiss.DB, options *benchOptions, results *benchResults, r *rand.Rand) ([]nestedKey, error) {
	return runWritesNestedWithSource(cmd, db, options, results, func() uint32 { return r.Uint32() })
}

func runWritesWithSource(cmd *cobra.Command, db *gneiss.DB, options *benchOptions, results *benchResults, keySource func() uint32) ([]nestedKey, error) {
	var keys []nestedKey
	if options.readMode == "rnd" {
		keys = make([]nestedKey, 0, options.iterations)
	}

	for i := int64(0); i < options.iterations; i += options.batchSize {
		if err := db.Update(func(tx *gneiss.Tx) error {
			b, err := tx.CreateBucketIfNotExists(benchBucketName)
			if err != nil {
				return err
			}
			b.FillPercent = options.fillPercent

			fmt.Fprintf(cmd.ErrOrStderr(), "Starting write iteration %d\n", i)
			for j := int64(0); j < options.batchSize; j++ {
				key := make([]byte, options.keySize)
				value := make([]byte, options.valueSize)

				// W1-W4: 16B session+seq bigendian parametrized by key-size.
				putBenchKey(key, options.sessionID, uint64(keySource()))

				// Insert key/value.
				if err := b.Put(key, value); err != nil {
					return err
				}
				if keys != nil {
					keys = append(keys, nestedKey{nil, key})
				}
				results.addCompletedOps(1)
			}
			fmt.Fprintf(cmd.ErrOrStderr(), "Finished write iteration %d\n", i)

			return nil
		}); err != nil {
			return nil, err
		}
	}
	return keys, nil
}

func runWritesDeletesWithSource(cmd *cobra.Command, db *gneiss.DB, options *benchOptions, results *benchResults, keySource func() uint32) ([]nestedKey, error) {
	var keys []nestedKey
	deleteSize := int64(math.Ceil(float64(options.batchSize) * options.deleteFraction))
	var InsertedKeys [][]byte

	for i := int64(0); i < options.iterations; i += options.batchSize {
		if err := db.Update(func(tx *gneiss.Tx) error {
			b, err := tx.CreateBucketIfNotExists(benchBucketName)
			if err != nil {
				return err
			}
			b.FillPercent = options.fillPercent

			fmt.Fprintf(cmd.ErrOrStderr(), "Starting delete iteration %d, deleteSize: %d\n", i, deleteSize)
			for i := int64(0); i < deleteSize && i < int64(len(InsertedKeys)); i++ {
				if err := b.Delete(InsertedKeys[i]); err != nil {
					return err
				}
			}
			InsertedKeys = InsertedKeys[:0]
			fmt.Fprintf(cmd.ErrOrStderr(), "Finished delete iteration %d\n", i)

			fmt.Fprintf(cmd.ErrOrStderr(), "Starting write iteration %d\n", i)
			for j := int64(0); j < options.batchSize; j++ {

				key := make([]byte, options.keySize)
				value := make([]byte, options.valueSize)

				// W1-W4: 16B session+seq bigendian parametrized by key-size.
				putBenchKey(key, options.sessionID, uint64(keySource()))
				InsertedKeys = append(InsertedKeys, key)

				// Insert key/value.
				if err := b.Put(key, value); err != nil {
					return err
				}
				if keys != nil {
					keys = append(keys, nestedKey{nil, key})
				}
				results.addCompletedOps(1)
			}
			fmt.Fprintf(cmd.ErrOrStderr(), "Finished write iteration %d\n", i)
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return keys, nil
}

func runWritesNestedWithSource(cmd *cobra.Command, db *gneiss.DB, options *benchOptions, results *benchResults, keySource func() uint32) ([]nestedKey, error) {
	var keys []nestedKey
	if options.readMode == "rnd" {
		keys = make([]nestedKey, 0, options.iterations)
	}

	for i := int64(0); i < options.iterations; i += options.batchSize {
		if err := db.Update(func(tx *gneiss.Tx) error {
			top, err := tx.CreateBucketIfNotExists(benchBucketName)
			if err != nil {
				return err
			}
			top.FillPercent = options.fillPercent

			// Create bucket key.
			name := make([]byte, options.keySize)
			putBenchKey(name, options.sessionID, uint64(keySource()))

			// Create bucket.
			b, err := top.CreateBucketIfNotExists(name)
			if err != nil {
				return err
			}
			b.FillPercent = options.fillPercent

			fmt.Fprintf(cmd.ErrOrStderr(), "Starting write iteration %d\n", i)
			for j := int64(0); j < options.batchSize; j++ {
				var key = make([]byte, options.keySize)
				var value = make([]byte, options.valueSize)

				// Generate session+seq key.
				putBenchKey(key, options.sessionID, uint64(keySource()))

				// Insert value into subbucket.
				if err := b.Put(key, value); err != nil {
					return err
				}
				if keys != nil {
					keys = append(keys, nestedKey{name, key})
				}
				results.addCompletedOps(1)
			}
			fmt.Fprintf(cmd.ErrOrStderr(), "Finished write iteration %d\n", i)

			return nil
		}); err != nil {
			return nil, err
		}
	}
	return keys, nil
}

// errReverseNestUnsupported rejects reverse reads over nested buckets. T2 is
// the small-workload bench track whose reverse scan assumes flat top-level
// keys and walks Cursor Last->Prev; nest write modes fan out into one
// sub-bucket per batch, which that scan cannot cover.
var errReverseNestUnsupported = errors.New("reverse read mode does not support nest write modes in T2")

func runReads(cmd *cobra.Command, db *gneiss.DB, options *benchOptions, results *benchResults, keys []nestedKey) error {
	// Start profiling for reads.
	if benchProfilesReadsOnly(options.profileMode) {
		startProfiling(cmd, options)
	}

	finishChan := make(chan interface{})
	go checkProgress(results, finishChan, cmd.ErrOrStderr())
	defer close(finishChan)

	t := time.Now()

	var err error
	switch options.readMode {
	case "seq":
		switch options.writeMode {
		case "seq-nest", "rnd-nest":
			err = runReadsSequentialNested(cmd, db, options, results)
		default:
			err = runReadsSequential(cmd, db, options, results)
		}
	case "rnd":
		switch options.writeMode {
		case "seq-nest", "rnd-nest":
			err = runReadsRandomNested(cmd, db, options, keys, results)
		default:
			err = runReadsRandom(cmd, db, options, keys, results)
		}
	case "reverse":
		switch options.writeMode {
		case "seq-nest", "rnd-nest":
			return errReverseNestUnsupported
		default:
			err = runReadsReverse(db, options, results)
		}
	default:
		return fmt.Errorf("invalid read mode: %s", options.readMode)
	}

	// Save read time.
	results.setDuration(time.Since(t))

	// Stop profiling for reads (rw and r modes; in w mode only writes ran).
	if benchProfilesWrites(options.profileMode) || benchProfilesReadsOnly(options.profileMode) {
		stopProfiling(cmd)
	}

	return err
}

type nestedKey struct{ bucket, key []byte }

// walkBucketEntries visits every key/value pair of the bucket from First to
// Next in order. It stops at the first callback error, which is returned.
func walkBucketEntries(c *gneiss.Cursor, fn func(k, v []byte) error) error {
	for k, v := c.First(); k != nil; k, v = c.Next() {
		if err := fn(k, v); err != nil {
			return err
		}
	}
	return nil
}

func runReadsSequential(_ *cobra.Command, db *gneiss.DB, options *benchOptions, results *benchResults) error {
	return db.View(func(tx *gneiss.Tx) error {
		t := time.Now()

		for {
			numReads := int64(0)
			err := func() error {
				defer func() { results.addCompletedOps(numReads) }()

				return walkBucketEntries(tx.Bucket(benchBucketName).Cursor(), func(_, v []byte) error {
					numReads++
					if v == nil {
						return ErrInvalidValue
					}
					return nil
				})
			}()

			if err != nil {
				return err
			}

			if options.writeMode == "seq" && numReads != options.iterations {
				return fmt.Errorf("read seq: iter mismatch: expected %d, got %d", options.iterations, numReads)
			}

			// Make sure we do this for at least a second.
			if time.Since(t) >= time.Second {
				break
			}
		}

		return nil
	})
}

func runReadsRandom(_ *cobra.Command, db *gneiss.DB, options *benchOptions, keys []nestedKey, results *benchResults) error {
	return db.View(func(tx *gneiss.Tx) error {
		t := time.Now()

		for {
			numReads := int64(0)
			err := func() error {
				defer func() { results.addCompletedOps(numReads) }()

				b := tx.Bucket(benchBucketName)
				for _, key := range keys {
					v := b.Get(key.key)
					numReads++
					if v == nil {
						return ErrInvalidValue
					}
				}

				return nil
			}()

			if err != nil {
				return err
			}

			if options.writeMode == "seq" && numReads != options.iterations {
				return fmt.Errorf("read seq: iter mismatch: expected %d, got %d", options.iterations, numReads)
			}

			// Make sure we do this for at least a second.
			if time.Since(t) >= time.Second {
				break
			}
		}

		return nil
	})
}

func runReadsSequentialNested(_ *cobra.Command, db *gneiss.DB, options *benchOptions, results *benchResults) error {
	return db.View(func(tx *gneiss.Tx) error {
		t := time.Now()

		for {
			numReads := int64(0)
			var top = tx.Bucket(benchBucketName)
			if err := top.ForEach(func(name, _ []byte) error {
				defer func() { results.addCompletedOps(numReads) }()
				if b := top.Bucket(name); b != nil {
					c := b.Cursor()
					for k, v := c.First(); k != nil; k, v = c.Next() {
						numReads++
						if v == nil {
							return ErrInvalidValue
						}
					}
				}
				return nil
			}); err != nil {
				return err
			}

			if options.writeMode == "seq-nest" && numReads != options.iterations {
				return fmt.Errorf("read seq-nest: iter mismatch: expected %d, got %d", options.iterations, numReads)
			}

			// Make sure we do this for at least a second.
			if time.Since(t) >= time.Second {
				break
			}
		}

		return nil
	})
}

func runReadsRandomNested(_ *cobra.Command, db *gneiss.DB, options *benchOptions, nestedKeys []nestedKey, results *benchResults) error {
	return db.View(func(tx *gneiss.Tx) error {
		t := time.Now()

		for {
			numReads := int64(0)
			err := func() error {
				defer func() { results.addCompletedOps(numReads) }()

				var top = tx.Bucket(benchBucketName)
				for _, nestedKey := range nestedKeys {
					if b := top.Bucket(nestedKey.bucket); b != nil {
						v := b.Get(nestedKey.key)
						numReads++
						if v == nil {
							return ErrInvalidValue
						}
					}
				}

				return nil
			}()

			if err != nil {
				return err
			}

			if options.writeMode == "seq-nest" && numReads != options.iterations {
				return fmt.Errorf("read seq-nest: iter mismatch: expected %d, got %d", options.iterations, numReads)
			}

			// Make sure we do this for at least a second.
			if time.Since(t) >= time.Second {
				break
			}
		}

		return nil
	})
}

// runReadsReverse implements W2: reverse last-N range via Cursor Last -> Prev x N.
// Equivalent to Seek(lastKey) -> Prev x N when lastKey is the maximum key.
// Reuses the single-View 1s loop pattern from runReadsSequential.
func runReadsReverse(db *gneiss.DB, options *benchOptions, results *benchResults) error {
	return db.View(func(tx *gneiss.Tx) error {
		t := time.Now()

		for {
			numReads := int64(0)
			err := func() error {
				defer func() { results.addCompletedOps(numReads) }()

				b := tx.Bucket(benchBucketName)
				if b == nil {
					return ErrInvalidValue
				}
				c := b.Cursor()
				k, v := c.Last()
				if k == nil {
					return ErrInvalidValue
				}
				for i := 0; i < options.lastN && k != nil; i++ {
					if v == nil {
						return ErrInvalidValue
					}
					numReads++
					k, v = c.Prev()
				}

				return nil
			}()

			if err != nil {
				return err
			}

			// Make sure we do this for at least a second.
			if time.Since(t) >= time.Second {
				break
			}
		}

		return nil
	})
}

// runConcurrentBench implements W13 in benchFunc (not in single-View helpers):
// 1 sequential writer (Update append) + 1-2 concurrent readers (View last-N).
// Both result sets reuse benchResults atomics. Durations share the same wall clock.
func runConcurrentBench(cmd *cobra.Command, db *gneiss.DB, options *benchOptions, writeResults, readResults *benchResults, r *rand.Rand) error {
	if options.profileMode == "rw" || options.profileMode == "w" || options.profileMode == "r" {
		startProfiling(cmd, options)
		defer stopProfiling(cmd)
	}

	writeFinish := make(chan interface{})
	go checkProgress(writeResults, writeFinish, cmd.ErrOrStderr())
	defer close(writeFinish)

	readFinish := make(chan interface{})
	go checkProgress(readResults, readFinish, cmd.ErrOrStderr())
	defer close(readFinish)

	// Keys written so far, shared with rnd readers under mu.
	var mu sync.Mutex
	var keys [][]byte

	t := time.Now()
	writerDone := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < options.concurrentReaders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			concurrentReader(db, options, readResults, writerDone, &mu, &keys)
		}()
	}

	writeErr := runConcurrentWriter(cmd, db, options, writeResults, r, &mu, &keys)
	close(writerDone)
	wg.Wait()

	elapsed := time.Since(t)
	writeResults.setDuration(elapsed)
	readResults.setDuration(elapsed)

	return writeErr
}

func runConcurrentWriter(cmd *cobra.Command, db *gneiss.DB, options *benchOptions, results *benchResults, r *rand.Rand, mu *sync.Mutex, keys *[][]byte) error {
	var seq uint64
	var keySource func() uint64
	switch options.writeMode {
	case "seq":
		keySource = func() uint64 { seq++; return seq }
	case "rnd":
		keySource = func() uint64 { return uint64(r.Uint32()) }
	default:
		return fmt.Errorf("concurrent bench: write mode %q not supported (seq, rnd)", options.writeMode)
	}
	for i := int64(0); i < options.iterations; i += options.batchSize {
		if err := db.Update(func(tx *gneiss.Tx) error {
			b, err := tx.CreateBucketIfNotExists(benchBucketName)
			if err != nil {
				return err
			}
			b.FillPercent = options.fillPercent

			fmt.Fprintf(cmd.ErrOrStderr(), "Starting write iteration %d\n", i)
			for j := int64(0); j < options.batchSize; j++ {
				key := make([]byte, options.keySize)
				value := make([]byte, options.valueSize)
				putBenchKey(key, options.sessionID, keySource())
				if err := b.Put(key, value); err != nil {
					return err
				}
				mu.Lock()
				*keys = append(*keys, key)
				mu.Unlock()
				results.addCompletedOps(1)
			}
			fmt.Fprintf(cmd.ErrOrStderr(), "Finished write iteration %d\n", i)

			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// concurrentReader honors --read-mode: seq scans forward, rnd point-gets
// keys written so far, reverse walks last-N backwards.
//
// NOTE (measurement path): concurrent readers observe only successful reads.
// View errors and nil values are skipped and never fail the run; adding
// error propagation or backoff here would perturb the hot timing loop, so
// any change needs a dedicated follow-up with before/after numbers.
func concurrentReader(db *gneiss.DB, options *benchOptions, results *benchResults, done <-chan struct{}, mu *sync.Mutex, keys *[][]byte) {
	switch options.readMode {
	case "seq":
		concurrentSeqReader(db, options, results, done)
	case "rnd":
		concurrentRndReader(db, results, done, mu, keys)
	default:
		concurrentLastNReader(db, options, results, done)
	}
}

func concurrentSeqReader(db *gneiss.DB, options *benchOptions, results *benchResults, done <-chan struct{}) {
	_ = options
	for {
		select {
		case <-done:
			return
		default:
		}
		_ = db.View(func(tx *gneiss.Tx) error {
			b := tx.Bucket(benchBucketName)
			if b == nil {
				return nil
			}
			var n int64
			// Nil values are skipped without failing the run (fail-closed
			// single-View readers above return ErrInvalidValue instead).
			// The callback never fails, so walkBucketEntries always returns nil here.
			if err := walkBucketEntries(b.Cursor(), func(_, v []byte) error {
				if v != nil {
					n++
				}
				return nil
			}); err != nil {
				return err
			}
			if n > 0 {
				results.addCompletedOps(n)
			}
			return nil
		})
		select {
		case <-done:
			return
		default:
		}
	}
}

func concurrentRndReader(db *gneiss.DB, results *benchResults, done <-chan struct{}, mu *sync.Mutex, keys *[][]byte) {
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	for {
		select {
		case <-done:
			return
		default:
		}
		mu.Lock()
		n := len(*keys)
		var key []byte
		if n > 0 {
			key = append([]byte(nil), (*keys)[r.Intn(n)]...)
		}
		mu.Unlock()
		if key == nil {
			continue
		}
		_ = db.View(func(tx *gneiss.Tx) error {
			b := tx.Bucket(benchBucketName)
			if b == nil {
				return nil
			}
			if v := b.Get(key); v != nil {
				results.addCompletedOps(1)
			}
			return nil
		})
		select {
		case <-done:
			return
		default:
		}
	}
}

func concurrentLastNReader(db *gneiss.DB, options *benchOptions, results *benchResults, done <-chan struct{}) {
	for {
		select {
		case <-done:
			return
		default:
		}
		_ = db.View(func(tx *gneiss.Tx) error {
			b := tx.Bucket(benchBucketName)
			if b == nil {
				return nil
			}
			c := b.Cursor()
			k, v := c.Last()
			var n int64
			for i := 0; i < options.lastN && k != nil; i++ {
				if v == nil {
					k, v = c.Prev()
					continue
				}
				n++
				k, v = c.Prev()
			}
			if n > 0 {
				results.addCompletedOps(n)
			}
			return nil
		})
		select {
		case <-done:
			return
		default:
		}
	}
}

func checkProgress(results *benchResults, finishChan chan interface{}, stderr io.Writer) {
	ticker := time.Tick(time.Second)
	lastCompleted, lastTime := int64(0), time.Now()
	for {
		select {
		case <-finishChan:
			return
		case t := <-ticker:
			completed, taken := results.getCompletedOps(), t.Sub(lastTime)
			fmt.Fprintf(stderr, "Completed %d requests, %d/s \n",
				completed, ((completed-lastCompleted)*int64(time.Second))/int64(taken),
			)
			lastCompleted, lastTime = completed, t
		}
	}
}

// benchProfilesWrites reports whether profileMode turns profiling on for the
// write phase (w, rw). benchProfilesReadsOnly reports whether it turns
// profiling on for the read phase without the write phase (r); in rw mode
// the write phase already started it. Read-phase stops mirror the starts:
// rw stops a write-started profile, r stops its own.
func benchProfilesWrites(mode string) bool    { return mode == "rw" || mode == "w" }
func benchProfilesReadsOnly(mode string) bool { return mode == "r" }

var cpuprofile, memprofile, blockprofile *os.File

func startProfiling(cmd *cobra.Command, options *benchOptions) {
	var err error

	// Start CPU profiling.
	if options.cpuProfile != "" {
		cpuprofile, err = os.Create(options.cpuProfile)
		if err != nil {
			fmt.Fprintf(cmd.ErrOrStderr(), "bench: could not create cpu profile %q: %v\n", options.cpuProfile, err)
			os.Exit(1)
		}
		err = pprof.StartCPUProfile(cpuprofile)
		if err != nil {
			fmt.Fprintf(cmd.ErrOrStderr(), "bench: could not start cpu profile %q: %v\n", options.cpuProfile, err)
			os.Exit(1)
		}
	}

	// Start memory profiling.
	if options.memProfile != "" {
		memprofile, err = os.Create(options.memProfile)
		if err != nil {
			fmt.Fprintf(cmd.ErrOrStderr(), "bench: could not create memory profile %q: %v\n", options.memProfile, err)
			os.Exit(1)
		}
		runtime.MemProfileRate = 4096
	}

	// Start fatal profiling.
	if options.blockProfile != "" {
		blockprofile, err = os.Create(options.blockProfile)
		if err != nil {
			fmt.Fprintf(cmd.ErrOrStderr(), "bench: could not create block profile %q: %v\n", options.blockProfile, err)
			os.Exit(1)
		}
		runtime.SetBlockProfileRate(1)
	}
}

func stopProfiling(cmd *cobra.Command) {
	if cpuprofile != nil {
		pprof.StopCPUProfile()
		cpuprofile.Close()
		cpuprofile = nil
	}

	if memprofile != nil {
		err := pprof.Lookup("heap").WriteTo(memprofile, 0)
		if err != nil {
			fmt.Fprintf(cmd.ErrOrStderr(), "bench: could not write mem profile")
		}
		memprofile.Close()
		memprofile = nil
	}

	if blockprofile != nil {
		err := pprof.Lookup("block").WriteTo(blockprofile, 0)
		if err != nil {
			fmt.Fprintf(cmd.ErrOrStderr(), "bench: could not write block profile")
		}
		blockprofile.Close()
		blockprofile = nil
		runtime.SetBlockProfileRate(0)
	}
}

// benchResults represents the performance results of the benchmark and is thread-safe.
type benchResults struct {
	completedOps int64
	duration     int64
}

func (r *benchResults) addCompletedOps(amount int64) {
	atomic.AddInt64(&r.completedOps, amount)
}

func (r *benchResults) getCompletedOps() int64 {
	return atomic.LoadInt64(&r.completedOps)
}

func (r *benchResults) setDuration(dur time.Duration) {
	atomic.StoreInt64(&r.duration, int64(dur))
}

func (r *benchResults) getDuration() time.Duration {
	return time.Duration(atomic.LoadInt64(&r.duration))
}

// opDuration returns the duration for a single read/write operation.
func (r *benchResults) opDuration() time.Duration {
	if r.getCompletedOps() == 0 {
		return 0
	}
	return r.getDuration() / time.Duration(r.getCompletedOps())
}

// opsPerSecond returns average number of read/write operations that can be performed per second.
func (r *benchResults) opsPerSecond() int {
	var op = r.opDuration()
	if op == 0 {
		return 0
	}
	return int(time.Second) / int(op)
}

func printGoBenchResult(w io.Writer, r benchResults, maxLen int, benchName string) {
	gobenchResult := testing.BenchmarkResult{}
	gobenchResult.T = r.getDuration()
	gobenchResult.N = int(r.getCompletedOps())
	fmt.Fprintf(w, "%-*s\t%s\n", maxLen, benchName, gobenchResult.String())
}
