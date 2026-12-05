package command

import (
	"errors"
	"fmt"
	"os"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	gneiss "github.com/Seinra/gneiss/v2"
)

type compactOptions struct {
	dstPath          string
	txMaxSize        int64
	dstNoSync        bool
	progressInterval uint64
}

func newCompactCommand() *cobra.Command {
	var o compactOptions
	var compactCmd = &cobra.Command{
		Use:   "compact [options] -o <dst-gneiss-file> <src-gneiss-file>",
		Short: "creates a compacted copy of the database from source path to the destination path, preserving the original.",
		Long: `compact opens a database at source path and walks it recursively, copying keys
as they are found from all buckets, to a newly created database at the destination path.
The original database is left untouched.

The copy walks the source under a single read transaction, which pins the
source freelist until the walk finishes; non-blocking readers are a later R2
piece, not this command.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := o.Validate(args[0]); err != nil {
				return err
			}
			return o.Run(cmd, args[0])
		},
	}
	o.AddFlags(compactCmd.Flags())

	return compactCmd
}

func (o *compactOptions) AddFlags(fs *pflag.FlagSet) {
	fs.StringVarP(&o.dstPath, "output", "o", "", "")
	fs.Int64Var(&o.txMaxSize, "tx-max-size", 65536, "")
	fs.BoolVar(&o.dstNoSync, "no-sync", false, "")
	fs.Uint64Var(&o.progressInterval, "progress-interval", 100000, "report progress every N entries copied (0 disables progress reports)")
	_ = cobra.MarkFlagRequired(fs, "output")
}

func (o *compactOptions) Validate(srcPath string) (err error) {
	if o.dstPath == "" {
		return errors.New("output file required")
	}

	return
}

func (o *compactOptions) Run(cmd *cobra.Command, srcPath string) (err error) {

	// ensure source file exists.
	fi, err := checkSourceDBPath(srcPath)
	if err != nil {
		return err
	}
	if dstInfo, err := os.Stat(o.dstPath); err == nil && os.SameFile(fi, dstInfo) {
		return ErrCompactSourceIsDestination
	}
	initialSize := fi.Size()

	// open source database.
	src, err := gneiss.Open(srcPath, 0400, &gneiss.Options{ReadOnly: true})
	if err != nil {
		return err
	}
	defer src.Close()

	// open destination database.
	dst, err := gneiss.Open(o.dstPath, fi.Mode(), &gneiss.Options{NoSync: o.dstNoSync})
	if err != nil {
		return err
	}
	defer dst.Close()

	// run compaction, capturing the entry count observed during the walk.
	var srcEntries uint64
	report := func(entries uint64) {
		srcEntries = entries
		if o.progressInterval > 0 && entries%o.progressInterval == 0 {
			fmt.Fprintf(cmd.OutOrStdout(), "compacted %d entries...\n", entries)
		}
	}
	if err := gneiss.Compact(dst, src, o.txMaxSize, report); err != nil {
		return err
	}

	// post-verify is always on: clean Check on dst + entry counts equal to src.
	if err := verifyCompact(dst, srcEntries); err != nil {
		return err
	}

	// report stats on new size.
	fi, err = os.Stat(o.dstPath)
	if err != nil {
		return err
	} else if fi.Size() == 0 {
		return fmt.Errorf("zero db size")
	}
	fmt.Fprintf(cmd.OutOrStdout(), "%d -> %d bytes (gain=%.2fx)\n", initialSize, fi.Size(), float64(initialSize)/float64(fi.Size()))

	return
}

// verifyCompact runs the mandatory post-copy verification: tx.Check must be
// clean on dst and the dst entry count (buckets + keys, the same unit
// Compact reports via its progress callback) must equal the count observed
// during the copy walk.
func verifyCompact(dst *gneiss.DB, srcEntries uint64) error {
	var dstEntries uint64
	err := dst.View(func(tx *gneiss.Tx) error {
		for err := range tx.Check() {
			return fmt.Errorf("compact verify: destination check failed: %w", err)
		}
		return tx.ForEach(func(_ []byte, b *gneiss.Bucket) error {
			return countCompactEntries(b, &dstEntries)
		})
	})
	if err != nil {
		return err
	}
	if dstEntries != srcEntries {
		return fmt.Errorf("compact verify: entry count mismatch: src=%d dst=%d", srcEntries, dstEntries)
	}
	return nil
}

// countCompactEntries counts one entry per bucket plus one per key/value
// pair, mirroring the unit Compact reports to its progress callback.
func countCompactEntries(b *gneiss.Bucket, n *uint64) error {
	*n++
	return b.ForEach(func(k, v []byte) error {
		if v == nil {
			return countCompactEntries(b.Bucket(k), n)
		}
		*n++
		return nil
	})
}
