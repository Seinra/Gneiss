package command

import (
	"github.com/spf13/cobra"

	"github.com/Seinra/gneiss/v2/version"
)

const (
	cliName        = "gneiss"
	cliDescription = "A simple command line tool for inspecting Gneiss databases"
)

func NewRootCommand() *cobra.Command {
	rootCmd := &cobra.Command{
		Use:     cliName,
		Short:   cliDescription,
		Version: version.Version,
	}
	rootCmd.SetVersionTemplate(versionOutput())

	rootCmd.AddCommand(
		newVersionCommand(),
		newSurgeryCommand(),
		newInspectCommand(),
		newCheckCommand(),
		newBucketsCommand(),
		newInfoCommand(),
		newCompactCommand(),
		newStatsCommand(),
		newPagesCommand(),
		newKeysCommand(),
		newDumpCommand(),
		newPageItemCommand(),
		newPageCommand(),
		newBenchCommand(),
		newGetCommand(),
		newImportSqliteCommand(),
	)

	return rootCmd
}
