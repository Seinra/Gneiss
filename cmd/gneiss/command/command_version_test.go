package command_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/Seinra/gneiss/v2/cmd/gneiss/command"
	"github.com/Seinra/gneiss/v2/version"
)

// TestProductVersionSingleSource pins the CLI surface to version.go:
// `gneiss version` must print the single-source constant. CHANGELOG-head
// agreement is pinned in version/version_test.go.
// no RED: pin test over existing behavior, gate=go test.
func TestProductVersionSingleSource(t *testing.T) {
	rootCmd := command.NewRootCommand()
	var buf bytes.Buffer
	rootCmd.SetOut(&buf)
	rootCmd.SetArgs([]string{"version"})
	if err := rootCmd.Execute(); err != nil {
		t.Fatalf("version command failed: %v", err)
	}
	want := "Gneiss Version: " + version.Version
	if !strings.Contains(buf.String(), want) {
		t.Fatalf("single source broken: CLI output missing %q, got:\n%s", want, buf.String())
	}
}
