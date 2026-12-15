package version_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/Seinra/gneiss/v2/version"
)

var semverRe = regexp.MustCompile(`^\d+\.\d+\.\d+$`)

// TestProductVersionSingleSource pins version.go as the single source of
// truth: the constant must be strict SemVer and the matching per-release
// CHANGELOG file must exist with the same head. CLI output agreement is
// pinned in cmd/gneiss/command (command_version_test.go).
// no RED: pin test over existing behavior, gate=go test.
func TestProductVersionSingleSource(t *testing.T) {
	if !semverRe.MatchString(version.Version) {
		t.Fatalf("version.Version %q is not strict SemVer MAJOR.MINOR.PATCH", version.Version)
	}

	name := "CHANGELOG-" + version.Version + ".md"
	path := filepath.Join("..", "CHANGELOG", name)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("single source broken: %s missing for version %q: %v", name, version.Version, err)
	}
	if !strings.Contains(string(data), "## v"+version.Version) {
		t.Fatalf("single source broken: %s head does not name v%s", name, version.Version)
	}
}
