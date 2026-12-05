//go:build linux

package robustness

import (
	"flag"
	"os"
	"testing"

	testutils "github.com/Seinra/gneiss/v2/tests/utils"
)

func TestMain(m *testing.M) {
	flag.Parse()
	testutils.RequiresRoot()
	os.Exit(m.Run())
}
