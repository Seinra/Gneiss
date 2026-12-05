package version

var (
	// Version shows the last Gneiss binary version released.
	Version = "2.0.2"

	// Branch and Commit are set via -ldflags at build time to identify
	// the git branch and commit the binary was built from.
	Branch = ""
	Commit = ""
)
