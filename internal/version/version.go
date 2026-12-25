// Package version exposes build metadata injected at compile time via -ldflags.
package version

import "fmt"

// Build metadata. Override with:
//
//	-X github.com/suhr25/chronicle/internal/version.Version=...
//	-X github.com/suhr25/chronicle/internal/version.Commit=...
//	-X github.com/suhr25/chronicle/internal/version.BuildDate=...
var (
	Version   = "dev"
	Commit    = "none"
	BuildDate = "unknown"
)

// Info is a snapshot of the current build metadata.
type Info struct {
	Version   string
	Commit    string
	BuildDate string
}

// Get returns the current build metadata.
func Get() Info {
	return Info{
		Version:   Version,
		Commit:    Commit,
		BuildDate: BuildDate,
	}
}

// String returns a human-readable version line.
func String() string {
	return fmt.Sprintf("chronicle %s (commit %s, built %s)", Version, Commit, BuildDate)
}
