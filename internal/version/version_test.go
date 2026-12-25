package version

import (
	"strings"
	"testing"
)

func TestDefaults(t *testing.T) {
	info := Get()
	if info.Version != Version {
		t.Fatalf("Get().Version = %q, want %q", info.Version, Version)
	}
	if info.Commit != Commit {
		t.Fatalf("Get().Commit = %q, want %q", info.Commit, Commit)
	}
	if info.BuildDate != BuildDate {
		t.Fatalf("Get().BuildDate = %q, want %q", info.BuildDate, BuildDate)
	}
}

func TestStringContainsMetadata(t *testing.T) {
	got := String()
	for _, want := range []string{Version, Commit, BuildDate, "chronicle"} {
		if !strings.Contains(got, want) {
			t.Errorf("String() = %q, missing %q", got, want)
		}
	}
}

func TestStringUsesInjectedValues(t *testing.T) {
	origVersion, origCommit, origDate := Version, Commit, BuildDate
	t.Cleanup(func() {
		Version, Commit, BuildDate = origVersion, origCommit, origDate
	})

	Version = "1.2.3"
	Commit = "abc1234"
	BuildDate = "2026-12-25T00:00:00Z"

	got := String()
	want := "chronicle 1.2.3 (commit abc1234, built 2026-12-25T00:00:00Z)"
	if got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}

	info := Get()
	if info.Version != "1.2.3" || info.Commit != "abc1234" || info.BuildDate != "2026-12-25T00:00:00Z" {
		t.Fatalf("Get() = %+v, want injected values", info)
	}
}
