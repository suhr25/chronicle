package model

import (
	"testing"
)

func TestNewLabelsCanonicalizes(t *testing.T) {
	t.Parallel()

	labels := NewLabels("zone", "us", "app", "api", "zone", "eu")
	if got, want := labels.String(), "{app=api,zone=eu}"; got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
	if len(labels) != 2 {
		t.Fatalf("len = %d, want 2", len(labels))
	}
	if v, ok := labels.Get("zone"); !ok || v != "eu" {
		t.Fatalf("Get(zone) = %q, %v", v, ok)
	}
	if !labels.Has("app") || labels.Has("missing") {
		t.Fatalf("Has mismatch: app=%v missing=%v", labels.Has("app"), labels.Has("missing"))
	}
}

func TestLabelsFingerprintStableAcrossOrder(t *testing.T) {
	t.Parallel()

	a := Labels{{Key: "b", Value: "2"}, {Key: "a", Value: "1"}}
	b := Labels{{Key: "a", Value: "1"}, {Key: "b", Value: "2"}}
	if a.Fingerprint() != b.Fingerprint() {
		t.Fatalf("fingerprints differ: %d vs %d", a.Fingerprint(), b.Fingerprint())
	}
	if !a.Equal(b) {
		t.Fatal("labels with different order should be equal")
	}

	c := Labels{{Key: "a", Value: "1"}, {Key: "b", Value: "3"}}
	if a.Fingerprint() == c.Fingerprint() {
		t.Fatal("different label values should not share a fingerprint")
	}

	empty := Labels(nil).Fingerprint()
	if empty != fnvOffset64 {
		t.Fatalf("empty fingerprint = %d, want offset basis %d", empty, uint64(fnvOffset64))
	}
}

func TestLabelsSortDedupClone(t *testing.T) {
	t.Parallel()

	labels := Labels{
		{Key: "k", Value: "2"},
		{Key: "a", Value: "1"},
		{Key: "k", Value: "1"},
	}
	labels.Sort()
	if labels[0].Key != "a" || labels[1].Value != "1" || labels[2].Value != "2" {
		t.Fatalf("Sort() = %#v", labels)
	}
	labels.Dedup()
	if len(labels) != 2 || labels[1].Value != "2" {
		t.Fatalf("Dedup() = %#v", labels)
	}

	clone := labels.Clone()
	clone[0].Value = "mutated"
	if labels[0].Value == "mutated" {
		t.Fatal("Clone should copy label values independently")
	}
	if Labels(nil).Clone() != nil {
		t.Fatal("nil clone should stay nil")
	}
}

func TestLabelsValidate(t *testing.T) {
	t.Parallel()

	if err := NewLabels("app", "api").Validate(); err != nil {
		t.Fatalf("valid labels: %v", err)
	}
	if err := (Labels{{Key: "", Value: "x"}}).Validate(); err == nil {
		t.Fatal("empty key should fail validation")
	}
}

func TestNewLabelsPanicsOnOddArgs(t *testing.T) {
	t.Parallel()

	defer func() {
		if recover() == nil {
			t.Fatal("NewLabels with odd args should panic")
		}
	}()
	args := []string{"only-key"}
	_ = NewLabels(args...) //nolint:staticcheck // intentional odd argument list
}
