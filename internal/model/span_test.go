package model

import (
	"errors"
	"testing"
)

func validSpan() Span {
	trace, _ := ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := ParseSpanID("00f067aa0ba902b7")
	return Span{
		TraceID:       trace,
		SpanID:        spanID,
		Name:          "POST /checkout",
		Service:       "checkout",
		Kind:          SpanKindServer,
		StartTime:     1_700_000_000_000_000_000,
		EndTime:       1_700_000_000_000_000_250,
		StatusCode:    SpanStatusOk,
		StatusMessage: "",
		Labels:        NewLabels("env", "prod"),
		Attributes:    map[string]string{"http.status": "200"},
		Events: []SpanEvent{{
			Timestamp:  1_700_000_000_000_000_100,
			Name:       "db.query",
			Attributes: map[string]string{"db.system": "postgres"},
		}},
	}
}

func TestSpanDurationAndRoot(t *testing.T) {
	t.Parallel()

	span := validSpan()
	if !span.IsRoot() {
		t.Fatal("span without parent should be root")
	}
	if span.DurationNanos() != 250 {
		t.Fatalf("DurationNanos() = %d, want 250", span.DurationNanos())
	}

	parent, err := ParseSpanID("aaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatal(err)
	}
	span.ParentSpanID = parent
	if span.IsRoot() {
		t.Fatal("span with parent should not be root")
	}
}

func TestSpanValidate(t *testing.T) {
	t.Parallel()

	span := validSpan()
	if err := span.Validate(); err != nil {
		t.Fatalf("valid span: %v", err)
	}

	span.TraceID = TraceID{}
	if err := span.Validate(); !errors.Is(err, ErrInvalidTraceID) {
		t.Fatalf("zero trace error = %v", err)
	}

	span = validSpan()
	span.SpanID = SpanID{}
	if err := span.Validate(); !errors.Is(err, ErrInvalidSpanID) {
		t.Fatalf("zero span error = %v", err)
	}

	span = validSpan()
	span.Service = ""
	if err := span.Validate(); !errors.Is(err, ErrEmptyService) {
		t.Fatalf("empty service error = %v", err)
	}

	span = validSpan()
	span.Name = " "
	if err := span.Validate(); !errors.Is(err, ErrEmptySpanName) {
		t.Fatalf("empty name error = %v", err)
	}

	span = validSpan()
	span.EndTime = span.StartTime - 1
	if err := span.Validate(); !errors.Is(err, ErrInvalidTimeRange) {
		t.Fatalf("inverted range error = %v", err)
	}

	span = validSpan()
	span.Kind = 99
	if err := span.Validate(); !errors.Is(err, ErrInvalidSpanKind) {
		t.Fatalf("invalid kind error = %v", err)
	}

	span = validSpan()
	span.StatusCode = 9
	if err := span.Validate(); !errors.Is(err, ErrInvalidSpanStatus) {
		t.Fatalf("invalid status error = %v", err)
	}

	span = validSpan()
	span.Events[0].Name = ""
	if err := span.Validate(); !errors.Is(err, ErrInvalidSpanEvent) {
		t.Fatalf("invalid event error = %v", err)
	}
}

func TestSpanCloneAndFingerprint(t *testing.T) {
	t.Parallel()

	span := validSpan()
	clone := span.Clone()
	clone.Attributes["http.status"] = "500"
	clone.Events[0].Name = "mutated"
	clone.Labels[0].Value = "dev"
	if span.Attributes["http.status"] != "200" || span.Events[0].Name != "db.query" || span.Labels[0].Value != "prod" {
		t.Fatal("Clone should deep-copy nested span fields")
	}

	other := validSpan()
	if span.Fingerprint() != other.Fingerprint() {
		t.Fatal("equivalent spans should share a fingerprint")
	}
	other.Name = "GET /checkout"
	if span.Fingerprint() == other.Fingerprint() {
		t.Fatal("name change should change fingerprint")
	}
}
