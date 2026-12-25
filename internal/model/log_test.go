package model

import (
	"errors"
	"testing"
)

func validLog() LogEntry {
	trace, _ := ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	span, _ := ParseSpanID("00f067aa0ba902b7")
	return LogEntry{
		Timestamp:         1_700_000_000_000_000_000,
		ObservedTimestamp: 1_700_000_000_000_000_100,
		Severity:          SeverityInfo,
		Service:           "checkout",
		Body:              "order accepted",
		TraceID:           trace,
		SpanID:            span,
		Labels:            NewLabels("env", "prod"),
		Attributes:        map[string]string{"http.method": "POST"},
	}
}

func TestLogEntryValidate(t *testing.T) {
	t.Parallel()

	entry := validLog()
	if err := entry.Validate(); err != nil {
		t.Fatalf("valid log: %v", err)
	}

	entry.Service = "  "
	if err := entry.Validate(); !errors.Is(err, ErrEmptyService) {
		t.Fatalf("empty service error = %v", err)
	}

	entry = validLog()
	entry.Timestamp = 0
	if err := entry.Validate(); !errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("zero timestamp error = %v", err)
	}

	entry = validLog()
	entry.Severity = 42
	if err := entry.Validate(); !errors.Is(err, ErrInvalidSeverity) {
		t.Fatalf("invalid severity error = %v", err)
	}

	entry = validLog()
	entry.TraceID = TraceID{}
	if err := entry.Validate(); !errors.Is(err, ErrMismatchedTraceContext) {
		t.Fatalf("span without trace error = %v", err)
	}

	entry = validLog()
	entry.Labels = Labels{{Key: "", Value: "x"}}
	if err := entry.Validate(); !errors.Is(err, ErrInvalidLabel) {
		t.Fatalf("invalid label error = %v", err)
	}

	entry = validLog()
	entry.TraceID = TraceID{}
	entry.SpanID = SpanID{}
	if err := entry.Validate(); err != nil {
		t.Fatalf("log without trace context should be valid: %v", err)
	}
}

func TestLogEntryFingerprintStable(t *testing.T) {
	t.Parallel()

	a := validLog()
	b := validLog()
	b.Labels = Labels{{Key: "env", Value: "prod"}}
	b.Attributes = map[string]string{"http.method": "POST"}
	if a.Fingerprint() != b.Fingerprint() {
		t.Fatal("equivalent logs should share a fingerprint")
	}

	b.Body = "changed"
	if a.Fingerprint() == b.Fingerprint() {
		t.Fatal("body change should change fingerprint")
	}

	clone := a.Clone()
	clone.Attributes["http.method"] = "GET"
	clone.Labels[0].Value = "dev"
	if a.Attributes["http.method"] != "POST" || a.Labels[0].Value != "prod" {
		t.Fatal("Clone should deep-copy labels and attributes")
	}
}
