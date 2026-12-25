package model

import (
	"errors"
	"testing"
)

func TestSeverityOrderingAndStrings(t *testing.T) {
	t.Parallel()

	levels := []Severity{
		SeverityTrace,
		SeverityDebug,
		SeverityInfo,
		SeverityWarn,
		SeverityError,
		SeverityFatal,
	}
	names := []string{"trace", "debug", "info", "warn", "error", "fatal"}
	for i, level := range levels {
		if !level.Valid() {
			t.Fatalf("%v should be valid", level)
		}
		if level.String() != names[i] {
			t.Fatalf("String() = %q, want %q", level.String(), names[i])
		}
		if i > 0 && levels[i-1] >= level {
			t.Fatalf("severity order broken: %v >= %v", levels[i-1], level)
		}
		parsed, err := ParseSeverity(names[i])
		if err != nil {
			t.Fatalf("ParseSeverity(%q): %v", names[i], err)
		}
		if parsed != level {
			t.Fatalf("ParseSeverity(%q) = %v, want %v", names[i], parsed, level)
		}
	}

	parsed, err := ParseSeverity(" WARNING ")
	if err != nil {
		t.Fatalf("ParseSeverity(WARNING): %v", err)
	}
	if parsed != SeverityWarn {
		t.Fatalf("ParseSeverity(WARNING) = %v, want warn", parsed)
	}
}

func TestParseSeverityRejectsUnknown(t *testing.T) {
	t.Parallel()

	if _, err := ParseSeverity("notice"); !errors.Is(err, ErrInvalidSeverity) {
		t.Fatalf("ParseSeverity(notice) error = %v, want %v", err, ErrInvalidSeverity)
	}
	if Severity(99).Valid() {
		t.Fatal("out-of-range severity should be invalid")
	}
	if _, err := Severity(99).MarshalText(); !errors.Is(err, ErrInvalidSeverity) {
		t.Fatalf("MarshalText invalid severity error = %v", err)
	}
}

func TestSpanKindAndStatus(t *testing.T) {
	t.Parallel()

	kinds := []struct {
		kind SpanKind
		name string
	}{
		{SpanKindUnspecified, "unspecified"},
		{SpanKindInternal, "internal"},
		{SpanKindServer, "server"},
		{SpanKindClient, "client"},
		{SpanKindProducer, "producer"},
		{SpanKindConsumer, "consumer"},
	}
	for _, tc := range kinds {
		if !tc.kind.Valid() {
			t.Fatalf("%v should be valid", tc.kind)
		}
		if tc.kind.String() != tc.name {
			t.Fatalf("kind String() = %q, want %q", tc.kind.String(), tc.name)
		}
		parsed, err := ParseSpanKind(tc.name)
		if err != nil {
			t.Fatalf("ParseSpanKind(%q): %v", tc.name, err)
		}
		if parsed != tc.kind {
			t.Fatalf("ParseSpanKind(%q) = %v, want %v", tc.name, parsed, tc.kind)
		}
	}
	if _, err := ParseSpanKind("link"); !errors.Is(err, ErrInvalidSpanKind) {
		t.Fatalf("ParseSpanKind(link) error = %v", err)
	}

	statuses := []struct {
		code SpanStatusCode
		name string
	}{
		{SpanStatusUnset, "unset"},
		{SpanStatusOk, "ok"},
		{SpanStatusError, "error"},
	}
	for _, tc := range statuses {
		if !tc.code.Valid() {
			t.Fatalf("%v should be valid", tc.code)
		}
		if tc.code.String() != tc.name {
			t.Fatalf("status String() = %q, want %q", tc.code.String(), tc.name)
		}
		parsed, err := ParseSpanStatusCode(tc.name)
		if err != nil {
			t.Fatalf("ParseSpanStatusCode(%q): %v", tc.name, err)
		}
		if parsed != tc.code {
			t.Fatalf("ParseSpanStatusCode(%q) = %v, want %v", tc.name, parsed, tc.code)
		}
	}
	if _, err := ParseSpanStatusCode("canceled"); !errors.Is(err, ErrInvalidSpanStatus) {
		t.Fatalf("ParseSpanStatusCode(canceled) error = %v", err)
	}
}
