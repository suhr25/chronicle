package model

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestParseTraceIDRoundTrip(t *testing.T) {
	t.Parallel()

	const hexID = "4bf92f3577b34da6a3ce929d0e0e4736"
	id, err := ParseTraceID(hexID)
	if err != nil {
		t.Fatalf("ParseTraceID() unexpected error: %v", err)
	}
	if id.String() != hexID {
		t.Fatalf("String() = %q, want %q", id.String(), hexID)
	}
	if id.IsZero() {
		t.Fatal("parsed trace id should not be zero")
	}

	upper, err := ParseTraceID("4BF92F3577B34DA6A3CE929D0E0E4736")
	if err != nil {
		t.Fatalf("ParseTraceID(upper) unexpected error: %v", err)
	}
	if upper != id {
		t.Fatalf("uppercase parse = %s, want %s", upper, id)
	}
}

func TestParseSpanIDRoundTrip(t *testing.T) {
	t.Parallel()

	const hexID = "00f067aa0ba902b7"
	id, err := ParseSpanID(hexID)
	if err != nil {
		t.Fatalf("ParseSpanID() unexpected error: %v", err)
	}
	if id.String() != hexID {
		t.Fatalf("String() = %q, want %q", id.String(), hexID)
	}
	if id.IsZero() {
		t.Fatal("parsed span id should not be zero")
	}
}

func TestParseIDsRejectInvalid(t *testing.T) {
	t.Parallel()

	if _, err := ParseTraceID("short"); !errors.Is(err, ErrInvalidTraceID) {
		t.Fatalf("ParseTraceID(short) error = %v, want %v", err, ErrInvalidTraceID)
	}
	if _, err := ParseTraceID("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"); !errors.Is(err, ErrInvalidTraceID) {
		t.Fatalf("ParseTraceID(non-hex) error = %v, want %v", err, ErrInvalidTraceID)
	}
	if _, err := ParseSpanID("00f067aa0ba902b"); !errors.Is(err, ErrInvalidSpanID) {
		t.Fatalf("ParseSpanID(short) error = %v, want %v", err, ErrInvalidSpanID)
	}
	if _, err := ParseSpanID("gggggggggggggggg"); !errors.Is(err, ErrInvalidSpanID) {
		t.Fatalf("ParseSpanID(non-hex) error = %v, want %v", err, ErrInvalidSpanID)
	}
}

func TestZeroIDs(t *testing.T) {
	t.Parallel()

	if !(TraceID{}).IsZero() {
		t.Fatal("zero TraceID should report IsZero")
	}
	if !(SpanID{}).IsZero() {
		t.Fatal("zero SpanID should report IsZero")
	}
	if (TraceID{}).String() != "00000000000000000000000000000000" {
		t.Fatalf("zero TraceID string = %q", (TraceID{}).String())
	}
	if (SpanID{}).String() != "0000000000000000" {
		t.Fatalf("zero SpanID string = %q", (SpanID{}).String())
	}
}

func TestIDJSONRoundTrip(t *testing.T) {
	t.Parallel()

	trace, err := ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatal(err)
	}
	span, err := ParseSpanID("00f067aa0ba902b7")
	if err != nil {
		t.Fatal(err)
	}

	type payload struct {
		Trace TraceID `json:"trace"`
		Span  SpanID  `json:"span"`
	}
	in := payload{Trace: trace, Span: span}
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if string(data) != `{"trace":"4bf92f3577b34da6a3ce929d0e0e4736","span":"00f067aa0ba902b7"}` {
		t.Fatalf("JSON = %s", data)
	}

	var out payload
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if out != in {
		t.Fatalf("round trip = %+v, want %+v", out, in)
	}

	var zero TraceID
	if err := json.Unmarshal([]byte("null"), &zero); err != nil {
		t.Fatalf("Unmarshal null: %v", err)
	}
	if !zero.IsZero() {
		t.Fatal("null JSON should decode to zero TraceID")
	}

	if err := json.Unmarshal([]byte(`"nope"`), &zero); !errors.Is(err, ErrInvalidTraceID) {
		t.Fatalf("Unmarshal invalid trace error = %v", err)
	}
}

func TestIDTextMarshal(t *testing.T) {
	t.Parallel()

	trace, err := ParseTraceID("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatal(err)
	}
	text, err := trace.MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	var decoded TraceID
	if err := decoded.UnmarshalText(text); err != nil {
		t.Fatal(err)
	}
	if decoded != trace {
		t.Fatalf("text round trip = %s, want %s", decoded, trace)
	}
}
