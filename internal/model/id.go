package model

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
)

const (
	traceIDHexLen = 32
	spanIDHexLen  = 16
)

// TraceID is a 16-byte W3C-compatible trace identifier.
type TraceID [16]byte

// SpanID is an 8-byte span identifier.
type SpanID [8]byte

// ParseTraceID parses a 32-character hexadecimal trace identifier.
func ParseTraceID(s string) (TraceID, error) {
	var id TraceID
	if len(s) != traceIDHexLen {
		return id, fmt.Errorf("%w: length %d, want %d", ErrInvalidTraceID, len(s), traceIDHexLen)
	}
	if _, err := hex.Decode(id[:], []byte(s)); err != nil {
		return TraceID{}, fmt.Errorf("%w: %w", ErrInvalidTraceID, err)
	}
	return id, nil
}

// ParseSpanID parses a 16-character hexadecimal span identifier.
func ParseSpanID(s string) (SpanID, error) {
	var id SpanID
	if len(s) != spanIDHexLen {
		return id, fmt.Errorf("%w: length %d, want %d", ErrInvalidSpanID, len(s), spanIDHexLen)
	}
	if _, err := hex.Decode(id[:], []byte(s)); err != nil {
		return SpanID{}, fmt.Errorf("%w: %w", ErrInvalidSpanID, err)
	}
	return id, nil
}

// String returns the lowercase hexadecimal encoding of id.
func (id TraceID) String() string {
	return hex.EncodeToString(id[:])
}

// String returns the lowercase hexadecimal encoding of id.
func (id SpanID) String() string {
	return hex.EncodeToString(id[:])
}

// IsZero reports whether id is the all-zero identifier.
func (id TraceID) IsZero() bool {
	return id == TraceID{}
}

// IsZero reports whether id is the all-zero identifier.
func (id SpanID) IsZero() bool {
	return id == SpanID{}
}

// MarshalText implements encoding.TextMarshaler.
func (id TraceID) MarshalText() ([]byte, error) {
	return []byte(id.String()), nil
}

// MarshalText implements encoding.TextMarshaler.
func (id SpanID) MarshalText() ([]byte, error) {
	return []byte(id.String()), nil
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (id *TraceID) UnmarshalText(text []byte) error {
	parsed, err := ParseTraceID(string(text))
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (id *SpanID) UnmarshalText(text []byte) error {
	parsed, err := ParseSpanID(string(text))
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}

// MarshalJSON encodes id as a JSON hex string.
func (id TraceID) MarshalJSON() ([]byte, error) {
	return json.Marshal(id.String())
}

// MarshalJSON encodes id as a JSON hex string.
func (id SpanID) MarshalJSON() ([]byte, error) {
	return json.Marshal(id.String())
}

// UnmarshalJSON decodes a JSON hex string into id.
func (id *TraceID) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		*id = TraceID{}
		return nil
	}
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidTraceID, err)
	}
	parsed, err := ParseTraceID(s)
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}

// UnmarshalJSON decodes a JSON hex string into id.
func (id *SpanID) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		*id = SpanID{}
		return nil
	}
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSpanID, err)
	}
	parsed, err := ParseSpanID(s)
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}
