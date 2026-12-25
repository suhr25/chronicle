package model

import (
	"fmt"
	"strings"
)

// SpanKind classifies a span's role in a distributed trace.
type SpanKind uint8

// Defined span kinds. Values match the OpenTelemetry numbering.
const (
	SpanKindUnspecified SpanKind = iota
	SpanKindInternal
	SpanKindServer
	SpanKindClient
	SpanKindProducer
	SpanKindConsumer
)

// ParseSpanKind converts a span kind name to a SpanKind.
func ParseSpanKind(s string) (SpanKind, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "unspecified", "":
		return SpanKindUnspecified, nil
	case "internal":
		return SpanKindInternal, nil
	case "server":
		return SpanKindServer, nil
	case "client":
		return SpanKindClient, nil
	case "producer":
		return SpanKindProducer, nil
	case "consumer":
		return SpanKindConsumer, nil
	default:
		return 0, fmt.Errorf("%w: %q", ErrInvalidSpanKind, s)
	}
}

// Valid reports whether k is a defined span kind.
func (k SpanKind) Valid() bool {
	return k <= SpanKindConsumer
}

// String returns the canonical lowercase name of k.
func (k SpanKind) String() string {
	switch k {
	case SpanKindUnspecified:
		return "unspecified"
	case SpanKindInternal:
		return "internal"
	case SpanKindServer:
		return "server"
	case SpanKindClient:
		return "client"
	case SpanKindProducer:
		return "producer"
	case SpanKindConsumer:
		return "consumer"
	default:
		return fmt.Sprintf("spankind(%d)", uint8(k))
	}
}

// SpanStatusCode is the completion status of a span.
type SpanStatusCode uint8

// Defined span status codes. Values match the OpenTelemetry numbering.
const (
	SpanStatusUnset SpanStatusCode = iota
	SpanStatusOk
	SpanStatusError
)

// ParseSpanStatusCode converts a status name to a SpanStatusCode.
func ParseSpanStatusCode(s string) (SpanStatusCode, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "unset", "":
		return SpanStatusUnset, nil
	case "ok":
		return SpanStatusOk, nil
	case "error":
		return SpanStatusError, nil
	default:
		return 0, fmt.Errorf("%w: %q", ErrInvalidSpanStatus, s)
	}
}

// Valid reports whether c is a defined span status code.
func (c SpanStatusCode) Valid() bool {
	return c <= SpanStatusError
}

// String returns the canonical lowercase name of c.
func (c SpanStatusCode) String() string {
	switch c {
	case SpanStatusUnset:
		return "unset"
	case SpanStatusOk:
		return "ok"
	case SpanStatusError:
		return "error"
	default:
		return fmt.Sprintf("spanstatus(%d)", uint8(c))
	}
}
