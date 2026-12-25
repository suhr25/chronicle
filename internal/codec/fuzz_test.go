package codec

import (
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func FuzzDecodeLogEntry(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0})
	f.Add(AppendLogEntry(nil, model.LogEntry{
		Timestamp: 1,
		Severity:  model.SeverityInfo,
		Service:   "svc",
		Body:      "hello",
	}))
	f.Add(AppendLogEntry(nil, sampleLog()))

	f.Fuzz(func(t *testing.T, data []byte) {
		entry, n, err := DecodeLogEntry(data)
		if err != nil {
			return
		}
		if n < 0 || n > len(data) {
			t.Fatalf("consumed %d of %d bytes", n, len(data))
		}
		reencoded := AppendLogEntry(nil, entry)
		roundTrip, m, err := DecodeLogEntry(reencoded)
		if err != nil {
			t.Fatalf("re-decode failed: %v", err)
		}
		if m != len(reencoded) {
			t.Fatalf("re-decode consumed %d, want %d", m, len(reencoded))
		}
		if roundTrip.Service != entry.Service || roundTrip.Body != entry.Body {
			t.Fatalf("round trip mismatch: %+v vs %+v", roundTrip, entry)
		}

		if _, _, frameErr := DecodeFrame(data); frameErr != nil {
			return
		}
	})
}

func FuzzDecodeSpan(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{1})
	f.Add(AppendSpan(nil, model.Span{Name: "op", Service: "svc", StartTime: 1, EndTime: 2}))
	f.Add(AppendSpan(nil, sampleSpan()))

	f.Fuzz(func(t *testing.T, data []byte) {
		span, n, err := DecodeSpan(data)
		if err != nil {
			return
		}
		if n < 0 || n > len(data) {
			t.Fatalf("consumed %d of %d bytes", n, len(data))
		}
		reencoded := AppendSpan(nil, span)
		roundTrip, m, err := DecodeSpan(reencoded)
		if err != nil {
			t.Fatalf("re-decode failed: %v", err)
		}
		if m != len(reencoded) {
			t.Fatalf("re-decode consumed %d, want %d", m, len(reencoded))
		}
		if roundTrip.Name != span.Name || roundTrip.Service != span.Service {
			t.Fatalf("round trip mismatch: %+v vs %+v", roundTrip, span)
		}
	})
}
