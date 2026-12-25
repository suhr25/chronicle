package codec

import (
	"bytes"
	"errors"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func sampleLog() model.LogEntry {
	trace, _ := model.ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	span, _ := model.ParseSpanID("00f067aa0ba902b7")
	return model.LogEntry{
		Timestamp:         1_700_000_000_000_000_000,
		ObservedTimestamp: 1_700_000_000_000_000_100,
		Severity:          model.SeverityWarn,
		Service:           "checkout",
		Body:              "payment retry",
		TraceID:           trace,
		SpanID:            span,
		Labels:            model.Labels{{Key: "zone", Value: "us"}, {Key: "app", Value: "api"}},
		Attributes:        map[string]string{"retry": "2", "http.method": "POST"},
	}
}

func sampleSpan() model.Span {
	trace, _ := model.ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := model.ParseSpanID("00f067aa0ba902b7")
	parent, _ := model.ParseSpanID("aaaaaaaaaaaaaaaa")
	return model.Span{
		TraceID:       trace,
		SpanID:        spanID,
		ParentSpanID:  parent,
		Name:          "POST /checkout",
		Service:       "checkout",
		Kind:          model.SpanKindServer,
		StartTime:     1_700_000_000_000_000_000,
		EndTime:       1_700_000_000_000_000_250,
		StatusCode:    model.SpanStatusError,
		StatusMessage: "timeout",
		Labels:        model.Labels{{Key: "zone", Value: "us"}, {Key: "app", Value: "api"}},
		Attributes:    map[string]string{"http.status": "504"},
		Events: []model.SpanEvent{{
			Timestamp:  1_700_000_000_000_000_100,
			Name:       "retry",
			Attributes: map[string]string{"attempt": "2"},
		}},
	}
}

func TestLogEntryRoundTrip(t *testing.T) {
	t.Parallel()

	in := sampleLog()
	buf := AppendLogEntry(nil, in)
	out, n, err := DecodeLogEntry(buf)
	if err != nil {
		t.Fatalf("DecodeLogEntry: %v", err)
	}
	if n != len(buf) {
		t.Fatalf("consumed %d bytes, want %d", n, len(buf))
	}
	if out.Timestamp != in.Timestamp || out.Body != in.Body || out.Service != in.Service {
		t.Fatalf("decoded log = %+v", out)
	}
	if out.TraceID != in.TraceID || out.SpanID != in.SpanID || out.Severity != in.Severity {
		t.Fatalf("decoded identifiers/severity mismatch: %+v", out)
	}
	if !out.Labels.Equal(in.Labels) {
		t.Fatalf("labels = %s, want %s", out.Labels, in.Labels)
	}
	if out.Attributes["http.method"] != "POST" || out.Attributes["retry"] != "2" {
		t.Fatalf("attributes = %#v", out.Attributes)
	}
}

func TestSpanRoundTrip(t *testing.T) {
	t.Parallel()

	in := sampleSpan()
	buf := AppendSpan(nil, in)
	out, n, err := DecodeSpan(buf)
	if err != nil {
		t.Fatalf("DecodeSpan: %v", err)
	}
	if n != len(buf) {
		t.Fatalf("consumed %d bytes, want %d", n, len(buf))
	}
	if out.Name != in.Name || out.Service != in.Service || out.StatusMessage != in.StatusMessage {
		t.Fatalf("decoded span = %+v", out)
	}
	if out.TraceID != in.TraceID || out.SpanID != in.SpanID || out.ParentSpanID != in.ParentSpanID {
		t.Fatalf("decoded ids mismatch: %+v", out)
	}
	if out.Kind != in.Kind || out.StatusCode != in.StatusCode || out.DurationNanos() != in.DurationNanos() {
		t.Fatalf("decoded kind/status/duration mismatch: %+v", out)
	}
	if len(out.Events) != 1 || out.Events[0].Name != "retry" || out.Events[0].Attributes["attempt"] != "2" {
		t.Fatalf("events = %#v", out.Events)
	}
}

func TestEncodeIsDeterministic(t *testing.T) {
	t.Parallel()

	a := AppendLogEntry(nil, sampleLog())
	b := AppendLogEntry(nil, sampleLog())
	if !bytes.Equal(a, b) {
		t.Fatal("log encoding should be deterministic")
	}

	spanA := AppendSpan(nil, sampleSpan())
	spanB := AppendSpan(nil, sampleSpan())
	if !bytes.Equal(spanA, spanB) {
		t.Fatal("span encoding should be deterministic")
	}
}

func TestAppendReusesBuffer(t *testing.T) {
	t.Parallel()

	buf := make([]byte, 0, 256)
	buf = AppendLogEntry(buf, sampleLog())
	first := len(buf)
	buf = AppendSpan(buf, sampleSpan())
	if len(buf) <= first {
		t.Fatal("second append should extend the same buffer")
	}

	logEntry, n, err := DecodeLogEntry(buf)
	if err != nil {
		t.Fatalf("DecodeLogEntry: %v", err)
	}
	if logEntry.Service != "checkout" {
		t.Fatalf("service = %q", logEntry.Service)
	}
	span, m, err := DecodeSpan(buf[n:])
	if err != nil {
		t.Fatalf("DecodeSpan: %v", err)
	}
	if n+m != len(buf) {
		t.Fatalf("consumed %d, want %d", n+m, len(buf))
	}
	if span.Name != "POST /checkout" {
		t.Fatalf("span name = %q", span.Name)
	}
}

func TestDecodeTruncatedAndCorrupt(t *testing.T) {
	t.Parallel()

	if _, _, err := DecodeLogEntry(nil); !errors.Is(err, ErrTruncated) {
		t.Fatalf("empty log error = %v", err)
	}
	if _, _, err := DecodeSpan([]byte{}); !errors.Is(err, ErrTruncated) {
		t.Fatalf("empty span error = %v", err)
	}

	logBuf := AppendLogEntry(nil, sampleLog())
	if _, _, err := DecodeLogEntry(logBuf[:len(logBuf)/2]); !errors.Is(err, ErrTruncated) {
		t.Fatalf("truncated log error = %v", err)
	}
	spanBuf := AppendSpan(nil, sampleSpan())
	if _, _, err := DecodeSpan(spanBuf[:3]); !errors.Is(err, ErrTruncated) {
		t.Fatalf("truncated span error = %v", err)
	}

	badVersion := append([]byte{99}, logBuf[1:]...)
	if _, _, err := DecodeLogEntry(badVersion); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("unsupported log version error = %v", err)
	}
	badSpanVersion := append([]byte{7}, spanBuf[1:]...)
	if _, _, err := DecodeSpan(badSpanVersion); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("unsupported span version error = %v", err)
	}

	overflow := []byte{recordVersion1}
	overflow = append(overflow, logBuf[1:17]...)
	overflow = append(overflow, 0) // severity
	overflow = append(overflow, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01)
	if _, _, err := DecodeLogEntry(overflow); !errors.Is(err, ErrCorruptFrame) && !errors.Is(err, ErrTruncated) {
		t.Fatalf("overflowing varint error = %v", err)
	}
}

func TestFrameRoundTripAndErrors(t *testing.T) {
	t.Parallel()

	payload := AppendLogEntry(nil, sampleLog())
	framed := EncodeFrame(nil, payload)
	got, rest, err := DecodeFrame(framed)
	if err != nil {
		t.Fatalf("DecodeFrame: %v", err)
	}
	if len(rest) != 0 {
		t.Fatalf("rest = %d bytes, want 0", len(rest))
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("frame payload mismatch")
	}

	entry, _, err := DecodeLogEntry(got)
	if err != nil {
		t.Fatalf("DecodeLogEntry from frame: %v", err)
	}
	if entry.Body != "payment retry" {
		t.Fatalf("body = %q", entry.Body)
	}

	if _, _, err = DecodeFrame(framed[:4]); !errors.Is(err, ErrTruncated) {
		t.Fatalf("truncated frame error = %v", err)
	}

	corrupt := append([]byte(nil), framed...)
	corrupt[0] = 'X'
	if _, _, err = DecodeFrame(corrupt); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("bad magic error = %v", err)
	}

	badVer := append([]byte(nil), framed...)
	badVer[4] = 9
	if _, _, err = DecodeFrame(badVer); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("unsupported frame version error = %v", err)
	}

	mismatch := append([]byte(nil), framed...)
	mismatch[len(mismatch)-1] ^= 0xff
	if _, _, err = DecodeFrame(mismatch); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("checksum error = %v", err)
	}

	second := EncodeFrame(framed, []byte("next"))
	_, rest, err = DecodeFrame(second)
	if err != nil {
		t.Fatalf("DecodeFrame first of two: %v", err)
	}
	next, rest, err := DecodeFrame(rest)
	if err != nil {
		t.Fatalf("DecodeFrame second: %v", err)
	}
	if string(next) != "next" || len(rest) != 0 {
		t.Fatalf("second payload = %q rest=%d", next, len(rest))
	}
}

func TestEmptyRecordsRoundTrip(t *testing.T) {
	t.Parallel()

	logBuf := AppendLogEntry(nil, model.LogEntry{Severity: model.SeverityInfo})
	gotLog, n, err := DecodeLogEntry(logBuf)
	if err != nil {
		t.Fatalf("DecodeLogEntry empty: %v", err)
	}
	if n != len(logBuf) || gotLog.Service != "" || gotLog.Labels != nil || gotLog.Attributes != nil {
		t.Fatalf("empty log decode = %+v n=%d", gotLog, n)
	}

	spanBuf := AppendSpan(nil, model.Span{})
	gotSpan, n, err := DecodeSpan(spanBuf)
	if err != nil {
		t.Fatalf("DecodeSpan empty: %v", err)
	}
	if n != len(spanBuf) || gotSpan.Name != "" || gotSpan.Events != nil {
		t.Fatalf("empty span decode = %+v n=%d", gotSpan, n)
	}
}
