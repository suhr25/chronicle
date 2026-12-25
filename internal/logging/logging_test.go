package logging

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func TestParseLevel(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in      string
		want    slog.Level
		wantErr bool
	}{
		{in: "debug", want: slog.LevelDebug},
		{in: "INFO", want: slog.LevelInfo},
		{in: " warn ", want: slog.LevelWarn},
		{in: "warning", want: slog.LevelWarn},
		{in: "error", want: slog.LevelError},
		{in: "trace", wantErr: true},
		{in: "", wantErr: true},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.in, func(t *testing.T) {
			t.Parallel()
			got, err := ParseLevel(tc.in)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseLevel(%q) succeeded, want error", tc.in)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseLevel(%q) unexpected error: %v", tc.in, err)
			}
			if got != tc.want {
				t.Fatalf("ParseLevel(%q) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}

func TestParseFormat(t *testing.T) {
	t.Parallel()

	if _, err := ParseFormat("JSON"); err != nil {
		t.Fatalf("ParseFormat(JSON) unexpected error: %v", err)
	}
	if _, err := ParseFormat("text"); err != nil {
		t.Fatalf("ParseFormat(text) unexpected error: %v", err)
	}
	if _, err := ParseFormat("xml"); err == nil {
		t.Fatal("ParseFormat(xml) succeeded, want error")
	}
}

func TestNewJSONLogger(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger, err := New("info", "json", &buf)
	if err != nil {
		t.Fatalf("New() unexpected error: %v", err)
	}

	logger.Info("hello", "component", "test")
	logger.Debug("hidden")

	line := strings.TrimSpace(buf.String())
	if line == "" {
		t.Fatal("expected JSON log output")
	}
	if strings.Contains(buf.String(), "hidden") {
		t.Fatal("debug record should be filtered at info level")
	}

	var payload map[string]any
	if err := json.Unmarshal([]byte(line), &payload); err != nil {
		t.Fatalf("log output is not JSON: %v\n%s", err, line)
	}
	if payload["msg"] != "hello" {
		t.Fatalf("msg = %v, want hello", payload["msg"])
	}
	if payload["component"] != "test" {
		t.Fatalf("component = %v, want test", payload["component"])
	}
}

func TestNewTextLogger(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger, err := New("debug", "text", &buf)
	if err != nil {
		t.Fatalf("New() unexpected error: %v", err)
	}

	logger.Debug("visible")
	out := buf.String()
	if !strings.Contains(out, "visible") {
		t.Fatalf("text output %q missing message", out)
	}
	if !strings.Contains(out, "level=DEBUG") {
		t.Fatalf("text output %q missing level", out)
	}
}

func TestNewRejectsInvalidInputs(t *testing.T) {
	t.Parallel()

	if _, err := New("verbose", "json", nil); err == nil {
		t.Fatal("expected error for invalid level")
	}
	if _, err := New("info", "console", nil); err == nil {
		t.Fatal("expected error for invalid format")
	}
}

func TestNewNilWriterUsesStderr(t *testing.T) {
	logger, err := New("error", "json", nil)
	if err != nil {
		t.Fatalf("New() unexpected error: %v", err)
	}
	if logger == nil {
		t.Fatal("expected logger")
	}
}
