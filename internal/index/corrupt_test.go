package index

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func TestCorruptIndexDetection(t *testing.T) {
	t.Parallel()

	b := NewBuilder()
	b.AddLog(1, &model.LogEntry{
		Timestamp: 1,
		Severity:  model.SeverityInfo,
		Service:   "api",
		Body:      "hello world",
		Labels:    model.NewLabels("env", "prod"),
	})
	var buf bytes.Buffer
	if _, err := b.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	good := buf.Bytes()

	t.Run("bad magic", func(t *testing.T) {
		t.Parallel()
		bad := append([]byte(nil), good...)
		bad[0] = 'X'
		if _, err := ReadFrom(bytes.NewReader(bad)); !errors.Is(err, ErrCorruptIndex) {
			t.Fatalf("bad magic error = %v", err)
		}
	})

	t.Run("truncated", func(t *testing.T) {
		t.Parallel()
		if _, err := ReadFrom(bytes.NewReader(good[:len(good)/2])); !errors.Is(err, ErrCorruptIndex) {
			t.Fatalf("truncated error = %v", err)
		}
		if _, err := ReadFrom(bytes.NewReader(good[:4])); !errors.Is(err, ErrCorruptIndex) {
			t.Fatalf("short header error = %v", err)
		}
	})

	t.Run("flipped byte", func(t *testing.T) {
		t.Parallel()
		bad := append([]byte(nil), good...)
		bad[len(bad)/2] ^= 0xff
		if _, err := ReadFrom(bytes.NewReader(bad)); !errors.Is(err, ErrCorruptIndex) {
			t.Fatalf("flipped byte error = %v", err)
		}
	})

	t.Run("bad version", func(t *testing.T) {
		t.Parallel()
		bad := append([]byte(nil), good...)
		bad[8] = 99
		if _, err := ReadFrom(bytes.NewReader(bad)); !errors.Is(err, ErrCorruptIndex) {
			t.Fatalf("bad version error = %v", err)
		}
	})

	t.Run("open missing", func(t *testing.T) {
		t.Parallel()
		if _, err := OpenFile(filepath.Join(t.TempDir(), "missing.idx")); err == nil {
			t.Fatal("expected missing file error")
		}
	})

	t.Run("open flipped file", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "flipped.idx")
		bad := append([]byte(nil), good...)
		bad[12] ^= 0x01
		if err := os.WriteFile(path, bad, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenFile(path); !errors.Is(err, ErrCorruptIndex) {
			t.Fatalf("open flipped error = %v", err)
		}
	})
}
