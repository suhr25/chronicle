package wal

import (
	"testing"
)

func BenchmarkAppendLog(b *testing.B) {
	dir := b.TempDir()
	w, err := Open(Options{Dir: dir, SyncPolicy: SyncNever, BufferSize: 64 << 10})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	entry := sampleLog("benchmark")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := w.AppendLog(&entry); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAppendSpan(b *testing.B) {
	dir := b.TempDir()
	w, err := Open(Options{Dir: dir, SyncPolicy: SyncNever, BufferSize: 64 << 10})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	span := sampleSpan("benchmark")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := w.AppendSpan(&span); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReplay(b *testing.B) {
	dir := b.TempDir()
	w, err := Open(Options{Dir: dir, SyncPolicy: SyncNever, BufferSize: 64 << 10})
	if err != nil {
		b.Fatal(err)
	}
	entry := sampleLog("benchmark")
	const n = 1000
	for i := 0; i < n; i++ {
		if _, err := w.AppendLog(&entry); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Replay(dir, func(Record) error { return nil }); err != nil {
			b.Fatal(err)
		}
	}
}
