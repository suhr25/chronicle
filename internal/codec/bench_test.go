package codec

import (
	"testing"
)

func BenchmarkEncodeLogEntry(b *testing.B) {
	entry := sampleLog()
	buf := make([]byte, 0, 256)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf = AppendLogEntry(buf[:0], entry)
	}
}

func BenchmarkDecodeLogEntry(b *testing.B) {
	encoded := AppendLogEntry(nil, sampleLog())
	b.ReportAllocs()
	b.SetBytes(int64(len(encoded)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := DecodeLogEntry(encoded); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEncodeSpan(b *testing.B) {
	span := sampleSpan()
	buf := make([]byte, 0, 512)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf = AppendSpan(buf[:0], span)
	}
}

func BenchmarkDecodeSpan(b *testing.B) {
	encoded := AppendSpan(nil, sampleSpan())
	b.ReportAllocs()
	b.SetBytes(int64(len(encoded)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := DecodeSpan(encoded); err != nil {
			b.Fatal(err)
		}
	}
}
