package index

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

const benchDocs = 50_000

func BenchmarkIntersect(b *testing.B) {
	left := make([]uint32, 0, 20_000)
	right := make([]uint32, 0, 8_000)
	for i := 0; i < 40_000; i++ {
		if i%2 == 0 {
			left = append(left, uint32(i))
		}
		if i%5 == 0 {
			right = append(right, uint32(i))
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = Intersect(left, right)
	}
}

func BenchmarkBuild(b *testing.B) {
	entries := benchLogs(benchDocs)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		builder := NewBuilder()
		for id, entry := range entries {
			builder.AddLog(uint32(id), entry)
		}
		_ = builder.Build()
	}
}

func BenchmarkWriteRead(b *testing.B) {
	builder := NewBuilder()
	for id, entry := range benchLogs(benchDocs) {
		builder.AddLog(uint32(id), entry)
	}
	var encoded bytes.Buffer
	if _, err := builder.WriteTo(&encoded); err != nil {
		b.Fatal(err)
	}
	payload := encoded.Bytes()

	b.Run("WriteTo", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			var buf bytes.Buffer
			if _, err := builder.WriteTo(&buf); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ReadFrom", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := ReadFrom(bytes.NewReader(payload)); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkMatch(b *testing.B) {
	builder := NewBuilder()
	for id, entry := range benchLogs(benchDocs) {
		builder.AddLog(uint32(id), entry)
	}
	idx := builder.Build()
	matchers := []LabelMatcher{
		{Type: MatchEqual, Key: "service", Value: "checkout"},
		{Type: MatchNotEqual, Key: "env", Value: "dev"},
		{Type: MatchRegex, Key: "zone", Value: "us-.*"},
	}
	tokens := []string{"payment", "retry"}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = idx.Match(matchers, tokens)
	}
}

func benchLogs(n int) []*model.LogEntry {
	services := []string{"checkout", "billing", "search"}
	envs := []string{"prod", "staging", "dev"}
	zones := []string{"us-east", "us-west", "eu-central"}
	out := make([]*model.LogEntry, n)
	for i := 0; i < n; i++ {
		out[i] = &model.LogEntry{
			Timestamp: int64(i + 1),
			Severity:  model.Severity(i % 6),
			Service:   services[i%len(services)],
			Body:      fmt.Sprintf("payment retry attempt %d timeout=%t", i%17, i%11 == 0),
			Labels: model.NewLabels(
				"env", envs[i%len(envs)],
				"zone", zones[i%len(zones)],
			),
		}
	}
	return out
}
