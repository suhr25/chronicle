package cql

import "testing"

var benchQueries = []string{
	`service="api"`,
	`service="api" severity>=error ~"timeout"`,
	`logs (service="api" or service="web") and duration>200ms | count by (service) | sort desc | limit 20`,
	`spans status=error http.status_code>=500 | p99(duration) by (service, operation) | top 5 by (service)`,
}

func BenchmarkParseSimple(b *testing.B) {
	benchmarkParse(b, benchQueries[0])
}

func BenchmarkParseFilter(b *testing.B) {
	benchmarkParse(b, benchQueries[1])
}

func BenchmarkParsePipeline(b *testing.B) {
	benchmarkParse(b, benchQueries[2])
}

func BenchmarkParseSpans(b *testing.B) {
	benchmarkParse(b, benchQueries[3])
}

func BenchmarkLex(b *testing.B) {
	input := benchQueries[2]
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := lexAll(input); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkParse(b *testing.B, input string) {
	b.Helper()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Parse(input); err != nil {
			b.Fatal(err)
		}
	}
}
