package cql

import "testing"

func FuzzParse(f *testing.F) {
	seeds := []string{
		"",
		"logs",
		`service="api"`,
		`service="api" severity>=error ~"timeout"`,
		`(a="1" or b="2") and not c="3"`,
		`spans duration>200ms | p99(duration) by (service)`,
		`| count by (service) | sort desc | limit 10`,
		`has(trace_id) !"healthcheck"`,
		`host=~"["`,
		`"unterminated`,
		"\x00\xff",
	}
	for _, seed := range seeds {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, input string) {
		q, err := Parse(input)
		if err != nil {
			return
		}
		if q == nil {
			t.Fatal("nil query without error")
		}
		formatted := q.String()
		again, err := Parse(formatted)
		if err != nil {
			t.Fatalf("reparse formatted %q from %q: %v", formatted, input, err)
		}
		if again.String() != formatted {
			t.Fatalf("unstable format: %q vs %q", again.String(), formatted)
		}
	})
}
