package index

import (
	"reflect"
	"strings"
	"testing"
)

func TestTokenize(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		in   string
		want []string
	}{
		{name: "empty", in: "", want: nil},
		{name: "noise", in: "a I / -", want: nil},
		{name: "simple", in: "Payment Retry", want: []string{"payment", "retry"}},
		{name: "mixed case", in: "CheckOut FAILED", want: []string{"checkout", "failed"}},
		{
			name: "url",
			in:   "GET https://api.example.com/v1/checkout?order=42",
			want: []string{"get", "https", "api", "example", "com", "v1", "checkout", "order", "42"},
		},
		{
			name: "json",
			in:   `{"level":"error","msg":"timeout","retry":2}`,
			want: []string{"level", "error", "msg", "timeout", "retry"},
		},
		{
			name: "stack",
			in:   "panic: runtime error\n\tgithub.com/suhr25/chronicle/internal/wal.Open()",
			want: []string{"panic", "runtime", "error", "github", "com", "suhr25", "chronicle", "internal", "wal", "open"},
		},
		{
			name: "punctuation",
			in:   "user_id=abc-123; status:OK.",
			want: []string{"user", "id", "abc", "123", "status", "ok"},
		},
		{name: "dedup", in: "Error error ERROR", want: []string{"error"}},
		{name: "digits", in: "http2xx 504", want: []string{"http2xx", "504"}},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := Tokenize(tc.in)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Tokenize(%q) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}

func TestTokenizeLengthCap(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("a", 80)
	got := Tokenize("pre " + long + " post")
	if len(got) != 3 {
		t.Fatalf("tokens = %v", got)
	}
	if got[1] != strings.Repeat("a", maxTokenLen) {
		t.Fatalf("capped token = %q", got[1])
	}
}
