package cql

import (
	"errors"
	"testing"
)

func TestLexerTokensAndPositions(t *testing.T) {
	t.Parallel()

	input := `logs service="api" severity>=error ~"timeout" | count by (service)`
	tokens, err := lexAll(input)
	if err != nil {
		t.Fatalf("lexAll: %v", err)
	}

	want := []struct {
		kind   TokenKind
		lexeme string
		line   int
		col    int
		offset int
	}{
		{TokenLogs, "logs", 1, 1, 0},
		{TokenIdent, "service", 1, 6, 5},
		{TokenEq, "=", 1, 13, 12},
		{TokenString, `"api"`, 1, 14, 13},
		{TokenIdent, "severity", 1, 20, 19},
		{TokenGte, ">=", 1, 28, 27},
		{TokenIdent, "error", 1, 30, 29},
		{TokenTilde, "~", 1, 36, 35},
		{TokenString, `"timeout"`, 1, 37, 36},
		{TokenPipe, "|", 1, 47, 46},
		{TokenCount, "count", 1, 49, 48},
		{TokenBy, "by", 1, 55, 54},
		{TokenLParen, "(", 1, 58, 57},
		{TokenIdent, "service", 1, 59, 58},
		{TokenRParen, ")", 1, 66, 65},
		{TokenEOF, "", 1, 67, 66},
	}
	if len(tokens) != len(want) {
		t.Fatalf("token count = %d, want %d (%v)", len(tokens), len(want), lexemes(tokens))
	}
	for i, tc := range want {
		got := tokens[i]
		if got.Kind != tc.kind || got.Lexeme != tc.lexeme {
			t.Fatalf("token %d = %s %q, want %s %q", i, got.Kind, got.Lexeme, tc.kind, tc.lexeme)
		}
		if got.Pos.Line != tc.line || got.Pos.Column != tc.col || got.Pos.Offset != tc.offset {
			t.Fatalf("token %d pos = %+v, want line %d col %d offset %d", i, got.Pos, tc.line, tc.col, tc.offset)
		}
	}
}

func TestLexerEveryTokenKind(t *testing.T) {
	t.Parallel()

	input := `ident http.status_code k8s-pod "dq" 'sq' 42 3.14 500us 200ms 5s 15m 1h 7d = != =~ !~ > >= < <= ~ ! ( ) , | AND OR NOT BY ASC DESC LOGS SPANS COUNT RATE SUM AVG MIN MAX P50 P90 P95 P99 SORT LIMIT TOP`
	tokens, err := lexAll(input)
	if err != nil {
		t.Fatalf("lexAll: %v", err)
	}

	want := []TokenKind{
		TokenIdent, TokenIdent, TokenIdent, TokenString, TokenString,
		TokenInt, TokenFloat,
		TokenDuration, TokenDuration, TokenDuration, TokenDuration, TokenDuration, TokenDuration,
		TokenEq, TokenNeq, TokenMatch, TokenNotMatch, TokenGt, TokenGte, TokenLt, TokenLte,
		TokenTilde, TokenBang, TokenLParen, TokenRParen, TokenComma, TokenPipe,
		TokenAnd, TokenOr, TokenNot, TokenBy, TokenAsc, TokenDesc, TokenLogs, TokenSpans,
		TokenCount, TokenRate, TokenSum, TokenAvg, TokenMin, TokenMax,
		TokenP50, TokenP90, TokenP95, TokenP99, TokenSort, TokenLimit, TokenTop,
		TokenEOF,
	}
	if len(tokens) != len(want) {
		t.Fatalf("token count = %d, want %d (%v)", len(tokens), len(want), lexemes(tokens))
	}
	for i, kind := range want {
		if tokens[i].Kind != kind {
			t.Fatalf("token %d kind = %s, want %s (lexeme %q)", i, tokens[i].Kind, kind, tokens[i].Lexeme)
		}
	}
	if tokens[1].Lexeme != "http.status_code" {
		t.Fatalf("dotted ident = %q", tokens[1].Lexeme)
	}
	if tokens[2].Lexeme != "k8s-pod" {
		t.Fatalf("dashed ident = %q", tokens[2].Lexeme)
	}
	if tokens[3].Literal != "dq" || tokens[4].Literal != "sq" {
		t.Fatalf("string literals = %q %q", tokens[3].Literal, tokens[4].Literal)
	}
}

func TestLexerStringEscapes(t *testing.T) {
	t.Parallel()

	tokens, err := lexAll(`"a\n\t\\\"b" 'c\'d'`)
	if err != nil {
		t.Fatalf("lexAll: %v", err)
	}
	if tokens[0].Literal != "a\n\t\\\"b" {
		t.Fatalf("double-quoted literal = %q", tokens[0].Literal)
	}
	if tokens[1].Literal != "c'd" {
		t.Fatalf("single-quoted literal = %q", tokens[1].Literal)
	}
}

func TestLexerMultilinePositions(t *testing.T) {
	t.Parallel()

	tokens, err := lexAll("service=\"api\"\nseverity>=error")
	if err != nil {
		t.Fatalf("lexAll: %v", err)
	}
	if tokens[3].Kind != TokenIdent || tokens[3].Lexeme != "severity" {
		t.Fatalf("second line token = %+v", tokens[3])
	}
	if tokens[3].Pos.Line != 2 || tokens[3].Pos.Column != 1 || tokens[3].Pos.Offset != 14 {
		t.Fatalf("second line pos = %+v", tokens[3].Pos)
	}
}

func TestLexerErrors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		input  string
		line   int
		column int
		offset int
	}{
		{`"unterminated`, 1, 1, 0},
		{`service="api" @`, 1, 15, 14},
		{`"bad\q"`, 1, 5, 4},
		{"ok\n@", 2, 1, 3},
	}
	for _, tc := range cases {
		_, err := lexAll(tc.input)
		if err == nil {
			t.Fatalf("lexAll(%q) succeeded, want error", tc.input)
		}
		var pe *ParseError
		if !errors.As(err, &pe) {
			t.Fatalf("lexAll(%q) error type %T", tc.input, err)
		}
		if pe.Line != tc.line || pe.Column != tc.column || pe.Offset != tc.offset {
			t.Fatalf("lexAll(%q) pos = %d:%d off %d, want %d:%d off %d (%v)",
				tc.input, pe.Line, pe.Column, pe.Offset, tc.line, tc.column, tc.offset, pe)
		}
		if pe.Error() == "" {
			t.Fatal("empty error string")
		}
	}
}

func lexemes(tokens []Token) []string {
	out := make([]string, len(tokens))
	for i, tok := range tokens {
		out[i] = tok.Kind.String() + ":" + tok.Lexeme
	}
	return out
}
