package cql

import "fmt"

// Position is a 1-based source location. Offset is the byte index in the input.
type Position struct {
	Offset int
	Line   int
	Column int
}

// String returns "line:column".
func (p Position) String() string {
	return fmt.Sprintf("%d:%d", p.Line, p.Column)
}

// TokenKind classifies a lexed CQL token.
type TokenKind int

// Token kinds produced by the CQL lexer.
const (
	TokenEOF TokenKind = iota
	TokenIdent
	TokenString
	TokenInt
	TokenFloat
	TokenDuration

	TokenEq       // =
	TokenNeq      // !=
	TokenMatch    // =~
	TokenNotMatch // !~
	TokenGt       // >
	TokenGte      // >=
	TokenLt       // <
	TokenLte      // <=
	TokenTilde    // ~
	TokenBang     // !

	TokenLParen
	TokenRParen
	TokenComma
	TokenPipe

	TokenAnd
	TokenOr
	TokenNot
	TokenBy
	TokenAsc
	TokenDesc
	TokenLogs
	TokenSpans
	TokenCount
	TokenRate
	TokenSum
	TokenAvg
	TokenMin
	TokenMax
	TokenP50
	TokenP90
	TokenP95
	TokenP99
	TokenSort
	TokenLimit
	TokenTop
)

var tokenKindNames = map[TokenKind]string{
	TokenEOF:      "eof",
	TokenIdent:    "identifier",
	TokenString:   "string",
	TokenInt:      "integer",
	TokenFloat:    "float",
	TokenDuration: "duration",
	TokenEq:       "=",
	TokenNeq:      "!=",
	TokenMatch:    "=~",
	TokenNotMatch: "!~",
	TokenGt:       ">",
	TokenGte:      ">=",
	TokenLt:       "<",
	TokenLte:      "<=",
	TokenTilde:    "~",
	TokenBang:     "!",
	TokenLParen:   "(",
	TokenRParen:   ")",
	TokenComma:    ",",
	TokenPipe:     "|",
	TokenAnd:      "and",
	TokenOr:       "or",
	TokenNot:      "not",
	TokenBy:       "by",
	TokenAsc:      "asc",
	TokenDesc:     "desc",
	TokenLogs:     "logs",
	TokenSpans:    "spans",
	TokenCount:    "count",
	TokenRate:     "rate",
	TokenSum:      "sum",
	TokenAvg:      "avg",
	TokenMin:      "min",
	TokenMax:      "max",
	TokenP50:      "p50",
	TokenP90:      "p90",
	TokenP95:      "p95",
	TokenP99:      "p99",
	TokenSort:     "sort",
	TokenLimit:    "limit",
	TokenTop:      "top",
}

// String returns a stable name for k.
func (k TokenKind) String() string {
	if name, ok := tokenKindNames[k]; ok {
		return name
	}
	return fmt.Sprintf("token(%d)", int(k))
}

// IsKeyword reports whether k is a reserved CQL keyword.
func (k TokenKind) IsKeyword() bool {
	return k >= TokenAnd && k <= TokenTop
}

// IsCompareOp reports whether k is an ordered comparison operator.
func (k TokenKind) IsCompareOp() bool {
	return k == TokenGt || k == TokenGte || k == TokenLt || k == TokenLte
}

// IsMatchOp reports whether k is a label-match operator.
func (k TokenKind) IsMatchOp() bool {
	return k == TokenEq || k == TokenNeq || k == TokenMatch || k == TokenNotMatch
}

// Token is a lexed CQL token with its source span.
type Token struct {
	Kind    TokenKind
	Lexeme  string
	Literal string
	Pos     Position
}

// String returns a compact rendering used in diagnostics.
func (t Token) String() string {
	if t.Kind == TokenEOF {
		return "eof"
	}
	if t.Lexeme != "" {
		return t.Lexeme
	}
	return t.Kind.String()
}

var keywords = map[string]TokenKind{
	"and":   TokenAnd,
	"or":    TokenOr,
	"not":   TokenNot,
	"by":    TokenBy,
	"asc":   TokenAsc,
	"desc":  TokenDesc,
	"logs":  TokenLogs,
	"spans": TokenSpans,
	"count": TokenCount,
	"rate":  TokenRate,
	"sum":   TokenSum,
	"avg":   TokenAvg,
	"min":   TokenMin,
	"max":   TokenMax,
	"p50":   TokenP50,
	"p90":   TokenP90,
	"p95":   TokenP95,
	"p99":   TokenP99,
	"sort":  TokenSort,
	"limit": TokenLimit,
	"top":   TokenTop,
}

func lookupKeyword(ident string) (TokenKind, bool) {
	kind, ok := keywords[asciiLower(ident)]
	return kind, ok
}

func asciiLower(s string) string {
	b := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		b[i] = c
	}
	return string(b)
}
