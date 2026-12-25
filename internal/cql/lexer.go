package cql

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

type lexer struct {
	input  string
	offset int
	line   int
	col    int
}

func newLexer(input string) *lexer {
	return &lexer{input: input, line: 1, col: 1}
}

func lexAll(input string) ([]Token, error) {
	l := newLexer(input)
	tokens := make([]Token, 0, 16)
	for {
		tok, err := l.next()
		if err != nil {
			return nil, err
		}
		tokens = append(tokens, tok)
		if tok.Kind == TokenEOF {
			return tokens, nil
		}
	}
}

func (l *lexer) next() (Token, error) {
	l.skipSpace()
	pos := l.position()
	if l.offset >= len(l.input) {
		return Token{Kind: TokenEOF, Pos: pos}, nil
	}

	r := l.peekRune()
	switch {
	case r == '"' || r == '\'':
		return l.scanString()
	case isIdentStart(r):
		return l.scanIdent()
	case r >= '0' && r <= '9':
		return l.scanNumberOrDuration()
	case r == '.' && l.peekDigitAfterDot():
		return l.scanNumberOrDuration()
	}

	switch r {
	case '=':
		l.advance()
		if l.peekRune() == '~' {
			l.advance()
			return Token{Kind: TokenMatch, Lexeme: "=~", Pos: pos}, nil
		}
		return Token{Kind: TokenEq, Lexeme: "=", Pos: pos}, nil
	case '!':
		l.advance()
		switch l.peekRune() {
		case '=':
			l.advance()
			return Token{Kind: TokenNeq, Lexeme: "!=", Pos: pos}, nil
		case '~':
			l.advance()
			return Token{Kind: TokenNotMatch, Lexeme: "!~", Pos: pos}, nil
		default:
			return Token{Kind: TokenBang, Lexeme: "!", Pos: pos}, nil
		}
	case '>':
		l.advance()
		if l.peekRune() == '=' {
			l.advance()
			return Token{Kind: TokenGte, Lexeme: ">=", Pos: pos}, nil
		}
		return Token{Kind: TokenGt, Lexeme: ">", Pos: pos}, nil
	case '<':
		l.advance()
		if l.peekRune() == '=' {
			l.advance()
			return Token{Kind: TokenLte, Lexeme: "<=", Pos: pos}, nil
		}
		return Token{Kind: TokenLt, Lexeme: "<", Pos: pos}, nil
	case '~':
		l.advance()
		return Token{Kind: TokenTilde, Lexeme: "~", Pos: pos}, nil
	case '(':
		l.advance()
		return Token{Kind: TokenLParen, Lexeme: "(", Pos: pos}, nil
	case ')':
		l.advance()
		return Token{Kind: TokenRParen, Lexeme: ")", Pos: pos}, nil
	case ',':
		l.advance()
		return Token{Kind: TokenComma, Lexeme: ",", Pos: pos}, nil
	case '|':
		l.advance()
		return Token{Kind: TokenPipe, Lexeme: "|", Pos: pos}, nil
	}

	l.advance()
	return Token{}, newParseError(l.input, pos, string(r), fmt.Sprintf("unexpected character %q", r))
}

func (l *lexer) scanIdent() (Token, error) {
	pos := l.position()
	start := l.offset
	l.advance()
	for {
		r := l.peekRune()
		if r == 0 || !isIdentContinue(r) {
			break
		}
		l.advance()
	}
	lexeme := l.input[start:l.offset]
	if kind, ok := lookupKeyword(lexeme); ok {
		return Token{Kind: kind, Lexeme: lexeme, Literal: asciiLower(lexeme), Pos: pos}, nil
	}
	return Token{Kind: TokenIdent, Lexeme: lexeme, Literal: lexeme, Pos: pos}, nil
}

func (l *lexer) scanString() (Token, error) {
	pos := l.position()
	quote := l.peekRune()
	start := l.offset
	l.advance()

	var b strings.Builder
	for {
		if l.offset >= len(l.input) {
			return Token{}, newParseError(l.input, pos, l.input[start:], "unterminated string")
		}
		r := l.peekRune()
		if r == '\n' {
			return Token{}, newParseError(l.input, l.position(), "newline", "unterminated string")
		}
		if r == quote {
			l.advance()
			return Token{
				Kind:    TokenString,
				Lexeme:  l.input[start:l.offset],
				Literal: b.String(),
				Pos:     pos,
			}, nil
		}
		if r == '\\' {
			escPos := l.position()
			l.advance()
			if l.offset >= len(l.input) {
				return Token{}, newParseError(l.input, pos, l.input[start:], "unterminated string")
			}
			esc := l.peekRune()
			l.advance()
			switch esc {
			case '\\', '"', '\'', '/':
				b.WriteRune(esc)
			case 'n':
				b.WriteByte('\n')
			case 't':
				b.WriteByte('\t')
			case 'r':
				b.WriteByte('\r')
			default:
				return Token{}, newParseError(l.input, escPos, "\\"+string(esc), fmt.Sprintf("invalid escape \\%c", esc))
			}
			continue
		}
		b.WriteRune(r)
		l.advance()
	}
}

func (l *lexer) scanNumberOrDuration() (Token, error) {
	pos := l.position()
	start := l.offset
	if l.peekRune() == '.' {
		l.advance()
	}
	for l.peekRune() >= '0' && l.peekRune() <= '9' {
		l.advance()
	}
	isFloat := false
	if l.peekRune() == '.' && l.offset > start && l.input[l.offset-1] != '.' {
		isFloat = true
		l.advance()
		for l.peekRune() >= '0' && l.peekRune() <= '9' {
			l.advance()
		}
	}

	unitStart := l.offset
	for isIdentContinue(l.peekRune()) && l.peekRune() != '.' && l.peekRune() != '-' {
		l.advance()
	}
	if l.offset > unitStart {
		unit := l.input[unitStart:l.offset]
		if isDurationUnit(unit) {
			lexeme := l.input[start:l.offset]
			dur, err := ParseDuration(lexeme)
			if err != nil {
				return Token{}, newParseError(l.input, pos, lexeme, err.Error())
			}
			return Token{Kind: TokenDuration, Lexeme: lexeme, Literal: formatDuration(dur), Pos: pos}, nil
		}
		return Token{}, newParseError(l.input, pos, l.input[start:l.offset], fmt.Sprintf("invalid duration unit %q", unit))
	}

	lexeme := l.input[start:l.offset]
	if isFloat {
		if _, err := strconv.ParseFloat(lexeme, 64); err != nil {
			return Token{}, newParseError(l.input, pos, lexeme, fmt.Sprintf("invalid float %q", lexeme))
		}
		return Token{Kind: TokenFloat, Lexeme: lexeme, Literal: lexeme, Pos: pos}, nil
	}
	if _, err := strconv.ParseInt(lexeme, 10, 64); err != nil {
		return Token{}, newParseError(l.input, pos, lexeme, fmt.Sprintf("invalid integer %q", lexeme))
	}
	return Token{Kind: TokenInt, Lexeme: lexeme, Literal: lexeme, Pos: pos}, nil
}

func (l *lexer) skipSpace() {
	for {
		r := l.peekRune()
		if r == ' ' || r == '\t' || r == '\n' || r == '\r' {
			l.advance()
			continue
		}
		return
	}
}

func (l *lexer) peekRune() rune {
	if l.offset >= len(l.input) {
		return 0
	}
	r, _ := utf8.DecodeRuneInString(l.input[l.offset:])
	return r
}

func (l *lexer) peekDigitAfterDot() bool {
	if l.offset+1 >= len(l.input) {
		return false
	}
	c := l.input[l.offset+1]
	return c >= '0' && c <= '9'
}

func (l *lexer) advance() {
	if l.offset >= len(l.input) {
		return
	}
	r, size := utf8.DecodeRuneInString(l.input[l.offset:])
	l.offset += size
	if r == '\n' {
		l.line++
		l.col = 1
		return
	}
	l.col++
}

func (l *lexer) position() Position {
	return Position{Offset: l.offset, Line: l.line, Column: l.col}
}

func isIdentStart(r rune) bool {
	return r == '_' || unicode.IsLetter(r)
}

func isIdentContinue(r rune) bool {
	return r == '_' || r == '.' || r == '-' || unicode.IsLetter(r) || unicode.IsDigit(r)
}
