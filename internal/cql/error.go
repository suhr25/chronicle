package cql

import (
	"fmt"
	"strings"
)

// ParseError is a structured CQL syntax or validation error.
type ParseError struct {
	Line    int
	Column  int
	Offset  int
	Token   string
	Message string
	Snippet string
	caret   string
}

// Error returns a caret-formatted diagnostic.
func (e *ParseError) Error() string {
	if e == nil {
		return "parse error"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "parse error at line %d, column %d: %s", e.Line, e.Column, e.Message)
	if e.Snippet != "" {
		b.WriteByte('\n')
		b.WriteString(e.Snippet)
		b.WriteByte('\n')
		b.WriteString(e.caret)
	}
	return b.String()
}

func newParseError(input string, pos Position, token, message string) *ParseError {
	snippet, caret := snippetAndCaret(input, pos)
	tok := token
	if tok == "" {
		tok = "eof"
	}
	return &ParseError{
		Line:    pos.Line,
		Column:  pos.Column,
		Offset:  pos.Offset,
		Token:   tok,
		Message: message,
		Snippet: snippet,
		caret:   caret,
	}
}

func snippetAndCaret(input string, pos Position) (string, string) {
	if input == "" {
		return "", "^"
	}
	offset := pos.Offset
	if offset < 0 {
		offset = 0
	}
	if offset > len(input) {
		offset = len(input)
	}

	lineStart := offset
	for lineStart > 0 && input[lineStart-1] != '\n' {
		lineStart--
	}
	lineEnd := offset
	for lineEnd < len(input) && input[lineEnd] != '\n' {
		lineEnd++
	}
	snippet := input[lineStart:lineEnd]

	col := pos.Column
	if col < 1 {
		col = 1
	}
	caret := strings.Repeat(" ", col-1) + "^"
	return snippet, caret
}
