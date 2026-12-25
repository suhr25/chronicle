package cql

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/suhr25/chronicle/internal/model"
)

// Parse lexes and parses a CQL query.
func Parse(input string) (*Query, error) {
	tokens, err := lexAll(input)
	if err != nil {
		return nil, err
	}
	p := &parser{input: input, tokens: tokens}
	return p.parseQuery()
}

type parser struct {
	input  string
	tokens []Token
	pos    int
}

func (p *parser) parseQuery() (*Query, error) {
	q := &Query{Target: TargetAuto}
	p.parseTarget(q)
	if p.peek().Kind != TokenEOF && p.peek().Kind != TokenPipe {
		filter, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		q.Filter = filter
	}
	for p.peek().Kind == TokenPipe {
		p.advance()
		stage, err := p.parseStage()
		if err != nil {
			return nil, err
		}
		q.Pipeline = append(q.Pipeline, stage)
	}
	if p.peek().Kind != TokenEOF {
		tok := p.peek()
		return nil, p.errorAt(tok, fmt.Sprintf("unexpected token %q", tok.String()))
	}
	return q, nil
}

func (p *parser) parseTarget(q *Query) {
	tok := p.peek()
	if tok.Kind != TokenLogs && tok.Kind != TokenSpans {
		return
	}
	next := p.peekAt(1)
	if next.Kind.IsMatchOp() || next.Kind.IsCompareOp() {
		return
	}
	p.advance()
	if tok.Kind == TokenLogs {
		q.Target = TargetLogs
		return
	}
	q.Target = TargetSpans
}

func (p *parser) parseOr() (Expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.peek().Kind == TokenOr {
		p.advance()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: OpOr, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseAnd() (Expr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for {
		if p.peek().Kind == TokenAnd {
			p.advance()
			right, err := p.parseNot()
			if err != nil {
				return nil, err
			}
			left = &BinaryExpr{Op: OpAnd, Left: left, Right: right}
			continue
		}
		if p.startsPredicate() {
			right, err := p.parseNot()
			if err != nil {
				return nil, err
			}
			left = &BinaryExpr{Op: OpAnd, Left: left, Right: right}
			continue
		}
		return left, nil
	}
}

func (p *parser) parseNot() (Expr, error) {
	if p.peek().Kind == TokenNot {
		p.advance()
		inner, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &NotExpr{Expr: inner}, nil
	}
	return p.parsePrimary()
}

func (p *parser) parsePrimary() (Expr, error) {
	tok := p.peek()
	switch tok.Kind {
	case TokenLParen:
		p.advance()
		expr, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if p.peek().Kind != TokenRParen {
			return nil, p.errorAt(p.peek(), "expected ')'")
		}
		p.advance()
		return expr, nil
	case TokenTilde:
		p.advance()
		pattern, err := p.parseStringLiteral()
		if err != nil {
			return nil, err
		}
		return &TextExpr{Pattern: pattern}, nil
	case TokenBang:
		p.advance()
		pattern, err := p.parseStringLiteral()
		if err != nil {
			return nil, err
		}
		return &TextExpr{Pattern: pattern, Negated: true}, nil
	case TokenString:
		p.advance()
		return &TextExpr{Pattern: tok.Literal}, nil
	default:
		if p.isFieldToken(tok) {
			return p.parseFieldPredicate()
		}
		return nil, p.errorAt(tok, fmt.Sprintf("unexpected token %q", tok.String()))
	}
}

func (p *parser) parseFieldPredicate() (Expr, error) {
	fieldTok := p.advance()
	field := fieldTok.Lexeme
	if asciiLower(field) == "has" && p.peek().Kind == TokenLParen {
		return p.parseHas()
	}

	op := p.peek()
	switch {
	case op.Kind.IsMatchOp():
		p.advance()
		return p.parseLabelMatcher(fieldTok, op)
	case op.Kind.IsCompareOp():
		p.advance()
		return p.parseCompare(fieldTok, op)
	default:
		return nil, p.errorAt(op, fmt.Sprintf("expected operator after %q", field))
	}
}

func (p *parser) parseHas() (Expr, error) {
	p.advance() // (
	nameTok := p.peek()
	if !p.isFieldToken(nameTok) {
		return nil, p.errorAt(nameTok, "expected field name in has()")
	}
	p.advance()
	if p.peek().Kind != TokenRParen {
		return nil, p.errorAt(p.peek(), "expected ')' after has() field")
	}
	p.advance()
	if strings.TrimSpace(nameTok.Lexeme) == "" {
		return nil, p.errorAt(nameTok, "empty field name")
	}
	return &ExistsExpr{Field: nameTok.Lexeme}, nil
}

func (p *parser) parseLabelMatcher(fieldTok, opTok Token) (Expr, error) {
	valueTok := p.peek()
	value, err := p.parseMatcherValue()
	if err != nil {
		return nil, err
	}

	op := matchOpFromToken(opTok.Kind)
	if op == MatchNotEqual && value == "" {
		return &ExistsExpr{Field: fieldTok.Lexeme}, nil
	}

	if op == MatchEqual || op == MatchNotEqual {
		if err := p.validateFieldValue(fieldTok, valueTok, value); err != nil {
			return nil, err
		}
	}

	matcher := &LabelMatcher{
		Key:   fieldTok.Lexeme,
		Op:    op,
		Value: value,
	}
	if op == MatchRegex || op == MatchNotRegex {
		re, compileErr := regexp.Compile(value)
		if compileErr != nil {
			return nil, p.errorAt(valueTok, fmt.Sprintf("invalid regex %q: %s", value, compileErr.Error()))
		}
		matcher.Regex = re
	}
	return matcher, nil
}

func (p *parser) parseCompare(fieldTok, opTok Token) (Expr, error) {
	valueTok := p.peek()
	val, err := p.parseCompareValue(fieldTok, valueTok)
	if err != nil {
		return nil, err
	}
	return &CompareExpr{
		Field: fieldTok.Lexeme,
		Op:    compareOpFromToken(opTok.Kind),
		Value: val,
	}, nil
}

func (p *parser) parseMatcherValue() (string, error) {
	tok := p.peek()
	switch tok.Kind {
	case TokenString:
		p.advance()
		return tok.Literal, nil
	case TokenIdent:
		p.advance()
		return tok.Lexeme, nil
	case TokenInt, TokenFloat, TokenDuration:
		p.advance()
		return tok.Lexeme, nil
	default:
		if tok.Kind.IsKeyword() {
			p.advance()
			return tok.Lexeme, nil
		}
		return "", p.errorAt(tok, "expected matcher value")
	}
}

func (p *parser) parseCompareValue(fieldTok, valueTok Token) (Value, error) {
	field := asciiLower(fieldTok.Lexeme)
	switch field {
	case "severity":
		return p.parseSeverityValue(valueTok)
	case "status":
		return p.parseStatusValue(valueTok)
	case "duration":
		return p.parseDurationValue(valueTok)
	}

	switch valueTok.Kind {
	case TokenInt:
		p.advance()
		n, err := strconv.ParseInt(valueTok.Lexeme, 10, 64)
		if err != nil {
			return Value{}, p.errorAt(valueTok, fmt.Sprintf("invalid integer %q", valueTok.Lexeme))
		}
		return Value{Kind: ValueInt, Int: n, Str: valueTok.Lexeme}, nil
	case TokenFloat:
		p.advance()
		f, err := strconv.ParseFloat(valueTok.Lexeme, 64)
		if err != nil {
			return Value{}, p.errorAt(valueTok, fmt.Sprintf("invalid float %q", valueTok.Lexeme))
		}
		return Value{Kind: ValueFloat, Float: f, Str: valueTok.Lexeme}, nil
	case TokenDuration:
		p.advance()
		d, err := ParseDuration(valueTok.Lexeme)
		if err != nil {
			return Value{}, p.errorAt(valueTok, err.Error())
		}
		return Value{Kind: ValueDuration, Duration: d, Str: valueTok.Lexeme}, nil
	case TokenString:
		p.advance()
		if n, err := strconv.ParseInt(valueTok.Literal, 10, 64); err == nil {
			return Value{Kind: ValueInt, Int: n, Str: valueTok.Literal}, nil
		}
		if f, err := strconv.ParseFloat(valueTok.Literal, 64); err == nil {
			return Value{Kind: ValueFloat, Float: f, Str: valueTok.Literal}, nil
		}
		if d, err := ParseDuration(valueTok.Literal); err == nil {
			return Value{Kind: ValueDuration, Duration: d, Str: valueTok.Literal}, nil
		}
		return Value{}, p.errorAt(valueTok, fmt.Sprintf("expected numeric or duration value, got %q", valueTok.Literal))
	case TokenIdent:
		p.advance()
		return Value{}, p.errorAt(valueTok, fmt.Sprintf("expected numeric or duration value, got %q", valueTok.Lexeme))
	default:
		return Value{}, p.errorAt(valueTok, "expected comparison value")
	}
}

func (p *parser) parseSeverityValue(valueTok Token) (Value, error) {
	name, err := p.parseNameOrString(valueTok, "severity")
	if err != nil {
		return Value{}, err
	}
	sev, parseErr := model.ParseSeverity(name)
	if parseErr != nil {
		return Value{}, p.errorAt(valueTok, fmt.Sprintf("invalid severity %q", name))
	}
	return Value{Kind: ValueSeverity, Severity: sev, Str: sev.String()}, nil
}

func (p *parser) parseStatusValue(valueTok Token) (Value, error) {
	name, err := p.parseNameOrString(valueTok, "status")
	if err != nil {
		return Value{}, err
	}
	code, parseErr := model.ParseSpanStatusCode(name)
	if parseErr != nil {
		return Value{}, p.errorAt(valueTok, fmt.Sprintf("invalid span status %q", name))
	}
	return Value{Kind: ValueStatus, Status: code, Str: code.String()}, nil
}

func (p *parser) parseDurationValue(valueTok Token) (Value, error) {
	switch valueTok.Kind {
	case TokenDuration:
		p.advance()
		d, err := ParseDuration(valueTok.Lexeme)
		if err != nil {
			return Value{}, p.errorAt(valueTok, err.Error())
		}
		if d < 0 {
			return Value{}, p.errorAt(valueTok, "duration must not be negative")
		}
		return Value{Kind: ValueDuration, Duration: d, Str: valueTok.Lexeme}, nil
	case TokenString:
		p.advance()
		d, err := ParseDuration(valueTok.Literal)
		if err != nil {
			return Value{}, p.errorAt(valueTok, fmt.Sprintf("invalid duration %q", valueTok.Literal))
		}
		if d < 0 {
			return Value{}, p.errorAt(valueTok, "duration must not be negative")
		}
		return Value{Kind: ValueDuration, Duration: d, Str: valueTok.Literal}, nil
	default:
		return Value{}, p.errorAt(valueTok, "expected duration value")
	}
}

func (p *parser) parseNameOrString(valueTok Token, what string) (string, error) {
	switch valueTok.Kind {
	case TokenIdent, TokenString:
		p.advance()
		if valueTok.Kind == TokenString {
			return valueTok.Literal, nil
		}
		return valueTok.Lexeme, nil
	default:
		if valueTok.Kind.IsKeyword() {
			p.advance()
			return valueTok.Lexeme, nil
		}
		return "", p.errorAt(valueTok, "expected "+what+" name")
	}
}

func (p *parser) parseStringLiteral() (string, error) {
	tok := p.peek()
	if tok.Kind != TokenString {
		return "", p.errorAt(tok, "expected string")
	}
	p.advance()
	return tok.Literal, nil
}

func (p *parser) parseStage() (Stage, error) {
	tok := p.peek()
	switch tok.Kind {
	case TokenCount, TokenRate, TokenSum, TokenAvg, TokenMin, TokenMax, TokenP50, TokenP90, TokenP95, TokenP99:
		return p.parseAggregate()
	case TokenSort:
		return p.parseSort()
	case TokenLimit:
		return p.parseLimit()
	case TokenTop:
		return p.parseTop()
	default:
		return nil, p.errorAt(tok, fmt.Sprintf("unexpected pipeline stage %q", tok.String()))
	}
}

func (p *parser) parseAggregate() (Stage, error) {
	tok := p.advance()
	stage := &AggregateStage{}
	switch tok.Kind {
	case TokenCount:
		stage.Func = AggCount
	case TokenRate:
		stage.Func = AggRate
		if err := p.expect(TokenLParen, "expected '(' after rate"); err != nil {
			return nil, err
		}
		durTok := p.peek()
		if durTok.Kind != TokenDuration {
			return nil, p.errorAt(durTok, "expected duration in rate()")
		}
		p.advance()
		d, err := ParseDuration(durTok.Lexeme)
		if err != nil {
			return nil, p.errorAt(durTok, err.Error())
		}
		if d <= 0 {
			return nil, p.errorAt(durTok, "rate window must be positive")
		}
		stage.Window = d
		if err := p.expect(TokenRParen, "expected ')' after rate window"); err != nil {
			return nil, err
		}
	case TokenSum, TokenAvg, TokenMin, TokenMax, TokenP50, TokenP90, TokenP95, TokenP99:
		stage.Func = aggFuncFromToken(tok.Kind)
		if err := p.expect(TokenLParen, "expected '(' after "+tok.Kind.String()); err != nil {
			return nil, err
		}
		fieldTok := p.peek()
		if !p.isFieldToken(fieldTok) {
			return nil, p.errorAt(fieldTok, "expected field name")
		}
		p.advance()
		stage.Field = fieldTok.Lexeme
		if err := p.expect(TokenRParen, "expected ')' after field name"); err != nil {
			return nil, err
		}
	default:
		return nil, p.errorAt(tok, fmt.Sprintf("unexpected aggregate %q", tok.String()))
	}

	if p.peek().Kind == TokenBy {
		by, err := p.parseByClause()
		if err != nil {
			return nil, err
		}
		stage.By = by
	}
	return stage, nil
}

func (p *parser) parseByClause() ([]string, error) {
	p.advance() // by
	if err := p.expect(TokenLParen, "expected '(' after by"); err != nil {
		return nil, err
	}
	var labels []string
	if p.peek().Kind == TokenRParen {
		return nil, p.errorAt(p.peek(), "by() requires at least one label")
	}
	for {
		tok := p.peek()
		if !p.isFieldToken(tok) {
			return nil, p.errorAt(tok, "expected label name")
		}
		p.advance()
		labels = append(labels, tok.Lexeme)
		if p.peek().Kind == TokenComma {
			p.advance()
			continue
		}
		break
	}
	if err := p.expect(TokenRParen, "expected ')' after by labels"); err != nil {
		return nil, err
	}
	return labels, nil
}

func (p *parser) parseSort() (Stage, error) {
	p.advance()
	stage := &SortStage{}
	if p.isFieldToken(p.peek()) && p.peek().Kind != TokenAsc && p.peek().Kind != TokenDesc {
		stage.Field = p.advance().Lexeme
	}
	switch p.peek().Kind {
	case TokenDesc:
		p.advance()
		stage.Desc = true
	case TokenAsc:
		p.advance()
	default:
	}
	return stage, nil
}

func (p *parser) parseLimit() (Stage, error) {
	p.advance()
	tok := p.peek()
	if tok.Kind != TokenInt {
		return nil, p.errorAt(tok, "expected positive integer after limit")
	}
	p.advance()
	n, err := strconv.Atoi(tok.Lexeme)
	if err != nil {
		return nil, p.errorAt(tok, fmt.Sprintf("invalid limit %q", tok.Lexeme))
	}
	if n <= 0 {
		return nil, p.errorAt(tok, "limit must be positive")
	}
	return &LimitStage{N: n}, nil
}

func (p *parser) parseTop() (Stage, error) {
	p.advance()
	nTok := p.peek()
	if nTok.Kind != TokenInt {
		return nil, p.errorAt(nTok, "expected positive integer after top")
	}
	p.advance()
	n, err := strconv.Atoi(nTok.Lexeme)
	if err != nil {
		return nil, p.errorAt(nTok, fmt.Sprintf("invalid top count %q", nTok.Lexeme))
	}
	if n <= 0 {
		return nil, p.errorAt(nTok, "top count must be positive")
	}
	if err := p.expect(TokenBy, "expected by after top N"); err != nil {
		return nil, err
	}
	if err := p.expect(TokenLParen, "expected '(' after by"); err != nil {
		return nil, err
	}
	labelTok := p.peek()
	if !p.isFieldToken(labelTok) {
		return nil, p.errorAt(labelTok, "expected label name")
	}
	p.advance()
	if err := p.expect(TokenRParen, "expected ')' after top label"); err != nil {
		return nil, err
	}
	return &TopStage{N: n, By: labelTok.Lexeme}, nil
}

func (p *parser) validateFieldValue(fieldTok, valueTok Token, value string) error {
	switch asciiLower(fieldTok.Lexeme) {
	case "severity":
		if _, err := model.ParseSeverity(value); err != nil {
			return p.errorAt(valueTok, fmt.Sprintf("invalid severity %q", value))
		}
	case "status":
		if _, err := model.ParseSpanStatusCode(value); err != nil {
			return p.errorAt(valueTok, fmt.Sprintf("invalid span status %q", value))
		}
	}
	return nil
}

func (p *parser) startsPredicate() bool {
	tok := p.peek()
	switch tok.Kind {
	case TokenNot, TokenLParen, TokenTilde, TokenBang, TokenString, TokenIdent:
		return true
	default:
		if tok.Kind.IsKeyword() {
			next := p.peekAt(1)
			return next.Kind.IsMatchOp() || next.Kind.IsCompareOp() || (asciiLower(tok.Lexeme) == "has" && next.Kind == TokenLParen)
		}
		return false
	}
}

func (p *parser) isFieldToken(tok Token) bool {
	return tok.Kind == TokenIdent || tok.Kind.IsKeyword()
}

func (p *parser) expect(kind TokenKind, message string) error {
	if p.peek().Kind != kind {
		return p.errorAt(p.peek(), message)
	}
	p.advance()
	return nil
}

func (p *parser) peek() Token {
	return p.peekAt(0)
}

func (p *parser) peekAt(n int) Token {
	i := p.pos + n
	if i >= len(p.tokens) {
		return p.tokens[len(p.tokens)-1]
	}
	return p.tokens[i]
}

func (p *parser) advance() Token {
	tok := p.peek()
	if p.pos < len(p.tokens)-1 {
		p.pos++
	}
	return tok
}

func (p *parser) errorAt(tok Token, message string) error {
	return newParseError(p.input, tok.Pos, tok.String(), message)
}

func matchOpFromToken(kind TokenKind) MatchOp {
	switch kind {
	case TokenNeq:
		return MatchNotEqual
	case TokenMatch:
		return MatchRegex
	case TokenNotMatch:
		return MatchNotRegex
	default:
		return MatchEqual
	}
}

func compareOpFromToken(kind TokenKind) CompareOp {
	switch kind {
	case TokenGte:
		return CmpGte
	case TokenLt:
		return CmpLt
	case TokenLte:
		return CmpLte
	default:
		return CmpGt
	}
}

func aggFuncFromToken(kind TokenKind) AggFunc {
	switch kind {
	case TokenRate:
		return AggRate
	case TokenSum:
		return AggSum
	case TokenAvg:
		return AggAvg
	case TokenMin:
		return AggMin
	case TokenMax:
		return AggMax
	case TokenP50:
		return AggP50
	case TokenP90:
		return AggP90
	case TokenP95:
		return AggP95
	case TokenP99:
		return AggP99
	default:
		return AggCount
	}
}
