// Package cql implements Chronicle Query Language lexing and parsing.
//
// CQL selects logs and spans with label matchers, ordered comparisons,
// full-text predicates, and boolean composition, then optionally applies a
// pipeline of aggregate, sort, limit, and top stages. Keywords are
// case-insensitive. Adjacent predicates combine with implicit AND so queries
// such as `service="api" severity>=error ~"timeout"` stay compact.
//
// Parse validates regular expressions, severity names, span status codes,
// durations, and pipeline arguments, and returns a ParseError with line,
// column, and byte offset when the input is rejected. Query.String produces a
// deterministic rendering that Parse accepts again.
package cql
