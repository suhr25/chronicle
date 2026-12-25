package index

import (
	"regexp"
	"strings"
)

// MatchType identifies a label comparison operator.
type MatchType uint8

// Label match operators supported by Match.
const (
	MatchEqual MatchType = iota
	MatchNotEqual
	MatchRegex
	MatchNotRegex
)

// LabelMatcher selects documents by a single label predicate.
type LabelMatcher struct {
	Type  MatchType
	Key   string
	Value string
}

// Match returns the document IDs that satisfy every label matcher and contain
// every token. Tokens are matched after ASCII lowercasing. An empty matcher
// and token list returns every indexed document.
func (idx *Index) Match(matchers []LabelMatcher, tokens []string) []uint32 {
	if idx == nil {
		return nil
	}

	lists := make([][]uint32, 0, len(matchers)+len(tokens))
	for _, matcher := range matchers {
		postings, ok := idx.matchLabel(matcher)
		if !ok {
			return nil
		}
		lists = append(lists, postings)
	}
	for _, token := range tokens {
		for _, tok := range matchTokens(token) {
			lists = append(lists, idx.tokens[tok])
		}
	}
	if len(lists) == 0 {
		return clonePostings(idx.allDocs)
	}
	return IntersectAll(lists...)
}

func (idx *Index) matchLabel(matcher LabelMatcher) ([]uint32, bool) {
	switch matcher.Type {
	case MatchEqual:
		return idx.LookupLabel(matcher.Key, matcher.Value), true
	case MatchNotEqual:
		return idx.LookupLabelNotEqual(matcher.Key, matcher.Value), true
	case MatchRegex:
		re, err := regexp.Compile(matcher.Value)
		if err != nil {
			return nil, false
		}
		return idx.LookupLabelRegex(matcher.Key, re), true
	case MatchNotRegex:
		re, err := regexp.Compile(matcher.Value)
		if err != nil {
			return nil, false
		}
		return idx.lookupLabelNotRegex(matcher.Key, re), true
	default:
		return nil, false
	}
}

func matchTokens(token string) []string {
	if token == "" {
		return nil
	}
	toks := Tokenize(token)
	if len(toks) > 0 {
		return toks
	}
	lower := asciiLower(strings.TrimSpace(token))
	if lower == "" {
		return nil
	}
	return []string{lower}
}
