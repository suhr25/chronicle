package index

import (
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
)

// Stats describes the size of an inverted index.
type Stats struct {
	DocCount       int
	LabelKeyCount  int
	LabelPairCount int
	TokenCount     int
	TotalPostings  int
}

// MemIndex is an immutable in-memory inverted index produced by Builder.Build.
type MemIndex struct {
	*Index
}

// Index is an immutable inverted index that can be queried after Build or Open.
type Index struct {
	allDocs []uint32
	labels  map[string]map[string][]uint32
	tokens  map[string][]uint32
	stats   Stats
}

// OpenFile reads and validates an index file from path.
func OpenFile(path string) (*Index, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("index: open: %w", err)
	}
	idx, readErr := ReadFrom(f)
	closeErr := f.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, fmt.Errorf("index: close: %w", closeErr)
	}
	return idx, nil
}

// ReadFrom reads and validates an index from r.
func ReadFrom(r io.Reader) (*Index, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrCorruptIndex)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("index: read: %w", err)
	}
	return decodeIndex(data)
}

// LookupLabel returns the document IDs that carry the exact label pair.
func (idx *Index) LookupLabel(key, value string) []uint32 {
	if idx == nil {
		return nil
	}
	values, ok := idx.labels[key]
	if !ok {
		return nil
	}
	return clonePostings(values[value])
}

// LookupLabelValues returns the sorted distinct values recorded for key.
func (idx *Index) LookupLabelValues(key string) []string {
	if idx == nil {
		return nil
	}
	values, ok := idx.labels[key]
	if !ok || len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	for value := range values {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

// LookupLabelRegex returns the document IDs whose value for key matches re.
func (idx *Index) LookupLabelRegex(key string, re *regexp.Regexp) []uint32 {
	if idx == nil || re == nil {
		return nil
	}
	values, ok := idx.labels[key]
	if !ok {
		return nil
	}
	var acc []uint32
	for _, value := range sortedValueKeys(values) {
		if re.MatchString(value) {
			acc = Union(acc, values[value])
		}
	}
	return acc
}

// LookupLabelNotEqual returns the document IDs that carry key with a value
// other than value. Documents that do not have key are omitted.
func (idx *Index) LookupLabelNotEqual(key, value string) []uint32 {
	if idx == nil {
		return nil
	}
	values, ok := idx.labels[key]
	if !ok {
		return nil
	}
	var acc []uint32
	for _, candidate := range sortedValueKeys(values) {
		if candidate == value {
			continue
		}
		acc = Union(acc, values[candidate])
	}
	return acc
}

// LookupToken returns the document IDs that contain token.
// The lookup is case-insensitive for ASCII letters.
func (idx *Index) LookupToken(token string) []uint32 {
	if idx == nil || token == "" {
		return nil
	}
	return clonePostings(idx.tokens[asciiLower(token)])
}

// LookupTokens tokenizes query and returns the intersection of the matching
// token posting lists. An empty token list yields no documents.
func (idx *Index) LookupTokens(query string) []uint32 {
	if idx == nil {
		return nil
	}
	tokens := Tokenize(query)
	if len(tokens) == 0 {
		return nil
	}
	lists := make([][]uint32, 0, len(tokens))
	for _, tok := range tokens {
		lists = append(lists, idx.tokens[tok])
	}
	return IntersectAll(lists...)
}

// Stats returns document, symbol, and posting counts for idx.
func (idx *Index) Stats() Stats {
	if idx == nil {
		return Stats{}
	}
	return idx.stats
}

func (idx *Index) recomputeStats() {
	stats := Stats{DocCount: len(idx.allDocs)}
	stats.LabelKeyCount = len(idx.labels)
	for _, values := range idx.labels {
		stats.LabelPairCount += len(values)
		for _, postings := range values {
			stats.TotalPostings += len(postings)
		}
	}
	stats.TokenCount = len(idx.tokens)
	for _, postings := range idx.tokens {
		stats.TotalPostings += len(postings)
	}
	idx.stats = stats
}

func (idx *Index) lookupLabelNotRegex(key string, re *regexp.Regexp) []uint32 {
	if idx == nil || re == nil {
		return nil
	}
	values, ok := idx.labels[key]
	if !ok {
		return nil
	}
	var acc []uint32
	for _, value := range sortedValueKeys(values) {
		if !re.MatchString(value) {
			acc = Union(acc, values[value])
		}
	}
	return acc
}
