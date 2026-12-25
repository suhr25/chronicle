package index

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/suhr25/chronicle/internal/model"
)

const (
	labelService   = "service"
	labelSeverity  = "severity"
	labelTraceID   = "trace_id"
	labelOperation = "operation"
	labelStatus    = "status"
	labelKind      = "kind"
)

// Builder accumulates inverted-index postings for log entries and spans.
// A Builder is not safe for concurrent use.
type Builder struct {
	docs   map[uint32]struct{}
	labels map[string]map[string][]uint32
	tokens map[string][]uint32
}

// NewBuilder returns an empty index builder.
func NewBuilder() *Builder {
	return &Builder{
		docs:   make(map[uint32]struct{}),
		labels: make(map[string]map[string][]uint32),
		tokens: make(map[string][]uint32),
	}
}

// AddLog indexes a log entry under docID.
// Indexed fields are every label pair, service, severity, trace_id when the
// identifier is non-zero, and tokens extracted from the log body.
func (b *Builder) AddLog(docID uint32, entry *model.LogEntry) {
	if b == nil || entry == nil {
		return
	}
	b.docs[docID] = struct{}{}
	b.addLabel(docID, labelService, entry.Service)
	if entry.Severity.Valid() {
		b.addLabel(docID, labelSeverity, entry.Severity.String())
	}
	if !entry.TraceID.IsZero() {
		b.addLabel(docID, labelTraceID, entry.TraceID.String())
	}
	for _, lab := range entry.Labels {
		b.addLabel(docID, lab.Key, lab.Value)
	}
	b.addTokens(docID, Tokenize(entry.Body))
}

// AddSpan indexes a span under docID.
// Indexed fields are service, operation, status, kind, trace_id, every label
// and attribute pair, and tokens extracted from the operation name and status
// message.
func (b *Builder) AddSpan(docID uint32, span *model.Span) {
	if b == nil || span == nil {
		return
	}
	b.docs[docID] = struct{}{}
	b.addLabel(docID, labelService, span.Service)
	b.addLabel(docID, labelOperation, span.Name)
	if span.StatusCode.Valid() {
		b.addLabel(docID, labelStatus, span.StatusCode.String())
	}
	if span.Kind.Valid() {
		b.addLabel(docID, labelKind, span.Kind.String())
	}
	if !span.TraceID.IsZero() {
		b.addLabel(docID, labelTraceID, span.TraceID.String())
	}
	for _, lab := range span.Labels {
		b.addLabel(docID, lab.Key, lab.Value)
	}
	if len(span.Attributes) > 0 {
		keys := make([]string, 0, len(span.Attributes))
		for k := range span.Attributes {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			b.addLabel(docID, k, span.Attributes[k])
		}
	}
	b.addTokens(docID, Tokenize(span.Name))
	b.addTokens(docID, Tokenize(span.StatusMessage))
}

// Build returns an immutable in-memory index of the documents added so far.
func (b *Builder) Build() *MemIndex {
	idx := b.snapshot()
	return &MemIndex{Index: idx}
}

// WriteTo encodes the current builder contents as a checksummed index file.
func (b *Builder) WriteTo(w io.Writer) (int64, error) {
	if b == nil {
		return 0, fmt.Errorf("index: nil builder")
	}
	return b.snapshot().writeTo(w)
}

// WriteFile writes the current builder contents to path.
func (b *Builder) WriteFile(path string) error {
	if b == nil {
		return fmt.Errorf("index: nil builder")
	}
	var buf bytes.Buffer
	if _, err := b.WriteTo(&buf); err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("index: create dir: %w", err)
		}
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, buf.Bytes(), 0o644); err != nil {
		return fmt.Errorf("index: write temp file: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("index: rename index file: %w", err)
	}
	return nil
}

func (b *Builder) addLabel(docID uint32, key, value string) {
	if key == "" {
		return
	}
	values, ok := b.labels[key]
	if !ok {
		values = make(map[string][]uint32)
		b.labels[key] = values
	}
	values[value] = appendDocID(values[value], docID)
}

func (b *Builder) addTokens(docID uint32, tokens []string) {
	for _, tok := range tokens {
		b.tokens[tok] = appendDocID(b.tokens[tok], docID)
	}
}

func (b *Builder) snapshot() *Index {
	idx := &Index{
		labels: make(map[string]map[string][]uint32, len(b.labels)),
		tokens: make(map[string][]uint32, len(b.tokens)),
	}
	if len(b.docs) > 0 {
		idx.allDocs = make([]uint32, 0, len(b.docs))
		for id := range b.docs {
			idx.allDocs = append(idx.allDocs, id)
		}
		idx.allDocs = sortUnique(idx.allDocs)
	}
	for key, values := range b.labels {
		copied := make(map[string][]uint32, len(values))
		for value, postings := range values {
			copied[value] = clonePostings(sortUnique(append([]uint32(nil), postings...)))
		}
		idx.labels[key] = copied
	}
	for tok, postings := range b.tokens {
		idx.tokens[tok] = clonePostings(sortUnique(append([]uint32(nil), postings...)))
	}
	idx.recomputeStats()
	return idx
}
