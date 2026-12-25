package block

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/suhr25/chronicle/internal/codec"
	"github.com/suhr25/chronicle/internal/model"
)

type encodedChunk struct {
	MinTime         int64
	MaxTime         int64
	RecordCount     int
	UncompressedCRC uint32
	Compressed      []byte
	UncompressedLen int
}

// WriteBlock encodes logs and spans into an immutable block directory under
// dir/blocks. The block is written to a temporary directory, fsynced, and
// renamed into place so readers never observe a partial block.
func WriteBlock(dir string, input WriteInput) (*Meta, error) {
	if dir == "" {
		return nil, fmt.Errorf("%w: empty data dir", ErrInvalidBlock)
	}

	logs, err := collectLogs(input.Logs)
	if err != nil {
		return nil, err
	}
	spans, err := collectSpans(input.Spans)
	if err != nil {
		return nil, err
	}
	if len(logs) == 0 && len(spans) == 0 {
		return nil, ErrEmptyBlock
	}

	chunkSize := input.ChunkSize
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}

	minTime, maxTime := timeBounds(logs, spans)
	id := input.ID
	if id == "" {
		id, err = generateBlockID(minTime)
		if err != nil {
			return nil, err
		}
	}
	if err = validateBlockID(id); err != nil {
		return nil, err
	}

	root := blocksRoot(dir)
	if err = os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("block: create blocks dir: %w", err)
	}

	finalDir := filepath.Join(root, id)
	if _, err = os.Stat(finalDir); err == nil {
		return nil, fmt.Errorf("%w: block %s already exists", ErrInvalidBlock, id)
	} else if !os.IsNotExist(err) {
		return nil, err
	}

	tmpDir := filepath.Join(root, id+tmpSuffix)
	if err = os.RemoveAll(tmpDir); err != nil {
		return nil, fmt.Errorf("block: clear temp dir: %w", err)
	}
	if err = os.Mkdir(tmpDir, 0o755); err != nil {
		return nil, fmt.Errorf("block: create temp dir: %w", err)
	}
	success := false
	defer func() {
		if !success {
			_ = os.RemoveAll(tmpDir)
		}
	}()

	logChunks, logUncompressed, err := encodeLogChunks(logs, chunkSize)
	if err != nil {
		return nil, err
	}
	spanChunks, spanUncompressed, traceIndex, err := encodeSpanChunks(spans, chunkSize)
	if err != nil {
		return nil, err
	}

	logsBytes := encodeBlockFile(logChunks)
	spansBytes := encodeBlockFile(spanChunks)
	indexBytes := encodeTraceIndex(traceIndex)

	if err := writeFileSync(filepath.Join(tmpDir, logsFileName), logsBytes); err != nil {
		return nil, fmt.Errorf("block: write logs: %w", err)
	}
	if err := writeFileSync(filepath.Join(tmpDir, spansFileName), spansBytes); err != nil {
		return nil, fmt.Errorf("block: write spans: %w", err)
	}
	if err := writeFileSync(filepath.Join(tmpDir, tracesFileName), indexBytes); err != nil {
		return nil, fmt.Errorf("block: write trace index: %w", err)
	}

	meta := Meta{
		ID:                id,
		Version:           FormatVersion,
		MinTime:           minTime,
		MaxTime:           maxTime,
		MinLSN:            input.MinLSN,
		MaxLSN:            input.MaxLSN,
		LogCount:          len(logs),
		SpanCount:         len(spans),
		UncompressedBytes: int64(logUncompressed + spanUncompressed),
		Services:          collectServices(logs, spans),
		Severities:        collectSeverities(logs),
		CreatedAt:         time.Now().UTC(),
		CompactionLevel:   input.CompactionLevel,
		Sources:           cloneStrings(input.Sources),
		LogsCRC32:         codec.ChecksumCRC32C(logsBytes),
		SpansCRC32:        codec.ChecksumCRC32C(spansBytes),
	}

	payloadBytes := int64(len(logsBytes) + len(spansBytes) + len(indexBytes))
	var metaBytes []byte
	for {
		meta.CompressedBytes = payloadBytes + int64(len(metaBytes))
		encoded, err := json.MarshalIndent(meta, "", "  ")
		if err != nil {
			return nil, fmt.Errorf("block: encode meta: %w", err)
		}
		encoded = append(encoded, '\n')
		if bytes.Equal(encoded, metaBytes) {
			break
		}
		metaBytes = encoded
	}
	if err := writeFileSync(filepath.Join(tmpDir, metaFileName), metaBytes); err != nil {
		return nil, fmt.Errorf("block: write meta: %w", err)
	}

	if err := syncDir(tmpDir); err != nil {
		return nil, fmt.Errorf("block: sync temp dir: %w", err)
	}
	if err := atomicPublish(tmpDir, finalDir, root); err != nil {
		return nil, err
	}
	success = true
	return &meta, nil
}

func collectLogs(in []*model.LogEntry) ([]*model.LogEntry, error) {
	out := make([]*model.LogEntry, 0, len(in))
	for i, entry := range in {
		if entry == nil {
			return nil, fmt.Errorf("%w: nil log at %d", ErrInvalidBlock, i)
		}
		if err := entry.Validate(); err != nil {
			return nil, fmt.Errorf("%w: log %d: %w", ErrInvalidBlock, i, err)
		}
		cloned := entry.Clone()
		out = append(out, &cloned)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Timestamp == out[j].Timestamp {
			return out[i].Fingerprint() < out[j].Fingerprint()
		}
		return out[i].Timestamp < out[j].Timestamp
	})
	return out, nil
}

func collectSpans(in []*model.Span) ([]*model.Span, error) {
	out := make([]*model.Span, 0, len(in))
	for i, span := range in {
		if span == nil {
			return nil, fmt.Errorf("%w: nil span at %d", ErrInvalidBlock, i)
		}
		if err := span.Validate(); err != nil {
			return nil, fmt.Errorf("%w: span %d: %w", ErrInvalidBlock, i, err)
		}
		cloned := span.Clone()
		out = append(out, &cloned)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].StartTime == out[j].StartTime {
			if cmp := compareTraceID(out[i].TraceID, out[j].TraceID); cmp != 0 {
				return cmp < 0
			}
			return compareSpanID(out[i].SpanID, out[j].SpanID) < 0
		}
		return out[i].StartTime < out[j].StartTime
	})
	return out, nil
}

func compareSpanID(a, b model.SpanID) int {
	for i := 0; i < 8; i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	return 0
}

func timeBounds(logs []*model.LogEntry, spans []*model.Span) (int64, int64) {
	var minTime, maxTime int64
	set := false
	consider := func(ts int64) {
		if !set {
			minTime, maxTime = ts, ts
			set = true
			return
		}
		if ts < minTime {
			minTime = ts
		}
		if ts > maxTime {
			maxTime = ts
		}
	}
	for _, entry := range logs {
		consider(entry.Timestamp)
	}
	for _, span := range spans {
		consider(span.StartTime)
	}
	return minTime, maxTime
}

func encodeLogChunks(logs []*model.LogEntry, chunkSize int) ([]encodedChunk, int, error) {
	if len(logs) == 0 {
		return nil, 0, nil
	}
	chunks := make([]encodedChunk, 0, (len(logs)+chunkSize-1)/chunkSize)
	uncompressed := 0
	for start := 0; start < len(logs); start += chunkSize {
		end := start + chunkSize
		if end > len(logs) {
			end = len(logs)
		}
		part := logs[start:end]
		raw, err := encodeLogChunk(part)
		if err != nil {
			return nil, 0, err
		}
		compressed, err := compressZstd(raw)
		if err != nil {
			return nil, 0, err
		}
		chunks = append(chunks, encodedChunk{
			MinTime:         part[0].Timestamp,
			MaxTime:         part[len(part)-1].Timestamp,
			RecordCount:     len(part),
			UncompressedCRC: codec.ChecksumCRC32C(raw),
			Compressed:      compressed,
			UncompressedLen: len(raw),
		})
		uncompressed += len(raw)
	}
	return chunks, uncompressed, nil
}

func encodeSpanChunks(spans []*model.Span, chunkSize int) ([]encodedChunk, int, map[model.TraceID][]uint32, error) {
	index := make(map[model.TraceID][]uint32)
	if len(spans) == 0 {
		return nil, 0, index, nil
	}
	chunks := make([]encodedChunk, 0, (len(spans)+chunkSize-1)/chunkSize)
	uncompressed := 0
	for start := 0; start < len(spans); start += chunkSize {
		end := start + chunkSize
		if end > len(spans) {
			end = len(spans)
		}
		part := spans[start:end]
		raw, err := encodeSpanChunk(part)
		if err != nil {
			return nil, 0, nil, err
		}
		compressed, err := compressZstd(raw)
		if err != nil {
			return nil, 0, nil, err
		}
		chunkIdx := uint32(len(chunks))
		seen := make(map[model.TraceID]struct{})
		for _, span := range part {
			if _, ok := seen[span.TraceID]; ok {
				continue
			}
			seen[span.TraceID] = struct{}{}
			index[span.TraceID] = append(index[span.TraceID], chunkIdx)
		}
		chunks = append(chunks, encodedChunk{
			MinTime:         part[0].StartTime,
			MaxTime:         part[len(part)-1].StartTime,
			RecordCount:     len(part),
			UncompressedCRC: codec.ChecksumCRC32C(raw),
			Compressed:      compressed,
			UncompressedLen: len(raw),
		})
		uncompressed += len(raw)
	}
	return chunks, uncompressed, index, nil
}

func collectServices(logs []*model.LogEntry, spans []*model.Span) []string {
	set := make(map[string]struct{})
	for _, entry := range logs {
		set[entry.Service] = struct{}{}
	}
	for _, span := range spans {
		set[span.Service] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for svc := range set {
		out = append(out, svc)
	}
	sort.Strings(out)
	return out
}

func collectSeverities(logs []*model.LogEntry) []model.Severity {
	set := make(map[model.Severity]struct{})
	for _, entry := range logs {
		set[entry.Severity] = struct{}{}
	}
	out := make([]model.Severity, 0, len(set))
	for sev := range set {
		out = append(out, sev)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func cloneStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}
