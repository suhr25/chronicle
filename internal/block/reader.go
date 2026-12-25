package block

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/suhr25/chronicle/internal/codec"
	"github.com/suhr25/chronicle/internal/model"
)

// Reader provides read-only access to an opened block.
type Reader struct {
	mu sync.Mutex

	dir    string
	meta   Meta
	logs   blkFile
	spans  blkFile
	traces map[model.TraceID][]uint32
	closed bool

	logChunksDecoded  int
	spanChunksDecoded int
}

// OpenBlock loads and validates the block stored in blockDir.
func OpenBlock(blockDir string) (*Reader, error) {
	info, err := os.Stat(blockDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", ErrBlockNotFound, blockDir)
		}
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%w: %s is not a directory", ErrInvalidBlock, blockDir)
	}

	meta, err := readMeta(filepath.Join(blockDir, metaFileName))
	if err != nil {
		return nil, err
	}
	if meta.Version != FormatVersion {
		return nil, fmt.Errorf("%w: version %d", ErrInvalidBlock, meta.Version)
	}
	if filepath.Base(blockDir) != meta.ID {
		return nil, fmt.Errorf("%w: directory %q does not match id %q", ErrInvalidBlock, filepath.Base(blockDir), meta.ID)
	}

	logsBytes, err := os.ReadFile(filepath.Join(blockDir, logsFileName))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: missing %s", ErrInvalidBlock, logsFileName)
		}
		return nil, err
	}
	spansBytes, err := os.ReadFile(filepath.Join(blockDir, spansFileName))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: missing %s", ErrInvalidBlock, spansFileName)
		}
		return nil, err
	}
	indexBytes, err := os.ReadFile(filepath.Join(blockDir, tracesFileName))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: missing %s", ErrInvalidBlock, tracesFileName)
		}
		return nil, err
	}

	if codec.ChecksumCRC32C(logsBytes) != meta.LogsCRC32 {
		return nil, fmt.Errorf("%w: logs checksum mismatch", ErrCorruptBlock)
	}
	if codec.ChecksumCRC32C(spansBytes) != meta.SpansCRC32 {
		return nil, fmt.Errorf("%w: spans checksum mismatch", ErrCorruptBlock)
	}

	logs, err := decodeBlockFile(logsBytes)
	if err != nil {
		return nil, err
	}
	spans, err := decodeBlockFile(spansBytes)
	if err != nil {
		return nil, err
	}
	traces, err := decodeTraceIndex(indexBytes)
	if err != nil {
		return nil, err
	}

	return &Reader{
		dir:    blockDir,
		meta:   meta,
		logs:   logs,
		spans:  spans,
		traces: traces,
	}, nil
}

// Meta returns a copy of the block metadata.
func (r *Reader) Meta() Meta {
	r.mu.Lock()
	defer r.mu.Unlock()
	return cloneMeta(r.meta)
}

// ReadLogs invokes fn for each log whose timestamp lies in [minTime, maxTime].
// A zero minTime or maxTime leaves that side of the range unbounded. Chunks
// whose recorded time bounds fall outside the range are skipped. Returning
// false from fn stops iteration.
func (r *Reader) ReadLogs(minTime, maxTime int64, fn func(*model.LogEntry) (bool, error)) error {
	if fn == nil {
		return fmt.Errorf("%w: nil log callback", ErrInvalidBlock)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return fmt.Errorf("%w: reader closed", ErrInvalidBlock)
	}
	for _, ch := range r.logs.Chunks {
		if !chunkOverlaps(ch, minTime, maxTime) {
			continue
		}
		entries, err := r.decodeLogChunkLocked(ch)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if !timeInRange(entry.Timestamp, minTime, maxTime) {
				continue
			}
			cont, err := fn(entry)
			if err != nil {
				return err
			}
			if !cont {
				return nil
			}
		}
	}
	return nil
}

// ReadSpans invokes fn for each span whose start time lies in [minTime, maxTime].
// A zero minTime or maxTime leaves that side of the range unbounded. Chunks
// whose recorded time bounds fall outside the range are skipped. Returning
// false from fn stops iteration.
func (r *Reader) ReadSpans(minTime, maxTime int64, fn func(*model.Span) (bool, error)) error {
	if fn == nil {
		return fmt.Errorf("%w: nil span callback", ErrInvalidBlock)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return fmt.Errorf("%w: reader closed", ErrInvalidBlock)
	}
	for _, ch := range r.spans.Chunks {
		if !chunkOverlaps(ch, minTime, maxTime) {
			continue
		}
		spans, err := r.decodeSpanChunkLocked(ch)
		if err != nil {
			return err
		}
		for _, span := range spans {
			if !timeInRange(span.StartTime, minTime, maxTime) {
				continue
			}
			cont, err := fn(span)
			if err != nil {
				return err
			}
			if !cont {
				return nil
			}
		}
	}
	return nil
}

// GetTrace returns every span that belongs to traceID. Only chunks listed in
// the trace index are decoded.
func (r *Reader) GetTrace(traceID model.TraceID) ([]*model.Span, error) {
	if traceID.IsZero() {
		return nil, fmt.Errorf("%w: zero trace id", ErrInvalidBlock)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, fmt.Errorf("%w: reader closed", ErrInvalidBlock)
	}
	idxs := r.traces[traceID]
	if len(idxs) == 0 {
		return nil, nil
	}
	out := make([]*model.Span, 0)
	for _, idx := range idxs {
		if int(idx) >= len(r.spans.Chunks) {
			return nil, fmt.Errorf("%w: trace index chunk %d", ErrCorruptBlock, idx)
		}
		spans, err := r.decodeSpanChunkLocked(r.spans.Chunks[idx])
		if err != nil {
			return nil, err
		}
		for _, span := range spans {
			if span.TraceID == traceID {
				out = append(out, span)
			}
		}
	}
	return out, nil
}

// Close releases reader resources. Subsequent reads return an error.
func (r *Reader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	r.logs = blkFile{}
	r.spans = blkFile{}
	r.traces = nil
	return nil
}

func (r *Reader) decodeLogChunkLocked(ch chunkIndex) ([]*model.LogEntry, error) {
	raw, err := r.decodeChunkPayload(r.logs, ch)
	if err != nil {
		return nil, err
	}
	r.logChunksDecoded++
	return decodeLogChunk(raw)
}

func (r *Reader) decodeSpanChunkLocked(ch chunkIndex) ([]*model.Span, error) {
	raw, err := r.decodeChunkPayload(r.spans, ch)
	if err != nil {
		return nil, err
	}
	r.spanChunksDecoded++
	return decodeSpanChunk(raw)
}

func (r *Reader) decodeChunkPayload(file blkFile, ch chunkIndex) ([]byte, error) {
	end := ch.FileOffset + uint64(ch.CompressedSize)
	if end > uint64(len(file.Data)) {
		return nil, fmt.Errorf("%w: chunk payload truncated", ErrCorruptBlock)
	}
	compressed := file.Data[ch.FileOffset:end]
	raw, err := decompressZstd(compressed)
	if err != nil {
		return nil, err
	}
	if codec.ChecksumCRC32C(raw) != ch.UncompressedCRC {
		return nil, fmt.Errorf("%w: chunk checksum mismatch", ErrCorruptBlock)
	}
	return raw, nil
}

func readMeta(path string) (Meta, error) {
	var meta Meta
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return meta, fmt.Errorf("%w: missing %s", ErrInvalidBlock, metaFileName)
		}
		return meta, err
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return meta, fmt.Errorf("%w: meta.json: %w", ErrCorruptBlock, err)
	}
	if meta.ID == "" || meta.Version == 0 {
		return meta, fmt.Errorf("%w: incomplete meta.json", ErrCorruptBlock)
	}
	return meta, nil
}

func cloneMeta(m Meta) Meta {
	out := m
	out.Services = cloneStrings(m.Services)
	if m.Severities != nil {
		out.Severities = make([]model.Severity, len(m.Severities))
		copy(out.Severities, m.Severities)
	}
	out.Sources = cloneStrings(m.Sources)
	return out
}
