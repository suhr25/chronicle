package compaction

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/suhr25/chronicle/internal/block"
	"github.com/suhr25/chronicle/internal/index"
	"github.com/suhr25/chronicle/internal/model"
)

const (
	logsIndexName  = "logs.idx"
	spansIndexName = "spans.idx"
	tmpSuffix      = ".tmp"
)

// Result is the committed block produced by CompactGroup.
type Result struct {
	Meta           block.Meta
	SourceBytes    int64
	CompactedBytes int64
}

// CompactGroup reads logs and spans from sources, merges them in timestamp
// order, and writes a new columnar block with fresh inverted indexes and a
// combined LSN range. The new block is published atomically via a temporary
// directory rename. Source directories are left in place for the caller to
// retire after the catalog swap.
func CompactGroup(dataDir string, sources []Info) (*Result, error) {
	if dataDir == "" {
		return nil, fmt.Errorf("%w: empty data dir", ErrInvalidGroup)
	}
	if len(sources) < 2 {
		return nil, fmt.Errorf("%w: need at least two source blocks", ErrInvalidGroup)
	}

	logs, spans, sourceBytes, minLSN, maxLSN, level, ids, err := readSources(dataDir, sources)
	if err != nil {
		return nil, err
	}
	if len(logs) == 0 && len(spans) == 0 {
		return nil, ErrEmptyResult
	}

	meta, err := block.WriteBlock(dataDir, block.WriteInput{
		Logs:            logs,
		Spans:           spans,
		MinLSN:          minLSN,
		MaxLSN:          maxLSN,
		CompactionLevel: level,
		Sources:         ids,
	})
	if err != nil {
		return nil, fmt.Errorf("compaction: write merged block: %w", err)
	}

	dir := filepath.Join(dataDir, "blocks", meta.ID)
	if err = writeMergedIndexes(dir, logs, spans); err != nil {
		_ = block.DeleteBlock(dataDir, meta.ID)
		return nil, err
	}

	return &Result{
		Meta:           *meta,
		SourceBytes:    sourceBytes,
		CompactedBytes: meta.CompressedBytes + indexBytes(dir),
	}, nil
}

func readSources(dataDir string, sources []Info) ([]*model.LogEntry, []*model.Span, int64, uint64, uint64, int, []string, error) {
	var (
		logs        []*model.LogEntry
		spans       []*model.Span
		sourceBytes int64
		minLSN      uint64
		maxLSN      uint64
		level       int
		ids         = make([]string, 0, len(sources))
		seen        = make(map[string]struct{}, len(sources))
	)
	minSet := false
	for _, src := range sources {
		if src.ID == "" {
			return nil, nil, 0, 0, 0, 0, nil, fmt.Errorf("%w: empty source id", ErrInvalidGroup)
		}
		if _, ok := seen[src.ID]; ok {
			return nil, nil, 0, 0, 0, 0, nil, fmt.Errorf("%w: duplicate source %s", ErrInvalidGroup, src.ID)
		}
		seen[src.ID] = struct{}{}
		ids = append(ids, src.ID)

		dir := filepath.Join(dataDir, "blocks", src.ID)
		reader, err := block.OpenBlock(dir)
		if err != nil {
			return nil, nil, 0, 0, 0, 0, nil, fmt.Errorf("compaction: open %s: %w", src.ID, err)
		}
		meta := reader.Meta()
		blockLogs, logErr := readAllLogs(reader)
		blockSpans, spanErr := readAllSpans(reader)
		closeErr := reader.Close()
		if logErr != nil {
			return nil, nil, 0, 0, 0, 0, nil, fmt.Errorf("compaction: read logs %s: %w", src.ID, logErr)
		}
		if spanErr != nil {
			return nil, nil, 0, 0, 0, 0, nil, fmt.Errorf("compaction: read spans %s: %w", src.ID, spanErr)
		}
		if closeErr != nil {
			return nil, nil, 0, 0, 0, 0, nil, fmt.Errorf("compaction: close %s: %w", src.ID, closeErr)
		}

		logs = append(logs, blockLogs...)
		spans = append(spans, blockSpans...)
		if src.Bytes > 0 {
			sourceBytes += src.Bytes
		} else {
			sourceBytes += meta.CompressedBytes
		}
		if !minSet || meta.MinLSN < minLSN {
			minLSN = meta.MinLSN
			minSet = true
		}
		if meta.MaxLSN > maxLSN {
			maxLSN = meta.MaxLSN
		}
		if meta.CompactionLevel > level {
			level = meta.CompactionLevel
		}
	}
	return logs, spans, sourceBytes, minLSN, maxLSN, level + 1, ids, nil
}

func writeMergedIndexes(dir string, logs []*model.LogEntry, spans []*model.Span) error {
	reader, err := block.OpenBlock(dir)
	if err != nil {
		return fmt.Errorf("compaction: reopen merged block: %w", err)
	}
	persistedLogs, err := readAllLogs(reader)
	if err != nil {
		_ = reader.Close()
		return fmt.Errorf("compaction: read merged logs: %w", err)
	}
	persistedSpans, err := readAllSpans(reader)
	if err != nil {
		_ = reader.Close()
		return fmt.Errorf("compaction: read merged spans: %w", err)
	}
	if err = reader.Close(); err != nil {
		return fmt.Errorf("compaction: close merged block: %w", err)
	}

	// Prefer the on-disk order so inverted-index document IDs match readers.
	if len(persistedLogs) > 0 {
		logs = persistedLogs
	}
	if len(persistedSpans) > 0 {
		spans = persistedSpans
	}

	logBuilder := index.NewBuilder()
	for i, entry := range logs {
		logBuilder.AddLog(uint32(i), entry)
	}
	spanBuilder := index.NewBuilder()
	for i, span := range spans {
		spanBuilder.AddSpan(uint32(i), span)
	}
	if err := writeIndexFile(filepath.Join(dir, logsIndexName), logBuilder); err != nil {
		return err
	}
	if err := writeIndexFile(filepath.Join(dir, spansIndexName), spanBuilder); err != nil {
		return err
	}
	return syncDir(dir)
}

func writeIndexFile(path string, builder *index.Builder) error {
	tmp := path + tmpSuffix
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("compaction: create index temp file: %w", err)
	}
	_, writeErr := builder.WriteTo(f)
	syncErr := f.Sync()
	closeErr := f.Close()
	if writeErr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("compaction: write index: %w", writeErr)
	}
	if syncErr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("compaction: sync index: %w", syncErr)
	}
	if closeErr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("compaction: close index: %w", closeErr)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("compaction: publish index: %w", err)
	}
	return nil
}

func readAllLogs(reader *block.Reader) ([]*model.LogEntry, error) {
	var logs []*model.LogEntry
	err := reader.ReadLogs(0, 0, func(entry *model.LogEntry) (bool, error) {
		logs = append(logs, entry)
		return true, nil
	})
	return logs, err
}

func readAllSpans(reader *block.Reader) ([]*model.Span, error) {
	var spans []*model.Span
	err := reader.ReadSpans(0, 0, func(span *model.Span) (bool, error) {
		spans = append(spans, span)
		return true, nil
	})
	return spans, err
}

func indexBytes(dir string) int64 {
	var total int64
	for _, name := range []string{logsIndexName, spansIndexName} {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			continue
		}
		total += info.Size()
	}
	return total
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
