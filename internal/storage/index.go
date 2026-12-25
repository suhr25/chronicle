package storage

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/suhr25/chronicle/internal/block"
	"github.com/suhr25/chronicle/internal/index"
	"github.com/suhr25/chronicle/internal/model"
)

func loadOrRebuildIndexes(dir string, reader *block.Reader) (*index.Index, *index.Index, error) {
	logsIdx, err := openIndexFile(filepath.Join(dir, logsIndexName))
	if err != nil {
		logsIdx = nil
	}
	spansIdx, err := openIndexFile(filepath.Join(dir, spansIndexName))
	if err != nil {
		spansIdx = nil
	}
	if logsIdx != nil && spansIdx != nil {
		return logsIdx, spansIdx, nil
	}
	return rebuildIndexes(dir, reader)
}

func openIndexFile(path string) (*index.Index, error) {
	if _, err := os.Stat(path); err != nil {
		return nil, err
	}
	return index.OpenFile(path)
}

func rebuildIndexes(dir string, reader *block.Reader) (*index.Index, *index.Index, error) {
	logs, err := readAllLogs(reader)
	if err != nil {
		return nil, nil, err
	}
	spans, err := readAllSpans(reader)
	if err != nil {
		return nil, nil, err
	}
	if err = writeBlockIndexes(dir, logs, spans); err != nil {
		return nil, nil, err
	}
	logsIdx, err := index.OpenFile(filepath.Join(dir, logsIndexName))
	if err != nil {
		return nil, nil, fmt.Errorf("storage: open rebuilt logs index: %w", err)
	}
	spansIdx, err := index.OpenFile(filepath.Join(dir, spansIndexName))
	if err != nil {
		return nil, nil, fmt.Errorf("storage: open rebuilt spans index: %w", err)
	}
	return logsIdx, spansIdx, nil
}

func writeBlockIndexes(dir string, logs []*model.LogEntry, spans []*model.Span) error {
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
		return fmt.Errorf("storage: create index temp file: %w", err)
	}
	_, writeErr := builder.WriteTo(f)
	syncErr := f.Sync()
	closeErr := f.Close()
	if writeErr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("storage: write index: %w", writeErr)
	}
	if syncErr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("storage: sync index: %w", syncErr)
	}
	if closeErr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("storage: close index: %w", closeErr)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("storage: publish index: %w", err)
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
