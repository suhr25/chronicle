package compaction

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/suhr25/chronicle/internal/block"
	"github.com/suhr25/chronicle/internal/model"
)

func BenchmarkQueryBeforeAfterCompaction(b *testing.B) {
	dir := b.TempDir()
	const blocks = 8
	const perBlock = 200
	metas := make([]block.Meta, 0, blocks)
	infos := make([]Info, 0, blocks)
	for i := 0; i < blocks; i++ {
		logs := make([]*model.LogEntry, 0, perBlock)
		for j := 0; j < perBlock; j++ {
			ts := int64(1_700_000_000_000_000_000 + i*perBlock + j)
			entry := sampleLog(fmt.Sprintf("bench-%d-%d", i, j), ts, model.SeverityInfo)
			logs = append(logs, &entry)
		}
		meta, err := block.WriteBlock(dir, block.WriteInput{
			Logs:   logs,
			MinLSN: uint64(i*perBlock + 1),
			MaxLSN: uint64((i + 1) * perBlock),
		})
		if err != nil {
			b.Fatalf("WriteBlock: %v", err)
		}
		writeBenchIndexes(b, dir, meta.ID)
		metas = append(metas, *meta)
		infos = append(infos, infoFromMeta(*meta))
	}

	b.Run("before", func(b *testing.B) {
		benchmarkScanLogs(b, dir, metas)
	})

	result, err := CompactGroup(dir, infos)
	if err != nil {
		b.Fatalf("CompactGroup: %v", err)
	}
	b.Run("after", func(b *testing.B) {
		benchmarkScanLogs(b, dir, []block.Meta{result.Meta})
	})
}

func benchmarkScanLogs(b *testing.B, dir string, metas []block.Meta) {
	b.Helper()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		count := 0
		for _, meta := range metas {
			reader, err := block.OpenBlock(filepath.Join(dir, "blocks", meta.ID))
			if err != nil {
				b.Fatalf("OpenBlock: %v", err)
			}
			err = reader.ReadLogs(0, 0, func(*model.LogEntry) (bool, error) {
				count++
				return true, nil
			})
			_ = reader.Close()
			if err != nil {
				b.Fatalf("ReadLogs: %v", err)
			}
		}
		if count == 0 {
			b.Fatal("expected log hits")
		}
	}
}

func writeBenchIndexes(b *testing.B, dir, id string) {
	b.Helper()
	blockDir := filepath.Join(dir, "blocks", id)
	reader, err := block.OpenBlock(blockDir)
	if err != nil {
		b.Fatalf("OpenBlock: %v", err)
	}
	logs, err := readAllLogs(reader)
	if err != nil {
		b.Fatalf("read logs: %v", err)
	}
	spans, err := readAllSpans(reader)
	if err != nil {
		b.Fatalf("read spans: %v", err)
	}
	_ = reader.Close()
	if err := writeMergedIndexes(blockDir, logs, spans); err != nil {
		b.Fatalf("write indexes: %v", err)
	}
}
