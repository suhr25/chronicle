package block

import (
	"fmt"
	"sync"

	"github.com/klauspost/compress/zstd"
)

var (
	zstdOnce    sync.Once
	zstdEncoder *zstd.Encoder
	zstdDecoder *zstd.Decoder
	zstdInitErr error
	zstdEncMu   sync.Mutex
	zstdDecMu   sync.Mutex
)

func initZstd() error {
	zstdOnce.Do(func() {
		enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
		if err != nil {
			zstdInitErr = err
			return
		}
		dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
		if err != nil {
			_ = enc.Close()
			zstdInitErr = err
			return
		}
		zstdEncoder = enc
		zstdDecoder = dec
	})
	return zstdInitErr
}

func compressZstd(src []byte) ([]byte, error) {
	if err := initZstd(); err != nil {
		return nil, fmt.Errorf("block: zstd encoder: %w", err)
	}
	zstdEncMu.Lock()
	defer zstdEncMu.Unlock()
	return zstdEncoder.EncodeAll(src, make([]byte, 0, len(src)/2+64)), nil
}

func decompressZstd(src []byte) ([]byte, error) {
	if err := initZstd(); err != nil {
		return nil, fmt.Errorf("block: zstd decoder: %w", err)
	}
	zstdDecMu.Lock()
	defer zstdDecMu.Unlock()
	out, err := zstdDecoder.DecodeAll(src, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: zstd decode: %w", ErrCorruptBlock, err)
	}
	return out, nil
}
